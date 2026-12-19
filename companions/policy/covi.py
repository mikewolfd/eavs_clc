"""Tier A connector for the Cost of Voting Index (COVI) 1996-2024 workbooks.

Reads the Cost of Voting Index ``COVI_Values_1996-2024.xlsx`` (450 rows = 50 states x 9 cycles:
presidential cycles 1996-2024 plus the 2022 midterm; no DC) and the companion
``Master_1996_2024_Election_voting_requirements.xlsx`` multi-sheet indicator workbook strictly
via ``python_calamine`` (no ``openpyxl`` runtime dependency).

Upstream quirks handled cleanly:
1. ``Master`` sheet ``2024`` contains empty / summary-formula trailing rows below row 50 (e.g.
   blank ``State``/``Year`` with mean/median cells in far-right columns) — dropped strictly by
   requiring populated ``State`` and ``Year``.
2. ``Master`` sheet ``2022`` repeats the ``State`` header column three times (cols 1, 57, 69) —
   repeated reference ``State`` columns are deduplicated after verifying parity with the primary
   ``State`` column.
3. Numeric year and rank cells are stored as Excel floats (``1996.0``, ``22.0``) — coerced cleanly
   to nullable Arrow ``int64``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
from python_calamine import CalamineWorkbook

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, file_sha256, normalize_year_state_keys

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "policy/covi"

COVI_PORTAL_URL: str = "https://costofvotingindex.com/data"
COVI_VALUES_URL: str = (
    "https://img1.wsimg.com/blobby/go/6390118f-6ee4-4460-a245-79d1f8be7ec6/"
    "downloads/b11df6a2-164a-422e-9823-98015a03d011/COVI%20Values%201996-2024%20website.xlsx"
)
COVI_MASTER_URL: str = (
    "https://img1.wsimg.com/blobby/go/6390118f-6ee4-4460-a245-79d1f8be7ec6/"
    "downloads/cf7e79b4-f91e-41ec-b5f8-c2350e98fc10/"
    "Master%201996%202024%20Election%20voting%20requirements.xlsx"
)

COVI_VALUES_FILENAME: str = "COVI_Values_1996-2024.xlsx"
COVI_MASTER_FILENAME: str = "Master_1996_2024_Election_voting_requirements.xlsx"
COVI_VALUES_PARQUET_NAME: str = "covi_values_1996_2024.parquet"
COVI_MASTER_PARQUET_NAME: str = "covi_master_1996_2024.parquet"

_COVI_VALUES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_num", pa.int64()),
    ("initial_covi", pa.float64()),
    ("initial_rank", pa.int64()),
    ("final_covi", pa.float64()),
    ("final_rank", pa.int64()),
    ("covid_covi", pa.float64()),
    ("covid_rank", pa.int64()),
    ("covi_2022_irt", pa.float64()),
    ("covi_2022_irt_rank", pa.int64()),
)

_COVI_MASTER_CORE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_num", pa.int64()),
    ("sheet_name", pa.string()),
    ("is_covid_variant", pa.bool_()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "covi_values_1996_2024": DatasetSpec(
        dataset_id="policy_covi_values_1996_2024",
        table_name="covi_values_1996_2024",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Covers 50 U.S. states across 9 federal election cycles (presidential 1996-2024 plus "
            "2022 midterm); omits DC and U.S. territories.",
        ),
        description=(
            "Cost of Voting Index (COVI) state-by-election-cycle index values and rankings "
            "(1996-2024)."
        ),
        physical_name=COVI_VALUES_PARQUET_NAME,
        tags=("policy", "covi", "voting-access", "index"),
    ),
    "covi_master_1996_2024": DatasetSpec(
        dataset_id="policy_covi_master_1996_2024",
        table_name="covi_master_1996_2024",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "sheet_name"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Multi-sheet state-by-election-cycle COVI statutory voting-requirement indicators "
            "(50 states, no DC); sheet_name distinguishes standard cycle sheets from optional "
            "2020CCOVI COVID-variant rows.",
        ),
        description=(
            "Cost of Voting Index (COVI) master workbook voting-requirement component indicators "
            "(1996-2024)."
        ),
        physical_name=COVI_MASTER_PARQUET_NAME,
        tags=("policy", "covi", "voting-requirements"),
    ),
}

_VALUES_RENAME_MAP: dict[str, str] = {
    "statenu": "state_num",
    "state": "State_Abbr",
    "year": "Year",
    "initialcovi": "initial_covi",
    "initialrank": "initial_rank",
    "finalcovi": "final_covi",
    "finalrank": "final_rank",
    "covidcovi": "covid_covi",
    "covidrank": "covid_rank",
    "covi2022_irt": "covi_2022_irt",
    "covi2022_irtrank": "covi_2022_irt_rank",
}

_CYCLE_SHEET_RE = re.compile(r"^(19|20)\d{2}$")
_COVID_SHEET_RE = re.compile(r"^(19|20)\d{2}CCOVI$", re.IGNORECASE)
_SNAKE_CLEAN_RE = re.compile(r"[^a-z0-9]+")


def _cell_is_blank(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip() == ""
    return bool(pd.isna(value))


def _coerce_opt_float(value: object) -> float | None:
    if _cell_is_blank(value):
        return None
    if isinstance(value, bool):
        return float(int(value))
    try:
        num = float(str(value).strip())
    except ValueError:
        return None
    return None if pd.isna(num) else num


def _coerce_opt_int(value: object) -> int | None:
    num = _coerce_opt_float(value)
    if num is None:
        return None
    if num != int(num):
        raise ValueError(f"Expected integer cell in COVI workbook, got {value!r}.")
    return int(num)


def _normalize_master_col_name(raw_header: object) -> str:
    text = str(raw_header).strip().lower()
    if not text:
        return ""
    text = text.replace(">", "_gt_").replace("<", "_lt_").replace("#", "_")
    text = _SNAKE_CLEAN_RE.sub("_", text).strip("_")
    # Avoid global PII token collision on policy-law headers like `voter_id_laws`.
    text = re.sub(r"(^|_)voter_?id($|_)", r"\1voter_identification\2", text)
    return text


def _read_sheet_rows(xlsx_path: Path, sheet_name: str | None = None) -> tuple[str, list[list[Any]]]:
    wb = CalamineWorkbook.from_path(Path(xlsx_path))
    if not wb.sheet_names:
        raise ValueError(f"COVI workbook has no sheets: {xlsx_path}")
    target_sheet = wb.sheet_names[0] if sheet_name is None else sheet_name
    if target_sheet not in wb.sheet_names:
        raise ValueError(
            f"Sheet {target_sheet!r} not found in {xlsx_path}; available={wb.sheet_names!r}."
        )
    rows = wb.get_sheet_by_name(target_sheet).to_python()
    return target_sheet, rows


def parse_covi_values(xlsx_path: Path, *, sheet_name: str | None = None) -> pd.DataFrame:
    """Parse ``COVI_Values_1996-2024.xlsx`` via ``python_calamine`` into Arrow-typed DataFrame."""
    _, rows = _read_sheet_rows(xlsx_path, sheet_name=sheet_name)
    if len(rows) < 2:
        raise ValueError(f"COVI values sheet in {xlsx_path} is empty.")

    raw_headers = [str(c).strip() for c in rows[0]]
    col_indices: dict[str, int] = {}
    for idx, hdr in enumerate(raw_headers):
        key = hdr.lower()
        canonical = _VALUES_RENAME_MAP.get(key)
        if canonical is not None and canonical not in col_indices:
            col_indices[canonical] = idx

    required_cols = {"Year", "State_Abbr", "initial_covi", "final_covi"}
    missing = sorted(required_cols - set(col_indices))
    if missing:
        raise ValueError(
            f"COVI values workbook {xlsx_path} missing required columns {missing}; "
            f"headers={raw_headers!r}."
        )

    records: list[dict[str, Any]] = []
    for raw_row in rows[1:]:
        state_idx = col_indices["State_Abbr"]
        year_idx = col_indices["Year"]
        state_val = raw_row[state_idx] if state_idx < len(raw_row) else None
        year_val = raw_row[year_idx] if year_idx < len(raw_row) else None
        if _cell_is_blank(state_val) or _cell_is_blank(year_val):
            continue

        def _get(name: str) -> object:
            cidx = col_indices.get(name)
            if cidx is None or cidx >= len(raw_row):
                return None
            return raw_row[cidx]

        records.append(
            {
                "Year": _coerce_opt_int(year_val),
                "State_Abbr": str(state_val).strip().upper(),
                "state_num": _coerce_opt_int(_get("state_num")),
                "initial_covi": _coerce_opt_float(_get("initial_covi")),
                "initial_rank": _coerce_opt_int(_get("initial_rank")),
                "final_covi": _coerce_opt_float(_get("final_covi")),
                "final_rank": _coerce_opt_int(_get("final_rank")),
                "covid_covi": _coerce_opt_float(_get("covid_covi")),
                "covid_rank": _coerce_opt_int(_get("covid_rank")),
                "covi_2022_irt": _coerce_opt_float(_get("covi_2022_irt")),
                "covi_2022_irt_rank": _coerce_opt_int(_get("covi_2022_irt_rank")),
            }
        )

    if not records:
        raise ValueError(f"No populated state-year rows found in COVI values workbook {xlsx_path}.")

    df = pd.DataFrame(records)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df = normalize_year_state_keys(
        df, context=f"COVI values ({xlsx_path.name})", require_unique=True
    )
    df = df.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, _COVI_VALUES_SCHEMA)


def parse_covi_master(
    xlsx_path: Path,
    *,
    include_covid_sheet: bool = False,
) -> pd.DataFrame:
    """Parse ``Master_1996_2024_Election_voting_requirements.xlsx`` via ``python_calamine``.

    Drops empty trailing rows and summary-formula rows (e.g., rows 51-53 of sheet ``2024``) where
    ``State`` or ``Year`` is blank, deduplicates repeated ``State`` reference columns in sheet
    ``2022``, and normalizes ``State_Abbr`` and ``Year``.
    """
    wb = CalamineWorkbook.from_path(Path(xlsx_path))
    if not wb.sheet_names:
        raise ValueError(f"COVI master workbook has no sheets: {xlsx_path}")

    frames: list[pd.DataFrame] = []
    for sheet_name in wb.sheet_names:
        clean_sheet = sheet_name.strip()
        is_cycle = bool(_CYCLE_SHEET_RE.match(clean_sheet))
        is_covid = bool(_COVID_SHEET_RE.match(clean_sheet))
        if not is_cycle and not (include_covid_sheet and is_covid):
            continue

        rows = wb.get_sheet_by_name(sheet_name).to_python()
        if len(rows) < 2:
            continue

        raw_headers = rows[0]
        # Map canonical column positions, keeping primary State/Year/statenu and dropping
        # duplicate reference `State` columns (seen on sheet `2022`).
        col_map: list[tuple[int, str]] = []
        seen_names: set[str] = set()
        state_idx: int | None = None
        dup_state_idxs: list[int] = []
        year_idx: int | None = None
        statenu_idx: int | None = None

        for idx, hdr in enumerate(raw_headers):
            norm = _normalize_master_col_name(hdr)
            if not norm:
                continue
            if norm == "state":
                if state_idx is None:
                    state_idx = idx
                else:
                    dup_state_idxs.append(idx)
                continue
            if norm == "year":
                if year_idx is None:
                    year_idx = idx
                continue
            if norm == "statenu":
                if statenu_idx is None:
                    statenu_idx = idx
                continue
            if norm in seen_names:
                continue
            seen_names.add(norm)
            col_map.append((idx, norm))

        if state_idx is None or year_idx is None:
            raise ValueError(
                f"COVI master sheet {sheet_name!r} in {xlsx_path} missing State/Year headers."
            )

        sheet_records: list[dict[str, Any]] = []
        for raw_row in rows[1:]:
            state_val = raw_row[state_idx] if state_idx < len(raw_row) else None
            year_val = raw_row[year_idx] if year_idx < len(raw_row) else None
            # Drop empty trailing / summary-formula rows where State or Year is missing.
            if _cell_is_blank(state_val) or _cell_is_blank(year_val):
                continue
            state_str = str(state_val).strip().upper()
            if len(state_str) != 2 or not state_str.isalpha():
                continue

            for dup_idx in dup_state_idxs:
                if dup_idx < len(raw_row):
                    dup_val = raw_row[dup_idx]
                    if not _cell_is_blank(dup_val):
                        dup_str = str(dup_val).strip().upper()
                        if dup_str != state_str:
                            raise ValueError(
                                f"COVI master sheet {sheet_name!r} duplicate State column "
                                f"{dup_idx} mismatch: {dup_str!r} != {state_str!r}."
                            )

            rec: dict[str, Any] = {
                "Year": _coerce_opt_int(year_val),
                "State_Abbr": state_str,
                "state_num": (
                    _coerce_opt_int(raw_row[statenu_idx])
                    if statenu_idx is not None and statenu_idx < len(raw_row)
                    else None
                ),
                "sheet_name": clean_sheet,
                "is_covid_variant": is_covid,
            }
            for cidx, cname in col_map:
                val = raw_row[cidx] if cidx < len(raw_row) else None
                rec[cname] = None if _cell_is_blank(val) else _coerce_opt_float(val)
            sheet_records.append(rec)

        if sheet_records:
            frames.append(pd.DataFrame(sheet_records))

    if not frames:
        raise ValueError(f"No populated state-year rows found in COVI master workbook {xlsx_path}.")

    out = pd.concat(frames, ignore_index=True, sort=False)
    out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    out = normalize_year_state_keys(
        out,
        context=f"COVI master ({xlsx_path.name})",
        require_unique=not include_covid_sheet,
    )
    if include_covid_sheet:
        dup_mask = out.duplicated(subset=["Year", "State_Abbr", "sheet_name"], keep=False)
        if dup_mask.any():
            raise ValueError("COVI master contains duplicate (Year, State_Abbr, sheet_name) rows.")

    out = out.sort_values(["Year", "State_Abbr", "sheet_name"], kind="mergesort").reset_index(
        drop=True
    )

    fixed_cols = list(_COVI_MASTER_CORE_SCHEMA)
    fixed_names = {c for c, _ in fixed_cols}
    indicator_cols = sorted(c for c in out.columns if c not in fixed_names)
    schema = fixed_cols + [(c, pa.float64()) for c in indicator_cols]
    return apply_arrow_schema(out, schema)


def run(
    data_dir: Path | None = None,
    *,
    values_url: str = COVI_VALUES_URL,
    master_url: str = COVI_MASTER_URL,
    values_path: Path | None = None,
    master_path: Path | None = None,
    include_master: bool = True,
    include_covid_sheet: bool = False,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, Path]:
    """Fetch (or read cached/local) COVI 1996-2024 workbooks and write receipt-backed Parquets."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    values_out = paths.external_dir / COVI_VALUES_PARQUET_NAME
    master_out = paths.external_dir / COVI_MASTER_PARQUET_NAME

    if offline and values_path is None and not (paths.raw_dir / COVI_VALUES_FILENAME).is_file():
        verify_parquet_receipt(values_out)
        outputs: dict[str, Path] = {"covi_values": values_out}
        if include_master and master_out.is_file():
            verify_parquet_receipt(master_out)
            outputs["covi_master"] = master_out
        return outputs

    if values_path is not None:
        raw_values = Path(values_path)
        values_sha = file_sha256(raw_values)
        values_sources = [str(raw_values)]
    else:
        raw_values, values_sha = fetch_with_content_guard(
            values_url,
            paths.raw_dir / COVI_VALUES_FILENAME,
            tier=TIER,
            expected_kind="xlsx",
            transport=transport,
            offline=offline,
            label="COVI Values 1996-2024",
        )
        values_sources = [values_url]

    values_df = parse_covi_values(raw_values)
    values_pq, _ = write_parquet_with_receipt(
        values_df,
        values_out,
        source_urls=values_sources,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=values_sha,
        extra_meta={
            "cycles": sorted(int(y) for y in values_df["Year"].unique().tolist()),
            "state_count": int(values_df["State_Abbr"].nunique()),
        },
    )
    logger.success(
        f"COVI values written: {values_pq} ({len(values_df)} rows, "
        f"{values_df['State_Abbr'].nunique()} states)."
    )
    outputs = {"covi_values": values_pq}

    if include_master:
        if master_path is not None:
            raw_master = Path(master_path)
            master_sha = file_sha256(raw_master)
            master_sources = [str(raw_master)]
        else:
            raw_master, master_sha = fetch_with_content_guard(
                master_url,
                paths.raw_dir / COVI_MASTER_FILENAME,
                tier=TIER,
                expected_kind="xlsx",
                transport=transport,
                offline=offline,
                label="COVI Master 1996-2024",
            )
            master_sources = [master_url]

        master_df = parse_covi_master(raw_master, include_covid_sheet=include_covid_sheet)
        master_pq, _ = write_parquet_with_receipt(
            master_df,
            master_out,
            source_urls=master_sources,
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256=master_sha,
            extra_meta={
                "cycles": sorted(int(y) for y in master_df["Year"].unique().tolist()),
                "state_count": int(master_df["State_Abbr"].nunique()),
                "include_covid_sheet": bool(include_covid_sheet),
            },
        )
        logger.success(
            f"COVI master written: {master_pq} ({len(master_df)} rows, {master_df.shape[1]} cols)."
        )
        outputs["covi_master"] = master_pq

    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Fetch and normalize Cost of Voting Index (COVI).")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--values-path", type=Path, default=None, help="Local COVI values .xlsx.")
    parser.add_argument("--master-path", type=Path, default=None, help="Local COVI master .xlsx.")
    parser.add_argument("--no-master", action="store_true", help="Skip COVI master workbook.")
    parser.add_argument(
        "--include-covid-sheet",
        action="store_true",
        help="Include the 2020CCOVI variant sheet in COVI master output.",
    )
    parser.add_argument("--skip-downloads", action="store_true", help="Offline cached-only mode.")
    args = parser.parse_args(argv)
    run(
        data_dir=args.data_dir,
        values_path=args.values_path,
        master_path=args.master_path,
        include_master=not args.no_master,
        include_covid_sheet=args.include_covid_sheet,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
