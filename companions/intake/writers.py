"""Fail-fast Silver Parquet writer with PARQUET_TABLE_COLUMNS, PII, and receipt enforcement."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    write_parquet_with_receipt,
)
from companions.intake.registry import SCHEMA_CATALOG_ARROW_SCHEMA, SCHEMA_CATALOG_COLUMNS
from eavs.io import apply_arrow_schema, write_parquet_atomic


def validate_table_columns(
    df: pd.DataFrame,
    expected_columns: Sequence[str],
    *,
    context: str,
) -> None:
    """Fail fast if any required contract column is missing or misspelled.

    Prevents silent degradation where backward-compatible readers turn typoed
    columns into all-NULL features downstream.
    """
    actual = list(df.columns)
    expected = list(expected_columns)
    missing = [c for c in expected if c not in actual]
    extra = [c for c in actual if c not in expected]
    if missing or extra:
        raise ValueError(
            f"Column contract violation for {context}: "
            f"missing={missing} extra={extra}"
        )


def write_schema_catalog(df: pd.DataFrame, out_path: Path) -> Path:
    """Write ``schema_catalog.parquet`` with centralized Arrow schema enforcement."""
    validate_table_columns(df, SCHEMA_CATALOG_COLUMNS, context=str(out_path))
    ordered = df.loc[:, list(SCHEMA_CATALOG_COLUMNS)].copy()
    typed = apply_arrow_schema(ordered, SCHEMA_CATALOG_ARROW_SCHEMA)
    return write_parquet_atomic(typed, Path(out_path), single_row_group=True)


def write_silver_parquet(
    df: pd.DataFrame,
    out_path: Path,
    *,
    expected_columns: Sequence[str],
    arrow_schema: pa.Schema | None = None,
    source_urls: Sequence[str],
    entity_grain: EntityGrain = "voter_aggregate",
    tier: ConnectorTier = "C",
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    """Validate column contract + PII gate, enforce Arrow schema, and emit Parquet + receipt."""
    validate_table_columns(df, expected_columns, context=str(out_path))
    ordered = df.loc[:, list(expected_columns)].copy()
    assert_entity_grain_pii_clean(ordered, entity_grain=entity_grain, context=str(out_path))
    if arrow_schema is not None:
        ordered = apply_arrow_schema(ordered, arrow_schema)
    return write_parquet_with_receipt(
        ordered,
        out_path,
        source_urls=source_urls,
        entity_grain=entity_grain,
        tier=tier,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
