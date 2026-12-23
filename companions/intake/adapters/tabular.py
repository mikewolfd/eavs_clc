"""Reusable Wave 2A adapters: delimited CSV/TSV/TXT (DuckDB v2.0.0), Excel (calamine), tar.gz."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import io
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
from typing import Any

import pandas as pd

from companions.intake.schema_probe import sniff_csv_header_and_dialect
from companions.state_admin._helpers import list_excel_sheets_calamine, read_excel_calamine

_SUBTOTAL_LABEL_RE = ("total", "grand total", "subtotal", "county total", "state total")


def drop_subtotal_rows(df: pd.DataFrame, *, key_col: str | None = None) -> tuple[pd.DataFrame, int]:
    """Remove trailing/inline aggregate subtotal rows cleanly while returning count removed."""
    if df.empty:
        return df, 0
    col = key_col if key_col and key_col in df.columns else df.columns[0]
    norm = df[col].astype(str).str.strip().str.lower()
    mask = norm.isin(_SUBTOTAL_LABEL_RE) | norm.str.startswith("total ")
    dropped = int(mask.sum())
    if dropped == 0:
        return df, 0
    return df.loc[~mask].reset_index(drop=True), dropped


def csv_to_parquet_duckdb(
    csv_path: Path,
    out_parquet: Path,
    *,
    delimiter: str = "",
    skip_rows: int = 0,
    memory_limit: str = "2GB",
    threads: int = 4,
    timeout: float = 120.0,
) -> int:
    """Convert CSV/TSV/TXT(.gz) directly to ZSTD Parquet via DuckDB v2.0.0 CLI (-dark-mode).

    Returns the exact Parquet row count verified via DuckDB ``COUNT(*)``.
    """
    duckdb_bin = shutil.which("duckdb")
    if not duckdb_bin:
        raise RuntimeError("duckdb CLI not found on PATH.")
    out_parquet.parent.mkdir(parents=True, exist_ok=True)
    tmp_pq = out_parquet.with_suffix(".parquet.tmp")

    src_sql = str(csv_path.resolve()).replace("'", "''")
    dst_sql = str(tmp_pq.resolve()).replace("'", "''")
    opts = ["header=true", "all_varchar=false", "null_padding=true"]
    if delimiter:
        delim_sql = delimiter.replace("'", "''")
        opts.append(f"delim='{delim_sql}'")
    if skip_rows > 0:
        opts.append(f"skip={int(skip_rows)}")
    opts_str = ", ".join(opts)

    sql = (
        f"SET memory_limit = '{memory_limit}';\n"
        f"SET threads = {int(threads)};\n"
        "SET preserve_insertion_order = false;\n"
        f"COPY (SELECT * FROM read_csv('{src_sql}', {opts_str})) "
        f"TO '{dst_sql}' (FORMAT PARQUET, COMPRESSION ZSTD);\n"
        f"SELECT COUNT(*) AS n FROM read_parquet('{dst_sql}');\n"
    )
    proc = subprocess.run(
        [duckdb_bin, "-no-init", "-dark-mode", "-json"],
        input=sql,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if proc.returncode != 0:
        tmp_pq.unlink(missing_ok=True)
        raise RuntimeError(f"DuckDB csv_to_parquet failed: {proc.stderr.strip()}")
    tmp_pq.replace(out_parquet)
    rows = json.loads(proc.stdout.strip())
    return int(rows[0]["n"])


def read_excel_workbook_calamine(
    path: Path,
    *,
    sheets: Sequence[str] | None = None,
    skip_empty_sheets: bool = True,
) -> dict[str, pd.DataFrame]:
    """Read workbook sheets strictly via shared ``python-calamine`` helpers (never openpyxl)."""
    available = list_excel_sheets_calamine(path)
    targets = list(sheets) if sheets is not None else available
    out: dict[str, pd.DataFrame] = {}
    for sname in targets:
        if sname not in available:
            continue
        df = read_excel_calamine(path, sheet_name=sname)
        if skip_empty_sheets and df.empty:
            continue
        out[sname] = df
    return out


def stream_tar_csv_bundle(
    tar_path: Path,
    *,
    source_r2_key: str,
    member_filter: Callable[[str], bool] | None = None,
    max_members: int = 0,
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Stream CSV/TSV members inside ``.tar`` / ``.tar.gz`` without unpacking the whole archive.

    Adds ``_source_bundle_key`` and ``_source_member`` provenance columns and returns
    ``(combined_df, skipped_log)``.
    """
    frames: list[pd.DataFrame] = []
    skipped: list[dict[str, Any]] = []
    seen = 0

    with tarfile.open(tar_path, "r:*") as tf:
        for member in tf:
            if not member.isfile():
                continue
            low = member.name.lower()
            if not low.endswith((".csv", ".tsv")):
                continue
            if member_filter is not None and not member_filter(member.name):
                continue
            if max_members and seen >= max_members:
                break
            fh = tf.extractfile(member)
            if fh is None:
                continue
            raw = fh.read()
            if not raw.strip():
                skipped.append({"member": member.name, "reason": "empty"})
                continue
            try:
                head_txt = raw[:16_384].decode("utf-8-sig", errors="replace")
                delim, hdr_idx, hdr_span, _, _ = sniff_csv_header_and_dialect(head_txt)
                if hdr_span >= 3:
                    skipped.append({"member": member.name, "reason": "multirow_cvr_header"})
                    continue
                df = pd.read_csv(
                    io.BytesIO(raw),
                    sep=delim,
                    skiprows=hdr_idx,
                    dtype=str,
                    keep_default_na=False,
                    encoding="utf-8-sig",
                    encoding_errors="replace",
                )
            except Exception as exc:
                skipped.append({"member": member.name, "reason": str(exc)[:120]})
                continue
            if df.empty:
                skipped.append({"member": member.name, "reason": "zero_rows"})
                continue
            df["_source_bundle_key"] = source_r2_key
            df["_source_member"] = member.name
            df["_source_cols_json"] = json.dumps(list(df.columns))
            frames.append(df)
            seen += 1

    if not frames:
        return pd.DataFrame(), skipped
    return pd.concat(frames, ignore_index=True, sort=False), skipped
