"""Tier A connector for ``jloffredo2/state-elect-law-db`` (NCSL + Voting Rights Lab CSVs).

Fetches and cleans all 6 CSVs from ``https://github.com/jloffredo2/state-elect-law-db``:
- ``output/ncsl_2001_2010_sleg.csv`` (1999-2010 NCSL state election legislation)
- ``output/ncsl_bill_database_2011_2024.csv`` (2011-2024 NCSL state election legislation)
- ``output/ncsl_bill_database.csv`` (2025-2026 NCSL state election legislation)
- ``output/vrl_bill_database.csv`` (2020-2026 Voting Rights Lab bills)
- ``output/vrl_provisions.csv`` (VRL policy provision classifications)
- ``output/vrl_process_check.csv`` (VRL expansion/restriction process-check indicators)

Critical data-quality repairs enforced on every run:
1. **Federal Congress bill filtering:** Filters out leaked federal Congress rows whose ``STATE``
   contains congressional chamber codes (e.g. ``'S '``, ``'H '``, ``'HR'`` — 7 rows in
   ``ncsl_bill_database_2011_2024.csv``) and validates every retained state against
   ``EAVS_STATE_ABBRS``.
2. **UUID deduplication across all 6 CSVs:** Trims/normalizes ``UUID`` and deterministically
   deduplicates duplicate non-null ``UUID`` rows (preferring the latest ``LASTACTIONDATE`` and
   most populated record). Null-UUID bill rows receive deterministic synthetic IDs
   (``has_synthetic_uuid=True``), while unkeyed null-UUID rows in VRL child tables are excluded
   before joining to prevent Cartesian blowup.
3. **Orphan VRL UUID preservation:** Outer-joins deduplicated ``vrl_bill_database`` with
   ``vrl_provisions`` and ``vrl_process_check`` (``validate="one_to_one"``), preserving the 7
   orphan DC VRL UUIDs (present in provisions/process_check but missing from
   ``vrl_bill_database``) with ``has_orphan_vrl_uuid=True`` and inferring ``State_Abbr``/``Year``
   from the UUID prefix.
4. **PII-guard safe policy column naming:** Renames voter-ID policy topic flags
   (``GENERAL_VoterID``, ``VoterID``) to ``general_voter_identification_law`` and
   ``prov_voter_identification_law`` so policy flags pass the global ``voter_?id`` PII guard.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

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
from eavs.fips import EAVS_STATE_ABBRS
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, normalize_year_state_keys

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "policy/jloffredo"

JLOFFREDO_REPO_URL: str = "https://github.com/jloffredo2/state-elect-law-db"
JLOFFREDO_RAW_BASE_URL: str = (
    "https://raw.githubusercontent.com/jloffredo2/state-elect-law-db/main/output"
)

JLOFFREDO_FILES: dict[str, str] = {
    "ncsl_2001_2010": "ncsl_2001_2010_sleg.csv",
    "ncsl_2011_2024": "ncsl_bill_database_2011_2024.csv",
    "ncsl_2025_2026": "ncsl_bill_database.csv",
    "vrl_bills": "vrl_bill_database.csv",
    "vrl_provisions": "vrl_provisions.csv",
    "vrl_process_check": "vrl_process_check.csv",
}

NCSL_KEYS: tuple[str, ...] = ("ncsl_2001_2010", "ncsl_2011_2024", "ncsl_2025_2026")
VRL_KEYS: tuple[str, ...] = ("vrl_bills", "vrl_provisions", "vrl_process_check")

# Leaked congressional chamber / federal codes observed in upstream NCSL STATE column.
# Strictly disjoint from EAVS_STATE_ABBRS (never include 'SC' = South Carolina!).
FEDERAL_CHAMBER_CODES: frozenset[str] = frozenset({"H", "HR", "S", "SR", "HJ", "SJ", "US"})

# Policy topic columns whose upstream names collide with global PII token `voter_?id`.
JLOFFREDO_PII_SAFE_RENAMES: dict[str, str] = {
    "GENERAL_VoterID": "general_voter_identification_law",
    "VoterID": "prov_voter_identification_law",
}

_UUID_PREFIX_RE = re.compile(r"^([A-Z]{2})((?:19|20)\d{2})(.+)$")
_YEAR_PREFIX_RE = re.compile(r"^((?:19|20)\d{2})")

NCSL_PARQUET_NAME: str = "jloffredo_ncsl_bills.parquet"
VRL_PARQUET_NAME: str = "jloffredo_vrl_bills.parquet"
SUMMARY_PARQUET_NAME: str = "jloffredo_state_year_summary.parquet"

_JLOFFREDO_NCSL_CORE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("uuid", pa.string()),
    ("raw_uuid", pa.string()),
    ("has_synthetic_uuid", pa.bool_()),
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("source_era", pa.string()),
    ("source_file", pa.string()),
)

_JLOFFREDO_VRL_CORE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("uuid", pa.string()),
    ("raw_uuid", pa.string()),
    ("has_synthetic_uuid", pa.bool_()),
    ("has_orphan_vrl_uuid", pa.bool_()),
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("source_era", pa.string()),
    ("source_file", pa.string()),
)

_JLOFFREDO_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("ncsl_bill_count", pa.int64()),
    ("ncsl_enacted_count", pa.int64()),
    ("vrl_bill_count", pa.int64()),
    ("vrl_expansive_count", pa.int64()),
    ("vrl_restrictive_count", pa.int64()),
    ("vrl_mixed_count", pa.int64()),
    ("vrl_orphan_uuid_count", pa.int64()),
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
    "jloffredo_ncsl_bills": DatasetSpec(
        dataset_id="policy_jloffredo_ncsl_bills",
        table_name="jloffredo_ncsl_bills",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("uuid",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Harmonized NCSL state election legislation bills (1999-2026) from "
            "jloffredo2/state-elect-law-db; leaked federal Congress rows are filtered out.",
            "Deduplicated on uuid; rows lacking upstream UUID receive deterministic SYNTH_* "
            "keys flagged by has_synthetic_uuid=True.",
        ),
        description=(
            "Deduplicated NCSL state election legislation bills database (1999-2026) from "
            "jloffredo2/state-elect-law-db."
        ),
        physical_name=NCSL_PARQUET_NAME,
        tags=("policy", "jloffredo", "ncsl", "legislation"),
    ),
    "jloffredo_vrl_bills": DatasetSpec(
        dataset_id="policy_jloffredo_vrl_bills",
        table_name="jloffredo_vrl_bills",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("uuid",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Outer join of Voting Rights Lab (VRL) bills, provisions, and process-check tables "
            "(2020-2026); preserves orphan VRL UUIDs with has_orphan_vrl_uuid=True.",
        ),
        description=(
            "Voting Rights Lab (VRL) state election bills joined 1:1 with policy provision and "
            "process-check classifications."
        ),
        physical_name=VRL_PARQUET_NAME,
        tags=("policy", "jloffredo", "vrl", "legislation"),
    ),
    "jloffredo_state_year_summary": DatasetSpec(
        dataset_id="policy_jloffredo_state_year_summary",
        table_name="jloffredo_state_year_summary",
        tier=TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived state-by-calendar-year counts of NCSL bills/enactments and VRL "
            "expansive/restrictive/mixed legislation.",
        ),
        description=(
            "State-by-year summary of NCSL and Voting Rights Lab (VRL) election legislation "
            "activity derived from jloffredo2/state-elect-law-db."
        ),
        physical_name=SUMMARY_PARQUET_NAME,
        tags=("policy", "jloffredo", "legislation", "rollup"),
    ),
}


@dataclass(frozen=True)
class CleanTableResult:
    """Cleaned single-CSV table alongside deterministic audit counts."""

    df: pd.DataFrame
    raw_rows: int
    federal_bills_dropped: int
    duplicate_uuids_dropped: int
    null_uuids_synthesized: int
    null_uuids_dropped: int


def raw_file_urls(base_url: str = JLOFFREDO_RAW_BASE_URL) -> dict[str, str]:
    """Return canonical raw GitHub download URLs for all 6 ``jloffredo`` CSVs."""
    root = base_url.rstrip("/")
    return {key: f"{root}/{filename}" for key, filename in JLOFFREDO_FILES.items()}


def _extract_year_from_dates(df: pd.DataFrame) -> pd.Series:
    """Derive fallback year from ``PREFILEDATE`` / ``LASTACTIONDATE`` / ``INTRODUCEDDATE``."""
    out = pd.Series([pd.NA] * len(df), index=df.index, dtype="Int64")
    for col in ("INTRODUCEDDATE", "PREFILEDATE", "LASTACTIONDATE"):
        if col not in df.columns:
            continue
        extracted = df[col].astype("string").str.strip().str.extract(_YEAR_PREFIX_RE, expand=False)
        parsed = pd.to_numeric(extracted, errors="coerce").astype("Int64")
        out = out.fillna(parsed)
    return out


def _deduplicate_by_uuid(df: pd.DataFrame, *, uuid_col: str = "uuid") -> tuple[pd.DataFrame, int]:
    """Deterministically deduplicate non-null ``uuid`` rows, keeping latest & richest record."""
    if df.empty:
        return df.copy(), 0
    work = df.copy()
    work["_non_null_score"] = work.notna().sum(axis=1)
    if "LASTACTIONDATE" in work.columns:
        work["_sort_action_date"] = work["LASTACTIONDATE"].astype("string").fillna("")
    else:
        work["_sort_action_date"] = ""
    work["_orig_order"] = range(len(work))
    work = work.sort_values(
        by=[uuid_col, "_sort_action_date", "_non_null_score", "_orig_order"],
        ascending=[True, False, False, True],
        kind="mergesort",
    )
    before = len(work)
    deduped = work.drop_duplicates(subset=[uuid_col], keep="first")
    dropped = before - len(deduped)
    deduped = deduped.sort_values("_orig_order", kind="mergesort").drop(
        columns=["_non_null_score", "_sort_action_date", "_orig_order"]
    )
    return deduped.reset_index(drop=True), dropped


def _clean_bill_table(
    raw: pd.DataFrame,
    *,
    source_key: str,
    synth_prefix: str,
) -> CleanTableResult:
    """Filter federal bills, normalize State_Abbr/Year/uuid, and deduplicate one bill CSV."""
    df = raw.copy()
    raw_rows = len(df)
    if "STATE" not in df.columns or "UUID" not in df.columns:
        raise ValueError(f"{source_key} CSV missing required STATE/UUID columns.")

    # Strip whitespace and uppercase STATE to catch `'S '`, `'H '`, `'HR'`.
    state_clean = df["STATE"].astype("string").str.strip().str.upper()
    fed_mask = state_clean.isin(FEDERAL_CHAMBER_CODES)
    federal_dropped = int(fed_mask.sum())
    df = df.loc[~fed_mask].copy().reset_index(drop=True)
    state_clean = state_clean.loc[~fed_mask].reset_index(drop=True)

    invalid_states = sorted(set(state_clean.dropna().unique().tolist()) - set(EAVS_STATE_ABBRS))
    if invalid_states:
        raise ValueError(f"{source_key} contains unexpected non-EAVS STATE codes: {invalid_states}")

    df["State_Abbr"] = normalize_state_abbr(state_clean)
    year_series = pd.to_numeric(df["YEAR"], errors="coerce").astype("Int64")
    fallback_year = _extract_year_from_dates(df)
    df["Year"] = year_series.fillna(fallback_year).astype(pd.ArrowDtype(pa.int64()))

    uuid_clean = clean_opt_str(df["UUID"])
    null_mask = uuid_clean.isna()
    null_synth_count = int(null_mask.sum())

    synth_uuids: list[str] = []
    null_positions = df.index[null_mask].tolist()
    for ordinal, idx in enumerate(null_positions, start=1):
        st = str(df.at[idx, "State_Abbr"])
        yr = df.at[idx, "Year"]
        yr_str = str(int(yr)) if pd.notna(yr) else "NA"
        bnum = re.sub(r"\s+", "", str(df.at[idx, "BILLNUM"] or "")).upper()
        if "NCSLID" in df.columns and pd.notna(df.at[idx, "NCSLID"]):
            ncsl_id = str(df.at[idx, "NCSLID"]).strip()
            synth_uuids.append(f"SYNTH_{synth_prefix}_{ncsl_id}")
        else:
            synth_uuids.append(f"SYNTH_{synth_prefix}_{st}_{yr_str}_{bnum}_{ordinal}")

    df["raw_uuid"] = uuid_clean
    df["has_synthetic_uuid"] = null_mask.astype(bool)
    filled_uuid = uuid_clean.astype("object")
    for idx, suid in zip(null_positions, synth_uuids, strict=True):
        filled_uuid.at[idx] = suid
    df["uuid"] = clean_opt_str(pd.Series(filled_uuid, index=df.index))
    df["source_file"] = JLOFFREDO_FILES[source_key]
    df["source_era"] = source_key

    # Rename PII-colliding policy topic columns.
    rename_cols = {k: v for k, v in JLOFFREDO_PII_SAFE_RENAMES.items() if k in df.columns}
    if rename_cols:
        df = df.rename(columns=rename_cols)

    df, dup_dropped = _deduplicate_by_uuid(df, uuid_col="uuid")
    return CleanTableResult(
        df=df,
        raw_rows=raw_rows,
        federal_bills_dropped=federal_dropped,
        duplicate_uuids_dropped=dup_dropped,
        null_uuids_synthesized=null_synth_count,
        null_uuids_dropped=0,
    )


def _clean_vrl_child_table(
    raw: pd.DataFrame,
    *,
    source_key: str,
    col_prefix: str,
) -> CleanTableResult:
    """Clean & deduplicate ``vrl_provisions.csv`` or ``vrl_process_check.csv`` on ``UUID``."""
    df = raw.copy()
    raw_rows = len(df)
    if "UUID" not in df.columns:
        raise ValueError(f"{source_key} CSV missing required UUID column.")

    df["uuid"] = clean_opt_str(df["UUID"])
    null_mask = df["uuid"].isna()
    null_dropped = int(null_mask.sum())
    df = df.loc[~null_mask].copy().reset_index(drop=True)

    df, dup_dropped = _deduplicate_by_uuid(df, uuid_col="uuid")

    rename_map: dict[str, str] = {}
    for col in df.columns:
        if col in {"UUID", "uuid"}:
            continue
        safe = JLOFFREDO_PII_SAFE_RENAMES.get(col, col)
        if not safe.startswith(col_prefix):
            safe = f"{col_prefix}{safe}"
        rename_map[col] = safe
    df = df.drop(columns=["UUID"]).rename(columns=rename_map)

    return CleanTableResult(
        df=df,
        raw_rows=raw_rows,
        federal_bills_dropped=0,
        duplicate_uuids_dropped=dup_dropped,
        null_uuids_synthesized=0,
        null_uuids_dropped=null_dropped,
    )


def parse_ncsl_tables(
    csv_paths: Mapping[str, Path],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Load, clean, filter federal bills, and deduplicate all 3 NCSL CSVs into one table."""
    frames: list[pd.DataFrame] = []
    stats: dict[str, Any] = {
        "federal_bills_dropped": 0,
        "duplicate_uuids_dropped": 0,
        "null_uuids_synthesized": 0,
        "per_file": {},
    }
    for key in NCSL_KEYS:
        if key not in csv_paths:
            raise KeyError(f"Missing required NCSL CSV path for {key!r}.")
        raw = pd.read_csv(Path(csv_paths[key]), low_memory=False)
        res = _clean_bill_table(raw, source_key=key, synth_prefix=key.upper())
        frames.append(res.df)
        stats["federal_bills_dropped"] += res.federal_bills_dropped
        stats["duplicate_uuids_dropped"] += res.duplicate_uuids_dropped
        stats["null_uuids_synthesized"] += res.null_uuids_synthesized
        stats["per_file"][key] = {
            "raw_rows": res.raw_rows,
            "clean_rows": len(res.df),
            "federal_bills_dropped": res.federal_bills_dropped,
            "duplicate_uuids_dropped": res.duplicate_uuids_dropped,
            "null_uuids_synthesized": res.null_uuids_synthesized,
        }

    combined = pd.concat(frames, ignore_index=True, sort=False)
    # Cross-era UUID deduplication guarantee (should be 0 across eras, enforced anyway).
    combined, cross_dups = _deduplicate_by_uuid(combined, uuid_col="uuid")
    stats["cross_era_duplicate_uuids_dropped"] = cross_dups
    stats["duplicate_uuids_dropped"] += cross_dups
    stats["final_rows"] = len(combined)

    # Canonical front columns followed by remaining columns cleanly typed.
    front = [
        "uuid",
        "raw_uuid",
        "has_synthetic_uuid",
        "Year",
        "State_Abbr",
        "source_era",
        "source_file",
    ]
    rest = [c for c in combined.columns if c not in front and c not in {"UUID", "STATE", "YEAR"}]
    combined = combined.loc[:, front + rest]
    combined = combined.sort_values(
        ["Year", "State_Abbr", "uuid"], kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    return combined, stats


def parse_vrl_tables(
    csv_paths: Mapping[str, Path],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Clean, deduplicate, and outer-join all 3 VRL CSVs while preserving orphan VRL UUIDs."""
    for key in VRL_KEYS:
        if key not in csv_paths:
            raise KeyError(f"Missing required VRL CSV path for {key!r}.")

    bills_res = _clean_bill_table(
        pd.read_csv(Path(csv_paths["vrl_bills"]), low_memory=False),
        source_key="vrl_bills",
        synth_prefix="VRL",
    )
    prov_res = _clean_vrl_child_table(
        pd.read_csv(Path(csv_paths["vrl_provisions"]), low_memory=False),
        source_key="vrl_provisions",
        col_prefix="prov_",
    )
    proc_res = _clean_vrl_child_table(
        pd.read_csv(Path(csv_paths["vrl_process_check"]), low_memory=False),
        source_key="vrl_process_check",
        col_prefix="proc_",
    )

    bills_df = bills_res.df.copy()
    bills_df["_in_vrl_bills"] = True

    merged = bills_df.merge(prov_res.df, on="uuid", how="outer", validate="one_to_one")
    merged = merged.merge(proc_res.df, on="uuid", how="outer", validate="one_to_one")

    orphan_mask = merged["_in_vrl_bills"].isna()
    orphan_count = int(orphan_mask.sum())
    merged["has_orphan_vrl_uuid"] = orphan_mask.astype(bool)
    merged["has_synthetic_uuid"] = merged["has_synthetic_uuid"].eq(True)
    merged["source_era"] = merged["source_era"].fillna("vrl_orphan")
    merged["source_file"] = merged["source_file"].fillna(JLOFFREDO_FILES["vrl_provisions"])

    # Backfill raw_uuid, State_Abbr, Year, and BILLNUM from orphan UUID prefix (e.g. DC2021B353).
    if orphan_count > 0:
        orphan_idxs = merged.index[orphan_mask].tolist()
        for idx in orphan_idxs:
            uid = str(merged.at[idx, "uuid"])
            merged.at[idx, "raw_uuid"] = uid
            match = _UUID_PREFIX_RE.match(uid)
            if match:
                st_code, yr_str, bill_code = match.group(1), match.group(2), match.group(3)
                if st_code in EAVS_STATE_ABBRS:
                    merged.at[idx, "State_Abbr"] = st_code
                merged.at[idx, "Year"] = int(yr_str)
                if "BILLNUM" in merged.columns and pd.isna(merged.at[idx, "BILLNUM"]):
                    merged.at[idx, "BILLNUM"] = bill_code
            if "VRLRATING" in merged.columns and "prov_VRLRATING" in merged.columns:
                if pd.isna(merged.at[idx, "VRLRATING"]):
                    merged.at[idx, "VRLRATING"] = merged.at[idx, "prov_VRLRATING"]

    merged = merged.drop(columns=["_in_vrl_bills"])
    merged["State_Abbr"] = normalize_state_abbr(merged["State_Abbr"])
    merged["Year"] = pd.to_numeric(merged["Year"], errors="coerce").astype(
        pd.ArrowDtype(pa.int64())
    )

    front = [
        "uuid",
        "raw_uuid",
        "has_synthetic_uuid",
        "has_orphan_vrl_uuid",
        "Year",
        "State_Abbr",
        "source_era",
        "source_file",
    ]
    rest = [c for c in merged.columns if c not in front and c not in {"UUID", "STATE", "YEAR"}]
    merged = merged.loc[:, front + rest]
    merged = merged.sort_values(
        ["Year", "State_Abbr", "uuid"], kind="mergesort", na_position="last"
    ).reset_index(drop=True)

    stats: dict[str, Any] = {
        "orphan_vrl_uuids": orphan_count,
        "orphan_uuids_list": sorted(
            merged.loc[merged["has_orphan_vrl_uuid"], "uuid"].astype(str).tolist()
        ),
        "final_rows": len(merged),
        "per_file": {
            "vrl_bills": {
                "raw_rows": bills_res.raw_rows,
                "clean_rows": len(bills_res.df),
                "duplicate_uuids_dropped": bills_res.duplicate_uuids_dropped,
                "null_uuids_synthesized": bills_res.null_uuids_synthesized,
            },
            "vrl_provisions": {
                "raw_rows": prov_res.raw_rows,
                "clean_rows": len(prov_res.df),
                "duplicate_uuids_dropped": prov_res.duplicate_uuids_dropped,
                "null_uuids_dropped": prov_res.null_uuids_dropped,
            },
            "vrl_process_check": {
                "raw_rows": proc_res.raw_rows,
                "clean_rows": len(proc_res.df),
                "duplicate_uuids_dropped": proc_res.duplicate_uuids_dropped,
                "null_uuids_dropped": proc_res.null_uuids_dropped,
            },
        },
    }
    return merged, stats


def build_state_year_summary(ncsl_df: pd.DataFrame, vrl_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate cleaned NCSL + VRL legislation tables to a unique ``(Year, State_Abbr)`` panel."""
    ncsl_valid = ncsl_df.loc[ncsl_df["Year"].notna() & ncsl_df["State_Abbr"].notna()].copy()
    if not ncsl_valid.empty:
        status_low = (
            ncsl_valid.get("BILLSTATUS", pd.Series("", index=ncsl_valid.index))
            .astype("string")
            .str.lower()
        )
        ncsl_valid["_enacted"] = status_low.str.contains("enact|passed|law|signed", na=False)
        ncsl_agg = ncsl_valid.groupby(["Year", "State_Abbr"], as_index=False).agg(
            ncsl_bill_count=("uuid", "count"),
            ncsl_enacted_count=("_enacted", "sum"),
        )
    else:
        ncsl_agg = pd.DataFrame(
            columns=["Year", "State_Abbr", "ncsl_bill_count", "ncsl_enacted_count"]
        )

    vrl_valid = vrl_df.loc[vrl_df["Year"].notna() & vrl_df["State_Abbr"].notna()].copy()
    if not vrl_valid.empty:
        rating = (
            vrl_valid.get("VRLRATING", pd.Series("", index=vrl_valid.index))
            .astype("string")
            .str.strip()
            .str.upper()
        )
        vrl_valid["_expansive"] = rating == "E"
        vrl_valid["_restrictive"] = rating == "R"
        vrl_valid["_mixed"] = rating == "M"
        vrl_agg = vrl_valid.groupby(["Year", "State_Abbr"], as_index=False).agg(
            vrl_bill_count=("uuid", "count"),
            vrl_expansive_count=("_expansive", "sum"),
            vrl_restrictive_count=("_restrictive", "sum"),
            vrl_mixed_count=("_mixed", "sum"),
            vrl_orphan_uuid_count=("has_orphan_vrl_uuid", "sum"),
        )
    else:
        vrl_agg = pd.DataFrame(
            columns=[
                "Year",
                "State_Abbr",
                "vrl_bill_count",
                "vrl_expansive_count",
                "vrl_restrictive_count",
                "vrl_mixed_count",
                "vrl_orphan_uuid_count",
            ]
        )

    summary = ncsl_agg.merge(vrl_agg, on=["Year", "State_Abbr"], how="outer", validate="one_to_one")
    for col in (
        "ncsl_bill_count",
        "ncsl_enacted_count",
        "vrl_bill_count",
        "vrl_expansive_count",
        "vrl_restrictive_count",
        "vrl_mixed_count",
        "vrl_orphan_uuid_count",
    ):
        if col in summary.columns:
            summary[col] = pd.to_numeric(summary[col], errors="coerce").fillna(0).astype("int64")

    if summary.empty:
        return apply_arrow_schema(summary, _JLOFFREDO_SUMMARY_SCHEMA)

    summary = normalize_year_state_keys(summary, context="jloffredo summary", require_unique=True)
    summary = summary.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(summary, _JLOFFREDO_SUMMARY_SCHEMA)


def _normalize_mixed_object_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Coerce mixed-type object columns to clean Arrow strings before PyArrow Parquet write."""
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == object:
            out[col] = clean_opt_str(out[col])
    return out


def run(
    data_dir: Path | None = None,
    *,
    raw_base_url: str = JLOFFREDO_RAW_BASE_URL,
    local_dir: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, Path]:
    """Fetch (or read local) all 6 ``jloffredo`` CSVs, clean them, and write Parquets + receipts."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    ncsl_out = paths.external_dir / NCSL_PARQUET_NAME
    vrl_out = paths.external_dir / VRL_PARQUET_NAME
    summary_out = paths.external_dir / SUMMARY_PARQUET_NAME

    if (
        offline
        and local_dir is None
        and not all((paths.raw_dir / fn).is_file() for fn in JLOFFREDO_FILES.values())
    ):
        verify_parquet_receipt(ncsl_out)
        verify_parquet_receipt(vrl_out)
        verify_parquet_receipt(summary_out)
        return {"ncsl_bills": ncsl_out, "vrl_bills": vrl_out, "state_year_summary": summary_out}

    urls = raw_file_urls(raw_base_url)
    csv_paths: dict[str, Path] = {}
    raw_hashes: dict[str, str] = {}
    source_urls: dict[str, str] = {}

    for key, filename in JLOFFREDO_FILES.items():
        if local_dir is not None:
            local_path = Path(local_dir) / filename
            if not local_path.is_file():
                raise FileNotFoundError(f"Missing local jloffredo CSV: {local_path}")
            csv_paths[key] = local_path
            raw_hashes[key] = file_sha256(local_path)
            source_urls[key] = str(local_path)
        else:
            dest = paths.raw_dir / filename
            fetched_path, digest = fetch_with_content_guard(
                urls[key],
                dest,
                tier=TIER,
                expected_kind="csv",
                transport=transport,
                offline=offline,
                label=f"jloffredo {key}",
            )
            csv_paths[key] = fetched_path
            raw_hashes[key] = digest
            source_urls[key] = urls[key]

    ncsl_df, ncsl_stats = parse_ncsl_tables(csv_paths)
    vrl_df, vrl_stats = parse_vrl_tables(csv_paths)
    summary_df = build_state_year_summary(ncsl_df, vrl_df)

    ncsl_pq, _ = write_parquet_with_receipt(
        _normalize_mixed_object_cols(ncsl_df),
        ncsl_out,
        source_urls=[source_urls[k] for k in NCSL_KEYS],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={k: raw_hashes[k] for k in NCSL_KEYS},
        extra_meta=ncsl_stats,
    )
    vrl_pq, _ = write_parquet_with_receipt(
        _normalize_mixed_object_cols(vrl_df),
        vrl_out,
        source_urls=[source_urls[k] for k in VRL_KEYS],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={k: raw_hashes[k] for k in VRL_KEYS},
        extra_meta=vrl_stats,
    )
    summary_pq, _ = write_parquet_with_receipt(
        summary_df,
        summary_out,
        source_urls=[source_urls[k] for k in JLOFFREDO_FILES],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "ncsl_rows": len(ncsl_df),
            "vrl_rows": len(vrl_df),
            "federal_bills_dropped": ncsl_stats["federal_bills_dropped"],
            "orphan_vrl_uuids": vrl_stats["orphan_vrl_uuids"],
        },
    )
    logger.success(
        f"jloffredo cleaned & written: NCSL={len(ncsl_df)} rows "
        f"(dropped {ncsl_stats['federal_bills_dropped']} federal, "
        f"{ncsl_stats['duplicate_uuids_dropped']} dup UUIDs), "
        f"VRL={len(vrl_df)} rows ({vrl_stats['orphan_vrl_uuids']} orphan UUIDs preserved)."
    )
    return {
        "ncsl_bills": ncsl_pq,
        "vrl_bills": vrl_pq,
        "state_year_summary": summary_pq,
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and clean jloffredo2/state-elect-law-db NCSL + VRL CSVs."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--local-dir", type=Path, default=None, help="Local directory with 6 CSVs.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline cached-only mode.")
    args = parser.parse_args(argv)
    run(data_dir=args.data_dir, local_dir=args.local_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()
