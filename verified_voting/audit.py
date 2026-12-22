"""Paperless DRE cross-audit (Verified Voting Verifier vs. EAVS Section F).

Audit methodology:
- ``audit_paperless_dre`` evaluates primary agreement strictly against Verified Voting
  Verifier **standalone** paperless DREs (``verifier_has_standalone_paperless_dre``)
  versus EAVS ``drenovvpat_use == 1`` across 6 canonical classes. Hybrid-only optical
  scan/assistive DRE interfaces without VVPAT (notably Oklahoma's 77 counties deploying
  Hart InterCivic ``eScan A/T`` ``Hybrid Optical Scan/DRE``) are explicitly separated
  via jurisdiction-level ``hybrid_only_paperless_dre`` and state-level
  ``verifier_hybrid_paperless_dre_count`` rather than misgraded as standalone DRE
  discrepancies.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.io import apply_arrow_schema, write_parquet_atomic
from verified_voting.clean import join_verifier_to_eavs
from verified_voting.config import (
    CLEANED_DATA_DIR,
    EAVS_DRE_AUDIT_SKIP_YEARS,
    ENRICHED_DATA_DIR,
    dre_audit_paths,
    verifier_parquet_path,
)
from verified_voting.download import DEFAULT_YEAR

DRE_AGREEMENT_STATUSES: tuple[str, ...] = (
    "agree_paperless_dre",
    "agree_no_paperless_dre",
    "verifier_only_paperless_dre",
    "eavs_only_paperless_dre",
    "eavs_missing",
    "verifier_unmatched",
)


def is_dre_audit_supported_year(year: int) -> bool:
    """Return False for cycles without an EAVS paperless DRE denominator (2006 and 2026)."""
    return int(year) not in EAVS_DRE_AUDIT_SKIP_YEARS


def audit_paperless_dre(joined_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Cross-audit Verifier **standalone** paperless DREs vs EAVS ``drenovvpat_use == 1``.

    Returns ``(jurisdiction_audit_df, state_summary_df)``. Primary agreement metrics
    (``dre_agreement_status``, ``discrepancy_count``, ``overall_agreement_rate``,
    ``eavs_positive_agreement_rate``, and ``verifier_standalone_paperless_dre_count``)
    are evaluated strictly against ``verifier_has_standalone_paperless_dre`` (raising
    ``ValueError`` fail-closed if that column is absent).

    Hybrid-only optical-scan/assistive-DRE interfaces without VVPAT (such as Oklahoma's
    77 counties using Hart InterCivic ``eScan A/T`` ``Hybrid Optical Scan/DRE``) are
    explicitly separated via jurisdiction-level ``hybrid_only_paperless_dre``
    (``verifier_has_paperless_dre & ~verifier_has_standalone_paperless_dre``, nulls
    treated as ``False``) and state-level ``verifier_hybrid_paperless_dre_count``
    (count of matched jurisdictions with ``hybrid_only_paperless_dre == True``).

    Note that ``eavs_paperless_dre_count`` in ``state_summary_df`` counts EAVS
    paperless DRE jurisdictions across **pairwise-comparable** rows and emits ``<NA>``
    (nullable ``int64``) when ``comparable_jurisdictions == 0`` (e.g., states where EAVS
    equipment fields are all ``-99``), while both ``verifier_standalone_paperless_dre_count``
    and ``verifier_hybrid_paperless_dre_count`` count across all ``matched_jurisdictions``.
    """
    if "verifier_has_standalone_paperless_dre" not in joined_df.columns:
        raise ValueError(
            "joined_df missing required column 'verifier_has_standalone_paperless_dre'; "
            "pass the output of join_verifier_to_eavs() so standalone paperless DREs are "
            "audited separately from hybrid optical-scan/DRE systems."
        )

    working = joined_df.copy()
    if "Year" in working.columns and not working.empty:
        year_num = pd.to_numeric(working["Year"], errors="coerce")
        skip_mask = year_num.isin(EAVS_DRE_AUDIT_SKIP_YEARS)
        if skip_mask.any():
            skipped_years = sorted(int(y) for y in year_num[skip_mask].dropna().unique().tolist())
            logger.warning(
                f"Skipping EAVS paperless DRE cross-audit for {int(skip_mask.sum()):,} row(s) "
                f"in unsupported year(s) {skipped_years} (no EAVS DRE denominator)."
            )
            working = working.loc[~skip_mask].copy()

    if "drenovvpat_use" in working.columns:
        eavs_raw = pd.to_numeric(working["drenovvpat_use"], errors="coerce")
        eavs_clean = eavs_raw.where(eavs_raw.isin([0, 1]))
    else:
        eavs_clean = pd.Series(np.nan, index=working.index, dtype="float64")

    v_standalone = working["verifier_has_standalone_paperless_dre"].tolist()
    statuses: list[str] = []
    for e_val, v_val in zip(eavs_clean.tolist(), v_standalone, strict=True):
        if v_val is None or pd.isna(v_val):
            statuses.append("verifier_unmatched")
        elif e_val is None or pd.isna(e_val):
            statuses.append("eavs_missing")
        else:
            e_flag, v_flag = int(e_val) == 1, bool(v_val)
            if e_flag and v_flag:
                statuses.append("agree_paperless_dre")
            elif not e_flag and not v_flag:
                statuses.append("agree_no_paperless_dre")
            elif not e_flag and v_flag:
                statuses.append("verifier_only_paperless_dre")
            else:
                statuses.append("eavs_only_paperless_dre")

    v_standalone_bool = working["verifier_has_standalone_paperless_dre"].astype("boolean")
    if "verifier_has_paperless_dre" in working.columns:
        v_any_bool = working["verifier_has_paperless_dre"].astype("boolean")
        obs = v_any_bool.notna() & v_standalone_bool.notna()
        hybrid_only = pd.Series(pd.NA, index=working.index, dtype="boolean")
        hybrid_only.loc[obs] = v_any_bool.loc[obs].astype("bool") & (
            ~v_standalone_bool.loc[obs].astype("bool")
        )
    elif "verifier_has_hybrid_paperless_dre" in working.columns:
        v_hybrid_bool = working["verifier_has_hybrid_paperless_dre"].astype("boolean")
        obs = v_hybrid_bool.notna() & v_standalone_bool.notna()
        hybrid_only = pd.Series(pd.NA, index=working.index, dtype="boolean")
        hybrid_only.loc[obs] = v_hybrid_bool.loc[obs].astype("bool") & (
            ~v_standalone_bool.loc[obs].astype("bool")
        )
    else:
        hybrid_only = pd.Series(pd.NA, index=working.index, dtype="boolean")
        hybrid_only.loc[v_standalone_bool.notna()] = False

    keep_cols = [
        c
        for c in (
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "Jurisdiction_Name",
            "fips_10_digit",
            "verifier_jurisdiction",
            "verifier_join_method",
            "drenovvpat_use",
            "verifier_has_paperless_dre",
            "verifier_has_standalone_paperless_dre",
            "verifier_has_hybrid_paperless_dre",
            "verifier_dre_models",
        )
        if c in working.columns
    ]
    jurisdiction_audit = working[keep_cols].copy()
    jurisdiction_audit["hybrid_only_paperless_dre"] = hybrid_only.astype(pd.ArrowDtype(pa.bool_()))
    jurisdiction_audit["dre_agreement_status"] = pd.Series(
        statuses, index=jurisdiction_audit.index, dtype=pd.ArrowDtype(pa.string())
    )

    group_cols = [c for c in ("Year", "State_Abbr") if c in jurisdiction_audit.columns]
    summary_schema: list[tuple[str, pa.DataType]] = [
        *((("Year", pa.int64()),) if "Year" in group_cols else ()),
        *((("State_Abbr", pa.string()),) if "State_Abbr" in group_cols else ()),
        ("eavs_jurisdictions", pa.int64()),
        ("matched_jurisdictions", pa.int64()),
        ("comparable_jurisdictions", pa.int64()),
        ("eavs_paperless_dre_count", pa.int64()),
        ("verifier_standalone_paperless_dre_count", pa.int64()),
        ("verifier_hybrid_paperless_dre_count", pa.int64()),
        *((status, pa.int64()) for status in DRE_AGREEMENT_STATUSES),
        ("discrepancy_count", pa.int64()),
        ("overall_agreement_rate", pa.float64()),
        ("eavs_positive_agreement_rate", pa.float64()),
    ]
    if not group_cols or jurisdiction_audit.empty:
        return jurisdiction_audit, apply_arrow_schema(pd.DataFrame(), summary_schema)

    summary_rows: list[dict[str, Any]] = []
    for key, grp in jurisdiction_audit.groupby(group_cols, dropna=False, sort=True):
        key_tuple = key if isinstance(key, tuple) else (key,)
        counts = grp["dre_agreement_status"].value_counts().to_dict()
        agree_pos = int(counts.get("agree_paperless_dre", 0))
        agree_neg = int(counts.get("agree_no_paperless_dre", 0))
        v_only = int(counts.get("verifier_only_paperless_dre", 0))
        e_only = int(counts.get("eavs_only_paperless_dre", 0))
        e_miss = int(counts.get("eavs_missing", 0))
        v_unm = int(counts.get("verifier_unmatched", 0))
        comparable = agree_pos + agree_neg + v_only + e_only
        eavs_pos = agree_pos + e_only
        matched_mask = grp["dre_agreement_status"] != "verifier_unmatched"
        standalone_count = int(
            (
                matched_mask
                & grp["verifier_has_standalone_paperless_dre"].astype("boolean").fillna(False)
            ).sum()
        )
        hybrid_count = int((matched_mask & grp["hybrid_only_paperless_dre"].fillna(False)).sum())
        summary_rows.append(
            {
                **dict(zip(group_cols, key_tuple, strict=True)),
                "eavs_jurisdictions": len(grp),
                "matched_jurisdictions": len(grp) - v_unm,
                "comparable_jurisdictions": comparable,
                "eavs_paperless_dre_count": eavs_pos if comparable > 0 else pd.NA,
                "verifier_standalone_paperless_dre_count": standalone_count,
                "verifier_hybrid_paperless_dre_count": hybrid_count,
                "agree_paperless_dre": agree_pos,
                "agree_no_paperless_dre": agree_neg,
                "verifier_only_paperless_dre": v_only,
                "eavs_only_paperless_dre": e_only,
                "eavs_missing": e_miss,
                "verifier_unmatched": v_unm,
                "discrepancy_count": v_only + e_only,
                "overall_agreement_rate": (
                    (agree_pos + agree_neg) / comparable if comparable > 0 else np.nan
                ),
                "eavs_positive_agreement_rate": agree_pos / eavs_pos if eavs_pos > 0 else np.nan,
            }
        )
    return jurisdiction_audit, apply_arrow_schema(pd.DataFrame(summary_rows), summary_schema)


def run_dre_audit(
    *,
    year: int = DEFAULT_YEAR,
    verifier_parquet: Path | None = None,
    timeseries_parquet: Path | None = None,
    out_dir: Path = ENRICHED_DATA_DIR,
) -> tuple[Path, Path] | None:
    """Join cleaned Verifier Parquet onto EAVS timeseries and write year-scoped DRE audits.

    Skips cycles with no EAVS paperless DRE denominator (``2006`` and ``2026``), logging a
    warning and returning ``None`` without writing audit Parquets.
    """
    year_int = int(year)
    if not is_dre_audit_supported_year(year_int):
        logger.warning(
            f"Skipping EAVS paperless DRE cross-audit for year={year_int}: "
            f"no EAVS DRE denominator for years {sorted(EAVS_DRE_AUDIT_SKIP_YEARS)}."
        )
        return None

    v_path = (
        Path(verifier_parquet) if verifier_parquet is not None else verifier_parquet_path(year_int)
    )
    ts_path = (
        Path(timeseries_parquet)
        if timeseries_parquet is not None
        else CLEANED_DATA_DIR / "timeseries.parquet"
    )

    verifier_df = pd.read_parquet(v_path)
    ts_df = pd.read_parquet(ts_path)
    joined = join_verifier_to_eavs(verifier_df, ts_df, year=year_int)
    jurisdiction_audit, state_summary = audit_paperless_dre(joined)

    j_target, s_target = dre_audit_paths(year_int, out_dir=out_dir)
    j_path = write_parquet_atomic(jurisdiction_audit, j_target, single_row_group=True)
    s_path = write_parquet_atomic(state_summary, s_target, single_row_group=True)
    logger.success(
        f"Saved Verified Voting {year_int} DRE audit: "
        f"{len(jurisdiction_audit):,} jurisdiction rows -> {j_path}; "
        f"{len(state_summary):,} state rows -> {s_path}."
    )
    return j_path, s_path


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run the Verified Voting vs. EAVS paperless DRE cross-audit."
    )
    parser.add_argument(
        "--year",
        type=int,
        default=DEFAULT_YEAR,
        help=f"Election year to audit (default: {DEFAULT_YEAR}).",
    )
    parser.add_argument(
        "--verifier-parquet",
        type=Path,
        default=None,
        help=(
            "Override cleaned verified_voting_{year}.parquet input path "
            "(defaults to data/external/verified_voting/verified_voting_{year}.parquet)."
        ),
    )
    parser.add_argument(
        "--timeseries-parquet",
        type=Path,
        default=None,
        help="Override cleaned EAVS timeseries.parquet input path.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=ENRICHED_DATA_DIR,
        help=(
            "Output directory for year-scoped DRE audit Parquet files (defaults to data/enriched)."
        ),
    )
    args = parser.parse_args(argv)
    run_dre_audit(
        year=args.year,
        verifier_parquet=args.verifier_parquet,
        timeseries_parquet=args.timeseries_parquet,
        out_dir=args.out_dir,
    )


if __name__ == "__main__":
    main()
