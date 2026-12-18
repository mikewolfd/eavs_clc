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
from verified_voting.config import CLEANED_DATA_DIR, ENRICHED_DATA_DIR, VV_CLEANED_DIR
from verified_voting.download import DEFAULT_YEAR

DRE_AGREEMENT_STATUSES: tuple[str, ...] = (
    "agree_paperless_dre",
    "agree_no_paperless_dre",
    "verifier_only_paperless_dre",
    "eavs_only_paperless_dre",
    "eavs_missing",
    "verifier_unmatched",
)

DRE_AUDIT_JURISDICTION_FILENAME: str = "verified_voting_dre_audit_jurisdiction.parquet"
DRE_AUDIT_STATE_FILENAME: str = "verified_voting_dre_audit_state.parquet"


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

    Note that ``eavs_paperless_dre_count`` and ``verifier_standalone_paperless_dre_count``
    in ``state_summary_df`` count **pairwise-comparable** jurisdictions (rows with
    non-null values on both sides), while ``verifier_hybrid_paperless_dre_count`` counts
    all matched jurisdictions with hybrid-only paperless DRE interfaces.
    """
    if "verifier_has_standalone_paperless_dre" not in joined_df.columns:
        raise ValueError(
            "joined_df missing required column 'verifier_has_standalone_paperless_dre'; "
            "pass the output of join_verifier_to_eavs() so standalone paperless DREs are "
            "audited separately from hybrid optical-scan/DRE systems."
        )

    working = joined_df.copy()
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

    v_standalone_bool = (
        working["verifier_has_standalone_paperless_dre"].astype("boolean").fillna(False)
    )
    if "verifier_has_paperless_dre" in working.columns:
        v_any_bool = working["verifier_has_paperless_dre"].astype("boolean").fillna(False)
        hybrid_only = v_any_bool & ~v_standalone_bool
    elif "verifier_has_hybrid_paperless_dre" in working.columns:
        v_hybrid_bool = working["verifier_has_hybrid_paperless_dre"].astype("boolean").fillna(False)
        hybrid_only = v_hybrid_bool & ~v_standalone_bool
    else:
        hybrid_only = pd.Series(False, index=working.index, dtype="boolean")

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
            "has_vvpat_gap",
            "verifier_dre_models",
            "verifier_primary_manufacturer",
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
        hybrid_count = int((matched_mask & grp["hybrid_only_paperless_dre"].fillna(False)).sum())
        summary_rows.append(
            {
                **dict(zip(group_cols, key_tuple, strict=True)),
                "eavs_jurisdictions": len(grp),
                "matched_jurisdictions": len(grp) - v_unm,
                "comparable_jurisdictions": comparable,
                "eavs_paperless_dre_count": eavs_pos,
                "verifier_standalone_paperless_dre_count": agree_pos + v_only,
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
) -> tuple[Path, Path]:
    """Join cleaned Verifier Parquet onto EAVS timeseries and write DRE audit outputs atomically."""
    from verified_voting.clean import join_verifier_to_eavs

    year_int = int(year)
    v_path = (
        Path(verifier_parquet)
        if verifier_parquet is not None
        else VV_CLEANED_DIR / f"verified_voting_{year_int}.parquet"
    )
    ts_path = (
        Path(timeseries_parquet)
        if timeseries_parquet is not None
        else CLEANED_DATA_DIR / "timeseries.parquet"
    )
    target_dir = Path(out_dir)

    verifier_df = pd.read_parquet(v_path)
    ts_df = pd.read_parquet(ts_path)
    joined = join_verifier_to_eavs(verifier_df, ts_df, year=year_int)
    jurisdiction_audit, state_summary = audit_paperless_dre(joined)

    j_path = write_parquet_atomic(
        jurisdiction_audit,
        target_dir / DRE_AUDIT_JURISDICTION_FILENAME,
        single_row_group=True,
    )
    s_path = write_parquet_atomic(
        state_summary,
        target_dir / DRE_AUDIT_STATE_FILENAME,
        single_row_group=True,
    )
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
        help="Override cleaned verified_voting_{year}.parquet input path.",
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
        help="Output directory for DRE audit Parquet files (defaults to data/enriched).",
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
