"""Streaming PyArrow CLI to unify the 51-state 2024 precinct spine without re-downloading GIS.

Combines:
- 20 non-FL Wave-6 certified states (``precinct_canonical_crosswalk`` +
  ``precinct_block_weights_2020``), dropping the 2-county Wave-6 FL canary; and
- 31 Wave-7B expansion states (``precinct_2024_expansion`` + ``precinct_2024_block_weights`` +
  ``precinct_2024_expansion_qa.parquet``, including full 67-county PASS FL)

into single-row-group ZSTD-3 Hive-partitioned Parquets (``precinct_crosswalk_2024/`` and
``precinct_block_weights_2024/``), a unified 51-state internal
``precinct_crosswalk_2024_qa.parquet``, and a deterministic ``unification_audit_receipt.json``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
import os
from pathlib import Path

from companions.crosswalks._precinct_2024_unify import unify_precinct_2024_spine

DEFAULT_DATA_WORKSPACE = Path(
    os.environ.get(
        "EAVS_DATA_WORKSPACE",
        str(Path.home() / "Work" / "corpora" / "eavs_marts_and_odcs_2026" / "data_workspace"),
    )
)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Stream-unify 51-state 2024 precinct crosswalk, block weights, and unified QA ledger."
        )
    )
    parser.add_argument(
        "--w6-dir",
        type=Path,
        default=(
            DEFAULT_DATA_WORKSPACE / "external/companions_local/crosswalks/precinct_block_spine"
        ),
        help="Read-only Wave-6 precinct_block_spine directory.",
    )
    parser.add_argument(
        "--w7b-dir",
        type=Path,
        default=(
            DEFAULT_DATA_WORKSPACE / "external/companions_local/crosswalks/rdh_precinct_expansion"
        ),
        help="Read-only Wave-7B rdh_precinct_expansion directory.",
    )
    parser.add_argument(
        "--dim-county-parquet",
        type=Path,
        default=(DEFAULT_DATA_WORKSPACE / "enriched/companions/dimensions/dim_county_2022.parquet"),
        help="Optional read-only dim_county_2022.parquet for county FK validation.",
    )
    parser.add_argument(
        "--census-rdo-bef-parquet",
        type=Path,
        default=(
            DEFAULT_DATA_WORKSPACE
            / "external/companions_local/crosswalks/das_bluedown/"
            / "census_rdo_2027_bef_cd120_sld26.parquet"
        ),
        help=(
            "Optional Census RDO 2027 BEF Parquet used to prune uninhabited "
            "non-BEF water blocks (VAP=0, HU=0)."
        ),
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        required=True,
        help="Destination directory for unified precinct_crosswalk_2024 and block weights.",
    )
    parser.add_argument(
        "--states",
        nargs="+",
        default=None,
        help="Optional subset of 2-letter state abbreviations to unify (default: all 51).",
    )
    parser.add_argument(
        "--no-verify-inputs",
        action="store_true",
        help="Skip .sha256.json verification on input Parquets.",
    )
    parser.add_argument(
        "--no-odcs",
        action="store_true",
        help="Skip writing sibling .odcs.json contracts.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    dim_path = (
        args.dim_county_parquet
        if args.dim_county_parquet is not None and args.dim_county_parquet.is_file()
        else None
    )
    bef_path = (
        args.census_rdo_bef_parquet
        if args.census_rdo_bef_parquet is not None and args.census_rdo_bef_parquet.is_file()
        else None
    )
    receipt = unify_precinct_2024_spine(
        w6_dir=args.w6_dir,
        w7b_dir=args.w7b_dir,
        out_dir=args.out_dir,
        dim_county_parquet=dim_path,
        census_rdo_bef_parquet=bef_path,
        states=args.states,
        verify_inputs=not args.no_verify_inputs,
        write_odcs=not args.no_odcs,
    )
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
