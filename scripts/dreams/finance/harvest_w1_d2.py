"""CLI orchestrator for Wave 1 Stream W1-D2 (Dream #2) live finance harvests.

Runs all four Dream #2 companion builders into a target output directory, shreds transient
raw archives post-verification to protect the 20 GiB disk-headroom floor, and verifies
every emitted Parquet against its sibling `.sha256.json` receipt, entity-grain PII guard,
and ODCS v3.2.0 Arrow schema contract.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
from typing import Any

import pandas as pd

from companions.common import (
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
)
from companions.finance import (
    alfin_state_api,
    alfin_units,
    state_comptrollers,
    vendor_checkbooks,
)
from companions.odcs import assert_odcs_arrow_parity
from eavs.io import write_text_atomic


def run_harvest(
    *,
    output_dir: Path,
    raw_dir: Path,
    env_file: Path | None = None,
    alfin_years: Sequence[int] = alfin_units.DEFAULT_YEARS,
    state_api_years: Sequence[int] = alfin_state_api.DEFAULT_YEARS,
    ny_min_year: int = state_comptrollers.DEFAULT_NY_MIN_YEAR,
    ny_max_year: int = state_comptrollers.DEFAULT_NY_MAX_YEAR,
    shred_raw: bool = True,
) -> dict[str, Any]:
    """Execute all four Dream #2 live harvests and run end-to-end receipt/PII/ODCS checks."""
    out_root = Path(output_dir).resolve()
    raw_root = Path(raw_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    raw_root.mkdir(parents=True, exist_ok=True)
    free_gib_start = assert_disk_headroom(out_root)

    res_units = alfin_units.build_alfin_units(
        years=alfin_years,
        output_dir=out_root,
        raw_dir=raw_root / "alfin_units",
        shred_raw_zips=shred_raw,
    )
    res_state = alfin_state_api.build_alfin_state_benchmarks(
        years=state_api_years,
        output_dir=out_root,
        raw_dir=raw_root / "alfin_state_api",
        env_file=env_file,
    )
    res_comp = state_comptrollers.build_state_comptrollers(
        output_dir=out_root,
        raw_dir=raw_root / "state_comptrollers",
        ny_min_year=ny_min_year,
        ny_max_year=ny_max_year,
        shred_raw_files=shred_raw,
    )
    res_vend = vendor_checkbooks.build_vendor_checkbooks(
        output_dir=out_root,
        raw_dir=raw_root / "vendor_checkbooks",
    )

    if shred_raw:
        for p in (raw_root / "alfin_state_api").glob("*.json"):
            p.unlink(missing_ok=True)
        for p in (raw_root / "vendor_checkbooks").glob("*.json"):
            p.unlink(missing_ok=True)

    outputs = [
        ("alfin_county_units", res_units.parquet_path, res_units.odcs_path),
        ("alfin_state_benchmarks", res_state.parquet_path, res_state.odcs_path),
        ("state_comptroller_elections", res_comp.parquet_path, res_comp.odcs_path),
        ("election_vendor_checkbooks", res_vend.parquet_path, res_vend.odcs_path),
    ]

    verified: dict[str, Any] = {}
    for name, pq_path, odcs_path in outputs:
        receipt = verify_parquet_receipt(pq_path)
        df = pd.read_parquet(pq_path)
        assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=name)
        contract = json.loads(odcs_path.read_text(encoding="utf-8"))
        assert_odcs_arrow_parity(pq_path, contract)
        verified[name] = {
            "parquet": pq_path.name,
            "row_count": int(len(df)),
            "col_count": int(len(df.columns)),
            "size_bytes": int(pq_path.stat().st_size),
            "parquet_sha256": receipt["parquet_sha256"],
        }

    free_gib_end = assert_disk_headroom(out_root)
    summary: dict[str, Any] = {
        "stream": "W1-D2",
        "free_gib_start": round(free_gib_start, 2),
        "free_gib_end": round(free_gib_end, 2),
        "alfin_units_years": list(res_units.years_processed),
        "alfin_state_api_years": list(res_state.years_processed),
        "state_comptrollers_portal_counts": res_comp.portal_row_counts,
        "vendor_checkbooks_portal_counts": res_vend.portal_row_counts,
        "vendor_checkbooks_basis_counts": res_vend.basis_row_counts,
        "vendor_checkbooks_vendor_counts": res_vend.vendor_row_counts,
        "verified_artifacts": verified,
    }
    write_text_atomic(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        out_root / "w1_d2_harvest_summary.json",
    )
    return summary


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run live Wave 1 Stream W1-D2 (Dream #2) finance harvests."
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="Output Parquet directory.")
    parser.add_argument("--raw-dir", type=Path, required=True, help="Transient raw staging dir.")
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional .env file providing CENSUS_API_KEY.",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient raw downloads instead of shredding post-verification.",
    )
    args = parser.parse_args(argv)
    summary = run_harvest(
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        env_file=args.env_file,
        shred_raw=not args.keep_raw,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
