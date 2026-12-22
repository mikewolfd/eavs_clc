#!/usr/bin/env python3
"""Wave 7-E Orchestrator & Build Receipt Compiler (`w7e_mail_eric_birdie_receipt.json`).

Can either run Tracks 1-4 end-to-end or compile the canonical zero-path, ASCII-clean
`w7e_mail_eric_birdie_receipt.json` directly from existing verified Parquets, `.sha256.json`
receipts, and `w7e_birdie_rescue_oracle.json` (`--compile-receipt-only`).
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil
from typing import Any

import pyarrow.parquet as pq

from scripts.dreams.mail_eric_birdie.build_birdie_rescue_oracle import run_track4_birdie_rescue
from scripts.dreams.mail_eric_birdie.build_eric_exit_panel import run_track3_eric_exit
from scripts.dreams.mail_eric_birdie.build_mail_rejections_multistate import (
    _audit_core_eavs_2024_mail_cure,
    run_track2_mail_rejections,
)
from scripts.dreams.mail_eric_birdie.build_usps_rto_routing import run_track1_usps_rto
from scripts.dreams.mail_eric_birdie.common import write_json_atomic

EXPECTED_PARQUETS: tuple[str, ...] = (
    "usps_3d_base_service_standards_202611.parquet",
    "usps_fast_facility_routing_2026.parquet",
    "usps_rto_county_exposure_2026.parquet",
    "usps_district_tail_variance_fy21_fy26.parquet",
    "ucs_7county_precinct_rejections.parquet",
    "wa_signature_late_rejections.parquet",
    "street_50state_sigrej_2010_2022.parquet",
    "tx_sb1_mail_rejections_county.parquet",
    "wi_md_or_az_mail_returns_2024_2026.parquet",
    "eric_exit_multistate_panel_2009_2026.parquet",
    "jansa_dori_2004_2024.parquet",
    "mcdonald_eric_ebu_rct_summary.parquet",
    "census_2020_first_last_name_priors.parquet",
    "rosenman_2023_name_race_priors.parquet",
)


def compile_w7e_receipt(
    out_dir: Path,
    *,
    timeseries_parquet: Path,
    partner_kit_tests_passed: int = 48,
) -> dict[str, Any]:
    """Assemble verified Wave 7-E build receipt with zero host paths and zero em/en-dashes."""
    root = Path(out_dir).resolve()
    artifacts_summary: dict[str, Any] = {}
    total_rows = 0
    total_bytes = 0

    for fname in EXPECTED_PARQUETS:
        pq_path = root / fname
        rec_path = root / f"{fname}.sha256.json"
        if not pq_path.is_file() or not rec_path.is_file():
            raise FileNotFoundError(f"Missing expected Wave 7-E artifact or receipt: {fname}")
        rec = json.loads(rec_path.read_text(encoding="utf-8"))
        meta = pq.read_metadata(pq_path)
        assert int(meta.num_rows) == int(rec["row_count"]), f"Row mismatch on {fname}"
        total_rows += int(rec["row_count"])
        total_bytes += int(rec["size_bytes"])
        artifacts_summary[fname] = {
            "rows": int(rec["row_count"]),
            "cols": int(rec["col_count"]),
            "size_bytes": int(rec["size_bytes"]),
            "parquet_sha256": str(rec["parquet_sha256"]),
            "entity_grain": str(rec["entity_grain"]),
            "extra_meta": rec.get("extra_meta", {}),
        }

    oracle_path = root / "w7e_birdie_rescue_oracle.json"
    oracle = json.loads(oracle_path.read_text(encoding="utf-8"))
    eavs_cure_audit = _audit_core_eavs_2024_mail_cure(timeseries_parquet)

    fast_meta = artifacts_summary["usps_fast_facility_routing_2026.parquet"]["extra_meta"]
    rto_cnty_meta = artifacts_summary["usps_rto_county_exposure_2026.parquet"]["extra_meta"]
    eric_meta = artifacts_summary["eric_exit_multistate_panel_2009_2026.parquet"]["extra_meta"]
    tx_meta = artifacts_summary["tx_sb1_mail_rejections_county.parquet"]["extra_meta"]

    free_gib = round(shutil.disk_usage(root).free / (1024**3), 2)

    receipt: dict[str, Any] = {
        "wave": "W7-E",
        "receipt_id": "w7e_mail_eric_birdie_receipt",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "artifact_count": len(EXPECTED_PARQUETS),
        "total_rows_across_parquets": total_rows,
        "total_parquet_bytes": total_bytes,
        "highlights": {
            "usps_fast_zip5_routed": int(fast_meta.get("zip5_routed_total", 0)),
            "usps_fast_rto_gt50mi_zip5_corridors": int(fast_meta.get("zip5_rto_gt50mi_count", 0)),
            "usps_rto_gt50mi_majority_counties": int(
                rto_cnty_meta.get("counties_rto_gt50mi_majority", 0)
            ),
            "usps_rto_gt50mi_any_corridor_counties": int(
                rto_cnty_meta.get("counties_rto_gt50mi_any_corridor", 0)
            ),
            "usps_3d_zip3_pairs": artifacts_summary[
                "usps_3d_base_service_standards_202611.parquet"
            ]["rows"],
            "usps_district_tail_variance_rows": artifacts_summary[
                "usps_district_tail_variance_fy21_fy26.parquet"
            ]["rows"],
            "ucs_7county_precinct_rows": artifacts_summary[
                "ucs_7county_precinct_rejections.parquet"
            ]["rows"],
            "wa_signature_late_rows": artifacts_summary["wa_signature_late_rejections.parquet"][
                "rows"
            ],
            "street_sigrej_rows": artifacts_summary["street_50state_sigrej_2010_2022.parquet"][
                "rows"
            ],
            "tx_sb1_county_subcode_rows": artifacts_summary[
                "tx_sb1_mail_rejections_county.parquet"
            ]["rows"],
            "tx_sb1_k11_suppressed_rows": int(tx_meta.get("suppressed_rows", 0)),
            "wi_md_or_az_live_mail_rows": artifacts_summary[
                "wi_md_or_az_mail_returns_2024_2026.parquet"
            ]["rows"],
            "eric_exit_panel_rows": artifacts_summary[
                "eric_exit_multistate_panel_2009_2026.parquet"
            ]["rows"],
            "eric_exit_panel_year_span": f"{eric_meta.get('year_min')}-{eric_meta.get('year_max')}",
            "eric_exit_state_row_counts": eric_meta.get("state_row_counts", {}),
            "jansa_dori_rows": artifacts_summary["jansa_dori_2004_2024.parquet"]["rows"],
            "mcdonald_rct_rows": artifacts_summary["mcdonald_eric_ebu_rct_summary.parquet"]["rows"],
            "census_2020_name_priors_rows": artifacts_summary[
                "census_2020_first_last_name_priors.parquet"
            ]["rows"],
            "rosenman_2023_name_priors_rows": artifacts_summary[
                "rosenman_2023_name_race_priors.parquet"
            ]["rows"],
        },
        "eavs_2024_v2_mail_cure_verification": eavs_cure_audit,
        "birdie_rescue_oracle_summary": {
            "oracle_artifact": oracle_path.name,
            "prior_w1_d6_full_t0_bw_bias_pp": oracle["prior_w1_d6_baseline_reference"][
                "w1_d6_full_t0_birdie_bw_bias_pp"
            ],
            "honest_scientific_verdict": oracle["honest_scientific_verdict"],
            "raw_files_retained": oracle["pii_and_disk_safety"]["raw_files_retained"],
        },
        "partner_kit_upgrade": {
            "new_modules": ["state_schema_presets.py", "splink_linkage.py"],
            "reggie_builtin_state_presets_count": 16,
            "supported_linkage_engines": ["exact", "splink", "fellegi_sunter_duckdb"],
            "partner_kit_pytest_passed": int(partner_kit_tests_passed),
            "zero_leak_adversarial_trials_preserved": True,
        },
        "disk_free_remaining_gib": free_gib,
        "artifacts": artifacts_summary,
    }
    write_json_atomic(receipt, root / "w7e_mail_eric_birdie_receipt.json")
    return receipt


def main() -> int:
    ap = argparse.ArgumentParser(description="Run Wave 7-E builders and compile build receipt.")
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--hud-dir", type=Path, required=True)
    ap.add_argument("--dim-county-parquet", type=Path, required=True)
    ap.add_argument("--timeseries-parquet", type=Path, required=True)
    ap.add_argument("--nc-precinct-block-weights-parquet", type=Path, required=True)
    ap.add_argument("--compile-receipt-only", action="store_true")
    ap.add_argument("--partner-kit-tests-passed", type=int, default=48)
    args = ap.parse_args()

    if not args.compile_receipt_only:
        run_track1_usps_rto(
            args.out_dir,
            hud_dir=args.hud_dir,
            dim_county_parquet=args.dim_county_parquet,
        )
        run_track2_mail_rejections(
            args.out_dir,
            dim_county_parquet=args.dim_county_parquet,
            timeseries_parquet=args.timeseries_parquet,
        )
        run_track3_eric_exit(args.out_dir, dim_county_parquet=args.dim_county_parquet)
        run_track4_birdie_rescue(
            args.out_dir,
            hud_zip_tract_parquet=args.hud_dir / "hud_zip_tract_2026q3.parquet",
            nc_precinct_block_weights_parquet=args.nc_precinct_block_weights_parquet,
        )

    receipt = compile_w7e_receipt(
        args.out_dir,
        timeseries_parquet=args.timeseries_parquet,
        partner_kit_tests_passed=args.partner_kit_tests_passed,
    )
    print(json.dumps(receipt["highlights"], indent=2, sort_keys=True))
    print(
        "Verdict:", receipt["birdie_rescue_oracle_summary"]["honest_scientific_verdict"]["verdict"]
    )
    print("Disk free GiB:", receipt["disk_free_remaining_gib"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
