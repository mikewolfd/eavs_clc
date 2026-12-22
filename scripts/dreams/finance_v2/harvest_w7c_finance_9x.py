"""Isolated offline orchestrator for Wave 7-C (`w7c_finance_9x`) live election finance harvests.

Runs all three Wave 7-C finance builders into a target output directory while enforcing a strict
>= 21.5 GiB free-disk floor and <= 300 MB transient scratch footprint via 1-archive-at-a-time
stream-and-shred:

1. ``mi_wa_va_election_coa_actuals.parquet`` + ``mi_wa_va_county_rollup.parquet``
   (MI Treasury Form F-65 Account 262, WA SAO FIT Schedule 1 BARS 514.40/514.90, VA APA Exhibit C1)
2. ``vendor_checkbooks_expanded_v2.parquet`` + ``macoupin_alliance_grant_items.parquet``
   (11 live Socrata checkbooks/contracts with Dominion/Liberty Vote lineage & zero false positives)
3. ``irs_990_election_grants_2021_2025.parquet`` + ``irs_990_funder_filings_summary.parquet`` +
   3 open Dataverse academic panels (Pope/Mohr NC, Hill CA, Ritter/Tolbert CEA Index)

Verifies every emitted Parquet against its sibling ``.sha256.json`` receipt, entity-grain PII
guard, ODCS v3.2.0 Arrow parity contract, and emits ``w7c_finance_9x_receipt.json``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil
from typing import Any

from loguru import logger
import pandas as pd

from companions.common import (
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
)
from companions.finance import irs_990_grants, mi_wa_va_coa, vendor_checkbooks_v2
from companions.odcs import assert_odcs_arrow_parity
from eavs.io import write_text_atomic

MIN_FREE_DISK_GIB: float = 21.5


def _load_valid_county_fips(dim_county_parquet: Path | None) -> frozenset[str] | None:
    if dim_county_parquet is None or not Path(dim_county_parquet).is_file():
        return None
    df = pd.read_parquet(dim_county_parquet, columns=["county_fips_2022"])
    return frozenset(df["county_fips_2022"].dropna().astype(str).str.strip().unique().tolist())


def run_w7c_harvest(
    *,
    output_dir: Path,
    raw_dir: Path,
    hud_zip_county_parquet: Path | None = None,
    dim_county_parquet: Path | None = None,
    shred_raw: bool = True,
) -> dict[str, Any]:
    """Execute all Wave 7-C live harvests, verify receipts/PII/ODCS, and write build receipt."""
    out_root = Path(output_dir).resolve()
    raw_root = Path(raw_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    raw_root.mkdir(parents=True, exist_ok=True)

    free_gib_start = assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)
    valid_county_fips = _load_valid_county_fips(dim_county_parquet)
    logger.info(
        f"Starting Wave 7-C finance harvest (disk free: {free_gib_start:.2f} GiB, "
        f"dim_county_2022={len(valid_county_fips) if valid_county_fips else 'built-in'})"
    )

    # 1. 3 New election_only uniform-COA states (MI, WA, VA).
    res_coa = mi_wa_va_coa.build_mi_wa_va_coa(
        output_dir=out_root,
        raw_dir=raw_root / "mi_wa_va_coa",
        valid_county_fips=valid_county_fips,
        shred_raw=shred_raw,
        min_free_gib=MIN_FREE_DISK_GIB,
    )

    # 2. 11 Expanded Socrata vendor checkbooks + Macoupin Alliance Grant line items.
    res_vend = vendor_checkbooks_v2.build_vendor_checkbooks_v2(
        output_dir=out_root,
        raw_dir=raw_root / "vendor_checkbooks_v2",
        valid_county_fips=valid_county_fips,
        shred_raw=shred_raw,
    )

    # 3. Post-2020 IRS 990/990-PF election grants + 3 Open Dataverse academic panels.
    res_irs = irs_990_grants.build_irs_990_and_dataverse(
        output_dir=out_root,
        raw_dir=raw_root / "irs_990_grants",
        hud_zip_county_parquet=hud_zip_county_parquet,
        valid_county_fips=valid_county_fips,
        min_free_gib=MIN_FREE_DISK_GIB,
    )

    # Clean empty transient staging dirs when shredding raw files.
    if shred_raw and raw_root.exists():
        shutil.rmtree(raw_root, ignore_errors=True)

    artifacts: list[tuple[str, Path]] = [
        ("mi_wa_va_election_coa_actuals", res_coa.actuals_parquet_path),
        ("mi_wa_va_county_rollup", res_coa.rollup_parquet_path),
        ("vendor_checkbooks_expanded_v2", res_vend.parquet_path),
        ("macoupin_alliance_grant_items", res_vend.macoupin_grant_parquet_path),
        ("irs_990_election_grants_2021_2025", res_irs.grants_parquet_path),
        ("irs_990_funder_filings_summary", res_irs.summary_parquet_path),
        ("dataverse_pope_mohr_nc_spending", res_irs.pope_mohr_parquet_path),
        ("dataverse_hill_ca_election_finance", res_irs.hill_ca_parquet_path),
        ("dataverse_ritter_tolbert_cea_index", res_irs.ritter_tolbert_parquet_path),
    ]

    verified_artifacts: dict[str, Any] = {}
    loaded_frames: dict[str, pd.DataFrame] = {}
    for name, pq_path in artifacts:
        receipt = verify_parquet_receipt(pq_path)
        df = pd.read_parquet(pq_path)
        assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=name)
        odcs_path = pq_path.with_suffix(".odcs.json")
        contract = json.loads(odcs_path.read_text(encoding="utf-8"))
        assert_odcs_arrow_parity(pq_path, contract)
        loaded_frames[name] = df
        verified_artifacts[name] = {
            "parquet": pq_path.name,
            "odcs": odcs_path.name,
            "row_count": int(len(df)),
            "col_count": int(len(df.columns)),
            "size_bytes": int(pq_path.stat().st_size),
            "parquet_sha256": receipt["parquet_sha256"],
        }

    # --- Reconciliations & Zero False-Positive Verification ---
    rollup_df = loaded_frames["mi_wa_va_county_rollup"]
    mi_county_only = rollup_df[
        (rollup_df["State_Abbr"] == "MI")
        & (rollup_df["authority_coverage_tier"] == "county_gov_only")
    ]
    mi_county_plus_muni = rollup_df[
        (rollup_df["State_Abbr"] == "MI")
        & (rollup_df["authority_coverage_tier"] == "county_plus_muni_twp_total")
    ]
    wa_rollup = rollup_df[rollup_df["State_Abbr"] == "WA"]
    va_rollup = rollup_df[rollup_df["State_Abbr"] == "VA"]

    vend_df = loaded_frames["vendor_checkbooks_expanded_v2"]
    fp_leaked = int(vend_df["vendor_raw"].map(vendor_checkbooks_v2.is_false_positive_vendor).sum())
    if fp_leaked != 0:
        raise ValueError(f"False-positive vendor leak detected: {fp_leaked} row(s)!")

    vendor_only_df = vend_df[vend_df["vendor_canonical"].notna()]
    liberty_vote_df = vend_df[vend_df["rebrand_post_oct2025_flag"] == True]  # noqa: E712
    mac_df = loaded_frames["macoupin_alliance_grant_items"]
    grants_df = loaded_frames["irs_990_election_grants_2021_2025"]
    summary_df = loaded_frames["irs_990_funder_filings_summary"]

    free_gib_end = assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    build_receipt: dict[str, Any] = {
        "stream": "W7-C",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "disk_free_gib_start": round(free_gib_start, 2),
        "disk_free_gib_end": round(free_gib_end, 2),
        "disk_floor_gib": MIN_FREE_DISK_GIB,
        "coa_states_summary": {
            "mi_years": list(res_coa.mi_years_observed),
            "wa_years": list(res_coa.wa_years_processed),
            "va_years": list(res_coa.va_years_processed),
            "actuals_rows_by_state": res_coa.state_actuals_counts,
            "rollup_rows_by_state": res_coa.state_rollup_counts,
            "mi_authority_split": {
                "county_gov_only_rows": int(len(mi_county_only)),
                "county_gov_only_usd": round(
                    float(mi_county_only["election_spend_total_usd"].sum()), 2
                ),
                "county_plus_muni_twp_rows": int(len(mi_county_plus_muni)),
                "county_plus_muni_twp_usd": round(
                    float(mi_county_plus_muni["election_spend_total_usd"].sum()), 2
                ),
                "unique_counties": int(mi_county_plus_muni["county_fips_2022"].nunique()),
            },
            "wa_summary": {
                "county_rows": int(len(wa_rollup)),
                "unfiled_county_years": int(
                    (wa_rollup["data_quality_flag"] == "non_filer_audit_missing").sum()
                ),
                "unique_counties": int(wa_rollup["county_fips_2022"].nunique()),
                "county_election_spend_usd": round(
                    float(wa_rollup["election_spend_total_usd"].fillna(0.0).sum()), 2
                ),
                "muni_reimbursement_excluded_usd": round(
                    float(wa_rollup["wa_muni_reimbursement_excluded_usd"].fillna(0.0).sum()), 2
                ),
            },
            "va_summary": {
                "locality_rows": int(len(va_rollup)),
                "unique_localities": int(va_rollup["county_fips_2022"].nunique()),
                "unique_counties": int(
                    va_rollup[va_rollup["county_fips_2022"].str[2:].astype(int) < 500][
                        "county_fips_2022"
                    ].nunique()
                ),
                "unique_independent_cities": int(
                    va_rollup[va_rollup["county_fips_2022"].str[2:].astype(int) >= 500][
                        "county_fips_2022"
                    ].nunique()
                ),
                "non_filer_rows": int(
                    (va_rollup["data_quality_flag"] == "non_filer_audit_missing").sum()
                ),
                "boe_unreported_rows": int(
                    (va_rollup["data_quality_flag"] == "boe_unreported_or_bundled").sum()
                ),
                "board_of_elections_spend_usd": round(
                    float(va_rollup["election_spend_total_usd"].fillna(0.0).sum()), 2
                ),
            },
        },
        "vendor_checkbooks_v2_summary": {
            "total_rows": int(len(vend_df)),
            "vendor_only_rows": int(len(vendor_only_df)),
            "vendor_only_total_usd": round(float(vendor_only_df["award_or_paid_usd"].sum()), 2),
            "vendor_cash_disbursement_usd": round(
                float(
                    vendor_only_df.loc[
                        vendor_only_df["award_or_paid_basis"] == "cash_disbursement",
                        "award_or_paid_usd",
                    ].sum()
                ),
                2,
            ),
            "vendor_contract_ceiling_usd": round(
                float(
                    vendor_only_df.loc[
                        vendor_only_df["award_or_paid_basis"] == "contract_ceiling_award",
                        "award_or_paid_usd",
                    ].sum()
                ),
                2,
            ),
            "liberty_vote_rebrand_rows": int(len(liberty_vote_df)),
            "liberty_vote_rebrand_usd": round(float(liberty_vote_df["award_or_paid_usd"].sum()), 2),
            "portal_row_counts": res_vend.portal_row_counts,
            "portal_usd_totals": res_vend.portal_usd_totals,
            "vendor_usd_totals": res_vend.vendor_usd_totals,
            "ct_overlap_dedup_dropped": res_vend.ct_dedup_dropped,
            "false_positives_rejected": res_vend.false_positives_rejected,
            "false_positives_leaked": fp_leaked,
            "macoupin_alliance_grant_line_items": int((~mac_df["is_summary_total"]).sum()),
            "macoupin_alliance_grant_line_items_usd": round(
                float(mac_df.loc[~mac_df["is_summary_total"], "amount_usd"].sum()), 2
            ),
        },
        "irs_990_grants_summary": {
            "total_grant_rows": int(len(grants_df)),
            "total_grant_usd": round(float(grants_df["total_grant_usd"].sum()), 2)
            if not grants_df.empty
            else 0.0,
            "government_grantee_rows": int(grants_df["is_government_grantee"].sum())
            if not grants_df.empty
            else 0,
            "county_fips_mapped_rows": int(grants_df["county_fips_2022"].notna().sum())
            if not grants_df.empty
            else 0,
            "funder_grant_totals_usd": res_irs.funder_grant_totals_usd,
            "filings_summary_rows": int(len(summary_df)),
            "xml_verified_filings_count": int(summary_df["xml_verified_ein_match"].sum())
            if not summary_df.empty
            else 0,
            "irs_teos_batch_status_counts": res_irs.irs_batch_status_counts,
        },
        "dataverse_panels_summary": {
            "pope_mohr_nc_rows": res_irs.pope_mohr_row_count,
            "hill_ca_rows": res_irs.hill_ca_row_count,
            "ritter_tolbert_cea_rows": res_irs.ritter_tolbert_row_count,
        },
        "verified_artifacts": verified_artifacts,
    }

    receipt_path = out_root / "w7c_finance_9x_receipt.json"
    write_text_atomic(json.dumps(build_receipt, indent=2, sort_keys=True) + "\n", receipt_path)
    logger.success(
        f"Wave 7-C finance harvest complete ({len(verified_artifacts)} Parquets verified, "
        f"disk free={free_gib_end:.2f} GiB) -> {receipt_path}"
    )
    return build_receipt


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run Wave 7-C live election finance harvests.")
    parser.add_argument("--output-dir", type=Path, required=True, help="Output Parquet directory.")
    parser.add_argument("--raw-dir", type=Path, required=True, help="Transient raw scratch dir.")
    parser.add_argument(
        "--hud-zip-county-parquet",
        type=Path,
        default=None,
        help="Optional local HUD USPS ZIP-to-county Parquet for unambiguous IRS 990 county FIPS.",
    )
    parser.add_argument(
        "--dim-county-parquet",
        type=Path,
        default=None,
        help="Optional dim_county_2022 / county_cvap_5yr Parquet for strict county FK validation.",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient raw downloads instead of shredding post-parse.",
    )
    args = parser.parse_args(argv)
    summary = run_w7c_harvest(
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        hud_zip_county_parquet=args.hud_zip_county_parquet,
        dim_county_parquet=args.dim_county_parquet,
        shred_raw=not args.keep_raw,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
