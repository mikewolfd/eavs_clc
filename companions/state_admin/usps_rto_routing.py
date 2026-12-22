"""Pure 8-dep Tier C reader, validator, and ODCS v3.2.0 specs for USPS post-RTO routing exposure.

Consumes four zero-PII, receipt-backed Tier C Parquets produced offline by
``scripts/dreams/mail_eric_birdie/build_usps_rto_routing.py``:
1. ``usps_3d_base_service_standards_202611.parquet``:
   Exact PostalPro post-RTO ``Origin_ZIP3 x Destination_ZIP3`` First-Class Mail service
   standards effective 2026-11-01.
2. ``usps_fast_facility_routing_2026.parquet``:
   USPS FAST 5-digit ZIP to SCF/LPC/RPDC letter processing facility routing with great-circle
   miles to assigned processing hub and DMM 608.11 ``> 50 mile`` first-mile postmark-lag
   corridor flags.
3. ``usps_rto_county_exposure_2026.parquet``:
   County-level post-RTO exposure summary joining HUD ZIP/ZCTA3-to-county weights to FAST
   distance corridors, 3D inbound FCM service standards, and stratified ``IMb`` seed-probe
   sampling-frame tiers.
4. ``usps_district_tail_variance_fy21_fy26.parquet``:
   USPS Quarterly Single-Piece First-Class Mail Service Variance District ``Two-Day`` and
   ``Three-To-Five-Day`` ``% Within +1d / +2d / +3d`` tail survival metrics (FY2021 Q1 through
   FY2026 Q4) with USPS OIG ``24-143-R25`` ``40.1%`` unbarcoded visibility caveats.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
import os
from pathlib import Path
import re
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import build_state_admin_spec
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_usps_rto_routing"
CONNECTOR_TIER: ConnectorTier = "C"
CONNECTOR_SUBDIR: str = "state_admin/usps_rto_routing"

RTO_DISTANCE_THRESHOLD_MILES: float = 50.0
USPS_OIG_UNBARCODED_EXCL_PCT: float = 40.1
USPS_OIG_REPORT_ID: str = "24-143-R25"

TABLE_FILENAMES: dict[str, str] = {
    "usps_3d_base_service_standards_202611": "usps_3d_base_service_standards_202611.parquet",
    "usps_fast_facility_routing_2026": "usps_fast_facility_routing_2026.parquet",
    "usps_rto_county_exposure_2026": "usps_rto_county_exposure_2026.parquet",
    "usps_district_tail_variance_fy21_fy26": "usps_district_tail_variance_fy21_fy26.parquet",
}

VALID_RTO_RISK_TIERS: frozenset[str] = frozenset(
    {"low", "elevated", "high", "critical", "unobserved"}
)
VALID_GEO_LEVELS_VARIANCE: frozenset[str] = frozenset({"national", "area", "district"})
_ZIP3_RE = re.compile(r"^\d{3}$")
_ZIP5_RE = re.compile(r"^\d{5}$")
_FIPS5_RE = re.compile(r"^\d{5}$")
_BAD_VARIANCE_LABEL_RE = re.compile(r"(?:\bN/A\b|\d+\.\d)", re.IGNORECASE)

USPS_3D_BASE_SCHEMA: pa.Schema = pa.schema(
    [
        ("origin_zip3", pa.string()),
        ("dest_zip3", pa.string()),
        ("pri_service_standard", pa.int64()),
        ("fcm_service_standard", pa.int64()),
        ("pfc_service_standard", pa.int64()),
        ("mkt_service_standard", pa.int64()),
        ("per_service_standard", pa.int64()),
        ("pkg_service_standard", pa.int64()),
        ("gal_service_standard", pa.int64()),
        ("gah_service_standard", pa.int64()),
        ("is_same_zip3", pa.bool_()),
        ("effective_date", pa.string()),
    ]
)

USPS_FAST_ROUTING_SCHEMA: pa.Schema = pa.schema(
    [
        ("zip5", pa.string()),
        ("zip3", pa.string()),
        ("primary_county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("zip_lat", pa.float64()),
        ("zip_lon", pa.float64()),
        ("zip_centroid_source", pa.string()),
        ("processing_locale_key", pa.string()),
        ("processing_fdb_id", pa.string()),
        ("processing_nass_code", pa.string()),
        ("processing_facility_name", pa.string()),
        ("processing_facility_type", pa.string()),
        ("processing_facility_subtype", pa.string()),
        ("processing_facility_tier", pa.string()),
        ("processing_facility_city", pa.string()),
        ("processing_facility_state", pa.string()),
        ("processing_facility_zip5", pa.string()),
        ("processing_lat", pa.float64()),
        ("processing_lon", pa.float64()),
        ("processing_label", pa.string()),
        ("distance_to_processing_miles", pa.float64()),
        ("is_rto_gt50mi_corridor", pa.bool_()),
        ("is_cross_state_processing", pa.bool_()),
        ("ddu_locale_key", pa.string()),
        ("ddu_facility_subtype", pa.string()),
        ("is_sdc_delivery_unit", pa.bool_()),
    ]
)

USPS_RTO_COUNTY_EXPOSURE_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("is_ct_planning_region", pa.bool_()),
        ("zip5_count_mapped", pa.int64()),
        ("res_weighted_dist_to_hub_miles", pa.float64()),
        ("max_zip_dist_to_hub_miles", pa.float64()),
        ("min_zip_dist_to_hub_miles", pa.float64()),
        ("rto_gt50mi_res_share", pa.float64()),
        ("is_rto_gt50mi_majority_county", pa.bool_()),
        ("is_rto_gt50mi_any_corridor_county", pa.bool_()),
        ("cross_state_processing_res_share", pa.float64()),
        ("rpdc_served_res_share", pa.float64()),
        ("lpc_served_res_share", pa.float64()),
        ("sdc_delivery_res_share", pa.float64()),
        ("primary_processing_facility_name", pa.string()),
        ("primary_processing_facility_state", pa.string()),
        ("primary_processing_facility_tier", pa.string()),
        ("fcm_local_same_zip3_days", pa.float64()),
        ("fcm_instate_inbound_mean_days", pa.float64()),
        ("fcm_instate_inbound_max_days", pa.float64()),
        ("fcm_instate_inbound_gt3d_share", pa.float64()),
        ("fcm_national_inbound_mean_days", pa.float64()),
        ("imb_probe_sampling_stratum", pa.string()),
        ("rto_postmark_lag_risk_tier", pa.string()),
    ]
)

USPS_DISTRICT_TAIL_VARIANCE_SCHEMA: pa.Schema = pa.schema(
    [
        ("fiscal_year", pa.int64()),
        ("fiscal_quarter", pa.int64()),
        ("quarter_code", pa.string()),
        ("delivery_window_start", pa.string()),
        ("delivery_window_end", pa.string()),
        ("geo_level", pa.string()),
        ("area_name", pa.string()),
        ("district_name", pa.string()),
        ("two_day_within_1d_pct", pa.float64()),
        ("two_day_within_2d_pct", pa.float64()),
        ("two_day_within_3d_pct", pa.float64()),
        ("two_day_beyond_3d_tail_pct", pa.float64()),
        ("three_to_five_day_within_1d_pct", pa.float64()),
        ("three_to_five_day_within_2d_pct", pa.float64()),
        ("three_to_five_day_within_3d_pct", pa.float64()),
        ("three_to_five_day_beyond_3d_tail_pct", pa.float64()),
        ("oig_unbarcoded_excl_pct", pa.float64()),
        ("oig_caveat_report_id", pa.string()),
        ("source_pdf_filename", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "usps_3d_base_service_standards_202611": build_state_admin_spec(
        dataset_id="state_admin_usps_3d_base_service_standards_202611",
        table_name="usps_3d_base_service_standards_202611",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        primary_key=("origin_zip3", "dest_zip3"),
        caveats=(
            "Exact USPS PostalPro 3-Digit Base Service Standard Directory effective 2026-11-01 "
            "reflecting Regional Transportation Optimization (RTO) service standards.",
            "Represents published service-standard target days, not observed empirical transit "
            "performance; pair with usps_district_tail_variance_fy21_fy26 and IMb probes.",
        ),
        description=(
            "Post-RTO USPS Origin_ZIP3 x Destination_ZIP3 First-Class and Priority Mail base "
            "service standard directory (effective 2026-11-01)."
        ),
    ),
    "usps_fast_facility_routing_2026": build_state_admin_spec(
        dataset_id="state_admin_usps_fast_facility_routing_2026",
        table_name="usps_fast_facility_routing_2026",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        primary_key=("zip5",),
        relationships=(
            RelationshipSpec(
                from_columns=("primary_county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                description="Nullable HUD primary county FIPS for each 5-digit USPS ZIP.",
            ),
        ),
        concept_tags={
            "primary_county_fips_2022": "county-fips-2022",
            "processing_facility_state": "state-abbr",
            "processing_facility_zip5": "zip5",
        },
        skip_auto_links=("state_abbr",),
        caveats=(
            "Parsed from USPS FAST MAILDIRECTIONv4 fixed-width layout (LAYOUT.ZIP) joined to "
            "FACILITY.ZIP on active letter (LTRS) SCF/LPC/RPDC processing assignments.",
            "Great-circle Haversine miles measure straight-line distance from Census 2026 ZCTA "
            "centroid (with county/ZCTA3 fallback for PO-box ZIPs) to the processing plant ZIP "
            "centroid; road driving miles along rural RTO corridors are strictly >= great-circle "
            "miles, making is_rto_gt50mi_corridor a conservative lower bound on DMM 608.11 >50mi "
            "first-mile postmark-lag exposure.",
        ),
        description=(
            "USPS FAST 5-digit ZIP to assigned SCF/LPC/RPDC letter processing facility routing "
            "and great-circle distance table flagging rural >50mi RTO corridors."
        ),
    ),
    "usps_rto_county_exposure_2026": build_state_admin_spec(
        dataset_id="state_admin_usps_rto_county_exposure_2026",
        table_name="usps_rto_county_exposure_2026",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("county_fips_2022",),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="one_to_one",
                description="Foreign key to single-PK dim_county_2022.",
            ),
        ),
        concept_tags={
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "primary_processing_facility_state": "state-abbr",
        },
        caveats=(
            "Residential-ratio weighted county aggregation of FAST ZIP5 distances to processing "
            "hubs and PostalPro 3D inbound/in-state FCM service standards via HUD 2026 Q3 "
            "crosswalks.",
            "Provides the stratified sampling frame (imb_probe_sampling_stratum) for physical "
            "Intelligent Mail barcode (IMb) seed-mail transit measurement.",
        ),
        description=(
            "County-level USPS post-RTO >50mi first-mile corridor exposure, inbound FCM service "
            "standard summary, and IMb seed-probe sampling frame."
        ),
    ),
    "usps_district_tail_variance_fy21_fy26": build_state_admin_spec(
        dataset_id="state_admin_usps_district_tail_variance_fy21_fy26",
        table_name="usps_district_tail_variance_fy21_fy26",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        primary_key=("quarter_code", "geo_level", "district_name"),
        caveats=(
            "Parsed from official USPS Quarterly Single-Piece First-Class Mail Service Variance "
            "PDFs (FY2021 Q1 through FY2026 Q4). FY2021 Q1 reflects USPS's temporary 2-region / "
            "12-division reporting structure prior to the 4-area / 50-district realignment.",
            "USPS OIG Report 24-143-R25 documented that 40.1% of unbarcoded Single-Piece First-"
            "Class Mail is excluded from internal SPM transit visibility; tail variance shares "
            "therefore reflect measured barcoded/sampled mail only.",
        ),
        description=(
            "USPS District and Area Single-Piece First-Class Mail Two-Day and Three-To-Five-Day "
            "% Within +1d/+2d/+3d tail survival metrics across FY2021-FY2026."
        ),
    ),
}


@dataclass(frozen=True)
class UspsRtoIngestResult:
    """Verified Tier C USPS post-RTO routing Parquets, receipts, and ODCS contracts."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]


def validate_3d_base_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, USPS_3D_BASE_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, USPS_3D_BASE_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain="public_facility")
    if typed.empty:
        return typed
    for col in ("origin_zip3", "dest_zip3"):
        if typed[col].isna().any() or (~typed[col].astype(str).str.match(_ZIP3_RE)).any():
            raise ValueError(f"Invalid 3-digit ZIP code in {col!r}.")
    if typed.duplicated(subset=["origin_zip3", "dest_zip3"]).any():
        raise ValueError(
            "Duplicate (origin_zip3, dest_zip3) keys in usps_3d_base_service_standards."
        )
    fcm = typed["fcm_service_standard"].dropna()
    if not fcm.empty and ((fcm < 1).any() or (fcm > 30).any()):
        raise ValueError("Out-of-range fcm_service_standard days detected.")
    return typed


def validate_fast_routing_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, USPS_FAST_ROUTING_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, USPS_FAST_ROUTING_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain="public_facility")
    if typed.empty:
        return typed
    if typed["zip5"].isna().any() or (~typed["zip5"].astype(str).str.match(_ZIP5_RE)).any():
        raise ValueError("Invalid 5-digit zip5 values in usps_fast_facility_routing_2026.")
    if typed.duplicated(subset=["zip5"]).any():
        raise ValueError("Duplicate zip5 keys in usps_fast_facility_routing_2026.")
    dists = typed["distance_to_processing_miles"].dropna().astype(float)
    if not dists.empty and ((~np.isfinite(dists)).any() or (dists < 0.0).any()):
        raise ValueError("Negative or non-finite distance_to_processing_miles detected.")
    return typed


def validate_rto_county_exposure_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, USPS_RTO_COUNTY_EXPOSURE_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, USPS_RTO_COUNTY_EXPOSURE_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain="voter_aggregate")
    if typed.empty:
        return typed
    fips = typed["county_fips_2022"].astype(str)
    if typed["county_fips_2022"].isna().any() or (~fips.str.match(_FIPS5_RE)).any():
        raise ValueError("Invalid county_fips_2022 in usps_rto_county_exposure_2026.")
    if fips.str.startswith("00").any():
        raise ValueError("Unfiltered Pacific ^00 code in usps_rto_county_exposure_2026.")
    if typed.duplicated(subset=["county_fips_2022"]).any():
        raise ValueError("Duplicate county_fips_2022 keys in usps_rto_county_exposure_2026.")
    bad_tiers = set(typed["rto_postmark_lag_risk_tier"].dropna().astype(str)) - VALID_RTO_RISK_TIERS
    if bad_tiers:
        raise ValueError(f"Invalid rto_postmark_lag_risk_tier values: {sorted(bad_tiers)}")
    for scol in (
        "rto_gt50mi_res_share",
        "cross_state_processing_res_share",
        "rpdc_served_res_share",
        "lpc_served_res_share",
        "sdc_delivery_res_share",
        "fcm_instate_inbound_gt3d_share",
    ):
        vals = typed[scol].dropna().astype(float)
        if not vals.empty and ((vals < -1e-6).any() or (vals > 1.0 + 1e-6).any()):
            raise ValueError(f"Share column {scol!r} outside [0, 1].")
    return typed


def validate_district_tail_variance_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, USPS_DISTRICT_TAIL_VARIANCE_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, USPS_DISTRICT_TAIL_VARIANCE_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain="public_facility")
    if typed.empty:
        return typed
    pk_cols = ["quarter_code", "geo_level", "district_name"]
    for col in pk_cols:
        if typed[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains nulls.")
    if typed.duplicated(subset=pk_cols).any():
        raise ValueError("Duplicate PK rows in usps_district_tail_variance_fy21_fy26.")
    bad_geo = set(typed["geo_level"].astype(str)) - VALID_GEO_LEVELS_VARIANCE
    if bad_geo:
        raise ValueError(f"Invalid geo_level values: {sorted(bad_geo)}")
    for lbl_col in ("district_name", "area_name"):
        bad_lbl = typed[lbl_col].dropna().astype(str).str.contains(_BAD_VARIANCE_LABEL_RE)
        if bad_lbl.any():
            sample = typed.loc[typed[lbl_col].notna(), lbl_col][bad_lbl].iloc[0]
            raise ValueError(
                f"Malformed {lbl_col} (contains N/A or numeric token, indicating column shift): "
                f"{sample!r}"
            )
    pct_cols = (
        "two_day_within_1d_pct",
        "two_day_within_2d_pct",
        "two_day_within_3d_pct",
        "two_day_beyond_3d_tail_pct",
        "three_to_five_day_within_1d_pct",
        "three_to_five_day_within_2d_pct",
        "three_to_five_day_within_3d_pct",
        "three_to_five_day_beyond_3d_tail_pct",
    )
    for col in pct_cols:
        vals = typed[col].dropna().astype(float)
        if not vals.empty and ((vals < 0.0).any() or (vals > 100.0 + 1e-6).any()):
            raise ValueError(f"Percentage column {col!r} outside [0, 100].")
    # Monotonic survival invariant: within +1d <= within +2d <= within +3d
    for a, b, c in (
        ("two_day_within_1d_pct", "two_day_within_2d_pct", "two_day_within_3d_pct"),
        (
            "three_to_five_day_within_1d_pct",
            "three_to_five_day_within_2d_pct",
            "three_to_five_day_within_3d_pct",
        ),
    ):
        sub = typed[[a, b, c]].dropna()
        if not sub.empty:
            if (sub[a].astype(float) > sub[b].astype(float) + 0.05).any() or (
                sub[b].astype(float) > sub[c].astype(float) + 0.05
            ).any():
                raise ValueError(f"Monotonic survival violated across ({a}, {b}, {c}).")
    # Sanity check against column-shift inversions on national summary rows
    nat = typed[typed["geo_level"].astype(str) == "national"][
        ["quarter_code", "two_day_within_1d_pct", "three_to_five_day_within_1d_pct"]
    ].dropna()
    if not nat.empty:
        inverted = nat[
            nat["two_day_within_1d_pct"].astype(float)
            < nat["three_to_five_day_within_1d_pct"].astype(float)
        ]
        if not inverted.empty:
            bad_q = inverted["quarter_code"].tolist()
            raise ValueError(
                f"National Two-Day +1d < Three-To-Five-Day +1d (column shift) in quarters: {bad_q}"
            )
    return typed


def read_usps_3d_base(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_3d_base_frame(pd.read_parquet(target, engine="pyarrow"))


def read_usps_fast_routing(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_fast_routing_frame(pd.read_parquet(target, engine="pyarrow"))


def read_usps_rto_county_exposure(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_rto_county_exposure_frame(pd.read_parquet(target, engine="pyarrow"))


def read_usps_district_tail_variance(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_district_tail_variance_frame(pd.read_parquet(target, engine="pyarrow"))


def ingest_usps_rto_routing(
    input_dir: Path | None = None,
    *,
    data_dir: Path | None = None,
    verify_receipts: bool = True,
    emit_odcs: bool = True,
) -> UspsRtoIngestResult:
    """Validate and stage all four Tier C USPS post-RTO Parquets with receipts and ODCS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    source_dir = Path(input_dir).resolve() if input_dir is not None else paths.external_dir
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Missing USPS post-RTO source directory: {source_dir}")

    loaders: dict[str, tuple[Any, EntityGrain]] = {
        "usps_3d_base_service_standards_202611": (read_usps_3d_base, "public_facility"),
        "usps_fast_facility_routing_2026": (read_usps_fast_routing, "public_facility"),
        "usps_rto_county_exposure_2026": (read_usps_rto_county_exposure, "voter_aggregate"),
        "usps_district_tail_variance_fy21_fy26": (
            read_usps_district_tail_variance,
            "public_facility",
        ),
    }

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    built_contracts: dict[str, dict[str, Any]] = {}

    for tbl_name, (reader_fn, grain) in loaders.items():
        src_pq = source_dir / TABLE_FILENAMES[tbl_name]
        if not src_pq.is_file():
            raise FileNotFoundError(f"Missing required USPS post-RTO Parquet: {src_pq}")
        df = reader_fn(src_pq, verify_receipt=verify_receipts)
        out_pq, out_rec = write_parquet_with_receipt(
            df,
            paths.external_dir / TABLE_FILENAMES[tbl_name],
            source_urls=[f"usps-rto://{tbl_name}"],
            entity_grain=grain,
            tier=CONNECTOR_TIER,
            raw_sha256=file_sha256(src_pq),
        )
        artifacts[tbl_name] = out_pq
        receipts[tbl_name] = out_rec
        row_counts[tbl_name] = int(len(df))
        if emit_odcs:
            spec = DATASET_SPECS[tbl_name]
            contract = build_odcs_contract_from_parquet(out_pq, spec)
            assert_odcs_arrow_parity(out_pq, contract, table_name=tbl_name)
            odcs_contracts[tbl_name] = write_odcs_contract(
                contract, out_pq.with_suffix(".odcs.json")
            )
            built_contracts[tbl_name] = contract
        logger.info(f"Staged {tbl_name}: {len(df)} rows -> {out_pq.name}")

    if emit_odcs and built_contracts:
        assert_concept_type_consistency(built_contracts)

    return UspsRtoIngestResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Validate & stage Tier C USPS post-RTO routing tables."
    )
    ap.add_argument("--input-dir", type=Path, default=None)
    ap.add_argument("--data-dir", type=Path, default=None)
    ap.add_argument("--no-verify-receipts", action="store_true")
    ap.add_argument("--no-odcs", action="store_true")
    args = ap.parse_args(argv)
    in_dir = args.input_dir
    if in_dir is None:
        env_dir = os.environ.get("EAVS_USPS_RTO_DIR", "").strip()
        if env_dir:
            in_dir = Path(env_dir)
    ingest_usps_rto_routing(
        in_dir,
        data_dir=args.data_dir,
        verify_receipts=not args.no_verify_receipts,
        emit_odcs=not args.no_odcs,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
