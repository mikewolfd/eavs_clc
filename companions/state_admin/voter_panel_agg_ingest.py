"""Pure 8-dep Tier C Parquet/receipt reader & validator for k >= 11 voter-panel churn aggregates.

Consumes zero-PII, receipt-backed 1D/2D county voter-roll transition Parquets produced either
offline by the Standalone Partner DuckDB Kit (``kits/voter_panel_partner_kit/``) or by Wave 2
Tier 1 sentinel-panel aggregators, strictly without importing ``duckdb`` or touching raw voter
files.

Fail-closed invariants enforced on every read and ingest:
1. Sibling ``.sha256.json`` provenance receipt integrity (:func:`verify_parquet_receipt`).
2. Strict positive column allowlist (:func:`project_allowlist_columns`) and
   ``voter_aggregate`` PII cleanliness (:func:`assert_entity_grain_pii_clean`).
3. Minimum unsuppressed non-zero cell gate ``min_unsuppressed_cell >= 11``:
   - Unsuppressed cells MUST be ``0`` or ``>= min_cell_k`` (default 11).
   - Suppressed cells MUST have ``voter_count is NULL`` and ``voter_churn_rate is NULL``.
   - Published ``county_t0_total`` values MUST be ``>= min_cell_k``.
   - Within every stratum sharing a published total, a single isolated suppressed cell
     (``|S| == 1``) is rejected as a subtraction leak.
4. Utah privacy-tier guardrail (MN2): rejects any row referencing ``voters_removed_at_risk`` or
   protected/at-risk voter privacy tiers.
5. Explicit derived-data license validation (``CC0-1.0`` or ``CC-BY-NC-4.0``) keeping non-commercial
   voter-file aggregates cleanly separated from the MIT code license.
6. ODCS v3.2.0 (``urn:ddk:odcs:arrow-declaration:3``) Arrow schema parity verification.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import build_state_admin_spec
from eavs.io import apply_arrow_schema

CONNECTOR_NAME: str = "state_admin_voter_panel_agg"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/voter_panel_agg"

MIN_UNSUPPRESSED_CELL_K: int = 11
ALLOWED_DATA_LICENSES: frozenset[str] = frozenset({"CC0-1.0", "CC-BY-NC-4.0"})
ALLOWED_COHORT_GROUPS: frozenset[str] = frozenset({"t0_panel", "t1_entrants"})

# Utah MN2 protected privacy-tier substrings that MUST NEVER appear in public churn tables.
FORBIDDEN_PROTECTED_TOKENS: tuple[str, ...] = (
    "voters_removed_at_risk",
    "at_risk",
    "at-risk",
    "safe_at_home",
    "address_confidentiality",
)

TABLE_FILENAMES: dict[str, str] = {
    "county_status_transitions": "county_status_transitions.parquet",
    "county_age_transitions": "county_age_transitions.parquet",
    "county_party_transitions": "county_party_transitions.parquet",
    "county_race_transitions": "county_race_transitions.parquet",
}

REQUIRED_TABLES: tuple[str, ...] = (
    "county_status_transitions",
    "county_age_transitions",
    "county_party_transitions",
)
OPTIONAL_TABLES: tuple[str, ...] = ("county_race_transitions",)

_COUNTY_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="eavs_geo_bridge",
    to_columns=("county_fips_2022",),
    relationship_type="project_rule",
    description="County join via eavs_geo_bridge (5-digit Census 2022 FIPS).",
)

COUNTY_STATUS_TRANSITIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("snapshot_t0_date", pa.string()),
    ("snapshot_t1_date", pa.string()),
    ("cohort_group", pa.string()),
    ("status_transition", pa.string()),
    ("voter_count", pa.int64()),
    ("is_suppressed", pa.bool_()),
    ("suppression_role", pa.string()),
    ("county_t0_total", pa.int64()),
    ("voter_churn_rate", pa.float64()),
    ("data_license", pa.string()),
)

COUNTY_AGE_TRANSITIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("snapshot_t0_date", pa.string()),
    ("snapshot_t1_date", pa.string()),
    ("cohort_group", pa.string()),
    ("age_band_5yr", pa.string()),
    ("status_transition", pa.string()),
    ("voter_count", pa.int64()),
    ("is_suppressed", pa.bool_()),
    ("suppression_role", pa.string()),
    ("county_t0_total", pa.int64()),
    ("voter_churn_rate", pa.float64()),
    ("data_license", pa.string()),
)

COUNTY_PARTY_TRANSITIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("snapshot_t0_date", pa.string()),
    ("snapshot_t1_date", pa.string()),
    ("cohort_group", pa.string()),
    ("party_bucket", pa.string()),
    ("status_transition", pa.string()),
    ("voter_count", pa.int64()),
    ("is_suppressed", pa.bool_()),
    ("suppression_role", pa.string()),
    ("county_t0_total", pa.int64()),
    ("voter_churn_rate", pa.float64()),
    ("data_license", pa.string()),
)

COUNTY_RACE_TRANSITIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("snapshot_t0_date", pa.string()),
    ("snapshot_t1_date", pa.string()),
    ("cohort_group", pa.string()),
    ("self_reported_race", pa.string()),
    ("race_taxonomy_vintage", pa.string()),
    ("status_transition", pa.string()),
    ("voter_count", pa.int64()),
    ("is_suppressed", pa.bool_()),
    ("suppression_role", pa.string()),
    ("county_t0_total", pa.int64()),
    ("voter_churn_rate", pa.float64()),
    ("data_license", pa.string()),
)

TABLE_SCHEMAS: dict[str, tuple[tuple[str, pa.DataType], ...]] = {
    "county_status_transitions": COUNTY_STATUS_TRANSITIONS_SCHEMA,
    "county_age_transitions": COUNTY_AGE_TRANSITIONS_SCHEMA,
    "county_party_transitions": COUNTY_PARTY_TRANSITIONS_SCHEMA,
    "county_race_transitions": COUNTY_RACE_TRANSITIONS_SCHEMA,
}

_COMMON_CAVEATS: tuple[str, ...] = (
    "Tier C zero-PII county churn aggregates enforcing min_unsuppressed_cell >= 11 with "
    "primary and complementary within-stratum suppression (zero kept distinct from suppressed "
    "NULL + is_suppressed=True).",
    "Utah MN2 privacy-tier guardrail excludes voters_removed_at_risk and confidential/protected "
    "voter records; never map Utah privacy tiers onto NVRA Section 8 removal causes.",
    "Derived aggregate data license (CC0-1.0 or CC-BY-NC-4.0) is recorded per row and in ODCS "
    "metadata independently from the MIT code license.",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "county_status_transitions": build_state_admin_spec(
        dataset_id="voter_panel_county_status_transitions",
        table_name="county_status_transitions",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "State_Abbr",
            "county_fips_2022",
            "snapshot_t0_date",
            "snapshot_t1_date",
            "status_transition",
        ),
        relationships=(_COUNTY_BRIDGE_REL,),
        concept_tags={"voter_churn_rate": "voter-churn-rate"},
        caveats=_COMMON_CAVEATS,
        description=(
            "County x status_transition longitudinal voter-roll churn aggregates (k >= 11, "
            "zero PII)."
        ),
    ),
    "county_age_transitions": build_state_admin_spec(
        dataset_id="voter_panel_county_age_transitions",
        table_name="county_age_transitions",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "State_Abbr",
            "county_fips_2022",
            "snapshot_t0_date",
            "snapshot_t1_date",
            "age_band_5yr",
            "status_transition",
        ),
        relationships=(_COUNTY_BRIDGE_REL,),
        concept_tags={"voter_churn_rate": "voter-churn-rate"},
        caveats=_COMMON_CAVEATS,
        description=(
            "County x age_band_5yr x status_transition longitudinal voter-roll churn aggregates "
            "(k >= 11, zero PII)."
        ),
    ),
    "county_party_transitions": build_state_admin_spec(
        dataset_id="voter_panel_county_party_transitions",
        table_name="county_party_transitions",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "State_Abbr",
            "county_fips_2022",
            "snapshot_t0_date",
            "snapshot_t1_date",
            "party_bucket",
            "status_transition",
        ),
        relationships=(_COUNTY_BRIDGE_REL,),
        concept_tags={"voter_churn_rate": "voter-churn-rate"},
        caveats=_COMMON_CAVEATS,
        description=(
            "County x party_bucket x status_transition longitudinal voter-roll churn aggregates "
            "(k >= 11, zero PII)."
        ),
    ),
    "county_race_transitions": build_state_admin_spec(
        dataset_id="voter_panel_county_race_transitions",
        table_name="county_race_transitions",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "State_Abbr",
            "county_fips_2022",
            "snapshot_t0_date",
            "snapshot_t1_date",
            "self_reported_race",
            "status_transition",
        ),
        relationships=(_COUNTY_BRIDGE_REL,),
        concept_tags={
            "voter_churn_rate": "voter-churn-rate",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
        },
        caveats=(
            *_COMMON_CAVEATS,
            "Emitted strictly for jurisdictions with genuine self-reported voter-file race "
            "(never vendor-modeled race).",
        ),
        description=(
            "County x self_reported_race x status_transition longitudinal voter-roll churn "
            "aggregates for self-reported race states (k >= 11, zero PII)."
        ),
    ),
}


@dataclass(frozen=True)
class VoterPanelAggIngestResult:
    """Verified Tier C Parquet outputs, receipts, and ODCS v3.2.0 contracts."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]
    min_unsuppressed_cells: dict[str, int | None]


def assert_k11_suppression_clean(
    df: pd.DataFrame,
    *,
    table_name: str,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    status_transitions_df: pd.DataFrame | None = None,
) -> int | None:
    """Fail closed if any cell violates k >= 11 suppression, MN2 guardrails, or licensing.

    Returns the minimum unsuppressed positive cell count observed (or ``None`` if all unsuppressed
    rows are ``0``).
    """
    if min_cell_k < MIN_UNSUPPRESSED_CELL_K:
        raise ValueError(
            f"min_cell_k cannot be lowered below {MIN_UNSUPPRESSED_CELL_K} (got {min_cell_k})."
        )
    if df.empty:
        raise ValueError(f"Empty voter-panel aggregate table is invalid: {table_name}")

    # 1. License & cohort vocabulary checks.
    bad_licenses = sorted(
        {str(v) for v in df["data_license"].dropna().unique().tolist()} - ALLOWED_DATA_LICENSES
    )
    if bad_licenses or df["data_license"].isna().any():
        raise ValueError(
            f"{table_name}: invalid or null data_license values {bad_licenses!r}; "
            f"allowed={sorted(ALLOWED_DATA_LICENSES)}."
        )

    bad_cohorts = sorted(
        {str(v) for v in df["cohort_group"].dropna().unique().tolist()} - ALLOWED_COHORT_GROUPS
    )
    if bad_cohorts or df["cohort_group"].isna().any():
        raise ValueError(f"{table_name}: invalid cohort_group values {bad_cohorts!r}.")

    # 2. Utah MN2 / protected privacy-tier guardrail across string columns.
    for col in df.columns:
        if col in {"State_Abbr", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"}:
            continue
        if pd.api.types.is_string_dtype(df[col]) or isinstance(df[col].dtype, pd.ArrowDtype):
            if isinstance(df[col].dtype, pd.ArrowDtype) and not pa.types.is_string(
                df[col].dtype.pyarrow_dtype
            ):
                continue
            vals = df[col].dropna().astype(str).str.lower()
            for tok in FORBIDDEN_PROTECTED_TOKENS:
                if vals.str.contains(tok, regex=False).any():
                    raise ValueError(
                        f"{table_name}.{col}: Utah MN2 / protected-voter guardrail blocked "
                        f"forbidden token {tok!r}."
                    )

    # 3. Primary suppression and NULL consistency checks.
    if df["is_suppressed"].isna().any():
        raise ValueError(f"{table_name}: is_suppressed column must not contain nulls.")

    suppressed_mask = df["is_suppressed"].astype(bool)
    unsuppressed_mask = ~suppressed_mask

    if df.loc[suppressed_mask, "voter_count"].notna().any():
        raise ValueError(f"{table_name}: suppressed row(s) leaked non-null voter_count values.")
    if df.loc[suppressed_mask, "voter_churn_rate"].notna().any():
        raise ValueError(
            f"{table_name}: suppressed row(s) leaked non-null voter_churn_rate values."
        )

    unsupp_counts = df.loc[unsuppressed_mask, "voter_count"]
    if unsupp_counts.isna().any():
        raise ValueError(f"{table_name}: unsuppressed row(s) contain null voter_count.")
    unsupp_ints = [int(v) for v in unsupp_counts.tolist()]
    neg = [v for v in unsupp_ints if v < 0]
    if neg:
        raise ValueError(f"{table_name}: negative voter_count values detected: {neg[:5]}")

    leaked_small = [v for v in unsupp_ints if 1 <= v < min_cell_k]
    if leaked_small:
        raise ValueError(
            f"{table_name}: min_unsuppressed_cell >= {min_cell_k} violated; "
            f"found {len(leaked_small)} unsuppressed small cell(s) (min={min(leaked_small)})."
        )

    # Published county_t0_total must also satisfy >= min_cell_k.
    non_null_totals = [int(v) for v in df["county_t0_total"].dropna().tolist()]
    small_totals = [v for v in non_null_totals if v < min_cell_k]
    if small_totals:
        raise ValueError(
            f"{table_name}: published county_t0_total < {min_cell_k} detected "
            f"(min={min(small_totals)})."
        )

    # 4. Complementary suppression check: reject any single isolated suppressed cell in a
    # stratum whose marginal total is published!
    t0_rows = df.loc[df["cohort_group"] == "t0_panel"]
    for group_key, grp in t0_rows.groupby(
        ["State_Abbr", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"],
        sort=False,
    ):
        has_pub_total = grp["county_t0_total"].notna().any()
        n_supp = int(grp["is_suppressed"].astype(bool).sum())
        if has_pub_total and n_supp == 1:
            raise ValueError(
                f"{table_name}: single-cell marginal subtraction leak detected for "
                f"{group_key} (1 suppressed cell with published county_t0_total)."
            )
        if has_pub_total and n_supp >= 2:
            pub_tot = int(grp["county_t0_total"].dropna().iloc[0])
            pub_sum = int(grp.loc[~grp["is_suppressed"].astype(bool), "voter_count"].sum())
            residual = pub_tot - pub_sum
            if (residual - (n_supp - 1)) < min_cell_k:
                raise ValueError(
                    f"{table_name}: tight marginal bound leak for {group_key}: "
                    f"residual={residual}, suppressed={n_supp}, upper_bound="
                    f"{residual - (n_supp - 1)} < {min_cell_k}."
                )

    # 5. Cross-table slice check against Table 1 when provided for 2D tables.
    if status_transitions_df is not None and table_name != "county_status_transitions":
        t1_lookup: dict[tuple[str, str, str, str, str], tuple[bool, int | None]] = {}
        for row in status_transitions_df.itertuples(index=False):
            key = (
                str(row.State_Abbr),
                str(row.county_fips_2022),
                str(row.snapshot_t0_date),
                str(row.snapshot_t1_date),
                str(row.status_transition),
            )
            t1_lookup[key] = (
                bool(row.is_suppressed),
                None if pd.isna(row.voter_count) else int(row.voter_count),
            )
        for slice_key, grp in df.groupby(
            [
                "State_Abbr",
                "county_fips_2022",
                "snapshot_t0_date",
                "snapshot_t1_date",
                "status_transition",
            ],
            sort=False,
        ):
            t1_info = t1_lookup.get(slice_key)
            if t1_info is None:
                continue
            t1_supp, t1_cnt = t1_info
            n_supp = int(grp["is_suppressed"].astype(bool).sum())
            if not t1_supp and t1_cnt is not None and n_supp > 0:
                if n_supp == 1:
                    raise ValueError(
                        f"{table_name}: single-cell 2D slice subtraction leak on {slice_key}."
                    )
                pub_sum = int(grp.loc[~grp["is_suppressed"].astype(bool), "voter_count"].sum())
                residual = t1_cnt - pub_sum
                if (residual - (n_supp - 1)) < min_cell_k:
                    raise ValueError(
                        f"{table_name}: tight 2D slice bound leak on {slice_key}: "
                        f"residual={residual}, suppressed={n_supp} < {min_cell_k}."
                    )

    positives = [v for v in unsupp_ints if v > 0]
    return min(positives) if positives else None


def read_voter_panel_agg_table(
    parquet_path: Path,
    *,
    table_name: str,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
    status_transitions_df: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, dict[str, Any] | None, int | None]:
    """Read and fail-closed validate one Tier C k >= 11 voter-panel churn Parquet artifact."""
    if table_name not in TABLE_SCHEMAS:
        raise ValueError(
            f"Unknown voter-panel aggregate table {table_name!r}; "
            f"expected one of {sorted(TABLE_SCHEMAS.keys())}."
        )
    target = Path(parquet_path).resolve()
    receipt: dict[str, Any] | None = None
    if verify_receipt:
        receipt = verify_parquet_receipt(target)

    if verify_odcs:
        odcs_sibling = target.with_suffix(".odcs.json")
        if odcs_sibling.is_file():
            contract = json.loads(odcs_sibling.read_text(encoding="utf-8"))
            assert_odcs_arrow_parity(target, contract, table_name=table_name)
        else:
            schema_meta = pq.read_schema(target).metadata or {}
            if b"odcs:contract" in schema_meta:
                footer_contract = json.loads(schema_meta[b"odcs:contract"].decode("utf-8"))
                assert_odcs_arrow_parity(target, footer_contract, table_name=table_name)

    raw_df = pd.read_parquet(target, engine="pyarrow")
    assert_entity_grain_pii_clean(raw_df, entity_grain=ENTITY_GRAIN, context=str(target))

    schema_spec = TABLE_SCHEMAS[table_name]
    allowed_cols = [name for name, _ in schema_spec]
    projected = project_allowlist_columns(raw_df, allowed_cols, strict=True)
    projected["State_Abbr"] = normalize_state_abbr(projected["State_Abbr"])
    projected["county_fips_2022"] = normalize_county_fips(projected["county_fips_2022"])
    if projected["State_Abbr"].isna().any() or projected["county_fips_2022"].isna().any():
        raise ValueError(f"{table_name}: null State_Abbr or county_fips_2022 detected.")

    typed = apply_arrow_schema(projected, schema_spec)
    min_cell = assert_k11_suppression_clean(
        typed,
        table_name=table_name,
        min_cell_k=min_cell_k,
        status_transitions_df=status_transitions_df,
    )
    return typed, receipt, min_cell


def ingest_voter_panel_aggregates(
    input_dir: Path | None = None,
    *,
    data_dir: Path | None = None,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    offline: bool = False,
    emit_odcs: bool = True,
) -> VoterPanelAggIngestResult:
    """Validate and ingest Tier C k >= 11 partner/sentinel churn Parquets into companions_local/.

    When ``offline=True`` and ``input_dir is None``, verifies and returns the existing
    receipt-backed Parquets already staged under ``companions_local/state_admin/voter_panel_agg``.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    source_dir = Path(input_dir).resolve() if input_dir is not None else paths.external_dir

    if not source_dir.is_dir():
        raise FileNotFoundError(f"Missing Tier C voter-panel aggregate directory: {source_dir}")

    missing_required = [
        TABLE_FILENAMES[name]
        for name in REQUIRED_TABLES
        if not (source_dir / TABLE_FILENAMES[name]).is_file()
    ]
    if missing_required:
        raise FileNotFoundError(
            f"Missing required voter-panel churn Parquet(s) in {source_dir}: {missing_required}"
        )

    tables_to_read: list[str] = list(REQUIRED_TABLES)
    for opt in OPTIONAL_TABLES:
        if (source_dir / TABLE_FILENAMES[opt]).is_file():
            tables_to_read.append(opt)

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    min_cells: dict[str, int | None] = {}

    loaded_t1: pd.DataFrame | None = None
    in_place = source_dir == paths.external_dir.resolve()

    for tbl_name in tables_to_read:
        src_pq = source_dir / TABLE_FILENAMES[tbl_name]
        df, src_receipt, min_cell = read_voter_panel_agg_table(
            src_pq,
            table_name=tbl_name,
            min_cell_k=min_cell_k,
            verify_receipt=True,
            verify_odcs=True,
            status_transitions_df=loaded_t1,
        )
        if tbl_name == "county_status_transitions":
            loaded_t1 = df

        if offline and in_place:
            out_pq = src_pq
            out_rec = src_pq.with_name(f"{src_pq.name}.sha256.json")
        else:
            src_urls: Sequence[str] = (
                src_receipt.get("source_urls", ["partner://offline-local-voter-panel"])
                if isinstance(src_receipt, Mapping)
                else ["partner://offline-local-voter-panel"]
            )
            raw_sha = src_receipt.get("raw_sha256") if isinstance(src_receipt, Mapping) else None
            licenses = sorted({str(v) for v in df["data_license"].dropna().unique().tolist()})
            out_pq, out_rec = write_parquet_with_receipt(
                df,
                paths.external_dir / TABLE_FILENAMES[tbl_name],
                source_urls=src_urls,
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256=raw_sha,
                extra_meta={
                    "data_licenses": licenses,
                    "k_anonymity_threshold": int(min_cell_k),
                    "min_unsuppressed_nonzero_cell": min_cell,
                    "protected_voter_filter_verified": True,
                },
            )
            verify_parquet_receipt(out_pq)

        if emit_odcs:
            contract = build_odcs_contract_from_parquet(out_pq, DATASET_SPECS[tbl_name])
            assert_odcs_arrow_parity(out_pq, contract, table_name=tbl_name)
            odcs_path = write_odcs_contract(contract, out_pq.with_suffix(".odcs.json"))
            odcs_contracts[tbl_name] = odcs_path

        artifacts[tbl_name] = out_pq
        receipts[tbl_name] = out_rec
        row_counts[tbl_name] = int(len(df))
        min_cells[tbl_name] = min_cell
        logger.info(f"Verified Tier C {tbl_name}: {len(df)} rows, min_unsuppressed_cell={min_cell}")

    return VoterPanelAggIngestResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
        min_unsuppressed_cells=min_cells,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Ingest and fail-closed verify Tier C k >= 11 voter-panel churn aggregate Parquets."
        )
    )
    p.add_argument("--input-dir", type=Path, default=None, help="Directory with partner Parquets.")
    p.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    p.add_argument(
        "--min-cell-k",
        type=int,
        default=MIN_UNSUPPRESSED_CELL_K,
        help="Minimum unsuppressed positive cell threshold (>= 11).",
    )
    p.add_argument("--offline", action="store_true", help="Verify staged Tier C Parquets in place.")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    res = ingest_voter_panel_aggregates(
        input_dir=args.input_dir,
        data_dir=args.data_dir,
        min_cell_k=args.min_cell_k,
        offline=args.offline,
    )
    print(
        json.dumps(
            {
                "tables": sorted(res.artifacts.keys()),
                "row_counts": res.row_counts,
                "min_unsuppressed_cells": res.min_unsuppressed_cells,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
