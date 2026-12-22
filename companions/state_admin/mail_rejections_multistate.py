"""Pure 8-dep Tier C reader, validator, and ODCS v3.2.0 specs for multi-state mail rejections.

Consumes five zero-PII, receipt-backed Tier C Parquets produced offline by
``scripts/dreams/mail_eric_birdie/build_mail_rejections_multistate.py``:
1. ``ucs_7county_precinct_rejections.parquet`` (doi:10.7910/DVN/DZKGSJ, CC-BY-NC-4.0)
2. ``wa_signature_late_rejections.parquet`` (doi:10.7910/DVN/JHRTN6, CC0-1.0)
3. ``street_50state_sigrej_2010_2022.parquet`` (doi:10.7910/DVN/5YRY9T, CC0-1.0)
4. ``tx_sb1_mail_rejections_county.parquet`` (doi:10.7910/DVN/PYXNDA, CC0-1.0, k >= 11 guarded)
5. ``wi_md_or_az_mail_returns_2024_2026.parquet`` (WI WEC, MD SBE, Maricopa AZ, OR Socrata)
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
from companions.state_admin._helpers import (
    FORBIDDEN_PROTECTED_TOKENS as FORBIDDEN_PROTECTED_TOKENS,
)
from companions.state_admin._helpers import (
    assert_no_forbidden_protected_tokens,
    build_state_admin_spec,
    validate_k11_suppression,
)
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_mail_rejections_multistate"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/mail_rejections_multistate"

K_SUPPRESSION_THRESHOLD: int = 11
ALLOWED_DATA_LICENSES: frozenset[str] = frozenset({"CC0-1.0", "CC-BY-NC-4.0"})
VALID_SUPPRESSION_REASONS: frozenset[str] = frozenset({"none", "k11_suppressed"})
_FIPS5_RE = re.compile(r"^\d{5}$")

TABLE_FILENAMES: dict[str, str] = {
    "ucs_7county_precinct_rejections": "ucs_7county_precinct_rejections.parquet",
    "wa_signature_late_rejections": "wa_signature_late_rejections.parquet",
    "street_50state_sigrej_2010_2022": "street_50state_sigrej_2010_2022.parquet",
    "tx_sb1_mail_rejections_county": "tx_sb1_mail_rejections_county.parquet",
    "wi_md_or_az_mail_returns_2024_2026": "wi_md_or_az_mail_returns_2024_2026.parquet",
}

UCS_7COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("canonical_precinct_key", pa.string()),
        ("geoid", pa.string()),
        ("precinct_id", pa.string()),
        ("precinct_name", pa.string()),
        ("maj_race", pa.string()),
        ("votes_cast", pa.float64()),
        ("voter_reg", pa.float64()),
        ("ballots_cast", pa.float64()),
        ("pv_rej_count", pa.float64()),
        ("rej_pct", pa.float64()),
        ("rej_binned", pa.string()),
        ("tot_cvap", pa.float64()),
        ("voter_tnt_pct", pa.float64()),
        ("voter_tnt_cvap_pct", pa.float64()),
        ("white_pct", pa.float64()),
        ("black_pct", pa.float64()),
        ("hisp_pct", pa.float64()),
        ("api_pct", pa.float64()),
        ("native_pct", pa.float64()),
        ("data_license", pa.string()),
        ("source_file", pa.string()),
    ]
)

WA_REJECTIONS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_label", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("name_race_category", pa.string()),
        ("total_votes", pa.int64()),
        ("rejected_total", pa.int64()),
        ("sig_mismatch_rej", pa.int64()),
        ("too_late_rej", pa.int64()),
        ("primary_no_party", pa.int64()),
        ("rejected_rate", pa.float64()),
        ("sig_mismatch_rate", pa.float64()),
        ("too_late_rate", pa.float64()),
        ("spanish_surname_flag", pa.int64()),
        ("white_surname_flag", pa.int64()),
        ("asian_surname_flag", pa.int64()),
        ("black_surname_flag", pa.int64()),
        ("data_license", pa.string()),
    ]
)

STREET_50STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("turnout_total", pa.float64()),
        ("absmail_total", pa.float64()),
        ("pct_absmail", pa.float64()),
        ("sigrej_count", pa.float64()),
        ("sigrej_pct", pa.float64()),
        ("nosig_count", pa.float64()),
        ("primchange_2020_flag", pa.float64()),
        ("all_cures_count", pa.float64()),
        ("data_license", pa.string()),
    ]
)

TX_SB1_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("election_label", pa.string()),
        ("record_stage", pa.string()),
        ("reject_category", pa.string()),
        ("reject_reason", pa.string()),
        ("record_count", pa.int64()),
        ("county_stage_total", pa.int64()),
        ("share_of_stage_total", pa.float64()),
        ("is_k11_suppressed", pa.bool_()),
        ("suppression_reason", pa.string()),
        ("data_license", pa.string()),
    ]
)

LIVE_MAIL_RETURNS_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("election_label", pa.string()),
        ("geo_level", pa.string()),
        ("county_fips_2022", pa.string()),
        ("geo_id", pa.string()),
        ("geo_name", pa.string()),
        ("report_date", pa.string()),
        ("party_group", pa.string()),
        ("ballots_requested", pa.int64()),
        ("ballots_sent", pa.int64()),
        ("ballots_returned", pa.int64()),
        ("ballots_accepted", pa.int64()),
        ("in_person_absentee", pa.int64()),
        ("return_rate", pa.float64()),
        ("acceptance_rate", pa.float64()),
        ("source_feed", pa.string()),
    ]
)

_NULLABLE_COUNTY_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    nulls="skip",
    description="Nullable foreign key to dim_county_2022 (NULL for statewide rows).",
)

_REQUIRED_COUNTY_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="County foreign key to single-PK dim_county_2022.",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ucs_7county_precinct_rejections": build_state_admin_spec(
        dataset_id="state_admin_ucs_7county_precinct_rejections",
        table_name="ucs_7county_precinct_rejections",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "canonical_precinct_key"),
        relationships=(_NULLABLE_COUNTY_REL,),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Normalized from Union of Concerned Scientists Dataverse doi:10.7910/DVN/DZKGSJ "
            "(2016, 2020, 2024). Licensed CC-BY-NC-4.0 for non-commercial public-interest use with "
            "attribution.",
            "Upstream 2016 WI Milwaukee many-to-many shapefile duplicates and split-polygon exact "
            "duplicates are deduplicated; canonical_precinct_key guarantees a non-null unique PK.",
        ),
        description=(
            "Harmonized 2016/2020/2024 battleground-county precinct ballot rejection and turnout "
            "panel from UCS Dataverse DVN/DZKGSJ."
        ),
    ),
    "wa_signature_late_rejections": build_state_admin_spec(
        dataset_id="state_admin_wa_signature_late_rejections",
        table_name="wa_signature_late_rejections",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("election_label", "county_name", "name_race_category"),
        relationships=(_NULLABLE_COUNTY_REL,),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Normalized from Harvard Dataverse doi:10.7910/DVN/JHRTN6 (CC0-1.0) across all 39 "
            "Washington counties and 25 elections; aggregated cleanly to unique county x election "
            "x name_race_category counts with recomputed rates. name_race_category reflects "
            "author-published surname/firstname classification strata, not self-reported race.",
        ),
        description=(
            "Washington county x election x name-race signature mismatch and late mail ballot "
            "rejection panel (DVN/JHRTN6)."
        ),
    ),
    "street_50state_sigrej_2010_2022": build_state_admin_spec(
        dataset_id="state_admin_street_50state_sigrej_2010_2022",
        table_name="street_50state_sigrej_2010_2022",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        concept_tags={"Year": "election-year", "State_Abbr": "state-abbr"},
        caveats=(
            "Normalized from Harvard Dataverse doi:10.7910/DVN/5YRY9T (CC0-1.0), covering "
            "2010-2022 signature-verification and ballot-cure counts (all_cures_count is the "
            "total cured-ballot count, not a binary indicator) across signature-matching states.",
        ),
        description=(
            "Multi-cycle 2010-2022 state signature rejection and ballot-cure calibration panel "
            "(DVN/5YRY9T)."
        ),
    ),
    "tx_sb1_mail_rejections_county": build_state_admin_spec(
        dataset_id="state_admin_tx_sb1_mail_rejections_county",
        table_name="tx_sb1_mail_rejections_county",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("county_fips_2022", "election_label", "record_stage", "reject_reason"),
        relationships=(_REQUIRED_COUNTY_REL,),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Aggregated strictly from Harvard Dataverse doi:10.7910/DVN/PYXNDA (CC0-1.0) into "
            "zero-PII county x election x stage x rejection-subcode counts; all raw individual "
            "Excel workbooks were immediately zero-overwritten and unlinked.",
            "Enforces primary and complementary k >= 11 suppression within each (county, election, "
            "record_stage) with opaque suppression_reason='k11_suppressed'.",
        ),
        description=(
            "Zero-PII k >= 11 suppressed Texas SB 1 county mail application and ballot rejection "
            "subcode archive (DVN/PYXNDA)."
        ),
    ),
    "wi_md_or_az_mail_returns_2024_2026": build_state_admin_spec(
        dataset_id="state_admin_wi_md_or_az_mail_returns_2024_2026",
        table_name="wi_md_or_az_mail_returns_2024_2026",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "source_feed",
            "Year",
            "election_label",
            "geo_level",
            "geo_id",
            "party_group",
            "report_date",
        ),
        relationships=(_NULLABLE_COUNTY_REL,),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Combines live 2024-2026 state/county mail return feeds: WI WEC 2026 county + daily "
            "cumulative municipal rollups, MD SBE 2024 PG24 & 2026 GG26 county x party "
            "Sent/Received/Accepted reports, Maricopa AZ ArcGIS EV Return Statistics, and OR "
            "Socrata rxzj-n3di daily statewide ballot returns.",
        ),
        description=(
            "Live 2024/2026 multi-state administrative mail ballot return panel (WI, MD, Maricopa "
            "AZ, OR)."
        ),
    ),
}


@dataclass(frozen=True)
class MailRejectionsIngestResult:
    """Verified Tier C multi-state mail rejection Parquets, receipts, and ODCS contracts."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]


def audit_tx_sb1_k11_suppression(
    df: pd.DataFrame,
    *,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> dict[str, int]:
    """Fail-closed audit of k >= 11 primary, complementary, and non-null masking on TX SB 1."""
    if df.empty:
        return {
            "total_rows": 0,
            "suppressed_rows": 0,
            "small_unsuppressed_cells": 0,
            "suppressed_value_leaks": 0,
            "single_cell_stratum_leaks": 0,
            "small_published_totals": 0,
            "non_opaque_reasons": 0,
        }
    sup = validate_k11_suppression(
        df,
        flag_col="is_k11_suppressed",
        k_min=k_min,
        table_name="tx_sb1_mail_rejections_county",
    )
    cnt = pd.to_numeric(df["record_count"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    tot = pd.to_numeric(df["county_stage_total"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    rsn = df["suppression_reason"].fillna("").astype(str).to_numpy()

    small_unsupp = int(np.sum((~sup) & np.isfinite(cnt) & (cnt > 0.0) & (cnt < k_min)))
    small_tots = int(np.sum(np.isfinite(tot) & (tot > 0.0) & (tot < k_min)))
    val_leaks = int(
        np.sum(sup & df["record_count"].notna().to_numpy(dtype=bool))
        + np.sum(sup & df["share_of_stage_total"].notna().to_numpy(dtype=bool))
    )
    non_opaque = int(np.sum((~sup) & (rsn != "none")) + np.sum(sup & (rsn != "k11_suppressed")))

    work = df.assign(_k11_sup=sup)
    single_leaks = 0
    for _, grp in work.groupby(["county_fips_2022", "election_label", "record_stage"], sort=False):
        if grp["county_stage_total"].isna().all():
            continue
        n_s = int(grp["_k11_sup"].sum())
        if len(grp) >= 2 and n_s == 1:
            single_leaks += 1

    return {
        "total_rows": int(len(df)),
        "suppressed_rows": int(sup.sum()),
        "small_unsuppressed_cells": small_unsupp,
        "suppressed_value_leaks": val_leaks,
        "single_cell_stratum_leaks": single_leaks,
        "small_published_totals": small_tots,
        "non_opaque_reasons": non_opaque,
    }


def _assert_nonnull_unique_pk(df: pd.DataFrame, pk_cols: Sequence[str], *, table_name: str) -> None:
    cols = list(pk_cols)
    for col in cols:
        if df[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains nulls in {table_name}.")
    if df.duplicated(subset=cols).any():
        n_dup = int(df.duplicated(subset=cols).sum())
        raise ValueError(f"Duplicate PK rows ({n_dup}) on {cols} in {table_name}.")


def _assert_no_literal_nan_strings(df: pd.DataFrame, *, schema: pa.Schema, table_name: str) -> None:
    for field in schema:
        if pa.types.is_string(field.type) and field.name in df.columns:
            vals = df[field.name].dropna().astype(str).str.strip().str.lower()
            if vals.isin({"nan", "none"}).any():
                raise ValueError(
                    f"Literal 'nan'/'None' string pollution detected in {table_name}.{field.name}."
                )


def validate_ucs_7county_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, UCS_7COUNTY_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, UCS_7COUNTY_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    _assert_nonnull_unique_pk(
        typed,
        ["Year", "State_Abbr", "canonical_precinct_key"],
        table_name="ucs_7county_precinct_rejections",
    )
    _assert_no_literal_nan_strings(
        typed, schema=UCS_7COUNTY_SCHEMA, table_name="ucs_7county_precinct_rejections"
    )
    bad_lic = set(typed["data_license"].dropna().astype(str)) - ALLOWED_DATA_LICENSES
    if bad_lic:
        raise ValueError(f"Invalid data_license values in UCS table: {sorted(bad_lic)}")
    assert_no_forbidden_protected_tokens(typed, table_name="ucs_7county_precinct_rejections")
    return typed


def validate_wa_rejections_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, WA_REJECTIONS_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, WA_REJECTIONS_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    _assert_nonnull_unique_pk(
        typed,
        ["election_label", "county_name", "name_race_category"],
        table_name="wa_signature_late_rejections",
    )
    if typed["Year"].isna().any():
        raise ValueError("Null Year detected in wa_signature_late_rejections.")
    cfips = typed["county_fips_2022"]
    if cfips.isna().any() or (~cfips.astype(str).str.match(r"^53\d{3}$")).any():
        raise ValueError("Malformed or non-WA county_fips_2022 in wa_signature_late_rejections.")
    for col in ("total_votes", "rejected_total", "sig_mismatch_rej", "too_late_rej"):
        vals = typed[col].dropna()
        if not vals.empty and (vals < 0).any():
            raise ValueError(f"Negative count detected in WA {col!r}.")
    assert_no_forbidden_protected_tokens(typed, table_name="wa_signature_late_rejections")
    return typed


def validate_street_50state_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, STREET_50STATE_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, STREET_50STATE_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    _assert_nonnull_unique_pk(
        typed, ["Year", "State_Abbr"], table_name="street_50state_sigrej_2010_2022"
    )
    for col in ("turnout_total", "absmail_total", "sigrej_count", "nosig_count", "all_cures_count"):
        vals = typed[col].dropna().astype(float)
        if not vals.empty and (vals < 0.0).any():
            raise ValueError(f"Negative count in street_50state_sigrej_2010_2022.{col}.")
    assert_no_forbidden_protected_tokens(typed, table_name="street_50state_sigrej_2010_2022")
    return typed


def validate_tx_sb1_frame(
    df: pd.DataFrame, *, k_min: int = K_SUPPRESSION_THRESHOLD
) -> pd.DataFrame:
    projected = project_allowlist_columns(df, TX_SB1_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, TX_SB1_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    pk_cols = ["county_fips_2022", "election_label", "record_stage", "reject_reason"]
    _assert_nonnull_unique_pk(typed, pk_cols, table_name="tx_sb1_mail_rejections_county")
    fips = typed["county_fips_2022"].astype(str)
    if (~fips.str.match(_FIPS5_RE)).any() or (~fips.str.startswith("48")).any():
        raise ValueError(
            "Non-Texas or malformed county_fips_2022 in tx_sb1_mail_rejections_county."
        )
    audit = audit_tx_sb1_k11_suppression(typed, k_min=k_min)
    bad = {
        k: audit[k]
        for k in (
            "small_unsuppressed_cells",
            "suppressed_value_leaks",
            "single_cell_stratum_leaks",
            "small_published_totals",
            "non_opaque_reasons",
        )
        if audit[k] > 0
    }
    if bad:
        raise ValueError(f"TX SB 1 k>={k_min} disclosure audit failed: {bad}")
    assert_no_forbidden_protected_tokens(typed, table_name="tx_sb1_mail_rejections_county")
    return typed


def validate_live_mail_returns_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, LIVE_MAIL_RETURNS_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, LIVE_MAIL_RETURNS_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    _assert_nonnull_unique_pk(
        typed,
        [
            "source_feed",
            "Year",
            "election_label",
            "geo_level",
            "geo_id",
            "party_group",
            "report_date",
        ],
        table_name="wi_md_or_az_mail_returns_2024_2026",
    )
    for col in ("ballots_requested", "ballots_sent", "ballots_returned", "ballots_accepted"):
        vals = typed[col].dropna()
        if not vals.empty and (vals < 0).any():
            raise ValueError(f"Negative count in wi_md_or_az_mail_returns_2024_2026.{col}.")
    assert_no_forbidden_protected_tokens(
        typed,
        table_name="wi_md_or_az_mail_returns_2024_2026",
        skip_cols=frozenset({"State_Abbr", "county_fips_2022", "report_date"}),
    )
    return typed


def read_ucs_7county_precinct_rejections(
    path: Path, *, verify_receipt: bool = True
) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_ucs_7county_frame(pd.read_parquet(target, engine="pyarrow"))


def read_wa_signature_late_rejections(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_wa_rejections_frame(pd.read_parquet(target, engine="pyarrow"))


def read_street_50state_sigrej(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_street_50state_frame(pd.read_parquet(target, engine="pyarrow"))


def read_tx_sb1_mail_rejections(
    path: Path,
    *,
    verify_receipt: bool = True,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_tx_sb1_frame(pd.read_parquet(target, engine="pyarrow"), k_min=k_min)


def read_wi_md_or_az_mail_returns(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_live_mail_returns_frame(pd.read_parquet(target, engine="pyarrow"))


def ingest_mail_rejections_multistate(
    input_dir: Path | None = None,
    *,
    data_dir: Path | None = None,
    verify_receipts: bool = True,
    emit_odcs: bool = True,
) -> MailRejectionsIngestResult:
    """Validate and stage all five multi-state mail rejection/return Parquets with ODCS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    source_dir = Path(input_dir).resolve() if input_dir is not None else paths.external_dir
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Missing multi-state mail rejections directory: {source_dir}")

    readers: dict[str, Any] = {
        "ucs_7county_precinct_rejections": read_ucs_7county_precinct_rejections,
        "wa_signature_late_rejections": read_wa_signature_late_rejections,
        "street_50state_sigrej_2010_2022": read_street_50state_sigrej,
        "tx_sb1_mail_rejections_county": read_tx_sb1_mail_rejections,
        "wi_md_or_az_mail_returns_2024_2026": read_wi_md_or_az_mail_returns,
    }

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    built_contracts: dict[str, dict[str, Any]] = {}

    for tbl_name, reader_fn in readers.items():
        src_pq = source_dir / TABLE_FILENAMES[tbl_name]
        if not src_pq.is_file():
            raise FileNotFoundError(f"Missing required mail rejection Parquet: {src_pq}")
        df = reader_fn(src_pq, verify_receipt=verify_receipts)
        out_pq, out_rec = write_parquet_with_receipt(
            df,
            paths.external_dir / TABLE_FILENAMES[tbl_name],
            source_urls=[f"mail-rejections://{tbl_name}"],
            entity_grain=ENTITY_GRAIN,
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

    return MailRejectionsIngestResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Validate & stage Tier C multi-state mail rejections.")
    ap.add_argument("--input-dir", type=Path, default=None)
    ap.add_argument("--data-dir", type=Path, default=None)
    ap.add_argument("--no-verify-receipts", action="store_true")
    ap.add_argument("--no-odcs", action="store_true")
    args = ap.parse_args(argv)
    in_dir = args.input_dir
    if in_dir is None:
        env_dir = os.environ.get("EAVS_MAIL_REJECTIONS_DIR", "").strip()
        if env_dir:
            in_dir = Path(env_dir)
    ingest_mail_rejections_multistate(
        in_dir,
        data_dir=args.data_dir,
        verify_receipts=not args.no_verify_receipts,
        emit_odcs=not args.no_odcs,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
