"""Pure 8-dep Tier C loader, ODCS specs, and point-in-time query engine for Law-in-Force.

Consumes receipt-backed ZSTD Parquet tables produced by the isolated offline builder
``scripts/dreams/law_in_force/`` unifying:

1. Times, Places and Manner (TPM) date-stamped voting-law events (2016-2026), federal general
   election snapshots (51 jurisdictions x 6 cycles), and 6 statutory context layers (CC BY 4.0).
2. Cost of Voting Index (COVI) full 69-column statutory master workbook across all 10 sheets
   (1996, 2000, 2004, 2008, 2012, 2016, 2020, 2020CCOVI, 2022, 2024; CC0-1.0 / public research).
3. Verified Voting post-election audit and recount law databases across all 52/51 jurisdictions
   with WPBakery shortcodes/HTML stripped and normalized statutory citations extracted.
4. Unified ``law_in_force_master_panel`` joining TPM election-day rules, COVI statutory
   indicators (preserving 2020 baseline vs. 2020CCOVI emergency snapshot), Verified Voting
   audit/recount flags, and active judicial stay/injunction counts at ``(State_Abbr,
   election_date)`` grain.

All code in this module adheres strictly to the 8-dependency AST runtime allowlist (no
``eyecite``, ``citeurl``, ``bs4``, or ``duckdb`` imports).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
import re
import shutil
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "policy_law_in_force"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "policy/law_in_force"

EVENTS_PARQUET_NAME: str = "law_in_force_events.parquet"
ELECTIONS_PARQUET_NAME: str = "law_in_force_elections.parquet"
CONTEXT_PARQUET_NAME: str = "law_in_force_context.parquet"
COVI_RAW_PARQUET_NAME: str = "covi_raw_statutory_1996_2024.parquet"
VERIFIED_VOTING_PARQUET_NAME: str = "verified_voting_audit_recount_laws.parquet"
MASTER_PANEL_PARQUET_NAME: str = "law_in_force_master_panel.parquet"

TABLE_FILENAMES: dict[str, str] = {
    "law_in_force_events": EVENTS_PARQUET_NAME,
    "law_in_force_elections": ELECTIONS_PARQUET_NAME,
    "law_in_force_context": CONTEXT_PARQUET_NAME,
    "covi_raw_statutory_1996_2024": COVI_RAW_PARQUET_NAME,
    "verified_voting_audit_recount_laws": VERIFIED_VOTING_PARQUET_NAME,
    "law_in_force_master_panel": MASTER_PANEL_PARQUET_NAME,
}

REQUIRED_TABLES: tuple[str, ...] = tuple(TABLE_FILENAMES.keys())

JUDICIAL_SOURCE_TYPES: frozenset[str] = frozenset({"court_order", "court_stay", "consent_decree"})
EMERGENCY_SOURCE_TYPES: frozenset[str] = frozenset({"emergency_order", "executive_order"})

# Query aliases so callers passing TPM raw policy names or PII-safe column names resolve cleanly.
POLICY_DOMAIN_ALIASES: dict[str, str] = {
    "voter_identification": "voter_id",
    "voter_id": "voter_id",
}

EVENTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("event_id", pa.string()),
    ("State_Abbr", pa.string()),
    ("policy", pa.string()),
    ("value", pa.string()),
    ("days", pa.int64()),
    ("effective_date", pa.string()),
    ("effective_precision", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("is_temporary", pa.bool_()),
    ("is_judicial_override", pa.bool_()),
    ("source_type", pa.string()),
    ("citation_raw", pa.string()),
    ("citation_normalized", pa.string()),
    ("citation_all_parsed", pa.string()),
    ("citation_parser", pa.string()),
    ("citation_parsed_flag", pa.bool_()),
    ("citation_url", pa.string()),
    ("source_url", pa.string()),
    ("enacted_date", pa.string()),
    ("first_election", pa.string()),
    ("supersedes_event_id", pa.string()),
    ("direction", pa.string()),
    ("locations", pa.string()),
    ("notes", pa.string()),
    ("source_name", pa.string()),
    ("data_license", pa.string()),
)

ELECTIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("state_name", pa.string()),
    ("Year", pa.int64()),
    ("election", pa.string()),
    ("election_date", pa.string()),
    ("options_offered", pa.int64()),
    ("temporary_rules", pa.string()),
    ("mail_eligibility", pa.string()),
    ("mail_automatic", pa.string()),
    ("mail_receipt_deadline", pa.string()),
    ("mail_receipt_deadline_days", pa.int64()),
    ("drop_boxes", pa.string()),
    ("ballot_return_assistance", pa.string()),
    ("voter_identification", pa.string()),
    ("student_id", pa.string()),
    ("early_voting", pa.string()),
    ("early_voting_days", pa.int64()),
    ("same_day_registration", pa.string()),
    ("automatic_registration", pa.string()),
    ("online_registration", pa.string()),
    ("felony_restoration", pa.string()),
    ("no_dpoc", pa.string()),
    ("mail_cure", pa.string()),
    ("mail_cure_days", pa.int64()),
    ("no_witness", pa.string()),
    ("permanent_mail_list", pa.string()),
    ("data_license", pa.string()),
)

CONTEXT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("event_id", pa.string()),
    ("State_Abbr", pa.string()),
    ("layer", pa.string()),
    ("value", pa.string()),
    ("effective_date", pa.string()),
    ("effective_precision", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("is_temporary", pa.bool_()),
    ("is_judicial_override", pa.bool_()),
    ("source_type", pa.string()),
    ("citation_raw", pa.string()),
    ("citation_normalized", pa.string()),
    ("citation_all_parsed", pa.string()),
    ("citation_parser", pa.string()),
    ("citation_parsed_flag", pa.bool_()),
    ("citation_url", pa.string()),
    ("source_url", pa.string()),
    ("enacted_date", pa.string()),
    ("supersedes_event_id", pa.string()),
    ("notes", pa.string()),
    ("source_name", pa.string()),
    ("data_license", pa.string()),
)

COVI_RAW_CORE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_num", pa.int64()),
    ("sheet_name", pa.string()),
    ("is_covid_emergency_snapshot", pa.bool_()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("source_type", pa.string()),
    ("data_license", pa.string()),
)

VERIFIED_VOTING_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("has_audit_law_record", pa.bool_()),
    ("audit_law_post_id", pa.int64()),
    ("audit_law_modified_date", pa.string()),
    ("audit_law_url", pa.string()),
    ("audit_statute_required_flag", pa.bool_()),
    ("rla_authorized_or_required_flag", pa.bool_()),
    ("traditional_audit_flag", pa.bool_()),
    ("audit_binding_flag", pa.bool_()),
    ("audit_citations_parsed", pa.string()),
    ("audit_citation_urls", pa.string()),
    ("audit_citation_count", pa.int64()),
    ("audit_summary_text", pa.string()),
    ("has_recount_law_record", pa.bool_()),
    ("recount_law_post_id", pa.int64()),
    ("recount_law_modified_date", pa.string()),
    ("recount_law_url", pa.string()),
    ("recount_automatic_close_margin_flag", pa.bool_()),
    ("recount_candidate_initiated_flag", pa.bool_()),
    ("recount_voter_initiated_flag", pa.bool_()),
    ("recount_hand_count_option_flag", pa.bool_()),
    ("recount_citations_parsed", pa.string()),
    ("recount_citation_urls", pa.string()),
    ("recount_citation_count", pa.int64()),
    ("recount_summary_text", pa.string()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("source_type", pa.string()),
    ("data_license", pa.string()),
)

MASTER_PANEL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("Year", pa.int64()),
    ("election", pa.string()),
    ("election_date", pa.string()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("source_type", pa.string()),
    ("has_tpm_election_row", pa.bool_()),
    ("has_covi_baseline_row", pa.bool_()),
    ("has_covi_covid_snapshot", pa.bool_()),
    ("has_verified_voting_row", pa.bool_()),
    ("tpm_options_offered", pa.int64()),
    ("tpm_temporary_rules", pa.string()),
    ("tpm_mail_eligibility", pa.string()),
    ("tpm_mail_automatic", pa.string()),
    ("tpm_mail_receipt_deadline", pa.string()),
    ("tpm_mail_receipt_deadline_days", pa.int64()),
    ("tpm_drop_boxes", pa.string()),
    ("tpm_ballot_return_assistance", pa.string()),
    ("tpm_voter_identification", pa.string()),
    ("tpm_student_id", pa.string()),
    ("tpm_early_voting", pa.string()),
    ("tpm_early_voting_days", pa.int64()),
    ("tpm_same_day_registration", pa.string()),
    ("tpm_automatic_registration", pa.string()),
    ("tpm_online_registration", pa.string()),
    ("tpm_felony_restoration", pa.string()),
    ("tpm_no_dpoc", pa.string()),
    ("tpm_mail_cure", pa.string()),
    ("tpm_mail_cure_days", pa.int64()),
    ("tpm_no_witness", pa.string()),
    ("tpm_permanent_mail_list", pa.string()),
    ("tpm_ctx_mail_processing", pa.string()),
    ("tpm_ctx_mail_checks", pa.string()),
    ("tpm_ctx_state_vra", pa.string()),
    ("tpm_ctx_eric_member", pa.string()),
    ("tpm_ctx_line_warming", pa.string()),
    ("tpm_ctx_removal_trigger", pa.string()),
    ("covi_absentee_excuse_req", pa.float64()),
    ("covi_no_all_mail_voting", pa.float64()),
    ("covi_no_same_day_reg", pa.float64()),
    ("covi_no_online_registration", pa.float64()),
    ("covi_no_automatic_reg", pa.float64()),
    ("covi_no_early_vote", pa.float64()),
    ("covi_early_voting_days", pa.float64()),
    ("covi_no_permanent_absentee", pa.float64()),
    ("covi_voter_identification_tier", pa.string()),
    ("covi_covid_absentee_excuse_req", pa.float64()),
    ("covi_covid_no_early_vote", pa.float64()),
    ("covi_covid_early_voting_days", pa.float64()),
    ("covi_covid_changed_flag", pa.bool_()),
    ("tpm_covi_compared_rules_count", pa.int64()),
    ("tpm_covi_agreed_rules_count", pa.int64()),
    ("tpm_covi_disagreement_count", pa.int64()),
    ("tpm_covi_disagreement_rules", pa.string()),
    ("vv_audit_statute_required_flag", pa.bool_()),
    ("vv_rla_authorized_or_required_flag", pa.bool_()),
    ("vv_recount_automatic_close_margin_flag", pa.bool_()),
    ("vv_recount_candidate_initiated_flag", pa.bool_()),
    ("vv_recount_voter_initiated_flag", pa.bool_()),
    ("active_judicial_override_count", pa.int64()),
    ("active_court_stay_count", pa.int64()),
    ("active_temporary_rule_count", pa.int64()),
    ("pre_election_judicial_events_count", pa.int64()),
    ("pre_election_dd_cases_count", pa.int64()),
    ("pre_election_dd_emergency_count", pa.int64()),
    ("pre_election_he2020_cases_count", pa.int64()),
    ("pre_election_fjc_nos441_cases_count", pa.int64()),
    ("pre_election_scdb_cases_count", pa.int64()),
    ("pre_election_purcell_cases_count", pa.int64()),
    ("pre_election_scotus_shadow_orders_count", pa.int64()),
    ("pre_election_courtlistener_purcell_cites_count", pa.int64()),
    ("post_election_90d_dd_cases_count", pa.int64()),
    ("post_election_90d_he2020_cases_count", pa.int64()),
    ("post_election_90d_fjc_nos441_cases_count", pa.int64()),
    ("post_election_90d_scotus_shadow_orders_count", pa.int64()),
    ("data_license", pa.string()),
)

TABLE_SCHEMAS: dict[str, tuple[tuple[str, pa.DataType], ...]] = {
    "law_in_force_events": EVENTS_SCHEMA,
    "law_in_force_elections": ELECTIONS_SCHEMA,
    "law_in_force_context": CONTEXT_SCHEMA,
    "verified_voting_audit_recount_laws": VERIFIED_VOTING_SCHEMA,
    "law_in_force_master_panel": MASTER_PANEL_SCHEMA,
}

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "law_in_force_events": DatasetSpec(
        dataset_id="policy_law_in_force_events",
        table_name="law_in_force_events",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("event_id",),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Sourced from Times, Places and Manner (CC BY 4.0) across 51 jurisdictions (50 states "
            "+ DC, 2016-2026) with eyecite + citeurl statutory citation normalization.",
            "Temporal intervals use half-open semantics [effective_date, end_date): an event is "
            "in force on as_of_date iff effective_date <= as_of_date and (end_date is NULL or "
            "as_of_date < end_date).",
            "supersedes_event_id records semicolon-delimited multi-parent event IDs when a single "
            "ruling supersedes multiple prior events (e.g. ks-dpoc-2020-fish-affirmed), so it is "
            "intentionally not declared as a scalar foreign key to event_id.",
        ),
        description=(
            "Date-stamped statutory, constitutional, administrative, executive, and judicial "
            "voting-law events with normalized citations and point-in-time interval bounds."
        ),
        physical_name=EVENTS_PARQUET_NAME,
        tags=("policy", "law-in-force", "tpm", "citations", "temporal"),
    ),
    "law_in_force_elections": DatasetSpec(
        dataset_id="policy_law_in_force_elections",
        table_name="law_in_force_elections",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "election_date"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "election-year"},
        caveats=(
            "Covers 51 jurisdictions (50 states + DC) across 6 federal general elections "
            "(2016, 2018, 2020, 2022, 2024, 2026); voter_id column renamed to "
            "voter_identification for entity-grain PII guard compatibility.",
        ),
        description=(
            "Election-day law-in-force snapshots across 16 core voting administration rules "
            "(Times, Places and Manner, CC BY 4.0)."
        ),
        physical_name=ELECTIONS_PARQUET_NAME,
        tags=("policy", "law-in-force", "tpm", "elections"),
    ),
    "law_in_force_context": DatasetSpec(
        dataset_id="policy_law_in_force_context",
        table_name="law_in_force_context",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("event_id", "layer"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Unifies all 6 TPM statutory context layers (mail_processing, mail_checks, state_vra, "
            "eric_member, line_warming, removal_trigger) with eyecite + citeurl citation parsing.",
        ),
        description=(
            "Date-stamped election-administration context rules (mail preprocessing, signature/"
            "witness checks, state VRAs, ERIC membership, line warming, voter-roll triggers)."
        ),
        physical_name=CONTEXT_PARQUET_NAME,
        tags=("policy", "law-in-force", "tpm", "context"),
    ),
    "covi_raw_statutory_1996_2024": DatasetSpec(
        dataset_id="policy_covi_raw_statutory_1996_2024",
        table_name="covi_raw_statutory_1996_2024",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "sheet_name"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "election-year"},
        caveats=(
            "Full 69+ raw statutory indicator panel parsed across all 10 COVI master workbook "
            "sheets (1996-2024 plus 2020CCOVI emergency snapshot; 50 states, omits DC).",
            "Preserves is_covid_emergency_snapshot=True on 2020CCOVI rows distinct from the "
            "2020 baseline statutory sheet.",
        ),
        description=(
            "Cost of Voting Index (COVI) harmonized raw statutory voting-requirement panel "
            "(1996-2024 including 2020CCOVI COVID emergency snapshot)."
        ),
        physical_name=COVI_RAW_PARQUET_NAME,
        tags=("policy", "covi", "statutory", "panel"),
    ),
    "verified_voting_audit_recount_laws": DatasetSpec(
        dataset_id="policy_verified_voting_audit_recount_laws",
        table_name="verified_voting_audit_recount_laws",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr",),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Covers 52 jurisdictions (50 states + DC + VI) for post-election audit laws and 51 "
            "jurisdictions (50 states + DC) for recount laws via Verified Voting WP-JSON and "
            "public state law pages, with WPBakery shortcodes and HTML cleanly stripped.",
        ),
        description=(
            "Verified Voting state-level post-election audit (including RLA) and recount "
            "statute flags, cleaned summaries, and eyecite-normalized citations."
        ),
        physical_name=VERIFIED_VOTING_PARQUET_NAME,
        tags=("policy", "verified-voting", "audits", "recounts", "rla"),
    ),
    "law_in_force_master_panel": DatasetSpec(
        dataset_id="policy_law_in_force_master_panel",
        table_name="law_in_force_master_panel",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "election_date"),
        relationships=(
            _STATE_DIM_REL,
            RelationshipSpec(
                from_columns=("State_Abbr", "election_date"),
                to_dataset="law_in_force_elections",
                to_columns=("State_Abbr", "election_date"),
                when_equals=("has_tpm_election_row", True),
                description=(
                    "The rules in force for that state's general election "
                    "(2016-2026 rows with TPM election coverage)."
                ),
            ),
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="verified_voting_audit_recount_laws",
                to_columns=("State_Abbr",),
                when_equals=("has_verified_voting_row", True),
                description="The state's audit and recount laws.",
            ),
        ),
        concept_tags={"Year": "election-year"},
        caveats=(
            "Unified State_Abbr x election_date ground-truth panel joining TPM (2016-2026), COVI "
            "raw statutory indicators (1996-2024 + 2020CCOVI), Verified Voting audit/recount "
            "flags, and look-ahead-free pre-election litigation counts.",
            "Verified Voting vv_* flags represent the 2025-2026 statutory snapshot and are "
            "populated strictly for Year >= 2024 (NULL for Year < 2024 to prevent historical "
            "time-travel).",
            "Litigation counts separate pre-election windows (prev_election_date, election_date] "
            "from post-election 90-day windows (election_date, election_date + 90d] and emit "
            "per-feed columns (dd, he2020, fjc_nos441, scdb) so cross-feed cases are never "
            "double-counted.",
            "Explicitly surfaces TPM-vs-COVI statutory disagreements in "
            "tpm_covi_disagreement_count and tpm_covi_disagreement_rules rather than silently "
            "overwriting either source.",
        ),
        description=(
            "Master election-day law-in-force panel uniting statutory baselines, temporary/court "
            "overrides, COVI cross-source checks, audit/recount laws, and litigation counts."
        ),
        physical_name=MASTER_PANEL_PARQUET_NAME,
        tags=("policy", "law-in-force", "master-panel", "purcell", "reconciliation"),
    ),
}

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _clean_policy_str(value: object) -> str | None:
    """Strip whitespace while preserving literal statutory value ``'none'`` (unlike NA tokens)."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        return None if text.lower() in {"", "nan", "<na>"} else text
    if pd.isna(value):
        return None
    text = str(value).strip()
    return None if text.lower() in {"", "nan", "<na>"} else text


def _coerce_iso_date(value: str | date | datetime) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    if not _ISO_DATE_RE.match(text):
        raise ValueError(f"Expected ISO date YYYY-MM-DD, got {value!r}.")
    # Validate calendar date (rejects e.g. 2020-02-30).
    date.fromisoformat(text)
    return text


def _normalize_domain(domain: str | None) -> str | None:
    if domain is None:
        return None
    cleaned = str(domain).strip().lower()
    if not cleaned:
        return None
    return POLICY_DOMAIN_ALIASES.get(cleaned, cleaned)


def _resolve_table_path(
    table_name: str,
    *,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
) -> Path:
    if table_name not in TABLE_FILENAMES:
        raise ValueError(
            f"Unknown law-in-force table {table_name!r}; expected one of {sorted(TABLE_FILENAMES)}."
        )
    filename = TABLE_FILENAMES[table_name]
    if source_dir is not None:
        return Path(source_dir) / filename
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    return paths.external_dir / filename


def load_law_in_force_table(
    table_name: str,
    *,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load one receipt-backed Law-in-Force Parquet table with fail-closed verification."""
    pq_path = _resolve_table_path(table_name, source_dir=source_dir, data_dir=data_dir)
    if verify_receipt:
        verify_parquet_receipt(pq_path)
    elif not pq_path.is_file():
        raise FileNotFoundError(f"Missing Law-in-Force Parquet artifact: {pq_path}")

    df = pq.read_table(pq_path).to_pandas(types_mapper=pd.ArrowDtype)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context=table_name)
    if table_name in TABLE_SCHEMAS:
        df = apply_arrow_schema(df, TABLE_SCHEMAS[table_name])
    if "State_Abbr" in df.columns and not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    return df


def load_all_law_in_force_tables(
    *,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
    verify_receipt: bool = True,
) -> dict[str, pd.DataFrame]:
    """Load and verify all 6 Law-in-Force policy Parquet tables."""
    return {
        name: load_law_in_force_table(
            name,
            source_dir=source_dir,
            data_dir=data_dir,
            verify_receipt=verify_receipt,
        )
        for name in REQUIRED_TABLES
    }


def verify_law_in_force_bundle(
    source_dir: Path,
    *,
    tables: Sequence[str] = REQUIRED_TABLES,
) -> dict[str, dict[str, Any]]:
    """Fail-closed verification of all Parquet files and `.sha256.json` receipts in `source_dir`."""
    receipts: dict[str, dict[str, Any]] = {}
    root = Path(source_dir)
    for name in tables:
        pq_path = _resolve_table_path(name, source_dir=root)
        receipt = verify_parquet_receipt(pq_path)
        df = pq.read_table(pq_path).to_pandas(types_mapper=pd.ArrowDtype)
        assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context=name)
        receipts[name] = receipt
    return receipts


def ingest_law_in_force_bundle(
    source_dir: Path,
    *,
    data_dir: Path | None = None,
    tables: Sequence[str] = REQUIRED_TABLES,
) -> dict[str, Path]:
    """Verify receipt-backed Parquets in `source_dir` and copy cleanly into `data_dir`."""
    root = Path(source_dir)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    paths.external_dir.mkdir(parents=True, exist_ok=True)
    outputs: dict[str, Path] = {}
    for name in tables:
        src_pq = _resolve_table_path(name, source_dir=root)
        receipt = verify_parquet_receipt(src_pq)
        dst_pq = paths.external_dir / TABLE_FILENAMES[name]
        src_rec = receipt_path_for(src_pq)
        dst_rec = receipt_path_for(dst_pq)
        if src_pq.resolve() != dst_pq.resolve():
            shutil.copy2(src_pq, dst_pq)
            shutil.copy2(src_rec, dst_rec)
        verify_parquet_receipt(dst_pq)
        outputs[name] = dst_pq
        logger.info(
            f"Verified Law-in-Force artifact {name}: {dst_pq} ({receipt.get('row_count')} rows)."
        )
    return outputs


def _resolve_active_interval_rows(
    frame: pd.DataFrame,
    *,
    state_abbr: str,
    as_of_iso: str,
    domain_col: str,
    domain_filter: str | None,
    record_kind: str,
) -> list[dict[str, Any]]:
    """Resolve active [effective_date, end_date) rows and supersession precedence for one frame."""
    if frame.empty:
        return []
    sub = frame.loc[frame["State_Abbr"].astype(str).str.upper() == state_abbr]
    if domain_filter is not None:
        sub = sub.loc[sub[domain_col].astype(str).str.lower() == domain_filter]
    if sub.empty:
        return []

    grouped: dict[str, list[dict[str, Any]]] = {}
    for rec in sub.to_dict(orient="records"):
        eff = clean_opt_str_scalar(rec.get("effective_date"))
        if eff is None or eff > as_of_iso:
            continue
        end = clean_opt_str_scalar(rec.get("end_date"))
        if end is not None and as_of_iso >= end:
            continue
        dom = str(rec[domain_col]).strip().lower()
        grouped.setdefault(dom, []).append(rec)

    resolved: list[dict[str, Any]] = []
    for dom in sorted(grouped):
        cands = grouped[dom]
        superseded_ids: set[str] = set()
        for c in cands:
            raw_sup = clean_opt_str_scalar(c.get("supersedes_event_id"))
            if raw_sup is not None:
                for token in raw_sup.split(";"):
                    tok = token.strip()
                    if tok:
                        superseded_ids.add(tok)
        non_sup = [
            c for c in cands if clean_opt_str_scalar(c.get("event_id")) not in superseded_ids
        ] or cands
        non_sup.sort(
            key=lambda c: (
                str(c.get("effective_date") or ""),
                bool(c.get("is_temporary") is True),
                str(c.get("event_id") or ""),
            )
        )
        winner = non_sup[-1]
        resolved.append(
            {
                "State_Abbr": state_abbr,
                "as_of_date": as_of_iso,
                "record_kind": record_kind,
                "domain": dom,
                "value": _clean_policy_str(winner.get("value")),
                "days": (
                    int(winner["days"])
                    if "days" in winner
                    and winner["days"] is not None
                    and not pd.isna(winner["days"])
                    else None
                ),
                "event_id": clean_opt_str_scalar(winner.get("event_id")),
                "effective_date": clean_opt_str_scalar(winner.get("effective_date")),
                "end_date": clean_opt_str_scalar(winner.get("end_date")),
                "ends_kind": clean_opt_str_scalar(winner.get("ends_kind")),
                "is_temporary": bool(winner.get("is_temporary") is True),
                "is_judicial_override": bool(winner.get("is_judicial_override") is True),
                "source_type": clean_opt_str_scalar(winner.get("source_type")),
                "citation_raw": clean_opt_str_scalar(winner.get("citation_raw")),
                "citation_normalized": clean_opt_str_scalar(winner.get("citation_normalized")),
                "citation_url": clean_opt_str_scalar(winner.get("citation_url")),
                "active_candidate_count": len(cands),
            }
        )
    return resolved


QUERY_RESULT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("as_of_date", pa.string()),
    ("record_kind", pa.string()),
    ("domain", pa.string()),
    ("value", pa.string()),
    ("days", pa.int64()),
    ("event_id", pa.string()),
    ("effective_date", pa.string()),
    ("end_date", pa.string()),
    ("ends_kind", pa.string()),
    ("is_temporary", pa.bool_()),
    ("is_judicial_override", pa.bool_()),
    ("source_type", pa.string()),
    ("citation_raw", pa.string()),
    ("citation_normalized", pa.string()),
    ("citation_url", pa.string()),
    ("active_candidate_count", pa.int64()),
)


def query_law_in_force(
    state: str,
    as_of_date: str | date | datetime,
    domain: str | None = None,
    *,
    events_df: pd.DataFrame | None = None,
    context_df: pd.DataFrame | None = None,
    include_context: bool = True,
    source_dir: Path | None = None,
    data_dir: Path | None = None,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Resolve the exact election law(s) in force for ``(state, as_of_date, domain)``.

    Uses exact half-open temporal intervals ``[effective_date, end_date)`` with supersession
    chain filtering and temporary/judicial override tie-breaking (verified 100.0% parity against
    Times, Places and Manner's 4,896 election-day rule cells).

    Parameters
    ----------
    state:
        Two-letter canonical USPS abbreviation (e.g. ``"NC"``, ``"WI"``, ``"DC"``).
    as_of_date:
        ISO date string ``"YYYY-MM-DD"`` or ``datetime.date``.
    domain:
        Optional policy name (e.g. ``"mail_eligibility"``, ``"voter_identification"`` /
        ``"voter_id"``, ``"drop_boxes"``, ``"mail_cure"``) or context layer (e.g.
        ``"mail_processing"``, ``"state_vra"``, ``"eric_member"``). When ``None``, returns
        all active policy domains (and context layers when ``include_context=True``).
    """
    state_norm = str(state).strip().upper()
    if len(state_norm) != 2 or not state_norm.isalpha():
        raise ValueError(f"Expected 2-letter State_Abbr, got {state!r}.")
    as_of_iso = _coerce_iso_date(as_of_date)
    domain_norm = _normalize_domain(domain)

    ev_frame = (
        events_df
        if events_df is not None
        else load_law_in_force_table(
            "law_in_force_events",
            source_dir=source_dir,
            data_dir=data_dir,
            verify_receipt=verify_receipt,
        )
    )
    rows = _resolve_active_interval_rows(
        ev_frame,
        state_abbr=state_norm,
        as_of_iso=as_of_iso,
        domain_col="policy",
        domain_filter=domain_norm,
        record_kind="policy",
    )

    if include_context:
        ctx_frame = context_df
        if ctx_frame is None and events_df is None:
            ctx_path = _resolve_table_path(
                "law_in_force_context",
                source_dir=source_dir,
                data_dir=data_dir,
            )
            if ctx_path.is_file():
                ctx_frame = load_law_in_force_table(
                    "law_in_force_context",
                    source_dir=source_dir,
                    data_dir=data_dir,
                    verify_receipt=verify_receipt,
                )
        if ctx_frame is not None and not ctx_frame.empty:
            rows.extend(
                _resolve_active_interval_rows(
                    ctx_frame,
                    state_abbr=state_norm,
                    as_of_iso=as_of_iso,
                    domain_col="layer",
                    domain_filter=domain_norm,
                    record_kind="context",
                )
            )

    out = pd.DataFrame(rows)
    return apply_arrow_schema(out, QUERY_RESULT_SCHEMA)


def _covi_voter_id_tier(row: Mapping[str, Any]) -> str | None:
    """Derive canonical 5-tier voter ID string from COVI raw binary columns."""

    def _is_one(key: str) -> bool:
        val = row.get(key)
        return val is not None and not pd.isna(val) and float(val) == 1.0

    if _is_one("strictphoto"):
        return "strict_photo"
    if _is_one("strictid"):
        return "strict_non_photo"
    if _is_one("nonstrictphoto"):
        return "non_strict_photo"
    if _is_one("nonstrictid"):
        return "non_strict_non_photo"
    if _is_one("novoterid"):
        return "none"
    return None


def _covi_opt_bin(row: Mapping[str, Any], *keys: str) -> int | None:
    for key in keys:
        val = row.get(key)
        if val is not None and not pd.isna(val):
            return int(round(float(val)))
    return None


def reconcile_tpm_vs_covi(
    tpm_elections_df: pd.DataFrame,
    covi_raw_df: pd.DataFrame,
    *,
    use_covid_sheet_for_2020: bool = False,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Cross-check overlapping TPM and COVI statutory rules without silently overwriting either.

    Compares 8 overlapping statutory dimensions across all shared ``(State_Abbr, Year)`` cells
    (typically 50 states x 4 overlapping cycles = 200 state-cycles):

    1. ``mail_eligibility`` vs. ``absenteeexcusereq``
    2. ``mail_automatic`` vs. ``noallmailvoting``
    3. ``same_day_registration`` vs. ``nosamedayreg``
    4. ``online_registration`` vs. ``noonlineregistration``
    5. ``automatic_registration`` vs. ``noautomaticreg`` / ``noautomaticregdmv``
    6. ``early_voting`` vs. ``noearlyvote``
    7. ``permanent_mail_list`` vs. ``nopermanentabsentee``
    8. ``voter_identification`` vs. COVI 5-tier voter ID columns

    Returns ``(per_state_year_df, summary_dict)``.
    """
    if tpm_elections_df.empty or covi_raw_df.empty:
        empty = pd.DataFrame(
            columns=[
                "State_Abbr",
                "Year",
                "compared_rules_count",
                "agreed_rules_count",
                "disagreement_count",
                "disagreement_rules",
            ]
        )
        return empty, {
            "state_cycles_compared": 0,
            "total_rule_comparisons": 0,
            "total_rule_agreements": 0,
            "overall_agreement_rate": None,
            "per_rule": {},
            "sample_disagreements": [],
        }

    if use_covid_sheet_for_2020:
        covi_sel = covi_raw_df.loc[
            (covi_raw_df["Year"] != 2020)
            | (covi_raw_df["is_covid_emergency_snapshot"].astype(bool))
        ]
    else:
        covi_sel = covi_raw_df.loc[~covi_raw_df["is_covid_emergency_snapshot"].astype(bool)]

    covi_lookup: dict[tuple[str, int], dict[str, Any]] = {}
    for rec in covi_sel.to_dict(orient="records"):
        st = clean_opt_str_scalar(rec.get("State_Abbr"))
        yr = rec.get("Year")
        if st is not None and yr is not None and not pd.isna(yr):
            covi_lookup[(st.upper(), int(yr))] = rec

    per_rule_stats: dict[str, dict[str, int]] = {}
    sample_disagreements: list[dict[str, Any]] = []
    per_row: list[dict[str, Any]] = []

    def _record(
        rule_name: str,
        st: str,
        yr: int,
        tpm_val: Any,
        covi_val: Any,
        agrees: bool,
        disagreed_list: list[str],
    ) -> None:
        bucket = per_rule_stats.setdefault(rule_name, {"compared": 0, "agreed": 0, "disagreed": 0})
        bucket["compared"] += 1
        if agrees:
            bucket["agreed"] += 1
        else:
            bucket["disagreed"] += 1
            disagreed_list.append(rule_name)
            if len(sample_disagreements) < 40:
                sample_disagreements.append(
                    {
                        "State_Abbr": st,
                        "Year": yr,
                        "rule": rule_name,
                        "tpm_value": str(tpm_val),
                        "covi_value": str(covi_val),
                    }
                )

    for trec in tpm_elections_df.to_dict(orient="records"):
        st = clean_opt_str_scalar(trec.get("State_Abbr"))
        yr_raw = trec.get("Year")
        if st is None or yr_raw is None or pd.isna(yr_raw):
            continue
        yr = int(yr_raw)
        crec = covi_lookup.get((st.upper(), yr))
        if crec is None:
            continue

        compared = 0
        agreed = 0
        disagreed_rules: list[str] = []

        # 1. Mail excuse required
        tpm_mail = _clean_policy_str(trec.get("mail_eligibility"))
        covi_excuse = _covi_opt_bin(crec, "absenteeexcusereq")
        if tpm_mail is not None and covi_excuse is not None:
            tpm_excuse = 1 if tpm_mail == "excuse_required" else 0
            ok = tpm_excuse == covi_excuse
            compared += 1
            agreed += int(ok)
            _record("mail_excuse_required", st, yr, tpm_mail, covi_excuse, ok, disagreed_rules)

        # 2. All-mail automatic
        tpm_allmail = _clean_policy_str(trec.get("mail_automatic"))
        covi_noall = _covi_opt_bin(crec, "noallmailvoting")
        if tpm_allmail is not None and covi_noall is not None:
            tpm_is_all = 1 if tpm_allmail in {"ballots_mailed", "all_voters"} else 0
            covi_is_all = 1 if covi_noall == 0 else 0
            ok = tpm_is_all == covi_is_all
            compared += 1
            agreed += int(ok)
            _record("all_mail_voting", st, yr, tpm_allmail, covi_noall, ok, disagreed_rules)

        # 3. Same-day registration
        tpm_sdr = _clean_policy_str(trec.get("same_day_registration"))
        covi_nosdr = _covi_opt_bin(crec, "nosamedayreg")
        if tpm_sdr is not None and covi_nosdr is not None:
            tpm_has_sdr = 0 if tpm_sdr in {"no", "none"} else 1
            covi_has_sdr = 1 if covi_nosdr == 0 else 0
            ok = tpm_has_sdr == covi_has_sdr
            compared += 1
            agreed += int(ok)
            _record("same_day_registration", st, yr, tpm_sdr, covi_nosdr, ok, disagreed_rules)

        # 4. Online voter registration
        tpm_ovr = _clean_policy_str(trec.get("online_registration"))
        covi_noovr = _covi_opt_bin(crec, "noonlineregistration")
        if tpm_ovr is not None and covi_noovr is not None:
            tpm_has_ovr = 1 if tpm_ovr != "no" else 0
            covi_has_ovr = 1 if covi_noovr == 0 else 0
            ok = tpm_has_ovr == covi_has_ovr
            compared += 1
            agreed += int(ok)
            _record("online_registration", st, yr, tpm_ovr, covi_noovr, ok, disagreed_rules)

        # 5. Automatic voter registration
        tpm_avr = _clean_policy_str(trec.get("automatic_registration"))
        covi_noavr = _covi_opt_bin(crec, "noautomaticreg", "noautomaticregdmv")
        if tpm_avr is not None and covi_noavr is not None:
            tpm_has_avr = 0 if tpm_avr == "no" else 1
            covi_has_avr = 1 if covi_noavr == 0 else 0
            ok = tpm_has_avr == covi_has_avr
            compared += 1
            agreed += int(ok)
            _record("automatic_registration", st, yr, tpm_avr, covi_noavr, ok, disagreed_rules)

        # 6. Early in-person voting
        tpm_ev = _clean_policy_str(trec.get("early_voting"))
        covi_noev = _covi_opt_bin(crec, "noearlyvote")
        if tpm_ev is not None and covi_noev is not None:
            tpm_has_ev = 0 if tpm_ev == "none" else 1
            covi_has_ev = 1 if covi_noev == 0 else 0
            ok = tpm_has_ev == covi_has_ev
            compared += 1
            agreed += int(ok)
            _record("early_voting", st, yr, tpm_ev, covi_noev, ok, disagreed_rules)

        # 7. Permanent mail list (universal permanent list vs COVI NoPermanentAbsentee)
        tpm_perm = _clean_policy_str(trec.get("permanent_mail_list"))
        covi_noperm = _covi_opt_bin(crec, "nopermanentabsentee")
        if tpm_perm is not None and covi_noperm is not None:
            tpm_has_perm = 1 if tpm_perm in {"any_voter", "yes"} else 0
            covi_has_perm = 1 if covi_noperm == 0 else 0
            ok = tpm_has_perm == covi_has_perm
            compared += 1
            agreed += int(ok)
            _record("permanent_mail_list", st, yr, tpm_perm, covi_noperm, ok, disagreed_rules)

        # 8. Voter identification tier
        tpm_vid = _clean_policy_str(trec.get("voter_identification"))
        covi_vid = _covi_voter_id_tier(crec)
        if tpm_vid is not None and covi_vid is not None:
            ok = tpm_vid == covi_vid
            compared += 1
            agreed += int(ok)
            _record("voter_identification_tier", st, yr, tpm_vid, covi_vid, ok, disagreed_rules)

        per_row.append(
            {
                "State_Abbr": st.upper(),
                "Year": yr,
                "compared_rules_count": compared,
                "agreed_rules_count": agreed,
                "disagreement_count": compared - agreed,
                "disagreement_rules": "; ".join(disagreed_rules) if disagreed_rules else None,
            }
        )

    total_compared = sum(v["compared"] for v in per_rule_stats.values())
    total_agreed = sum(v["agreed"] for v in per_rule_stats.values())
    per_rule_summary = {
        rule: {
            **counts,
            "agreement_rate": round(counts["agreed"] / counts["compared"], 4)
            if counts["compared"]
            else None,
        }
        for rule, counts in sorted(per_rule_stats.items())
    }
    summary = {
        "use_covid_sheet_for_2020": bool(use_covid_sheet_for_2020),
        "state_cycles_compared": len(per_row),
        "total_rule_comparisons": total_compared,
        "total_rule_agreements": total_agreed,
        "total_rule_disagreements": total_compared - total_agreed,
        "overall_agreement_rate": round(total_agreed / total_compared, 4)
        if total_compared
        else None,
        "per_rule": per_rule_summary,
        "sample_disagreements": sample_disagreements,
    }
    return pd.DataFrame(per_row), summary


def write_law_in_force_table(
    df: pd.DataFrame,
    table_name: str,
    out_dir: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    """Schema-lock, PII-check, and write one Law-in-Force Parquet with sibling `.sha256.json`."""
    if table_name not in TABLE_FILENAMES:
        raise ValueError(f"Unknown law-in-force table {table_name!r}.")
    out_df = df.copy()
    if table_name in TABLE_SCHEMAS:
        out_df = apply_arrow_schema(out_df, TABLE_SCHEMAS[table_name])
    if "State_Abbr" in out_df.columns and not out_df.empty:
        out_df["State_Abbr"] = normalize_state_abbr(out_df["State_Abbr"])
    return write_parquet_with_receipt(
        out_df,
        Path(out_dir) / TABLE_FILENAMES[table_name],
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Verify or query Law-in-Force Tier C Parquet tables."
    )
    parser.add_argument("--source-dir", type=Path, required=True, help="Directory with Parquets.")
    parser.add_argument("--state", type=str, default=None, help="Optional 2-letter State_Abbr.")
    parser.add_argument("--as-of", type=str, default=None, help="Optional ISO date YYYY-MM-DD.")
    parser.add_argument("--domain", type=str, default=None, help="Optional policy/context domain.")
    args = parser.parse_args(argv)

    receipts = verify_law_in_force_bundle(args.source_dir)
    logger.success(f"Verified {len(receipts)} Law-in-Force Parquet receipts in {args.source_dir}.")
    if args.state and args.as_of:
        res = query_law_in_force(
            args.state,
            args.as_of,
            args.domain,
            source_dir=args.source_dir,
        )
        print(res.to_string(index=False))


if __name__ == "__main__":
    main()
