"""Pure 8-dependency Tier C reader and ODCS specs for Dream #5 MRP and AGOL wait discovery.

Consumes immutable, receipt-backed Parquet artifacts produced offline by:
1. ``scripts/dreams/wait_times_mrp/fit_spae_mrp.py`` ->
   ``polling_wait_times_mrp_county.parquet`` (individual-level SPAE 2024 hierarchical MRP
   county wait-time risk estimates, honest 90% posterior predictive intervals, state-level
   MRP benchmarks, verified descriptive polling shock flags, and live telemetry hooks).
2. ``scripts/dreams/wait_times_mrp/discover_agol_wait_feeds.py`` ->
   ``agol_wait_time_discovery_catalog.parquet`` (T-14 pre-election ArcGIS Online metadata
   catalog classifying county polling wait-time FeatureServices and their safe allowlisted
   ``outFields`` projections).

Methodological, privacy, and KILL-gate guardrails:
- Enforces the Dream #5 quantitative KILL gate fail-closed: whenever
  ``mrp_point_estimates_killed`` is ``True`` (i.e., blind 5-fold county-grouped CV
  effective_n-weighted Spearman < 0.60 OR empirical 90% posterior predictive coverage < 85%),
  all synthetic county MRP point estimates and intervals MUST be NULL, and
  ``polling_wait_minutes`` may ONLY be populated from continuous observed live telemetry.
- Keeps SPAE 5-bin ordinal/probability wait scales strictly separate from continuous live
  telemetry minutes and right-censored coded interval feeds (such as LA County's 6-bin domain
  censored at ``61 = >1 hour``).
- Enforces strict positive allowlist projection (`project_allowlist_columns`) and rejects any
  AGOL discovery entry that uses wildcard ``outFields=*`` or retains personal owner/editor/POC
  columns.
- Zero network calls and zero non-allowlisted runtime imports (pure stdlib + 8 pinned deps).
"""

from __future__ import annotations

import json
from pathlib import Path
import re

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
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
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "wait_times_mrp_ingest"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "shocks_polls/wait_times_mrp"

WAIT_TIMES_MRP_COUNTY_PARQUET_NAME: str = "polling_wait_times_mrp_county.parquet"
AGOL_WAIT_DISCOVERY_PARQUET_NAME: str = "agol_wait_time_discovery_catalog.parquet"

VALID_VOTING_MODELS: frozenset[str] = frozenset(
    {"vote_center", "precinct_traditional", "all_mail_primary", "hybrid", "unknown"}
)
VALID_POLLING_WAIT_SOURCES: frozenset[str] = frozenset(
    {"live_telemetry_observed", "mrp_spae_2024_calibrated", "suppressed_kill_gate"}
)
VALID_MRP_SCALE_BASES: frozenset[str] = frozenset(
    {"spae_5bin_ordinal_probability", "live_telemetry_continuous", "suppressed_kill_gate"}
)
VALID_TELEMETRY_MEASUREMENT_TYPES: frozenset[str] = frozenset(
    {"continuous", "coded_interval_right_censored"}
)
VALID_CONSOLIDATION_SHOCK_SOURCES: frozenset[str] = frozenset(
    {"eavs_2020_2024", "publici_2012_2020", "both", "no_spike"}
)
VALID_DISCOVERY_WAIT_MEASUREMENT_TYPES: frozenset[str] = frozenset(
    {"continuous", "coded_interval_right_censored", "categorical_text", "unknown"}
)
VALID_DISCOVERY_SCHEMA_TEMPLATES: frozenset[str] = frozenset(
    {
        "esri_location_wait_times",
        "esri_voting_locations_currentwait",
        "esri_custom_wait_layer",
        "county_json_hub",
    }
)

MRP_SYNTHETIC_COUNTY_COLUMNS: tuple[str, ...] = (
    "mrp_wait_mean_minutes",
    "mrp_wait_ppi90_lo",
    "mrp_wait_ppi90_hi",
    "mrp_wait_over_30m_prob",
    "mrp_wait_over_30m_ppi90_lo",
    "mrp_wait_over_30m_ppi90_hi",
    "mrp_wait_over_60m_prob",
    "mrp_wait_over_60m_ppi90_lo",
    "mrp_wait_over_60m_ppi90_hi",
)

_DISCOVERY_FORBIDDEN_OUT_FIELD_RE = re.compile(
    r"^contact\d*$|"
    r"(^|_)(owner|editor\d*|last_?editor\d*|creator\d*|last_?edited_?user\d*|last_?edit_?user\d*|"
    r"created_?user\d*|modified_?by\d*|updated_?by\d*|edited_?by\d*|created_?by\d*|"
    r"poc\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|contact|person|user)|"
    r"contact\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|person|user)|"
    r"email|e_?mail|phone|telephone|mobile|cell|staff_?name\d*|clerk_?name\d*)($|_)",
    re.IGNORECASE,
)
_CAMEL_ACRONYM_RE = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CAMEL_LOWER_UPPER_RE = re.compile(r"([a-z0-9])([A-Z])")
_SEP_RE = re.compile(r"[\s\-./]+")

POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("voting_model", pa.string()),
        ("polling_wait_minutes", pa.float64()),
        ("polling_wait_source", pa.string()),
        ("mrp_scale_basis", pa.string()),
        ("mrp_wait_mean_minutes", pa.float64()),
        ("mrp_wait_ppi90_lo", pa.float64()),
        ("mrp_wait_ppi90_hi", pa.float64()),
        ("mrp_wait_over_30m_prob", pa.float64()),
        ("mrp_wait_over_30m_ppi90_lo", pa.float64()),
        ("mrp_wait_over_30m_ppi90_hi", pa.float64()),
        ("mrp_wait_over_60m_prob", pa.float64()),
        ("mrp_wait_over_60m_ppi90_lo", pa.float64()),
        ("mrp_wait_over_60m_ppi90_hi", pa.float64()),
        ("state_mrp_wait_mean_minutes", pa.float64()),
        ("state_mrp_wait_over_30m_prob", pa.float64()),
        ("state_mrp_wait_over_60m_prob", pa.float64()),
        ("spae_direct_wait_valid_n", pa.int64()),
        ("spae_direct_effective_n", pa.float64()),
        ("spae_direct_wait_mean_minutes", pa.float64()),
        ("spae_direct_wait_over_30m_share", pa.float64()),
        ("telemetry_sites_observed", pa.int64()),
        ("telemetry_wait_measurement_type", pa.string()),
        ("telemetry_wait_median_minutes", pa.float64()),
        ("telemetry_wait_p90_minutes", pa.float64()),
        ("density_calibrated_site_load", pa.float64()),
        ("prior_cycle_site_count", pa.int64()),
        ("current_cycle_site_count", pa.int64()),
        ("site_load_change_pct", pa.float64()),
        ("consolidation_load_spike_gt100pct", pa.bool_()),
        ("consolidation_shock_source", pa.string()),
        ("median_site_shift_miles", pa.float64()),
        ("distance_jump_gt025mi_flag", pa.bool_()),
        ("mrp_point_estimates_killed", pa.bool_()),
        ("mrp_kill_gate_passed", pa.bool_()),
        ("mrp_cv_spearman_weighted", pa.float64()),
        ("mrp_cv_ppi90_coverage", pa.float64()),
    ]
)

POLLING_WAIT_TIMES_MRP_COUNTY_ALLOWLIST: tuple[str, ...] = tuple(
    field.name for field in POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA
)

AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA: pa.Schema = pa.schema(
    [
        ("discovery_run_date", pa.string()),
        ("agol_item_id", pa.string()),
        ("layer_id", pa.int64()),
        ("feed_slug", pa.string()),
        ("owner_org", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("schema_template", pa.string()),
        ("service_url", pa.string()),
        ("http_status", pa.int64()),
        ("probe_latency_ms", pa.float64()),
        ("site_record_count", pa.int64()),
        ("wait_field_detected", pa.string()),
        ("wait_measurement_type", pa.string()),
        ("wait_category_field", pa.string()),
        ("people_in_line_field", pa.string()),
        ("site_status_field", pa.string()),
        ("source_edit_field", pa.string()),
        ("projected_out_fields", pa.string()),
        ("pii_columns_detected_and_to_strip", pa.string()),
        ("max_record_count", pa.int64()),
        ("last_modified_utc", pa.string()),
        ("is_active_wait_schema", pa.bool_()),
        ("ready_for_worker_registry", pa.bool_()),
        ("discovered_at_utc", pa.string()),
    ]
)

AGOL_WAIT_TIME_DISCOVERY_CATALOG_ALLOWLIST: tuple[str, ...] = tuple(
    field.name for field in AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA
)

_DIM_COUNTY_2022_FK = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "County 2022-vintage FIPS foreign key to single-PK dim_county_2022 "
        "(including CT Planning Regions 09110-09190)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "polling_wait_times_mrp_county": DatasetSpec(
        dataset_id="shocks_polls_polling_wait_times_mrp_county",
        table_name="polling_wait_times_mrp_county",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(_DIM_COUNTY_2022_FK,),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "polling_wait_minutes": "polling-wait-minutes",
        },
        caveats=(
            "Never uses raw registered_voters/polling_places ratios as a wait-time proxy "
            "(Abbasi et al. 2022; Clinton et al. 2020).",
            "Separates routine polling-place moves from operational capacity shocks via "
            "consolidation_load_spike_gt100pct (Abramson & Thrower 2025) and "
            "distance_jump_gt025mi_flag (Cantoni 2020).",
            "SPAE 5-bin ordinal/probability scale (mrp_wait_over_30m_prob, "
            "mrp_wait_over_60m_prob, and SPAE 5-bin ordinal midpoint expectation) is strictly "
            "separated from continuous live telemetry minutes and right-censored coded interval "
            "feeds.",
            "Hard KILL gate: when effective_n-weighted 5-fold county-grouped CV Spearman < 0.60 "
            "OR empirical 90% posterior predictive coverage < 85% across the N=213 SPAE holdout "
            "oracle, mrp_point_estimates_killed is True and all synthetic county mrp_wait_* "
            "estimates are strictly NULL while preserving verified descriptive shock flags, "
            "state-level MRP benchmarks, and live telemetry hooks.",
        ),
        description=(
            "County-level SPAE 2024 individual-level MRP polling wait-time risk table with "
            "KILL-gate suppression enforcement, state-level MRP benchmarks, descriptive "
            "consolidation/distance shock flags, and live telemetry hooks."
        ),
        physical_name=WAIT_TIMES_MRP_COUNTY_PARQUET_NAME,
        tags=("polling_places", "wait_times", "mrp", "shock_features", "dream_5"),
    ),
    "agol_wait_time_discovery_catalog": DatasetSpec(
        dataset_id="shocks_polls_agol_wait_time_discovery_catalog",
        table_name="agol_wait_time_discovery_catalog",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("discovery_run_date", "agol_item_id", "layer_id"),
        relationships=(_DIM_COUNTY_2022_FK,),
        concept_tags={
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Read-only T-14 pre-election ArcGIS Online metadata sweep probing layer /0?f=json "
            "schemas and returnCountOnly=true counts without downloading bulk geometries or "
            "bypassing 403/401 access controls.",
            "owner_org records only the public ArcGIS Online organization identifier (orgId); "
            "personal AGOL owner usernames and staff/editor/POC columns (Editor, Creator, "
            "last_edited_user, pocname, pocemail, pocphone) are strictly excluded.",
            "projected_out_fields must be an explicit minimal comma-separated allowlist (never "
            "'*') and maps verified upstream field quirks explicitly (e.g., VMS literal typo "
            "'wait_staus').",
        ),
        description=(
            "Pre-election ArcGIS Online discovery catalog of county polling-place wait-time "
            "FeatureServices with schema classification, PII strip manifests, and Worker "
            "readiness flags."
        ),
        physical_name=AGOL_WAIT_DISCOVERY_PARQUET_NAME,
        tags=("polling_places", "wait_times", "agol_discovery", "telemetry", "dream_5"),
    ),
}


def _norm_token(raw: str) -> str:
    text = str(raw).strip()
    text = _CAMEL_ACRONYM_RE.sub(r"\1_\2", text)
    text = _CAMEL_LOWER_UPPER_RE.sub(r"\1_\2", text)
    return _SEP_RE.sub("_", text).lower().strip("_")


def is_forbidden_discovery_out_field(raw: str) -> bool:
    """Return True if an ArcGIS field name represents personal owner, editor, or POC PII."""
    raw_low = str(raw).strip().lower()
    norm = _norm_token(raw)
    return bool(
        _DISCOVERY_FORBIDDEN_OUT_FIELD_RE.search(norm)
        or _DISCOVERY_FORBIDDEN_OUT_FIELD_RE.search(raw_low)
    )


def _assert_parquet_schema_matches(
    parquet_path: Path,
    expected_schema: pa.Schema,
    *,
    label: str,
) -> None:
    actual = pq.read_schema(parquet_path)
    expected_pairs = [(f.name, f.type) for f in expected_schema]
    actual_pairs = [(f.name, f.type) for f in actual]
    if actual_pairs != expected_pairs:
        raise ValueError(
            f"Arrow schema mismatch for {label} ({parquet_path.name}): "
            f"expected {expected_pairs[:6]}... ({len(expected_pairs)} cols), "
            f"got {actual_pairs[:6]}... ({len(actual_pairs)} cols)."
        )


def normalize_polling_wait_times_mrp_county(df: pd.DataFrame) -> pd.DataFrame:
    """Validate, enforce KILL-gate suppression semantics, and type-normalize MRP county table."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA)

    projected = project_allowlist_columns(df, POLLING_WAIT_TIMES_MRP_COUNTY_ALLOWLIST, strict=True)
    out = projected.copy()

    out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
    for str_col in (
        "voting_model",
        "polling_wait_source",
        "mrp_scale_basis",
        "telemetry_wait_measurement_type",
        "consolidation_shock_source",
    ):
        out[str_col] = clean_opt_str(out[str_col])

    for req_col in (
        "Year",
        "State_Abbr",
        "county_fips_2022",
        "voting_model",
        "polling_wait_source",
        "mrp_scale_basis",
        "mrp_point_estimates_killed",
        "mrp_kill_gate_passed",
    ):
        if out[req_col].isna().any():
            raise ValueError(
                f"polling_wait_times_mrp_county contains null required values in {req_col!r}."
            )

    dup_mask = out.duplicated(subset=["Year", "State_Abbr", "county_fips_2022"], keep=False)
    if dup_mask.any():
        sample = (
            out.loc[dup_mask, ["Year", "State_Abbr", "county_fips_2022"]].head(5).to_dict("records")
        )
        raise ValueError(f"Duplicate primary keys in polling_wait_times_mrp_county: {sample}")

    for col, allowed in (
        ("voting_model", VALID_VOTING_MODELS),
        ("polling_wait_source", VALID_POLLING_WAIT_SOURCES),
        ("mrp_scale_basis", VALID_MRP_SCALE_BASES),
        ("telemetry_wait_measurement_type", VALID_TELEMETRY_MEASUREMENT_TYPES),
        ("consolidation_shock_source", VALID_CONSOLIDATION_SHOCK_SOURCES),
    ):
        bad = sorted(set(out[col].dropna().tolist()) - allowed)
        if bad:
            raise ValueError(
                f"Unsupported {col} value(s): {bad!r}; expected subset of {sorted(allowed)!r}."
            )

    killed_bool = out["mrp_point_estimates_killed"].astype(bool)
    passed_bool = out["mrp_kill_gate_passed"].astype(bool)
    if (killed_bool == passed_bool).any():
        raise ValueError(
            "Contradictory KILL-gate flags: mrp_point_estimates_killed must equal "
            "not mrp_kill_gate_passed on every row."
        )

    # Right-censored coded telemetry must never populate continuous-minute quantiles.
    coded_mask = out["telemetry_wait_measurement_type"] == "coded_interval_right_censored"
    if coded_mask.any():
        for col in ("telemetry_wait_median_minutes", "telemetry_wait_p90_minutes"):
            if out.loc[coded_mask, col].notna().any():
                raise ValueError(
                    f"Coded right-censored telemetry row cannot populate continuous {col!r}."
                )
        bad_coded_src = coded_mask & (out["polling_wait_source"] == "live_telemetry_observed")
        if bad_coded_src.any():
            raise ValueError(
                "Coded right-censored telemetry row cannot set "
                "polling_wait_source='live_telemetry_observed' for continuous polling_wait_minutes."
            )

    # Hard KILL-gate enforcement: when killed, synthetic county MRP estimates MUST be NULL.
    if killed_bool.any():
        killed_rows = out.loc[killed_bool]
        for col in MRP_SYNTHETIC_COUNTY_COLUMNS:
            if killed_rows[col].notna().any():
                raise ValueError(
                    f"KILL-gate violation: mrp_point_estimates_killed=True but {col!r} "
                    f"contains {int(killed_rows[col].notna().sum())} non-null value(s)."
                )
        if (killed_rows["polling_wait_source"] == "mrp_spae_2024_calibrated").any():
            raise ValueError(
                "KILL-gate violation: polling_wait_source cannot be "
                "'mrp_spae_2024_calibrated' when mrp_point_estimates_killed=True."
            )
        suppressed_rows = killed_rows.loc[
            killed_rows["polling_wait_source"] == "suppressed_kill_gate"
        ]
        if suppressed_rows["polling_wait_minutes"].notna().any():
            raise ValueError(
                "KILL-gate violation: polling_wait_minutes must be NULL for "
                "polling_wait_source='suppressed_kill_gate'."
            )
        live_rows = killed_rows.loc[killed_rows["polling_wait_source"] == "live_telemetry_observed"]
        if not live_rows.empty:
            if (live_rows["telemetry_wait_measurement_type"] != "continuous").any():
                raise ValueError(
                    "polling_wait_source='live_telemetry_observed' requires "
                    "telemetry_wait_measurement_type='continuous'."
                )
            if live_rows["telemetry_wait_median_minutes"].isna().any():
                raise ValueError(
                    "polling_wait_source='live_telemetry_observed' requires non-null "
                    "telemetry_wait_median_minutes."
                )

    # Validate probability ranges and interval ordering when non-null.
    prob_cols = (
        "mrp_wait_over_30m_prob",
        "mrp_wait_over_30m_ppi90_lo",
        "mrp_wait_over_30m_ppi90_hi",
        "mrp_wait_over_60m_prob",
        "mrp_wait_over_60m_ppi90_lo",
        "mrp_wait_over_60m_ppi90_hi",
        "state_mrp_wait_over_30m_prob",
        "state_mrp_wait_over_60m_prob",
        "spae_direct_wait_over_30m_share",
    )
    for col in prob_cols:
        vals = pd.to_numeric(out[col], errors="coerce")
        bad_prob = vals.notna() & ((vals < 0.0) | (vals > 1.0) | (~np.isfinite(vals)))
        if bad_prob.any():
            raise ValueError(
                f"Probability column {col!r} has out-of-range value(s) outside [0, 1]."
            )

    for est_col, lo_col, hi_col in (
        ("mrp_wait_mean_minutes", "mrp_wait_ppi90_lo", "mrp_wait_ppi90_hi"),
        ("mrp_wait_over_30m_prob", "mrp_wait_over_30m_ppi90_lo", "mrp_wait_over_30m_ppi90_hi"),
        ("mrp_wait_over_60m_prob", "mrp_wait_over_60m_ppi90_lo", "mrp_wait_over_60m_ppi90_hi"),
    ):
        both = out[lo_col].notna() & out[hi_col].notna()
        if both.any():
            lo_v = pd.to_numeric(out.loc[both, lo_col], errors="coerce")
            hi_v = pd.to_numeric(out.loc[both, hi_col], errors="coerce")
            if (lo_v > hi_v + 1e-9).any():
                raise ValueError(f"Inverted 90% PPI bounds: {lo_col!r} > {hi_col!r}.")
        all_three = both & out[est_col].notna()
        if all_three.any():
            est_v = pd.to_numeric(out.loc[all_three, est_col], errors="coerce")
            lo_v = pd.to_numeric(out.loc[all_three, lo_col], errors="coerce")
            hi_v = pd.to_numeric(out.loc[all_three, hi_col], errors="coerce")
            if ((est_v < lo_v - 1e-6) | (est_v > hi_v + 1e-6)).any():
                raise ValueError(f"Point estimate {est_col!r} falls outside [{lo_col}, {hi_col}].")

    out = out.sort_values(["Year", "State_Abbr", "county_fips_2022"], kind="mergesort").reset_index(
        drop=True
    )
    typed = apply_arrow_schema(out, POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="polling_wait_times_mrp_county",
    )
    return typed


def normalize_agol_wait_time_discovery_catalog(df: pd.DataFrame) -> pd.DataFrame:
    """Validate, enforce zero-PII allowlist rules, and type-normalize AGOL discovery catalog."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA)

    projected = project_allowlist_columns(
        df, AGOL_WAIT_TIME_DISCOVERY_CATALOG_ALLOWLIST, strict=True
    )
    out = projected.copy()

    out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    for str_col in (
        "discovery_run_date",
        "agol_item_id",
        "feed_slug",
        "owner_org",
        "jurisdiction_name",
        "schema_template",
        "service_url",
        "wait_field_detected",
        "wait_measurement_type",
        "wait_category_field",
        "people_in_line_field",
        "site_status_field",
        "source_edit_field",
        "projected_out_fields",
        "pii_columns_detected_and_to_strip",
        "last_modified_utc",
        "discovered_at_utc",
    ):
        out[str_col] = clean_opt_str(out[str_col])

    for req_col in (
        "discovery_run_date",
        "agol_item_id",
        "layer_id",
        "feed_slug",
        "schema_template",
        "service_url",
        "wait_measurement_type",
        "pii_columns_detected_and_to_strip",
        "is_active_wait_schema",
        "ready_for_worker_registry",
        "discovered_at_utc",
    ):
        if out[req_col].isna().any():
            raise ValueError(
                f"agol_wait_time_discovery_catalog contains null required values in {req_col!r}."
            )

    dup_mask = out.duplicated(subset=["discovery_run_date", "agol_item_id", "layer_id"], keep=False)
    if dup_mask.any():
        sample = (
            out.loc[dup_mask, ["discovery_run_date", "agol_item_id", "layer_id"]]
            .head(5)
            .to_dict("records")
        )
        raise ValueError(f"Duplicate primary keys in agol_wait_time_discovery_catalog: {sample}")

    bad_mtypes = sorted(
        set(out["wait_measurement_type"].dropna().tolist()) - VALID_DISCOVERY_WAIT_MEASUREMENT_TYPES
    )
    if bad_mtypes:
        raise ValueError(
            f"Unsupported wait_measurement_type value(s): {bad_mtypes!r}; "
            f"expected subset of {sorted(VALID_DISCOVERY_WAIT_MEASUREMENT_TYPES)!r}."
        )

    bad_templates = sorted(
        set(out["schema_template"].dropna().tolist()) - VALID_DISCOVERY_SCHEMA_TEMPLATES
    )
    if bad_templates:
        raise ValueError(
            f"Unsupported schema_template value(s): {bad_templates!r}; "
            f"expected subset of {sorted(VALID_DISCOVERY_SCHEMA_TEMPLATES)!r}."
        )

    # Validate projected_out_fields (never '*' and never containing PII/audit fields) and JSON list.
    for row_idx, row in out.iterrows():
        out_fields_raw = row["projected_out_fields"]
        if pd.notna(out_fields_raw):
            tokens = [tok.strip() for tok in str(out_fields_raw).split(",") if tok.strip()]
            if "*" in tokens:
                raise ValueError(
                    f"Wildcard outFields='*' forbidden on discovery row {row_idx} "
                    f"({row['feed_slug']})."
                )
            for tok in tokens:
                if is_forbidden_discovery_out_field(tok):
                    raise ValueError(
                        f"PII/audit field {tok!r} forbidden inside projected_out_fields on "
                        f"discovery row {row_idx} ({row['feed_slug']})."
                    )
        try:
            parsed_pii = json.loads(str(row["pii_columns_detected_and_to_strip"]))
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Invalid JSON in pii_columns_detected_and_to_strip on row {row_idx}: {exc}"
            ) from exc
        if not isinstance(parsed_pii, list) or not all(isinstance(x, str) for x in parsed_pii):
            raise ValueError(
                f"pii_columns_detected_and_to_strip must be a JSON string array on row {row_idx}."
            )

        ready = bool(row["ready_for_worker_registry"])
        if ready:
            status = row["http_status"]
            active = bool(row["is_active_wait_schema"])
            has_fields = pd.notna(out_fields_raw) and bool(str(out_fields_raw).strip())
            if pd.isna(status) or int(status) != 200 or not active or not has_fields:
                raise ValueError(
                    f"ready_for_worker_registry=True requires http_status=200, "
                    f"is_active_wait_schema=True, and non-empty projected_out_fields "
                    f"(row {row_idx}, feed={row['feed_slug']!r})."
                )

    out = out.sort_values(
        ["discovery_run_date", "ready_for_worker_registry", "State_Abbr", "feed_slug"],
        ascending=[True, False, True, True],
        na_position="last",
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="agol_wait_time_discovery_catalog",
    )
    return typed


def load_polling_wait_times_mrp_county(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load and fail-closed verify a receipt-backed county polling wait MRP Parquet."""
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(
        target,
        POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA,
        label="polling_wait_times_mrp_county",
    )
    df = pd.read_parquet(target)
    return normalize_polling_wait_times_mrp_county(df)


def load_agol_wait_time_discovery_catalog(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load and fail-closed verify a receipt-backed AGOL wait-time discovery catalog Parquet."""
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(
        target,
        AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA,
        label="agol_wait_time_discovery_catalog",
    )
    df = pd.read_parquet(target)
    return normalize_agol_wait_time_discovery_catalog(df)


def run(
    data_dir: Path | None = None,
    *,
    mrp_county_path: Path | None = None,
    discovery_catalog_path: Path | None = None,
    verify_receipt: bool = True,
) -> dict[str, Path]:
    """Ingest verified Tier C MRP county estimates and AGOL discovery catalog into local store."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    written: dict[str, Path] = {}

    if mrp_county_path is not None:
        src = Path(mrp_county_path)
        df_mrp = load_polling_wait_times_mrp_county(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / WAIT_TIMES_MRP_COUNTY_PARQUET_NAME
        write_parquet_with_receipt(
            df_mrp,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain="voter_aggregate",
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written["polling_wait_times_mrp_county"] = out_path
        logger.info(f"Ingested polling_wait_times_mrp_county ({len(df_mrp)} rows) -> {out_path}")

    if discovery_catalog_path is not None:
        src = Path(discovery_catalog_path)
        df_cat = load_agol_wait_time_discovery_catalog(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / AGOL_WAIT_DISCOVERY_PARQUET_NAME
        write_parquet_with_receipt(
            df_cat,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain="public_facility",
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written["agol_wait_time_discovery_catalog"] = out_path
        logger.info(f"Ingested agol_wait_time_discovery_catalog ({len(df_cat)} rows) -> {out_path}")

    return written
