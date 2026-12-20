"""Pure 8-dep 7-state 8-stage mail-ballot lifecycle funnel (Haseltine & Albert 2024/2026).

Harmonizes administrative mail-ballot datasets across seven states (NC, Washoe NV, ME, GA, PA,
FL, CA) into one canonical ODCS v3.2.0 schema implementing:
1. **8-Stage Lifecycle Funnel** (Haseltine & Albert 2024/2026):
   ``requested -> issued -> mailed -> returned -> flagged_defect -> cured_or_substituted ->
   counted`` (plus ``rejected_total`` and explicit non-return attrition: ``undeliverable``,
   ``spoiled_or_cancelled``, ``unreturned_outstanding``).
2. **Strict Mail-Only Channel Isolation:** Washoe NV ballot-level logs are deduplicated to terminal
   per-voter election outcomes and filtered strictly to ``voting_method == "Mail"`` for
   ``domestic_mail`` rows, explicitly excluding Drop Box returns and UOCAVA returns (recording
   excluded counts transparently in ``excluded_dropbox_returns`` / ``excluded_uocava_returns``).
   NC and ME similarly isolate ``domestic_mail`` from Early Voting, Drop Box, and ``uocava_mail``.
3. **Separated Defect Taxonomy** (Shino et al. 2021; Herndon et al. 2025): Strictly separates
   **postal-lateness rejections** (``rej_postal_late``) from **signature mismatch**
   (``rej_signature_mismatch``), **missing signature** (``rej_signature_missing``), **objective
   envelope/witness/secrecy/date/ID defects** (``rej_envelope_objective``), and **other
   administrative rejections** (``rej_other_admin``).
4. **Mail-Only Arrival Curves** (Herron & Smith 2021): Computes ``T-7 / T-3 / T-1 / T-0`` and
   post-Election-Day cumulative arrival shares strictly on mail-only return dates (NC and Washoe
   NV), openly noting that ``median_send_to_return_days`` includes voter home holding time and
   is NOT pure USPS postal transit lag.
5. **Mandatory Lost-Votes Understatement Caveat** (Meredith et al. 2024): Every row carries
   ``lost_votes_understatement_flag = True`` and an explicit caveat documenting that rejected
   envelopes understate true lost votes by mail (e.g., >=47% more lost votes than documented
   rejections in PA 2022).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import date, datetime
import os
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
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
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_mail_lifecycle_funnel"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/mail_lifecycle_funnel"
FUNNEL_PARQUET_NAME: str = "mail_lifecycle_funnel_7state.parquet"

MEREDITH_UNDERSTATEMENT_NOTE: str = (
    "Documented mail ballot rejections understate true lost votes by mail (Meredith et al. 2024 "
    "documented >=47% more lost votes than rejected envelopes in PA 2022 due to unreturned "
    "requested ballots, undeliverable mail, and uncounted late arrivals); "
    "median_send_to_return_days includes voter home holding time and is not pure USPS transit."
)

WASHOE_ELECTION_DATES: dict[str, tuple[int, str]] = {
    "2026_primary": (2026, "2026-06-09"),
    "2026_general": (2026, "2026-11-03"),
    "2024_primary": (2024, "2024-06-11"),
    "2024_general": (2024, "2024-11-05"),
}

EAVS_GENERAL_DATES: dict[int, str] = {
    2020: "2020-11-03",
    2022: "2022-11-08",
    2024: "2024-11-05",
    2026: "2026-11-03",
}

CA_VOTECAL_ELECTION_DATES: dict[str, tuple[str, str]] = {
    "2024_march-primary-2024": ("2024_primary", "2024-03-05"),
    "2024_november-general-2024": ("2024_general", "2024-11-05"),
    "2025_november-04-2025-statewide-special": ("2025_special", "2025-11-04"),
    "2026_june-primary-2026": ("2026_primary", "2026-06-02"),
    "2026_november-general-2026": ("2026_general", "2026-11-03"),
}

MAIL_LIFECYCLE_FUNNEL_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=False),
        pa.field("election_id", pa.string(), nullable=False),
        pa.field("election_date", pa.string(), nullable=True),
        pa.field("State_Abbr", pa.string(), nullable=False),
        pa.field("county_fips_2022", pa.string(), nullable=False),
        pa.field("county_name", pa.string(), nullable=True),
        pa.field("geo_scope", pa.string(), nullable=False),
        pa.field("mail_channel", pa.string(), nullable=False),
        pa.field("issuance_regime", pa.string(), nullable=False),
        pa.field("source_granularity", pa.string(), nullable=False),
        pa.field("source_dataset_id", pa.string(), nullable=False),
        # Haseltine & Albert (2024/2026) 8-stage lifecycle counts
        pa.field("stage_1_requested", pa.int64(), nullable=True),
        pa.field("stage_2_issued", pa.int64(), nullable=True),
        pa.field("stage_3_mailed", pa.int64(), nullable=True),
        pa.field("stage_4_returned", pa.int64(), nullable=True),
        pa.field("stage_5_flagged_defect", pa.int64(), nullable=True),
        pa.field("stage_6_cured_or_substituted", pa.int64(), nullable=True),
        pa.field("stage_6a_cured_accepted", pa.int64(), nullable=True),
        pa.field("stage_6b_substituted_in_person", pa.int64(), nullable=True),
        pa.field("stage_7_counted", pa.int64(), nullable=True),
        pa.field("stage_8_rejected_total", pa.int64(), nullable=True),
        # Non-return attrition & channel exclusion audit counts
        pa.field("attrition_undeliverable", pa.int64(), nullable=True),
        pa.field("attrition_spoiled_or_cancelled", pa.int64(), nullable=True),
        pa.field("attrition_unreturned_outstanding", pa.int64(), nullable=True),
        pa.field("excluded_dropbox_returns", pa.int64(), nullable=True),
        pa.field("excluded_uocava_returns", pa.int64(), nullable=True),
        # Strict defect separation (Shino et al. 2021; Herndon et al. 2025)
        pa.field("rej_postal_late", pa.int64(), nullable=True),
        pa.field("rej_signature_mismatch", pa.int64(), nullable=True),
        pa.field("rej_signature_missing", pa.int64(), nullable=True),
        pa.field("rej_envelope_objective", pa.int64(), nullable=True),
        pa.field("rej_other_admin", pa.int64(), nullable=True),
        # Harmonized lifecycle rates
        pa.field("return_rate", pa.float64(), nullable=True),
        pa.field("counted_rate_of_returned", pa.float64(), nullable=True),
        pa.field("rejection_rate_of_returned", pa.float64(), nullable=True),
        pa.field("postal_late_share_of_returned", pa.float64(), nullable=True),
        pa.field("signature_mismatch_share_of_returned", pa.float64(), nullable=True),
        pa.field("envelope_objective_share_of_returned", pa.float64(), nullable=True),
        pa.field("cure_resolution_rate", pa.float64(), nullable=True),
        # Mail-only arrival curves (Herron & Smith 2021)
        pa.field("arrival_curve_n", pa.int64(), nullable=True),
        pa.field("arrival_share_by_t7", pa.float64(), nullable=True),
        pa.field("arrival_share_by_t3", pa.float64(), nullable=True),
        pa.field("arrival_share_by_t1", pa.float64(), nullable=True),
        pa.field("arrival_share_by_t0", pa.float64(), nullable=True),
        pa.field("arrival_share_post_t0", pa.float64(), nullable=True),
        pa.field("median_send_to_return_days", pa.float64(), nullable=True),
        # Accounting & literature caveats
        pa.field("funnel_identity_ok", pa.bool_(), nullable=False),
        pa.field("lost_votes_understatement_flag", pa.bool_(), nullable=False),
        pa.field("lost_votes_understatement_note", pa.string(), nullable=False),
    ]
)

USPS_SPM_COUNTY_ROLLUP_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=True),
        pa.field("week", pa.string(), nullable=True),
        pa.field("rptg_start_date", pa.string(), nullable=True),
        pa.field("rptg_end_date", pa.string(), nullable=True),
        pa.field("county_fips_2022", pa.string(), nullable=True),
        pa.field("mail_class", pa.string(), nullable=True),
        pa.field("zcta3_count", pa.int64(), nullable=True),
        pa.field("native_zcta3_weight_share", pa.float64(), nullable=True),
        pa.field("low_volume_weight_share", pa.float64(), nullable=True),
        pa.field("weighted_on_time_pct", pa.float64(), nullable=True),
        pa.field("weighted_on_time_plus1_pct", pa.float64(), nullable=True),
        pa.field("weighted_avg_days_to_deliver", pa.float64(), nullable=True),
        pa.field("usps_mod_suspended_po_count", pa.int64(), nullable=True),
        pa.field("usps_mod_active_sdc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_active_scf_count", pa.int64(), nullable=True),
        pa.field("usps_mod_mpfr_lpc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_has_sdc_or_mpfr", pa.bool_(), nullable=True),
    ]
)

USPS_SPM_ZCTA3_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=True),
        pa.field("week", pa.string(), nullable=True),
        pa.field("rptg_start_date", pa.string(), nullable=True),
        pa.field("rptg_end_date", pa.string(), nullable=True),
        pa.field("time_period", pa.string(), nullable=True),
        pa.field("zcta3", pa.string(), nullable=True),
        pa.field("mail_class", pa.string(), nullable=True),
        pa.field("prodt", pa.string(), nullable=True),
        pa.field("requested_area", pa.string(), nullable=True),
        pa.field("requested_district", pa.string(), nullable=True),
        pa.field("district_name", pa.string(), nullable=True),
        pa.field("returned_geo_level", pa.string(), nullable=True),
        pa.field("returned_geo_id", pa.string(), nullable=True),
        pa.field("geo_widened_flag", pa.bool_(), nullable=True),
        pa.field("on_time_pct", pa.float64(), nullable=True),
        pa.field("on_time_plus1_pct", pa.float64(), nullable=True),
        pa.field("avg_days_to_deliver", pa.float64(), nullable=True),
        pa.field("overall_moe_pct", pa.float64(), nullable=True),
        pa.field("low_volume_ind", pa.bool_(), nullable=True),
        pa.field("force_majeure", pa.bool_(), nullable=True),
        pa.field("primary_county_fips_2022", pa.string(), nullable=True),
        pa.field("primary_county_res_share", pa.float64(), nullable=True),
        pa.field("hud_county_count", pa.int64(), nullable=True),
        pa.field("hud_zip5_count", pa.int64(), nullable=True),
        pa.field("usps_mod_suspended_po_count", pa.int64(), nullable=True),
        pa.field("usps_mod_active_sdc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_active_scf_count", pa.int64(), nullable=True),
        pa.field("usps_mod_mpfr_lpc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_lpc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_total_facilities", pa.int64(), nullable=True),
        pa.field("usps_mod_has_sdc_or_mpfr", pa.bool_(), nullable=True),
        pa.field("usps_mod_has_suspended_po", pa.bool_(), nullable=True),
        pa.field("usps_mod_risk_tier", pa.string(), nullable=True),
    ]
)

NC_MAIL_ARRIVAL_COUNTY_AGG_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=True),
        pa.field("election_date", pa.string(), nullable=True),
        pa.field("State_Abbr", pa.string(), nullable=True),
        pa.field("county_fips_2022", pa.string(), nullable=True),
        pa.field("county_name", pa.string(), nullable=True),
        pa.field("mail_channel", pa.string(), nullable=True),
        pa.field("ballots_requested", pa.int64(), nullable=True),
        pa.field("ballots_sent", pa.int64(), nullable=True),
        pa.field("ballots_returned", pa.int64(), nullable=True),
        pa.field("ballots_accepted", pa.int64(), nullable=True),
        pa.field("ballots_cured", pa.int64(), nullable=True),
        pa.field("ballots_flagged_defect", pa.int64(), nullable=True),
        pa.field("ballots_rejected_total", pa.int64(), nullable=True),
        pa.field("rej_postal_late", pa.int64(), nullable=True),
        pa.field("rej_signature_mismatch", pa.int64(), nullable=True),
        pa.field("rej_signature_missing", pa.int64(), nullable=True),
        pa.field("rej_envelope_objective", pa.int64(), nullable=True),
        pa.field("rej_other_admin", pa.int64(), nullable=True),
        pa.field("ballots_undeliverable", pa.int64(), nullable=True),
        pa.field("ballots_spoiled_or_cancelled", pa.int64(), nullable=True),
        pa.field("ballots_substituted_in_person", pa.int64(), nullable=True),
        pa.field("returned_with_dates", pa.int64(), nullable=True),
        pa.field("arrived_le_t7", pa.int64(), nullable=True),
        pa.field("arrived_t6_to_t4", pa.int64(), nullable=True),
        pa.field("arrived_t3", pa.int64(), nullable=True),
        pa.field("arrived_t2", pa.int64(), nullable=True),
        pa.field("arrived_t1", pa.int64(), nullable=True),
        pa.field("arrived_t0", pa.int64(), nullable=True),
        pa.field("arrived_post_eday", pa.int64(), nullable=True),
        pa.field("share_arrived_by_t7", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t3", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t1", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t0", pa.float64(), nullable=True),
        pa.field("share_arrived_post_eday", pa.float64(), nullable=True),
        pa.field("median_send_to_return_days", pa.float64(), nullable=True),
        pa.field("p90_send_to_return_days", pa.float64(), nullable=True),
        pa.field("late_rejection_rate", pa.float64(), nullable=True),
        pa.field("signature_witness_defect_rate", pa.float64(), nullable=True),
        pa.field("envelope_defect_rate", pa.float64(), nullable=True),
        pa.field("understatement_caveat", pa.string(), nullable=True),
    ]
)

NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=True),
        pa.field("election_date", pa.string(), nullable=True),
        pa.field("State_Abbr", pa.string(), nullable=True),
        pa.field("county_fips_2022", pa.string(), nullable=True),
        pa.field("county_name", pa.string(), nullable=True),
        pa.field("mail_channel", pa.string(), nullable=True),
        pa.field("race", pa.string(), nullable=True),
        pa.field("ethnicity", pa.string(), nullable=True),
        pa.field("race_taxonomy_vintage", pa.string(), nullable=True),
        pa.field("k_suppressed", pa.bool_(), nullable=True),
        pa.field("suppression_kind", pa.string(), nullable=True),
        pa.field("ballots_sent", pa.int64(), nullable=True),
        pa.field("ballots_returned", pa.int64(), nullable=True),
        pa.field("ballots_accepted", pa.int64(), nullable=True),
        pa.field("ballots_cured", pa.int64(), nullable=True),
        pa.field("ballots_rejected_total", pa.int64(), nullable=True),
        pa.field("rej_postal_late", pa.int64(), nullable=True),
        pa.field("rej_signature_witness_envelope", pa.int64(), nullable=True),
        pa.field("share_arrived_by_t7", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t3", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t1", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t0", pa.float64(), nullable=True),
        pa.field("late_rejection_rate", pa.float64(), nullable=True),
        pa.field("signature_witness_defect_rate", pa.float64(), nullable=True),
    ]
)

_DIM_COUNTY_2022_FK = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022 (Census 2022+ FIPS).",
)
_DIM_STATE_FK = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state.",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mail_lifecycle_funnel_7state": build_state_admin_spec(
        dataset_id="state_admin_mail_lifecycle_funnel_7state",
        table_name="mail_lifecycle_funnel_7state",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "election_id", "State_Abbr", "county_fips_2022", "mail_channel"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                description=(
                    "Foreign key to dim_county_2022 across NC, NV, ME, GA, PA, FL, and CA counties."
                ),
            ),
            RelationshipSpec(
                from_columns=("Year", "county_fips_2022", "mail_channel"),
                to_dataset="nc_mail_arrival_county_agg",
                to_columns=("Year", "county_fips_2022", "mail_channel"),
                when_equals=("State_Abbr", "NC"),
                description=(
                    "North Carolina's arrival detail for the same county and channel "
                    "(NC rows only)."
                ),
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "stage_8_rejected_total": "mail-rejection-count",
        },
        caveats=(
            MEREDITH_UNDERSTATEMENT_NOTE,
            "Washoe NV terminal per-voter outcomes are partitioned into mutually exclusive "
            "channels: domestic_mail (strictly voting_method=='Mail' + non-UOCAVA in-person "
            "surrenders), uocava_mail (Mail_UOCAVA + EASE Military/Overseas + uocava_flag), and "
            "electronic_accessible_other (non-UOCAVA EASE ADA, EASE Tribal Member, and Email); "
            "Drop Box returns are excluded and counted explicitly in excluded_dropbox_returns, and "
            "returned UOCAVA ballots are counted explicitly in excluded_uocava_returns.",
            "Maine domestic_mail includes unreturned issued_type=='MV' ballots alongside "
            "rec_type=='MA' postal returns because unreturned MV ballots cannot distinguish "
            "intended postal vs. drop-box return; Drop Box (DB) returns are excluded explicitly.",
            "CA, PA, and FL EAVS county aggregates bundle mail and drop-box returns and are "
            "explicitly tagged mail_channel='mail_combined_unsplit'; upstream FL EAVS counties "
            "where mail_count + mail_rej_tot > mail_ret (C1b) are preserved verbatim and flagged "
            "via funnel_identity_ok=False.",
            "Postal-lateness rejections are strictly separated from signature-mismatch and "
            "objective envelope/witness/date/secrecy defects.",
        ),
        description=(
            "Unified 7-state (NC, Washoe NV, ME, GA, PA, FL, CA) 8-stage mail-ballot lifecycle "
            "funnel harmonizing Haseltine & Albert (2024/2026) stage transitions, separated defect "
            "taxonomies, and mail-only T-7/T-3/T-1/T-0 arrival curves."
        ),
    ),
    "usps_spm_county_rollup": DatasetSpec(
        dataset_id="state_admin_usps_spm_county_rollup",
        table_name="usps_spm_county_rollup",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="public",
        primary_key=("Year", "week", "mail_class", "county_fips_2022"),
        relationships=(),
        concept_tags={
            "Year": "election-year",
            "county_fips_2022": None,
        },
        skip_auto_links=("county_fips_2022",),
        caveats=(
            "County USPS SPM scores are weighted by HUD 2026 Q3 residential address share "
            "P(zcta3 | county) with tot_ratio fallback when res_ratio sums to 0.",
            "Check native_zcta3_weight_share to distinguish native 2026 ZCTA3 coverage from "
            "2024 district-widened coverage; low_volume_weight_share is null for 2024 rows.",
            "The current published snapshot retains 64 HUD 00060/00064/00068/00070 Pacific/FAS "
            "pseudo-county rows outside dim_county_2022 (so county_fips_2022 suppresses the "
            "RefSpec county-fips-2022 concept tag and opts out of dim_county_2022 auto-linking); "
            "fetch_usps_spm_zcta3.py filters ^00 pseudo-counties on future rebuilds.",
        ),
        description=(
            "HUD residential-weighted county-level USPS Service Performance Measurement (SPM) "
            "Election Mail and Single-Piece First-Class weekly (W41-W44) delivery rollup with "
            "USPS S&DC, MPFR/LPC, and suspended post office modernization counts."
        ),
        physical_name="usps_spm_county_rollup.parquet",
        tags=("usps", "spm", "county_rollup", "mail_lifecycle", "dream4"),
    ),
    "usps_spm_zcta3": DatasetSpec(
        dataset_id="state_admin_usps_spm_zcta3",
        table_name="usps_spm_zcta3",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        visibility="public",
        primary_key=("Year", "week", "mail_class", "zcta3"),
        relationships=(
            RelationshipSpec(
                from_columns=("primary_county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Primary HUD county_fips_2022 foreign key to single-PK dim_county_2022."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "zcta3": "zcta3",
            "primary_county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Weekly USPS SPM Election Mail and Single-Piece First-Class metrics at 3-digit "
            "ZCTA3 grain (W41-W44); geo_widened_flag=True indicates district-level widening.",
        ),
        description=(
            "Weekly USPS Service Performance Measurement (SPM) ZCTA3 Election Mail and "
            "Single-Piece First-Class performance with HUD primary county and USPS modernization "
            "facility exposure."
        ),
        physical_name="usps_spm_zcta3.parquet",
        tags=("usps", "spm", "zcta3", "mail_lifecycle", "dream4"),
    ),
    "nc_mail_arrival_county_agg": DatasetSpec(
        dataset_id="state_admin_nc_mail_arrival_county_agg",
        table_name="nc_mail_arrival_county_agg",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="public",
        primary_key=("Year", "county_fips_2022", "mail_channel"),
        relationships=(_DIM_COUNTY_2022_FK, _DIM_STATE_FK),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "ballots_rejected_total": "mail-rejection-count",
        },
        caveats=(
            MEREDITH_UNDERSTATEMENT_NOTE,
            "Strictly isolates domestic_mail from uocava_mail using NC SBE ballot-level return "
            "timestamps across T-7, T-3, T-1, T-0, and post-Election-Day arrival windows.",
        ),
        description=(
            "North Carolina county-by-channel mail-ballot lifecycle counts, defect decomposition, "
            "and T-7/T-3/T-1/T-0 cumulative arrival curves."
        ),
        physical_name="nc_mail_arrival_county_agg.parquet",
        tags=("nc", "mail_lifecycle", "arrival_curves", "dream4"),
    ),
    "nc_mail_arrival_county_race_k11": DatasetSpec(
        dataset_id="state_admin_nc_mail_arrival_county_race_k11",
        table_name="nc_mail_arrival_county_race_k11",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="public",
        primary_key=("Year", "county_fips_2022", "mail_channel", "race", "ethnicity"),
        relationships=(
            _DIM_COUNTY_2022_FK,
            _DIM_STATE_FK,
            RelationshipSpec(
                from_columns=("Year", "county_fips_2022", "mail_channel"),
                to_dataset="nc_mail_arrival_county_agg",
                to_columns=("Year", "county_fips_2022", "mail_channel"),
                description="The same county, year and channel for all voters.",
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
            "ballots_rejected_total": "mail-rejection-count",
        },
        caveats=(
            MEREDITH_UNDERSTATEMENT_NOTE,
            "Self-reported NC voter-file race and ethnicity only (state_voter_file_legacy); "
            "enforces k >= 11 suppression across all published counts and derived rates.",
        ),
        description=(
            "North Carolina county-by-race-by-ethnicity mail-ballot arrival and rejection "
            "aggregates under k >= 11 disclosure control (self-reported race only)."
        ),
        physical_name="nc_mail_arrival_county_race_k11.parquet",
        tags=("nc", "mail_lifecycle", "race", "k11", "dream4"),
    ),
}

# Clean Wave-2A-ready DatasetSpec for the rebuilt 51,664-row usps_spm_county_rollup Parquet
# (after stripping the 64 HUD 00060/00064/00068/00070 pseudo-county rows). Wave 1 keeps
# DATASET_SPECS["usps_spm_county_rollup"] backward-compatible with the prior 51,728-row live
# snapshot; Wave 2A swaps DATASET_SPECS["usps_spm_county_rollup"] to
# USPS_SPM_COUNTY_ROLLUP_CLEAN_SPEC upon publishing the rebuilt Parquet.
USPS_SPM_COUNTY_ROLLUP_CLEAN_SPEC: DatasetSpec = DatasetSpec(
    dataset_id="state_admin_usps_spm_county_rollup",
    table_name="usps_spm_county_rollup",
    tier="C",
    origin="rule",
    entity_grain="voter_aggregate",
    visibility="public",
    primary_key=("Year", "week", "mail_class", "county_fips_2022"),
    relationships=(_DIM_COUNTY_2022_FK,),
    concept_tags={
        "Year": "election-year",
        "county_fips_2022": "county-fips-2022",
    },
    skip_auto_links=(),
    caveats=(
        "County USPS SPM scores are weighted by HUD 2026 Q3 residential address share "
        "P(zcta3 | county) with tot_ratio fallback when res_ratio sums to 0.",
        "Check native_zcta3_weight_share to distinguish native 2026 ZCTA3 coverage from "
        "2024 district-widened coverage; low_volume_weight_share is null for 2024 rows.",
        "HUD ^00 Pacific/FAS pseudo-counties (00060/00064/00068/00070) outside Census "
        "dim_county_2022 are stripped deterministically so 100% of county_fips_2022 values "
        "satisfy RefSpec county-fips-2022 and link cleanly to dim_county_2022.",
    ),
    description=(
        "HUD residential-weighted county-level USPS Service Performance Measurement (SPM) "
        "Election Mail and Single-Piece First-Class weekly (W41-W44) delivery rollup with "
        "USPS S&DC, MPFR/LPC, and suspended post office modernization counts."
    ),
    physical_name="usps_spm_county_rollup.parquet",
    tags=("usps", "spm", "county_rollup", "mail_lifecycle", "dream4"),
)


def _safe_rate(num: int | None, den: int | None) -> float | None:
    if num is None or den is None or den <= 0:
        return None
    return round(float(num) / float(den), 6)


def _normalize_iso_date_str(raw: object) -> str | None:
    """Normalize ISO ``YYYY-MM-DD`` or US ``MM/DD/YYYY`` election dates to ISO ``YYYY-MM-DD``."""
    if raw is None or pd.isna(raw):
        return None
    text = str(raw).strip().split(" ", 1)[0].strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d", "%m-%d-%Y"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return text


def _check_funnel_identity(row: Mapping[str, Any]) -> bool:
    """Verify core 8-stage accounting, monotonicity, and rejection-decomposition identities."""
    s1 = row.get("stage_1_requested")
    s2 = row.get("stage_2_issued")
    s3 = row.get("stage_3_mailed")
    ret = row.get("stage_4_returned")
    s5 = row.get("stage_5_flagged_defect")
    s6a = row.get("stage_6a_cured_accepted")
    cnt = row.get("stage_7_counted")
    rej = row.get("stage_8_rejected_total")

    # Non-negativity on all reported counts
    for key in (
        "stage_1_requested",
        "stage_2_issued",
        "stage_3_mailed",
        "stage_4_returned",
        "stage_5_flagged_defect",
        "stage_6_cured_or_substituted",
        "stage_6a_cured_accepted",
        "stage_6b_substituted_in_person",
        "stage_7_counted",
        "stage_8_rejected_total",
        "rej_postal_late",
        "rej_signature_mismatch",
        "rej_signature_missing",
        "rej_envelope_objective",
        "rej_other_admin",
    ):
        val = row.get(key)
        if val is not None and int(val) < 0:
            return False

    # Funnel stage monotonicity: stage_4_returned <= stage_3_mailed <= stage_2_issued <= stage_1
    for lo_val, hi_val in ((ret, s3), (s3, s2), (s2, s1), (s6a, s5)):
        if lo_val is not None and hi_val is not None and int(lo_val) > int(hi_val):
            return False

    # Counted + rejected must not exceed returned
    if ret is not None and cnt is not None and rej is not None:
        if int(cnt) + int(rej) > int(ret):
            return False

    # When all 5 defect buckets and stage_8_rejected_total are populated, their sum must match
    defect_keys = (
        "rej_postal_late",
        "rej_signature_mismatch",
        "rej_signature_missing",
        "rej_envelope_objective",
        "rej_other_admin",
    )
    if rej is not None and all(row.get(k) is not None for k in defect_keys):
        defect_sum = sum(int(row[k]) for k in defect_keys)
        if defect_sum != int(rej):
            return False

    # Arrival shares must be monotonic non-decreasing: T-7 <= T-3 <= T-1 <= T-0 <= 1.0
    shares = [
        row.get("arrival_share_by_t7"),
        row.get("arrival_share_by_t3"),
        row.get("arrival_share_by_t1"),
        row.get("arrival_share_by_t0"),
    ]
    if all(s is not None for s in shares):
        s7, s3, s1, s0 = (float(s) for s in shares)
        if not (-1e-6 <= s7 <= s3 + 1e-6 <= s1 + 2e-6 <= s0 + 3e-6 <= 1.0 + 4e-6):
            return False

    return True


def _finalize_funnel_row(raw: dict[str, Any]) -> dict[str, Any]:
    """Attach derived rates, accounting identity verification, and Meredith caveats."""
    out = dict(raw)
    s3 = out.get("stage_3_mailed")
    s4 = out.get("stage_4_returned")
    s5 = out.get("stage_5_flagged_defect")
    s6a = out.get("stage_6a_cured_accepted")
    s6b = out.get("stage_6b_substituted_in_person")
    s7 = out.get("stage_7_counted")
    s8 = out.get("stage_8_rejected_total")

    if out.get("stage_6_cured_or_substituted") is None and (s6a is not None or s6b is not None):
        out["stage_6_cured_or_substituted"] = int(s6a or 0) + int(s6b or 0)

    out["return_rate"] = _safe_rate(s4, s3)
    out["counted_rate_of_returned"] = _safe_rate(s7, s4)
    out["rejection_rate_of_returned"] = _safe_rate(s8, s4)
    out["postal_late_share_of_returned"] = _safe_rate(out.get("rej_postal_late"), s4)
    out["signature_mismatch_share_of_returned"] = _safe_rate(out.get("rej_signature_mismatch"), s4)
    out["envelope_objective_share_of_returned"] = _safe_rate(out.get("rej_envelope_objective"), s4)
    out["cure_resolution_rate"] = _safe_rate(s6a, s5)

    for fld in MAIL_LIFECYCLE_FUNNEL_SCHEMA:
        if fld.name not in out:
            out[fld.name] = None

    out["lost_votes_understatement_flag"] = True
    out["lost_votes_understatement_note"] = MEREDITH_UNDERSTATEMENT_NOTE
    out["funnel_identity_ok"] = _check_funnel_identity(out)
    return out


# ---------------------------------------------------------------------------
# State 1: North Carolina (NC) - Ballots w/ Real Dates + UOCAVA Isolation
# ---------------------------------------------------------------------------


def build_nc_funnel_rows(nc_arrival_df: pd.DataFrame) -> list[dict[str, Any]]:
    """Harmonize NC re-ingested county mail arrival curves into 8-stage funnel rows."""
    rows: list[dict[str, Any]] = []
    for rec in nc_arrival_df.to_dict(orient="records"):
        yr = int(rec["Year"])
        chan = str(rec["mail_channel"])
        req = int(rec["ballots_requested"])
        sent = int(rec["ballots_sent"])
        ret = int(rec["ballots_returned"])
        acc = int(rec["ballots_accepted"])
        cured = int(rec["ballots_cured"])
        flagged = int(rec["ballots_flagged_defect"])
        rej = int(rec["ballots_rejected_total"])
        undel = int(rec["ballots_undeliverable"])
        spoil = int(rec["ballots_spoiled_or_cancelled"])
        subst_ev = int(rec.get("ballots_substituted_in_person", 0) or 0)
        unret = max(0, sent - ret - undel - spoil - subst_ev)

        rows.append(
            _finalize_funnel_row(
                {
                    "Year": yr,
                    "election_id": f"{yr}_general",
                    "election_date": str(rec["election_date"]),
                    "State_Abbr": "NC",
                    "county_fips_2022": str(rec["county_fips_2022"]).zfill(5),
                    "county_name": str(rec["county_name"]),
                    "geo_scope": "county",
                    "mail_channel": chan,
                    "issuance_regime": "no_excuse_absentee",
                    "source_granularity": "ballot_level_panel",
                    "source_dataset_id": f"nc_absentee_{yr}g_reingested",
                    "stage_1_requested": req,
                    "stage_2_issued": sent,
                    "stage_3_mailed": sent,
                    "stage_4_returned": ret,
                    "stage_5_flagged_defect": flagged,
                    "stage_6a_cured_accepted": cured,
                    "stage_6b_substituted_in_person": subst_ev,
                    "stage_7_counted": acc,
                    "stage_8_rejected_total": rej,
                    "attrition_undeliverable": undel,
                    "attrition_spoiled_or_cancelled": spoil,
                    "attrition_unreturned_outstanding": unret,
                    "excluded_dropbox_returns": 0,
                    "excluded_uocava_returns": 0,
                    "rej_postal_late": int(rec["rej_postal_late"]),
                    "rej_signature_mismatch": int(rec["rej_signature_mismatch"]),
                    "rej_signature_missing": int(rec["rej_signature_missing"]),
                    "rej_envelope_objective": int(rec["rej_envelope_objective"]),
                    "rej_other_admin": int(rec["rej_other_admin"]),
                    "arrival_curve_n": int(rec["returned_with_dates"]),
                    "arrival_share_by_t7": (
                        None
                        if pd.isna(rec["share_arrived_by_t7"])
                        else float(rec["share_arrived_by_t7"])
                    ),
                    "arrival_share_by_t3": (
                        None
                        if pd.isna(rec["share_arrived_by_t3"])
                        else float(rec["share_arrived_by_t3"])
                    ),
                    "arrival_share_by_t1": (
                        None
                        if pd.isna(rec["share_arrived_by_t1"])
                        else float(rec["share_arrived_by_t1"])
                    ),
                    "arrival_share_by_t0": (
                        None
                        if pd.isna(rec["share_arrived_by_t0"])
                        else float(rec["share_arrived_by_t0"])
                    ),
                    "arrival_share_post_t0": (
                        None
                        if pd.isna(rec["share_arrived_post_eday"])
                        else float(rec["share_arrived_post_eday"])
                    ),
                    "median_send_to_return_days": (
                        None
                        if pd.isna(rec["median_send_to_return_days"])
                        else float(rec["median_send_to_return_days"])
                    ),
                }
            )
        )
    return rows


# ---------------------------------------------------------------------------
# State 2: Washoe NV (Mail-Only Filtering, Excl. Drop Box & UOCAVA!) + NV Vivid
# ---------------------------------------------------------------------------

_WASHOE_STATUS_PRIORITY: dict[str, int] = {
    "Accepted": 90,
    "Rejected": 85,
    "Surrendered and Voted in Person": 80,
    "Voted In Person": 75,
    "Signature Cure Needed": 70,
    "Contact County Clerk": 68,
    "Under Review": 60,
    "Returned": 55,
    "Received": 50,
    "Returned Undeliverable": 40,
    "Mailed": 30,
    "Sent": 25,
    "Canceled": 20,
    "Created but not yet Mailed": 10,
    "Queued": 5,
}


def _classify_washoe_defect(status_reason: str) -> str:
    rsn = (status_reason or "").strip().upper()
    if "TOO LATE" in rsn or "POSTMARK" in rsn or "DEADLINE" in rsn:
        return "rej_postal_late"
    if "SIGNATURE DOES NOT MATCH" in rsn or "SIGNATURE SWAP" in rsn or "MISMATCH" in rsn:
        return "rej_signature_mismatch"
    if "NO SIGNATURE" in rsn or "MISSING SIGNATURE" in rsn:
        return "rej_signature_missing"
    if any(
        tok in rsn
        for tok in (
            "EMPTY ENVELOPE",
            "MULTIPLE BALLOTS",
            "IDENTIFYING MARK",
            "OATH",
            "ENVELOPE",
            "WITNESS",
            "NO ID",
        )
    ):
        return "rej_envelope_objective"
    return "rej_other_admin"


def build_nv_washoe_funnel_rows(washoe_panel_df: pd.DataFrame) -> list[dict[str, Any]]:
    """Harmonize Washoe NV daily panel filtered strictly to voting_method=='Mail' for domestic_mail.

    Deduplicates longitudinal daily snapshots to each voter's terminal state per election (while
    preserving ever-flagged cure history), strictly excludes Drop Box and UOCAVA returns from
    ``domestic_mail``, emits separate ``uocava_mail`` rows, and computes mail-only T-7/T-3/T-1/T-0
    arrival curves.
    """
    if washoe_panel_df.empty:
        return []

    df = washoe_panel_df.copy()
    # Strictly use mail_ballot_detail (signature_cure is a 100% overlapping subset;
    # in_person_turnout tracks in-person check-ins).
    if "report_type" in df.columns:
        mbd = df[df["report_type"] == "mail_ballot_detail"].copy()
    else:
        mbd = df.copy()
    if mbd.empty:
        return []

    mbd["_prio"] = mbd["ballot_status"].map(_WASHOE_STATUS_PRIORITY).fillna(0).astype(int)
    mbd["_last_dt"] = mbd["last_snapshot_date"].astype(str).fillna("")
    mbd["_cured_prio"] = (mbd["cure_status"].astype(str) == "CURED").astype(int)

    rows: list[dict[str, Any]] = []
    for elec_raw, grp in mbd.groupby("election", sort=True):
        elec = str(elec_raw)
        yr, edate_iso = WASHOE_ELECTION_DATES.get(elec, (2026, "2026-11-03"))
        eday = date.fromisoformat(edate_iso)

        # Track ever-flagged defect per voter across all snapshots in this election
        ever_flagged_voters = set(
            grp.loc[
                grp["cure_status"].isin(["CURE_NEEDED", "CURED"])
                | grp["ballot_status"].isin(
                    ["Signature Cure Needed", "Contact County Clerk", "Rejected"]
                ),
                "voter_hmac",
            ].unique()
        )
        ever_mailed_voters = set(
            grp.loc[
                grp["ballot_mail_date"].notna()
                | grp["ballot_status"].isin(
                    [
                        "Mailed",
                        "Sent",
                        "Accepted",
                        "Returned",
                        "Received",
                        "Under Review",
                        "Rejected",
                        "Signature Cure Needed",
                        "Contact County Clerk",
                        "Returned Undeliverable",
                        "Surrendered and Voted in Person",
                    ]
                ),
                "voter_hmac",
            ].unique()
        )

        # Collapse to terminal state per voter_hmac
        term = (
            grp.sort_values(
                ["voter_hmac", "_last_dt", "_prio", "_cured_prio"],
                ascending=[True, True, True, True],
                kind="mergesort",
            )
            .drop_duplicates(subset=["voter_hmac"], keep="last")
            .reset_index(drop=True)
        )

        # Partition terminal voters into 100% mutually exclusive channels (zero overlap!)
        returned_statuses = frozenset(
            {
                "Accepted",
                "Rejected",
                "Signature Cure Needed",
                "Contact County Clerk",
                "Returned",
                "Received",
                "Under Review",
            }
        )
        vm = term["voting_method"].fillna("").astype(str)
        bs = term["ballot_status"].fillna("").astype(str)
        uo_flag = term["uocava_flag"].astype("boolean").fillna(False).astype(bool)

        is_dropbox = vm == "Drop Box"
        is_uocava = (~is_dropbox) & (
            vm.isin(
                [
                    "Mail_UOCAVA",
                    "EASE Military Domestic",
                    "EASE Military Overseas",
                    "EASE Overseas Citizen",
                ]
            )
            | uo_flag
        )
        is_uocava_surr = is_uocava & (
            (vm == "Surrendered_In_Person") | (bs == "Surrendered and Voted in Person")
        )
        is_uocava_core = is_uocava & (~is_uocava_surr)

        is_dom_surr = (
            (~is_dropbox)
            & (~is_uocava)
            & (
                (vm == "Surrendered_In_Person")
                | ((vm == "Mail") & (bs == "Surrendered and Voted in Person"))
            )
        )
        is_dom_mail_core = (~is_dropbox) & (~is_uocava) & (~is_dom_surr) & (vm == "Mail")
        is_other_electronic = (
            (~is_dropbox)
            & (~is_uocava)
            & (~is_dom_surr)
            & (~is_dom_mail_core)
            & vm.isin(["EASE ADA", "EASE Tribal Member", "Email"])
        )

        dropbox_returns = int(is_dropbox.sum())
        uocava_returns = int((is_uocava_core & bs.isin(returned_statuses)).sum())

        # Mutually exclusive channels: domestic_mail, uocava_mail, electronic_accessible_other
        channel_specs = [
            (
                "domestic_mail",
                term[is_dom_mail_core],
                term[is_dom_surr],
                dropbox_returns,
                uocava_returns,
            ),
            (
                "uocava_mail",
                term[is_uocava_core],
                term[is_uocava_surr],
                0,
                0,
            ),
            (
                "electronic_accessible_other",
                term[is_other_electronic],
                term.iloc[0:0],
                0,
                0,
            ),
        ]

        for chan, sub, surr_sub, excl_db, excl_uo in channel_specs:
            if sub.empty and surr_sub.empty:
                continue

            subst_ip = int(len(surr_sub))
            n_issued = int(len(sub)) + subst_ip
            n_mailed = int(sub["voter_hmac"].isin(ever_mailed_voters).sum()) + int(
                surr_sub["voter_hmac"].isin(ever_mailed_voters).sum()
            )
            st = sub["ballot_status"].astype(str)
            cs = sub["cure_status"].astype(str)

            acc_mask = st == "Accepted"
            cured_mask = acc_mask & (cs == "CURED")
            rej_mask = st.isin(["Rejected", "Signature Cure Needed", "Contact County Clerk"])
            pending_ret_mask = st.isin(["Returned", "Received", "Under Review"])
            undel_mask = st == "Returned Undeliverable"
            canc_mask = st == "Canceled"
            ret_mask = acc_mask | rej_mask | pending_ret_mask

            n_ret = int(ret_mask.sum())
            n_acc = int(acc_mask.sum())
            n_cured = int(cured_mask.sum())
            n_rej = int(rej_mask.sum())
            n_flagged = int(sub["voter_hmac"].isin(ever_flagged_voters).sum())
            n_undel = int(undel_mask.sum())
            n_canc = int(canc_mask.sum())
            n_unret = max(0, n_mailed - n_ret - n_undel - n_canc - subst_ip)

            # Separate rejection defects strictly
            defect_counts = {
                "rej_postal_late": 0,
                "rej_signature_mismatch": 0,
                "rej_signature_missing": 0,
                "rej_envelope_objective": 0,
                "rej_other_admin": 0,
            }
            for rsn in sub.loc[rej_mask, "status_reason"].fillna("").tolist():
                defect_counts[_classify_washoe_defect(str(rsn))] += 1

            # Mail-only T-7 / T-3 / T-1 / T-0 arrival curves (STRICTLY on sub[ret_mask]!)
            ret_sub = sub.loc[ret_mask, ["ballot_mail_date", "ballot_returned_date"]].copy()
            rwd = t7 = t64 = t3 = t2 = t1 = t0 = post = 0
            lags: list[int] = []
            for mdt_s, rdt_s in zip(
                ret_sub["ballot_mail_date"].tolist(),
                ret_sub["ballot_returned_date"].tolist(),
                strict=True,
            ):
                if not rdt_s or pd.isna(rdt_s):
                    continue
                try:
                    rdt = date.fromisoformat(str(rdt_s)[:10])
                except ValueError:
                    continue
                delta = (rdt - eday).days
                # Guard against out-of-window date typos (> 180 days from election)
                if abs(delta) > 180:
                    continue
                rwd += 1
                if delta <= -7:
                    t7 += 1
                elif delta <= -4:
                    t64 += 1
                elif delta == -3:
                    t3 += 1
                elif delta == -2:
                    t2 += 1
                elif delta == -1:
                    t1 += 1
                elif delta == 0:
                    t0 += 1
                else:
                    post += 1

                if mdt_s and not pd.isna(mdt_s):
                    try:
                        mdt = date.fromisoformat(str(mdt_s)[:10])
                        lag = (rdt - mdt).days
                        if 0 <= lag <= 180:
                            lags.append(lag)
                    except ValueError:
                        pass

            rows.append(
                _finalize_funnel_row(
                    {
                        "Year": yr,
                        "election_id": elec,
                        "election_date": edate_iso,
                        "State_Abbr": "NV",
                        "county_fips_2022": "32031",
                        "county_name": "WASHOE",
                        "geo_scope": "county",
                        "mail_channel": chan,
                        "issuance_regime": "universal_mail",
                        "source_granularity": "ballot_level_panel",
                        "source_dataset_id": f"nv_washoe_mail_panel_{elec}",
                        "stage_1_requested": n_issued,
                        "stage_2_issued": n_issued,
                        "stage_3_mailed": n_mailed,
                        "stage_4_returned": n_ret,
                        "stage_5_flagged_defect": n_flagged,
                        "stage_6a_cured_accepted": n_cured,
                        "stage_6b_substituted_in_person": subst_ip,
                        "stage_7_counted": n_acc,
                        "stage_8_rejected_total": n_rej,
                        "attrition_undeliverable": n_undel,
                        "attrition_spoiled_or_cancelled": n_canc,
                        "attrition_unreturned_outstanding": n_unret,
                        "excluded_dropbox_returns": excl_db,
                        "excluded_uocava_returns": excl_uo,
                        **defect_counts,
                        "arrival_curve_n": rwd,
                        "arrival_share_by_t7": round(t7 / rwd, 6) if rwd > 0 else None,
                        "arrival_share_by_t3": round((t7 + t64 + t3) / rwd, 6) if rwd > 0 else None,
                        "arrival_share_by_t1": (
                            round((t7 + t64 + t3 + t2 + t1) / rwd, 6) if rwd > 0 else None
                        ),
                        "arrival_share_by_t0": (
                            round((t7 + t64 + t3 + t2 + t1 + t0) / rwd, 6) if rwd > 0 else None
                        ),
                        "arrival_share_post_t0": round(post / rwd, 6) if rwd > 0 else None,
                        "median_send_to_return_days": (
                            round(float(np.median(lags)), 3) if lags else None
                        ),
                    }
                )
            )
    return rows


# ---------------------------------------------------------------------------
# State 3: Maine (ME) - Mail-Only Isolation Fixing Commissioner-District Mapping
# ---------------------------------------------------------------------------


def build_me_funnel_rows(
    me_summary_df: pd.DataFrame,
    *,
    me_muni_county_map: Mapping[str, tuple[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """Harmonize Maine absentee summary isolating domestic mail (rec_type=='MA') from Drop Box."""
    if me_summary_df.empty:
        return []
    df = me_summary_df.copy()
    df["muni_key"] = df["municipality"].astype(str).str.strip().str.upper()

    if me_muni_county_map:
        df["county_fips_resolved"] = df["muni_key"].map(
            lambda m: me_muni_county_map.get(m, ("23000", "STATEWIDE_UNASSIGNED"))[0]
        )
        df["county_name_resolved"] = df["muni_key"].map(
            lambda m: me_muni_county_map.get(m, ("23000", "STATEWIDE_UNASSIGNED"))[1]
        )
    else:
        existing_fips = (
            df["county_fips_2022"].astype(str).where(df["county_fips_2022"].notna(), None)
        )
        df["county_fips_resolved"] = existing_fips.fillna("23000")
        df["county_name_resolved"] = "STATEWIDE_UNASSIGNED"

    rows: list[dict[str, Any]] = []
    for (yr_raw, cfips, cname), grp in df.groupby(
        ["Year", "county_fips_resolved", "county_name_resolved"], sort=True
    ):
        yr = int(yr_raw)
        rec_t = grp["rec_type"].fillna("").astype(str).str.strip().str.upper()
        iss_t = grp["issued_type"].fillna("").astype(str).str.strip().str.upper()
        req_t = grp["req_type"].fillna("").astype(str).str.strip().str.upper()
        btype = grp["ballot_type"].fillna("").astype(str).str.strip().str.upper()
        bst = grp["ballot_status"].fillna("").astype(str).str.strip().str.upper()
        rrsn = grp["rejection_reason"].fillna("").astype(str).str.strip().str.upper()
        cnts = pd.to_numeric(grp["ballot_count"], errors="coerce").fillna(0).astype(int)

        # Exclude in-person absentee at clerk (VP) from postal funnel; track Drop Box separately
        excl_db = int(cnts[rec_t == "DB"].sum())
        is_uocava = (
            (rec_t == "EL")
            | (iss_t == "EL")
            | (req_t == "FPCA")
            | (btype == "FW")
            | (iss_t == "FWAB")
        )
        excl_uo = int(cnts[is_uocava & rec_t.isin(["MA", "EL", "DB", "DV", "IF", "TP"])].sum())

        # Domestic mail: mailed out (issued_type=='MV') or returned by mail (rec_type=='MA'),
        # excluding DB, VP, DV, IF, TP, and UOCAVA!
        is_dom_mail = (~is_uocava) & ((rec_t == "MA") | ((iss_t == "MV") & (rec_t == "")))
        for chan, mask, edb, euo in (
            ("domestic_mail", is_dom_mail, excl_db, excl_uo),
            ("uocava_mail", is_uocava, 0, 0),
        ):
            sub_cnt = cnts[mask]
            if int(sub_cnt.sum()) == 0:
                continue
            sub_rec = rec_t[mask]
            sub_bst = bst[mask]
            sub_rrsn = rrsn[mask]

            mailed_tot = int(sub_cnt.sum())
            returned_mask = sub_rec.isin(["MA", "EL"])
            n_undel = int(sub_cnt[sub_rrsn == "BRU"].sum())
            n_subst = int(sub_cnt[sub_rrsn == "VIP"].sum())
            n_spoil = int(sub_cnt[sub_rrsn.isin(["SBR", "LDB"])].sum())
            n_unret = int(sub_cnt[(~returned_mask) & (sub_rrsn.isin(["BND", "VDR", ""]))].sum())

            acc_mask = returned_mask & sub_bst.isin(["ACT", "ACU", "ACH"])
            cured_mask = returned_mask & (sub_bst == "ACU")
            rej_mask = (
                returned_mask
                & sub_bst.isin(["REJ", "RNC"])
                & (~sub_rrsn.isin(["BRU", "VIP", "SBR", "LDB"]))
            )

            n_acc = int(sub_cnt[acc_mask].sum())
            n_cured = int(sub_cnt[cured_mask].sum())
            n_rej = int(sub_cnt[rej_mask].sum())
            n_ret = n_acc + n_rej
            n_flagged = int(
                sub_cnt[returned_mask & sub_bst.isin(["ACU", "ACH", "RNC"])].sum()
            ) + int(sub_cnt[rej_mask & (sub_bst == "REJ")].sum())

            r_late = int(sub_cnt[rej_mask & sub_rrsn.isin(["RAD", "BND"])].sum())
            r_sig_mm = int(sub_cnt[rej_mask & (sub_rrsn == "SNR")].sum())
            r_sig_ms = int(sub_cnt[rej_mask & (sub_rrsn == "ENS")].sum())
            r_env = int(sub_cnt[rej_mask & sub_rrsn.isin(["CBI", "CNC"])].sum())
            r_oth = max(0, n_rej - r_late - r_sig_mm - r_sig_ms - r_env)

            rows.append(
                _finalize_funnel_row(
                    {
                        "Year": yr,
                        "election_id": f"{yr}_general",
                        "election_date": EAVS_GENERAL_DATES.get(yr),
                        "State_Abbr": "ME",
                        "county_fips_2022": str(cfips).zfill(5),
                        "county_name": str(cname),
                        "geo_scope": "statewide_unassigned" if str(cfips) == "23000" else "county",
                        "mail_channel": chan,
                        "issuance_regime": "no_excuse_absentee",
                        "source_granularity": "county_admin_aggregate",
                        "source_dataset_id": f"me_absentee_summary_{yr}g",
                        "stage_1_requested": mailed_tot,
                        "stage_2_issued": mailed_tot,
                        "stage_3_mailed": mailed_tot,
                        "stage_4_returned": n_ret,
                        "stage_5_flagged_defect": n_flagged,
                        "stage_6a_cured_accepted": n_cured,
                        "stage_6b_substituted_in_person": n_subst,
                        "stage_7_counted": n_acc,
                        "stage_8_rejected_total": n_rej,
                        "attrition_undeliverable": n_undel,
                        "attrition_spoiled_or_cancelled": n_spoil,
                        "attrition_unreturned_outstanding": n_unret,
                        "excluded_dropbox_returns": edb,
                        "excluded_uocava_returns": euo,
                        "rej_postal_late": r_late,
                        "rej_signature_mismatch": r_sig_mm,
                        "rej_signature_missing": r_sig_ms,
                        "rej_envelope_objective": r_env,
                        "rej_other_admin": r_oth,
                    }
                )
            )
    return rows


# ---------------------------------------------------------------------------
# State 4: Georgia (GA) - Absentee by Mail & Electronic UOCAVA (Excl. Early IP)
# ---------------------------------------------------------------------------


def build_ga_funnel_rows(ga_df: pd.DataFrame) -> list[dict[str, Any]]:
    """Harmonize GA 2026 county absentee summary excluding Early In-Person voting."""
    if ga_df.empty:
        return []
    df = ga_df.copy()
    style = df["ballot_style"].fillna("").astype(str).str.strip().str.upper()
    df = df[style.isin(["ABSENTEE BY MAIL", "ELECTRONIC BALLOT DELIVERY"])].copy()
    if df.empty:
        return []

    df["mail_channel"] = np.where(
        df["ballot_style"].astype(str).str.upper() == "ELECTRONIC BALLOT DELIVERY",
        "uocava_mail",
        "domestic_mail",
    )
    df["county_fips_clean"] = df["county_fips_2022"].fillna("13000").astype(str).str.zfill(5)
    df["county_name_clean"] = df["county_name"].fillna("STATEWIDE_UNASSIGNED").astype(str)

    rows: list[dict[str, Any]] = []
    for (yr_raw, cfips, cname, chan), grp in df.groupby(
        ["Year", "county_fips_clean", "county_name_clean", "mail_channel"], sort=True
    ):
        yr = int(yr_raw)
        bst = grp["ballot_status"].fillna("").astype(str).str.strip().str.upper()
        rsn = grp["status_reason"].fillna("").astype(str).str.strip().str.upper()
        cnt = pd.to_numeric(grp["voter_count"], errors="coerce").fillna(0).astype(int)

        n_req = int(cnt.sum())
        app_rej = int(
            cnt[(bst == "") & rsn.str.contains("APPLICATION REJECTED|CURE PENDING")].sum()
        )
        n_issued = max(0, n_req - app_rej)
        n_acc = int(cnt[bst == "A"].sum())
        n_rej = int(cnt[bst == "R"].sum())
        n_ret = n_acc + n_rej
        n_undel = int(cnt[(bst == "C") & rsn.str.contains("UNDELIVERED")].sum())
        n_subst = int(cnt[(bst == "C") & rsn.str.contains("SURRENDER")].sum())
        n_canc_other = int(cnt[(bst == "C") & (~rsn.str.contains("UNDELIVERED|SURRENDER"))].sum())
        n_spoil = int(cnt[bst == "S"].sum()) + n_canc_other
        n_unret = int(cnt[bst == "I"].sum())

        rej_mask = bst == "R"
        r_late = int(cnt[rej_mask & rsn.str.contains("AFTER DEADLINE|LATE")].sum())
        r_sig_mm = int(cnt[rej_mask & rsn.str.contains("INVALID SIGNATURE|MISMATCH")].sum())
        r_sig_ms = int(cnt[rej_mask & rsn.str.contains("MISSING SIGNATURE")].sum())
        r_env = int(
            cnt[
                rej_mask & rsn.str.contains("ID INFORMATION|CURE NOT RECEIVED|MISSING PII|ENVELOPE")
            ].sum()
        )
        r_oth = max(0, n_rej - r_late - r_sig_mm - r_sig_ms - r_env)

        rows.append(
            _finalize_funnel_row(
                {
                    "Year": yr,
                    "election_id": f"{yr}_general",
                    "election_date": EAVS_GENERAL_DATES.get(yr),
                    "State_Abbr": "GA",
                    "county_fips_2022": str(cfips),
                    "county_name": str(cname),
                    "geo_scope": "statewide_unassigned" if str(cfips) == "13000" else "county",
                    "mail_channel": str(chan),
                    "issuance_regime": "no_excuse_absentee",
                    "source_granularity": "county_admin_aggregate",
                    "source_dataset_id": f"ga_absentee_{yr}g_county_summary",
                    "stage_1_requested": n_req,
                    "stage_2_issued": n_issued,
                    "stage_3_mailed": n_issued,
                    "stage_4_returned": n_ret,
                    "stage_5_flagged_defect": n_rej,
                    "stage_6a_cured_accepted": None,
                    "stage_6b_substituted_in_person": n_subst,
                    "stage_7_counted": n_acc,
                    "stage_8_rejected_total": n_rej,
                    "attrition_undeliverable": n_undel,
                    "attrition_spoiled_or_cancelled": n_spoil,
                    "attrition_unreturned_outstanding": n_unret,
                    "excluded_dropbox_returns": None,
                    "excluded_uocava_returns": 0,
                    "rej_postal_late": r_late,
                    "rej_signature_mismatch": r_sig_mm,
                    "rej_signature_missing": r_sig_ms,
                    "rej_envelope_objective": r_env,
                    "rej_other_admin": r_oth,
                }
            )
        )
    return rows


# ---------------------------------------------------------------------------
# State 5: Pennsylvania (PA) - SURE Status/Reasons (2024 & 2026) + DOS Primary
# ---------------------------------------------------------------------------


def build_pa_funnel_rows(
    pa_sure_df: pd.DataFrame,
    *,
    pa_dos_primary_df: pd.DataFrame | None = None,
) -> list[dict[str, Any]]:
    """Harmonize PA SURE mail status/reasons (2024/2026) into 8-stage funnel rows."""
    rows: list[dict[str, Any]] = []
    if not pa_sure_df.empty:
        df = pa_sure_df.copy()
        df["county_fips_clean"] = df["county_fips_2022"].fillna("42000").astype(str).str.zfill(5)
        df["county_name_clean"] = df["county_name"].fillna("STATEWIDE_UNASSIGNED").astype(str)

        for (yr_raw, cfips, cname), grp in df.groupby(
            ["Year", "county_fips_clean", "county_name_clean"], sort=True
        ):
            yr = int(yr_raw)
            disp = (
                grp["ballot_application_disposition"].fillna("").astype(str).str.strip().str.upper()
            )
            bst = grp["ballot_status"].fillna("").astype(str).str.strip().str.upper()
            rsn = grp["ballot_status_reason"].fillna("").astype(str).str.strip().str.upper()
            cnt = pd.to_numeric(grp["ballot_count"], errors="coerce").fillna(0).astype(int)

            n_req = int(cnt.sum())
            n_decl = int(cnt[disp.str.startswith("DECL")].sum())
            n_issued = max(0, n_req - n_decl)

            n_acc = int(cnt[bst == "VOTE RECORDED"].sum())
            n_unret = int(cnt[bst == "PENDING"].sum())

            canc_mask = bst == "CANCELLED"
            n_undel = int(cnt[canc_mask & rsn.str.contains("UNDELIVERABLE|UND BATCH")].sum())
            n_spoil = int(
                cnt[canc_mask & rsn.str.contains("REPLACED|LABEL CANCELLED|VOTER CANCELLED")].sum()
            )
            rej_mask = canc_mask & (
                ~rsn.str.contains(
                    "UNDELIVERABLE|UND BATCH|REPLACED|LABEL CANCELLED|VOTER CANCELLED"
                )
            )
            n_rej = int(cnt[rej_mask].sum())
            n_ret = n_acc + n_rej

            r_late = int(cnt[rej_mask & rsn.str.contains("AFTER DEADLINE|LATE")].sum())
            r_sig_mm = int(
                cnt[rej_mask & rsn.str.contains("SIGNATURE.*MISMATCH|INVALID SIG")].sum()
            )
            r_sig_ms = int(cnt[rej_mask & rsn.str.contains("NO SIGNATURE")].sum())
            r_env = int(
                cnt[
                    rej_mask & rsn.str.contains("SECRECY ENVELOPE|INCORRECT DATE|NO DATE|NO ID")
                ].sum()
            )
            r_oth = max(0, n_rej - r_late - r_sig_mm - r_sig_ms - r_env)

            rows.append(
                _finalize_funnel_row(
                    {
                        "Year": yr,
                        "election_id": f"{yr}_general",
                        "election_date": EAVS_GENERAL_DATES.get(yr),
                        "State_Abbr": "PA",
                        "county_fips_2022": str(cfips),
                        "county_name": str(cname),
                        "geo_scope": "statewide_unassigned" if str(cfips) == "42000" else "county",
                        "mail_channel": "mail_combined_unsplit",
                        "issuance_regime": "no_excuse_absentee",
                        "source_granularity": "county_admin_aggregate",
                        "source_dataset_id": f"pa_sure_mail_status_reasons_{yr}g",
                        "stage_1_requested": n_req,
                        "stage_2_issued": n_issued,
                        "stage_3_mailed": n_issued,
                        "stage_4_returned": n_ret,
                        "stage_5_flagged_defect": n_rej,
                        "stage_6a_cured_accepted": None,
                        "stage_6b_substituted_in_person": None,
                        "stage_7_counted": n_acc,
                        "stage_8_rejected_total": n_rej,
                        "attrition_undeliverable": n_undel,
                        "attrition_spoiled_or_cancelled": n_spoil,
                        "attrition_unreturned_outstanding": n_unret,
                        "excluded_dropbox_returns": None,
                        "excluded_uocava_returns": None,
                        "rej_postal_late": r_late,
                        "rej_signature_mismatch": r_sig_mm,
                        "rej_signature_missing": r_sig_ms,
                        "rej_envelope_objective": r_env,
                        "rej_other_admin": r_oth,
                    }
                )
            )

    if pa_dos_primary_df is not None and not pa_dos_primary_df.empty:
        for rec in pa_dos_primary_df.to_dict(orient="records"):
            yr = int(rec["Year"])
            etype = str(rec.get("election_type") or "primary").strip().lower()
            tot = int(rec["total_ballots"])
            ret = int(rec["returned_ballots"])
            acc = int(rec["recorded_ballots"])
            canc = int(rec["cancelled_ballots"])
            rej_est = max(0, ret - acc)
            rows.append(
                _finalize_funnel_row(
                    {
                        "Year": yr,
                        "election_id": f"{yr}_{etype}",
                        "election_date": f"{yr}-05-19"
                        if yr == 2026 and etype == "primary"
                        else None,
                        "State_Abbr": "PA",
                        "county_fips_2022": str(rec["county_fips_2022"]).zfill(5),
                        "county_name": str(rec["county_name"]),
                        "geo_scope": "county",
                        "mail_channel": "mail_combined_unsplit",
                        "issuance_regime": "no_excuse_absentee",
                        "source_granularity": "county_admin_aggregate",
                        "source_dataset_id": f"pa_dos_mail_summary_{yr}_{etype}",
                        "stage_1_requested": tot,
                        "stage_2_issued": tot,
                        "stage_3_mailed": tot,
                        "stage_4_returned": ret,
                        "stage_5_flagged_defect": None,
                        "stage_6a_cured_accepted": None,
                        "stage_6b_substituted_in_person": None,
                        "stage_7_counted": acc,
                        "stage_8_rejected_total": rej_est,
                        "attrition_undeliverable": None,
                        "attrition_spoiled_or_cancelled": canc,
                        "attrition_unreturned_outstanding": max(0, tot - ret - canc),
                        "excluded_dropbox_returns": None,
                        "excluded_uocava_returns": None,
                    }
                )
            )
    return rows


# ---------------------------------------------------------------------------
# State 6: Florida (FL) - EAVS Section C County (67 Counties) + Daily VBM TXT
# ---------------------------------------------------------------------------


def _opt_nonneg_int(val: object) -> int | None:
    if val is None or pd.isna(val):
        return None
    try:
        iv = int(round(float(val)))
    except (ValueError, TypeError):
        return None
    return iv if iv >= 0 else None


def build_fl_funnel_rows(
    eavs_timeseries_df: pd.DataFrame | None = None,
    *,
    fl_daily_df: pd.DataFrame | None = None,
    eavs_years: Sequence[int] = (2024,),
) -> list[dict[str, Any]]:
    """Harmonize FL 67-county EAVS Section C mail funnel + optional FL daily VBM TXT reports."""
    rows: list[dict[str, Any]] = []
    if eavs_timeseries_df is not None and not eavs_timeseries_df.empty:
        fl = eavs_timeseries_df[
            (eavs_timeseries_df["State_Abbr"] == "FL")
            & (eavs_timeseries_df["Year"].isin(list(eavs_years)))
        ].copy()
        for rec in fl.to_dict(orient="records"):
            yr = int(rec["Year"])
            raw_fips = str(rec.get("FIPSCode") or "").strip()
            cfips = raw_fips[:5].zfill(5) if len(raw_fips) >= 5 else "12000"
            cname = str(rec.get("Jurisdiction_Name") or "").replace(" COUNTY", "").strip()

            trans = _opt_nonneg_int(rec.get("mail_trans_tot"))
            ret = _opt_nonneg_int(rec.get("mail_ret"))
            cnt = _opt_nonneg_int(rec.get("mail_count"))
            rej = _opt_nonneg_int(rec.get("mail_rej_tot"))
            cure_tot = _opt_nonneg_int(rec.get("mail_cure_tot"))
            cure_cnt = _opt_nonneg_int(rec.get("mail_cure_count"))
            undel = _opt_nonneg_int(rec.get("mail_undel"))
            spoil = _opt_nonneg_int(rec.get("mail_spoil"))
            unret = _opt_nonneg_int(rec.get("mail_unret"))
            # EAVS C1b (mail_ret) includes C6a (mail_ret_dropbox_tot), so FL EAVS rows remain
            # mail_combined_unsplit and do NOT claim drop boxes were excluded from stage_4_returned.
            _ = _opt_nonneg_int(rec.get("mail_ret_dropbox_tot"))

            # Preserve official EAVS C1b (mail_ret) verbatim without silent mutation so counties
            # with upstream mail_count + mail_rej_tot > mail_ret (e.g., Broward/Lake/Hardee) are
            # flagged honestly via funnel_identity_ok=False.

            r_late = (_opt_nonneg_int(rec.get("mail_rej_late")) or 0) + (
                _opt_nonneg_int(rec.get("mail_rej_postmark")) or 0
            )
            r_sig_mm = _opt_nonneg_int(rec.get("mail_rej_nomatchsign")) or 0
            r_sig_ms = _opt_nonneg_int(rec.get("mail_rej_novotersign")) or 0
            r_env = sum(
                _opt_nonneg_int(rec.get(k)) or 0
                for k in (
                    "mail_rej_nowitnsign",
                    "mail_rej_unofenvel",
                    "mail_rej_missballot",
                    "mail_rej_nosecrenvel",
                    "mail_rej_multballot",
                    "mail_rej_unsealenvel",
                    "mail_rej_noaddress",
                    "mail_rej_noreqdoc",
                    "mail_rej_noeosign",
                )
            )
            if rej is not None:
                # Cap sub-reasons cleanly only if county EAVS double-tagged multiple reasons
                sub_sum = r_late + r_sig_mm + r_sig_ms + r_env
                if sub_sum <= rej:
                    r_oth: int | None = rej - sub_sum
                else:
                    r_late = r_sig_mm = r_sig_ms = r_env = r_oth = None
            else:
                r_late = r_sig_mm = r_sig_ms = r_env = r_oth = None

            rows.append(
                _finalize_funnel_row(
                    {
                        "Year": yr,
                        "election_id": f"{yr}_general",
                        "election_date": EAVS_GENERAL_DATES.get(yr),
                        "State_Abbr": "FL",
                        "county_fips_2022": cfips,
                        "county_name": cname,
                        "geo_scope": "county",
                        "mail_channel": "mail_combined_unsplit",
                        "issuance_regime": "no_excuse_absentee",
                        "source_granularity": "eavs_section_c_county",
                        "source_dataset_id": f"eavs_section_c_fl_{yr}g",
                        "stage_1_requested": trans,
                        "stage_2_issued": trans,
                        "stage_3_mailed": trans,
                        "stage_4_returned": ret,
                        "stage_5_flagged_defect": cure_tot,
                        "stage_6a_cured_accepted": cure_cnt,
                        "stage_6b_substituted_in_person": _opt_nonneg_int(
                            rec.get("mail_inperprov")
                        ),
                        "stage_7_counted": cnt,
                        "stage_8_rejected_total": rej,
                        "attrition_undeliverable": undel,
                        "attrition_spoiled_or_cancelled": spoil,
                        "attrition_unreturned_outstanding": unret,
                        "excluded_dropbox_returns": None,
                        "excluded_uocava_returns": None,
                        "rej_postal_late": r_late,
                        "rej_signature_mismatch": r_sig_mm,
                        "rej_signature_missing": r_sig_ms,
                        "rej_envelope_objective": r_env,
                        "rej_other_admin": r_oth,
                    }
                )
            )

    if fl_daily_df is not None and not fl_daily_df.empty:
        for (yr_raw, enum, cfips, cname), grp in fl_daily_df.groupby(
            ["Year", "election_number", "county_fips_2022", "county_name"], sort=True
        ):
            yr = int(yr_raw)
            voted = int(
                grp.loc[
                    grp["stat_type"].astype(str).str.contains("Voted Vote-by-Mail", case=False),
                    "grand_total",
                ].sum()
            )
            unret = int(
                grp.loc[
                    grp["stat_type"].astype(str).str.contains("Provided", case=False),
                    "grand_total",
                ].sum()
            )
            mailed = voted + unret
            rows.append(
                _finalize_funnel_row(
                    {
                        "Year": yr,
                        "election_id": f"{yr}_fl_daily_{enum}",
                        "election_date": _normalize_iso_date_str(grp["election_date"].iloc[0]),
                        "State_Abbr": "FL",
                        "county_fips_2022": str(cfips).zfill(5),
                        "county_name": str(cname),
                        "geo_scope": "county",
                        "mail_channel": "mail_combined_unsplit",
                        "issuance_regime": "no_excuse_absentee",
                        "source_granularity": "county_admin_aggregate",
                        "source_dataset_id": f"fl_daily_vbm_ev_{enum}",
                        "stage_1_requested": mailed,
                        "stage_2_issued": mailed,
                        "stage_3_mailed": mailed,
                        "stage_4_returned": voted,
                        "stage_7_counted": None,
                        "stage_8_rejected_total": None,
                        "attrition_unreturned_outstanding": unret,
                    }
                )
            )
    return rows


# ---------------------------------------------------------------------------
# State 7: California (CA) - VoteCal Section 15377 VBM Rejections (58 Counties)
# ---------------------------------------------------------------------------


def build_ca_funnel_rows(ca_votecal_df: pd.DataFrame) -> list[dict[str, Any]]:
    """Harmonize CA VoteCal Section 15377 county VBM rejection reports into 8-stage funnel rows."""
    rows: list[dict[str, Any]] = []
    for rec in ca_votecal_df.to_dict(orient="records"):
        yr = int(rec["Year"])
        lbl = str(rec["election_label"])
        eid, edate = CA_VOTECAL_ELECTION_DATES.get(
            lbl, (lbl, str(rec.get("report_as_of_date") or ""))
        )
        issued = _opt_nonneg_int(rec.get("vbm_issued"))
        ret = _opt_nonneg_int(rec.get("vbm_returned"))
        acc = _opt_nonneg_int(rec.get("vbm_accepted"))
        rej = _opt_nonneg_int(rec.get("vbm_rejected"))

        r_late = _opt_nonneg_int(rec.get("rej_not_received_on_time")) or 0
        r_sig_mm = _opt_nonneg_int(rec.get("rej_non_matching_signature")) or 0
        r_sig_ms = _opt_nonneg_int(rec.get("rej_no_voter_signature")) or 0
        r_env = (
            (_opt_nonneg_int(rec.get("rej_ballot_missing_from_envelope")) or 0)
            + (_opt_nonneg_int(rec.get("rej_multiple_ballots_in_envelope")) or 0)
            + (_opt_nonneg_int(rec.get("rej_missing_or_incorrect_address")) or 0)
            + (_opt_nonneg_int(rec.get("rej_no_id_provided")) or 0)
        )
        r_oth = (_opt_nonneg_int(rec.get("rej_voter_already_voted")) or 0) + (
            _opt_nonneg_int(rec.get("rej_contact_county_other")) or 0
        )
        # Reconcile exact county-reported total when VoteCal omits an 'other' cell
        if rej is not None:
            sub_sum = r_late + r_sig_mm + r_sig_ms + r_env + r_oth
            if sub_sum <= rej:
                r_oth += rej - sub_sum
            else:
                # Some counties report multi-reason counts exceeding rejected total; null breakdown
                r_late = r_sig_mm = r_sig_ms = r_env = r_oth = None
        else:
            r_late = r_sig_mm = r_sig_ms = r_env = r_oth = None

        rows.append(
            _finalize_funnel_row(
                {
                    "Year": yr,
                    "election_id": eid,
                    "election_date": edate or None,
                    "State_Abbr": "CA",
                    "county_fips_2022": str(rec["county_fips_2022"]).zfill(5),
                    "county_name": str(rec["county_name"]).upper(),
                    "geo_scope": "county",
                    "mail_channel": "mail_combined_unsplit",
                    "issuance_regime": "universal_mail",
                    "source_granularity": "county_admin_aggregate",
                    "source_dataset_id": f"ca_votecal_15377_{lbl}",
                    "stage_1_requested": issued,
                    "stage_2_issued": issued,
                    "stage_3_mailed": issued,
                    "stage_4_returned": ret,
                    "stage_5_flagged_defect": rej,
                    "stage_6a_cured_accepted": None,
                    "stage_6b_substituted_in_person": None,
                    "stage_7_counted": acc,
                    "stage_8_rejected_total": rej,
                    "attrition_undeliverable": None,
                    "attrition_spoiled_or_cancelled": None,
                    "attrition_unreturned_outstanding": (
                        max(0, issued - ret) if issued is not None and ret is not None else None
                    ),
                    "excluded_dropbox_returns": None,
                    "excluded_uocava_returns": None,
                    "rej_postal_late": r_late,
                    "rej_signature_mismatch": r_sig_mm,
                    "rej_signature_missing": r_sig_ms,
                    "rej_envelope_objective": r_env,
                    "rej_other_admin": r_oth,
                }
            )
        )
    return rows


# ---------------------------------------------------------------------------
# Unified 7-State Builder & Receipt-Backed Writer
# ---------------------------------------------------------------------------


def build_seven_state_mail_funnel(
    *,
    nc_arrival_df: pd.DataFrame | None = None,
    nv_washoe_panel_df: pd.DataFrame | None = None,
    me_summary_df: pd.DataFrame | None = None,
    me_muni_county_map: Mapping[str, tuple[str, str]] | None = None,
    ga_summary_df: pd.DataFrame | None = None,
    pa_sure_df: pd.DataFrame | None = None,
    pa_dos_primary_df: pd.DataFrame | None = None,
    fl_eavs_df: pd.DataFrame | None = None,
    fl_daily_df: pd.DataFrame | None = None,
    ca_votecal_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Combine all available 7-state inputs into one validated ODCS v3.2.0 funnel DataFrame."""
    all_rows: list[dict[str, Any]] = []
    if nc_arrival_df is not None and not nc_arrival_df.empty:
        all_rows.extend(build_nc_funnel_rows(nc_arrival_df))
    if nv_washoe_panel_df is not None and not nv_washoe_panel_df.empty:
        all_rows.extend(build_nv_washoe_funnel_rows(nv_washoe_panel_df))
    if me_summary_df is not None and not me_summary_df.empty:
        all_rows.extend(build_me_funnel_rows(me_summary_df, me_muni_county_map=me_muni_county_map))
    if ga_summary_df is not None and not ga_summary_df.empty:
        all_rows.extend(build_ga_funnel_rows(ga_summary_df))
    if (pa_sure_df is not None and not pa_sure_df.empty) or (
        pa_dos_primary_df is not None and not pa_dos_primary_df.empty
    ):
        all_rows.extend(
            build_pa_funnel_rows(
                pa_sure_df if pa_sure_df is not None else pd.DataFrame(),
                pa_dos_primary_df=pa_dos_primary_df,
            )
        )
    if (fl_eavs_df is not None and not fl_eavs_df.empty) or (
        fl_daily_df is not None and not fl_daily_df.empty
    ):
        all_rows.extend(build_fl_funnel_rows(fl_eavs_df, fl_daily_df=fl_daily_df))
    if ca_votecal_df is not None and not ca_votecal_df.empty:
        all_rows.extend(build_ca_funnel_rows(ca_votecal_df))

    if not all_rows:
        empty = pd.DataFrame(columns=[f.name for f in MAIL_LIFECYCLE_FUNNEL_SCHEMA])
        return apply_arrow_schema(empty, MAIL_LIFECYCLE_FUNNEL_SCHEMA)

    df = pd.DataFrame(all_rows)
    df = (
        df.sort_values(
            ["State_Abbr", "Year", "election_id", "county_fips_2022", "mail_channel"],
            kind="mergesort",
        )
        .drop_duplicates(
            subset=["Year", "election_id", "State_Abbr", "county_fips_2022", "mail_channel"],
            keep="first",
        )
        .reset_index(drop=True)
    )
    df = project_allowlist_columns(df, [f.name for f in MAIL_LIFECYCLE_FUNNEL_SCHEMA], strict=True)
    df = apply_arrow_schema(df, MAIL_LIFECYCLE_FUNNEL_SCHEMA)
    assert_entity_grain_pii_clean(
        df, entity_grain=ENTITY_GRAIN, context="mail_lifecycle_funnel_7state"
    )
    return df


def _build_me_muni_county_map(me_panel_path: Path | None) -> dict[str, tuple[str, str]]:
    if me_panel_path is None or not me_panel_path.is_file():
        return {}
    mp = pd.read_parquet(
        me_panel_path, columns=["precinct", "county_fips_2022", "county_name"]
    ).dropna(subset=["precinct", "county_fips_2022"])
    out: dict[str, tuple[str, str]] = {}
    for prec, fips, cname in zip(
        mp["precinct"].tolist(),
        mp["county_fips_2022"].tolist(),
        mp["county_name"].tolist(),
        strict=True,
    ):
        k = str(prec).strip().upper()
        if k and k not in out:
            out[k] = (str(fips).strip().zfill(5), str(cname or "").strip().upper())
    return out


def run_build_mail_lifecycle_funnel(
    *,
    corpora_dir: Path,
    private_panel_dir: Path,
    eavs_data_dir: Path,
    out_dir: Path,
) -> tuple[pd.DataFrame, Path, Path]:
    """Build and write live 7-state 8-stage mail lifecycle funnel Parquet + receipt + ODCS."""
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    cdir = Path(corpora_dir).resolve()
    pdir = Path(private_panel_dir).resolve()
    edir = Path(eavs_data_dir).resolve()

    paths_map: dict[str, Path] = {
        "nc_arrival": out_root / "nc_mail_arrival_county_agg.parquet",
        "nv_washoe_panel": pdir / "nv_washoe_mail_panel.parquet",
        "me_summary": (
            cdir / "w3_direct_em/external/companions_local/state_admin/me_absentee/"
            "me_absentee_summary.parquet"
        ),
        "me_panel": pdir / "me_absentee_panel.parquet",
        "ga_summary": (
            cdir / "w3_direct_sw/external/companions_local/state_admin/ga/"
            "ga_absentee_2026g_county_summary.parquet"
        ),
        "pa_sure": (
            cdir
            / "w3_mail/external/companions/state_admin/mail_pa/pa_sure_mail_status_reasons.parquet"
        ),
        "pa_dos_primary": (
            cdir
            / "w3_mail/external/companions/state_admin/mail_pa/pa_dos_mail_summary_county.parquet"
        ),
        "fl_eavs": edir / "cleaned/timeseries.parquet",
        "fl_daily": (
            cdir / "w3_race/external/companions/state_admin/race_fl/fl_daily_vbm_ev.parquet"
        ),
        "ca_votecal": (
            cdir
            / "w3_mail/external/companions/state_admin/mail_ca/ca_votecal_vbm_rejections.parquet"
        ),
    }

    raw_shas: dict[str, str] = {}
    for k, p in paths_map.items():
        if p.is_file():
            raw_shas[k] = file_sha256(p)

    nc_df = pd.read_parquet(paths_map["nc_arrival"]) if paths_map["nc_arrival"].is_file() else None
    nv_df = (
        pd.read_parquet(
            paths_map["nv_washoe_panel"],
            columns=[
                "voter_hmac",
                "election",
                "report_type",
                "last_snapshot_date",
                "uocava_flag",
                "voting_method",
                "ballot_status",
                "cure_status",
                "status_reason",
                "ballot_mail_date",
                "ballot_returned_date",
            ],
        )
        if paths_map["nv_washoe_panel"].is_file()
        else None
    )
    me_df = pd.read_parquet(paths_map["me_summary"]) if paths_map["me_summary"].is_file() else None
    me_map = _build_me_muni_county_map(paths_map["me_panel"])
    ga_df = pd.read_parquet(paths_map["ga_summary"]) if paths_map["ga_summary"].is_file() else None
    pa_sure_df = pd.read_parquet(paths_map["pa_sure"]) if paths_map["pa_sure"].is_file() else None
    pa_dos_df = (
        pd.read_parquet(paths_map["pa_dos_primary"])
        if paths_map["pa_dos_primary"].is_file()
        else None
    )
    fl_eavs_df = pd.read_parquet(paths_map["fl_eavs"]) if paths_map["fl_eavs"].is_file() else None
    fl_daily_df = (
        pd.read_parquet(paths_map["fl_daily"]) if paths_map["fl_daily"].is_file() else None
    )
    ca_df = pd.read_parquet(paths_map["ca_votecal"]) if paths_map["ca_votecal"].is_file() else None

    funnel_df = build_seven_state_mail_funnel(
        nc_arrival_df=nc_df,
        nv_washoe_panel_df=nv_df,
        me_summary_df=me_df,
        me_muni_county_map=me_map,
        ga_summary_df=ga_df,
        pa_sure_df=pa_sure_df,
        pa_dos_primary_df=pa_dos_df,
        fl_eavs_df=fl_eavs_df,
        fl_daily_df=fl_daily_df,
        ca_votecal_df=ca_df,
    )

    out_pq = out_root / FUNNEL_PARQUET_NAME
    target_pq, rec_path = write_parquet_with_receipt(
        funnel_df,
        out_pq,
        source_urls=[
            "https://s3.amazonaws.com/dl.ncsbe.gov/ENRS/",
            "https://www.washoecounty.gov/voters/",
            "https://www.maine.gov/sos/elections-voting/voter-data",
            "https://sos.ga.gov/page/absentee-voting-data",
            "https://www.pa.gov/agencies/dos/resources/voting-and-elections-resources/",
            "https://www.eac.gov/research-and-data/datasets-codebooks-and-surveys",
            "https://www.sos.ca.gov/elections/prior-elections/statewide-election-results",
        ],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "states_covered": sorted(funnel_df["State_Abbr"].unique().tolist()),
            "identity_ok_rows": int(funnel_df["funnel_identity_ok"].sum()),
            "total_rows": int(len(funnel_df)),
        },
    )
    verify_parquet_receipt(target_pq)
    odcs_contract = build_odcs_contract_from_parquet(
        target_pq, DATASET_SPECS["mail_lifecycle_funnel_7state"]
    )
    assert_odcs_arrow_parity(target_pq, odcs_contract)
    write_odcs_contract(odcs_contract, out_root / "mail_lifecycle_funnel_7state.odcs.json")

    logger.success(
        f"Built 7-state 8-stage mail lifecycle funnel: {len(funnel_df):,} rows across "
        f"{sorted(funnel_df['State_Abbr'].unique().tolist())}, "
        f"identity_ok={int(funnel_df['funnel_identity_ok'].sum())}/{len(funnel_df)}"
    )
    return funnel_df, target_pq, rec_path


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build unified 7-state 8-stage mail-ballot lifecycle funnel Parquet + ODCS."
    )
    default_corpora = Path(
        os.environ.get(
            "EAVS_HARVESTS_DIR", str(Path.home() / "Work" / "corpora" / "eavs_big_harvests")
        )
    )
    parser.add_argument("--corpora-dir", type=Path, default=default_corpora)
    parser.add_argument(
        "--private-panel-dir",
        type=Path,
        default=Path(
            os.environ.get(
                "EAVS_PRIVATE_PANEL_DIR",
                str(Path.home() / "Work" / "corpora" / "private_voter_panel"),
            )
        ),
    )
    parser.add_argument(
        "--eavs-data-dir",
        type=Path,
        default=Path(os.environ.get("EAVS_DATA_DIR", "data")),
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=default_corpora / "w6_dreams/d4_mail_lifecycle",
    )
    args = parser.parse_args(argv)
    run_build_mail_lifecycle_funnel(
        corpora_dir=args.corpora_dir,
        private_panel_dir=args.private_panel_dir,
        eavs_data_dir=args.eavs_data_dir,
        out_dir=args.out_dir,
    )


if __name__ == "__main__":
    main()
