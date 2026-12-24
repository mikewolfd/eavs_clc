"""Contracts for the tables behind the seven-state mail ballot table, and for that table itself.

``mail_lifecycle_funnel_7state`` is built in civictechdc/dad_data.
"""

from __future__ import annotations

import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    _sql_zero_rule,
)
from companions.state_admin._helpers import build_state_admin_spec

CONNECTOR_NAME: str = "state_admin_mail_lifecycle_funnel"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/mail_lifecycle_funnel"

MEREDITH_UNDERSTATEMENT_NOTE: str = (
    "Documented mail ballot rejections understate true lost votes by mail (Meredith et al. 2024 "
    "documented >=47% more lost votes than rejected envelopes in PA 2022 due to unreturned "
    "requested ballots, undeliverable mail, and uncounted late arrivals); "
    "median_send_to_return_days includes voter home holding time and is not pure USPS transit."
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

# Clean DatasetSpec for the rebuilt 51,664-row usps_spm_county_rollup Parquet
# (with all 64 HUD 00060/00064/00068/00070 pseudo-county rows stripped so county_fips_2022
# carries RefSpec county-fips-2022 and links cleanly to dim_county_2022).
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
    quality=(
        _sql_zero_rule(
            "usps-spm-no-00xxx-pseudo-county",
            '"county_fips_2022" IS NULL OR "county_fips_2022" LIKE \'00%\'',
            "usps_spm_county_rollup county_fips_2022 must be non-null and never a HUD 00xxx "
            "Pacific/FAS pseudo-county.",
        ),
    ),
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
DATASET_SPECS["usps_spm_county_rollup"] = USPS_SPM_COUNTY_ROLLUP_CLEAN_SPEC
