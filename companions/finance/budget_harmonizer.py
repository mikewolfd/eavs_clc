"""Tier C pure-8-dep L2/L3 harmonizer for county election budgets and unified vendor checkbooks.

Harmonizes audited local election finance records and expanded vendor checkbooks into two
ODCS v3.2.0 Arrow-typed tables without adding any dependency outside the 8 pinned runtime
packages:

1. ``county_election_budgets_harmonized.parquet``:
   - Combines Mohr et al. General Finance (``mohr_general``), Mohr MIT Operating/Capital
     (``mohr_mit_opcap``), California State Controller (``ca_sco``), State Comptrollers
     (``ny_osc_st3`` election-only ST-3, ``wi_dor_cmreb`` county-only general-admin proxy,
     ``ct_opm_ucoa`` Planning Region general-admin proxy), and audited MI/WA/VA uniform-COA
     actuals (``mi_treasury_f65``, ``wa_sao_fit``, ``va_apa_exhibit_c1``) with explicit
     ``authority_coverage_tier`` separation.
   - Strictly separates ``coa_scope_grade`` in
     ``{"election_only", "clerk_elections_bundled", "county_clerk_partial_authority",
     "general_admin_proxy"}``, ``spend_basis`` in ``{"actual_expenditure", "adopted_budget"}``,
     ``cost_class`` in ``{"operating", "capital", "debt_service", "split_op_cap", "unsplit"}``,
     and ``revenue_source``.
   - Joins Census ALFIN Individual Units (``alfin_county_units.parquet``, strictly
     ``coa_scope_grade="general_admin_proxy"``) solely as a county fiscal-capacity denominator
     (``alfin_code89_general_gov_usd``, ``alfin_total_direct_exp_usd``,
     ``election_share_of_county_budget``) with zero imputed national county election dollars,
     and enforces ``election_share_of_county_budget = NULL`` on Michigan
     ``county_plus_muni_twp_total`` rows so county+municipal numerators never divide a
     county-government-only ALFIN denominator.
   - Computes 4-year cycle-smoothed per-active-voter operating spend (EAVS ``A1b``
     ``regist_actv``) and per-federal-general-ballot operating spend (sum of 2 biennial
     federal general EAVS ``F1a`` ``turnout_tot`` cycles, explicitly documenting omission of
     odd-year local and primary ballots).
   - Enforces accounting integrity guards:
     * Audited state COA actuals (``ny_osc_st3``, ``wa_sao_fit``,
       ``mi_treasury_f65[county_plus_muni_twp_total]``, ``va_apa_exhibit_c1``, ``ca_sco``)
       take priority over ``mohr_*`` on overlapping county-years, with strictly zero duplicate
       ``(county_fips_2022, Year)`` keys where ``is_preferred_source == True``.
     * Retains Michigan ``county_gov_only`` rows explicitly with ``is_preferred_source=False``.
     * Never double-counts NY OSC ``total_jurisdiction_expenditure_usd`` or county-wide
       ``debt_service_usd`` across paired operating/capital rows.
     * Never double-counts WI DOR county and nested municipal populations/totals (retains
       county-government rows only at county grain).
     * Never pools ``clerk_elections_bundled`` (e.g., NJ unsplit county clerk rows) or
       ``general_admin_proxy`` (WI DOR, CT OPM) into ``election_only`` headline rankings.
     * Flags upstream Mohr MIT NY column misalignment (where ``elections_empl_bnfts`` equals
       NY OSC ``A14502`` capital on 156/157 overlapping rows) by keeping ``mohr_mit_opcap`` NY
       as ``cost_class="unsplit"`` and relying on authoritative ``ny_osc_st3`` for NY
       operating/capital splits.
     * Reconstructs true FL operating spend in ``mohr_mit_opcap`` as
       ``personal_services + operating_expenditure`` (sum-checked against ``elect_tot_expnd``).

2. ``election_vendor_checkbooks.parquet``:
   - Unifies v1 Socrata checkbooks (San Francisco, NYC, Montgomery County MD, King County WA)
     and v2 expanded Socrata checkbooks (11 portals including Cook County IL with fixed years
     and Chicago BoEC, CT, DE, NJ, Fulton GA, Pierce WA, Riverside CA, Denver CO, Macoupin IL,
     East Baton Rouge LA) into ONE canonical table keyed by ``record_uid``.
   - Deduplicates the 24 overlapping Cook County rows between v1 (``cook_socrata_qh8j_6k63``)
     and v2 (``cook_il_contracts_qh8j_6k63``), retaining v2's richer columns and fixed years.
   - Strictly keeps ``cash_disbursement`` disjoint from ``contract_ceiling_award`` via
     ``award_or_paid_basis``, preserves ``LHS_ASSOCIATES`` and Delaware's real
     ``unit_quantity`` / ``unit_rate_usd`` line-item pricing columns, and preserves Dominion ->
     Liberty Vote continuity while retaining ``vendor_raw`` verbatim.
   - Computes single-county/jurisdiction per-registered-voter and annualized benchmark rates
     from EAVS ``regist_tot`` (falling back to ``regist_actv``), applying exact 10-digit EAVS
     overrides for Suburban Cook (``1703100000``) and Chicago BoEC (``1714000000``), while
     cleanly keeping multi-county NYC (``3651000``) and statewide CT/DE/NJ rows with null
     ``county_fips_2022`` and null single-county per-voter rates.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    MIN_FREE_DISK_GIB,
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.finance.mi_wa_va_coa import build_mi_wa_va_county_rollup
from companions.finance.vendor_checkbooks_v2 import is_false_positive_vendor
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256

CONNECTOR_NAME: str = "finance_budget_harmonizer"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/budget_harmonizer"

VALID_SOURCE_SYSTEMS: frozenset[str] = frozenset(
    {
        "mohr_general",
        "mohr_mit_opcap",
        "ca_sco",
        "wi_dor_cmreb",
        "ny_osc_st3",
        "ct_opm_ucoa",
        "ct_mfi",
        "mi_treasury_f65",
        "wa_sao_fit",
        "va_apa_exhibit_c1",
        "cafr_tablevision",
    }
)
MI_WA_VA_SOURCE_SYSTEMS: frozenset[str] = frozenset(
    {"mi_treasury_f65", "wa_sao_fit", "va_apa_exhibit_c1"}
)
VALID_COA_SCOPE_GRADES: frozenset[str] = frozenset(
    {
        "election_only",
        "clerk_elections_bundled",
        "county_clerk_partial_authority",
        "general_admin_proxy",
    }
)
VALID_AUTHORITY_COVERAGE_TIERS: frozenset[str] = frozenset(
    {
        "county_gov_full_authority",
        "county_or_independent_city_full_authority",
        "county_plus_muni_twp_total",
        "county_gov_only",
        "planning_region_town_rollup",
    }
)
VALID_SPEND_BASES: frozenset[str] = frozenset({"actual_expenditure", "adopted_budget"})
VALID_COST_CLASSES: frozenset[str] = frozenset(
    {"operating", "capital", "debt_service", "split_op_cap", "unsplit"}
)
VALID_REVENUE_SOURCES: frozenset[str] = frozenset(
    {"county_general", "state_reimbursement", "hava_federal", "private_grant", "unsplit"}
)
VALID_ALFIN_UNIT_SCOPES: frozenset[str] = frozenset({"county_gov_only", "all_local_units_combined"})
VALID_USD_BASES: frozenset[str] = frozenset(
    {"annual_cash_disbursement", "contract_ceiling_award", "purchase_order_encumbrance"}
)
VALID_AWARD_OR_PAID_BASES: frozenset[str] = frozenset(
    {"cash_disbursement", "contract_ceiling_award"}
)
VALID_PRODUCT_CATEGORIES: frozenset[str] = frozenset(
    {
        "voting_system",
        "epb",
        "mail_printing_sorting",
        "ballot_tracking",
        "voter_reg_db",
        "maintenance_licensing",
        "unclassified",
    }
)
VALID_VENDOR_CANONICAL: frozenset[str] = frozenset(
    {
        "DOMINION",
        "ES&S",
        "HART_INTERCIVIC",
        "CLEAR_BALLOT",
        "UNISYN",
        "KNOWINK",
        "TENEX",
        "RUNBECK",
        "DEMTECH",
        "BPRO",
        "LHS_ASSOCIATES",
        "OTHER_ELECTION_VENDOR",
    }
)
_VENDOR_CANONICAL_ALIASES: dict[str, str] = {
    "ESS": "ES&S",
}

_CHECKBOOK_BASIS_MAP: dict[str, str] = {
    "cash_disbursement": "annual_cash_disbursement",
    "annual_cash_disbursement": "annual_cash_disbursement",
    "contract_ceiling_award": "contract_ceiling_award",
    "purchase_order_encumbrance": "purchase_order_encumbrance",
}
_UNIFIED_CHECKBOOK_BASIS_MAP: dict[str, str] = {
    "cash_disbursement": "cash_disbursement",
    "annual_cash_disbursement": "cash_disbursement",
    "contract_ceiling_award": "contract_ceiling_award",
}

COOK_V1_PORTAL_ID: str = "cook_socrata_qh8j_6k63"
COOK_V2_PORTAL_ID: str = "cook_il_contracts_qh8j_6k63"

V1_PORTAL_JURISDICTION_SCOPES: dict[str, str] = {
    "sf_socrata_n9pm_xkyq": "sf_city_county_checkbook",
    "nyc_socrata_qyyg_4tf5": "nyc_five_borough_awards",
    "cook_socrata_qh8j_6k63": "cook_county_awarded_contracts",
    "king_socrata_dqit_zt74": "king_county_procurement_contracts",
    "montgomery_md_socrata_vpf9_6irq": "montgomery_county_checkbook",
}

VENDOR_CANONICAL_TO_LINEAGE: dict[str, str] = {
    "DOMINION": "Dominion / Liberty Vote",
    "ES&S": "ES&S",
    "HART_INTERCIVIC": "Hart InterCivic",
    "CLEAR_BALLOT": "Clear Ballot Group",
    "UNISYN": "Unisyn Voting Solutions",
    "KNOWINK": "KNOWiNK",
    "TENEX": "Tenex Software Solutions",
    "RUNBECK": "Runbeck Election Services",
    "DEMTECH": "DemTech Voting Solutions",
    "BPRO": "BPro / TotalVote",
    "LHS_ASSOCIATES": "LHS Associates",
    "OTHER_ELECTION_VENDOR": "Other Election Vendor",
}

NYC_MULTI_COUNTY_FIPS: str = "3651000"
NYC_CONSOLIDATED_COUNTY_FIPS: str = "36061"
NYC_BOROUGH_COUNTY_FIPS: tuple[str, ...] = ("36005", "36047", "36061", "36081", "36085")
NYC_MULTI_COUNTY_NOTE: str = (
    "Multi-county 5-borough city (FIPS 36005, 36047, 36061, 36081, 36085); "
    "county_fips_2022 and single-county per-registered-voter benchmark intentionally null."
)
STATEWIDE_MULTI_COUNTY_NOTE: str = (
    "Statewide or multi-county jurisdiction; county_fips_2022 and single-county "
    "per-registered-voter benchmark intentionally null."
)
PORTAL_EAVS_FIPSCODE_OVERRIDES: dict[str, str] = {
    # Suburban Cook County Clerk administers elections outside the City of Chicago
    # (Chicago Board of Election Commissioners reports separately as EAVS 1714000000).
    "cook_socrata_qh8j_6k63": "1703100000",
    "cook_il_contracts_qh8j_6k63": "1703100000",
    "chicago_boec_s4vu_giwb": "1714000000",
}
_CYCLE4_EXCLUDED_DQ_FLAGS: frozenset[str] = frozenset(
    {
        "cross_source_gt10x_outlier",
        "mi_partial_unit_panel",
        "non_filer_audit_missing",
        "boe_unreported_or_bundled",
        "mohr_opcap_duplicate_conflict",
    }
)
_SOURCE_SYSTEM_PROVENANCE_URLS: dict[str, str] = {
    "mohr_general": "doi:10.7910/DVN/CSA1IL",
    "mohr_mit_opcap": "doi:10.7910/DVN/YTIS9L",
    "ca_sco": "https://bythenumbers.sco.ca.gov/resource/uctr-c2j8.json",
    "ny_osc_st3": "https://wwe1.osc.state.ny.us/localgov/findata/detailedzip.cfm",
    "wi_dor_cmreb": "https://www.revenue.wi.gov/SLFReportscotvc/CMREB2024.xlsx",
    "ct_opm_ucoa": "https://data.ct.gov/resource/e2qt-k238.json",
    "mi_treasury_f65": (
        "https://gisago-qa.mcgi.state.mi.us/arcgis/rest/services/CSS/"
        "TreasuryFinancialDashboard/FeatureServer/0/query"
    ),
    "wa_sao_fit": "https://portal.sao.wa.gov/FIT/extracts/GetFullExtractYears",
    "va_apa_exhibit_c1": "https://data.virginia.gov/dataset/da68d6ad-7101-47d7-8ae7-32b79d72e345",
}
_ALFIN_PROVENANCE_URL: str = (
    "https://www2.census.gov/programs-surveys/gov-finances/tables/2022/"
    "2022_Individual_Unit_File.zip"
)
_LIBERTY_VOTE_RE = re.compile(r"\bLIBERTY\s+VOTE\b", re.IGNORECASE)
MUNICIPAL_PARTIAL_AUTHORITY_STATES: frozenset[str] = frozenset({"MI"})

CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)
NEW_ENGLAND_MUNI_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT"})
VCU_MUNI_STATES: frozenset[str] = frozenset(NEW_ENGLAND_MUNI_STATES | {"WI"})
INDEPENDENT_CITY_COUNTY_EQUIV_STATES: frozenset[str] = frozenset({"VA", "MO", "MD", "NV", "DC"})
_VCU_SUBCOUNTY_JTYPES: frozenset[str] = frozenset(
    {
        "city",
        "town",
        "township",
        "village",
        "borough",
        "municipality",
        "county subdivision",
        "cdp",
        "ward",
        "municipal_board",
    }
)
_MART6_NON_ADMISSIBLE_DQ_FLAGS: frozenset[str] = frozenset(
    _CYCLE4_EXCLUDED_DQ_FLAGS
    | {
        "mi_county_clerk_partial_authority_excludes_munis",
        "nyc_five_borough_consolidated",
    }
)
_MART6_SOURCE_PRIORITY: dict[str, int] = {
    "ny_osc_st3": 1,
    "wa_sao_fit": 2,
    "mi_treasury_f65": 3,
    "va_apa_exhibit_c1": 4,
    "ca_sco": 5,
    "mohr_mit_opcap": 6,
    "mohr_general": 7,
    "wi_dor_cmreb": 8,
    "ct_opm_ucoa": 9,
}

_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
_TEN_DIGIT_FIPS_RE = re.compile(r"^\d{10}$")
_VCU_MUNI_PREFIX_RE = re.compile(r"^(?:TOWN|CITY|VILLAGE|TOWNSHIP|BOROUGH|PLANTATION)\s+OF\s+")
_VCU_ST_ABBR_RE = re.compile(r"\bST\.?\s+")
_ISO_DATE_ONLY_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_EPB_RE = re.compile(r"\b(?:POLL\s*BOOKS?|POLLBOOKS?|POLLPAD|EPBS?)\b", re.IGNORECASE)
_BALLOT_TRACK_RE = re.compile(
    r"\b(?:BALLOT\s*TRACK\w*|BALLOTTRAX|INTELLIGENT\s*MAIL)\b", re.IGNORECASE
)
_VOTER_REG_RE = re.compile(
    r"\b(?:VOTER\s*REG\w*|VRDB|TOTALVOTE|REGISTRATION\s+SYSTEMS?)\b", re.IGNORECASE
)
_MAIL_PRINT_SORT_RE = re.compile(
    r"\b(?:BALLOT\s*SORT\w*|AGILIS|VOTE[\s-]+BY[\s-]+MAIL|BALLOT\s+FULFILLMENT|"
    r"BALLOT\s+KITS?|SCANNABLE\s+(?:ELECTION\s+)?BALLOTS?|POLL\s+SITE\s+BALLOTS?|"
    r"PRINT(?:ING|S)?|DROP\s*BOX(?:ES)?|DROPBOX(?:ES)?|SENTINEL\s+SECURE\s+SMART|"
    r"MAILING\w*|ENVELOPES?)\b",
    re.IGNORECASE,
)
_MAINT_LIC_RE = re.compile(
    r"\b(?:MAINT(?:ENANCE|AIN)?\w*|SUPPORT\w*|SOFTWARE|LICENS\w*|REPAIRS?|RENTALS?|"
    r"SYSTEMS?\s+CONSULTING|PROFESSIONAL\s+SERVICES|PROFESS\s*&\s*SPECIALIZED)\b",
    re.IGNORECASE,
)
_VOTING_SYS_RE = re.compile(
    r"\b(?:TABULAT\w*|VOTING\s+MACHINES?|VOTING\s+SYSTEMS?|ELECTION\s+EQUIP\w*|"
    r"EQUIP(?:MENT|MNT)?\s+PURCHASE|SPARE\s+PARTS?|SCANNERS?|BALLOT\s+MARKING\w*|"
    r"MINOR\s+DATA\s+PROCESSING\s+EQUIP(?:MENT|MNT)?|OFFICE\s+EQUIP(?:MENT|MNT)?)\b",
    re.IGNORECASE,
)

COUNTY_ELECTION_BUDGETS_HARMONIZED_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("source_system", pa.string()),
    ("coa_scope_grade", pa.string()),
    ("authority_coverage_tier", pa.string()),
    ("spend_basis", pa.string()),
    ("cost_class", pa.string()),
    ("revenue_source", pa.string()),
    ("election_spend_total_usd", pa.float64()),
    ("election_spend_operating_usd", pa.float64()),
    ("election_spend_capital_usd", pa.float64()),
    ("election_spend_debt_usd", pa.float64()),
    ("alfin_code89_general_gov_usd", pa.float64()),
    ("alfin_total_direct_exp_usd", pa.float64()),
    ("alfin_survey_kind", pa.string()),
    ("alfin_has_county_gov", pa.bool_()),
    ("alfin_unit_scope", pa.string()),
    ("election_share_of_county_budget", pa.float64()),
    ("eavs_active_voters", pa.float64()),
    ("eavs_fed_general_ballots_4yr", pa.float64()),
    ("cycle4_window_start_year", pa.int64()),
    ("cycle4_years_observed", pa.int64()),
    ("cycle4_operating_spend_usd", pa.float64()),
    ("cycle4_capital_spend_usd", pa.float64()),
    ("cycle4_total_spend_usd", pa.float64()),
    ("cycle4_operating_spend_per_active_voter", pa.float64()),
    ("cycle4_operating_spend_per_fed_general_ballot", pa.float64()),
    ("cycle4_total_spend_per_active_voter", pa.float64()),
    ("sum_check_verified", pa.bool_()),
    ("is_headline_comparable", pa.bool_()),
    ("is_preferred_source", pa.bool_()),
    ("eavs_denominator_anomaly_flag", pa.bool_()),
    ("data_quality_flag", pa.string()),
)

COUNTY_ELECTION_BUDGETS_HARMONIZED_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in COUNTY_ELECTION_BUDGETS_HARMONIZED_SCHEMA
)

ELECTION_VENDOR_CHECKBOOKS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("record_uid", pa.string()),
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_fips", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("source_portal", pa.string()),
    ("department", pa.string()),
    ("fund_category", pa.string()),
    ("vendor_canonical", pa.string()),
    ("vendor_parent_lineage", pa.string()),
    ("rebrand_post_oct2025_flag", pa.bool_()),
    ("vendor_raw", pa.string()),
    ("product_category", pa.string()),
    ("contract_id", pa.string()),
    ("short_contract_number", pa.string()),
    ("voucher_or_notice_id", pa.string()),
    ("award_or_paid_basis", pa.string()),
    ("award_or_paid_usd", pa.float64()),
    ("start_date", pa.string()),
    ("end_date", pa.string()),
    ("contract_description", pa.string()),
    ("item_description", pa.string()),
    ("unit_of_measure", pa.string()),
    ("unit_quantity", pa.float64()),
    ("unit_rate_usd", pa.float64()),
    ("line_count", pa.int64()),
    ("eavs_registered_voters", pa.float64()),
    ("vendor_usd_per_registered_voter", pa.float64()),
    ("contract_term_years", pa.float64()),
    ("annualized_vendor_usd_per_registered_voter", pa.float64()),
    ("is_multi_county_jurisdiction", pa.bool_()),
    ("multi_county_note", pa.string()),
    ("source_url", pa.string()),
)

ELECTION_VENDOR_CHECKBOOKS_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in ELECTION_VENDOR_CHECKBOOKS_SCHEMA
)

ELECTION_VENDOR_CONTRACTS_PRICING_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_fips", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("source_portal", pa.string()),
    ("department", pa.string()),
    ("fund_category", pa.string()),
    ("vendor_raw", pa.string()),
    ("vendor_canonical", pa.string()),
    ("product_category", pa.string()),
    ("contract_id", pa.string()),
    ("line_item_hash", pa.string()),
    ("usd_basis", pa.string()),
    ("vendor_contract_usd", pa.float64()),
    ("contract_start_date", pa.string()),
    ("contract_end_date", pa.string()),
    ("unit_count", pa.int64()),
    ("unit_price_usd", pa.float64()),
    ("source_url", pa.string()),
    ("eavs_registered_voters", pa.float64()),
    ("vendor_usd_per_registered_voter", pa.float64()),
    ("is_multi_county_jurisdiction", pa.bool_()),
    ("multi_county_note", pa.string()),
    ("contract_term_years", pa.float64()),
    ("annualized_vendor_usd_per_registered_voter", pa.float64()),
)

ELECTION_VENDOR_CONTRACTS_PRICING_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in ELECTION_VENDOR_CONTRACTS_PRICING_SCHEMA
)

# Deprecated standalone pricing spec retained only for legacy helper compatibility.
# Canonical vendor checkbooks + pricing benchmarks are published under
# ``DATASET_SPECS["election_vendor_checkbooks"]``.
LEGACY_ELECTION_VENDOR_CONTRACTS_PRICING_SPEC: DatasetSpec = DatasetSpec(
    dataset_id="finance_election_vendor_contracts_pricing",
    table_name="election_vendor_contracts_pricing",
    tier=CONNECTOR_TIER,
    origin="rule",
    entity_grain=ENTITY_GRAIN,
    pii_status="no_pii_aggregate",
    primary_key=("source_portal", "jurisdiction_fips", "line_item_hash"),
    relationships=(
        RelationshipSpec(
            from_columns=("county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            cardinality="many_to_one",
            description=(
                "County-level foreign key to single-PK dim_county_2022 for single-county "
                "vendor checkbooks (intentionally null for multi-county NYC 3651000)."
            ),
        ),
    ),
    concept_tags={
        "Year": "calendar-year",
        "State_Abbr": "state-abbr",
        "county_fips_2022": "county-fips-2022",
        "vendor_contract_usd": "vendor-contract-usd",
    },
    caveats=(
        "Deprecated legacy L3 projection superseded by unified election_vendor_checkbooks.parquet.",
    ),
    description=(
        "Legacy normalized L3 election vendor contract pricing table superseded by unified "
        "election_vendor_checkbooks.parquet."
    ),
    physical_name="election_vendor_contracts_pricing.parquet",
    tags=("finance", "vendors", "pricing", "contracts", "checkbooks"),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "county_election_budgets_harmonized": DatasetSpec(
        dataset_id="finance_county_election_budgets_harmonized",
        table_name="county_election_budgets_harmonized",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=(
            "Year",
            "State_Abbr",
            "county_fips_2022",
            "source_system",
            "coa_scope_grade",
            "spend_basis",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County-level foreign key to single-PK dim_county_2022 (2022+ vintage "
                    "including CT Planning Regions 09110-09190 and VA independent cities)."
                ),
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "election_spend_operating_usd": "election-spend-operating-usd",
            "election_spend_capital_usd": "election-spend-capital-usd",
        },
        caveats=(
            "All dollar values are nominal (unadjusted for CPI inflation) and aligned to each "
            "state publisher's fiscal year end (e.g., June 30 in CA and VA, Sept 30 in FL, "
            "Dec 31 in NY, WA, and WI).",
            "Never compare single-year county spending without 4-year cycle smoothing "
            "(Mohr et al. 2019; 2024); capital equipment buys create 5x-10x single-year spikes.",
            "Filter strictly on is_headline_comparable == True for national 4-year rankings; "
            "is_preferred_source selects exactly one canonical election_only source per "
            "(county_fips_2022, Year) using priority ny_osc_st3 / wa_sao_fit > "
            "mi_treasury_f65[county_plus_muni_twp_total] / va_apa_exhibit_c1 / ca_sco > "
            "wi_dor_cmreb > mohr_mit_opcap[split_op_cap] > mohr_mit_opcap[unsplit] > "
            "mohr_general, guaranteeing zero duplicate (county_fips_2022, Year) keys among "
            "preferred or headline-comparable rows.",
            "Michigan Form F-65 (mi_treasury_f65) preserves TWO disjoint authority_coverage_tier "
            "rows per county-year: 'county_plus_muni_twp_total' (coa_scope_grade='election_only', "
            "full county+municipal/township actuals) and 'county_gov_only' "
            "(coa_scope_grade='county_clerk_partial_authority', is_preferred_source=False). NEVER "
            "sum both tiers together. election_share_of_county_budget is strictly NULL on "
            "county_plus_muni_twp_total rows so county+municipal numerators never divide a "
            "county-government-only ALFIN denominator.",
            "cost_class is normalized strictly across all sources: 'split_op_cap' indicates both "
            "operating and capital outlays are observed on the COA; 'operating' indicates "
            "operating-only COA lines (e.g., WA SAO FIT BARS 514.40/514.90 where election capital "
            "is recorded under BARS 594.14, keeping election_spend_capital_usd NULL); 'unsplit' "
            "keeps both operating and capital NULL.",
            "Never pool clerk_elections_bundled (NJ unsplit county clerks, propagated across "
            "mohr_mit_opcap and mohr_general), county_clerk_partial_authority (MI county-clerk-"
            "only totals excluding 1,520 municipal clerks), or general_admin_proxy (WI DOR, "
            "CT OPM) into election_only rankings.",
            "Census ALFIN pools elections inside Function Code 89 (General Government NEC) and "
            "serves strictly as a county fiscal-capacity denominator with zero imputed national "
            "county election dollars. alfin_has_county_gov and alfin_unit_scope explicitly "
            "distinguish 'county_gov_only' denominators from 'all_local_units_combined' "
            "denominators in states with abolished or partial county governments (e.g., MA, CT, "
            "RI). Unsampled county governments in annual_sample years, $0.00 Code 89 non-reports, "
            "mismatched county_gov_only / all_local_units_combined ratios, and impossible "
            "election_share_of_county_budget >= 1.0 ratios are nulled.",
            "eavs_fed_general_ballots_4yr sums 2 biennial federal-general EAVS F1a cycles in "
            "[Year-3, Year] and omits odd-year local and primary ballots. County-years flagged "
            "by eavs_denominator_anomaly_flag (EAVS regist_tot_jump_flag or active voters below "
            "turnout, e.g., Hamilton NY 2012 and McPherson NE 2012) are excluded from "
            "is_headline_comparable.",
            "Mohr rows coded to New York County (36061) represent 5-borough NYC Board of "
            "Elections totals and are tagged data_quality_flag='nyc_five_borough_consolidated' "
            "with single-county per-voter ratios nulled; cross-source >10x transcription "
            "outliers (e.g., Somerset NJ 2012 in mohr_mit_opcap), MI partial local-unit panels "
            "('mi_partial_unit_panel'), and VA/WA non-filers ('non_filer_audit_missing', "
            "'boe_unreported_or_bundled') are excluded from 4-year cycle sums and preferred "
            "selection.",
            "NY OSC ST-3 operating and capital rows pivot into one county-year row without "
            "double-counting total_jurisdiction_expenditure_usd or county-wide debt service; "
            "WI DOR CMREB retains county-government rows only; incomplete 1-year WI 2016 "
            "mohr_mit_opcap rows (missing 53 multi-county cities including Milwaukee) are "
            "excluded; CT OPM UCOA covers 144-160 of 169 towns aggregated to 9 Planning Regions "
            "with county_fips_2020 null.",
            "Upstream Mohr MIT 2017 Grant NY rows exhibit shifted operating/capital subcolumns "
            "(elections_empl_bnfts matches NY OSC A14502 capital on 156/157 rows), so "
            "mohr_mit_opcap NY rows remain cost_class='unsplit' and ny_osc_st3 supplies "
            "authoritative NY operating/capital splits.",
        ),
        description=(
            "Harmonized L2/L3 county election administration expenditures combining Mohr panels, "
            "CA SCO, NY OSC ST-3, WI DOR, CT OPM, and audited MI/WA/VA COA actuals with explicit "
            "authority_coverage_tier and Chart of Accounts scope grading, 4-year cycle-smoothed "
            "per-active-voter and per-federal-general-ballot operating metrics, and Census ALFIN "
            "fiscal-capacity context denominators."
        ),
        physical_name="county_election_budgets_harmonized.parquet",
        tags=("finance", "budgets", "harmonized", "cycle4", "alfin_denominator", "mi_wa_va_coa"),
    ),
    "election_vendor_checkbooks": DatasetSpec(
        dataset_id="finance_election_vendor_checkbooks",
        table_name="election_vendor_checkbooks",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("record_uid",),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County-level foreign key to single-PK dim_county_2022 for single-county "
                    "and municipal vendor checkbooks (intentionally null for multi-county NYC "
                    "3651000 and statewide CT, DE, and NJ checkbooks)."
                ),
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "award_or_paid_usd": "vendor-contract-usd",
        },
        caveats=(
            "Unifies 15 live-verified Socrata state, county, and municipal portals (v1 SF, NYC, "
            "Montgomery County MD, King County WA + v2 Cook County IL, Chicago BoEC, Riverside CA, "
            "CT, NJ, DE, Fulton GA, Pierce WA, Denver CO, Macoupin IL, East Baton Rouge LA) into "
            "one table keyed by record_uid, deduplicating Cook County's 24 overlapping rows in "
            "favor of v2's fixed years and richer metadata.",
            "All dollar values are nominal USD aligned to each portal's fiscal year. "
            "award_or_paid_basis strictly separates 'cash_disbursement' (vendor vouchers/checks "
            "paid) from 'contract_ceiling_award' (multi-year contract ceilings / not-to-exceed "
            "awards); NEVER sum across bases.",
            "Suburban Cook County Clerk (cook_il_contracts_qh8j_6k63, jurisdiction_fips="
            "'1703100000') and City of Chicago Board of Election Commissioners "
            "(chicago_boec_s4vu_giwb, jurisdiction_fips='1714000000') share county_fips_2022="
            "'17031' but administer disjoint voter rolls; per-registered-voter benchmarks use "
            "exact 10-digit EAVS FIPSCode denominators (1703100000 and 1714000000), never whole-"
            "county 17031.",
            "Multi-year contract ceilings expose contract_term_years (when start_date and end_date "
            "span >= 30 days) and annualized_vendor_usd_per_registered_voter so multi-year awards "
            "are never compared directly against single-year vouchers.",
            "Preserves Delaware central contract line-item pricing (short_contract_number, "
            "item_description, unit_of_measure, unit_quantity, unit_rate_usd) verbatim and "
            "retains LHS_ASSOCIATES as a canonical election vendor.",
            "Dominion Voting Systems and post-October-2025 rebrand Liberty Vote USA Inc both "
            "normalize to vendor_canonical='DOMINION' and vendor_parent_lineage='Dominion / "
            "Liberty Vote' while retaining exact vendor_raw strings. rebrand_post_oct2025_flag="
            "True indicates the upstream ERP vendor-master string carries LIBERTY VOTE (which "
            "ERPs such as SF, Chicago, and Denver retroactively applied to historical rows).",
            "Single-county per-registered-voter benchmark rates are computed strictly for single-"
            "county/jurisdiction portals with non-negative award_or_paid_usd; multi-county New "
            "York City (jurisdiction_fips='3651000', 5 boroughs) and statewide CT/DE/NJ portals "
            "keep county_fips_2022 and per-voter rates null with is_multi_county_jurisdiction=True "
            "and explicit multi_county_note documentation.",
            "Positive column allowlist projection strips upstream staff contact columns prior to "
            "Parquet write; Akamai-blocked webapi.legistar.com is excluded and never bypassed.",
        ),
        description=(
            "Unified election vendor open-checkbook disbursements and awarded contracts across 15 "
            "Socrata portals with strict cash vs ceiling basis separation, Delaware line-item "
            "pricing, Dominion/Liberty Vote lineage, canonical product classification, and "
            "jurisdiction-exact annualized per-registered-voter pricing benchmarks."
        ),
        physical_name="election_vendor_checkbooks.parquet",
        tags=("finance", "vendors", "checkbooks", "pricing", "contracts", "socrata"),
    ),
}


@dataclass(frozen=True)
class BudgetHarmonizerBuildResult:
    """Outputs and verification receipts emitted by ``build_budget_harmonizer_outputs``."""

    paths: CompanionPaths
    budgets_parquet_path: Path
    budgets_receipt_path: Path
    budgets_odcs_path: Path
    vendors_parquet_path: Path
    vendors_receipt_path: Path
    vendors_odcs_path: Path
    budgets_row_count: int
    vendors_row_count: int
    source_system_counts: dict[str, int]
    coa_scope_counts: dict[str, int]
    vendor_basis_counts: dict[str, int]


def _clean_fips5(val: Any) -> str | None:
    text = clean_opt_str_scalar(val)
    if text is None:
        return None
    if _FIVE_DIGIT_FIPS_RE.match(text):
        return text
    if text.isdigit() and 1 <= len(text) <= 5:
        return text.zfill(5)
    return None


def _clean_fips10(val: Any) -> str | None:
    text = clean_opt_str_scalar(val)
    if text is None:
        return None
    if _TEN_DIGIT_FIPS_RE.match(text):
        return text
    if text.isdigit() and 1 <= len(text) <= 10:
        return text.zfill(10)
    return None


def _normalize_vcu_muni_name(val: Any) -> str | None:
    """Deterministically normalize a sub-county municipal/town name while preserving City/Town."""
    text = clean_opt_str_scalar(val)
    if text is None:
        return None
    norm = text.upper().replace("'", "")
    norm = _VCU_MUNI_PREFIX_RE.sub("", norm)
    norm = _VCU_ST_ABBR_RE.sub("SAINT ", norm)
    norm = re.sub(r"[^A-Z0-9\s]", " ", norm)
    norm = re.sub(r"\s+", " ", norm).strip()
    return norm or None


def _to_float_series(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").astype("float64")


def _to_int64_nullable(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").astype("Int64")


def build_eavs_county_voter_panel(
    eavs_timeseries_df: pd.DataFrame,
    eavs_geo_bridge_df: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate EAVS active voters (A1b), total registered (A1a), ballots (F1a), and mail share."""
    ts_cols = [
        c
        for c in (
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "regist_actv",
            "regist_tot",
            "turnout_tot",
            "turnout_mail",
            "turnout_allmail",
            "mail_count",
        )
        if c in eavs_timeseries_df.columns
    ]
    if "eavs_row_id" not in ts_cols or "Year" not in ts_cols:
        raise ValueError("eavs_timeseries_df must include eavs_row_id and Year.")
    if "eavs_row_id" not in eavs_geo_bridge_df.columns or (
        "county_fips_2022" not in eavs_geo_bridge_df.columns
    ):
        raise ValueError("eavs_geo_bridge_df must include eavs_row_id and county_fips_2022.")

    bridge_cols = ["eavs_row_id", "county_fips_2022"]
    if "regist_tot_jump_flag" in eavs_geo_bridge_df.columns:
        bridge_cols.append("regist_tot_jump_flag")
    bridge_sub = eavs_geo_bridge_df[bridge_cols].drop_duplicates(subset=["eavs_row_id"])
    merged = eavs_timeseries_df[ts_cols].merge(bridge_sub, on="eavs_row_id", how="inner")
    merged["county_fips_2022"] = merged["county_fips_2022"].map(_clean_fips5)
    merged = merged[merged["county_fips_2022"].notna()].copy()
    if "regist_tot_jump_flag" in merged.columns:
        merged["regist_tot_jump_flag"] = merged["regist_tot_jump_flag"].fillna(False).astype(bool)
    else:
        merged["regist_tot_jump_flag"] = False

    for col in (
        "regist_actv",
        "regist_tot",
        "turnout_tot",
        "turnout_mail",
        "turnout_allmail",
        "mail_count",
    ):
        if col in merged.columns:
            vals = _to_float_series(merged[col])
            merged[col] = vals.where(vals >= 0.0, np.nan)
        else:
            merged[col] = np.nan

    merged["Year"] = _to_int64_nullable(merged["Year"])
    merged = merged[merged["Year"].notna()].copy()

    def _sum_min1(series: pd.Series) -> float:
        return float(series.sum(min_count=1)) if series.notna().any() else float("nan")

    grouped = merged.groupby(["Year", "county_fips_2022"], as_index=False, sort=True).agg(
        eavs_active_voters=("regist_actv", _sum_min1),
        eavs_registered_voters=("regist_tot", _sum_min1),
        eavs_turnout_tot=("turnout_tot", _sum_min1),
        _jump_flag=("regist_tot_jump_flag", "any"),
        _turnout_mail=("turnout_mail", _sum_min1),
        _turnout_allmail=("turnout_allmail", _sum_min1),
        _mail_count=("mail_count", _sum_min1),
    )
    grouped["eavs_active_voters"] = grouped["eavs_active_voters"].where(
        grouped["eavs_active_voters"] > 0.0, np.nan
    )
    grouped["eavs_registered_voters"] = grouped["eavs_registered_voters"].where(
        grouped["eavs_registered_voters"] > 0.0, np.nan
    )
    grouped["eavs_turnout_tot"] = grouped["eavs_turnout_tot"].where(
        grouped["eavs_turnout_tot"] > 0.0, np.nan
    )
    actv_below_turn = (
        grouped["eavs_active_voters"].notna()
        & grouped["eavs_turnout_tot"].notna()
        & (grouped["eavs_active_voters"] < grouped["eavs_turnout_tot"])
    )
    grouped["eavs_denominator_anomaly_flag"] = (
        grouped["_jump_flag"].fillna(False).astype(bool) | actv_below_turn
    )

    both_turnout_mail = grouped["_turnout_mail"].notna() | grouped["_turnout_allmail"].notna()
    fallback_mail = (
        grouped["_turnout_mail"].fillna(0.0) + grouped["_turnout_allmail"].fillna(0.0)
    ).where(both_turnout_mail, np.nan)
    mail_num = grouped["_mail_count"].where(grouped["_mail_count"].notna(), fallback_mail)
    grouped["eavs_mail_share"] = (mail_num / grouped["eavs_turnout_tot"]).clip(0.0, 1.0)
    return grouped.drop(columns=["_jump_flag", "_turnout_mail", "_turnout_allmail", "_mail_count"])


def build_eavs_jurisdiction_voter_panel(
    eavs_timeseries_df: pd.DataFrame,
) -> pd.DataFrame:
    """Build exact 10-digit EAVS FIPSCode voter panel (e.g., Suburban Cook 1703100000)."""
    if eavs_timeseries_df.empty or "FIPSCode" not in eavs_timeseries_df.columns:
        return pd.DataFrame(
            columns=["Year", "FIPSCode", "eavs_registered_voters", "eavs_active_voters"]
        )
    df = eavs_timeseries_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["FIPSCode"] = df["FIPSCode"].map(clean_opt_str_scalar)
    df = df[df["Year"].notna() & df["FIPSCode"].notna()].copy()
    if df.empty:
        return pd.DataFrame(
            columns=["Year", "FIPSCode", "eavs_registered_voters", "eavs_active_voters"]
        )
    for col in ("regist_tot", "regist_actv"):
        if col in df.columns:
            vals = _to_float_series(df[col])
            df[col] = vals.where(vals > 0.0, np.nan)
        else:
            df[col] = np.nan

    def _sum_min1(series: pd.Series) -> float:
        return float(series.sum(min_count=1)) if series.notna().any() else float("nan")

    return df.groupby(["Year", "FIPSCode"], as_index=False, sort=True).agg(
        eavs_registered_voters=("regist_tot", _sum_min1),
        eavs_active_voters=("regist_actv", _sum_min1),
    )


def attach_eavs_cycle_denominators(
    df: pd.DataFrame,
    eavs_county_df: pd.DataFrame | None,
) -> pd.DataFrame:
    """Attach cycle-year EAVS active voters (A1b), 4-year ballots (F1a), and anomaly flag."""
    out = df.copy()
    if eavs_county_df is None or eavs_county_df.empty or out.empty:
        out["eavs_active_voters"] = np.nan
        out["eavs_fed_general_ballots_4yr"] = np.nan
        out["eavs_denominator_anomaly_flag"] = False
        return out

    ev = eavs_county_df.copy()
    ev["Year"] = _to_int64_nullable(ev["Year"])
    ev = ev[ev["Year"].notna() & ev["county_fips_2022"].notna()].copy()
    if ev.empty:
        out["eavs_active_voters"] = np.nan
        out["eavs_fed_general_ballots_4yr"] = np.nan
        out["eavs_denominator_anomaly_flag"] = False
        return out

    available_years = sorted(int(y) for y in ev["Year"].dropna().unique())
    min_ev_yr, max_ev_yr = available_years[0], available_years[-1]

    actv_lookup: dict[tuple[int, str], float] = {}
    turn_lookup: dict[tuple[int, str], float] = {}
    anom_lookup: dict[tuple[int, str], bool] = {}
    for row in ev.itertuples(index=False):
        key = (int(row.Year), str(row.county_fips_2022))
        actv = getattr(row, "eavs_active_voters", np.nan)
        turn = getattr(row, "eavs_turnout_tot", np.nan)
        anom = bool(getattr(row, "eavs_denominator_anomaly_flag", False))
        if pd.notna(actv) and float(actv) > 0.0:
            actv_lookup[key] = float(actv)
        if pd.notna(turn) and float(turn) > 0.0:
            turn_lookup[key] = float(turn)
        if pd.notna(actv) and pd.notna(turn) and float(actv) < float(turn):
            anom = True
        anom_lookup[key] = anom

    actv_vals: list[float] = []
    ballot4_vals: list[float] = []
    anom_vals: list[bool] = []
    for yr_raw, fips_raw in zip(out["Year"], out["county_fips_2022"], strict=True):
        if pd.isna(yr_raw) or pd.isna(fips_raw):
            actv_vals.append(float("nan"))
            ballot4_vals.append(float("nan"))
            anom_vals.append(False)
            continue
        yr = int(yr_raw)
        fips = str(fips_raw)

        # Match exact even year or nearest prior even EAVS year within 2 years.
        match_yr = yr if yr % 2 == 0 else yr - 1
        if match_yr > max_ev_yr and (match_yr - max_ev_yr) <= 2:
            match_yr = max_ev_yr
        if min_ev_yr <= match_yr <= max_ev_yr:
            actv_vals.append(actv_lookup.get((match_yr, fips), float("nan")))
            anom_vals.append(anom_lookup.get((match_yr, fips), False))
        else:
            actv_vals.append(float("nan"))
            anom_vals.append(False)

        # Sum the 2 biennial federal-general EAVS F1a cycles inside [yr - 3, yr].
        even_in_window = [yy for yy in range(yr - 3, yr + 1) if yy % 2 == 0]
        if len(even_in_window) == 2:
            b0 = turn_lookup.get((even_in_window[0], fips))
            b1 = turn_lookup.get((even_in_window[1], fips))
            if b0 is not None and b1 is not None:
                ballot4_vals.append(b0 + b1)
            else:
                ballot4_vals.append(float("nan"))
        else:
            ballot4_vals.append(float("nan"))

    out["eavs_active_voters"] = np.array(actv_vals, dtype="float64")
    out["eavs_fed_general_ballots_4yr"] = np.array(ballot4_vals, dtype="float64")
    out["eavs_denominator_anomaly_flag"] = np.array(anom_vals, dtype=bool)
    return out


def prepare_alfin_county_denominator(alfin_df: pd.DataFrame) -> pd.DataFrame:
    """Normalize ALFIN county fiscal-capacity denominator (strictly general_admin_proxy).

    Preserves ``alfin_has_county_gov`` (nullable boolean) and ``alfin_unit_scope``
    (``"county_gov_only"`` vs ``"all_local_units_combined"``) so callers never silently mix
    county-government-only totals with all-local-units-combined totals inside the same state.
    """
    if alfin_df.empty:
        return pd.DataFrame(
            {
                "Year": pd.Series(dtype="Int64"),
                "county_fips_2022": pd.Series(dtype="object"),
                "alfin_code89_general_gov_usd": pd.Series(dtype="float64"),
                "alfin_total_direct_exp_usd": pd.Series(dtype="float64"),
                "alfin_survey_kind": pd.Series(dtype="object"),
                "alfin_has_county_gov": pd.Series(dtype="boolean"),
                "alfin_unit_scope": pd.Series(dtype="string"),
            }
        )

    if "coa_scope_grade" in alfin_df.columns:
        bad_grades = set(alfin_df["coa_scope_grade"].dropna().unique()) - {"general_admin_proxy"}
        if bad_grades:
            raise ValueError(
                f"ALFIN denominator rows must be coa_scope_grade='general_admin_proxy', "
                f"found {sorted(bad_grades)}."
            )

    df = alfin_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["county_fips_2022"] = df["county_fips_2022"].map(_clean_fips5)
    df = df[df["Year"].notna() & df["county_fips_2022"].notna()].copy()

    if "has_county_gov" in df.columns:
        alfin_has_cg = df["has_county_gov"].astype("boolean")
        has_cg = alfin_has_cg.fillna(False).astype(bool)
    else:
        alfin_has_cg = pd.Series(pd.NA, index=df.index, dtype="boolean")
        has_cg = pd.Series(False, index=df.index, dtype=bool)
    survey_kind = (
        df["alfin_survey_kind"].map(clean_opt_str_scalar)
        if "alfin_survey_kind" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
    is_census_5yr = survey_kind == "census_5yr"

    # Identify counties that have a real county government in Census of Governments (census_5yr)
    # years. If such a county has has_county_gov == False in an annual_sample year, its county
    # government was unsampled (leaving only tiny sampled special districts or municipalities),
    # so we MUST emit NaN rather than falling back to all-local-units totals.
    c5_has_cg_fips = set(df.loc[is_census_5yr & has_cg, "county_fips_2022"].tolist())
    unsampled_cg = (~is_census_5yr) & (~has_cg) & df["county_fips_2022"].isin(c5_has_cg_fips)
    allow_all_units_fallback = (~has_cg) & (~unsampled_cg)

    cg_c89 = (
        _to_float_series(df["county_gov_code_89_total_usd"])
        if "county_gov_code_89_total_usd" in df.columns
        else pd.Series(np.nan, index=df.index)
    )
    all_c89 = (
        _to_float_series(df["code_89_total_usd"])
        if "code_89_total_usd" in df.columns
        else pd.Series(np.nan, index=df.index)
    )
    cg_tot = (
        _to_float_series(df["county_gov_general_expenditure_usd"])
        if "county_gov_general_expenditure_usd" in df.columns
        else pd.Series(np.nan, index=df.index)
    )
    all_tot = (
        _to_float_series(df["total_general_expenditure_usd"])
        if "total_general_expenditure_usd" in df.columns
        else pd.Series(np.nan, index=df.index)
    )

    c89 = pd.Series(
        np.where(has_cg, cg_c89, np.where(allow_all_units_fallback, all_c89, np.nan)),
        index=df.index,
        dtype="float64",
    )
    tot = pd.Series(
        np.where(has_cg, cg_tot, np.where(allow_all_units_fallback, all_tot, np.nan)),
        index=df.index,
        dtype="float64",
    )
    # Strictly positive (> 0.0) so $0.00 Code 89 non-reports become NaN.
    c89 = c89.where(c89 > 0.0, np.nan)
    tot = tot.where(tot > 0.0, np.nan)
    has_any_alfin_dollars = c89.notna() | tot.notna()
    survey_kind = pd.Series(survey_kind, index=df.index, dtype="object").where(
        has_any_alfin_dollars, None
    )
    unit_scope_raw = np.where(
        has_cg,
        "county_gov_only",
        np.where(allow_all_units_fallback, "all_local_units_combined", None),
    )
    unit_scope = pd.Series(unit_scope_raw, index=df.index, dtype="string").where(
        has_any_alfin_dollars, pd.NA
    )
    alfin_has_cg = alfin_has_cg.where((~unsampled_cg) & has_any_alfin_dollars, pd.NA)

    out = pd.DataFrame(
        {
            "Year": df["Year"].astype("Int64"),
            "county_fips_2022": df["county_fips_2022"].astype(str),
            "alfin_code89_general_gov_usd": c89,
            "alfin_total_direct_exp_usd": tot,
            "alfin_survey_kind": survey_kind,
            "alfin_has_county_gov": alfin_has_cg,
            "alfin_unit_scope": unit_scope,
        }
    )
    return out.drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")


def _default_authority_coverage_tier(
    source_system: str,
    coa_scope_grade: str,
    state_abbr: str | None,
) -> str:
    """Derive canonical authority_coverage_tier when not explicitly provided upstream."""
    src = str(source_system).strip().lower()
    grade = str(coa_scope_grade).strip().lower()
    st = str(state_abbr).strip().upper() if state_abbr is not None else ""
    if grade == "county_clerk_partial_authority" or src == "wi_dor_cmreb":
        return "county_gov_only"
    if src == "ct_opm_ucoa":
        return "planning_region_town_rollup"
    if src == "va_apa_exhibit_c1" or st in INDEPENDENT_CITY_COUNTY_EQUIV_STATES:
        return "county_or_independent_city_full_authority"
    return "county_gov_full_authority"


def _empty_harmonized_stage_frame() -> pd.DataFrame:
    return pd.DataFrame(
        columns=[
            "Year",
            "fiscal_year",
            "State_Abbr",
            "county_fips_2022",
            "county_fips_2020",
            "county_name",
            "source_system",
            "coa_scope_grade",
            "authority_coverage_tier",
            "spend_basis",
            "cost_class",
            "revenue_source",
            "election_spend_total_usd",
            "election_spend_operating_usd",
            "election_spend_capital_usd",
            "election_spend_debt_usd",
            "sum_check_verified",
            "data_quality_flag",
        ]
    )


def harmonize_mohr_general(
    mohr_general_df: pd.DataFrame,
    *,
    valid_county_fips: frozenset[str] | set[str] | None = None,
) -> pd.DataFrame:
    """Harmonize Mohr et al. General Finance county and county-equivalent rows."""
    if mohr_general_df.empty:
        return _empty_harmonized_stage_frame()

    df = mohr_general_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["State_Abbr"] = df["State_Abbr"].map(clean_opt_str_scalar)
    df["county_fips_2022"] = df["county_fips_2022"].map(_clean_fips5)
    df["county_fips_2020"] = (
        df["county_fips_2020"].map(_clean_fips5) if "county_fips_2020" in df.columns else None
    )
    df["total_expenditure"] = _to_float_series(df["total_expenditure"])
    jtype = (
        df["jurisdiction_type"].map(clean_opt_str_scalar).fillna("")
        if "jurisdiction_type" in df.columns
        else pd.Series("County", index=df.index)
    )

    # Keep complete county and independent county-equivalent city rows only; exclude State
    # totals and partial New England / municipal board sub-county rows that mismatch county
    # EAVS denominators or use synthetic non-Census FIPS codes.
    is_county = jtype.str.lower() == "county"
    is_indep_city = jtype.str.lower().eq("city") & df["State_Abbr"].isin(
        INDEPENDENT_CITY_COUNTY_EQUIV_STATES
    )
    keep = (
        df["Year"].notna()
        & df["State_Abbr"].notna()
        & df["county_fips_2022"].notna()
        & df["total_expenditure"].notna()
        & (df["total_expenditure"] >= 0.0)
        & (is_county | is_indep_city)
    )
    if valid_county_fips is not None:
        keep = keep & df["county_fips_2022"].isin(valid_county_fips)

    sub = df.loc[keep].copy()
    if sub.empty:
        return _empty_harmonized_stage_frame()

    sub = sub.sort_values(["Year", "State_Abbr", "county_fips_2022"]).drop_duplicates(
        subset=["Year", "State_Abbr", "county_fips_2022"], keep="first"
    )
    fips20 = sub["county_fips_2020"].where(~sub["county_fips_2022"].isin(CT_PLANNING_REGION_FIPS))
    cname = (
        sub["jurisdiction_name"].map(clean_opt_str_scalar)
        if "jurisdiction_name" in sub.columns
        else None
    )

    coa_grade = np.where(
        sub["State_Abbr"].isin(MUNICIPAL_PARTIAL_AUTHORITY_STATES),
        "county_clerk_partial_authority",
        "election_only",
    )
    auth_tier = [
        _default_authority_coverage_tier("mohr_general", g, s)
        for g, s in zip(coa_grade, sub["State_Abbr"].astype(str), strict=True)
    ]

    return pd.DataFrame(
        {
            "Year": sub["Year"].astype("Int64"),
            "fiscal_year": sub["Year"].astype("Int64"),
            "State_Abbr": sub["State_Abbr"].astype(str),
            "county_fips_2022": sub["county_fips_2022"].astype(str),
            "county_fips_2020": fips20,
            "county_name": cname,
            "source_system": "mohr_general",
            "coa_scope_grade": coa_grade,
            "authority_coverage_tier": auth_tier,
            "spend_basis": "actual_expenditure",
            "cost_class": "unsplit",
            "revenue_source": "unsplit",
            "election_spend_total_usd": sub["total_expenditure"].astype("float64"),
            "election_spend_operating_usd": np.nan,
            "election_spend_capital_usd": np.nan,
            "election_spend_debt_usd": np.nan,
            "sum_check_verified": False,
            "data_quality_flag": None,
        }
    )


def harmonize_mohr_general_vcu(mohr_general_df: pd.DataFrame) -> pd.DataFrame:
    """Preserve and normalize sub-county VCU/town/municipal rows from Mohr General Finance.

    County-level ``harmonize_mohr_general`` filters strictly to counties and independent
    county-equivalent cities, dropping 24,407 New England town rows (ME, MA, CT, VT, NH, RI)
    plus sub-county municipal boards (e.g., IL cities). This helper preserves all sub-county
    municipal/town rows cleanly for ``mart_9_vcu_jurisdictions`` without altering county-level
    harmonization.
    """
    out_cols = [
        "Year",
        "State_Abbr",
        "jurisdiction_name",
        "normalized_muni_name",
        "jurisdiction_type",
        "fips_10_digit",
        "county_fips_2022",
        "county_fips_2020",
        "ct_town_fips",
        "total_expenditure",
        "operating_expenditure",
        "capital_expenditure",
        "coa_scope_grade",
        "source_system",
    ]
    if mohr_general_df.empty:
        return pd.DataFrame(
            {
                "Year": pd.Series(dtype="Int64"),
                "State_Abbr": pd.Series(dtype="string"),
                "jurisdiction_name": pd.Series(dtype="string"),
                "normalized_muni_name": pd.Series(dtype="string"),
                "jurisdiction_type": pd.Series(dtype="string"),
                "fips_10_digit": pd.Series(dtype="string"),
                "county_fips_2022": pd.Series(dtype="string"),
                "county_fips_2020": pd.Series(dtype="string"),
                "ct_town_fips": pd.Series(dtype="string"),
                "total_expenditure": pd.Series(dtype="float64"),
                "operating_expenditure": pd.Series(dtype="float64"),
                "capital_expenditure": pd.Series(dtype="float64"),
                "coa_scope_grade": pd.Series(dtype="string"),
                "source_system": pd.Series(dtype="string"),
            }
        )

    df = mohr_general_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["State_Abbr"] = df["State_Abbr"].map(clean_opt_str_scalar)
    df["State_Abbr"] = df["State_Abbr"].map(lambda s: s.upper() if s is not None else None)
    jtype_raw = (
        df["jurisdiction_type"].map(clean_opt_str_scalar)
        if "jurisdiction_type" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
    jtype_low = jtype_raw.fillna("").str.strip().str.lower()

    is_state_total = jtype_low == "state"
    is_county = jtype_low == "county"
    is_indep_city = (jtype_low == "city") & df["State_Abbr"].isin(
        INDEPENDENT_CITY_COUNTY_EQUIV_STATES
    )
    is_vcu_state_subcounty = df["State_Abbr"].isin(VCU_MUNI_STATES) & (~is_state_total & ~is_county)
    is_explicit_subcounty_muni = jtype_low.isin(_VCU_SUBCOUNTY_JTYPES) & (~is_indep_city)

    keep = (
        df["Year"].notna()
        & df["State_Abbr"].notna()
        & (~is_state_total)
        & (~is_county)
        & (~is_indep_city)
        & (is_vcu_state_subcounty | is_explicit_subcounty_muni)
    )
    sub = df.loc[keep].copy()
    if sub.empty:
        return pd.DataFrame(columns=out_cols)

    if "jurisdiction_fips_10" in sub.columns:
        f10 = sub["jurisdiction_fips_10"].map(_clean_fips10)
    else:
        f10 = pd.Series(None, index=sub.index, dtype="object")
    if "fips_10_digit" in sub.columns:
        f10_alt = sub["fips_10_digit"].map(_clean_fips10)
        f10 = f10.where(f10.notna(), f10_alt)
    ct_tfips = (
        sub["ct_town_fips"].map(_clean_fips10)
        if "ct_town_fips" in sub.columns
        else pd.Series(None, index=sub.index, dtype="object")
    )
    f10 = f10.where(f10.notna(), ct_tfips)

    fips22 = (
        sub["county_fips_2022"].map(_clean_fips5)
        if "county_fips_2022" in sub.columns
        else pd.Series(None, index=sub.index, dtype="object")
    )
    fips20 = (
        sub["county_fips_2020"].map(_clean_fips5)
        if "county_fips_2020" in sub.columns
        else pd.Series(None, index=sub.index, dtype="object")
    )
    fips20 = fips20.where(~fips22.isin(CT_PLANNING_REGION_FIPS), None)

    jname = (
        sub["jurisdiction_name"].map(clean_opt_str_scalar)
        if "jurisdiction_name" in sub.columns
        else pd.Series(None, index=sub.index, dtype="object")
    )
    norm_name = jname.map(_normalize_vcu_muni_name)

    tot = (
        _to_float_series(sub["total_expenditure"])
        if "total_expenditure" in sub.columns
        else pd.Series(np.nan, index=sub.index, dtype="float64")
    )
    tot = tot.where(tot >= 0.0, np.nan)

    op_col = next(
        (c for c in ("operating_expenditure", "operating_total") if c in sub.columns), None
    )
    op = (
        _to_float_series(sub[op_col]).where(lambda s: s >= 0.0, np.nan)
        if op_col is not None
        else pd.Series(np.nan, index=sub.index, dtype="float64")
    )
    cap_col = next(
        (c for c in ("capital_expenditure", "capital_outlay", "capital_total") if c in sub.columns),
        None,
    )
    cap = (
        _to_float_series(sub[cap_col]).where(lambda s: s >= 0.0, np.nan)
        if cap_col is not None
        else pd.Series(np.nan, index=sub.index, dtype="float64")
    )

    if "coa_scope_grade" in sub.columns:
        raw_grade = sub["coa_scope_grade"].map(clean_opt_str_scalar)
        coa_grade = raw_grade.where(raw_grade.isin(VALID_COA_SCOPE_GRADES), "election_only")
    else:
        coa_grade = pd.Series("election_only", index=sub.index, dtype="object")

    out = pd.DataFrame(
        {
            "Year": sub["Year"].astype("Int64"),
            "State_Abbr": sub["State_Abbr"].astype("string"),
            "jurisdiction_name": pd.Series(jname, index=sub.index, dtype="string"),
            "normalized_muni_name": pd.Series(norm_name, index=sub.index, dtype="string"),
            "jurisdiction_type": pd.Series(
                jtype_raw.loc[sub.index], index=sub.index, dtype="string"
            ),
            "fips_10_digit": pd.Series(f10, index=sub.index, dtype="string"),
            "county_fips_2022": pd.Series(fips22, index=sub.index, dtype="string"),
            "county_fips_2020": pd.Series(fips20, index=sub.index, dtype="string"),
            "ct_town_fips": pd.Series(ct_tfips, index=sub.index, dtype="string"),
            "total_expenditure": tot.astype("float64"),
            "operating_expenditure": op.astype("float64"),
            "capital_expenditure": cap.astype("float64"),
            "coa_scope_grade": pd.Series(coa_grade, index=sub.index, dtype="string"),
            "source_system": pd.Series("mohr_general", index=sub.index, dtype="string"),
        }
    )

    # Deduplicate deterministically, preferring rows with observed expenditure and names.
    fallback_id = (
        out["county_fips_2022"].fillna("")
        + "|"
        + out["normalized_muni_name"].fillna("")
        + "|"
        + out["jurisdiction_type"].fillna("")
    )
    out["_dedup_key"] = out["fips_10_digit"].where(out["fips_10_digit"].notna(), fallback_id)
    out["_has_exp"] = out["total_expenditure"].notna().astype(int)
    out["_has_name"] = out["jurisdiction_name"].notna().astype(int)
    out = (
        out.sort_values(
            ["Year", "State_Abbr", "_dedup_key", "_has_exp", "_has_name"],
            ascending=[True, True, True, False, False],
            kind="mergesort",
            na_position="last",
        )
        .drop_duplicates(subset=["Year", "State_Abbr", "_dedup_key"], keep="first")
        .drop(columns=["_dedup_key", "_has_exp", "_has_name"])
        .reset_index(drop=True)
    )
    return out.loc[:, out_cols]


export_vcu_mohr_general = harmonize_mohr_general_vcu


def harmonize_mohr_mit_opcap(
    mohr_opcap_df: pd.DataFrame,
    *,
    valid_county_fips: frozenset[str] | set[str] | None = None,
) -> pd.DataFrame:
    """Harmonize Mohr MIT Operating/Capital rows with state-verified accounting checks."""
    if mohr_opcap_df.empty:
        return _empty_harmonized_stage_frame()

    df = mohr_opcap_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["State_Abbr"] = df["State_Abbr"].map(clean_opt_str_scalar)
    df["county_fips_2022"] = df["county_fips_2022"].map(_clean_fips5)
    df["county_fips_2020"] = (
        df["county_fips_2020"].map(_clean_fips5) if "county_fips_2020" in df.columns else None
    )

    num_cols = (
        "elect_tot_expnd",
        "operating_total",
        "capital_total",
        "operating_expenditure",
        "capital_outlay",
        "personal_services",
        "debt_service",
        "elect_op",
        "elect_const",
        "elect_fixed",
        "salaries_and_wages",
        "employee_benefits",
        "services_and_supplies",
        "capital_outlay_b",
        "salaries",
        "operating",
        "county_clerk_election_no_breakdown",
    )
    for col in num_cols:
        if col in df.columns:
            df[col] = _to_float_series(df[col])
        else:
            df[col] = np.nan

    # Exclude partial New England municipal rows (MA, ME), incomplete 1-year WI municipal
    # extracts (which silently omit 53 multi-county cities including City of Milwaukee), and
    # blank rows with no spending figures.
    has_any_spend = (
        df["elect_tot_expnd"].notna() | df["operating_total"].notna() | df["capital_total"].notna()
    )
    keep = (
        df["Year"].notna()
        & df["State_Abbr"].notna()
        & df["county_fips_2022"].notna()
        & ~df["State_Abbr"].isin({"MA", "ME", "WI"})
        & has_any_spend
    )
    if valid_county_fips is not None:
        keep = keep & df["county_fips_2022"].isin(valid_county_fips)

    non_wi = df.loc[keep].copy()
    if non_wi.empty:
        return _empty_harmonized_stage_frame()

    rows: list[dict[str, Any]] = []

    if not non_wi.empty:
        # Remove exact duplicates (e.g., MI Wexford 2012-2014) and deterministically deduplicate
        # conflicting upstream county-year rows by accounting exactness and component completeness
        # (never silently choosing the lowest elect_tot_expnd). Any surviving dollar conflict
        # (> $1.00 spread on elect_tot_expnd) is tagged data_quality_flag=
        # "mohr_opcap_duplicate_conflict" so it cannot silently enter preferred/cycle4 rankings.
        component_cols = [
            "operating_total",
            "capital_total",
            "operating_expenditure",
            "capital_outlay",
            "personal_services",
            "debt_service",
            "elect_op",
            "elect_const",
            "elect_fixed",
            "salaries_and_wages",
            "employee_benefits",
            "services_and_supplies",
            "capital_outlay_b",
            "salaries",
            "operating",
            "county_clerk_election_no_breakdown",
        ]

        def _row_exact_sum_score(row: pd.Series) -> int:
            st_r = str(row["State_Abbr"])
            tot_r = row["elect_tot_expnd"]
            if pd.isna(tot_r):
                return 0
            tot_f = float(tot_r)
            tol_r = max(1.0, 0.01 * abs(tot_f))
            if st_r == "CA" and pd.notna(row["operating_total"]) and pd.notna(row["capital_total"]):
                return int(
                    abs(float(row["operating_total"]) + float(row["capital_total"]) - tot_f)
                    <= tol_r
                )
            if (
                st_r == "NC"
                and pd.notna(row["elect_op"])
                and pd.notna(row["elect_const"])
                and pd.notna(row["elect_fixed"])
            ):
                return int(
                    abs(
                        float(row["elect_op"])
                        + float(row["elect_const"])
                        + float(row["elect_fixed"])
                        - tot_f
                    )
                    <= tol_r
                )
            if (
                st_r == "FL"
                and pd.notna(row["operating_expenditure"])
                and pd.notna(row["personal_services"])
            ):
                parts = float(row["personal_services"]) + float(row["operating_expenditure"])
                if pd.notna(row["capital_outlay"]):
                    parts += float(row["capital_outlay"])
                if pd.notna(row["debt_service"]):
                    parts += float(row["debt_service"])
                return int(abs(parts - tot_f) <= tol_r)
            if (
                st_r == "NV"
                and pd.notna(row["salaries_and_wages"])
                and pd.notna(row["employee_benefits"])
                and pd.notna(row["services_and_supplies"])
            ):
                parts = (
                    float(row["salaries_and_wages"])
                    + float(row["employee_benefits"])
                    + float(row["services_and_supplies"])
                )
                if pd.notna(row["capital_outlay_b"]):
                    parts += float(row["capital_outlay_b"])
                return int(abs(parts - tot_f) <= tol_r)
            if st_r == "NM" and pd.notna(row["salaries"]) and pd.notna(row["operating"]):
                return int(abs(float(row["salaries"]) + float(row["operating"]) - tot_f) <= tol_r)
            return 0

        non_wi["_has_exact_sum"] = non_wi.apply(_row_exact_sum_score, axis=1)
        non_wi["_n_components"] = non_wi[component_cols].notna().sum(axis=1).astype(int)
        non_wi["_has_op"] = non_wi["operating_total"].notna().astype(int)
        non_wi["_has_tot"] = non_wi["elect_tot_expnd"].notna().astype(int)
        non_wi["_county_str"] = (
            non_wi["county"].map(clean_opt_str_scalar).fillna("")
            if "county" in non_wi.columns
            else ""
        )
        non_wi["_is_canonical_county"] = (
            non_wi["_county_str"].str.contains(r"[A-Z]", regex=True).astype(int)
        )
        tot_min = non_wi.groupby(["Year", "State_Abbr", "county_fips_2022"])[
            "elect_tot_expnd"
        ].transform("min")
        tot_max = non_wi.groupby(["Year", "State_Abbr", "county_fips_2022"])[
            "elect_tot_expnd"
        ].transform("max")
        dup_cnt = non_wi.groupby(["Year", "State_Abbr", "county_fips_2022"])[
            "county_fips_2022"
        ].transform("size")
        non_wi["dup_conflict_flag"] = (
            (dup_cnt > 1) & tot_min.notna() & tot_max.notna() & ((tot_max - tot_min) > 1.0)
        )
        non_wi = non_wi.sort_values(
            [
                "Year",
                "State_Abbr",
                "county_fips_2022",
                "_has_exact_sum",
                "_n_components",
                "_has_op",
                "_has_tot",
                "_is_canonical_county",
                "_county_str",
                "elect_tot_expnd",
            ],
            ascending=[True, True, True, False, False, False, False, False, True, False],
            na_position="last",
        ).drop_duplicates(subset=["Year", "State_Abbr", "county_fips_2022"], keep="first")

        for r in non_wi.itertuples(index=False):
            st = str(r.State_Abbr)
            fips22 = str(r.county_fips_2022)
            fips20 = (
                None
                if fips22 in CT_PLANNING_REGION_FIPS
                else clean_opt_str_scalar(r.county_fips_2020)
            )
            cname = clean_opt_str_scalar(getattr(r, "county", None))

            had_reported_tot = pd.notna(r.elect_tot_expnd)
            tot = float(r.elect_tot_expnd) if had_reported_tot else float("nan")
            op = float("nan")
            cap = float("nan")
            debt = float("nan")
            coa_grade = (
                "county_clerk_partial_authority"
                if st in MUNICIPAL_PARTIAL_AUTHORITY_STATES
                else "election_only"
            )
            cost_class = "unsplit"
            sum_ok = False
            dq_flag = "mohr_opcap_duplicate_conflict" if bool(r.dup_conflict_flag) else None

            # NJ unsplit county clerk rows bundle non-election clerk operations.
            if st == "NJ" and pd.notna(r.county_clerk_election_no_breakdown):
                coa_grade = "clerk_elections_bundled"
                if pd.isna(tot):
                    tot = float(r.county_clerk_election_no_breakdown)
            elif st in MUNICIPAL_PARTIAL_AUTHORITY_STATES:
                # Municipal-administered states (MI) keep county-clerk-only totals unsplit
                # under coa_scope_grade='county_clerk_partial_authority'.
                pass
            elif st == "CA" and pd.notna(r.operating_total):
                op_c = float(r.operating_total)
                has_cap = pd.notna(r.capital_total)
                if has_cap:
                    cap_c = float(r.capital_total)
                    if pd.isna(tot):
                        tot = op_c + cap_c
                    tol = max(1.0, 0.01 * abs(tot))
                    # Allow signed GAAP prior-year capital credit adjustments (e.g., 2016|CA|06081
                    # operating=2,522,907 + capital=-3,836 == total=2,519,071).
                    if op_c >= 0.0 and abs((op_c + cap_c) - tot) <= tol:
                        op, cap = op_c, cap_c
                        cost_class = "split_op_cap"
                        sum_ok = had_reported_tot
                elif op_c >= 0.0:
                    # Preserve NULL capital when genuinely missing instead of fabricating $0.00.
                    op = op_c
                    cost_class = "operating"
                    sum_ok = False
            elif st == "NC" and pd.notna(r.elect_op):
                op_c = float(r.elect_op)
                has_cap = pd.notna(r.elect_const) and pd.notna(r.elect_fixed)
                if has_cap:
                    cap_c = float(r.elect_const) + float(r.elect_fixed)
                    if pd.isna(tot):
                        tot = op_c + cap_c
                    tol = max(1.0, 0.01 * abs(tot))
                    if op_c >= 0.0 and cap_c >= 0.0 and abs((op_c + cap_c) - tot) <= tol:
                        op, cap = op_c, cap_c
                        cost_class = "split_op_cap"
                        sum_ok = had_reported_tot
                elif op_c >= 0.0:
                    # Preserve NULL capital if either elect_const or elect_fixed is missing.
                    op = op_c
                    cost_class = "operating"
                    sum_ok = False
            elif st == "FL" and pd.notna(r.operating_expenditure) and pd.notna(r.personal_services):
                # Reconstruct full FL operating spend: personal_services + operating_expenditure.
                op_c = float(r.personal_services) + float(r.operating_expenditure)
                has_cap = pd.notna(r.capital_outlay)
                has_debt = pd.notna(r.debt_service)
                cap_obs = float(r.capital_outlay) if has_cap else float("nan")
                debt_obs = float(r.debt_service) if has_debt else float("nan")
                debt_for_sum = debt_obs if has_debt else 0.0
                if has_cap:
                    if pd.isna(tot):
                        tot = op_c + cap_obs + debt_for_sum
                    tol = max(1.0, 0.01 * abs(tot))
                    if (
                        op_c >= 0.0
                        and cap_obs >= 0.0
                        and abs((op_c + cap_obs + debt_for_sum) - tot) <= tol
                    ):
                        op, cap, debt = op_c, cap_obs, debt_obs
                        cost_class = "split_op_cap"
                        sum_ok = had_reported_tot
                elif pd.notna(tot):
                    # Preserve NULL capital_outlay when missing instead of coercing to $0.00.
                    tol = max(1.0, 0.01 * abs(tot))
                    if op_c >= 0.0 and abs((op_c + debt_for_sum) - tot) <= tol:
                        op, debt = op_c, debt_obs
                        cost_class = "operating"
                        sum_ok = False
            elif (
                st == "NV"
                and pd.notna(r.salaries_and_wages)
                and pd.notna(r.employee_benefits)
                and pd.notna(r.services_and_supplies)
            ):
                op_c = (
                    float(r.salaries_and_wages)
                    + float(r.employee_benefits)
                    + float(r.services_and_supplies)
                )
                has_cap = pd.notna(r.capital_outlay_b)
                if has_cap:
                    cap_obs = float(r.capital_outlay_b)
                    if pd.isna(tot):
                        tot = op_c + cap_obs
                    tol = max(1.0, 0.01 * abs(tot))
                    if op_c >= 0.0 and cap_obs >= 0.0 and abs((op_c + cap_obs) - tot) <= tol:
                        op, cap = op_c, cap_obs
                        cost_class = "split_op_cap"
                        sum_ok = had_reported_tot
                elif pd.notna(tot):
                    # Preserve NULL capital_outlay_b when missing instead of coercing to $0.00.
                    tol = max(1.0, 0.01 * abs(tot))
                    if op_c >= 0.0 and abs(op_c - tot) <= tol:
                        op = op_c
                        cost_class = "operating"
                        sum_ok = False
            elif st == "NM" and pd.notna(r.salaries) and pd.notna(r.operating):
                # Mohr NM has salaries + operating only (no capital line); keep capital NULL.
                op_c = float(r.salaries) + float(r.operating)
                if pd.isna(tot):
                    tot = op_c
                tol = max(1.0, 0.01 * abs(tot))
                if op_c >= 0.0 and abs(op_c - tot) <= tol:
                    op = op_c
                    cost_class = "operating"
                    sum_ok = had_reported_tot
            # Note: NY in mohr_mit_opcap intentionally remains cost_class="unsplit" because
            # upstream Mohr MIT NY subcolumns are shifted relative to NY OSC ST-3 A1450 accounts.

            if pd.isna(tot) or tot < 0.0:
                continue

            rows.append(
                {
                    "Year": int(r.Year),
                    "fiscal_year": int(r.Year),
                    "State_Abbr": st,
                    "county_fips_2022": fips22,
                    "county_fips_2020": fips20,
                    "county_name": cname,
                    "source_system": "mohr_mit_opcap",
                    "coa_scope_grade": coa_grade,
                    "authority_coverage_tier": _default_authority_coverage_tier(
                        "mohr_mit_opcap", coa_grade, st
                    ),
                    "spend_basis": "actual_expenditure",
                    "cost_class": cost_class,
                    "revenue_source": "unsplit",
                    "election_spend_total_usd": tot,
                    "election_spend_operating_usd": op,
                    "election_spend_capital_usd": cap,
                    "election_spend_debt_usd": debt,
                    "sum_check_verified": sum_ok,
                    "data_quality_flag": dq_flag,
                }
            )

    if not rows:
        return _empty_harmonized_stage_frame()
    return pd.DataFrame(rows)


def harmonize_ca_sco(ca_sco_df: pd.DataFrame) -> pd.DataFrame:
    """Harmonize California State Controller annual county elections (unsplit General Fund)."""
    if ca_sco_df.empty:
        return _empty_harmonized_stage_frame()

    df = ca_sco_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["fiscal_year"] = (
        _to_int64_nullable(df["fiscal_year"]) if "fiscal_year" in df.columns else df["Year"]
    )
    df["county_fips_2022"] = df["county_fips_2022"].map(_clean_fips5)
    df["county_fips_2020"] = (
        df["county_fips_2020"].map(_clean_fips5)
        if "county_fips_2020" in df.columns
        else df["county_fips_2022"]
    )
    df["total_election_expenditure"] = _to_float_series(df["total_election_expenditure"])

    fund_cols = [
        c
        for c in (
            "general_fund_expenditure",
            "special_revenue_expenditure",
            "capital_projects_expenditure",
            "debt_service_expenditure",
            "permanent_fund_expenditure",
        )
        if c in df.columns
    ]
    if fund_cols:
        fund_df = df[fund_cols].apply(_to_float_series)
        all_funds_present = fund_df.notna().all(axis=1)
        fund_sum = fund_df.sum(axis=1, min_count=len(fund_cols))
        sum_ok = (
            all_funds_present
            & df["total_election_expenditure"].notna()
            & ((fund_sum - df["total_election_expenditure"]).abs() <= 1.0)
        )
    else:
        sum_ok = pd.Series(False, index=df.index)

    debt_s = (
        _to_float_series(df["debt_service_expenditure"]).where(
            lambda s: s > 0.0,
            np.nan,
        )
        if "debt_service_expenditure" in df.columns
        else pd.Series(np.nan, index=df.index)
    )

    keep = (
        df["Year"].notna()
        & df["county_fips_2022"].notna()
        & (df["total_election_expenditure"].notna() & (df["total_election_expenditure"] >= 0.0))
    )
    sub = df.loc[keep].copy()
    if sub.empty:
        return _empty_harmonized_stage_frame()

    sub = sub.sort_values(["Year", "county_fips_2022"]).drop_duplicates(
        subset=["Year", "county_fips_2022"], keep="first"
    )
    return pd.DataFrame(
        {
            "Year": sub["Year"].astype("Int64"),
            "fiscal_year": sub["fiscal_year"].astype("Int64"),
            "State_Abbr": "CA",
            "county_fips_2022": sub["county_fips_2022"].astype(str),
            "county_fips_2020": sub["county_fips_2020"],
            "county_name": (
                sub["county_name"].map(clean_opt_str_scalar)
                if "county_name" in sub.columns
                else None
            ),
            "source_system": "ca_sco",
            "coa_scope_grade": "election_only",
            "authority_coverage_tier": "county_gov_full_authority",
            "spend_basis": "actual_expenditure",
            "cost_class": "unsplit",
            "revenue_source": "county_general",
            "election_spend_total_usd": sub["total_election_expenditure"].astype("float64"),
            "election_spend_operating_usd": np.nan,
            "election_spend_capital_usd": np.nan,
            "election_spend_debt_usd": debt_s.loc[sub.index].astype("float64"),
            "sum_check_verified": sum_ok.loc[sub.index].astype(bool),
            "data_quality_flag": None,
        }
    )


def deduplicate_ny_osc_jurisdiction_totals(ny_df: pd.DataFrame) -> pd.DataFrame:
    """Pivot NY OSC operating & capital rows to 1 row per county-year without double-counting.

    Fails closed if paired operating and capital rows for the same ``(Year, county_fips_2022)``
    disagree on ``total_jurisdiction_expenditure_usd`` by more than $1.00.
    """
    if ny_df.empty:
        return pd.DataFrame(
            columns=[
                "Year",
                "State_Abbr",
                "county_fips_2022",
                "county_fips_2020",
                "county_name",
                "election_spend_operating_usd",
                "election_spend_capital_usd",
                "election_spend_total_usd",
                "total_jurisdiction_expenditure_usd",
            ]
        )

    df = ny_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["county_fips_2022"] = df["county_fips_2022"].map(_clean_fips5)
    df = df[df["Year"].notna() & df["county_fips_2022"].notna()].copy()

    rows: list[dict[str, Any]] = []
    for (yr, fips22), grp in df.groupby(["Year", "county_fips_2022"], sort=True):
        # Verify county-wide total_jurisdiction_expenditure_usd is consistent across op & cap.
        tot_jur_vals = (
            _to_float_series(grp["total_jurisdiction_expenditure_usd"]).dropna()
            if "total_jurisdiction_expenditure_usd" in grp.columns
            else pd.Series(dtype="float64")
        )
        if len(tot_jur_vals) > 1 and (tot_jur_vals.max() - tot_jur_vals.min()) > 1.0:
            raise ValueError(
                f"NY OSC conflicting total_jurisdiction_expenditure_usd for "
                f"({int(yr)}, {fips22}): min={tot_jur_vals.min():.2f}, max={tot_jur_vals.max():.2f}"
            )
        tot_jur = float(tot_jur_vals.iloc[0]) if not tot_jur_vals.empty else float("nan")

        op_rows = grp[grp["cost_class"] == "operating"]
        cap_rows = grp[grp["cost_class"] == "capital"]

        op_s = _to_float_series(op_rows["election_spend_operating_usd"]).dropna()
        cap_s = _to_float_series(cap_rows["election_spend_capital_usd"]).dropna()

        op_val = float(op_s.sum()) if not op_s.empty else float("nan")
        # In uniform NY OSC ST-3 filings, absence of an A14502 capital line alongside A1450
        # operating lines represents $0.00 capital outlay.
        if not cap_s.empty:
            cap_val = float(cap_s.sum())
        elif pd.notna(op_val):
            cap_val = 0.0
        else:
            cap_val = float("nan")

        if pd.isna(op_val) and pd.isna(cap_val):
            continue
        # Preserve NULL operating when only a capital row is present (avoid fabricating op=0.0).
        if pd.notna(op_val) and pd.notna(cap_val):
            tot_elec = op_val + cap_val
        elif pd.notna(op_val):
            tot_elec = op_val
        else:
            tot_elec = cap_val
        fips20 = (
            clean_opt_str_scalar(grp["county_fips_2020"].dropna().iloc[0])
            if "county_fips_2020" in grp.columns and grp["county_fips_2020"].notna().any()
            else fips22
        )
        cname = (
            clean_opt_str_scalar(grp["jurisdiction_name"].dropna().iloc[0])
            if "jurisdiction_name" in grp.columns and grp["jurisdiction_name"].notna().any()
            else None
        )
        rows.append(
            {
                "Year": int(yr),
                "State_Abbr": "NY",
                "county_fips_2022": str(fips22),
                "county_fips_2020": fips20,
                "county_name": cname,
                "election_spend_operating_usd": op_val,
                "election_spend_capital_usd": cap_val,
                "election_spend_total_usd": tot_elec,
                "total_jurisdiction_expenditure_usd": tot_jur,
            }
        )

    return pd.DataFrame(rows)


def harmonize_state_comptrollers(comptrollers_df: pd.DataFrame) -> pd.DataFrame:
    """Harmonize NY OSC ST-3 (election_only), WI DOR (county-only proxy), and CT OPM (PR proxy)."""
    if comptrollers_df.empty:
        return _empty_harmonized_stage_frame()

    parts: list[pd.DataFrame] = []

    # 1. NY OSC ST-3: election_only split_op_cap with non-double-counted jurisdiction totals.
    ny_raw = comptrollers_df[comptrollers_df["source_portal"] == "ny_osc_st3"].copy()
    if not ny_raw.empty:
        ny_piv = deduplicate_ny_osc_jurisdiction_totals(ny_raw)
        if not ny_piv.empty:
            ny_has_op = ny_piv["election_spend_operating_usd"].notna()
            ny_has_cap = ny_piv["election_spend_capital_usd"].notna()
            ny_cc = np.where(
                ny_has_op & ny_has_cap,
                "split_op_cap",
                np.where(ny_has_op, "operating", "capital"),
            )
            ny_sum_ok = (
                ny_has_op
                & ny_has_cap
                & (
                    (
                        ny_piv["election_spend_operating_usd"]
                        + ny_piv["election_spend_capital_usd"]
                        - ny_piv["election_spend_total_usd"]
                    ).abs()
                    <= 1.0
                )
            )
            parts.append(
                pd.DataFrame(
                    {
                        "Year": ny_piv["Year"].astype("Int64"),
                        "fiscal_year": ny_piv["Year"].astype("Int64"),
                        "State_Abbr": "NY",
                        "county_fips_2022": ny_piv["county_fips_2022"].astype(str),
                        "county_fips_2020": ny_piv["county_fips_2020"],
                        "county_name": ny_piv["county_name"],
                        "source_system": "ny_osc_st3",
                        "coa_scope_grade": "election_only",
                        "authority_coverage_tier": "county_gov_full_authority",
                        "spend_basis": "actual_expenditure",
                        "cost_class": ny_cc,
                        "revenue_source": "county_general",
                        "election_spend_total_usd": ny_piv["election_spend_total_usd"].astype(
                            "float64"
                        ),
                        "election_spend_operating_usd": ny_piv[
                            "election_spend_operating_usd"
                        ].astype("float64"),
                        "election_spend_capital_usd": ny_piv["election_spend_capital_usd"].astype(
                            "float64"
                        ),
                        # NY OSC debt_service_usd is county-wide debt, NOT election debt.
                        "election_spend_debt_usd": np.nan,
                        "sum_check_verified": ny_sum_ok.astype(bool),
                        "data_quality_flag": None,
                    }
                )
            )

    # 2. WI DOR CMREB: county-government rows ONLY (never summing nested city/village/town rows).
    wi_raw = comptrollers_df[
        (comptrollers_df["source_portal"] == "wi_dor_cmreb")
        & (comptrollers_df["jurisdiction_type"] == "county")
    ].copy()
    if not wi_raw.empty:
        wi_raw["Year"] = _to_int64_nullable(wi_raw["Year"])
        wi_raw["county_fips_2022"] = wi_raw["county_fips_2022"].map(_clean_fips5)
        wi_raw["reported_amount_usd"] = _to_float_series(wi_raw["reported_amount_usd"])
        wi_raw = wi_raw[
            wi_raw["Year"].notna()
            & wi_raw["county_fips_2022"].notna()
            & wi_raw["reported_amount_usd"].notna()
            & (wi_raw["reported_amount_usd"] >= 0.0)
        ].sort_values(["Year", "county_fips_2022"])
        wi_raw = wi_raw.drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
        if not wi_raw.empty:
            parts.append(
                pd.DataFrame(
                    {
                        "Year": wi_raw["Year"].astype("Int64"),
                        "fiscal_year": wi_raw["Year"].astype("Int64"),
                        "State_Abbr": "WI",
                        "county_fips_2022": wi_raw["county_fips_2022"].astype(str),
                        "county_fips_2020": (
                            wi_raw["county_fips_2020"].map(_clean_fips5)
                            if "county_fips_2020" in wi_raw.columns
                            else wi_raw["county_fips_2022"]
                        ),
                        "county_name": wi_raw["jurisdiction_name"].map(clean_opt_str_scalar),
                        "source_system": "wi_dor_cmreb",
                        "coa_scope_grade": "general_admin_proxy",
                        "authority_coverage_tier": "county_gov_only",
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "unsplit",
                        "election_spend_total_usd": wi_raw["reported_amount_usd"].astype("float64"),
                        "election_spend_operating_usd": np.nan,
                        "election_spend_capital_usd": np.nan,
                        "election_spend_debt_usd": np.nan,
                        # Unsplit single total with no op/cap/debt breakdown to sum-check.
                        "sum_check_verified": False,
                        "data_quality_flag": None,
                    }
                )
            )

    # 3. CT OPM UCOA/MFI: aggregate towns to 2022+ Planning Regions (county_fips_2020 null).
    ct_raw = comptrollers_df[comptrollers_df["source_portal"] == "ct_opm_ucoa"].copy()
    if not ct_raw.empty:
        ct_raw["Year"] = _to_int64_nullable(ct_raw["Year"])
        ct_raw["county_fips_2022"] = ct_raw["county_fips_2022"].map(_clean_fips5)
        ct_raw["reported_amount_usd"] = _to_float_series(ct_raw["reported_amount_usd"])
        ct_raw = ct_raw[
            ct_raw["Year"].notna()
            & ct_raw["county_fips_2022"].notna()
            & ct_raw["reported_amount_usd"].notna()
            & (ct_raw["reported_amount_usd"] >= 0.0)
        ]
        if not ct_raw.empty:
            if "jurisdiction_id" in ct_raw.columns:
                ct_raw = ct_raw.sort_values(
                    ["Year", "county_fips_2022", "jurisdiction_id"]
                ).drop_duplicates(subset=["Year", "jurisdiction_id"], keep="first")
            ct_agg = ct_raw.groupby(["Year", "county_fips_2022"], as_index=False, sort=True).agg(
                reported_amount_usd=("reported_amount_usd", lambda s: s.sum(min_count=1)),
                _town_count=("reported_amount_usd", "count"),
            )
            yr_town_counts = {
                int(y): int(n) for y, n in ct_agg.groupby("Year")["_town_count"].sum().items()
            }
            logger.debug(f"CT OPM UCOA towns aggregated by year (out of 169): {yr_town_counts}")
            parts.append(
                pd.DataFrame(
                    {
                        "Year": ct_agg["Year"].astype("Int64"),
                        "fiscal_year": ct_agg["Year"].astype("Int64"),
                        "State_Abbr": "CT",
                        "county_fips_2022": ct_agg["county_fips_2022"].astype(str),
                        # CT Planning Regions are many-to-many with 2020 legacy counties.
                        "county_fips_2020": None,
                        "county_name": None,
                        "source_system": "ct_opm_ucoa",
                        "coa_scope_grade": "general_admin_proxy",
                        "authority_coverage_tier": "planning_region_town_rollup",
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "unsplit",
                        "election_spend_total_usd": ct_agg["reported_amount_usd"].astype("float64"),
                        "election_spend_operating_usd": np.nan,
                        "election_spend_capital_usd": np.nan,
                        "election_spend_debt_usd": np.nan,
                        # Incomplete town panel (144-160 of 169) and unsplit total; no op/cap check.
                        "sum_check_verified": False,
                        "data_quality_flag": None,
                    }
                )
            )

    if not parts:
        return _empty_harmonized_stage_frame()
    return pd.concat(parts, ignore_index=True)


def harmonize_mi_wa_va_coa(
    mi_wa_va_rollup_df: pd.DataFrame,
    *,
    valid_county_fips: frozenset[str] | set[str] | None = None,
) -> pd.DataFrame:
    """Fold MI Form F-65, WA SAO FIT, and VA APA county rollups into harmonized budget stage.

    Preserves all rows including MI ``county_gov_only`` (partial authority) alongside
    ``county_plus_muni_twp_total`` (full authority) and explicit non-filer / partial-panel
    rows with their upstream ``data_quality_flag``. Normalizes ``cost_class`` strictly so:
    - ``split_op_cap`` holds both operating and capital outlays (capital observed > 0 or
      explicitly split on COA);
    - ``operating`` holds operating-only COA rows (e.g., WA BARS 514.40/514.90) with
      ``election_spend_capital_usd = NaN`` so unobserved capital is never mistaken for $0;
    - ``unsplit`` holds total spend only with both operating and capital ``NaN``.
    """
    if mi_wa_va_rollup_df.empty:
        return _empty_harmonized_stage_frame()

    df = mi_wa_va_rollup_df.copy()
    df["Year"] = _to_int64_nullable(df["Year"])
    df["fiscal_year"] = (
        _to_int64_nullable(df["fiscal_year"]) if "fiscal_year" in df.columns else df["Year"]
    )
    df["State_Abbr"] = df["State_Abbr"].map(clean_opt_str_scalar)
    df["county_fips_2022"] = df["county_fips_2022"].map(_clean_fips5)
    df["county_fips_2020"] = (
        df["county_fips_2020"].map(_clean_fips5)
        if "county_fips_2020" in df.columns
        else df["county_fips_2022"]
    )

    keep = df["Year"].notna() & df["State_Abbr"].notna() & df["county_fips_2022"].notna()
    if valid_county_fips is not None:
        keep = keep & df["county_fips_2022"].isin(valid_county_fips)
    sub = df.loc[keep].copy()
    if sub.empty:
        return _empty_harmonized_stage_frame()

    rows: list[dict[str, Any]] = []
    for r in sub.itertuples(index=False):
        st = str(r.State_Abbr)
        fips22 = str(r.county_fips_2022)
        fips20 = clean_opt_str_scalar(getattr(r, "county_fips_2020", None)) or fips22
        cname = clean_opt_str_scalar(getattr(r, "county_name", None))
        src = clean_opt_str_scalar(getattr(r, "source_system", None))
        if src not in MI_WA_VA_SOURCE_SYSTEMS:
            raise ValueError(f"Unsupported MI/WA/VA source_system: {src!r}")
        grade = clean_opt_str_scalar(getattr(r, "coa_scope_grade", None)) or "election_only"
        tier = clean_opt_str_scalar(
            getattr(r, "authority_coverage_tier", None)
        ) or _default_authority_coverage_tier(src, grade, st)
        if tier not in VALID_AUTHORITY_COVERAGE_TIERS:
            raise ValueError(f"Unsupported authority_coverage_tier: {tier!r}")
        spend_basis = clean_opt_str_scalar(getattr(r, "spend_basis", None)) or "actual_expenditure"
        rev_src = clean_opt_str_scalar(getattr(r, "revenue_source", None)) or "unsplit"
        raw_cc = (clean_opt_str_scalar(getattr(r, "cost_class", None)) or "unsplit").lower()
        dq = clean_opt_str_scalar(getattr(r, "data_quality_flag", None))

        tot_raw = getattr(r, "election_spend_total_usd", np.nan)
        op_raw = getattr(r, "election_spend_operating_usd", np.nan)
        cap_raw = getattr(r, "election_spend_capital_usd", np.nan)
        debt_raw = getattr(r, "election_spend_debt_usd", np.nan)

        tot = float(tot_raw) if pd.notna(tot_raw) else float("nan")
        op = float(op_raw) if pd.notna(op_raw) else float("nan")
        cap = float(cap_raw) if pd.notna(cap_raw) else float("nan")
        debt = float(debt_raw) if pd.notna(debt_raw) else float("nan")

        # Normalize cost_class strictly across MI/WA/VA rows and verify op + cap (+ debt) == total.
        upstream_sum_ok = bool(getattr(r, "sum_check_verified", False))
        if grade != "election_only" or pd.isna(tot):
            cost_cls = "unsplit"
            op = float("nan")
            cap = float("nan")
            sum_ok = upstream_sum_ok and pd.notna(tot)
        elif raw_cc == "split_op_cap" and pd.notna(op) and pd.notna(cap):
            if src == "wa_sao_fit" and cap == 0.0:
                # WA SAO FIT BARS 514.40/514.90 emits synthetic 0.0 capital when capital sits on
                # BARS 594.14; preserve NULL capital rather than claiming a verified $0 split.
                cost_cls = "operating"
                cap = float("nan")
                tol = max(1.0, 0.01 * abs(tot))
                debt_sum = debt if pd.notna(debt) else 0.0
                sum_ok = upstream_sum_ok and abs((op + debt_sum) - tot) <= tol
            else:
                cost_cls = "split_op_cap"
                tol = max(1.0, 0.01 * abs(tot))
                debt_sum = debt if pd.notna(debt) else 0.0
                sum_ok = upstream_sum_ok and abs((op + cap + debt_sum) - tot) <= tol
        elif raw_cc == "operating" and pd.notna(op):
            if pd.notna(cap) and cap > 0.0:
                cost_cls = "split_op_cap"
                tol = max(1.0, 0.01 * abs(tot))
                debt_sum = debt if pd.notna(debt) else 0.0
                sum_ok = upstream_sum_ok and abs((op + cap + debt_sum) - tot) <= tol
            else:
                cost_cls = "operating"
                cap = float("nan")
                tol = max(1.0, 0.01 * abs(tot))
                debt_sum = debt if pd.notna(debt) else 0.0
                sum_ok = upstream_sum_ok and abs((op + debt_sum) - tot) <= tol
        elif pd.notna(op) and pd.notna(cap) and cap > 0.0:
            cost_cls = "split_op_cap"
            tol = max(1.0, 0.01 * abs(tot))
            debt_sum = debt if pd.notna(debt) else 0.0
            sum_ok = upstream_sum_ok and abs((op + cap + debt_sum) - tot) <= tol
        else:
            cost_cls = "unsplit"
            op = float("nan")
            cap = float("nan")
            sum_ok = upstream_sum_ok
        rows.append(
            {
                "Year": int(r.Year),
                "fiscal_year": int(r.fiscal_year) if pd.notna(r.fiscal_year) else int(r.Year),
                "State_Abbr": st,
                "county_fips_2022": fips22,
                "county_fips_2020": fips20,
                "county_name": cname,
                "source_system": src,
                "coa_scope_grade": grade,
                "authority_coverage_tier": tier,
                "spend_basis": spend_basis,
                "cost_class": cost_cls,
                "revenue_source": rev_src,
                "election_spend_total_usd": tot,
                "election_spend_operating_usd": op,
                "election_spend_capital_usd": cap,
                "election_spend_debt_usd": debt,
                "sum_check_verified": sum_ok,
                "data_quality_flag": dq,
            }
        )

    if not rows:
        return _empty_harmonized_stage_frame()
    return pd.DataFrame(rows)


def _extract_existing_budgets_stage(
    existing_budgets_df: pd.DataFrame,
    *,
    exclude_sources: frozenset[str] = MI_WA_VA_SOURCE_SYSTEMS,
) -> pd.DataFrame:
    """Extract base stage rows from a prior harmonized table for idempotent COA folding."""
    if existing_budgets_df.empty:
        return _empty_harmonized_stage_frame()

    df = existing_budgets_df.copy()
    src_s = df["source_system"].map(clean_opt_str_scalar)
    df = df.loc[~src_s.isin(exclude_sources)].copy()
    if df.empty:
        return _empty_harmonized_stage_frame()

    if "authority_coverage_tier" in df.columns:
        raw_tiers = [clean_opt_str_scalar(v) for v in df["authority_coverage_tier"].tolist()]
    else:
        raw_tiers = [None] * len(df)
    derived_tier = pd.Series(
        [
            t
            if t is not None
            else _default_authority_coverage_tier(str(s), str(g), clean_opt_str_scalar(st))
            for t, s, g, st in zip(
                raw_tiers,
                df["source_system"],
                df["coa_scope_grade"],
                df["State_Abbr"],
                strict=True,
            )
        ],
        index=df.index,
        dtype="object",
    )

    dq_col = (
        df["data_quality_flag"].map(clean_opt_str_scalar)
        if "data_quality_flag" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
    return pd.DataFrame(
        {
            "Year": _to_int64_nullable(df["Year"]),
            "fiscal_year": (
                _to_int64_nullable(df["fiscal_year"])
                if "fiscal_year" in df.columns
                else _to_int64_nullable(df["Year"])
            ),
            "State_Abbr": df["State_Abbr"].map(clean_opt_str_scalar),
            "county_fips_2022": df["county_fips_2022"].map(_clean_fips5),
            "county_fips_2020": (
                df["county_fips_2020"].map(_clean_fips5)
                if "county_fips_2020" in df.columns
                else None
            ),
            "county_name": (
                df["county_name"].map(clean_opt_str_scalar) if "county_name" in df.columns else None
            ),
            "source_system": df["source_system"].map(clean_opt_str_scalar),
            "coa_scope_grade": df["coa_scope_grade"].map(clean_opt_str_scalar),
            "authority_coverage_tier": derived_tier,
            "spend_basis": df["spend_basis"].map(clean_opt_str_scalar),
            "cost_class": df["cost_class"].map(clean_opt_str_scalar),
            "revenue_source": df["revenue_source"].map(clean_opt_str_scalar),
            "election_spend_total_usd": _to_float_series(df["election_spend_total_usd"]),
            "election_spend_operating_usd": _to_float_series(df["election_spend_operating_usd"]),
            "election_spend_capital_usd": _to_float_series(df["election_spend_capital_usd"]),
            "election_spend_debt_usd": _to_float_series(df["election_spend_debt_usd"]),
            "sum_check_verified": df["sum_check_verified"].fillna(False).astype(bool),
            "data_quality_flag": dq_col,
        }
    )


def propagate_bundled_coa_grades(df: pd.DataFrame) -> pd.DataFrame:
    """Propagate NJ clerk_elections_bundled keys from mohr_mit_opcap into mohr_general."""
    out = df.copy()
    if out.empty:
        return out
    bundled_mask = out["coa_scope_grade"] == "clerk_elections_bundled"
    if not bundled_mask.any():
        return out
    bundled_keys = set(
        zip(
            out.loc[bundled_mask, "Year"].astype(int),
            out.loc[bundled_mask, "county_fips_2022"].astype(str),
            strict=True,
        )
    )
    in_bundled = pd.Series(
        [
            (int(y), str(f)) in bundled_keys
            for y, f in zip(out["Year"], out["county_fips_2022"], strict=True)
        ],
        index=out.index,
        dtype=bool,
    )
    prop_mask = (out["source_system"] == "mohr_general") & in_bundled
    if prop_mask.any():
        out.loc[prop_mask, "coa_scope_grade"] = "clerk_elections_bundled"
        out.loc[prop_mask, "election_spend_operating_usd"] = np.nan
        out.loc[prop_mask, "election_spend_capital_usd"] = np.nan
    return out


def flag_data_quality_outliers(df: pd.DataFrame) -> pd.DataFrame:
    """Tag NYC 5-borough consolidated rows (36061) and >10x cross-source transcription outliers.

    Preserves any pre-existing upstream ``data_quality_flag`` values (e.g., MI/WA/VA
    ``mi_partial_unit_panel``, ``non_filer_audit_missing``, ``boe_unreported_or_bundled``,
    ``mi_county_clerk_partial_authority_excludes_munis``).
    """
    out = df.copy()
    if out.empty:
        out["data_quality_flag"] = pd.Series(dtype="object")
        return out

    if "data_quality_flag" in out.columns:
        flags = out["data_quality_flag"].map(clean_opt_str_scalar).astype("object")
    else:
        flags = pd.Series(None, index=out.index, dtype="object")

    # 1. Mohr rows coded to 36061 (New York County) consolidate all 5 NYC boroughs.
    nyc_mohr = (
        out["source_system"].isin({"mohr_general", "mohr_mit_opcap"})
        & (out["county_fips_2022"] == NYC_CONSOLIDATED_COUNTY_FIPS)
        & flags.isna()
    )
    flags.loc[nyc_mohr] = "nyc_five_borough_consolidated"

    # 2. Detect >10x cross-source disagreements between mohr_mit_opcap and mohr_general.
    mo_rows = out[
        (out["source_system"] == "mohr_mit_opcap")
        & (out["coa_scope_grade"] == "election_only")
        & (out["election_spend_total_usd"] > 0.0)
        & flags.isna()
    ]
    mg_rows = out[
        (out["source_system"] == "mohr_general")
        & (out["coa_scope_grade"] == "election_only")
        & (out["election_spend_total_usd"] > 0.0)
        & flags.isna()
    ]
    if not mo_rows.empty and not mg_rows.empty:
        mo_map = {
            (int(r.Year), str(r.county_fips_2022)): (idx, float(r.election_spend_total_usd))
            for idx, r in mo_rows.iterrows()
        }
        mg_map = {
            (int(r.Year), str(r.county_fips_2022)): (idx, float(r.election_spend_total_usd))
            for idx, r in mg_rows.iterrows()
        }
        common_keys = sorted(set(mo_map.keys()) & set(mg_map.keys()))
        for yr, fips in common_keys:
            mo_idx, mo_val = mo_map[(yr, fips)]
            mg_idx, mg_val = mg_map[(yr, fips)]
            ratio = max(mo_val / mg_val, mg_val / mo_val)
            if ratio <= 10.0:
                continue
            # Compare both candidates against the county's median positive spend in other years.
            other_vals = out.loc[
                (out["county_fips_2022"] == fips)
                & (out["Year"] != yr)
                & (out["election_spend_total_usd"] > 0.0),
                "election_spend_total_usd",
            ]
            if not other_vals.empty:
                med = float(other_vals.median())
                mo_dist = abs(float(np.log(mo_val / med)))
                mg_dist = abs(float(np.log(mg_val / med)))
                bad_idx = mo_idx if mo_dist >= mg_dist else mg_idx
            else:
                bad_idx = mo_idx if mo_val >= mg_val else mg_idx
            flags.loc[bad_idx] = "cross_source_gt10x_outlier"

    out["data_quality_flag"] = flags
    return out


def assign_preferred_source(df: pd.DataFrame) -> pd.DataFrame:
    """Select strictly ONE canonical election_only source per (county_fips_2022, Year)."""
    out = df.copy()
    if out.empty:
        out["is_preferred_source"] = pd.Series(dtype=bool)
        return out

    is_pref = pd.Series(False, index=out.index, dtype=bool)
    dq = (
        out["data_quality_flag"].map(clean_opt_str_scalar)
        if "data_quality_flag" in out.columns
        else pd.Series(None, index=out.index, dtype="object")
    )
    tier_low = (
        out["authority_coverage_tier"].astype("string").str.strip().str.lower()
        if "authority_coverage_tier" in out.columns
        else pd.Series(pd.NA, index=out.index, dtype="string")
    )
    not_mi_county_only = (tier_low != "county_gov_only").fillna(True)
    elig_mask = (
        (out["coa_scope_grade"] == "election_only")
        & not_mi_county_only
        & dq.isna()
        & out["election_spend_total_usd"].notna()
        & (out["election_spend_total_usd"] > 0.0)
    )
    elig = out.loc[elig_mask].copy()
    if not elig.empty:

        def _prio_rank(src: str, cc: str) -> int:
            if src in {"ny_osc_st3", "wa_sao_fit"}:
                return 1
            if src in {"mi_treasury_f65", "va_apa_exhibit_c1", "ca_sco"}:
                return 2
            if src == "wi_dor_cmreb":
                return 3
            if src == "mohr_mit_opcap":
                return 4 if cc == "split_op_cap" else 5
            if src == "mohr_general":
                return 6
            return 7

        elig["_prio"] = [
            _prio_rank(str(s), str(c))
            for s, c in zip(elig["source_system"], elig["cost_class"], strict=True)
        ]
        elig["_not_actual"] = (elig["spend_basis"] != "actual_expenditure").astype(int)
        elig_sorted = elig.sort_values(
            ["county_fips_2022", "Year", "_prio", "_not_actual", "source_system"]
        )
        chosen_idx = elig_sorted.drop_duplicates(
            subset=["county_fips_2022", "Year"], keep="first"
        ).index
        is_pref.loc[chosen_idx] = True

    out["is_preferred_source"] = is_pref
    return out


def select_mart6_budget_rows(
    harmonized_df: pd.DataFrame,
    *,
    mi_wa_va_rollup_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Select one admissible county-year budget row for ``mart_6`` per ``(Year, county_fips_2022)``.

    Preserves the strict harmonizer invariant that ``is_preferred_source == True`` is reserved
    exclusively for ``coa_scope_grade == "election_only"`` rows, while enabling two Wave 2A
    rescues without mutating archived harvest files:

    1. Overlays ``mi_wa_va_rollup_df`` (if provided, normalized via ``harmonize_mi_wa_va_coa``)
       so audited MI/WA/VA COA actuals (e.g., MI ``county_plus_muni_twp_total`` ``election_only``
       rows from Wave 7-C) take precedence over legacy Mohr rows without editing archived
       ``county_election_budgets_harmonized.parquet``.
    2. Selects ``is_preferred_source == True`` first per ``(Year, county_fips_2022)`` with
       ``is_admissible_county_budget = True``. For keys with NO preferred ``election_only``
       row (e.g., CT ``ct_opm_ucoa`` and WI ``wi_dor_cmreb``), selects a single deterministic
       ``general_admin_proxy`` fallback row with ``is_admissible_county_budget = False``,
       strictly forcing ``is_preferred_source = False``, ``is_headline_comparable = False``,
       ``election_spend_operating_usd = np.nan``, ``election_spend_capital_usd = np.nan``,
       and ``election_share_of_county_budget = np.nan`` so ``WHERE is_admissible_county_budget``
       strictly returns admissible election-only county budgets.
    """
    has_harm = harmonized_df is not None and not harmonized_df.empty
    has_mwv = mi_wa_va_rollup_df is not None and not mi_wa_va_rollup_df.empty
    if not has_harm and not has_mwv:
        empty = pd.DataFrame(
            columns=[*COUNTY_ELECTION_BUDGETS_HARMONIZED_ALLOWLIST, "is_admissible_county_budget"]
        )
        empty["is_admissible_county_budget"] = pd.Series(dtype=bool)
        return empty

    frames: list[pd.DataFrame] = []
    base_alfin_context: pd.DataFrame | None = None
    existing_mwv_pks: set[tuple[int, str, str, str, str]] = set()

    if has_harm:
        base = harmonized_df.copy()
        base["Year"] = _to_int64_nullable(base["Year"])
        base["county_fips_2022"] = base["county_fips_2022"].map(_clean_fips5)
        base = base[base["Year"].notna() & base["county_fips_2022"].notna()].copy()
        if not base.empty:
            for col in (
                "State_Abbr",
                "source_system",
                "coa_scope_grade",
                "spend_basis",
                "cost_class",
                "data_quality_flag",
            ):
                if col in base.columns:
                    base[col] = base[col].map(clean_opt_str_scalar)
                else:
                    base[col] = None
            if "authority_coverage_tier" in base.columns:
                raw_tiers = [
                    clean_opt_str_scalar(v) for v in base["authority_coverage_tier"].tolist()
                ]
            else:
                raw_tiers = [None] * len(base)
            base["authority_coverage_tier"] = [
                t
                if t is not None
                else _default_authority_coverage_tier(
                    str(s or ""), str(g or ""), clean_opt_str_scalar(st)
                )
                for t, s, g, st in zip(
                    raw_tiers,
                    base["source_system"].tolist(),
                    base["coa_scope_grade"].tolist(),
                    base["State_Abbr"].tolist(),
                    strict=True,
                )
            ]
            if "election_spend_total_usd" in base.columns:
                base["election_spend_total_usd"] = _to_float_series(
                    base["election_spend_total_usd"]
                )
            else:
                base["election_spend_total_usd"] = np.nan
            for col in (
                "election_spend_operating_usd",
                "election_spend_capital_usd",
                "election_spend_debt_usd",
                "election_share_of_county_budget",
            ):
                if col in base.columns:
                    base[col] = _to_float_series(base[col])
                else:
                    base[col] = np.nan
            if "is_headline_comparable" not in base.columns:
                base["is_headline_comparable"] = False
            else:
                base["is_headline_comparable"] = (
                    base["is_headline_comparable"].fillna(False).astype(bool)
                )

            alfin_ctx_cols = [
                c
                for c in (
                    "alfin_code89_general_gov_usd",
                    "alfin_total_direct_exp_usd",
                    "alfin_survey_kind",
                    "alfin_has_county_gov",
                    "alfin_unit_scope",
                )
                if c in base.columns
            ]
            if alfin_ctx_cols:
                ctx_sub = base[["Year", "county_fips_2022", *alfin_ctx_cols]].copy()
                has_ctx = (
                    ctx_sub["alfin_total_direct_exp_usd"].notna()
                    if "alfin_total_direct_exp_usd" in ctx_sub.columns
                    else pd.Series(True, index=ctx_sub.index)
                )
                base_alfin_context = (
                    ctx_sub.loc[has_ctx]
                    .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
                    .reset_index(drop=True)
                )

            mwv_in_base = base[base["source_system"].isin(MI_WA_VA_SOURCE_SYSTEMS)]
            if not mwv_in_base.empty:
                existing_mwv_pks = set(
                    zip(
                        mwv_in_base["Year"].astype(int),
                        mwv_in_base["county_fips_2022"].astype(str),
                        mwv_in_base["source_system"].astype(str),
                        mwv_in_base["coa_scope_grade"].astype(str),
                        mwv_in_base["spend_basis"].astype(str),
                        strict=True,
                    )
                )
            frames.append(base)

    overlaid_mwv = False
    if has_mwv:
        assert mi_wa_va_rollup_df is not None
        mwv_stage = harmonize_mi_wa_va_coa(mi_wa_va_rollup_df)
        if not mwv_stage.empty:
            if existing_mwv_pks:
                pk_series = [
                    (int(y), str(f), str(s), str(g), str(b))
                    for y, f, s, g, b in zip(
                        mwv_stage["Year"],
                        mwv_stage["county_fips_2022"],
                        mwv_stage["source_system"],
                        mwv_stage["coa_scope_grade"],
                        mwv_stage["spend_basis"],
                        strict=True,
                    )
                ]
                keep_new = [k not in existing_mwv_pks for k in pk_series]
                mwv_stage = mwv_stage.loc[keep_new].copy()
        if not mwv_stage.empty:
            overlaid_mwv = True
            # Carry upstream rollup headline flag only on clean election_only full-authority rows.
            hl_lookup: dict[tuple[int, str, str, str, str], bool] = {}
            if "is_headline_comparable" in mi_wa_va_rollup_df.columns:
                raw_m = mi_wa_va_rollup_df.copy()
                raw_m["Year"] = _to_int64_nullable(raw_m["Year"])
                raw_m["county_fips_2022"] = raw_m["county_fips_2022"].map(_clean_fips5)
                for r in raw_m.itertuples(index=False):
                    if pd.isna(r.Year) or pd.isna(r.county_fips_2022):
                        continue
                    key = (
                        int(r.Year),
                        str(r.county_fips_2022),
                        str(clean_opt_str_scalar(getattr(r, "source_system", None)) or ""),
                        str(
                            clean_opt_str_scalar(getattr(r, "coa_scope_grade", None))
                            or "election_only"
                        ),
                        str(
                            clean_opt_str_scalar(getattr(r, "spend_basis", None))
                            or "actual_expenditure"
                        ),
                    )
                    hl_val = getattr(r, "is_headline_comparable", False)
                    hl_lookup[key] = bool(hl_val) if pd.notna(hl_val) else False

            clean_elig = (
                (mwv_stage["coa_scope_grade"] == "election_only")
                & (mwv_stage["spend_basis"] == "actual_expenditure")
                & (mwv_stage["authority_coverage_tier"].str.lower() != "county_gov_only")
                & mwv_stage["data_quality_flag"].isna()
                & mwv_stage["election_spend_total_usd"].notna()
                & (mwv_stage["election_spend_total_usd"] > 0.0)
            )
            mwv_hl = [
                bool(ok)
                and hl_lookup.get(
                    (int(y), str(f), str(s), str(g), str(b)),
                    True,
                )
                for ok, y, f, s, g, b in zip(
                    clean_elig.tolist(),
                    mwv_stage["Year"],
                    mwv_stage["county_fips_2022"],
                    mwv_stage["source_system"],
                    mwv_stage["coa_scope_grade"],
                    mwv_stage["spend_basis"],
                    strict=True,
                )
            ]
            mwv_stage["is_headline_comparable"] = np.array(mwv_hl, dtype=bool)

            if base_alfin_context is not None and not base_alfin_context.empty:
                mwv_stage = mwv_stage.merge(
                    base_alfin_context, on=["Year", "county_fips_2022"], how="left"
                )
            else:
                mwv_stage["alfin_code89_general_gov_usd"] = np.nan
                mwv_stage["alfin_total_direct_exp_usd"] = np.nan
                mwv_stage["alfin_survey_kind"] = None
                mwv_stage["alfin_has_county_gov"] = pd.Series(
                    pd.NA, index=mwv_stage.index, dtype="boolean"
                )
                mwv_stage["alfin_unit_scope"] = pd.Series(
                    pd.NA, index=mwv_stage.index, dtype="string"
                )

            tier_low_m = (
                mwv_stage["authority_coverage_tier"].astype("string").str.strip().str.lower()
            )
            scope_low_m = (
                mwv_stage["alfin_unit_scope"].astype("string").str.strip().str.lower()
                if "alfin_unit_scope" in mwv_stage.columns
                else pd.Series(pd.NA, index=mwv_stage.index, dtype="string")
            )
            c89_m = _to_float_series(mwv_stage["alfin_code89_general_gov_usd"])
            tot_m = _to_float_series(mwv_stage["alfin_total_direct_exp_usd"]).where(
                lambda s: s > 0.0, np.nan
            )
            share_ok_m = (
                clean_elig
                & (tier_low_m != "county_plus_muni_twp_total").fillna(True)
                & ~(
                    (scope_low_m == "all_local_units_combined").fillna(False)
                    & (tier_low_m == "county_gov_only").fillna(False)
                )
                & c89_m.notna()
                & (c89_m > 0.0)
            )
            raw_share_m = (_to_float_series(mwv_stage["election_spend_total_usd"]) / tot_m).where(
                share_ok_m, np.nan
            )
            mwv_stage["election_share_of_county_budget"] = raw_share_m.where(
                (raw_share_m >= 0.0) & (raw_share_m < 1.0), np.nan
            )
            frames.append(mwv_stage)

    if not frames:
        empty = pd.DataFrame(
            columns=[*COUNTY_ELECTION_BUDGETS_HARMONIZED_ALLOWLIST, "is_admissible_county_budget"]
        )
        empty["is_admissible_county_budget"] = pd.Series(dtype=bool)
        return empty

    combined = pd.concat(frames, ignore_index=True)

    # Re-resolve preferred election_only source when mi_wa_va_rollup_df overlaid or flag missing.
    if overlaid_mwv or "is_preferred_source" not in combined.columns:
        combined = assign_preferred_source(combined)
    else:
        combined["is_preferred_source"] = combined["is_preferred_source"].fillna(False).astype(bool)

    dq_low = combined["data_quality_flag"].map(
        lambda v: v.lower() if isinstance(v, str) and v.strip() else None
    )
    admissible_dq = dq_low.isna() | (~dq_low.isin(_MART6_NON_ADMISSIBLE_DQ_FLAGS))
    st_up = combined["State_Abbr"].astype("string").str.strip().str.upper()
    tier_low = combined["authority_coverage_tier"].astype("string").str.strip().str.lower()
    not_mi_county_only = ~(
        (st_up == "MI").fillna(False) & (tier_low == "county_gov_only").fillna(False)
    )

    # 1. Select preferred election_only rows first (strictly unique on (Year, county_fips_2022)).
    pref_mask = (
        combined["is_preferred_source"].fillna(False).astype(bool)
        & (combined["coa_scope_grade"] == "election_only")
        & admissible_dq
        & not_mi_county_only
    )
    pref = combined.loc[pref_mask].copy()
    if not pref.empty:
        pref["_hl_rank"] = np.where(pref["is_headline_comparable"].fillna(False), 0, 1)
        pref["_basis_rank"] = np.where(pref["spend_basis"] == "actual_expenditure", 0, 1)
        pref["_src_rank"] = pref["source_system"].map(
            lambda s: _MART6_SOURCE_PRIORITY.get(str(s), 99)
        )
        pref = (
            pref.sort_values(
                [
                    "Year",
                    "county_fips_2022",
                    "_hl_rank",
                    "_basis_rank",
                    "_src_rank",
                    "source_system",
                ],
                kind="mergesort",
            )
            .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
            .drop(columns=["_hl_rank", "_basis_rank", "_src_rank"])
        )
        pref["is_admissible_county_budget"] = True

    covered_keys: set[tuple[int, str]] = (
        set(zip(pref["Year"].astype(int), pref["county_fips_2022"].astype(str), strict=True))
        if not pref.empty
        else set()
    )

    # 2. Deterministic solo-source general_admin_proxy fallback ONLY for uncovered keys.
    uncovered = pd.Series(
        [
            (int(y), str(f)) not in covered_keys
            for y, f in zip(combined["Year"], combined["county_fips_2022"], strict=True)
        ],
        index=combined.index,
        dtype=bool,
    )
    proxy_mask = (
        uncovered
        & (combined["coa_scope_grade"] == "general_admin_proxy")
        & combined["data_quality_flag"].isna()
        & not_mi_county_only
        & combined["election_spend_total_usd"].notna()
        & (combined["election_spend_total_usd"] > 0.0)
    )
    fallback = combined.loc[proxy_mask].copy()
    if not fallback.empty:
        fallback["_basis_rank"] = np.where(fallback["spend_basis"] == "actual_expenditure", 0, 1)
        fallback["_src_rank"] = fallback["source_system"].map(
            lambda s: _MART6_SOURCE_PRIORITY.get(str(s), 99)
        )
        fallback = (
            fallback.sort_values(
                ["Year", "county_fips_2022", "_basis_rank", "_src_rank", "source_system"],
                kind="mergesort",
            )
            .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
            .drop(columns=["_basis_rank", "_src_rank"])
        )
        fallback["is_admissible_county_budget"] = False
        fallback["is_preferred_source"] = False
        fallback["is_headline_comparable"] = False
        fallback["election_spend_operating_usd"] = np.nan
        fallback["election_spend_capital_usd"] = np.nan
        fallback["election_share_of_county_budget"] = np.nan
        for c4_col in (
            "cycle4_operating_spend_usd",
            "cycle4_capital_spend_usd",
            "cycle4_operating_spend_per_active_voter",
            "cycle4_operating_spend_per_fed_general_ballot",
            "cycle4_total_spend_per_active_voter",
        ):
            if c4_col in fallback.columns:
                fallback[c4_col] = np.nan

    selected_parts = [p for p in (pref, fallback) if not p.empty]
    if not selected_parts:
        empty = combined.iloc[0:0].copy()
        empty["is_admissible_county_budget"] = pd.Series(dtype=bool)
        return empty

    selected = (
        pd.concat(selected_parts, ignore_index=True)
        .sort_values(["Year", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )

    # Enforce budget-share government-tier & ALFIN unit-scope guard on output.
    sel_tier = selected["authority_coverage_tier"].astype("string").str.strip().str.lower()
    sel_scope = (
        selected["alfin_unit_scope"].astype("string").str.strip().str.lower()
        if "alfin_unit_scope" in selected.columns
        else pd.Series(pd.NA, index=selected.index, dtype="string")
    )
    bad_share = (sel_tier == "county_plus_muni_twp_total").fillna(False) | (
        (sel_scope == "all_local_units_combined").fillna(False)
        & (sel_tier == "county_gov_only").fillna(False)
    )
    if bad_share.any() and "election_share_of_county_budget" in selected.columns:
        selected.loc[bad_share, "election_share_of_county_budget"] = np.nan

    dups = int(selected.duplicated(subset=["Year", "county_fips_2022"]).sum())
    if dups > 0:
        raise ValueError(
            f"select_mart6_budget_rows produced {dups} duplicate (Year, county_fips_2022) keys."
        )
    return selected


def compute_cycle4_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Compute rolling 4-year cycle sums and per-voter / per-ballot metrics per series."""
    out = df.copy()
    if out.empty:
        for col in (
            "cycle4_window_start_year",
            "cycle4_years_observed",
            "cycle4_operating_spend_usd",
            "cycle4_capital_spend_usd",
            "cycle4_total_spend_usd",
            "cycle4_operating_spend_per_active_voter",
            "cycle4_operating_spend_per_fed_general_ballot",
            "cycle4_total_spend_per_active_voter",
            "is_headline_comparable",
        ):
            out[col] = pd.Series(dtype="float64")
        return out

    series_cols = [
        "State_Abbr",
        "county_fips_2022",
        "source_system",
        "coa_scope_grade",
        "spend_basis",
    ]
    if "authority_coverage_tier" in out.columns:
        series_cols.append("authority_coverage_tier")
    out = out.sort_values([*series_cols, "Year"]).reset_index(drop=True)
    if "data_quality_flag" not in out.columns:
        out["data_quality_flag"] = None
    if "eavs_denominator_anomaly_flag" not in out.columns:
        out["eavs_denominator_anomaly_flag"] = False

    n = len(out)
    win_start = np.empty(n, dtype="int64")
    yrs_obs = np.empty(n, dtype="int64")
    c4_op = np.full(n, np.nan, dtype="float64")
    c4_cap = np.full(n, np.nan, dtype="float64")
    c4_tot = np.full(n, np.nan, dtype="float64")

    for _key, grp in out.groupby(series_cols, sort=False):
        coa_grade = str(grp["coa_scope_grade"].iloc[0])
        tot_map: dict[int, float] = {}
        op_map: dict[int, float] = {}
        cap_map: dict[int, float] = {}

        for row in grp.itertuples(index=False):
            # Exclude quarantined outliers, partial MI panels, and audit non-filers from 4-yr sums.
            dq_row = clean_opt_str_scalar(getattr(row, "data_quality_flag", None))
            if dq_row in _CYCLE4_EXCLUDED_DQ_FLAGS:
                continue
            yr = int(row.Year)
            tot_v = row.election_spend_total_usd
            op_v = row.election_spend_operating_usd
            cap_v = row.election_spend_capital_usd
            # Require strictly positive reported spend so $0 reporting omissions (e.g., Fresno
            # CA SCO $0) do not masquerade as observed spending years in 4-year smoothing.
            if pd.notna(tot_v) and float(tot_v) > 0.0:
                tot_map[yr] = float(tot_v)
            if coa_grade == "election_only" and pd.notna(op_v) and float(op_v) > 0.0:
                op_map[yr] = float(op_v)
            if coa_grade == "election_only" and pd.notna(cap_v) and float(cap_v) >= 0.0:
                cap_map[yr] = float(cap_v)

        for idx, yr_raw, dq_val in zip(
            grp.index, grp["Year"], grp["data_quality_flag"], strict=True
        ):
            yr = int(yr_raw)
            win = range(yr - 3, yr + 1)
            win_start[idx] = yr - 3
            if clean_opt_str_scalar(dq_val) in _CYCLE4_EXCLUDED_DQ_FLAGS:
                yrs_obs[idx] = 0
                continue

            t_vals = [tot_map[yy] for yy in win if yy in tot_map]
            yrs_obs[idx] = len(t_vals)
            if len(t_vals) == 4:
                c4_tot[idx] = float(sum(t_vals))

            if coa_grade == "election_only":
                o_vals = [op_map[yy] for yy in win if yy in op_map]
                if len(o_vals) == 4:
                    c4_op[idx] = float(sum(o_vals))
                    # Capital 4-year sum requires all 4 years observed in split_op_cap.
                    k_vals = [cap_map[yy] for yy in win if yy in cap_map]
                    if len(k_vals) == 4:
                        c4_cap[idx] = float(sum(k_vals))

    out["cycle4_window_start_year"] = pd.Series(win_start, dtype="Int64")
    out["cycle4_years_observed"] = pd.Series(yrs_obs, dtype="Int64")
    out["cycle4_operating_spend_usd"] = c4_op
    out["cycle4_capital_spend_usd"] = c4_cap
    out["cycle4_total_spend_usd"] = c4_tot

    actv = _to_float_series(out["eavs_active_voters"]).where(lambda s: s > 0.0, np.nan)
    ballots4 = _to_float_series(out["eavs_fed_general_ballots_4yr"]).where(
        lambda s: s > 0.0, np.nan
    )
    not_proxy = out["coa_scope_grade"] != "general_admin_proxy"
    not_quarantined = out["data_quality_flag"].isna()

    out["cycle4_operating_spend_per_active_voter"] = (
        (out["cycle4_operating_spend_usd"] / 4.0) / actv
    ).where(not_quarantined, np.nan)
    out["cycle4_operating_spend_per_fed_general_ballot"] = (
        out["cycle4_operating_spend_usd"] / ballots4
    ).where(not_quarantined, np.nan)
    out["cycle4_total_spend_per_active_voter"] = (
        (out["cycle4_total_spend_usd"] / 4.0) / actv
    ).where(not_proxy & not_quarantined, np.nan)

    is_pref = (
        out["is_preferred_source"].fillna(False).astype(bool)
        if "is_preferred_source" in out.columns
        else pd.Series(True, index=out.index, dtype=bool)
    )
    eavs_anom = out["eavs_denominator_anomaly_flag"].fillna(False).astype(bool)
    out["is_headline_comparable"] = (
        is_pref
        & (out["coa_scope_grade"] == "election_only")
        & (out["spend_basis"] == "actual_expenditure")
        & (out["cycle4_years_observed"] == 4)
        & out["cycle4_total_spend_usd"].notna()
        & (out["cycle4_total_spend_usd"] > 0.0)
        & out["cycle4_total_spend_per_active_voter"].notna()
        & not_quarantined
        & (~eavs_anom)
    )
    return out


def build_county_election_budgets_harmonized(
    *,
    mohr_general_df: pd.DataFrame | None = None,
    mohr_opcap_df: pd.DataFrame | None = None,
    ca_sco_df: pd.DataFrame | None = None,
    state_comptrollers_df: pd.DataFrame | None = None,
    mi_wa_va_rollup_df: pd.DataFrame | None = None,
    mi_wa_va_actuals_df: pd.DataFrame | None = None,
    existing_budgets_df: pd.DataFrame | None = None,
    alfin_units_df: pd.DataFrame | None = None,
    eavs_county_df: pd.DataFrame | None = None,
    dim_county_2022_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Assemble and validate ``county_election_budgets_harmonized`` end-to-end."""
    valid_fips: set[str] | None = None
    county_name_map: dict[str, str] = {}
    if dim_county_2022_df is not None and not dim_county_2022_df.empty:
        valid_fips = set(dim_county_2022_df["county_fips_2022"].map(_clean_fips5).dropna().tolist())
        if "county_name" in dim_county_2022_df.columns:
            for row in dim_county_2022_df.itertuples(index=False):
                f22 = _clean_fips5(getattr(row, "county_fips_2022", None))
                cname = clean_opt_str_scalar(getattr(row, "county_name", None))
                if f22 and cname:
                    county_name_map[f22] = cname

    stages: list[pd.DataFrame] = []
    if existing_budgets_df is not None and not existing_budgets_df.empty:
        stages.append(_extract_existing_budgets_stage(existing_budgets_df))
    if mohr_general_df is not None and not mohr_general_df.empty:
        stages.append(harmonize_mohr_general(mohr_general_df, valid_county_fips=valid_fips))
    if mohr_opcap_df is not None and not mohr_opcap_df.empty:
        stages.append(harmonize_mohr_mit_opcap(mohr_opcap_df, valid_county_fips=valid_fips))
    if ca_sco_df is not None and not ca_sco_df.empty:
        stages.append(harmonize_ca_sco(ca_sco_df))
    if state_comptrollers_df is not None and not state_comptrollers_df.empty:
        stages.append(harmonize_state_comptrollers(state_comptrollers_df))

    eff_mi_wa_va = mi_wa_va_rollup_df
    if (
        (eff_mi_wa_va is None or eff_mi_wa_va.empty)
        and mi_wa_va_actuals_df is not None
        and not mi_wa_va_actuals_df.empty
    ):
        eff_mi_wa_va = build_mi_wa_va_county_rollup(mi_wa_va_actuals_df)
    if eff_mi_wa_va is not None and not eff_mi_wa_va.empty:
        stages.append(harmonize_mi_wa_va_coa(eff_mi_wa_va, valid_county_fips=valid_fips))

    non_empty = [s for s in stages if not s.empty]
    if non_empty:
        combined = pd.concat(non_empty, ignore_index=True)
    else:
        combined = _empty_harmonized_stage_frame()

    if valid_fips is not None and not combined.empty:
        orphans = sorted(set(combined["county_fips_2022"].dropna().tolist()) - valid_fips)
        if orphans:
            raise ValueError(
                f"Harmonized budgets contain county_fips_2022 outside dim_county_2022: "
                f"{orphans[:10]}"
            )

    # Canonicalize county_name from dim_county_2022 where available.
    if county_name_map and not combined.empty:
        mapped_names = combined["county_fips_2022"].map(county_name_map)
        combined["county_name"] = mapped_names.where(mapped_names.notna(), combined["county_name"])

    # Propagate NJ clerk_elections_bundled scope grades before 4-year cycle smoothing,
    # flag NYC 36061 & >10x cross-source transcription outliers, and select canonical sources.
    combined = propagate_bundled_coa_grades(combined)
    combined = flag_data_quality_outliers(combined)
    combined = assign_preferred_source(combined)

    # Enforce strict COA scope & cost_class invariants before denominator joins.
    if not combined.empty:
        non_elec = combined["coa_scope_grade"] != "election_only"
        combined.loc[non_elec, "election_spend_operating_usd"] = np.nan
        combined.loc[non_elec, "election_spend_capital_usd"] = np.nan
        unsplit = combined["cost_class"] == "unsplit"
        combined.loc[unsplit, "election_spend_operating_usd"] = np.nan
        combined.loc[unsplit, "election_spend_capital_usd"] = np.nan
        op_only = combined["cost_class"] == "operating"
        combined.loc[op_only, "election_spend_capital_usd"] = np.nan
        cap_only = combined["cost_class"] == "capital"
        combined.loc[cap_only, "election_spend_operating_usd"] = np.nan

    # Attach ALFIN fiscal-capacity context denominator strictly on exact (Year, county_fips_2022).
    if alfin_units_df is not None and not alfin_units_df.empty and not combined.empty:
        alfin_denom = prepare_alfin_county_denominator(alfin_units_df)
        combined = combined.merge(alfin_denom, on=["Year", "county_fips_2022"], how="left")
    else:
        combined["alfin_code89_general_gov_usd"] = np.nan
        combined["alfin_total_direct_exp_usd"] = np.nan
        combined["alfin_survey_kind"] = None
        combined["alfin_has_county_gov"] = pd.Series(pd.NA, index=combined.index, dtype="boolean")
        combined["alfin_unit_scope"] = pd.Series(pd.NA, index=combined.index, dtype="string")

    # Compute election_share_of_county_budget ONLY for clean county-government-grain election_only
    # rows with complete non-stub Census ALFIN general-government denominators (Code 89 > 0 AND
    # total direct expenditure > 0); strictly NULL on MI county_plus_muni_twp_total, strictly NULL
    # whenever alfin_unit_scope == 'all_local_units_combined' & authority_coverage_tier ==
    # 'county_gov_only', and guard impossible shares >= 1.0.
    tier_low = (
        combined["authority_coverage_tier"].astype("string").str.strip().str.lower()
        if not combined.empty
        else pd.Series(dtype="string")
    )
    county_gov_tier_ok = (tier_low != "county_plus_muni_twp_total").fillna(True)
    alfin_scope_low = (
        combined["alfin_unit_scope"].astype("string").str.strip().str.lower()
        if not combined.empty
        else pd.Series(dtype="string")
    )
    alfin_scope_mismatch = (alfin_scope_low == "all_local_units_combined").fillna(False) & (
        tier_low == "county_gov_only"
    ).fillna(False)
    alfin_c89 = _to_float_series(combined["alfin_code89_general_gov_usd"])
    alfin_non_stub_ok = alfin_c89.notna() & (alfin_c89 > 0.0)
    elec_only = (
        (combined["coa_scope_grade"] == "election_only")
        & combined["data_quality_flag"].isna()
        & county_gov_tier_ok
        & (~alfin_scope_mismatch)
        & alfin_non_stub_ok
    )
    alfin_tot = _to_float_series(combined["alfin_total_direct_exp_usd"]).where(
        lambda s: s > 0.0, np.nan
    )
    raw_share = (_to_float_series(combined["election_spend_total_usd"]) / alfin_tot).where(
        elec_only, np.nan
    )
    combined["election_share_of_county_budget"] = raw_share.where(
        (raw_share >= 0.0) & (raw_share < 1.0), np.nan
    )

    # Attach EAVS active voters, 4-year federal general ballots, and anomaly flag, then compute 4yr.
    combined = attach_eavs_cycle_denominators(combined, eavs_county_df)
    combined = compute_cycle4_metrics(combined)

    # Validate enums, PK uniqueness, government-tier share guard, and canonical deduplication.
    pk_cols = list(DATASET_SPECS["county_election_budgets_harmonized"].primary_key)
    if not combined.empty:
        for col, valid in (
            ("source_system", VALID_SOURCE_SYSTEMS),
            ("coa_scope_grade", VALID_COA_SCOPE_GRADES),
            ("authority_coverage_tier", VALID_AUTHORITY_COVERAGE_TIERS),
            ("spend_basis", VALID_SPEND_BASES),
            ("cost_class", VALID_COST_CLASSES),
            ("revenue_source", VALID_REVENUE_SOURCES),
            ("alfin_unit_scope", VALID_ALFIN_UNIT_SCOPES),
        ):
            bad = set(combined[col].dropna().unique()) - valid
            if bad:
                raise ValueError(f"Invalid {col} values in harmonized budgets: {sorted(bad)}")
        if combined["authority_coverage_tier"].isna().any():
            raise ValueError("Null authority_coverage_tier values detected in harmonized budgets.")
        mi_full_mask = (
            combined["authority_coverage_tier"].astype("string").str.strip().str.lower()
            == "county_plus_muni_twp_total"
        ).fillna(False)
        if (
            mi_full_mask.any()
            and combined.loc[mi_full_mask, "election_share_of_county_budget"].notna().any()
        ):
            raise ValueError(
                "Government-tier mismatch: election_share_of_county_budget must be NULL "
                "on county_plus_muni_twp_total rows."
            )
        scope_tier_mismatch = (
            combined["alfin_unit_scope"].astype("string").str.strip().str.lower()
            == "all_local_units_combined"
        ).fillna(False) & (
            combined["authority_coverage_tier"].astype("string").str.strip().str.lower()
            == "county_gov_only"
        ).fillna(False)
        if (
            scope_tier_mismatch.any()
            and combined.loc[scope_tier_mismatch, "election_share_of_county_budget"].notna().any()
        ):
            raise ValueError(
                "ALFIN unit-scope mismatch: election_share_of_county_budget must be NULL "
                "when alfin_unit_scope=='all_local_units_combined' and "
                "authority_coverage_tier=='county_gov_only'."
            )
        if combined[pk_cols].isna().any().any():
            raise ValueError(f"Null primary key values detected in {pk_cols}.")
        dups = int(combined.duplicated(subset=pk_cols).sum())
        if dups > 0:
            raise ValueError(f"Duplicate primary keys ({dups} rows) in harmonized budgets.")
        pref_dups = int(
            combined.loc[combined["is_preferred_source"]]
            .duplicated(subset=["county_fips_2022", "Year"])
            .sum()
        )
        if pref_dups > 0:
            raise ValueError(
                f"Duplicate (county_fips_2022, Year) keys ({pref_dups}) in is_preferred_source."
            )
        hl_dups = int(
            combined.loc[combined["is_headline_comparable"]]
            .duplicated(subset=["county_fips_2022", "Year"])
            .sum()
        )
        if hl_dups > 0:
            raise ValueError(
                f"Duplicate (county_fips_2022, Year) keys ({hl_dups}) in is_headline_comparable."
            )

    projected = project_allowlist_columns(
        combined, COUNTY_ELECTION_BUDGETS_HARMONIZED_ALLOWLIST, strict=True
    )
    projected = projected.sort_values(pk_cols).reset_index(drop=True)
    typed = apply_arrow_schema(projected, COUNTY_ELECTION_BUDGETS_HARMONIZED_SCHEMA)
    assert_entity_grain_pii_clean(
        typed, entity_grain=ENTITY_GRAIN, context="county_election_budgets_harmonized"
    )
    return typed


def classify_vendor_product_category(
    *,
    contract_description: str | None,
    department: str | None = None,
    fund_category: str | None = None,
    vendor_canonical: str | None = None,
    item_description: str | None = None,
) -> str:
    """Deterministically classify a vendor checkbook row into a controlled product_category."""
    text = " ".join(
        p
        for p in (contract_description, item_description, fund_category, department)
        if p and str(p).strip()
    )
    if _EPB_RE.search(text):
        return "epb"
    if _BALLOT_TRACK_RE.search(text):
        return "ballot_tracking"
    if _VOTER_REG_RE.search(text):
        return "voter_reg_db"
    if _MAIL_PRINT_SORT_RE.search(text):
        return "mail_printing_sorting"
    if _MAINT_LIC_RE.search(text):
        return "maintenance_licensing"
    if _VOTING_SYS_RE.search(text):
        return "voting_system"
    if vendor_canonical == "KNOWINK":
        return "epb"
    return "unclassified"


def _compute_contract_term_years(start_dt: str | None, end_dt: str | None) -> float:
    """Compute inclusive contract term duration in years when start/end span >= 30 days."""
    if not start_dt or not end_dt:
        return float("nan")
    m0 = _ISO_DATE_ONLY_RE.match(start_dt.strip())
    m1 = _ISO_DATE_ONLY_RE.match(end_dt.strip())
    if not m0 or not m1:
        return float("nan")
    try:
        d0 = date(int(m0.group(1)), int(m0.group(2)), int(m0.group(3)))
        d1 = date(int(m1.group(1)), int(m1.group(2)), int(m1.group(3)))
    except ValueError:
        return float("nan")
    days = (d1 - d0).days
    if days < 30:
        return float("nan")
    return round((days + 1) / 365.25, 4)


def _build_eavs_registered_voter_lookup(
    eavs_county_df: pd.DataFrame | None,
    eavs_jurisdiction_df: pd.DataFrame | None,
) -> tuple[
    dict[tuple[int, str], float],
    list[int],
    dict[tuple[int, str], float],
    list[int],
]:
    """Build nearest-EAVS-year county and 10-digit jurisdiction registered-voter lookups."""
    reg_lookup: dict[tuple[int, str], float] = {}
    ev_years: list[int] = []
    if eavs_county_df is not None and not eavs_county_df.empty:
        ev = eavs_county_df.copy()
        ev["Year"] = _to_int64_nullable(ev["Year"])
        ev = ev[ev["Year"].notna() & ev["county_fips_2022"].notna()]
        ev_years = sorted(int(y) for y in ev["Year"].dropna().unique())
        for row in ev.itertuples(index=False):
            reg_tot = getattr(row, "eavs_registered_voters", np.nan)
            reg_actv = getattr(row, "eavs_active_voters", np.nan)
            val = reg_tot if pd.notna(reg_tot) and float(reg_tot) > 0.0 else reg_actv
            if pd.notna(val) and float(val) > 0.0:
                reg_lookup[(int(row.Year), str(row.county_fips_2022))] = float(val)

    jur_reg_lookup: dict[tuple[int, str], float] = {}
    jur_years: list[int] = []
    if eavs_jurisdiction_df is not None and not eavs_jurisdiction_df.empty:
        jev = eavs_jurisdiction_df.copy()
        jev["Year"] = _to_int64_nullable(jev["Year"])
        jev = jev[jev["Year"].notna() & jev["FIPSCode"].notna()]
        jur_years = sorted(int(y) for y in jev["Year"].dropna().unique())
        for row in jev.itertuples(index=False):
            reg_tot = getattr(row, "eavs_registered_voters", np.nan)
            reg_actv = getattr(row, "eavs_active_voters", np.nan)
            val = reg_tot if pd.notna(reg_tot) and float(reg_tot) > 0.0 else reg_actv
            if pd.notna(val) and float(val) > 0.0:
                jur_reg_lookup[(int(row.Year), str(row.FIPSCode))] = float(val)

    return reg_lookup, ev_years, jur_reg_lookup, jur_years


def _lookup_portal_registered_voters(
    yr: int | None,
    fips22: str | None,
    portal: str,
    *,
    reg_lookup: dict[tuple[int, str], float],
    ev_years: list[int],
    jur_reg_lookup: dict[tuple[int, str], float],
    jur_years: list[int],
) -> float:
    """Resolve nearest-EAVS-year registered voters using 10-digit jurisdiction overrides first."""
    if yr is None or fips22 is None:
        return float("nan")
    target = yr if yr % 2 == 0 else yr - 1
    override_fips10 = PORTAL_EAVS_FIPSCODE_OVERRIDES.get(portal)
    if override_fips10 is not None:
        if not jur_years:
            return float("nan")
        j_candidates = sorted(jur_years, key=lambda y: (abs(y - target), -y))
        j_best = j_candidates[0]
        if abs(j_best - yr) > 4:
            return float("nan")
        j_val = jur_reg_lookup.get((j_best, override_fips10))
        return float(j_val) if j_val is not None else float("nan")
    if not ev_years:
        return float("nan")
    candidates = sorted(ev_years, key=lambda y: (abs(y - target), -y))
    best = candidates[0]
    if abs(best - yr) > 4:
        return float("nan")
    return reg_lookup.get((best, fips22), float("nan"))


def build_unified_vendor_checkbooks(
    checkbooks_v1_df: pd.DataFrame | None = None,
    *,
    checkbooks_v2_df: pd.DataFrame | None = None,
    eavs_county_df: pd.DataFrame | None = None,
    eavs_jurisdiction_df: pd.DataFrame | None = None,
    dim_county_2022_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Unify v1 + v2 vendor checkbooks with pricing benchmarks into ONE canonical table.

    Deduplicates overlapping Cook County contracts (preferring v2 ``cook_il_contracts_qh8j_6k63``
    over v1 ``cook_socrata_qh8j_6k63`` to preserve fixed years and richer metadata), preserves
    v2 line-item pricing (``unit_quantity``, ``unit_rate_usd``) and ``LHS_ASSOCIATES``, applies
    exact 10-digit EAVS jurisdiction voter overrides for Suburban Cook (``1703100000``) and
    Chicago BoEC (``1714000000``), keeps ``record_uid`` as unique primary key, and enforces strict
    ``cash_disbursement`` vs ``contract_ceiling_award`` accounting separation.
    """
    frames: list[pd.DataFrame] = []
    has_v2_cook = False
    if checkbooks_v2_df is not None and not checkbooks_v2_df.empty:
        v2_clean = checkbooks_v2_df.copy()
        if "source_portal" in v2_clean.columns:
            has_v2_cook = bool((v2_clean["source_portal"] == COOK_V2_PORTAL_ID).any())
        frames.append(v2_clean)
    if checkbooks_v1_df is not None and not checkbooks_v1_df.empty:
        v1_clean = checkbooks_v1_df.copy()
        if has_v2_cook and "source_portal" in v1_clean.columns:
            v1_clean = v1_clean.loc[v1_clean["source_portal"] != COOK_V1_PORTAL_ID].copy()
        if not v1_clean.empty:
            frames.append(v1_clean)

    if not frames:
        empty = pd.DataFrame(columns=list(ELECTION_VENDOR_CHECKBOOKS_ALLOWLIST))
        return apply_arrow_schema(empty, ELECTION_VENDOR_CHECKBOOKS_SCHEMA)

    merged_input = pd.concat(frames, ignore_index=True)

    valid_fips: set[str] | None = None
    if dim_county_2022_df is not None and not dim_county_2022_df.empty:
        valid_fips = set(dim_county_2022_df["county_fips_2022"].map(_clean_fips5).dropna().tolist())

    reg_lookup, ev_years, jur_reg_lookup, jur_years = _build_eavs_registered_voter_lookup(
        eavs_county_df, eavs_jurisdiction_df
    )

    rows: list[dict[str, Any]] = []
    for row in merged_input.itertuples(index=False):
        raw_basis = clean_opt_str_scalar(getattr(row, "award_or_paid_basis", None))
        if raw_basis is None:
            raw_basis = clean_opt_str_scalar(getattr(row, "usd_basis", None))
        if raw_basis is None or raw_basis not in _UNIFIED_CHECKBOOK_BASIS_MAP:
            raise ValueError(f"Unsupported award_or_paid_basis in checkbooks: {raw_basis!r}")
        basis = _UNIFIED_CHECKBOOK_BASIS_MAP[raw_basis]

        vendor_raw = clean_opt_str_scalar(getattr(row, "vendor_raw", None))
        if vendor_raw is not None and is_false_positive_vendor(vendor_raw):
            raise ValueError(f"False-positive non-election vendor leaked: {vendor_raw!r}")

        vendor_canonical = clean_opt_str_scalar(getattr(row, "vendor_canonical", None))
        if vendor_canonical is not None:
            vendor_canonical = _VENDOR_CANONICAL_ALIASES.get(vendor_canonical, vendor_canonical)
        if vendor_canonical is None or vendor_canonical not in VALID_VENDOR_CANONICAL:
            raise ValueError(
                f"Invalid or missing vendor_canonical in checkbooks: {vendor_canonical!r} "
                f"(vendor_raw={vendor_raw!r})."
            )

        vendor_lineage = clean_opt_str_scalar(getattr(row, "vendor_parent_lineage", None))
        if vendor_lineage is None:
            vendor_lineage = VENDOR_CANONICAL_TO_LINEAGE.get(
                vendor_canonical, "Other Election Vendor"
            )

        raw_rebrand = getattr(row, "rebrand_post_oct2025_flag", None)
        if raw_rebrand is not None and not pd.isna(raw_rebrand):
            rebrand_flag = bool(raw_rebrand)
        else:
            rebrand_flag = bool(vendor_raw and _LIBERTY_VOTE_RE.search(vendor_raw))

        portal = clean_opt_str_scalar(getattr(row, "source_portal", None))
        jfips = clean_opt_str_scalar(getattr(row, "jurisdiction_fips", None))
        state = clean_opt_str_scalar(getattr(row, "State_Abbr", None))
        if not portal or not jfips or not state:
            raise ValueError(
                f"Checkbook row missing required keys (portal={portal!r}, jfips={jfips!r}, "
                f"state={state!r})."
            )

        is_nyc = jfips == NYC_MULTI_COUNTY_FIPS
        fips22 = None if is_nyc else _clean_fips5(getattr(row, "county_fips_2022", None))
        if fips22 is not None and valid_fips is not None and fips22 not in valid_fips:
            raise ValueError(
                f"Vendor checkbook county_fips_2022={fips22!r} not in dim_county_2022."
            )
        is_multi = is_nyc or (fips22 is None)
        multi_note = (
            NYC_MULTI_COUNTY_NOTE if is_nyc else (STATEWIDE_MULTI_COUNTY_NOTE if is_multi else None)
        )

        jscope = clean_opt_str_scalar(getattr(row, "jurisdiction_scope", None))
        if jscope is None:
            jscope = V1_PORTAL_JURISDICTION_SCOPES.get(portal, portal)

        fy_raw = getattr(row, "fiscal_year", None)
        yr_raw = getattr(row, "Year", fy_raw)
        fy = int(fy_raw) if pd.notna(fy_raw) else None
        yr = int(yr_raw) if pd.notna(yr_raw) else fy

        contract_id = clean_opt_str_scalar(getattr(row, "contract_id", None))
        short_contract = clean_opt_str_scalar(getattr(row, "short_contract_number", None))
        voucher_id = clean_opt_str_scalar(getattr(row, "voucher_or_notice_id", None))
        dept = clean_opt_str_scalar(getattr(row, "department", None))
        fund = clean_opt_str_scalar(getattr(row, "fund_category", None))
        desc = clean_opt_str_scalar(getattr(row, "contract_description", None))
        item_desc = clean_opt_str_scalar(getattr(row, "item_description", None))
        uom = clean_opt_str_scalar(getattr(row, "unit_of_measure", None))

        amt_raw = getattr(row, "award_or_paid_usd", np.nan)
        if pd.isna(amt_raw):
            amt_raw = getattr(row, "vendor_contract_usd", np.nan)
        amt = float(amt_raw) if pd.notna(amt_raw) else float("nan")
        if pd.isna(amt):
            raise ValueError(f"Checkbook row missing award_or_paid_usd (portal={portal!r}).")

        uqty_raw = getattr(row, "unit_quantity", np.nan)
        unit_qty = float(uqty_raw) if pd.notna(uqty_raw) else float("nan")
        urate_raw = getattr(row, "unit_rate_usd", np.nan)
        unit_rate = float(urate_raw) if pd.notna(urate_raw) else float("nan")
        lcnt_raw = getattr(row, "line_count", None)
        line_cnt = int(lcnt_raw) if (lcnt_raw is not None and pd.notna(lcnt_raw)) else 1

        start_dt = clean_opt_str_scalar(getattr(row, "start_date", None)) or clean_opt_str_scalar(
            getattr(row, "contract_start_date", None)
        )
        end_dt = clean_opt_str_scalar(getattr(row, "end_date", None)) or clean_opt_str_scalar(
            getattr(row, "contract_end_date", None)
        )
        src_url = clean_opt_str_scalar(getattr(row, "source_url", None))

        record_uid = clean_opt_str_scalar(getattr(row, "record_uid", None))
        if record_uid is None:
            norm_amt = 0.0 if amt == 0.0 else round(amt, 6)
            norm_uqty = (
                None if pd.isna(unit_qty) else (0.0 if unit_qty == 0.0 else round(unit_qty, 6))
            )
            norm_urate = (
                None if pd.isna(unit_rate) else (0.0 if unit_rate == 0.0 else round(unit_rate, 6))
            )
            sig = json.dumps(
                [
                    portal,
                    jfips,
                    yr,
                    fy,
                    contract_id or "",
                    short_contract or "",
                    voucher_id or "",
                    basis,
                    vendor_raw or vendor_canonical,
                    f"{norm_amt:.6f}",
                    dept or "",
                    fund or "",
                    desc or "",
                    item_desc or "",
                    uom or "",
                    "" if norm_uqty is None else f"{norm_uqty:.6f}",
                    "" if norm_urate is None else f"{norm_urate:.6f}",
                    start_dt or "",
                    end_dt or "",
                    line_cnt,
                ],
                separators=(",", ":"),
                ensure_ascii=True,
            )
            record_uid = sha256(sig.encode("utf-8")).hexdigest()

        prod_cat = classify_vendor_product_category(
            contract_description=desc,
            department=dept,
            fund_category=fund,
            vendor_canonical=vendor_canonical,
            item_description=item_desc,
        )

        reg_voters = (
            float("nan")
            if is_multi
            else _lookup_portal_registered_voters(
                yr,
                fips22,
                portal,
                reg_lookup=reg_lookup,
                ev_years=ev_years,
                jur_reg_lookup=jur_reg_lookup,
                jur_years=jur_years,
            )
        )
        usd_per_voter = (
            amt / reg_voters
            if (
                not is_multi
                and pd.notna(amt)
                and amt >= 0.0
                and pd.notna(reg_voters)
                and reg_voters > 0.0
            )
            else float("nan")
        )
        term_yrs = (
            _compute_contract_term_years(start_dt, end_dt)
            if basis == "contract_ceiling_award"
            else float("nan")
        )
        if is_multi or pd.isna(usd_per_voter):
            ann_usd_per_voter = float("nan")
        elif basis == "cash_disbursement":
            ann_usd_per_voter = usd_per_voter
        elif pd.notna(term_yrs) and term_yrs > 0.0:
            ann_usd_per_voter = usd_per_voter / term_yrs
        else:
            ann_usd_per_voter = float("nan")

        rows.append(
            {
                "record_uid": record_uid,
                "Year": yr,
                "fiscal_year": fy,
                "State_Abbr": state,
                "jurisdiction_fips": jfips,
                "county_fips_2022": fips22,
                "jurisdiction_name": clean_opt_str_scalar(getattr(row, "jurisdiction_name", None)),
                "jurisdiction_scope": jscope,
                "source_portal": portal,
                "department": dept,
                "fund_category": fund,
                "vendor_canonical": vendor_canonical,
                "vendor_parent_lineage": vendor_lineage,
                "rebrand_post_oct2025_flag": rebrand_flag,
                "vendor_raw": vendor_raw,
                "product_category": prod_cat,
                "contract_id": contract_id,
                "short_contract_number": short_contract,
                "voucher_or_notice_id": voucher_id,
                "award_or_paid_basis": basis,
                "award_or_paid_usd": amt,
                "start_date": start_dt,
                "end_date": end_dt,
                "contract_description": desc,
                "item_description": item_desc,
                "unit_of_measure": uom,
                "unit_quantity": unit_qty,
                "unit_rate_usd": unit_rate,
                "line_count": line_cnt,
                "eavs_registered_voters": reg_voters,
                "vendor_usd_per_registered_voter": usd_per_voter,
                "contract_term_years": term_yrs,
                "annualized_vendor_usd_per_registered_voter": ann_usd_per_voter,
                "is_multi_county_jurisdiction": is_multi,
                "multi_county_note": multi_note,
                "source_url": src_url,
            }
        )

    out = pd.DataFrame(rows)
    pk_cols = list(DATASET_SPECS["election_vendor_checkbooks"].primary_key)
    if out[pk_cols].isna().any().any():
        raise ValueError(f"Null primary key detected in unified vendor checkbooks ({pk_cols}).")
    dups = int(out.duplicated(subset=pk_cols).sum())
    if dups > 0:
        raise ValueError(f"Duplicate primary keys ({dups} rows) in unified vendor checkbooks.")
    bad_bases = set(out["award_or_paid_basis"].dropna().unique()) - VALID_AWARD_OR_PAID_BASES
    if bad_bases:
        raise ValueError(f"Invalid award_or_paid_basis values: {sorted(bad_bases)}")
    bad_vendors = set(out["vendor_canonical"].dropna().unique()) - VALID_VENDOR_CANONICAL
    if bad_vendors:
        raise ValueError(f"Invalid vendor_canonical values: {sorted(bad_vendors)}")

    projected = project_allowlist_columns(out, ELECTION_VENDOR_CHECKBOOKS_ALLOWLIST, strict=True)
    projected = projected.sort_values(
        ["source_portal", "fiscal_year", "vendor_canonical", "record_uid"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(projected, ELECTION_VENDOR_CHECKBOOKS_SCHEMA)
    assert_entity_grain_pii_clean(
        typed, entity_grain=ENTITY_GRAIN, context="election_vendor_checkbooks"
    )
    return typed


def build_election_vendor_contracts_pricing(
    checkbooks_df: pd.DataFrame,
    *,
    eavs_county_df: pd.DataFrame | None = None,
    eavs_jurisdiction_df: pd.DataFrame | None = None,
    dim_county_2022_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Legacy L3 ``election_vendor_contracts_pricing`` projection (superseded by unified table)."""
    if checkbooks_df.empty:
        empty = pd.DataFrame(columns=list(ELECTION_VENDOR_CONTRACTS_PRICING_ALLOWLIST))
        return apply_arrow_schema(empty, ELECTION_VENDOR_CONTRACTS_PRICING_SCHEMA)

    valid_fips: set[str] | None = None
    if dim_county_2022_df is not None and not dim_county_2022_df.empty:
        valid_fips = set(dim_county_2022_df["county_fips_2022"].map(_clean_fips5).dropna().tolist())

    reg_lookup, ev_years, jur_reg_lookup, jur_years = _build_eavs_registered_voter_lookup(
        eavs_county_df, eavs_jurisdiction_df
    )

    rows: list[dict[str, Any]] = []
    for row in checkbooks_df.itertuples(index=False):
        raw_basis = clean_opt_str_scalar(getattr(row, "award_or_paid_basis", None))
        if raw_basis is None or raw_basis not in _CHECKBOOK_BASIS_MAP:
            raise ValueError(f"Unsupported award_or_paid_basis in checkbooks: {raw_basis!r}")
        usd_basis = _CHECKBOOK_BASIS_MAP[raw_basis]

        vendor_canonical = clean_opt_str_scalar(getattr(row, "vendor_canonical", None))
        if vendor_canonical is not None:
            vendor_canonical = _VENDOR_CANONICAL_ALIASES.get(vendor_canonical, vendor_canonical)
        if vendor_canonical is None or vendor_canonical not in VALID_VENDOR_CANONICAL:
            raise ValueError(
                f"Invalid or missing vendor_canonical in checkbooks: {vendor_canonical!r}."
            )

        portal = clean_opt_str_scalar(getattr(row, "source_portal", None))
        jfips = clean_opt_str_scalar(getattr(row, "jurisdiction_fips", None))
        state = clean_opt_str_scalar(getattr(row, "State_Abbr", None))
        if not portal or not jfips or not state:
            raise ValueError(
                f"Checkbook row missing required keys (portal={portal!r}, jfips={jfips!r}, "
                f"state={state!r})."
            )

        is_nyc = jfips == NYC_MULTI_COUNTY_FIPS
        fips22 = None if is_nyc else _clean_fips5(getattr(row, "county_fips_2022", None))
        if fips22 is not None and valid_fips is not None and fips22 not in valid_fips:
            raise ValueError(
                f"Vendor checkbook county_fips_2022={fips22!r} not in dim_county_2022."
            )
        is_multi = is_nyc or (fips22 is None)
        multi_note = (
            NYC_MULTI_COUNTY_NOTE if is_nyc else (STATEWIDE_MULTI_COUNTY_NOTE if is_multi else None)
        )

        fy_raw = getattr(row, "fiscal_year", None)
        yr_raw = getattr(row, "Year", fy_raw)
        fy = int(fy_raw) if pd.notna(fy_raw) else None
        yr = int(yr_raw) if pd.notna(yr_raw) else fy

        contract_id = clean_opt_str_scalar(getattr(row, "contract_id", None))
        voucher_id = clean_opt_str_scalar(getattr(row, "voucher_or_notice_id", None))
        eff_contract_id = contract_id or voucher_id or "UNSPECIFIED"

        record_uid = clean_opt_str_scalar(getattr(row, "record_uid", None))
        vendor_raw = clean_opt_str_scalar(getattr(row, "vendor_raw", None))
        dept = clean_opt_str_scalar(getattr(row, "department", None))
        fund = clean_opt_str_scalar(getattr(row, "fund_category", None))
        desc = clean_opt_str_scalar(getattr(row, "contract_description", None))
        item_desc = clean_opt_str_scalar(getattr(row, "item_description", None))
        amt_raw = getattr(row, "award_or_paid_usd", np.nan)
        amt = float(amt_raw) if pd.notna(amt_raw) else float("nan")
        start_dt = clean_opt_str_scalar(getattr(row, "start_date", None))
        end_dt = clean_opt_str_scalar(getattr(row, "end_date", None))
        src_url = clean_opt_str_scalar(getattr(row, "source_url", None))

        uqty_raw = getattr(row, "unit_quantity", np.nan)
        unit_cnt = (
            int(round(float(uqty_raw)))
            if pd.notna(uqty_raw) and float(uqty_raw).is_integer()
            else None
        )
        urate_raw = getattr(row, "unit_rate_usd", np.nan)
        unit_price = float(urate_raw) if pd.notna(urate_raw) else float("nan")

        sig = "|".join(
            [
                record_uid or "",
                portal,
                jfips,
                "" if fy is None else str(fy),
                eff_contract_id,
                voucher_id or "",
                usd_basis,
                vendor_canonical,
                f"{amt:.2f}" if pd.notna(amt) else "",
                desc or "",
            ]
        )
        line_hash = sha256(sig.encode("utf-8")).hexdigest()[:16]

        prod_cat = classify_vendor_product_category(
            contract_description=desc,
            department=dept,
            fund_category=fund,
            vendor_canonical=vendor_canonical,
            item_description=item_desc,
        )

        reg_voters = (
            float("nan")
            if is_multi
            else _lookup_portal_registered_voters(
                yr,
                fips22,
                portal,
                reg_lookup=reg_lookup,
                ev_years=ev_years,
                jur_reg_lookup=jur_reg_lookup,
                jur_years=jur_years,
            )
        )
        usd_per_voter = (
            amt / reg_voters
            if (
                not is_multi
                and pd.notna(amt)
                and amt >= 0.0
                and pd.notna(reg_voters)
                and reg_voters > 0.0
            )
            else float("nan")
        )
        term_yrs = (
            _compute_contract_term_years(start_dt, end_dt)
            if usd_basis == "contract_ceiling_award"
            else float("nan")
        )
        if is_multi or pd.isna(usd_per_voter):
            ann_usd_per_voter = float("nan")
        elif usd_basis == "annual_cash_disbursement":
            ann_usd_per_voter = usd_per_voter
        elif pd.notna(term_yrs) and term_yrs > 0.0:
            ann_usd_per_voter = usd_per_voter / term_yrs
        else:
            ann_usd_per_voter = float("nan")

        rows.append(
            {
                "Year": yr,
                "fiscal_year": fy,
                "State_Abbr": state,
                "county_fips_2022": fips22,
                "jurisdiction_fips": jfips,
                "jurisdiction_name": clean_opt_str_scalar(getattr(row, "jurisdiction_name", None)),
                "source_portal": portal,
                "department": dept,
                "fund_category": fund,
                "vendor_raw": vendor_raw,
                "vendor_canonical": vendor_canonical,
                "product_category": prod_cat,
                "contract_id": eff_contract_id,
                "line_item_hash": line_hash,
                "usd_basis": usd_basis,
                "vendor_contract_usd": amt,
                "contract_start_date": start_dt,
                "contract_end_date": end_dt,
                "unit_count": unit_cnt,
                "unit_price_usd": unit_price,
                "source_url": src_url,
                "eavs_registered_voters": reg_voters,
                "vendor_usd_per_registered_voter": usd_per_voter,
                "is_multi_county_jurisdiction": is_multi,
                "multi_county_note": multi_note,
                "contract_term_years": term_yrs,
                "annualized_vendor_usd_per_registered_voter": ann_usd_per_voter,
            }
        )

    out = pd.DataFrame(rows)
    pk_cols = list(LEGACY_ELECTION_VENDOR_CONTRACTS_PRICING_SPEC.primary_key)
    if out[pk_cols].isna().any().any():
        raise ValueError(f"Null primary key detected in vendor pricing table ({pk_cols}).")
    dups = int(out.duplicated(subset=pk_cols).sum())
    if dups > 0:
        raise ValueError(f"Duplicate primary keys ({dups} rows) in vendor pricing table.")

    projected = project_allowlist_columns(
        out, ELECTION_VENDOR_CONTRACTS_PRICING_ALLOWLIST, strict=True
    )
    projected = projected.sort_values(
        ["source_portal", "jurisdiction_fips", "fiscal_year", "vendor_canonical", "line_item_hash"],
        na_position="last",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(projected, ELECTION_VENDOR_CONTRACTS_PRICING_SCHEMA)
    assert_entity_grain_pii_clean(
        typed, entity_grain=ENTITY_GRAIN, context="election_vendor_contracts_pricing"
    )
    return typed


def build_budget_harmonizer_outputs(
    *,
    output_dir: Path | None = None,
    data_dir: Path | None = None,
    mohr_general_path: Path | None = None,
    mohr_opcap_path: Path | None = None,
    ca_sco_path: Path | None = None,
    state_comptrollers_path: Path | None = None,
    mi_wa_va_rollup_path: Path | None = None,
    mi_wa_va_actuals_path: Path | None = None,
    existing_budgets_path: Path | None = None,
    alfin_units_path: Path | None = None,
    vendor_checkbooks_path: Path | None = None,
    vendor_checkbooks_v2_path: Path | None = None,
    eavs_timeseries_path: Path | None = None,
    eavs_geo_bridge_path: Path | None = None,
    dim_county_2022_path: Path | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> BudgetHarmonizerBuildResult:
    """Build and verify harmonized budgets and unified vendor checkbooks with ODCS contracts."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    out_root = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=min_free_gib)

    def _read_opt(p: Path | None) -> pd.DataFrame | None:
        if p is None:
            return None
        resolved = Path(p)
        if not resolved.is_file():
            raise FileNotFoundError(f"Required input Parquet not found: {resolved.name}")
        return pd.read_parquet(resolved)

    input_hashes: dict[str, str] = {}
    for label, p in (
        ("mohr_general_finance.parquet", mohr_general_path),
        ("mohr_mit_opcap_finance.parquet", mohr_opcap_path),
        ("ca_sco_county_elections_annual.parquet", ca_sco_path),
        ("state_comptroller_elections.parquet", state_comptrollers_path),
        ("mi_wa_va_county_rollup.parquet", mi_wa_va_rollup_path),
        ("mi_wa_va_election_coa_actuals.parquet", mi_wa_va_actuals_path),
        ("existing_county_election_budgets_harmonized.parquet", existing_budgets_path),
        ("alfin_county_units.parquet", alfin_units_path),
        ("election_vendor_checkbooks.parquet", vendor_checkbooks_path),
        ("vendor_checkbooks_expanded_v2.parquet", vendor_checkbooks_v2_path),
        ("timeseries.parquet", eavs_timeseries_path),
        ("eavs_geo_bridge.parquet", eavs_geo_bridge_path),
        ("dim_county_2022.parquet", dim_county_2022_path),
    ):
        if p is not None and Path(p).is_file():
            input_hashes[label] = file_sha256(Path(p))

    eavs_county_df: pd.DataFrame | None = None
    eavs_jurisdiction_df: pd.DataFrame | None = None
    if eavs_timeseries_path is not None and eavs_geo_bridge_path is not None:
        ts_cols = [
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "regist_actv",
            "regist_tot",
            "turnout_tot",
            "turnout_mail",
            "turnout_allmail",
            "mail_count",
        ]
        ts_schema_names = set(pq.ParquetFile(eavs_timeseries_path).schema_arrow.names)
        ts_avail = [c for c in ts_cols if c in ts_schema_names]
        ts_df = pd.read_parquet(eavs_timeseries_path, columns=ts_avail)
        gb_schema_names = set(pq.ParquetFile(eavs_geo_bridge_path).schema_arrow.names)
        gb_cols = [
            c
            for c in ("eavs_row_id", "county_fips_2022", "regist_tot_jump_flag")
            if c in gb_schema_names
        ]
        gb_df = pd.read_parquet(eavs_geo_bridge_path, columns=gb_cols)
        eavs_county_df = build_eavs_county_voter_panel(ts_df, gb_df)
        eavs_jurisdiction_df = build_eavs_jurisdiction_voter_panel(ts_df)

    dim_df = _read_opt(dim_county_2022_path)
    budgets_df = build_county_election_budgets_harmonized(
        mohr_general_df=_read_opt(mohr_general_path),
        mohr_opcap_df=_read_opt(mohr_opcap_path),
        ca_sco_df=_read_opt(ca_sco_path),
        state_comptrollers_df=_read_opt(state_comptrollers_path),
        mi_wa_va_rollup_df=_read_opt(mi_wa_va_rollup_path),
        mi_wa_va_actuals_df=_read_opt(mi_wa_va_actuals_path),
        existing_budgets_df=_read_opt(existing_budgets_path),
        alfin_units_df=_read_opt(alfin_units_path),
        eavs_county_df=eavs_county_df,
        dim_county_2022_df=dim_df,
    )

    vendors_df = build_unified_vendor_checkbooks(
        _read_opt(vendor_checkbooks_path),
        checkbooks_v2_df=_read_opt(vendor_checkbooks_v2_path),
        eavs_county_df=eavs_county_df,
        eavs_jurisdiction_df=eavs_jurisdiction_df,
        dim_county_2022_df=dim_df,
    )

    budget_sources = [
        _SOURCE_SYSTEM_PROVENANCE_URLS[src]
        for src in sorted(str(s) for s in budgets_df["source_system"].dropna().unique().tolist())
        if src in _SOURCE_SYSTEM_PROVENANCE_URLS
    ]
    if (
        budgets_df["alfin_code89_general_gov_usd"].notna().any()
        or budgets_df["alfin_total_direct_exp_usd"].notna().any()
    ):
        budget_sources.append(_ALFIN_PROVENANCE_URL)
    vendor_sources = sorted(
        {
            str(u)
            for u in vendors_df["source_url"].dropna().unique().tolist()
            if str(u).startswith("http")
        }
    )

    vendor_input_keys = {
        "election_vendor_checkbooks.parquet",
        "vendor_checkbooks_expanded_v2.parquet",
    }
    budgets_pq, budgets_rec = write_parquet_with_receipt(
        budgets_df,
        out_root / "county_election_budgets_harmonized.parquet",
        source_urls=budget_sources,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={k: v for k, v in input_hashes.items() if k not in vendor_input_keys},
        extra_meta={"alfin_role": "fiscal_capacity_denominator_only"},
    )
    vendors_pq, vendors_rec = write_parquet_with_receipt(
        vendors_df,
        out_root / "election_vendor_checkbooks.parquet",
        source_urls=vendor_sources,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={
            k: v
            for k, v in input_hashes.items()
            if k
            in {
                "election_vendor_checkbooks.parquet",
                "vendor_checkbooks_expanded_v2.parquet",
                "timeseries.parquet",
                "eavs_geo_bridge.parquet",
                "dim_county_2022.parquet",
            }
        },
        extra_meta={"nyc_multi_county_fips": NYC_MULTI_COUNTY_FIPS},
    )

    verify_parquet_receipt(budgets_pq)
    verify_parquet_receipt(vendors_pq)

    budgets_contract = build_odcs_contract_from_parquet(
        budgets_pq, DATASET_SPECS["county_election_budgets_harmonized"]
    )
    vendors_contract = build_odcs_contract_from_parquet(
        vendors_pq, DATASET_SPECS["election_vendor_checkbooks"]
    )
    assert_odcs_arrow_parity(budgets_pq, budgets_contract)
    assert_odcs_arrow_parity(vendors_pq, vendors_contract)
    assert_concept_type_consistency([budgets_contract, vendors_contract])

    budgets_odcs = write_odcs_contract(
        budgets_contract, out_root / "county_election_budgets_harmonized.odcs.json"
    )
    vendors_odcs = write_odcs_contract(
        vendors_contract, out_root / "election_vendor_checkbooks.odcs.json"
    )

    source_counts = {
        str(k): int(v) for k, v in budgets_df["source_system"].value_counts().sort_index().items()
    }
    coa_counts = {
        str(k): int(v) for k, v in budgets_df["coa_scope_grade"].value_counts().sort_index().items()
    }
    basis_counts = {
        str(k): int(v)
        for k, v in vendors_df["award_or_paid_basis"].value_counts().sort_index().items()
    }

    logger.info(
        f"Built budget harmonizer outputs: budgets={len(budgets_df)} rows, "
        f"vendors={len(vendors_df)} rows -> {out_root.name}"
    )
    return BudgetHarmonizerBuildResult(
        paths=paths,
        budgets_parquet_path=budgets_pq,
        budgets_receipt_path=budgets_rec,
        budgets_odcs_path=budgets_odcs,
        vendors_parquet_path=vendors_pq,
        vendors_receipt_path=vendors_rec,
        vendors_odcs_path=vendors_odcs,
        budgets_row_count=int(len(budgets_df)),
        vendors_row_count=int(len(vendors_df)),
        source_system_counts=source_counts,
        coa_scope_counts=coa_counts,
        vendor_basis_counts=basis_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """CLI entrypoint for building harmonized county budgets and unified vendor checkbooks."""
    parser = argparse.ArgumentParser(
        description=(
            "Build harmonized county election budgets and unified election vendor checkbooks."
        )
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory.")
    parser.add_argument("--mohr-general", type=Path, default=None)
    parser.add_argument("--mohr-opcap", type=Path, default=None)
    parser.add_argument("--ca-sco", type=Path, default=None)
    parser.add_argument("--state-comptrollers", type=Path, default=None)
    parser.add_argument("--mi-wa-va-rollup", type=Path, default=None)
    parser.add_argument("--mi-wa-va-actuals", type=Path, default=None)
    parser.add_argument("--existing-budgets", type=Path, default=None)
    parser.add_argument("--alfin-units", type=Path, default=None)
    parser.add_argument("--vendor-checkbooks", type=Path, default=None)
    parser.add_argument("--vendor-checkbooks-v2", type=Path, default=None)
    parser.add_argument("--eavs-timeseries", type=Path, default=None)
    parser.add_argument("--eavs-geo-bridge", type=Path, default=None)
    parser.add_argument("--dim-county-2022", type=Path, default=None)
    parser.add_argument("--min-free-gib", type=float, default=MIN_FREE_DISK_GIB)
    args = parser.parse_args(argv)
    res = build_budget_harmonizer_outputs(
        output_dir=args.output_dir,
        mohr_general_path=args.mohr_general,
        mohr_opcap_path=args.mohr_opcap,
        ca_sco_path=args.ca_sco,
        state_comptrollers_path=args.state_comptrollers,
        mi_wa_va_rollup_path=args.mi_wa_va_rollup,
        mi_wa_va_actuals_path=args.mi_wa_va_actuals,
        existing_budgets_path=args.existing_budgets,
        alfin_units_path=args.alfin_units,
        vendor_checkbooks_path=args.vendor_checkbooks,
        vendor_checkbooks_v2_path=args.vendor_checkbooks_v2,
        eavs_timeseries_path=args.eavs_timeseries,
        eavs_geo_bridge_path=args.eavs_geo_bridge,
        dim_county_2022_path=args.dim_county_2022,
        min_free_gib=args.min_free_gib,
    )
    print(
        json.dumps(
            {
                "budgets_row_count": res.budgets_row_count,
                "vendors_row_count": res.vendors_row_count,
                "source_system_counts": res.source_system_counts,
                "coa_scope_counts": res.coa_scope_counts,
                "vendor_basis_counts": res.vendor_basis_counts,
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
