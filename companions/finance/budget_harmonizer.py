"""Tier C builder for ``election_vendor_checkbooks.parquet``, one table of payments to vendors.

The county election budgets described in ``DATASET_SPECS`` are built in civictechdc/dad_data.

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

CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/budget_harmonizer"

VALID_AWARD_OR_PAID_BASES: frozenset[str] = frozenset(
    {"cash_disbursement", "contract_ceiling_award"}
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
_LIBERTY_VOTE_RE = re.compile(r"\bLIBERTY\s+VOTE\b", re.IGNORECASE)


_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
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
class VendorCheckbookBuildResult:
    """Outputs and verification receipts emitted by ``build_vendor_checkbook_outputs``."""

    paths: CompanionPaths
    vendors_parquet_path: Path
    vendors_receipt_path: Path
    vendors_odcs_path: Path
    vendors_row_count: int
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


def build_vendor_checkbook_outputs(
    *,
    output_dir: Path | None = None,
    data_dir: Path | None = None,
    vendor_checkbooks_path: Path | None = None,
    vendor_checkbooks_v2_path: Path | None = None,
    eavs_timeseries_path: Path | None = None,
    eavs_geo_bridge_path: Path | None = None,
    dim_county_2022_path: Path | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> VendorCheckbookBuildResult:
    """Build and verify the unified vendor checkbooks with their ODCS contract."""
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
    vendors_df = build_unified_vendor_checkbooks(
        _read_opt(vendor_checkbooks_path),
        checkbooks_v2_df=_read_opt(vendor_checkbooks_v2_path),
        eavs_county_df=eavs_county_df,
        eavs_jurisdiction_df=eavs_jurisdiction_df,
        dim_county_2022_df=dim_df,
    )

    vendor_sources = sorted(
        {
            str(u)
            for u in vendors_df["source_url"].dropna().unique().tolist()
            if str(u).startswith("http")
        }
    )

    vendors_pq, vendors_rec = write_parquet_with_receipt(
        vendors_df,
        out_root / "election_vendor_checkbooks.parquet",
        source_urls=vendor_sources,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=input_hashes,
        extra_meta={"nyc_multi_county_fips": NYC_MULTI_COUNTY_FIPS},
    )

    verify_parquet_receipt(vendors_pq)

    vendors_contract = build_odcs_contract_from_parquet(
        vendors_pq, DATASET_SPECS["election_vendor_checkbooks"]
    )
    assert_odcs_arrow_parity(vendors_pq, vendors_contract)
    assert_concept_type_consistency([vendors_contract])

    vendors_odcs = write_odcs_contract(
        vendors_contract, out_root / "election_vendor_checkbooks.odcs.json"
    )

    basis_counts = {
        str(k): int(v)
        for k, v in vendors_df["award_or_paid_basis"].value_counts().sort_index().items()
    }

    logger.info(f"Built vendor checkbooks: {len(vendors_df)} rows -> {out_root.name}")
    return VendorCheckbookBuildResult(
        paths=paths,
        vendors_parquet_path=vendors_pq,
        vendors_receipt_path=vendors_rec,
        vendors_odcs_path=vendors_odcs,
        vendors_row_count=int(len(vendors_df)),
        vendor_basis_counts=basis_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """CLI entrypoint for building the unified vendor checkbooks."""
    parser = argparse.ArgumentParser(description="Build unified election vendor checkbooks.")
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory.")
    parser.add_argument("--vendor-checkbooks", type=Path, default=None)
    parser.add_argument("--vendor-checkbooks-v2", type=Path, default=None)
    parser.add_argument("--eavs-timeseries", type=Path, default=None)
    parser.add_argument("--eavs-geo-bridge", type=Path, default=None)
    parser.add_argument("--dim-county-2022", type=Path, default=None)
    parser.add_argument("--min-free-gib", type=float, default=MIN_FREE_DISK_GIB)
    args = parser.parse_args(argv)
    res = build_vendor_checkbook_outputs(
        output_dir=args.output_dir,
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
                "vendors_row_count": res.vendors_row_count,
                "vendor_basis_counts": res.vendor_basis_counts,
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
