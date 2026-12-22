"""Tier A v2 connector for 11 expanded Socrata voting-vendor checkbooks and contracts.

Extends ``companions.finance.vendor_checkbooks`` across 11 live-verified SODA 2.1 municipal,
county, and state open-checkbook and procurement endpoints plus Macoupin County IL's U.S.
Alliance for Election Excellence grant line-item ledger:

1. **Cook County IL Awarded Contracts** (``datacatalog.cookcountyil.gov/resource/qh8j-6k63.json``)
   - Tagged ``jurisdiction_scope="cook_county_awarded_contracts"`` and
     ``award_or_paid_basis="contract_ceiling_award"`` (never summed with cash vouchers).
2. **Riverside County CA Registrar of Voters Checkbook**
   (``data.countyofriverside.us/resource/swwh-4ka9.json``)
   - Vendor disbursements scoped strictly to ``department='Registrar Of Voters'`` (FIPS ``06065``)
     filtered on canonical election vendors in ``vendor_name`` with
     ``award_or_paid_basis="cash_disbursement"`` (omitting payroll and non-vendor GL rows).
3. **State of Connecticut Checkbooks** (``data.ct.gov/resource/ajdm-rvz7.json`` +
   ``avfh-2eg7.json``)
   - State-level disbursements (``county_fips_2022=None``), strictly deduplicated across both
     checkbook views on ``(payment_id, invoice_id, invoice_line_number,
     invoice_line_distribution_number)`` to prevent double-counting overlapping FY2021-FY2026
     payments.
4. **State of New Jersey Checkbook** (``data.nj.gov/resource/ubnu-tqu7.json``)
   - State-level disbursements (``county_fips_2022=None``).
5. **City of Chicago Payments** (``data.cityofchicago.org/resource/s4vu-giwb.json``)
   - Tagged ``jurisdiction_scope="chicago_boec"`` and ``jurisdiction_fips="1714000000"`` to stay
     strictly distinct from Suburban Cook County (``1703100000``).
6. **State of Delaware Central Contract Spend** (``data.delaware.gov/resource/75y3-eci7.json``)
   - Preserves contract line-item metadata: ``short_contract_number``, ``item_description``,
     ``unit_of_measure``, ``unit_quantity``, and ``unit_rate_usd``.
7. **Fulton County GA Checkbook** (``data.fultoncountyga.gov/resource/mxhc-krcg.json``)
   - County disbursements (FIPS ``13121``), capturing both Dominion Voting Systems and post-Oct
     2025 Liberty Vote USA Inc disbursements.
8. **Pierce County WA General Ledger**
   (``internal.open.piercecountywa.gov/resource/iwu2-biyj.json``)
   - County disbursements (FIPS ``53053``) using ``ledger_budget_debit_minus``.
9. **City and County of Denver CO Checkbook** (``data.colorado.gov/resource/wnau-xrqi.json``)
   - Consolidated city-county disbursements (FIPS ``08031``).
10. **Macoupin County IL Ledger & Alliance Grant**
    (``data.macoupincountyil.gov/resource/wysn-7qcg.json`` and ``a3et-kwuq.json``)
    - County ledger disbursements (FIPS ``17117``) plus separate
      ``macoupin_alliance_grant_items.parquet`` isolating the ``TOTAL SPENT`` summary row from
      itemized grant purchases.
11. **East Baton Rouge Parish LA Checkbook** (``data.brla.gov/resource/7qhq-wwsg.json``)
    - Parish disbursements (FIPS ``22033``).

Vendor Normalization & PII Guardrails:
- Explicit false-positive exclusion rejects ``XTENEX``, ``ANTENEX``, ``UNISYNC``,
  ``OLD DOMINION``, ``NEW DOMINION``, ``DOMINION ENERGY``, ``JOBPRO``, and ``IMDBPRO`` BEFORE
  canonical vendor matching.
- Captures the October 2025 Dominion Voting Systems -> Liberty Vote USA Inc acquisition by
  mapping both to ``vendor_canonical="DOMINION"`` and
  ``vendor_parent_lineage="Dominion / Liberty Vote"``, setting
  ``rebrand_post_oct2025_flag=True`` on Liberty Vote rows while preserving ``vendor_raw``.
- Only canonical corporate election vendors enter Parquet; zero individual payees, payroll
  lines, staff contacts, or addresses are ever written.
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any, Literal

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    fetch_socrata_paginated,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import blocked_network_transport
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "finance_vendor_checkbooks_v2"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/vendor_checkbooks_v2"

AwardOrPaidBasisV2 = Literal["cash_disbursement", "contract_ceiling_award"]
VALID_AWARD_OR_PAID_BASES_V2: frozenset[str] = frozenset(
    {"cash_disbursement", "contract_ceiling_award"}
)
_LITERAL_NULL_TOKENS: frozenset[str] = frozenset({"nan", "none", "<na>", "null", "nat"})
_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
_DD_MON_YY_RE = re.compile(r"^(\d{1,2})-([A-Za-z]{3})-(\d{2,4})$")

DEFAULT_PAGE_SIZE: int = 5_000
DEFAULT_MAX_PAGES: int = 40
DEFAULT_TIMEOUT_SECONDS: float = 90.0

# Broad SoQL LIKE stems for small/medium portals (narrower prefix queries used on CT's 6M-row
# checkbooks to avoid server timeouts).
SOCRATA_VENDOR_LIKE_STEMS_V2: tuple[str, ...] = (
    "%DOMINION%VOTING%",
    "%LIBERTY%VOTE%",
    "%ELECTION%SYSTEMS%",
    "%ES&S%",
    "%HART%INTERCIVIC%",
    "%CLEAR%BALLOT%",
    "%UNISYN%",
    "%KNOWINK%",
    "%KNOW%INK%",
    "%TENEX%",
    "%RUNBECK%",
    "%DEMTECH%",
    "%BPRO%",
    "%TOTALVOTE%",
    "%LHS%ASSOCIATES%",
)

# Prefix stems for 6M+ row tables (CT ajdm-rvz7 & avfh-2eg7) where leading-% scans time out.
SOCRATA_VENDOR_PREFIX_STEMS_V2: tuple[str, ...] = (
    "DOMINION VOTING%",
    "LIBERTY VOTE%",
    "ELECTION SYSTEMS%",
    "ES&S%",
    "HART INTERCIVIC%",
    "CLEAR BALLOT%",
    "UNISYN%",
    "KNOWINK%",
    "KNOW INK%",
    "TENEX%",
    "RUNBECK%",
    "DEMTECH%",
    "BPRO%",
    "TOTALVOTE%",
    "LHS ASSOCIATES%",
)

# Hard false-positive exclusion regex checked BEFORE any canonical rule.
FALSE_POSITIVE_VENDOR_RE: re.Pattern[str] = re.compile(
    r"\b(?:XTENEX|ANTENEX|UNISYNC|OLD\s+DOMINION|NEW\s+DOMINION|"
    r"DOMINION\s+(?:ENERGY|POWER|GAS|RESOURCES|TEMPS|LOGISTICS|PROPERTY|PROPERTIES|"
    r"MEDICAL|DENTAL|AUTO|MOTOR|HOMES|BANK|TRUST|TEXTILE|PAPER|TRANSPORT|MECHANICAL|"
    r"SECURITY|CONSTRUCTION|ELEVATOR|ENVIRONMENTAL|ELECTRIC|SOLAR|TECH)|"
    r"JOBPRO|IMDBPRO|WEBPRO|RIBPRO|CRIBPROCURE)\b",
    re.IGNORECASE,
)

# Canonical vendor rules: (canonical, parent_lineage, regex, needs_context, is_rebrand).
CANONICAL_VENDOR_RULES_V2: tuple[tuple[str, str, re.Pattern[str], bool, bool], ...] = (
    (
        "DOMINION",
        "Dominion / Liberty Vote",
        re.compile(r"\bLIBERTY\s+VOTE\b", re.IGNORECASE),
        False,
        True,
    ),
    (
        "DOMINION",
        "Dominion / Liberty Vote",
        re.compile(r"\bDOMINION\s+VOTING\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "ES&S",
        "ES&S",
        re.compile(
            r"\bELECTION\s+SYSTEMS\s*(?:&|AND)?\s*SOFTWARE\b|\bES\s*&\s*S\b",
            re.IGNORECASE,
        ),
        False,
        False,
    ),
    (
        "HART_INTERCIVIC",
        "Hart InterCivic",
        re.compile(r"\bHART\s+INTERCIVIC\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "CLEAR_BALLOT",
        "Clear Ballot Group",
        re.compile(r"\bCLEAR\s+BALLOT\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "UNISYN",
        "Unisyn Voting Solutions",
        re.compile(r"\bUNISYN\s+VOTING\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "UNISYN",
        "Unisyn Voting Solutions",
        re.compile(r"\bUNISYN\b", re.IGNORECASE),
        True,
        False,
    ),
    (
        "KNOWINK",
        "KNOWiNK",
        re.compile(r"\bKNOWINK\b|\bKNOW\s+INK\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "TENEX",
        "Tenex Software Solutions",
        re.compile(r"\bTENEX\s+SOFTWARE\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "TENEX",
        "Tenex Software Solutions",
        re.compile(r"\bTENEX\b", re.IGNORECASE),
        True,
        False,
    ),
    (
        "RUNBECK",
        "Runbeck Election Services",
        re.compile(r"\bRUNBECK\s+ELECTION\b|\bRUNBECK\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "DEMTECH",
        "DemTech Voting Solutions",
        re.compile(r"\bDEMTECH\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "BPRO",
        "BPro / TotalVote",
        re.compile(r"\bTOTALVOTE\b|\bBPRO\s*,?\s*INC\b", re.IGNORECASE),
        False,
        False,
    ),
    (
        "BPRO",
        "BPro / TotalVote",
        re.compile(r"\bBPRO\b", re.IGNORECASE),
        True,
        False,
    ),
    (
        "LHS_ASSOCIATES",
        "LHS Associates",
        re.compile(r"\bLHS\s+ASSOCIATES\b", re.IGNORECASE),
        False,
        False,
    ),
)

_ELECTION_CONTEXT_RE = re.compile(
    r"\b(?:ELECTION|ELECTIONS|VOTER|VOTING|BALLOT|REGISTRAR|CLERK|POLLBOOK|TABULAT)\b",
    re.IGNORECASE,
)
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_US_DATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})")


@dataclass(frozen=True)
class SocrataCheckbookPortalV2:
    """Declarative specification for one expanded Socrata checkbook/contract endpoint."""

    portal_id: str
    endpoint_url: str
    vendor_column: str | None
    state_abbr: str
    jurisdiction_fips: str
    county_fips_2022: str | None
    jurisdiction_name: str
    jurisdiction_scope: str
    award_or_paid_basis: AwardOrPaidBasisV2
    query_mode: Literal["vendor_like", "vendor_prefix_like", "riverside_rov_vendor_like"] = (
        "vendor_like"
    )


SOCRATA_PORTALS_V2: tuple[SocrataCheckbookPortalV2, ...] = (
    SocrataCheckbookPortalV2(
        portal_id="cook_il_contracts_qh8j_6k63",
        endpoint_url="https://datacatalog.cookcountyil.gov/resource/qh8j-6k63.json",
        vendor_column="vendor_name",
        state_abbr="IL",
        jurisdiction_fips="1703100000",
        county_fips_2022="17031",
        jurisdiction_name="Cook County (Suburban Clerk)",
        jurisdiction_scope="cook_county_awarded_contracts",
        award_or_paid_basis="contract_ceiling_award",
    ),
    SocrataCheckbookPortalV2(
        portal_id="riverside_ca_rov_swwh_4ka9",
        endpoint_url="https://data.countyofriverside.us/resource/swwh-4ka9.json",
        vendor_column="vendor_name",
        state_abbr="CA",
        jurisdiction_fips="06065",
        county_fips_2022="06065",
        jurisdiction_name="Riverside County",
        jurisdiction_scope="riverside_county_rov_checkbook",
        award_or_paid_basis="cash_disbursement",
        query_mode="riverside_rov_vendor_like",
    ),
    SocrataCheckbookPortalV2(
        portal_id="ct_state_ajdm_rvz7",
        endpoint_url="https://data.ct.gov/resource/ajdm-rvz7.json",
        vendor_column="vendor",
        state_abbr="CT",
        jurisdiction_fips="09",
        county_fips_2022=None,
        jurisdiction_name="State of Connecticut",
        jurisdiction_scope="state_ct_checkbook",
        award_or_paid_basis="cash_disbursement",
        query_mode="vendor_prefix_like",
    ),
    SocrataCheckbookPortalV2(
        portal_id="ct_state_avfh_2eg7",
        endpoint_url="https://data.ct.gov/resource/avfh-2eg7.json",
        vendor_column="vendor",
        state_abbr="CT",
        jurisdiction_fips="09",
        county_fips_2022=None,
        jurisdiction_name="State of Connecticut",
        jurisdiction_scope="state_ct_checkbook",
        award_or_paid_basis="cash_disbursement",
        query_mode="vendor_prefix_like",
    ),
    SocrataCheckbookPortalV2(
        portal_id="nj_state_ubnu_tqu7",
        endpoint_url="https://data.nj.gov/resource/ubnu-tqu7.json",
        vendor_column="vendor_name",
        state_abbr="NJ",
        jurisdiction_fips="34",
        county_fips_2022=None,
        jurisdiction_name="State of New Jersey",
        jurisdiction_scope="state_nj_checkbook",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="chicago_boec_s4vu_giwb",
        endpoint_url="https://data.cityofchicago.org/resource/s4vu-giwb.json",
        vendor_column="vendor_name",
        state_abbr="IL",
        jurisdiction_fips="1714000000",
        county_fips_2022="17031",
        jurisdiction_name="City of Chicago",
        jurisdiction_scope="chicago_boec",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="delaware_state_75y3_eci7",
        endpoint_url="https://data.delaware.gov/resource/75y3-eci7.json",
        vendor_column="vendor_name",
        state_abbr="DE",
        jurisdiction_fips="10",
        county_fips_2022=None,
        jurisdiction_name="State of Delaware",
        jurisdiction_scope="state_de_central_contract_spend",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="fulton_ga_mxhc_krcg",
        endpoint_url="https://data.fultoncountyga.gov/resource/mxhc-krcg.json",
        vendor_column="vendor_legal_name",
        state_abbr="GA",
        jurisdiction_fips="13121",
        county_fips_2022="13121",
        jurisdiction_name="Fulton County",
        jurisdiction_scope="fulton_county_checkbook",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="pierce_wa_iwu2_biyj",
        endpoint_url="https://internal.open.piercecountywa.gov/resource/iwu2-biyj.json",
        vendor_column="payee_for_transaction",
        state_abbr="WA",
        jurisdiction_fips="53053",
        county_fips_2022="53053",
        jurisdiction_name="Pierce County",
        jurisdiction_scope="pierce_county_ledger",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="denver_co_wnau_xrqi",
        endpoint_url="https://data.colorado.gov/resource/wnau-xrqi.json",
        vendor_column="payee",
        state_abbr="CO",
        jurisdiction_fips="08031",
        county_fips_2022="08031",
        jurisdiction_name="City and County of Denver",
        jurisdiction_scope="denver_city_county_checkbook",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="macoupin_il_wysn_7qcg",
        endpoint_url="https://data.macoupincountyil.gov/resource/wysn-7qcg.json",
        vendor_column="vendor",
        state_abbr="IL",
        jurisdiction_fips="17117",
        county_fips_2022="17117",
        jurisdiction_name="Macoupin County",
        jurisdiction_scope="macoupin_county_ledger",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortalV2(
        portal_id="ebr_la_7qhq_wwsg",
        endpoint_url="https://data.brla.gov/resource/7qhq-wwsg.json",
        vendor_column="vendor_name",
        state_abbr="LA",
        jurisdiction_fips="22033",
        county_fips_2022="22033",
        jurisdiction_name="East Baton Rouge Parish",
        jurisdiction_scope="east_baton_rouge_parish_checkbook",
        award_or_paid_basis="cash_disbursement",
    ),
)

MACOUPIN_ALLIANCE_GRANT_URL: str = "https://data.macoupincountyil.gov/resource/a3et-kwuq.json"

PORTALS_V2_BY_ID: dict[str, SocrataCheckbookPortalV2] = {p.portal_id: p for p in SOCRATA_PORTALS_V2}

VENDOR_CHECKBOOKS_V2_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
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
    ("source_url", pa.string()),
)

VENDOR_CHECKBOOKS_V2_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in VENDOR_CHECKBOOKS_V2_SCHEMA
)

MACOUPIN_ALLIANCE_GRANT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("line_uid", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("grant_program", pa.string()),
    ("item_description", pa.string()),
    ("amount_usd", pa.float64()),
    ("is_summary_total", pa.bool_()),
    ("source_url", pa.string()),
)

MACOUPIN_ALLIANCE_GRANT_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in MACOUPIN_ALLIANCE_GRANT_SCHEMA
)

# Deprecated split spec retained for internal v2 harvest validation; unified checkbook
# rows are published via ``companions.finance.budget_harmonizer.DATASET_SPECS`` under
# ``election_vendor_checkbooks``.
LEGACY_VENDOR_CHECKBOOKS_V2_SPEC: DatasetSpec = DatasetSpec(
    dataset_id="finance_vendor_checkbooks_expanded_v2",
    table_name="vendor_checkbooks_expanded_v2",
    tier=CONNECTOR_TIER,
    origin="publisher",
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
                "County foreign key to dim_county_2022 for county/municipal checkbooks "
                "(null for state-level CT, NJ, and DE checkbooks)."
            ),
        ),
    ),
    concept_tags={
        "Year": "calendar-year",
        "award_or_paid_usd": "vendor-contract-usd",
    },
    caveats=(
        "Strictly separates two accounting bases in award_or_paid_basis: "
        "'cash_disbursement' (vendor vouchers paid across 10 state, county, and municipal "
        "checkbooks including Riverside County Registrar of Voters) and "
        "'contract_ceiling_award' (Cook County IL multi-year contract ceilings); NEVER sum "
        "across bases.",
        "City of Chicago (jurisdiction_scope='chicago_boec', jurisdiction_fips='1714000000') "
        "and Suburban Cook County (jurisdiction_scope='cook_county_awarded_contracts', "
        "jurisdiction_fips='1703100000') share county_fips_2022='17031' but administer "
        "disjoint voter rolls and must never be conflated.",
        "State of Connecticut data.ct.gov views ajdm-rvz7 and avfh-2eg7 overlap across "
        "FY2021-FY2026; records are strictly deduplicated by (payment_id, invoice_id, "
        "invoice_line_number, invoice_line_distribution_number) to eliminate duplicate spend.",
        "State of New Jersey ubnu-tqu7 populates end_date from fy_through_date. In FY2026, "
        "NJ published two KNOWINK LLC rows (31-Dec-25 $2,347,500 and 30-Jun-26 $237,750); "
        "because the later period is smaller than the earlier period, they represent additive "
        "sub-period postings rather than cumulative YTD snapshots.",
        "Dominion Voting Systems and post-October-2025 rebrand Liberty Vote USA Inc both "
        "normalize to vendor_canonical='DOMINION' and vendor_parent_lineage='Dominion / "
        "Liberty Vote'. rebrand_post_oct2025_flag=True indicates the upstream ERP vendor-"
        "master string carries the LIBERTY VOTE corporate name (which ERPs such as Chicago "
        "and Denver retroactively applied to historical payment rows), not necessarily a "
        "payment date after October 2025.",
        "Delaware 75y3-eci7 monthly zero-activity notices (no_activity=True / null spend) "
        "are excluded prior to emission; explicit false-positive filtering excludes XTENEX, "
        "ANTENEX, UNISYNC, OLD DOMINION, NEW DOMINION, DOMINION ENERGY, JOBPRO, and IMDBPRO.",
    ),
    description=(
        "Expanded v2 election vendor checkbooks and contracts across 11 live Socrata state, "
        "county, and municipal portals with Liberty Vote lineage tracking, Delaware "
        "line-item pricing columns, and zero false-positive corporate vendors."
    ),
    physical_name="vendor_checkbooks_expanded_v2.parquet",
    tags=("finance", "vendors", "checkbooks_v2", "socrata", "liberty_vote"),
)

LEGACY_DATASET_SPECS: dict[str, DatasetSpec] = {
    "vendor_checkbooks_expanded_v2": LEGACY_VENDOR_CHECKBOOKS_V2_SPEC,
}

DATASET_SPECS: dict[str, DatasetSpec] = {
    "macoupin_alliance_grant_items": DatasetSpec(
        dataset_id="finance_macoupin_alliance_grant_items",
        table_name="macoupin_alliance_grant_items",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("line_uid",),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Macoupin County IL (17117) foreign key to dim_county_2022.",
            ),
        ),
        caveats=(
            "Filter is_summary_total == False before summing amount_usd; the upstream Socrata "
            "table a3et-kwuq includes one 'TOTAL SPENT' summary row alongside itemized U.S. "
            "Alliance for Election Excellence grant purchases.",
        ),
        description=(
            "Itemized U.S. Alliance for Election Excellence grant expenditures reported by "
            "Macoupin County, Illinois (data.macoupincountyil.gov/resource/a3et-kwuq.json)."
        ),
        physical_name="macoupin_alliance_grant_items.parquet",
        tags=("finance", "grants", "macoupin", "alliance_election_excellence", "socrata"),
    ),
}


@dataclass(frozen=True)
class VendorCheckbooksV2BuildResult:
    """Outputs and verification receipts produced by ``build_vendor_checkbooks_v2``."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    macoupin_grant_parquet_path: Path
    macoupin_grant_receipt_path: Path
    macoupin_grant_odcs_path: Path
    row_count: int
    macoupin_grant_row_count: int
    portal_row_counts: dict[str, int]
    portal_usd_totals: dict[str, float]
    vendor_usd_totals: dict[str, float]
    ct_dedup_dropped: int
    false_positives_rejected: int


def is_false_positive_vendor(vendor_raw: object) -> bool:
    """Return True iff raw vendor string matches a known non-election false positive."""
    cleaned = clean_opt_str_scalar(vendor_raw)
    if cleaned is None:
        return False
    norm = " ".join(cleaned.upper().split())
    return bool(FALSE_POSITIVE_VENDOR_RE.search(norm))


def classify_canonical_vendor_v2(
    vendor_raw: object,
    *,
    context_text: str = "",
) -> tuple[str, str, bool] | None:
    """Return ``(vendor_canonical, vendor_parent_lineage, rebrand_post_oct2025_flag)`` or None."""
    cleaned = clean_opt_str_scalar(vendor_raw)
    if cleaned is None:
        return None
    norm = " ".join(cleaned.upper().split())
    if FALSE_POSITIVE_VENDOR_RE.search(norm):
        return None
    has_ctx = bool(context_text and _ELECTION_CONTEXT_RE.search(context_text))
    for canonical, lineage, pattern, needs_ctx, is_rebrand in CANONICAL_VENDOR_RULES_V2:
        if pattern.search(norm):
            if needs_ctx and not has_ctx:
                continue
            return (canonical, lineage, is_rebrand)
    return None


def build_vendor_soql_where_v2(vendor_column: str, *, prefix_only: bool = False) -> str:
    """Build deterministic SoQL `$where` clause for canonical election vendor stems."""
    col = str(vendor_column).strip()
    if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", col):
        raise ValueError(f"Invalid Socrata column identifier: {vendor_column!r}")
    stems = SOCRATA_VENDOR_PREFIX_STEMS_V2 if prefix_only else SOCRATA_VENDOR_LIKE_STEMS_V2
    return " OR ".join(f"upper({col}) like '{stem}'" for stem in stems)


def _parse_iso_date(raw: object) -> str | None:
    cleaned = clean_opt_str_scalar(raw)
    if cleaned is None:
        return None
    m_iso = _ISO_DATE_RE.match(cleaned)
    if m_iso:
        return f"{m_iso.group(1)}-{m_iso.group(2)}-{m_iso.group(3)}"
    m_us = _US_DATE_RE.match(cleaned)
    if m_us:
        return f"{m_us.group(3)}-{int(m_us.group(1)):02d}-{int(m_us.group(2)):02d}"
    m_dmy = _DD_MON_YY_RE.match(cleaned)
    if m_dmy:
        fmt = "%d-%b-%y" if len(m_dmy.group(3)) == 2 else "%d-%b-%Y"
        try:
            return datetime.strptime(cleaned, fmt).strftime("%Y-%m-%d")
        except ValueError:
            return None
    return None


def _parse_opt_year(raw: object, *, fallback_dates: Sequence[str | None] = ()) -> int | None:
    cleaned = clean_opt_str_scalar(raw)
    if cleaned is not None:
        m_yr = re.search(r"\b(19\d{2}|20\d{2})\b", cleaned)
        if m_yr:
            return int(m_yr.group(1))
    for dt in fallback_dates:
        if dt and len(dt) >= 4 and dt[:4].isdigit():
            return int(dt[:4])
    return None


def _parse_float(raw: object) -> float:
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return float("nan")
    if isinstance(raw, (int, float)):
        return float(raw)
    text = str(raw).strip().replace(",", "").replace("$", "")
    if not text or text.lower() in {"na", "n/a", "null", "none", "nan"}:
        return float("nan")
    try:
        return float(text)
    except ValueError:
        return float("nan")


def _parse_opt_int(raw: object) -> int | None:
    val = _parse_float(raw)
    if pd.isna(val):
        return None
    return int(round(val))


def _hash_uid(*parts: Any) -> str:
    payload = "|".join("" if p is None else str(p).upper() for p in parts)
    return sha256(payload.encode("utf-8")).hexdigest()[:24]


def sanitize_vendor_v2_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Strictly project allowlisted non-PII columns and verify voter_aggregate PII cleanliness."""
    projected = project_allowlist_columns(df, VENDOR_CHECKBOOKS_V2_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(
        projected, entity_grain=ENTITY_GRAIN, context="vendor_checkbooks_expanded_v2"
    )
    return projected


def parse_macoupin_alliance_grant_rows(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    source_url: str = MACOUPIN_ALLIANCE_GRANT_URL,
) -> pd.DataFrame:
    """Parse Macoupin County IL U.S. Alliance for Election Excellence grant line items."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), MACOUPIN_ALLIANCE_GRANT_SCHEMA)

    records: list[dict[str, Any]] = []
    seen: dict[str, int] = {}
    for row in raw_rows:
        desc = clean_opt_str_scalar(row.get("description"))
        amt = _parse_float(row.get("amount"))
        if desc is None and pd.isna(amt):
            continue
        is_summary = bool(desc and re.match(r"^TOTAL\s+SPENT\b", desc.strip(), re.IGNORECASE))
        base = f"{desc or ''}|{amt:.2f}" if not pd.isna(amt) else f"{desc or ''}|NA"
        occ = seen.get(base, 0) + 1
        seen[base] = occ
        records.append(
            {
                "line_uid": _hash_uid("macoupin_alliance_grant", base, occ),
                "State_Abbr": "IL",
                "county_fips_2022": "17117",
                "jurisdiction_name": "Macoupin County",
                "grant_program": "U.S. Alliance for Election Excellence",
                "item_description": desc,
                "amount_usd": amt,
                "is_summary_total": is_summary,
                "source_url": source_url,
            }
        )
    if not records:
        return apply_arrow_schema(pd.DataFrame(), MACOUPIN_ALLIANCE_GRANT_SCHEMA)
    df = pd.DataFrame(records)
    proj = project_allowlist_columns(df, MACOUPIN_ALLIANCE_GRANT_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(
        proj, entity_grain=ENTITY_GRAIN, context="macoupin_alliance_grant_items"
    )
    return apply_arrow_schema(proj, MACOUPIN_ALLIANCE_GRANT_SCHEMA)


def _is_truthy_flag(val: object) -> bool:
    if isinstance(val, bool):
        return val
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return False
    return str(val).strip().lower() in {"true", "1", "yes", "t"}


def _validate_common_table_hygiene(
    df: pd.DataFrame,
    *,
    spec_key: str,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    spec = DATASET_SPECS.get(spec_key) or LEGACY_DATASET_SPECS[spec_key]
    pk_cols = list(spec.primary_key)
    missing_pk = [c for c in pk_cols if c not in df.columns]
    if missing_pk:
        raise ValueError(f"{spec_key}: missing primary key column(s): {missing_pk}")
    for col in pk_cols:
        if df[col].isna().any():
            raise ValueError(f"{spec_key}: primary key column {col!r} contains null value(s).")
    if not df.empty and df.duplicated(subset=pk_cols, keep=False).any():
        raise ValueError(f"{spec_key}: duplicate primary key detected on {pk_cols}.")
    for col in df.columns:
        dtype = df[col].dtype
        if pd.api.types.is_string_dtype(dtype) or pd.api.types.is_object_dtype(dtype):
            non_null = df[col].dropna()
            if non_null.empty:
                continue
            bad_toks = [
                str(v)
                for v in non_null.astype(str).unique().tolist()
                if str(v).strip().lower() in _LITERAL_NULL_TOKENS
            ]
            if bad_toks:
                raise ValueError(
                    f"{spec_key}: column {col!r} contains literal null token(s): {bad_toks[:5]}"
                )
    if "county_fips_2022" in df.columns:
        non_null_fips = df["county_fips_2022"].dropna().astype(str).unique().tolist()
        valid_set = set(valid_county_fips) if valid_county_fips is not None else None
        bad = [
            f
            for f in non_null_fips
            if not _FIVE_DIGIT_FIPS_RE.match(f)
            or f[:2] not in STATE_FIPS_TO_ABBR
            or f.endswith("000")
            or (valid_set is not None and f not in valid_set)
        ]
        if bad:
            raise ValueError(f"{spec_key}: invalid county_fips_2022 value(s): {sorted(bad)[:10]}")


def validate_vendor_checkbooks_v2(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``vendor_checkbooks_expanded_v2``."""
    _validate_common_table_hygiene(
        df, spec_key="vendor_checkbooks_expanded_v2", valid_county_fips=valid_county_fips
    )
    if df.empty:
        return
    bases = set(df["award_or_paid_basis"].dropna().astype(str).unique().tolist())
    bad_bases = sorted(bases - VALID_AWARD_OR_PAID_BASES_V2)
    if bad_bases:
        raise ValueError(f"vendor_checkbooks_expanded_v2: invalid award_or_paid_basis: {bad_bases}")
    if df["vendor_canonical"].isna().any():
        raise ValueError("vendor_checkbooks_expanded_v2: vendor_canonical contains null value(s).")
    if df["award_or_paid_usd"].isna().any():
        raise ValueError("vendor_checkbooks_expanded_v2: award_or_paid_usd contains null value(s).")
    fp_cnt = int(df["vendor_raw"].map(is_false_positive_vendor).sum())
    if fp_cnt > 0:
        raise ValueError(
            f"vendor_checkbooks_expanded_v2: leaked {fp_cnt} false-positive vendor(s)."
        )


def validate_macoupin_alliance_grant_items(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``macoupin_alliance_grant_items``."""
    _validate_common_table_hygiene(
        df, spec_key="macoupin_alliance_grant_items", valid_county_fips=valid_county_fips
    )


def parse_portal_v2_rows(
    portal: SocrataCheckbookPortalV2,
    raw_rows: Sequence[Mapping[str, Any]],
) -> tuple[pd.DataFrame, int]:
    """Normalize one v2 Socrata portal into canonical schema; returns ``(df, fp_rejected)``."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), VENDOR_CHECKBOOKS_V2_SCHEMA), 0
    if portal.award_or_paid_basis not in VALID_AWARD_OR_PAID_BASES_V2:
        raise ValueError(f"Invalid award_or_paid_basis: {portal.award_or_paid_basis!r}")

    records: list[dict[str, Any]] = []
    seen_base: dict[str, int] = {}
    fp_rejected = 0

    for row in raw_rows:
        item_desc: str | None = None
        uom: str | None = None
        short_contract: str | None = None
        unit_qty = float("nan")
        unit_rate = float("nan")
        line_cnt: int | None = 1

        assert portal.vendor_column is not None
        vendor_raw_opt = clean_opt_str_scalar(row.get(portal.vendor_column))
        if vendor_raw_opt is None:
            continue
        vendor_raw = vendor_raw_opt

        if portal.portal_id == "cook_il_contracts_qh8j_6k63":
            dept = clean_opt_str_scalar(row.get("lead_department"))
            fund = clean_opt_str_scalar(row.get("commodity_type"))
            contract_id = clean_opt_str_scalar(row.get("contract_number"))
            voucher_id = None
            amt_usd = _parse_float(row.get("amount"))
            start_dt = _parse_iso_date(row.get("start_date"))
            end_dt = _parse_iso_date(row.get("end_date"))
            sys_rel_dt = _parse_iso_date(row.get("system_release"))
            fy = _parse_opt_year(None, fallback_dates=(start_dt, end_dt, sys_rel_dt))
            desc = clean_opt_str_scalar(row.get("description"))
        elif portal.portal_id == "riverside_ca_rov_swwh_4ka9":
            dept = clean_opt_str_scalar(row.get("department")) or "Registrar Of Voters"
            fund_parts = [
                clean_opt_str_scalar(row.get("fund_type")),
                clean_opt_str_scalar(row.get("fund")),
            ]
            fund = " / ".join(p for p in fund_parts if p) or None
            contract_id = clean_opt_str_scalar(row.get("vendor_id"))
            voucher_id = clean_opt_str_scalar(row.get("payment_id")) or clean_opt_str_scalar(
                row.get("invoice_id")
            )
            amt_usd = _parse_float(row.get("amount"))
            start_dt = _parse_iso_date(row.get("date"))
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("account_category")),
                clean_opt_str_scalar(row.get("expense_category")),
                clean_opt_str_scalar(row.get("account")),
                clean_opt_str_scalar(row.get("description")),
            ]
            desc = " / ".join(dict.fromkeys(p for p in desc_parts if p)) or None
        elif portal.portal_id in {"ct_state_ajdm_rvz7", "ct_state_avfh_2eg7"}:
            dept = clean_opt_str_scalar(row.get("department"))
            fund = clean_opt_str_scalar(row.get("fund")) or clean_opt_str_scalar(
                row.get("fund_type")
            )
            contract_id = clean_opt_str_scalar(row.get("purchase_order_number"))
            pay_id = clean_opt_str_scalar(row.get("payment_id")) or ""
            inv_id = clean_opt_str_scalar(row.get("invoice_id")) or ""
            inv_ln = clean_opt_str_scalar(row.get("invoice_line_number")) or ""
            inv_dist = clean_opt_str_scalar(row.get("invoice_line_distribution_number")) or ""
            voucher_id = "|".join(p for p in (pay_id, inv_id, inv_ln, inv_dist) if p) or None
            amt_usd = _parse_float(row.get("amount"))
            start_dt = _parse_iso_date(row.get("payment_date")) or _parse_iso_date(
                row.get("invoice_date")
            )
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("program")),
                clean_opt_str_scalar(row.get("expense_category")),
                clean_opt_str_scalar(row.get("payment_description")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "nj_state_ubnu_tqu7":
            dept = clean_opt_str_scalar(row.get("department_agency_desc"))
            fund = None
            contract_id = None
            voucher_id = None
            amt_usd = _parse_float(row.get("ytd_amt"))
            start_dt = None
            end_dt = _parse_iso_date(row.get("fy_through_date"))
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(end_dt,))
            desc = clean_opt_str_scalar(row.get("commodity_sector_desc"))
        elif portal.portal_id == "chicago_boec_s4vu_giwb":
            dept = "City of Chicago / Board of Election Commissioners"
            fund = None
            contract_id = clean_opt_str_scalar(row.get("contract_number"))
            voucher_id = clean_opt_str_scalar(row.get("voucher_number"))
            amt_usd = _parse_float(row.get("amount"))
            raw_cd = clean_opt_str_scalar(row.get("check_date"))
            start_dt = _parse_iso_date(raw_cd)
            end_dt = None
            fy = _parse_opt_year(raw_cd, fallback_dates=(start_dt,))
            desc = None
        elif portal.portal_id == "delaware_state_75y3_eci7":
            if _is_truthy_flag(row.get("no_activity")):
                continue
            amt_usd = _parse_float(row.get("total_spend"))
            if pd.isna(amt_usd):
                continue
            dept = clean_opt_str_scalar(row.get("customer_department")) or clean_opt_str_scalar(
                row.get("agency")
            )
            fund = clean_opt_str_scalar(row.get("spend_group"))
            short_contract = clean_opt_str_scalar(row.get("short_contract_number"))
            contract_id = short_contract
            voucher_id = clean_opt_str_scalar(row.get("contract_item_number"))
            start_dt = _parse_iso_date(row.get("report_start_date"))
            end_dt = _parse_iso_date(row.get("report_end_date"))
            fy = _parse_opt_year(row.get("fy"), fallback_dates=(start_dt, end_dt))
            desc = clean_opt_str_scalar(row.get("contract_description"))
            item_desc = clean_opt_str_scalar(row.get("item_description"))
            uom = clean_opt_str_scalar(row.get("unit_of_measure"))
            unit_qty = _parse_float(row.get("quantity"))
            unit_rate = _parse_float(row.get("rate"))
        elif portal.portal_id == "fulton_ga_mxhc_krcg":
            dept = clean_opt_str_scalar(row.get("department_name"))
            fund = clean_opt_str_scalar(row.get("fund_name"))
            contract_id = clean_opt_str_scalar(row.get("payment_document"))
            voucher_id = clean_opt_str_scalar(row.get("dis_doc_id")) or clean_opt_str_scalar(
                row.get("check_no")
            )
            amt_usd = _parse_float(row.get("amount"))
            start_dt = _parse_iso_date(row.get("disb_date")) or _parse_iso_date(
                row.get("vendor_invoice_date")
            )
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("unit_name")),
                clean_opt_str_scalar(row.get("object_name")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "pierce_wa_iwu2_biyj":
            dept = clean_opt_str_scalar(row.get("company")) or clean_opt_str_scalar(
                row.get("division")
            )
            fund = clean_opt_str_scalar(row.get("fund"))
            contract_id = None
            voucher_id = clean_opt_str_scalar(row.get("journal_source"))
            amt_usd = _parse_float(row.get("ledger_budget_debit_minus"))
            start_dt = _parse_iso_date(row.get("accounting_date"))
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("service")),
                clean_opt_str_scalar(row.get("spend_category_as_worktag")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "denver_co_wnau_xrqi":
            dept = clean_opt_str_scalar(row.get("department"))
            fund = clean_opt_str_scalar(row.get("fundingsourcedescription"))
            contract_id = clean_opt_str_scalar(row.get("purchaseorder"))
            voucher_id = clean_opt_str_scalar(row.get("paymentid")) or clean_opt_str_scalar(
                row.get("rowid")
            )
            amt_usd = _parse_float(row.get("amount"))
            start_dt = _parse_iso_date(row.get("paymentdate"))
            end_dt = None
            fy = _parse_opt_year(row.get("year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("expensecategory")),
                clean_opt_str_scalar(row.get("expensesubcategory")),
                clean_opt_str_scalar(row.get("projectdescription")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "macoupin_il_wysn_7qcg":
            dept = clean_opt_str_scalar(row.get("department"))
            fund = clean_opt_str_scalar(row.get("fund"))
            contract_id = None
            voucher_id = clean_opt_str_scalar(row.get("payment_number"))
            amt_usd = _parse_float(row.get("amount"))
            start_dt = _parse_iso_date(row.get("payment_date")) or _parse_iso_date(
                row.get("invoice_date")
            )
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("expense_category")),
                clean_opt_str_scalar(row.get("description")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "ebr_la_7qhq_wwsg":
            dept = clean_opt_str_scalar(row.get("department")) or clean_opt_str_scalar(
                row.get("division")
            )
            fund = clean_opt_str_scalar(row.get("fund"))
            contract_id = clean_opt_str_scalar(row.get("invoice_number"))
            voucher_id = clean_opt_str_scalar(row.get("check_number"))
            amt_usd = _parse_float(row.get("line_item_amount"))
            start_dt = _parse_iso_date(row.get("check_date")) or _parse_iso_date(
                row.get("invoice_date")
            )
            end_dt = None
            fy = _parse_opt_year(row.get("jrnl_entry_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("object_desc")),
                clean_opt_str_scalar(row.get("line_item_desc")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        else:
            raise ValueError(f"Unsupported v2 checkbook portal: {portal.portal_id!r}")

        if is_false_positive_vendor(vendor_raw):
            fp_rejected += 1
            continue
        context_text = " ".join(p for p in (dept, fund, desc, item_desc) if p)
        matched = classify_canonical_vendor_v2(vendor_raw, context_text=context_text)
        if matched is None:
            fp_rejected += 1
            continue
        vendor_canonical, vendor_lineage, rebrand_flag = matched

        amt_key = f"{amt_usd:.2f}" if not pd.isna(amt_usd) else "NA"
        base_key = "|".join(
            [
                portal.portal_id,
                contract_id or "",
                voucher_id or "",
                str(fy or ""),
                vendor_raw.upper(),
                amt_key,
                (desc or "")[:80].upper(),
                (item_desc or "")[:60].upper(),
            ]
        )
        occ = seen_base.get(base_key, 0) + 1
        seen_base[base_key] = occ
        uid = _hash_uid(base_key, occ)

        records.append(
            {
                "record_uid": uid,
                "Year": fy,
                "fiscal_year": fy,
                "State_Abbr": portal.state_abbr,
                "jurisdiction_fips": portal.jurisdiction_fips,
                "county_fips_2022": portal.county_fips_2022,
                "jurisdiction_name": portal.jurisdiction_name,
                "jurisdiction_scope": portal.jurisdiction_scope,
                "source_portal": portal.portal_id,
                "department": dept,
                "fund_category": fund,
                "vendor_canonical": vendor_canonical,
                "vendor_parent_lineage": vendor_lineage,
                "rebrand_post_oct2025_flag": bool(rebrand_flag),
                "vendor_raw": vendor_raw,
                "contract_id": contract_id,
                "short_contract_number": short_contract,
                "voucher_or_notice_id": voucher_id,
                "award_or_paid_basis": portal.award_or_paid_basis,
                "award_or_paid_usd": amt_usd,
                "start_date": start_dt,
                "end_date": end_dt,
                "contract_description": desc,
                "item_description": item_desc,
                "unit_of_measure": uom,
                "unit_quantity": unit_qty,
                "unit_rate_usd": unit_rate,
                "line_count": line_cnt,
                "source_url": portal.endpoint_url,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), VENDOR_CHECKBOOKS_V2_SCHEMA), fp_rejected
    df = pd.DataFrame(records)
    clean_df = sanitize_vendor_v2_frame(df)
    return apply_arrow_schema(clean_df, VENDOR_CHECKBOOKS_V2_SCHEMA), fp_rejected


def deduplicate_ct_checkbook_overlap(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Deduplicate overlapping CT ``ajdm-rvz7`` and ``avfh-2eg7`` checkbook payments.

    Prefers ``ct_state_ajdm_rvz7`` (which includes FY2027) and retains any unique rows present
    only in ``ct_state_avfh_2eg7`` keyed by ``(voucher_or_notice_id, fiscal_year, vendor_raw,
    award_or_paid_usd)``.
    """
    if df.empty:
        return df, 0
    is_ct = df["source_portal"].isin({"ct_state_ajdm_rvz7", "ct_state_avfh_2eg7"})
    if not is_ct.any():
        return df, 0

    ct_df = df.loc[is_ct].copy()
    other_df = df.loc[~is_ct].copy()
    ct_df["_prio"] = ct_df["source_portal"].map({"ct_state_ajdm_rvz7": 0, "ct_state_avfh_2eg7": 1})
    ct_df = ct_df.sort_values(by=["_prio", "record_uid"], kind="mergesort")
    dedup_cols = ["voucher_or_notice_id", "fiscal_year", "vendor_raw", "award_or_paid_usd"]
    dedup_ct = ct_df.drop_duplicates(subset=dedup_cols, keep="first").drop(columns=["_prio"])
    dropped = int(len(ct_df) - len(dedup_ct))
    combined = pd.concat([other_df, dedup_ct], ignore_index=True)
    return combined, dropped


def fetch_portal_v2_rows(
    portal: SocrataCheckbookPortalV2,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Query one v2 Socrata portal with server-side canonical election vendor LIKE filtering."""
    assert_tier_a_url_safe(portal.endpoint_url)
    logger.info(f"Fetching Socrata v2 rows from {portal.portal_id}: {portal.endpoint_url}")

    assert portal.vendor_column is not None
    vendor_where = build_vendor_soql_where_v2(
        portal.vendor_column,
        prefix_only=(portal.query_mode == "vendor_prefix_like"),
    )
    if portal.query_mode == "riverside_rov_vendor_like":
        where_clause = f"department='Registrar Of Voters' AND ({vendor_where})"
    else:
        where_clause = vendor_where

    return fetch_socrata_paginated(
        portal.endpoint_url,
        client=client,
        transport=transport,
        params={
            "$where": where_clause,
            "$order": ":id",
        },
        page_size=page_size,
        max_pages=max_pages,
        timeout=timeout,
    )


def _strip_raw_pii_keys(raw_rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            str(k): v
            for k, v in row.items()
            if not re.search(
                r"(^|_)(contact|email|phone|tel|fax|vendor_address|street|poc)",
                str(k),
                re.IGNORECASE,
            )
        }
        for row in raw_rows
    ]


def build_vendor_checkbooks_v2(
    data_dir: Path | None = None,
    *,
    portals: Sequence[SocrataCheckbookPortalV2] = SOCRATA_PORTALS_V2,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    valid_county_fips: Collection[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
    shred_raw: bool = True,
    min_free_gib: float = 21.5,
) -> VendorCheckbooksV2BuildResult:
    """Harvest all 11 expanded Socrata portals + Macoupin Alliance Grant into Parquet + ODCS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)

    eff_transport = blocked_network_transport() if offline else transport
    frames: list[pd.DataFrame] = []
    source_urls: list[str] = []
    raw_shas: dict[str, str] = {}
    total_fp_rejected = 0

    for portal in portals:
        assert_tier_a_url_safe(portal.endpoint_url)
        source_urls.append(portal.endpoint_url)
        raw_path = eff_raw_dir / f"{portal.portal_id}.json"
        if offline:
            if not raw_path.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {raw_path}."
                )
            raw_rows = json.loads(raw_path.read_text(encoding="utf-8"))
            raw_shas[raw_path.name] = file_sha256(raw_path)
        else:
            raw_rows = fetch_portal_v2_rows(
                portal,
                transport=eff_transport,
                timeout=timeout,
            )
            stripped = _strip_raw_pii_keys(raw_rows)
            write_text_atomic(json.dumps(stripped, indent=2, sort_keys=True) + "\n", raw_path)
            raw_shas[raw_path.name] = file_sha256(raw_path)

        frame, fp_cnt = parse_portal_v2_rows(portal, raw_rows)
        total_fp_rejected += fp_cnt
        if not frame.empty:
            frames.append(frame)
        if shred_raw and not offline:
            raw_path.unlink(missing_ok=True)

    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), VENDOR_CHECKBOOKS_V2_SCHEMA)
    )
    combined, ct_dedup_dropped = deduplicate_ct_checkbook_overlap(combined)
    if not combined.empty:
        combined = combined.sort_values(
            by=["source_portal", "fiscal_year", "vendor_canonical", "record_uid"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)
        if combined.duplicated(subset=["record_uid"], keep=False).any():
            raise ValueError("Duplicate record_uid detected in vendor_checkbooks_expanded_v2.")

    combined = sanitize_vendor_v2_frame(combined)
    combined = apply_arrow_schema(combined, VENDOR_CHECKBOOKS_V2_SCHEMA)
    validate_vendor_checkbooks_v2(combined, valid_county_fips=valid_county_fips)

    portal_counts = {
        str(k): int(v) for k, v in combined["source_portal"].value_counts(dropna=True).items()
    }
    portal_usd = {
        str(k): round(float(v), 2)
        for k, v in combined.groupby("source_portal", dropna=True)["award_or_paid_usd"]
        .sum()
        .items()
    }
    vendor_usd = {
        str(k): round(float(v), 2)
        for k, v in combined.groupby("vendor_canonical", dropna=True)["award_or_paid_usd"]
        .sum()
        .items()
    }

    out_pq, out_rec = write_parquet_with_receipt(
        combined,
        eff_out_dir / "vendor_checkbooks_expanded_v2.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "portal_row_counts": portal_counts,
            "portal_usd_totals": portal_usd,
            "vendor_usd_totals": vendor_usd,
            "ct_dedup_dropped": ct_dedup_dropped,
            "false_positives_rejected": total_fp_rejected,
        },
    )
    verify_parquet_receipt(out_pq)
    out_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(out_pq, LEGACY_VENDOR_CHECKBOOKS_V2_SPEC),
        out_pq.with_suffix(".odcs.json"),
    )

    # Harvest Macoupin County U.S. Alliance for Election Excellence grant line items separately.
    mac_raw_path = eff_raw_dir / "macoupin_alliance_grant_a3et_kwuq.json"
    if offline:
        if not mac_raw_path.is_file():
            raise FileNotFoundError(f"Offline mode: missing cached {mac_raw_path}.")
        mac_rows = json.loads(mac_raw_path.read_text(encoding="utf-8"))
        mac_sha = file_sha256(mac_raw_path)
    else:
        assert_tier_a_url_safe(MACOUPIN_ALLIANCE_GRANT_URL)
        mac_rows = fetch_socrata_paginated(
            MACOUPIN_ALLIANCE_GRANT_URL,
            transport=eff_transport,
            params={"$order": ":id"},
            page_size=1_000,
            max_pages=5,
            timeout=timeout,
        )
        write_text_atomic(json.dumps(mac_rows, indent=2, sort_keys=True) + "\n", mac_raw_path)
        mac_sha = file_sha256(mac_raw_path)

    mac_df = parse_macoupin_alliance_grant_rows(mac_rows, source_url=MACOUPIN_ALLIANCE_GRANT_URL)
    validate_macoupin_alliance_grant_items(mac_df, valid_county_fips=valid_county_fips)
    if shred_raw and not offline:
        mac_raw_path.unlink(missing_ok=True)

    mac_pq, mac_rec = write_parquet_with_receipt(
        mac_df,
        eff_out_dir / "macoupin_alliance_grant_items.parquet",
        source_urls=[MACOUPIN_ALLIANCE_GRANT_URL],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={mac_raw_path.name: mac_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "line_item_count": int((~mac_df["is_summary_total"]).sum()) if not mac_df.empty else 0,
            "line_item_sum_usd": round(
                float(mac_df.loc[~mac_df["is_summary_total"], "amount_usd"].sum()), 2
            )
            if not mac_df.empty
            else 0.0,
        },
    )
    verify_parquet_receipt(mac_pq)
    mac_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(mac_pq, DATASET_SPECS["macoupin_alliance_grant_items"]),
        mac_pq.with_suffix(".odcs.json"),
    )

    logger.success(
        f"Built vendor_checkbooks_expanded_v2: {len(combined)} rows (ct_dedup={ct_dedup_dropped}, "
        f"fp_rejected={total_fp_rejected}) + macoupin_alliance_grant_items: {len(mac_df)} rows"
    )
    return VendorCheckbooksV2BuildResult(
        paths=paths,
        parquet_path=out_pq,
        receipt_path=out_rec,
        odcs_path=out_odcs,
        macoupin_grant_parquet_path=mac_pq,
        macoupin_grant_receipt_path=mac_rec,
        macoupin_grant_odcs_path=mac_odcs,
        row_count=len(combined),
        macoupin_grant_row_count=len(mac_df),
        portal_row_counts=portal_counts,
        portal_usd_totals=portal_usd,
        vendor_usd_totals=vendor_usd,
        ct_dedup_dropped=ct_dedup_dropped,
        false_positives_rejected=total_fp_rejected,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Harvest 11 expanded Socrata election checkbooks and Macoupin Alliance Grant."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    parser.add_argument("--keep-raw", action="store_true")
    args = parser.parse_args(argv)
    build_vendor_checkbooks_v2(
        args.data_dir,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        offline=args.skip_downloads,
        shred_raw=not args.keep_raw,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CANONICAL_VENDOR_RULES_V2",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "FALSE_POSITIVE_VENDOR_RE",
    "LEGACY_DATASET_SPECS",
    "LEGACY_VENDOR_CHECKBOOKS_V2_SPEC",
    "MACOUPIN_ALLIANCE_GRANT_ALLOWLIST",
    "MACOUPIN_ALLIANCE_GRANT_SCHEMA",
    "MACOUPIN_ALLIANCE_GRANT_URL",
    "PORTALS_V2_BY_ID",
    "SOCRATA_PORTALS_V2",
    "SOCRATA_VENDOR_LIKE_STEMS_V2",
    "SOCRATA_VENDOR_PREFIX_STEMS_V2",
    "SUBDIR",
    "VALID_AWARD_OR_PAID_BASES_V2",
    "VENDOR_CHECKBOOKS_V2_ALLOWLIST",
    "VENDOR_CHECKBOOKS_V2_SCHEMA",
    "AwardOrPaidBasisV2",
    "SocrataCheckbookPortalV2",
    "VendorCheckbooksV2BuildResult",
    "build_vendor_checkbooks_v2",
    "build_vendor_soql_where_v2",
    "classify_canonical_vendor_v2",
    "deduplicate_ct_checkbook_overlap",
    "is_false_positive_vendor",
    "main",
    "parse_macoupin_alliance_grant_rows",
    "parse_portal_v2_rows",
    "sanitize_vendor_v2_frame",
    "validate_macoupin_alliance_grant_items",
    "validate_vendor_checkbooks_v2",
]
