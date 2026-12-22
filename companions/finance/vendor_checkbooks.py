"""Tier A connector for Socrata Open Checkbooks & Election Vendor Contract Pricing.

Pivoted explicitly OFF Akamai-blocked ``webapi.legistar.com`` (which returns HTTP 403 across
all probed municipal clients; NEVER bypassed or requested by this module) onto five live
``200 OK`` Socrata open-checkbook and procurement APIs:

1. **San Francisco Controller Vendor Payments** (``data.sfgov.org/resource/n9pm-xkyq.json``)
   - Basis: ``cash_disbursement`` (``vouchers_paid``)
2. **NYC Recent Contract Awards** (``data.cityofnewyork.us/resource/qyyg-4tf5.json``)
   - Basis: ``contract_ceiling_award`` (``contract_amount``)
   - Multi-county 5-borough city (``jurisdiction_fips="3651000"``, ``county_fips_2022=None``)
3. **Cook County IL Awarded Contracts & Amendments**
   (``datacatalog.cookcountyil.gov/resource/qh8j-6k63.json``)
   - Basis: ``contract_ceiling_award`` (``amount``)
4. **King County WA Procurement Contracts** (``data.kingcounty.gov/resource/dqit-zt74.json``)
   - Basis: ``contract_ceiling_award`` (``not_to_exceed``)
5. **Montgomery County MD County Spending**
   (``data.montgomerycountymd.gov/resource/vpf9-6irq.json``)
   - Basis: ``cash_disbursement`` (``amount``)

Mandatory PII & Accounting Guardrails:
- Upstream Socrata payloads (notably NYC ``qyyg-4tf5`` and King County ``dqit-zt74``) carry
  staff contact fields (``contact_name``, ``contact_phone``, ``email``, ``contact``,
  ``vendor_address``). Every portal parser normalizes strictly into canonical fields and runs
  :func:`companions.common.project_allowlist_columns` BEFORE
  :func:`companions.common.write_parquet_with_receipt` +
  :func:`companions.common.assert_entity_grain_pii_clean` so zero contact PII ever enters
  Parquet.
- ``award_or_paid_basis`` strictly separates ``cash_disbursement`` (annual vouchers paid)
  from ``contract_ceiling_award`` (multi-year contract ceiling/not-to-exceed awards) so they
  are never mixed in spend totals.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any, Literal
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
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
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "finance_vendor_checkbooks"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/vendor_checkbooks"

AwardOrPaidBasis = Literal["cash_disbursement", "contract_ceiling_award"]
VALID_AWARD_OR_PAID_BASES: frozenset[str] = frozenset(
    {"cash_disbursement", "contract_ceiling_award"}
)
BLOCKED_WAF_HOSTS: frozenset[str] = frozenset({"legistar.com", "webapi.legistar.com"})

DEFAULT_PAGE_SIZE: int = 5_000
DEFAULT_MAX_PAGES: int = 40
DEFAULT_TIMEOUT_SECONDS: float = 60.0

# SoQL LIKE patterns (using % between tokens to capture upstream double-space vendor strings
# such as "DOMINION  VOTING SYSTEMS INC." and "Election Systems  and  Software").
SOCRATA_VENDOR_LIKE_STEMS: tuple[str, ...] = (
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
)

# Anchored word-boundary canonical election vendor matchers.
# Prevents false positives such as "Dominion Temps Inc.", "Dominion Energy",
# "CribProcure Inc" (substring BPRO), or "EAI Security Systems".
# Maps "LIBERTY VOTE" (2025 Dominion Voting Systems acquisition/rebrand) to canonical
# "DOMINION" while preserving vendor_raw so multi-year SF vendor time series stay continuous.
CANONICAL_VENDOR_RULES: tuple[tuple[str, re.Pattern[str], bool], ...] = (
    ("DOMINION", re.compile(r"\bDOMINION\s+VOTING\b", re.IGNORECASE), False),
    ("DOMINION", re.compile(r"\bLIBERTY\s+VOTE\b", re.IGNORECASE), False),
    (
        "ES&S",
        re.compile(r"\bELECTION\s+SYSTEMS\s*(?:&|AND)\s*SOFTWARE\b|\bES\s*&\s*S\b", re.IGNORECASE),
        False,
    ),
    ("HART_INTERCIVIC", re.compile(r"\bHART\s+INTERCIVIC\b", re.IGNORECASE), False),
    ("CLEAR_BALLOT", re.compile(r"\bCLEAR\s+BALLOT\b", re.IGNORECASE), False),
    ("UNISYN", re.compile(r"\bUNISYN\s+VOTING\b", re.IGNORECASE), False),
    ("UNISYN", re.compile(r"\bUNISYN\b", re.IGNORECASE), True),
    ("KNOWINK", re.compile(r"\bKNOWINK\b|\bKNOW\s+INK\b", re.IGNORECASE), False),
    ("TENEX", re.compile(r"\bTENEX\s+SOFTWARE\b", re.IGNORECASE), False),
    ("TENEX", re.compile(r"\bTENEX\b", re.IGNORECASE), True),
    ("RUNBECK", re.compile(r"\bRUNBECK\s+ELECTION\b|\bRUNBECK\b", re.IGNORECASE), False),
    ("DEMTECH", re.compile(r"\bDEMTECH\b", re.IGNORECASE), False),
    ("BPRO", re.compile(r"\bTOTALVOTE\b|\bBPRO\s*,?\s*INC\b", re.IGNORECASE), False),
    ("BPRO", re.compile(r"\bBPRO\b", re.IGNORECASE), True),
)

_ELECTION_CONTEXT_RE = re.compile(
    r"\b(?:ELECTION|ELECTIONS|VOTER|VOTING|BALLOT|REGISTRAR|CLERK|POLLBOOK|TABULAT)\b",
    re.IGNORECASE,
)
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_US_DATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})")


@dataclass(frozen=True)
class SocrataCheckbookPortal:
    """Declarative specification for one live Socrata open-checkbook or contract portal."""

    portal_id: str
    endpoint_url: str
    vendor_column: str
    state_abbr: str
    jurisdiction_fips: str
    county_fips_2022: str | None
    jurisdiction_name: str
    award_or_paid_basis: AwardOrPaidBasis


SOCRATA_PORTALS: tuple[SocrataCheckbookPortal, ...] = (
    SocrataCheckbookPortal(
        portal_id="sf_socrata_n9pm_xkyq",
        endpoint_url="https://data.sfgov.org/resource/n9pm-xkyq.json",
        vendor_column="vendor",
        state_abbr="CA",
        jurisdiction_fips="06075",
        county_fips_2022="06075",
        jurisdiction_name="San Francisco",
        award_or_paid_basis="cash_disbursement",
    ),
    SocrataCheckbookPortal(
        portal_id="nyc_socrata_qyyg_4tf5",
        endpoint_url="https://data.cityofnewyork.us/resource/qyyg-4tf5.json",
        vendor_column="vendor_name",
        state_abbr="NY",
        jurisdiction_fips="3651000",
        county_fips_2022=None,
        jurisdiction_name="New York City",
        award_or_paid_basis="contract_ceiling_award",
    ),
    SocrataCheckbookPortal(
        portal_id="cook_socrata_qh8j_6k63",
        endpoint_url="https://datacatalog.cookcountyil.gov/resource/qh8j-6k63.json",
        vendor_column="vendor_name",
        state_abbr="IL",
        jurisdiction_fips="17031",
        county_fips_2022="17031",
        jurisdiction_name="Cook County",
        award_or_paid_basis="contract_ceiling_award",
    ),
    SocrataCheckbookPortal(
        portal_id="king_socrata_dqit_zt74",
        endpoint_url="https://data.kingcounty.gov/resource/dqit-zt74.json",
        vendor_column="vendor_supplier_name",
        state_abbr="WA",
        jurisdiction_fips="53033",
        county_fips_2022="53033",
        jurisdiction_name="King County",
        award_or_paid_basis="contract_ceiling_award",
    ),
    SocrataCheckbookPortal(
        portal_id="montgomery_md_socrata_vpf9_6irq",
        endpoint_url="https://data.montgomerycountymd.gov/resource/vpf9-6irq.json",
        vendor_column="vendor",
        state_abbr="MD",
        jurisdiction_fips="24031",
        county_fips_2022="24031",
        jurisdiction_name="Montgomery County",
        award_or_paid_basis="cash_disbursement",
    ),
)

PORTALS_BY_ID: dict[str, SocrataCheckbookPortal] = {p.portal_id: p for p in SOCRATA_PORTALS}

VENDOR_CHECKBOOKS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("record_uid", pa.string()),
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_fips", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("source_portal", pa.string()),
    ("department", pa.string()),
    ("fund_category", pa.string()),
    ("vendor_canonical", pa.string()),
    ("vendor_raw", pa.string()),
    ("contract_id", pa.string()),
    ("voucher_or_notice_id", pa.string()),
    ("award_or_paid_basis", pa.string()),
    ("award_or_paid_usd", pa.float64()),
    ("start_date", pa.string()),
    ("end_date", pa.string()),
    ("contract_description", pa.string()),
    ("source_url", pa.string()),
)

VENDOR_CHECKBOOKS_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in VENDOR_CHECKBOOKS_SCHEMA)

# Staging-only spec for the raw 5-portal Socrata v1 harvest.
# The single canonical unified ``election_vendor_checkbooks`` DatasetSpec (combining v1 + v2
# portals with Cook overlap deduplication and EAVS per-registered-voter pricing benchmarks)
# is published by ``companions.finance.budget_harmonizer.DATASET_SPECS``.
RAW_V1_VENDOR_CHECKBOOKS_SPEC: DatasetSpec = DatasetSpec(
    dataset_id="finance_election_vendor_checkbooks",
    table_name="election_vendor_checkbooks",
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
                "County-level foreign key to single-PK dim_county_2022 for single-county "
                "checkbooks (null for multi-county New York City 3651000)."
            ),
        ),
    ),
    concept_tags={
        "Year": "calendar-year",
        "award_or_paid_usd": "vendor-contract-usd",
    },
    caveats=(
        "Pivoted OFF Akamai-blocked webapi.legistar.com onto verified 200 OK Socrata open "
        "checkbooks and procurement portals (San Francisco, NYC, Cook County IL, King "
        "County WA, Montgomery County MD).",
        "award_or_paid_basis strictly separates annual cash disbursements "
        "('cash_disbursement') from multi-year contract ceilings "
        "('contract_ceiling_award'); NEVER sum both bases together.",
        "Strict positive column allowlist projection drops upstream staff contact columns "
        "(contact_name, contact_phone, email, contact, vendor_address) prior to Parquet write.",
        "New York City spans 5 counties (36005, 36047, 36061, 36081, 36085); jurisdiction_fips "
        "uses Census PLACE 3651000 and county_fips_2022 is intentionally null.",
        "Following the 2025 corporate acquisition/rebrand of Dominion Voting Systems to "
        "Liberty Vote USA Inc. (which San Francisco applied retroactively to FY2018-FY2027 "
        "vouchers in n9pm-xkyq), vendor_canonical maps LIBERTY VOTE to 'DOMINION' to preserve "
        "longitudinal continuity while retaining the exact vendor_raw string.",
        "San Francisco n9pm-xkyq publishes fiscal_year without voucher payment dates; "
        "start_date is intentionally null for SF rows (never populated from ETL data_as_of).",
    ),
    description=(
        "Verified municipal and county open-checkbook cash disbursements and awarded "
        "contracts for canonical U.S. election technology and ballot-printing vendors."
    ),
    physical_name="election_vendor_checkbooks.parquet",
    tags=("finance", "vendors", "checkbooks", "socrata", "contracts"),
)

# Empty so ODCS discovery registers only the unified ``election_vendor_checkbooks`` spec
# from ``companions.finance.budget_harmonizer``.
DATASET_SPECS: dict[str, DatasetSpec] = {}


@dataclass(frozen=True)
class VendorCheckbooksBuildResult:
    """Outputs and verification receipts produced by `build_vendor_checkbooks`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    row_count: int
    portal_row_counts: dict[str, int]
    basis_row_counts: dict[str, int]
    vendor_row_counts: dict[str, int]
    raw_sha256: dict[str, str]


def assert_not_legistar_url(url: str) -> None:
    """Fail closed if any caller attempts to hit Akamai-blocked webapi.legistar.com."""
    host = (parse.urlparse(str(url).strip()).hostname or "").lower()
    if host in BLOCKED_WAF_HOSTS or host.endswith(".legistar.com"):
        raise ValueError(
            f"Blocked Akamai WAF host {host!r}; use Socrata open checkbooks instead of Legistar."
        )


def build_vendor_soql_where(vendor_column: str) -> str:
    """Build a deterministic SoQL `$where` clause matching canonical election vendor stems."""
    col = str(vendor_column).strip()
    if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", col):
        raise ValueError(f"Invalid Socrata column identifier: {vendor_column!r}")
    return " OR ".join(f"upper({col}) like '{stem}'" for stem in SOCRATA_VENDOR_LIKE_STEMS)


def match_canonical_election_vendor(
    vendor_raw: object,
    *,
    context_text: str = "",
) -> str | None:
    """Map raw vendor string to canonical election vendor key or None if non-election."""
    cleaned = clean_opt_str_scalar(vendor_raw)
    if cleaned is None:
        return None
    norm = " ".join(cleaned.upper().split())
    has_election_context = bool(context_text and _ELECTION_CONTEXT_RE.search(context_text))
    for canonical, pattern, needs_context in CANONICAL_VENDOR_RULES:
        if pattern.search(norm):
            if needs_context and not has_election_context:
                continue
            return canonical
    return None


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


def _parse_usd(raw: object) -> float:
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


def _compute_record_uid(
    portal_id: str,
    contract_id: str | None,
    voucher_or_notice_id: str | None,
    fiscal_year: int | None,
    vendor_raw: str,
    amount_usd: float,
    department: str | None,
    description: str | None,
    occ_idx: int,
) -> str:
    payload = "|".join(
        [
            portal_id,
            contract_id or "",
            voucher_or_notice_id or "",
            str(fiscal_year or ""),
            vendor_raw.upper(),
            f"{amount_usd:.2f}" if not pd.isna(amount_usd) else "NA",
            (department or "").upper(),
            (description or "")[:120].upper(),
            str(occ_idx),
        ]
    )
    return sha256(payload.encode("utf-8")).hexdigest()[:24]


def sanitize_vendor_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Strictly project allowlisted non-PII vendor columns and enforce PII cleanliness."""
    projected = project_allowlist_columns(df, VENDOR_CHECKBOOKS_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(
        projected, entity_grain=ENTITY_GRAIN, context="election_vendor_checkbooks"
    )
    return projected


def parse_portal_rows(
    portal: SocrataCheckbookPortal,
    raw_rows: Sequence[Mapping[str, Any]],
) -> pd.DataFrame:
    """Normalize one Socrata checkbook/contract portal's JSON rows with strict PII stripping."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), VENDOR_CHECKBOOKS_SCHEMA)
    if portal.award_or_paid_basis not in VALID_AWARD_OR_PAID_BASES:
        raise ValueError(f"Invalid award_or_paid_basis: {portal.award_or_paid_basis!r}")

    records: list[dict[str, Any]] = []
    seen_base_keys: dict[str, int] = {}

    for row in raw_rows:
        vendor_raw = clean_opt_str_scalar(row.get(portal.vendor_column))
        if vendor_raw is None:
            continue

        if portal.portal_id == "sf_socrata_n9pm_xkyq":
            department = clean_opt_str_scalar(row.get("department"))
            fund_category = clean_opt_str_scalar(row.get("fund_category")) or clean_opt_str_scalar(
                row.get("fund")
            )
            contract_id = clean_opt_str_scalar(row.get("purchase_order"))
            voucher_id = clean_opt_str_scalar(row.get("voucher"))
            amt_usd = _parse_usd(row.get("vouchers_paid"))
            start_dt = None
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"))
            desc_parts = [
                clean_opt_str_scalar(row.get("program")),
                clean_opt_str_scalar(row.get("object")),
                clean_opt_str_scalar(row.get("sub_object")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "nyc_socrata_qyyg_4tf5":
            department = clean_opt_str_scalar(row.get("agency_name"))
            fund_category = clean_opt_str_scalar(row.get("category_description"))
            contract_id = clean_opt_str_scalar(row.get("pin"))
            voucher_id = clean_opt_str_scalar(row.get("request_id"))
            amt_usd = _parse_usd(row.get("contract_amount"))
            start_dt = _parse_iso_date(row.get("start_date"))
            end_dt = _parse_iso_date(row.get("end_date"))
            fy = _parse_opt_year(None, fallback_dates=(start_dt, end_dt))
            desc_parts = [
                clean_opt_str_scalar(row.get("type_of_notice_description")),
                clean_opt_str_scalar(row.get("short_title")),
            ]
            desc = " - ".join(p for p in desc_parts if p) or None
        elif portal.portal_id == "cook_socrata_qh8j_6k63":
            department = clean_opt_str_scalar(row.get("lead_department"))
            fund_category = clean_opt_str_scalar(row.get("commodity_type"))
            contract_id = clean_opt_str_scalar(row.get("contract_number"))
            voucher_id = None
            amt_usd = _parse_usd(row.get("amount"))
            start_dt = _parse_iso_date(row.get("start_date"))
            end_dt = _parse_iso_date(row.get("end_date"))
            fy = _parse_opt_year(None, fallback_dates=(start_dt, end_dt))
            desc = clean_opt_str_scalar(row.get("description"))
        elif portal.portal_id == "king_socrata_dqit_zt74":
            department = clean_opt_str_scalar(row.get("agency"))
            fund_category = clean_opt_str_scalar(row.get("type"))
            contract_id = clean_opt_str_scalar(row.get("contract"))
            voucher_id = clean_opt_str_scalar(row.get("procnum"))
            amt_usd = _parse_usd(row.get("not_to_exceed"))
            start_dt = _parse_iso_date(row.get("start_date"))
            end_dt = _parse_iso_date(row.get("expires"))
            fy = _parse_opt_year(None, fallback_dates=(start_dt, end_dt))
            desc = clean_opt_str_scalar(row.get("description"))
        elif portal.portal_id == "montgomery_md_socrata_vpf9_6irq":
            department = clean_opt_str_scalar(row.get("department"))
            fund_category = clean_opt_str_scalar(row.get("category")) or clean_opt_str_scalar(
                row.get("fund")
            )
            contract_id = clean_opt_str_scalar(row.get("contract_num")) or clean_opt_str_scalar(
                row.get("po_num")
            )
            voucher_id = clean_opt_str_scalar(row.get("payment_id")) or clean_opt_str_scalar(
                row.get("invoice_id")
            )
            amt_usd = _parse_usd(row.get("amount"))
            start_dt = _parse_iso_date(row.get("payment_date")) or _parse_iso_date(
                row.get("inv_date")
            )
            end_dt = None
            fy = _parse_opt_year(row.get("fiscal_year"), fallback_dates=(start_dt,))
            desc_parts = [
                clean_opt_str_scalar(row.get("program")),
                clean_opt_str_scalar(row.get("description")),
            ]
            desc = " / ".join(p for p in desc_parts if p) or None
        else:
            raise ValueError(f"Unsupported vendor checkbook portal: {portal.portal_id!r}")

        context_text = " ".join(p for p in (department, fund_category, desc) if p)
        vendor_canonical = match_canonical_election_vendor(vendor_raw, context_text=context_text)
        if vendor_canonical is None:
            continue

        base_key = "|".join(
            [
                portal.portal_id,
                contract_id or "",
                voucher_id or "",
                str(fy or ""),
                vendor_raw.upper(),
                f"{amt_usd:.2f}" if not pd.isna(amt_usd) else "NA",
            ]
        )
        occ = seen_base_keys.get(base_key, 0) + 1
        seen_base_keys[base_key] = occ
        uid = _compute_record_uid(
            portal.portal_id,
            contract_id,
            voucher_id,
            fy,
            vendor_raw,
            amt_usd,
            department,
            desc,
            occ,
        )

        # Build record with ONLY canonical non-PII columns (any upstream contact_name,
        # contact_phone, email, contact, vendor_address is excluded here AND verified via
        # sanitize_vendor_frame / project_allowlist_columns below).
        records.append(
            {
                "record_uid": uid,
                "Year": fy,
                "fiscal_year": fy,
                "State_Abbr": portal.state_abbr,
                "jurisdiction_fips": portal.jurisdiction_fips,
                "county_fips_2022": portal.county_fips_2022,
                "jurisdiction_name": portal.jurisdiction_name,
                "source_portal": portal.portal_id,
                "department": department,
                "fund_category": fund_category,
                "vendor_canonical": vendor_canonical,
                "vendor_raw": vendor_raw,
                "contract_id": contract_id,
                "voucher_or_notice_id": voucher_id,
                "award_or_paid_basis": portal.award_or_paid_basis,
                "award_or_paid_usd": amt_usd,
                "start_date": start_dt,
                "end_date": end_dt,
                "contract_description": desc,
                "source_url": portal.endpoint_url,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), VENDOR_CHECKBOOKS_SCHEMA)
    df = pd.DataFrame(records)
    clean_df = sanitize_vendor_frame(df)
    return apply_arrow_schema(clean_df, VENDOR_CHECKBOOKS_SCHEMA)


def fetch_portal_vendor_rows(
    portal: SocrataCheckbookPortal,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Query one Socrata open-checkbook portal with server-side vendor LIKE filtering."""
    assert_tier_a_url_safe(portal.endpoint_url)
    assert_not_legistar_url(portal.endpoint_url)
    where_clause = build_vendor_soql_where(portal.vendor_column)
    logger.info(
        f"Fetching Socrata election vendor rows from {portal.portal_id}: {portal.endpoint_url}"
    )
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


def build_vendor_checkbooks(
    data_dir: Path | None = None,
    *,
    portals: Sequence[SocrataCheckbookPortal] = SOCRATA_PORTALS,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> VendorCheckbooksBuildResult:
    """Harvest Socrata open checkbooks and emit `election_vendor_checkbooks.parquet`."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)

    eff_transport = blocked_network_transport() if offline else transport
    frames: list[pd.DataFrame] = []
    source_urls: list[str] = []
    raw_shas: dict[str, str] = {}
    portal_counts: dict[str, int] = {}

    for portal in portals:
        assert_tier_a_url_safe(portal.endpoint_url)
        assert_not_legistar_url(portal.endpoint_url)
        source_urls.append(portal.endpoint_url)
        raw_path = eff_raw_dir / f"{portal.portal_id}.json"

        if offline:
            if not raw_path.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {raw_path}."
                )
            raw_rows = json.loads(raw_path.read_text(encoding="utf-8"))
        elif raw_path.is_file() and raw_path.stat().st_size > 0 and transport is None:
            raw_rows = json.loads(raw_path.read_text(encoding="utf-8"))
        else:
            raw_rows = fetch_portal_vendor_rows(
                portal,
                transport=eff_transport,
                timeout=timeout,
            )
            # Strip obvious staff PII keys before even writing raw staging JSON on disk.
            stripped_raw = [
                {
                    k: v
                    for k, v in row.items()
                    if not re.search(
                        r"(^|_)(contact|email|phone|tel|fax|vendor_address|poc)",
                        str(k),
                        re.IGNORECASE,
                    )
                }
                for row in raw_rows
            ]
            write_text_atomic(json.dumps(stripped_raw, indent=2, sort_keys=True) + "\n", raw_path)

        raw_shas[raw_path.name] = file_sha256(raw_path)
        frame = parse_portal_rows(portal, raw_rows)
        portal_counts[portal.portal_id] = len(frame)
        if not frame.empty:
            frames.append(frame)

    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), VENDOR_CHECKBOOKS_SCHEMA)
    )
    if not combined.empty:
        bases_seen = set(combined["award_or_paid_basis"].dropna().astype(str).tolist())
        bad_bases = sorted(bases_seen - VALID_AWARD_OR_PAID_BASES)
        if bad_bases:
            raise ValueError(f"Invalid award_or_paid_basis values: {bad_bases}")
        dup_mask = combined.duplicated(subset=["record_uid"], keep=False)
        if dup_mask.any():
            raise ValueError("Duplicate record_uid detected in election_vendor_checkbooks.")
        combined = combined.sort_values(
            by=["source_portal", "fiscal_year", "vendor_canonical", "record_uid"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)

    # Mandatory positive column allowlist projection immediately before Parquet write.
    combined = sanitize_vendor_frame(combined)
    combined = apply_arrow_schema(combined, VENDOR_CHECKBOOKS_SCHEMA)

    basis_counts = (
        {
            str(k): int(v)
            for k, v in combined["award_or_paid_basis"].value_counts(dropna=True).items()
        }
        if not combined.empty
        else {}
    )
    vendor_counts = (
        {str(k): int(v) for k, v in combined["vendor_canonical"].value_counts(dropna=True).items()}
        if not combined.empty
        else {}
    )

    out_pq, out_rec = write_parquet_with_receipt(
        combined,
        eff_out_dir / "election_vendor_checkbooks.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "portal_row_counts": portal_counts,
            "basis_row_counts": basis_counts,
            "vendor_row_counts": vendor_counts,
        },
    )
    verify_parquet_receipt(out_pq)
    out_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(out_pq, RAW_V1_VENDOR_CHECKBOOKS_SPEC),
        out_pq.with_suffix(".odcs.json"),
    )

    logger.success(
        f"Built election vendor checkbooks: {len(combined)} rows "
        f"(portals={portal_counts}, bases={basis_counts}) -> {out_pq}"
    )
    return VendorCheckbooksBuildResult(
        paths=paths,
        parquet_path=out_pq,
        receipt_path=out_rec,
        odcs_path=out_odcs,
        row_count=len(combined),
        portal_row_counts=portal_counts,
        basis_row_counts=basis_counts,
        vendor_row_counts=vendor_counts,
        raw_sha256=raw_shas,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Harvest Socrata open checkbooks for canonical election vendors."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--output-dir", type=Path, default=None, help="Override Parquet output dir."
    )
    parser.add_argument("--raw-dir", type=Path, default=None, help="Override raw JSON staging dir.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw JSON offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_vendor_checkbooks(
        args.data_dir,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "BLOCKED_WAF_HOSTS",
    "CANONICAL_VENDOR_RULES",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "PORTALS_BY_ID",
    "RAW_V1_VENDOR_CHECKBOOKS_SPEC",
    "SOCRATA_PORTALS",
    "SOCRATA_VENDOR_LIKE_STEMS",
    "SUBDIR",
    "VALID_AWARD_OR_PAID_BASES",
    "VENDOR_CHECKBOOKS_ALLOWLIST",
    "VENDOR_CHECKBOOKS_SCHEMA",
    "AwardOrPaidBasis",
    "SocrataCheckbookPortal",
    "VendorCheckbooksBuildResult",
    "assert_not_legistar_url",
    "build_vendor_checkbooks",
    "build_vendor_soql_where",
    "main",
    "match_canonical_election_vendor",
    "parse_portal_rows",
    "sanitize_vendor_frame",
]
