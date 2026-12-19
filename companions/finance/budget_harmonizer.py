"""Tier C pure-8-dep L2/L3 harmonizer for county election budgets and vendor contract pricing.

Harmonizes audited local election finance records and vendor checkbooks into two ODCS v3.2.0
Arrow-typed tables without adding any dependency outside the 8 pinned runtime packages:

1. ``county_election_budgets_harmonized.parquet``:
   - Combines Mohr et al. General Finance (``mohr_general``), Mohr MIT Operating/Capital
     (``mohr_mit_opcap``), California State Controller (``ca_sco``), and State Comptrollers
     (``ny_osc_st3`` election-only ST-3, ``wi_dor_cmreb`` county-only general-admin proxy,
     ``ct_opm_ucoa`` Planning Region general-admin proxy).
   - Strictly separates ``coa_scope_grade`` in
     ``{"election_only", "clerk_elections_bundled", "general_admin_proxy"}``,
     ``spend_basis`` in ``{"actual_expenditure", "adopted_budget"}``,
     ``cost_class`` in ``{"operating", "capital", "debt_service", "split_op_cap", "unsplit"}``,
     and ``revenue_source``.
   - Joins Census ALFIN Individual Units (``alfin_county_units.parquet``, strictly
     ``coa_scope_grade="general_admin_proxy"``) solely as a county fiscal-capacity denominator
     (``alfin_code89_general_gov_usd``, ``alfin_total_direct_exp_usd``,
     ``election_share_of_county_budget``) with zero imputed national county election dollars.
   - Computes 4-year cycle-smoothed per-active-voter operating spend (EAVS ``A1b``
     ``regist_actv``) and per-federal-general-ballot operating spend (sum of 2 biennial
     federal general EAVS ``F1a`` ``turnout_tot`` cycles, explicitly documenting omission of
     odd-year local and primary ballots).
   - Enforces accounting integrity guards:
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

2. ``election_vendor_contracts_pricing.parquet``:
   - Normalizes ``election_vendor_checkbooks.parquet`` (including San Francisco
     ``LIBERTY VOTE`` -> ``DOMINION`` continuity rows while retaining ``vendor_raw`` verbatim).
   - Strictly keeps ``annual_cash_disbursement`` disjoint from ``contract_ceiling_award`` via
     ``usd_basis``.
   - Computes single-county per-registered-voter benchmark rates from EAVS ``regist_tot``
     (falling back to ``regist_actv``), while cleanly documenting multi-county New York City
     (Census PLACE ``3651000``, 5 boroughs) with null ``county_fips_2022`` and null
     single-county per-voter rate.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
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
        "wa_sao_fit",
        "cafr_tablevision",
    }
)
VALID_COA_SCOPE_GRADES: frozenset[str] = frozenset(
    {"election_only", "clerk_elections_bundled", "general_admin_proxy"}
)
VALID_SPEND_BASES: frozenset[str] = frozenset({"actual_expenditure", "adopted_budget"})
VALID_COST_CLASSES: frozenset[str] = frozenset(
    {"operating", "capital", "debt_service", "split_op_cap", "unsplit"}
)
VALID_REVENUE_SOURCES: frozenset[str] = frozenset(
    {"county_general", "state_reimbursement", "hava_federal", "private_grant", "unsplit"}
)
VALID_USD_BASES: frozenset[str] = frozenset(
    {"annual_cash_disbursement", "contract_ceiling_award", "purchase_order_encumbrance"}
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
        "ESS",
        "HART_INTERCIVIC",
        "CLEAR_BALLOT",
        "UNISYN",
        "KNOWINK",
        "TENEX",
        "RUNBECK",
        "DEMTECH",
        "BPRO",
        "OTHER_ELECTION_VENDOR",
    }
)

_CHECKBOOK_BASIS_MAP: dict[str, str] = {
    "cash_disbursement": "annual_cash_disbursement",
    "annual_cash_disbursement": "annual_cash_disbursement",
    "contract_ceiling_award": "contract_ceiling_award",
    "purchase_order_encumbrance": "purchase_order_encumbrance",
}

NYC_MULTI_COUNTY_FIPS: str = "3651000"
NYC_BOROUGH_COUNTY_FIPS: tuple[str, ...] = ("36005", "36047", "36061", "36081", "36085")
NYC_MULTI_COUNTY_NOTE: str = (
    "Multi-county 5-borough city (FIPS 36005, 36047, 36061, 36081, 36085); "
    "county_fips_2022 and single-county per-registered-voter benchmark intentionally null."
)

CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)
NEW_ENGLAND_MUNI_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT"})
INDEPENDENT_CITY_COUNTY_EQUIV_STATES: frozenset[str] = frozenset({"VA", "MO", "MD", "NV", "DC"})

_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
_EPB_RE = re.compile(r"\b(?:POLL\s*BOOK|POLLBOOK|POLLPAD|EPB)\b", re.IGNORECASE)
_BALLOT_TRACK_RE = re.compile(
    r"\b(?:BALLOT\s*TRACK|BALLOTTRAX|INTELLIGENT\s*MAIL)\b", re.IGNORECASE
)
_VOTER_REG_RE = re.compile(
    r"\b(?:VOTER\s*REG|VRDB|TOTALVOTE|REGISTRATION\s+SYSTEM)\b", re.IGNORECASE
)
_MAIL_PRINT_SORT_RE = re.compile(
    r"\b(?:BALLOT\s*SORT|AGILIS|VOTE[\s-]+BY[\s-]+MAIL|BALLOT\s+FULFILLMENT|"
    r"BALLOT\s+KITS|SCANNABLE\s+(?:ELECTION\s+)?BALLOTS|POLL\s+SITE\s+BALLOTS|"
    r"PRINTING:\s*SCANNABLE|DROP\s*BOX|DROPBOX|SENTINEL\s+SECURE\s+SMART|MAILING|ENVELOPE)\b",
    re.IGNORECASE,
)
_MAINT_LIC_RE = re.compile(
    r"\b(?:MAINT|SUPPORT|LICENS|SOFTWARE|REPAIR|RENTAL|SYSTEMS\s+CONSULTING|"
    r"PROFESSIONAL\s+SERVICES)\b",
    re.IGNORECASE,
)
_VOTING_SYS_RE = re.compile(
    r"\b(?:TABULAT|VOTING\s+MACHINE|VOTING\s+SYSTEM|ELECTION\s+EQUIPMENT|"
    r"EQUIPMENT\s+PURCHASE|SPARE\s+PARTS|SCANNER|BALLOT\s+MARKING|"
    r"MINOR\s+DATA\s+PROCESSING\s+EQUIP|OFFICE\s+EQUIPMENT)\b",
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
)

COUNTY_ELECTION_BUDGETS_HARMONIZED_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in COUNTY_ELECTION_BUDGETS_HARMONIZED_SCHEMA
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
)

ELECTION_VENDOR_CONTRACTS_PRICING_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in ELECTION_VENDOR_CONTRACTS_PRICING_SCHEMA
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
                    "including CT Planning Regions 09110-09190)."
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
            "Never compare single-year county spending without 4-year cycle smoothing "
            "(Mohr et al. 2019; 2024); capital equipment buys create 5x-10x single-year spikes.",
            "Never pool clerk_elections_bundled or general_admin_proxy rows with election_only "
            "counties in headline rankings; filter strictly on is_headline_comparable == True.",
            "Census ALFIN pools elections inside Function Code 89 (General Government NEC) and "
            "serves strictly as a county fiscal-capacity denominator "
            "(alfin_code89_general_gov_usd, alfin_total_direct_exp_usd, "
            "election_share_of_county_budget) with zero imputed national county election dollars.",
            "eavs_fed_general_ballots_4yr sums 2 biennial federal-general EAVS F1a cycles in "
            "[Year-3, Year] and explicitly omits odd-year local and primary ballots that still "
            "drive county outlays.",
            "NY OSC ST-3 operating and capital rows are pivoted into one county-year row without "
            "double-counting total_jurisdiction_expenditure_usd or county-wide debt service; "
            "WI DOR CMREB retains county-government rows only to avoid county+muni double-count.",
            "Upstream Mohr MIT 2017 Grant NY rows exhibit shifted operating/capital subcolumns "
            "(elections_empl_bnfts matches NY OSC A14502 capital on 156/157 rows), so "
            "mohr_mit_opcap NY rows remain cost_class='unsplit' and ny_osc_st3 supplies "
            "authoritative NY operating/capital splits.",
        ),
        description=(
            "Harmonized L2/L3 county election administration expenditures with strict Chart of "
            "Accounts scope grading, 4-year cycle-smoothed per-active-voter and "
            "per-federal-general-ballot operating metrics, and Census ALFIN fiscal-capacity "
            "context denominators."
        ),
        physical_name="county_election_budgets_harmonized.parquet",
        tags=("finance", "budgets", "harmonized", "cycle4", "alfin_denominator"),
    ),
    "election_vendor_contracts_pricing": DatasetSpec(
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
            "Never sum contract_ceiling_award rows with annual_cash_disbursement rows; filter "
            "strictly on usd_basis before aggregating vendor_contract_usd.",
            "Positive column allowlist projection strips upstream staff/contact columns prior "
            "to Parquet write.",
            "San Francisco LIBERTY VOTE USA INC vouchers (2025 Dominion Voting Systems rebrand) "
            "map to vendor_canonical='DOMINION' while retaining exact vendor_raw strings.",
            "Single-county per-registered-voter benchmark rates (vendor_usd_per_registered_voter) "
            "are computed only for single-county checkbooks; multi-county New York City "
            "(jurisdiction_fips='3651000', spanning 5 boroughs) keeps county_fips_2022 and "
            "single-county per-voter rate null with explicit multi_county_note documentation.",
            "Akamai-blocked webapi.legistar.com is excluded and never bypassed.",
        ),
        description=(
            "Normalized L3 election vendor contract pricing and open-checkbook disbursement "
            "table with disjoint usd_basis accounting, canonical vendor and product "
            "classification, and single-county per-registered-voter benchmark rates."
        ),
        physical_name="election_vendor_contracts_pricing.parquet",
        tags=("finance", "vendors", "pricing", "contracts", "checkbooks"),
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

    bridge_sub = eavs_geo_bridge_df[["eavs_row_id", "county_fips_2022"]].drop_duplicates(
        subset=["eavs_row_id"]
    )
    merged = eavs_timeseries_df[ts_cols].merge(bridge_sub, on="eavs_row_id", how="inner")
    merged["county_fips_2022"] = merged["county_fips_2022"].map(_clean_fips5)
    merged = merged[merged["county_fips_2022"].notna()].copy()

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

    both_turnout_mail = grouped["_turnout_mail"].notna() | grouped["_turnout_allmail"].notna()
    fallback_mail = (
        grouped["_turnout_mail"].fillna(0.0) + grouped["_turnout_allmail"].fillna(0.0)
    ).where(both_turnout_mail, np.nan)
    mail_num = grouped["_mail_count"].where(grouped["_mail_count"].notna(), fallback_mail)
    grouped["eavs_mail_share"] = (mail_num / grouped["eavs_turnout_tot"]).clip(0.0, 1.0)
    return grouped.drop(columns=["_turnout_mail", "_turnout_allmail", "_mail_count"])


def attach_eavs_cycle_denominators(
    df: pd.DataFrame,
    eavs_county_df: pd.DataFrame | None,
) -> pd.DataFrame:
    """Attach cycle-year EAVS active voters (A1b) and 4-year federal-general ballots (F1a)."""
    out = df.copy()
    if eavs_county_df is None or eavs_county_df.empty or out.empty:
        out["eavs_active_voters"] = np.nan
        out["eavs_fed_general_ballots_4yr"] = np.nan
        return out

    ev = eavs_county_df.copy()
    ev["Year"] = _to_int64_nullable(ev["Year"])
    ev = ev[ev["Year"].notna() & ev["county_fips_2022"].notna()].copy()
    if ev.empty:
        out["eavs_active_voters"] = np.nan
        out["eavs_fed_general_ballots_4yr"] = np.nan
        return out

    available_years = sorted(int(y) for y in ev["Year"].dropna().unique())
    min_ev_yr, max_ev_yr = available_years[0], available_years[-1]

    actv_lookup: dict[tuple[int, str], float] = {}
    turn_lookup: dict[tuple[int, str], float] = {}
    for row in ev.itertuples(index=False):
        key = (int(row.Year), str(row.county_fips_2022))
        actv = getattr(row, "eavs_active_voters", np.nan)
        turn = getattr(row, "eavs_turnout_tot", np.nan)
        if pd.notna(actv) and float(actv) > 0.0:
            actv_lookup[key] = float(actv)
        if pd.notna(turn) and float(turn) > 0.0:
            turn_lookup[key] = float(turn)

    actv_vals: list[float] = []
    ballot4_vals: list[float] = []
    for yr_raw, fips_raw in zip(out["Year"], out["county_fips_2022"], strict=True):
        if pd.isna(yr_raw) or pd.isna(fips_raw):
            actv_vals.append(float("nan"))
            ballot4_vals.append(float("nan"))
            continue
        yr = int(yr_raw)
        fips = str(fips_raw)

        # Match exact even year or nearest prior even EAVS year within 2 years.
        match_yr = yr if yr % 2 == 0 else yr - 1
        if match_yr > max_ev_yr and (match_yr - max_ev_yr) <= 2:
            match_yr = max_ev_yr
        if min_ev_yr <= match_yr <= max_ev_yr:
            actv_vals.append(actv_lookup.get((match_yr, fips), float("nan")))
        else:
            actv_vals.append(float("nan"))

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
    return out


def prepare_alfin_county_denominator(alfin_df: pd.DataFrame) -> pd.DataFrame:
    """Normalize ALFIN county fiscal-capacity denominator (strictly general_admin_proxy)."""
    if alfin_df.empty:
        return pd.DataFrame(
            columns=[
                "Year",
                "county_fips_2022",
                "alfin_code89_general_gov_usd",
                "alfin_total_direct_exp_usd",
                "alfin_survey_kind",
            ]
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

    has_cg = (
        df["has_county_gov"].fillna(False).astype(bool)
        if "has_county_gov" in df.columns
        else pd.Series(False, index=df.index)
    )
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

    # Prefer county-government-only totals where a county government exists so sampled cities
    # never distort county budget share; fall back to all-local-units only where has_county_gov
    # is False (e.g., CT Planning Regions, DC, independent cities, consolidated city-counties).
    c89 = pd.Series(np.where(has_cg, cg_c89, all_c89), index=df.index, dtype="float64")
    tot = pd.Series(np.where(has_cg, cg_tot, all_tot), index=df.index, dtype="float64")
    c89 = c89.where(c89 >= 0.0, np.nan)
    tot = tot.where(tot > 0.0, np.nan)

    out = pd.DataFrame(
        {
            "Year": df["Year"].astype("Int64"),
            "county_fips_2022": df["county_fips_2022"].astype(str),
            "alfin_code89_general_gov_usd": c89,
            "alfin_total_direct_exp_usd": tot,
            "alfin_survey_kind": (
                df["alfin_survey_kind"].map(clean_opt_str_scalar)
                if "alfin_survey_kind" in df.columns
                else None
            ),
        }
    )
    return out.drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")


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
            "spend_basis",
            "cost_class",
            "revenue_source",
            "election_spend_total_usd",
            "election_spend_operating_usd",
            "election_spend_capital_usd",
            "election_spend_debt_usd",
            "sum_check_verified",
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

    return pd.DataFrame(
        {
            "Year": sub["Year"].astype("Int64"),
            "fiscal_year": sub["Year"].astype("Int64"),
            "State_Abbr": sub["State_Abbr"].astype(str),
            "county_fips_2022": sub["county_fips_2022"].astype(str),
            "county_fips_2020": fips20,
            "county_name": cname,
            "source_system": "mohr_general",
            "coa_scope_grade": "election_only",
            "spend_basis": "actual_expenditure",
            "cost_class": "unsplit",
            "revenue_source": "unsplit",
            "election_spend_total_usd": sub["total_expenditure"].astype("float64"),
            "election_spend_operating_usd": np.nan,
            "election_spend_capital_usd": np.nan,
            "election_spend_debt_usd": np.nan,
            "sum_check_verified": False,
        }
    )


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

    # Exclude partial New England municipal rows (MA, ME) and blank rows with no spending figures.
    has_any_spend = (
        df["elect_tot_expnd"].notna() | df["operating_total"].notna() | df["capital_total"].notna()
    )
    keep = (
        df["Year"].notna()
        & df["State_Abbr"].notna()
        & df["county_fips_2022"].notna()
        & ~df["State_Abbr"].isin({"MA", "ME"})
        & has_any_spend
    )
    if valid_county_fips is not None:
        keep = keep & df["county_fips_2022"].isin(valid_county_fips)

    sub = df.loc[keep].copy()
    if sub.empty:
        return _empty_harmonized_stage_frame()

    # WI in mohr_mit_opcap stores nested municipal+county election rows; only retain years
    # covering all 72 WI counties (2016) aggregated to county grain, dropping partial-FIPS years.
    wi_mask = sub["State_Abbr"] == "WI"
    wi_part = sub.loc[wi_mask].copy()
    non_wi = sub.loc[~wi_mask].copy()

    rows: list[dict[str, Any]] = []

    if not wi_part.empty:
        wi_yr_counties = wi_part.groupby("Year")["county_fips_2022"].nunique()
        full_wi_years = set(wi_yr_counties[wi_yr_counties >= 72].index.tolist())
        wi_full = wi_part[wi_part["Year"].isin(full_wi_years)].copy()
        if not wi_full.empty:
            wi_agg = wi_full.groupby(
                ["Year", "State_Abbr", "county_fips_2022"], as_index=False, sort=True
            ).agg(
                county_fips_2020=("county_fips_2020", "first"),
                elect_tot_expnd=("elect_tot_expnd", lambda s: float(s.sum(min_count=1))),
            )
            for r in wi_agg.itertuples(index=False):
                if pd.isna(r.elect_tot_expnd) or float(r.elect_tot_expnd) < 0.0:
                    continue
                rows.append(
                    {
                        "Year": int(r.Year),
                        "fiscal_year": int(r.Year),
                        "State_Abbr": "WI",
                        "county_fips_2022": str(r.county_fips_2022),
                        "county_fips_2020": clean_opt_str_scalar(r.county_fips_2020),
                        "county_name": None,
                        "source_system": "mohr_mit_opcap",
                        "coa_scope_grade": "election_only",
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "unsplit",
                        "election_spend_total_usd": float(r.elect_tot_expnd),
                        "election_spend_operating_usd": float("nan"),
                        "election_spend_capital_usd": float("nan"),
                        "election_spend_debt_usd": float("nan"),
                        "sum_check_verified": False,
                    }
                )

    if not non_wi.empty:
        # Remove exact duplicates (e.g., MI Wexford) and deterministically deduplicate rare
        # upstream conflicting county-year rows (preferring populated op/cap, then lowest total).
        non_wi["_has_op"] = non_wi["operating_total"].notna().astype(int)
        non_wi["_county_str"] = (
            non_wi["county"].map(clean_opt_str_scalar).fillna("")
            if "county" in non_wi.columns
            else ""
        )
        non_wi = non_wi.sort_values(
            ["Year", "State_Abbr", "county_fips_2022", "_has_op", "elect_tot_expnd", "_county_str"],
            ascending=[True, True, True, False, True, True],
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

            tot = float(r.elect_tot_expnd) if pd.notna(r.elect_tot_expnd) else float("nan")
            op = float("nan")
            cap = float("nan")
            debt = float("nan")
            coa_grade = "election_only"
            cost_class = "unsplit"
            sum_ok = False

            # NJ unsplit county clerk rows bundle non-election clerk operations.
            if st == "NJ" and pd.notna(r.county_clerk_election_no_breakdown):
                coa_grade = "clerk_elections_bundled"
                if pd.isna(tot):
                    tot = float(r.county_clerk_election_no_breakdown)
            elif st == "CA" and pd.notna(r.operating_total):
                op_c = float(r.operating_total)
                cap_c = float(r.capital_total) if pd.notna(r.capital_total) else 0.0
                if pd.isna(tot):
                    tot = op_c + cap_c
                tol = max(1.0, 0.01 * abs(tot))
                if op_c >= 0.0 and cap_c >= 0.0 and abs((op_c + cap_c) - tot) <= tol:
                    op, cap = op_c, cap_c
                    cost_class = "split_op_cap"
                    sum_ok = True
            elif st == "NC" and pd.notna(r.elect_op):
                op_c = float(r.elect_op)
                cap_c = (float(r.elect_const) if pd.notna(r.elect_const) else 0.0) + (
                    float(r.elect_fixed) if pd.notna(r.elect_fixed) else 0.0
                )
                if pd.isna(tot):
                    tot = op_c + cap_c
                tol = max(1.0, 0.01 * abs(tot))
                if op_c >= 0.0 and cap_c >= 0.0 and abs((op_c + cap_c) - tot) <= tol:
                    op, cap = op_c, cap_c
                    cost_class = "split_op_cap"
                    sum_ok = True
            elif st == "FL" and pd.notna(r.operating_expenditure) and pd.notna(r.personal_services):
                # Reconstruct full FL operating spend: personal_services + operating_expenditure.
                op_c = float(r.personal_services) + float(r.operating_expenditure)
                cap_c = float(r.capital_outlay) if pd.notna(r.capital_outlay) else 0.0
                debt_c = float(r.debt_service) if pd.notna(r.debt_service) else 0.0
                if pd.isna(tot):
                    tot = op_c + cap_c + debt_c
                tol = max(1.0, 0.05 * abs(tot))
                if op_c >= 0.0 and cap_c >= 0.0 and abs((op_c + cap_c + debt_c) - tot) <= tol:
                    op, cap = op_c, cap_c
                    debt = debt_c if pd.notna(r.debt_service) else float("nan")
                    cost_class = "split_op_cap"
                    sum_ok = True
            elif (
                st == "NV" and pd.notna(r.salaries_and_wages) and pd.notna(r.services_and_supplies)
            ):
                op_c = (
                    float(r.salaries_and_wages)
                    + (float(r.employee_benefits) if pd.notna(r.employee_benefits) else 0.0)
                    + float(r.services_and_supplies)
                )
                cap_c = float(r.capital_outlay_b) if pd.notna(r.capital_outlay_b) else 0.0
                if pd.isna(tot):
                    tot = op_c + cap_c
                tol = max(1.0, 0.05 * abs(tot))
                if op_c >= 0.0 and cap_c >= 0.0 and abs((op_c + cap_c) - tot) <= tol:
                    op, cap = op_c, cap_c
                    cost_class = "split_op_cap"
                    sum_ok = True
            elif st == "NM" and pd.notna(r.salaries) and pd.notna(r.operating):
                op_c = float(r.salaries) + float(r.operating)
                cap_c = 0.0
                if pd.isna(tot):
                    tot = op_c
                tol = max(1.0, 0.01 * abs(tot))
                if op_c >= 0.0 and abs(op_c - tot) <= tol:
                    op, cap = op_c, cap_c
                    cost_class = "split_op_cap"
                    sum_ok = True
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
                    "spend_basis": "actual_expenditure",
                    "cost_class": cost_class,
                    "revenue_source": "unsplit",
                    "election_spend_total_usd": tot,
                    "election_spend_operating_usd": op,
                    "election_spend_capital_usd": cap,
                    "election_spend_debt_usd": debt,
                    "sum_check_verified": sum_ok,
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
        fund_sum = df[fund_cols].apply(_to_float_series).fillna(0.0).sum(axis=1)
        sum_ok = (fund_sum - df["total_election_expenditure"]).abs() <= 1.0
    else:
        sum_ok = pd.Series(True, index=df.index)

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
            "spend_basis": "actual_expenditure",
            "cost_class": "unsplit",
            "revenue_source": "county_general",
            "election_spend_total_usd": sub["total_election_expenditure"].astype("float64"),
            "election_spend_operating_usd": np.nan,
            "election_spend_capital_usd": np.nan,
            "election_spend_debt_usd": debt_s.loc[sub.index].astype("float64"),
            "sum_check_verified": sum_ok.loc[sub.index].astype(bool),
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
        tot_elec = (0.0 if pd.isna(op_val) else op_val) + (0.0 if pd.isna(cap_val) else cap_val)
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
                        "sum_check_verified": True,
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
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "unsplit",
                        "election_spend_total_usd": wi_raw["reported_amount_usd"].astype("float64"),
                        "election_spend_operating_usd": np.nan,
                        "election_spend_capital_usd": np.nan,
                        "election_spend_debt_usd": np.nan,
                        "sum_check_verified": True,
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
            ct_agg = ct_raw.groupby(["Year", "county_fips_2022"], as_index=False, sort=True).agg(
                reported_amount_usd=("reported_amount_usd", "sum"),
            )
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
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "unsplit",
                        "election_spend_total_usd": ct_agg["reported_amount_usd"].astype("float64"),
                        "election_spend_operating_usd": np.nan,
                        "election_spend_capital_usd": np.nan,
                        "election_spend_debt_usd": np.nan,
                        "sum_check_verified": True,
                    }
                )
            )

    if not parts:
        return _empty_harmonized_stage_frame()
    return pd.concat(parts, ignore_index=True)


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
    out = out.sort_values([*series_cols, "Year"]).reset_index(drop=True)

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

        for idx, yr_raw in zip(grp.index, grp["Year"], strict=True):
            yr = int(yr_raw)
            win = range(yr - 3, yr + 1)
            win_start[idx] = yr - 3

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

    out["cycle4_operating_spend_per_active_voter"] = (
        out["cycle4_operating_spend_usd"] / 4.0
    ) / actv
    out["cycle4_operating_spend_per_fed_general_ballot"] = (
        out["cycle4_operating_spend_usd"] / ballots4
    )
    out["cycle4_total_spend_per_active_voter"] = (
        (out["cycle4_total_spend_usd"] / 4.0) / actv
    ).where(not_proxy, np.nan)

    out["is_headline_comparable"] = (
        (out["coa_scope_grade"] == "election_only")
        & (out["spend_basis"] == "actual_expenditure")
        & (out["cycle4_years_observed"] == 4)
        & out["cycle4_total_spend_usd"].notna()
        & (out["cycle4_total_spend_usd"] > 0.0)
    )
    return out


def build_county_election_budgets_harmonized(
    *,
    mohr_general_df: pd.DataFrame | None = None,
    mohr_opcap_df: pd.DataFrame | None = None,
    ca_sco_df: pd.DataFrame | None = None,
    state_comptrollers_df: pd.DataFrame | None = None,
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
    if mohr_general_df is not None and not mohr_general_df.empty:
        stages.append(harmonize_mohr_general(mohr_general_df, valid_county_fips=valid_fips))
    if mohr_opcap_df is not None and not mohr_opcap_df.empty:
        stages.append(harmonize_mohr_mit_opcap(mohr_opcap_df, valid_county_fips=valid_fips))
    if ca_sco_df is not None and not ca_sco_df.empty:
        stages.append(harmonize_ca_sco(ca_sco_df))
    if state_comptrollers_df is not None and not state_comptrollers_df.empty:
        stages.append(harmonize_state_comptrollers(state_comptrollers_df))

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

    # Enforce strict COA scope invariants before denominator joins.
    if not combined.empty:
        non_elec = combined["coa_scope_grade"] != "election_only"
        combined.loc[non_elec, "election_spend_operating_usd"] = np.nan
        combined.loc[non_elec, "election_spend_capital_usd"] = np.nan
        unsplit = combined["cost_class"] == "unsplit"
        combined.loc[unsplit, "election_spend_operating_usd"] = np.nan
        combined.loc[unsplit, "election_spend_capital_usd"] = np.nan

    # Attach ALFIN fiscal-capacity context denominator strictly on exact (Year, county_fips_2022).
    if alfin_units_df is not None and not alfin_units_df.empty and not combined.empty:
        alfin_denom = prepare_alfin_county_denominator(alfin_units_df)
        combined = combined.merge(alfin_denom, on=["Year", "county_fips_2022"], how="left")
    else:
        combined["alfin_code89_general_gov_usd"] = np.nan
        combined["alfin_total_direct_exp_usd"] = np.nan
        combined["alfin_survey_kind"] = None

    # Compute election_share_of_county_budget ONLY for election_only rows.
    elec_only = combined["coa_scope_grade"] == "election_only"
    alfin_tot = _to_float_series(combined["alfin_total_direct_exp_usd"]).where(
        lambda s: s > 0.0, np.nan
    )
    combined["election_share_of_county_budget"] = (
        _to_float_series(combined["election_spend_total_usd"]) / alfin_tot
    ).where(elec_only, np.nan)

    # Attach EAVS active voters and 4-year federal general ballots, then compute 4-year metrics.
    combined = attach_eavs_cycle_denominators(combined, eavs_county_df)
    combined = compute_cycle4_metrics(combined)

    # Validate enums and primary key uniqueness before projection.
    pk_cols = list(DATASET_SPECS["county_election_budgets_harmonized"].primary_key)
    if not combined.empty:
        for col, valid in (
            ("source_system", VALID_SOURCE_SYSTEMS),
            ("coa_scope_grade", VALID_COA_SCOPE_GRADES),
            ("spend_basis", VALID_SPEND_BASES),
            ("cost_class", VALID_COST_CLASSES),
            ("revenue_source", VALID_REVENUE_SOURCES),
        ):
            bad = set(combined[col].dropna().unique()) - valid
            if bad:
                raise ValueError(f"Invalid {col} values in harmonized budgets: {sorted(bad)}")
        if combined[pk_cols].isna().any().any():
            raise ValueError(f"Null primary key values detected in {pk_cols}.")
        dups = int(combined.duplicated(subset=pk_cols).sum())
        if dups > 0:
            raise ValueError(f"Duplicate primary keys ({dups} rows) in harmonized budgets.")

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
) -> str:
    """Deterministically classify a vendor checkbook row into a controlled product_category."""
    text = " ".join(
        p for p in (contract_description, fund_category, department) if p and str(p).strip()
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


def build_election_vendor_contracts_pricing(
    checkbooks_df: pd.DataFrame,
    *,
    eavs_county_df: pd.DataFrame | None = None,
    dim_county_2022_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build normalized L3 ``election_vendor_contracts_pricing`` from vendor checkbooks."""
    if checkbooks_df.empty:
        empty = pd.DataFrame(columns=list(ELECTION_VENDOR_CONTRACTS_PRICING_ALLOWLIST))
        return apply_arrow_schema(empty, ELECTION_VENDOR_CONTRACTS_PRICING_SCHEMA)

    valid_fips: set[str] | None = None
    if dim_county_2022_df is not None and not dim_county_2022_df.empty:
        valid_fips = set(dim_county_2022_df["county_fips_2022"].map(_clean_fips5).dropna().tolist())

    # Build nearest-EAVS-year registered voter lookup for single-county checkbooks.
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

    def _lookup_registered_voters(yr: int | None, fips22: str | None) -> float:
        if yr is None or fips22 is None or not ev_years:
            return float("nan")
        # Nearest even EAVS cycle year (preferring prior even year on odd fiscal years, clamped
        # within 4 years so FY2025-FY2027 SF vouchers still benchmark against EAVS 2024).
        target = yr if yr % 2 == 0 else yr - 1
        candidates = sorted(ev_years, key=lambda y: (abs(y - target), -y))
        best = candidates[0]
        if abs(best - yr) > 4:
            return float("nan")
        return reg_lookup.get((best, fips22), float("nan"))

    rows: list[dict[str, Any]] = []
    for row in checkbooks_df.itertuples(index=False):
        raw_basis = clean_opt_str_scalar(getattr(row, "award_or_paid_basis", None))
        if raw_basis is None or raw_basis not in _CHECKBOOK_BASIS_MAP:
            raise ValueError(f"Unsupported award_or_paid_basis in checkbooks: {raw_basis!r}")
        usd_basis = _CHECKBOOK_BASIS_MAP[raw_basis]

        vendor_canonical = clean_opt_str_scalar(getattr(row, "vendor_canonical", None))
        if vendor_canonical is None or vendor_canonical not in VALID_VENDOR_CANONICAL:
            vendor_canonical = "OTHER_ELECTION_VENDOR"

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
            NYC_MULTI_COUNTY_NOTE
            if is_nyc
            else (
                "Multi-county or statewide jurisdiction; county_fips_2022 and single-county "
                "per-registered-voter benchmark intentionally null."
                if is_multi
                else None
            )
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
        amt_raw = getattr(row, "award_or_paid_usd", np.nan)
        amt = float(amt_raw) if pd.notna(amt_raw) else float("nan")
        start_dt = clean_opt_str_scalar(getattr(row, "start_date", None))
        end_dt = clean_opt_str_scalar(getattr(row, "end_date", None))
        src_url = clean_opt_str_scalar(getattr(row, "source_url", None))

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
        )

        reg_voters = float("nan") if is_multi else _lookup_registered_voters(yr, fips22)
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
                "unit_count": None,
                "unit_price_usd": float("nan"),
                "source_url": src_url,
                "eavs_registered_voters": reg_voters,
                "vendor_usd_per_registered_voter": usd_per_voter,
                "is_multi_county_jurisdiction": is_multi,
                "multi_county_note": multi_note,
            }
        )

    out = pd.DataFrame(rows)
    pk_cols = list(DATASET_SPECS["election_vendor_contracts_pricing"].primary_key)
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
    alfin_units_path: Path | None = None,
    vendor_checkbooks_path: Path | None = None,
    eavs_timeseries_path: Path | None = None,
    eavs_geo_bridge_path: Path | None = None,
    dim_county_2022_path: Path | None = None,
) -> BudgetHarmonizerBuildResult:
    """Build and verify both L2/L3 Dream #2 Parquet outputs with receipts and ODCS contracts."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    out_root = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root)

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
        ("alfin_county_units.parquet", alfin_units_path),
        ("election_vendor_checkbooks.parquet", vendor_checkbooks_path),
        ("timeseries.parquet", eavs_timeseries_path),
        ("eavs_geo_bridge.parquet", eavs_geo_bridge_path),
        ("dim_county_2022.parquet", dim_county_2022_path),
    ):
        if p is not None and Path(p).is_file():
            input_hashes[label] = file_sha256(Path(p))

    eavs_county_df: pd.DataFrame | None = None
    if eavs_timeseries_path is not None and eavs_geo_bridge_path is not None:
        ts_cols = [
            "eavs_row_id",
            "Year",
            "State_Abbr",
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
        gb_df = pd.read_parquet(eavs_geo_bridge_path, columns=["eavs_row_id", "county_fips_2022"])
        eavs_county_df = build_eavs_county_voter_panel(ts_df, gb_df)

    dim_df = _read_opt(dim_county_2022_path)
    budgets_df = build_county_election_budgets_harmonized(
        mohr_general_df=_read_opt(mohr_general_path),
        mohr_opcap_df=_read_opt(mohr_opcap_path),
        ca_sco_df=_read_opt(ca_sco_path),
        state_comptrollers_df=_read_opt(state_comptrollers_path),
        alfin_units_df=_read_opt(alfin_units_path),
        eavs_county_df=eavs_county_df,
        dim_county_2022_df=dim_df,
    )

    checkbooks_df = _read_opt(vendor_checkbooks_path)
    if checkbooks_df is None:
        checkbooks_df = pd.DataFrame()
    vendors_df = build_election_vendor_contracts_pricing(
        checkbooks_df,
        eavs_county_df=eavs_county_df,
        dim_county_2022_df=dim_df,
    )

    budget_sources = [
        "doi:10.7910/DVN/CSA1IL",
        "doi:10.7910/DVN/YTIS9L",
        "https://bythenumbers.sco.ca.gov/resource/uctr-c2j8.json",
        "https://wwe1.osc.state.ny.us/localgov/findata/detailedzip.cfm",
        "https://www.revenue.wi.gov/SLFReportscotvc/CMREB2024.xlsx",
        "https://data.ct.gov/resource/e2qt-k238.json",
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2022/2022_Individual_Unit_File.zip",
    ]
    vendor_sources = sorted(
        {
            str(u)
            for u in vendors_df["source_url"].dropna().unique().tolist()
            if str(u).startswith("http")
        }
    ) or ["https://data.sfgov.org/resource/n9pm-xkyq.json"]

    budgets_pq, budgets_rec = write_parquet_with_receipt(
        budgets_df,
        out_root / "county_election_budgets_harmonized.parquet",
        source_urls=budget_sources,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={
            k: v for k, v in input_hashes.items() if k != "election_vendor_checkbooks.parquet"
        },
        extra_meta={"alfin_role": "fiscal_capacity_denominator_only"},
    )
    vendors_pq, vendors_rec = write_parquet_with_receipt(
        vendors_df,
        out_root / "election_vendor_contracts_pricing.parquet",
        source_urls=vendor_sources,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={
            k: v
            for k, v in input_hashes.items()
            if k
            in {
                "election_vendor_checkbooks.parquet",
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
        vendors_pq, DATASET_SPECS["election_vendor_contracts_pricing"]
    )
    assert_odcs_arrow_parity(budgets_pq, budgets_contract)
    assert_odcs_arrow_parity(vendors_pq, vendors_contract)
    assert_concept_type_consistency([budgets_contract, vendors_contract])

    budgets_odcs = write_odcs_contract(
        budgets_contract, out_root / "county_election_budgets_harmonized.odcs.json"
    )
    vendors_odcs = write_odcs_contract(
        vendors_contract, out_root / "election_vendor_contracts_pricing.odcs.json"
    )

    source_counts = {
        str(k): int(v) for k, v in budgets_df["source_system"].value_counts().sort_index().items()
    }
    coa_counts = {
        str(k): int(v) for k, v in budgets_df["coa_scope_grade"].value_counts().sort_index().items()
    }
    basis_counts = {
        str(k): int(v) for k, v in vendors_df["usd_basis"].value_counts().sort_index().items()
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
    """CLI entrypoint for building harmonized county election budgets and vendor pricing."""
    parser = argparse.ArgumentParser(
        description="Build harmonized Dream #2 county election budgets and vendor pricing tables."
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory.")
    parser.add_argument("--mohr-general", type=Path, default=None)
    parser.add_argument("--mohr-opcap", type=Path, default=None)
    parser.add_argument("--ca-sco", type=Path, default=None)
    parser.add_argument("--state-comptrollers", type=Path, default=None)
    parser.add_argument("--alfin-units", type=Path, default=None)
    parser.add_argument("--vendor-checkbooks", type=Path, default=None)
    parser.add_argument("--eavs-timeseries", type=Path, default=None)
    parser.add_argument("--eavs-geo-bridge", type=Path, default=None)
    parser.add_argument("--dim-county-2022", type=Path, default=None)
    args = parser.parse_args(argv)
    res = build_budget_harmonizer_outputs(
        output_dir=args.output_dir,
        mohr_general_path=args.mohr_general,
        mohr_opcap_path=args.mohr_opcap,
        ca_sco_path=args.ca_sco,
        state_comptrollers_path=args.state_comptrollers,
        alfin_units_path=args.alfin_units,
        vendor_checkbooks_path=args.vendor_checkbooks,
        eavs_timeseries_path=args.eavs_timeseries,
        eavs_geo_bridge_path=args.eavs_geo_bridge,
        dim_county_2022_path=args.dim_county_2022,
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
