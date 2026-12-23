"""Mart 9 (`mart_9_vcu_jurisdictions`): Native Vote-Counting Unit (VCU) Analytical Mart.

Preserves sub-county election-authority grain across New England towns/cities/wards
(CT, MA, ME, NH, RI, VT), Wisconsin municipalities (including multi-county towns), and
Illinois/Missouri independent municipal election boards without two-hop county-rollup
approximation (NIST SP 1500-100r2 ReportingUnit separation; Wack 2019; Zhukov et al. 2023).

Design invariants:
- Runs 100% offline in Tier A (Core EAVS spine from ``cleaned/eavs_geo_bridge.parquet`` +
  ``cleaned/timeseries.parquet``); every Tier-C / companion join is gracefully optional and
  leaves columns ``NULL`` when absent.
- Never writes to ``data/processed/`` and never mutates shared external corpora; all read-time
  guards (e.g. Maine absentee footer stripping, NYT 2024 Maine county FIPS backfill) execute
  strictly in memory.
- Enforces Vermont ``VT_S_TOWN_FIPS_SHIFT`` quarantine (2014/2016/2020/2024), dynamic 4x
  pollworker statutory floor masking (MA 2022/2024), CT 2024 Windsor/Stratford purge-rate
  errata masking, RI 2020 mail return/rejection split, small-N denominator suppression
  (``denom < 30``; Kuriwaki, Lewis & Morse 2023), and DAS small-area risk tagging
  (``regist_tot < 100`` or matched block-weight flag; Kenny et al. 2021).
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
import re
from typing import Any, Literal

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from census_context.sec203 import join_sec203_to_eavs
from companions.common import (
    ConnectorTier,
    EntityGrain,
    receipt_path_for,
    write_parquet_with_receipt,
)
from companions.finance.budget_harmonizer import export_vcu_mohr_general
from companions.finance.irs_990_grants import (
    classify_irs990_government_grantee,
    normalize_irs990_muni_name,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from companions.state_admin.direct_em_me import (
    clean_me_absentee_summary_frame,
    normalize_me_municipality_name,
)
from eavs.config import resolve_data_dir
from eavs.geo_bridge import VCU_ADMIN_GRAINS, classify_vcu_admin_grain_series
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256
from eavs.provenance import load_upstream_errata
from verified_voting.audit import DRE_AGREEMENT_STATUSES

CONNECTOR_NAME: str = "vcu_mart"
MART_9_KEY: str = "mart_9_vcu_jurisdictions"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"

_VCU_GEO_RESOLUTIONS: frozenset[str] = frozenset(
    {"municipality_single_county", "multi_county", "municipal_board"}
)
_NE6_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT"})
_VT_SHIFT_YEARS: frozenset[int] = frozenset({2014, 2016, 2020, 2024})
_CT_2024_PURGE_ERRATA_CIDS: frozenset[str] = frozenset({"0900387000", "0900174190"})
_RI_2020_PWORKER_ERRATA_CIDS: frozenset[str] = frozenset({"4400549960", "4400950500", "4400377720"})
_SMALL_N_DENOM_THRESHOLD: float = 30.0
_DAS_SMALL_AREA_REGIST_THRESHOLD: float = 100.0
_PRECINCT_PRES_SOURCES: tuple[str, ...] = ("medsl_2024_official", "nyt_2024_pres")
_ME_ACCEPTED_STATUSES: frozenset[str] = frozenset({"ACT", "ACU", "ACH"})
_ME_REJECTED_STATUSES: frozenset[str] = frozenset({"REJ", "RNC"})
_PWORKER_FLOOR_MIN_UNITS: int = 10
_PWORKER_FLOOR_MIN_SHARE: float = 0.95

_EAVS_CORE_NUMERIC_COLS: tuple[str, ...] = (
    "regist_tot",
    "regist_actv",
    "turnout_tot",
    "turnout_ed",
    "turnout_ev",
    "turnout_mail",
    "mail_trans_tot",
    "mail_ret",
    "mail_count",
    "mail_rej_tot",
    "remov_tot",
    "remov_novote",
    "pworker_tot",
    "precinct_tot",
    "prov_tot",
    "prov_rej",
)

_EAVS_COUNT_OUTPUT_COLS: tuple[str, ...] = (
    "eavs_regist_tot",
    "eavs_regist_actv",
    "eavs_turnout_tot",
    "eavs_turnout_ed",
    "eavs_turnout_ev",
    "eavs_turnout_mail",
    "eavs_mail_trans_tot",
    "eavs_mail_ret",
    "eavs_mail_count",
    "eavs_mail_rej_tot",
    "eavs_remov_tot",
    "eavs_remov_novote_a12e",
    "eavs_pworker_tot",
    "eavs_prov_tot",
    "eavs_prov_rej",
)

_EAVS_RATE_OUTPUT_COLS: tuple[str, ...] = (
    "eavs_turnout_rate_registered",
    "eavs_mail_return_rate",
    "eavs_mail_rejection_rate",
    "eavs_purge_rate_tot",
    "eavs_provisional_rejection_rate",
    "eavs_voters_per_pollworker",
)

_TEN_DIGIT_RE = re.compile(r"^\d{10}$")
_FIVE_DIGIT_RE = re.compile(r"^\d{5}$")
_MA_TOWN_SUFFIX_RE = re.compile(r"\s+(?:TOWN|CITY|T)$", re.IGNORECASE)
_NH_WARD_ZERO_RE = re.compile(r"\s+00$")
_WI_COUNTY_TRAILER_RE = re.compile(r"\s*-\s*(?:[A-Z\.\s]+COUNTY|MULTIPLE\s+COUNTIES)\s*$", re.I)
_WI_PREFIX_TYPE_RE = re.compile(r"^(CITY|TOWN|VILLAGE)\s+OF\s+(.+)$", re.IGNORECASE)
_IL_CITY_OF_RE = re.compile(r"^CITY\s+OF\s+(.+)$", re.IGNORECASE)
_MEDSL_MA_WARD_RE = re.compile(r"_ward\d+.*$", re.IGNORECASE)
_MEDSL_NH_WARD_RE = re.compile(r"\b(?:WARD|WD)\s*0*([1-9]\d*)\b", re.IGNORECASE)
_NH_SPINE_WARD_RE = re.compile(r"^(.+?)\s+0*([1-9]\d*)$")
_NYT_CT_NH_RI_VT_PREFIX_RE = re.compile(r"^\d{5}-\d{3}-")
_NYT_PREFIX_5_RE = re.compile(r"^\d{5}-")
_NYT_MA_PRECINCT_SUFFIX_RE = re.compile(r"\s+(?:Ward\s+\S+\s+)?Precinct\s+.*$", re.IGNORECASE)
_NYT_WI_WARD_SUFFIX_RE = re.compile(r"\s+WARDS?\s+.*$", re.IGNORECASE)
_ME_VOTING_DIST_SUFFIX_RE = re.compile(r"\s+VOTING(?:\s+D(?:ISTRICT)?)?$", re.IGNORECASE)
_ME_SUFFIX_STRIP_RE = re.compile(
    r"\s+(?:CITY|TOWN|PLANTATION|PLT|TOWNSHIP|TWP|UNORG(?:ANIZED)?(?:\s+TERRITORY)?|UT)$",
    re.IGNORECASE,
)
_IRS990_STATEWIDE_AGENCY_RE = re.compile(
    r"\b(?:SECRETARY\s+OF\s+(?:THE\s+)?STATE|DEPARTMENT\s+OF\s+STATE|"
    r"STATE\s+BOARD\s+OF\s+ELECTIONS|MARYLAND\s+BOARD\s+OF\s+ELECTIONS)\b",
    re.IGNORECASE,
)
_IRS990_NYC_BOE_RE = re.compile(
    r"\b(?:BOARD\s+OF\s+ELECTIONS\s+IN\s+THE\s+CITY\s+OF\s+NEW\s+YORK|"
    r"NEW\s+YORK\s+CITY\s+BOARD\s+OF\s+ELECTIONS|NYC\s+BOARD\s+OF\s+ELECTIONS)\b",
    re.IGNORECASE,
)
_IRS990_MUNI_TYPE_RE = re.compile(
    r"^(CHARTER\s+TOWNSHIP|TOWNSHIP|CITY|TOWN|VILLAGE|BOROUGH)\s+OF\s+", re.IGNORECASE
)
_IRS990_STATE_SUFFIX_PATTERNS: dict[str, re.Pattern[str]] = {
    st: re.compile(rf"(?:\s*[-–—,/]\s*|\s+){pat}\s*$", re.IGNORECASE)
    for st, pat in (
        ("CT", r"(?:CT|CONN\.?|CONNECTICUT)"),
        ("MA", r"(?:MA|MASS\.?|MASSACHUSETTS)"),
        ("ME", r"(?:ME|MAINE)"),
        ("NH", r"(?:NH|N\.H\.|NEW\s+HAMPSHIRE)"),
        ("RI", r"(?:RI|R\.I\.|RHODE\s+ISLAND)"),
        ("VT", r"(?:VT|VERMONT)"),
        ("WI", r"(?:WI|WIS\.?|WISCONSIN)"),
        ("IL", r"(?:IL|ILL\.?|ILLINOIS)"),
        ("MO", r"(?:MO|MISSOURI)"),
    )
}
_IRS990_OFFICE_TAIL_RE = re.compile(
    r"(?:\s*[-–—,/]\s*|\s+)(?:"
    r"(?:DEPARTMENT|DEPT\.?)\s+OF\s+(?:ELECTIONS?|TOWN\s+CLERK|CITY\s+CLERK|FINANCE|"
    r"VOTER\s+REGISTRATION)|"
    r"(?:BOARD|COMMISSION)\s+OF\s+(?:ELECTION\s+COMMISSIONERS|ELECTIONS|REGISTRARS)|"
    r"ELECTION(?:S)?\s+(?:ADMINISTRATION|COMMISSION|DEPARTMENT|DEPT\.?|OFFICE|BOARD|"
    r"DIVISION|DEVSION|AUTHORITY)|"
    r"TOWN\s+AND\s+CITY\s+CLERK|"
    r"(?:CITY|TOWN|TOWNSHIP|VILLAGE|MUNICIPAL)\s+CLERK(?:'?S)?(?:\s+(?:OFFICE|DEPARTMENT|"
    r"DEPT\.?|ELECTION(?:S)?(?:\s+(?:DIVISION|DEVSION|DEPT\.?))?|OFFICEELECTIONS))?|"
    r"CLERK(?:'?S)?\s+(?:OFFICE|DEPARTMENT)|"
    r"REGISTRAR(?:S)?(?:'?S?)?\s+(?:OF\s+VOTERS|OFFICE)|"
    r"VOTER\s+REGISTRATION|"
    r"FINANCE\s+(?:DEPARTMENT|DEPT\.?)|"
    r"ACCOUNTING\s*(?:&|AND)\s*FINANCE|"
    r"STATE\s+DISBURSEMENT\s+ACCOUNT|"
    r"GENERAL\s+FUND|"
    r"TREASURER(?:'?S)?(?:\s+OFFICE)?|"
    r"ELECTIONS?"
    r")(?:\s*\([^)]*\))?\s*$",
    re.IGNORECASE,
)
_MO_KANSAS_CITY_CID: str = "2938000000"
_ERRATA_FIPS10_RE = re.compile(r"\b(\d{4})\|([A-Z]{2})\|(\d{10})\b")
_NON_ALNUM_SPACE_RE = re.compile(r"[^A-Z0-9\s\-]")
_NON_ALNUM_COMPACT_RE = re.compile(r"[^A-Z0-9]")
_MULTI_SPACE_RE = re.compile(r"\s+")

MART_9_SCHEMA: pa.Schema = pa.schema(
    [
        # Identity & Geo (11)
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("canonical_geo_id", pa.string()),
        ("fips_10_digit", pa.string()),
        ("Jurisdiction_Name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("geo_resolution", pa.string()),
        ("vcu_admin_grain", pa.string()),
        ("is_multi_county_vcu", pa.bool_()),
        ("has_upstream_errata_flag", pa.bool_()),
        # Safety & Privacy Guards (4 — ALL NOT NULL)
        ("vt_shift_quarantine_flag", pa.bool_()),
        ("small_n_suppressed_flag", pa.bool_()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("eavs_pworker_statutory_floor_flag", pa.bool_()),
        # Core EAVS Counts & Guarded Derived Rates (21)
        ("eavs_regist_tot", pa.float64()),
        ("eavs_regist_actv", pa.float64()),
        ("eavs_turnout_tot", pa.float64()),
        ("eavs_turnout_ed", pa.float64()),
        ("eavs_turnout_ev", pa.float64()),
        ("eavs_turnout_mail", pa.float64()),
        ("eavs_mail_trans_tot", pa.float64()),
        ("eavs_mail_ret", pa.float64()),
        ("eavs_mail_count", pa.float64()),
        ("eavs_mail_rej_tot", pa.int64()),
        ("eavs_remov_tot", pa.float64()),
        ("eavs_remov_novote_a12e", pa.int64()),
        ("eavs_pworker_tot", pa.float64()),
        ("eavs_prov_tot", pa.float64()),
        ("eavs_prov_rej", pa.float64()),
        ("eavs_turnout_rate_registered", pa.float64()),
        ("eavs_mail_return_rate", pa.float64()),
        ("eavs_mail_rejection_rate", pa.float64()),
        ("eavs_purge_rate_tot", pa.float64()),
        ("eavs_provisional_rejection_rate", pa.float64()),
        ("eavs_voters_per_pollworker", pa.float64()),
        # State Admin Native Town Pillars (12)
        ("ma_sec_registered_voters", pa.int64()),
        ("ma_sec_ballots_cast", pa.int64()),
        ("ma_sec_mail_ballots_mailed", pa.int64()),
        ("ma_sec_mail_ballots_returned", pa.int64()),
        ("ma_sec_mail_ballots_accepted", pa.int64()),
        ("ma_sec_mail_ballots_rejected", pa.int64()),
        ("wi_list_maint_total_deactivated", pa.int64()),
        ("wi_list_maint_no_response", pa.int64()),
        ("ri_rla_batches_audited", pa.int64()),
        ("ri_rla_ballots_audited", pa.int64()),
        ("me_absentee_ballots_accepted", pa.int64()),
        ("me_absentee_ballots_rejected", pa.int64()),
        # Equipment & Polling Access (4)
        ("vv_has_paperless_dre", pa.bool_()),
        ("vv_dre_agreement_status", pa.string()),
        ("publici_distinct_site_count", pa.int64()),
        ("publici_distinct_precinct_count", pa.int64()),
        # 2024 Precinct Presidential Totals (4)
        ("precinct_pres_votes_total", pa.float64()),
        ("precinct_pres_votes_dem", pa.float64()),
        ("precinct_pres_votes_rep", pa.float64()),
        ("precinct_pres_source", pa.string()),
        # Municipal Finance & VRA Equity (6)
        ("mohr_vcu_total_expenditure_usd", pa.float64()),
        ("comptroller_vcu_spend_total_usd", pa.float64()),
        ("comptroller_vcu_coa_scope_grade", pa.string()),
        ("irs990_vcu_grants_usd", pa.float64()),
        ("vra_sec203_mcd_covered", pa.bool_()),
        ("vra_sec203_mcd_language_count", pa.int64()),
    ]
)

_MART_9_NOT_NULL_COLS: tuple[str, ...] = (
    "Year",
    "State_Abbr",
    "canonical_geo_id",
    "geo_resolution",
    "vcu_admin_grain",
    "is_multi_county_vcu",
    "has_upstream_errata_flag",
    "vt_shift_quarantine_flag",
    "small_n_suppressed_flag",
    "das_small_area_risk_flag",
    "eavs_pworker_statutory_floor_flag",
)


def _not_null_constraint(col: str, extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = dict(extra or {})
    out["quality"] = [
        {
            "id": f"{col}-not-null",
            "metric": "nullValues",
            "mustBe": 0,
            "description": f"Column '{col}' must not contain NULL values.",
        }
    ]
    return out


_MART_9_COLUMN_CONSTRAINTS: dict[str, dict[str, Any]] = {
    "Year": _not_null_constraint("Year", {"minimum": 2004}),
    "State_Abbr": _not_null_constraint(
        "State_Abbr", {"minLength": 2, "maxLength": 2, "pattern": r"^[A-Z]{2}$"}
    ),
    "canonical_geo_id": _not_null_constraint("canonical_geo_id", {"minLength": 1}),
    "fips_10_digit": {"minLength": 10, "maxLength": 10},
    "county_fips_2022": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
    "county_fips_2020": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
    "geo_resolution": _not_null_constraint(
        "geo_resolution", {"enum": sorted(_VCU_GEO_RESOLUTIONS)}
    ),
    "vcu_admin_grain": _not_null_constraint("vcu_admin_grain", {"enum": sorted(VCU_ADMIN_GRAINS)}),
    "is_multi_county_vcu": _not_null_constraint("is_multi_county_vcu"),
    "has_upstream_errata_flag": _not_null_constraint("has_upstream_errata_flag"),
    "vt_shift_quarantine_flag": _not_null_constraint("vt_shift_quarantine_flag"),
    "small_n_suppressed_flag": _not_null_constraint("small_n_suppressed_flag"),
    "das_small_area_risk_flag": _not_null_constraint("das_small_area_risk_flag"),
    "eavs_pworker_statutory_floor_flag": _not_null_constraint("eavs_pworker_statutory_floor_flag"),
    "eavs_turnout_rate_registered": {"minimum": 0.0, "maximum": 1.0},
    "eavs_mail_return_rate": {"minimum": 0.0, "maximum": 1.0},
    "eavs_mail_rejection_rate": {"minimum": 0.0, "maximum": 1.0},
    "eavs_purge_rate_tot": {"minimum": 0.0, "maximum": 1.0},
    "eavs_provisional_rejection_rate": {"minimum": 0.0, "maximum": 1.0},
    "vv_dre_agreement_status": {"enum": sorted(DRE_AGREEMENT_STATUSES)},
    "precinct_pres_source": {"enum": list(_PRECINCT_PRES_SOURCES)},
    "vra_sec203_mcd_language_count": {"minimum": 0},
}

MART_9_QUALITY_RULES: tuple[dict[str, Any], ...] = (
    {
        "id": "mart9-year-even",
        "type": "sql",
        "query": 'SELECT COUNT(*) FROM ${object} WHERE "Year" IS NULL OR ("Year" % 2) <> 0',
        "mustBe": 0,
        "description": "VCU mart Year must be a non-null even federal election cycle.",
    },
    {
        "id": "mart9-multi-county-flag-consistency",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE "is_multi_county_vcu" IS NULL '
            '   OR ("geo_resolution" = \'multi_county\' AND "is_multi_county_vcu" IS NOT TRUE) '
            '   OR ("geo_resolution" <> \'multi_county\' AND "is_multi_county_vcu" IS TRUE) '
            '   OR ("is_multi_county_vcu" IS TRUE AND "county_fips_2022" IS NOT NULL)'
        ),
        "mustBe": 0,
        "description": (
            "is_multi_county_vcu must match geo_resolution='multi_county' and keep "
            "county_fips_2022 NULL on multi-county VCUs."
        ),
    },
    {
        "id": "mart9-vt-shift-quarantined",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE "vt_shift_quarantine_flag" IS NULL '
            '   OR ("State_Abbr" = \'VT\' AND "Year" IN (2014, 2016, 2020, 2024) '
            '       AND "vt_shift_quarantine_flag" IS NOT TRUE) '
            '   OR ("vt_shift_quarantine_flag" IS TRUE AND ('
            '         "has_upstream_errata_flag" IS NOT TRUE '
            '      OR "eavs_regist_tot" IS NOT NULL '
            '      OR "eavs_regist_actv" IS NOT NULL '
            '      OR "eavs_turnout_tot" IS NOT NULL '
            '      OR "eavs_turnout_ed" IS NOT NULL '
            '      OR "eavs_turnout_ev" IS NOT NULL '
            '      OR "eavs_turnout_mail" IS NOT NULL '
            '      OR "eavs_mail_trans_tot" IS NOT NULL '
            '      OR "eavs_mail_ret" IS NOT NULL '
            '      OR "eavs_mail_count" IS NOT NULL '
            '      OR "eavs_mail_rej_tot" IS NOT NULL '
            '      OR "eavs_remov_tot" IS NOT NULL '
            '      OR "eavs_remov_novote_a12e" IS NOT NULL '
            '      OR "eavs_pworker_tot" IS NOT NULL '
            '      OR "eavs_prov_tot" IS NOT NULL '
            '      OR "eavs_prov_rej" IS NOT NULL '
            '      OR "eavs_turnout_rate_registered" IS NOT NULL '
            '      OR "eavs_mail_return_rate" IS NOT NULL '
            '      OR "eavs_mail_rejection_rate" IS NOT NULL '
            '      OR "eavs_purge_rate_tot" IS NOT NULL '
            '      OR "eavs_provisional_rejection_rate" IS NOT NULL '
            '      OR "eavs_voters_per_pollworker" IS NOT NULL'
            "))"
        ),
        "mustBe": 0,
        "description": (
            "Vermont 2014/2016/2020/2024 VT_S_TOWN_FIPS_SHIFT rows must set "
            "vt_shift_quarantine_flag=TRUE, has_upstream_errata_flag=TRUE, and mask all "
            "15 EAVS counts and 6 EAVS derived rates to NULL."
        ),
    },
    {
        "id": "mart9-small-n-rates-suppressed",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE "small_n_suppressed_flag" IS NULL '
            '   OR ("eavs_regist_tot" > 0 AND "eavs_regist_tot" < 30 AND ('
            '         "eavs_turnout_rate_registered" IS NOT NULL '
            '      OR "eavs_mail_return_rate" IS NOT NULL '
            '      OR "eavs_mail_rejection_rate" IS NOT NULL '
            '      OR "eavs_purge_rate_tot" IS NOT NULL '
            '      OR "eavs_provisional_rejection_rate" IS NOT NULL '
            '      OR "eavs_voters_per_pollworker" IS NOT NULL '
            '      OR "small_n_suppressed_flag" IS NOT TRUE)) '
            '   OR ("eavs_mail_trans_tot" > 0 AND "eavs_mail_trans_tot" < 30 AND ('
            '         "eavs_mail_return_rate" IS NOT NULL '
            '      OR "small_n_suppressed_flag" IS NOT TRUE)) '
            '   OR ("eavs_mail_ret" > 0 AND "eavs_mail_ret" < 30 AND ('
            '         "eavs_mail_rejection_rate" IS NOT NULL '
            '      OR "small_n_suppressed_flag" IS NOT TRUE)) '
            '   OR ("eavs_prov_tot" > 0 AND "eavs_prov_tot" < 30 AND ('
            '         "eavs_provisional_rejection_rate" IS NOT NULL '
            '      OR "small_n_suppressed_flag" IS NOT TRUE)) '
            '   OR ("eavs_turnout_ed" IS NOT NULL AND "eavs_turnout_ev" IS NOT NULL '
            '       AND ("eavs_turnout_ed" + "eavs_turnout_ev") > 0 '
            '       AND ("eavs_turnout_ed" + "eavs_turnout_ev") < 30 AND ('
            '         "eavs_voters_per_pollworker" IS NOT NULL '
            '      OR "small_n_suppressed_flag" IS NOT TRUE))'
        ),
        "mustBe": 0,
        "description": (
            "All 6 derived EAVS rates must be NULL when 0 < eavs_regist_tot < 30, and "
            "each ballot/voter rate (including eavs_voters_per_pollworker when in-person "
            "turnout < 30) must be masked to NULL with small_n_suppressed_flag=TRUE "
            "(Kuriwaki et al. 2023)."
        ),
    },
    {
        "id": "mart9-pworker-floor-masked",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE "eavs_pworker_statutory_floor_flag" IS NULL '
            '   OR ("eavs_pworker_statutory_floor_flag" IS TRUE AND ('
            '         "eavs_voters_per_pollworker" IS NOT NULL '
            '      OR "has_upstream_errata_flag" IS NOT TRUE))'
        ),
        "mustBe": 0,
        "description": (
            "Rows flagged with eavs_pworker_statutory_floor_flag=TRUE (e.g. MA 2022/2024 "
            "4x statutory ED-only floor) must mask eavs_voters_per_pollworker to NULL and "
            "set has_upstream_errata_flag=TRUE."
        ),
    },
    {
        "id": "mart9-voters-per-pollworker-positive",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE "eavs_voters_per_pollworker" IS NOT NULL '
            '  AND ("eavs_voters_per_pollworker" <= 0 '
            '       OR "eavs_pworker_tot" IS NULL '
            '       OR "eavs_pworker_tot" < 1)'
        ),
        "mustBe": 0,
        "description": (
            "Non-null eavs_voters_per_pollworker must be strictly positive with "
            "eavs_pworker_tot >= 1."
        ),
    },
    {
        "id": "mart9-precinct-pres-source-consistency",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE ("precinct_pres_source" IS NOT NULL '
            '       AND "precinct_pres_source" NOT IN '
            "('medsl_2024_official', 'nyt_2024_pres')) "
            '   OR ("precinct_pres_source" IS NULL AND ('
            '         "precinct_pres_votes_total" IS NOT NULL '
            '      OR "precinct_pres_votes_dem" IS NOT NULL '
            '      OR "precinct_pres_votes_rep" IS NOT NULL)) '
            '   OR ("precinct_pres_source" IS NOT NULL AND "precinct_pres_votes_total" IS NULL) '
            '   OR ("precinct_pres_votes_total" IS NOT NULL AND "precinct_pres_votes_total" < 0) '
            '   OR ("precinct_pres_votes_dem" IS NOT NULL AND "precinct_pres_votes_dem" < 0) '
            '   OR ("precinct_pres_votes_rep" IS NOT NULL AND "precinct_pres_votes_rep" < 0)'
        ),
        "mustBe": 0,
        "description": (
            "2024 precinct presidential vote columns must match a valid non-null "
            "precinct_pres_source ('medsl_2024_official' or 'nyt_2024_pres') and be non-negative."
        ),
    },
    {
        "id": "mart9-vra-sec203-mcd-consistency",
        "type": "sql",
        "query": (
            "SELECT COUNT(*) FROM ${object} "
            'WHERE ("vra_sec203_mcd_covered" IS TRUE AND ('
            '         "vra_sec203_mcd_language_count" IS NULL '
            '      OR "vra_sec203_mcd_language_count" < 1)) '
            '   OR ("vra_sec203_mcd_covered" IS FALSE AND ('
            '         "vra_sec203_mcd_language_count" IS NULL '
            '      OR "vra_sec203_mcd_language_count" <> 0)) '
            '   OR ("vra_sec203_mcd_covered" IS NULL AND '
            '       "vra_sec203_mcd_language_count" IS NOT NULL)'
        ),
        "mustBe": 0,
        "description": (
            "vra_sec203_mcd_language_count must be >= 1 when vra_sec203_mcd_covered is TRUE, "
            "0 when FALSE, and NULL when coverage is NULL."
        ),
    },
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    MART_9_KEY: DatasetSpec(
        dataset_id=MART_9_KEY,
        table_name=MART_9_KEY,
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "canonical_geo_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Foreign key to single-PK dim_state.",
            ),
            RelationshipSpec(
                from_columns=("canonical_geo_id",),
                to_dataset="dim_vcu_jurisdiction",
                to_columns=("canonical_geo_id",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Foreign key to single-PK dim_vcu_jurisdiction.",
            ),
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                when_equals=("is_multi_county_vcu", False),
                description=(
                    "Scoped nullable foreign key to dim_county_2022 (NULL on multi-county VCUs)."
                ),
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                description="Nullable foreign key to dim_county_2020.",
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "canonical_geo_id": "canonical-geo-id",
            "fips_10_digit": "eavs-fips-10",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "eavs_mail_rej_tot": "mail-rejection-count",
            "eavs_remov_novote_a12e": "nvra-removal-nonvoting-a12e",
            "vv_has_paperless_dre": "paperless-dre-flag",
        },
        caveats=(
            "Native Vote-Counting Unit (VCU) grain covers sub-county EAVS reporters "
            "(municipality_single_county, multi_county, and municipal_board) across CT, MA, "
            "ME, NH, RI, VT, WI, IL, MO, and historical NYC rows without county-rollup loss.",
            "Vermont 2014, 2016, 2020, and 2024 rows are quarantined under VT_S_TOWN_FIPS_SHIFT "
            "(vt_shift_quarantine_flag=True) with all 15 EAVS counts and 6 EAVS derived rates "
            "masked to NULL while non-EAVS companion columns remain preserved.",
            "Derived EAVS voter/ballot proportion rates with positive denominator < 30 are "
            "suppressed to NULL (small_n_suppressed_flag=True; Kuriwaki et al. 2023) while "
            "retaining raw EAVS counts; DAS small-area risk is flagged when eavs_regist_tot < 100 "
            "(Kenny et al. 2021).",
            "Dynamic 4x pollworker statutory floor detection masks eavs_voters_per_pollworker "
            "when pworker_tot == 4 * precinct_tot across >=95% of >=10 units in a state-year "
            "(e.g., MA 2022 and 2024).",
            "Every Tier-C companion pillar is gracefully optional in Tier-A offline builds.",
        ),
        description=(
            "Mart 9: Native sub-county Vote-Counting Unit (VCU) analytical mart joining Core "
            "EAVS (2004-2024) with MA SEC town data, WI municipal list maintenance, RI RLA "
            "batches, guarded ME absentee summaries, Verified Voting DRE audits, Public Integrity "
            "polling sites, 2024 MEDSL/NYT precinct presidential totals, Mohr/Comptroller/IRS 990 "
            "municipal finance, and VRA Section 203 MCD determinations."
        ),
        physical_name=f"{MART_9_KEY}.parquet",
        tags=("mart", "mart9", "vcu", "municipality", "new-england", "sub-county"),
        ddk_role="application",
        ddk_layer="answers",
        product_alias="eavs-analytical-marts",
        column_constraints=_MART_9_COLUMN_CONSTRAINTS,
        quality=MART_9_QUALITY_RULES,
    )
}


# ---------------------------------------------------------------------------
# Self-contained file discovery, normalization, and provenance tracker
# ---------------------------------------------------------------------------


def _path_is_tier_c(path: Path) -> bool:
    parts = {p.lower() for p in path.parts}
    if "companions_local" in parts:
        return True
    name = path.name.lower()
    return any(
        tok in name
        for tok in (
            "ma_sec_",
            "me_absentee",
            "medsl_2024_official_precinct",
            "nyt_2024_pres_precincts",
            "state_comptroller",
        )
    )


def _path_tier(path: Path) -> ConnectorTier:
    parts = {p.lower() for p in path.parts}
    if "companions_local" in parts:
        return "C"
    if "companions_api" in parts:
        return "B"
    if _path_is_tier_c(path):
        return "C"
    return "A"


@dataclass
class _VcuSourceTracker:
    """Self-contained source discovery prioritizing ``data_dir`` before ``extra_roots``."""

    data_dir: Path
    extra_roots: tuple[Path, ...]
    allowed_tiers: frozenset[str] | None
    attached: dict[str, Path]
    missing: list[str]
    pure_tier_a: bool = True

    @classmethod
    def create(
        cls,
        data_dir: Path,
        extra_roots: Sequence[Path],
        *,
        allowed_tiers: Collection[str] | None = None,
    ) -> _VcuSourceTracker:
        norm_allowed = (
            frozenset(str(t).strip().upper() for t in allowed_tiers)
            if allowed_tiers is not None
            else None
        )
        roots = tuple(Path(r).resolve() for r in extra_roots if Path(r).exists())
        return cls(
            data_dir=Path(data_dir).resolve(),
            extra_roots=roots,
            allowed_tiers=norm_allowed,
            attached={},
            missing=[],
            pure_tier_a=True,
        )

    def _is_allowed(self, path: Path) -> bool:
        if self.allowed_tiers is None:
            return True
        return _path_tier(path) in self.allowed_tiers

    def find_first(self, label: str, patterns: Sequence[str]) -> Path | None:
        """Search ``data_dir`` strictly BEFORE ``extra_roots`` and return first matching file."""
        search_roots = (self.data_dir, *self.extra_roots)
        for root in search_roots:
            if not root.is_dir():
                continue
            for pat in patterns:
                matches = sorted(p for p in root.rglob(pat) if p.is_file() and self._is_allowed(p))
                if matches:
                    chosen = matches[0]
                    self.attached[label] = chosen
                    if _path_tier(chosen) != "A":
                        self.pure_tier_a = False
                    return chosen
        self.missing.append(label)
        return None

    def provenance(self, core_paths: Sequence[Path]) -> tuple[list[str], dict[str, str]]:
        urls: list[str] = []
        hashes: dict[str, str] = {}
        seen: set[Path] = set()
        for label, path in [
            *[(f"core:{p.name}", p) for p in core_paths],
            *sorted(self.attached.items()),
        ]:
            res = path.resolve()
            if res in seen or not res.is_file():
                continue
            seen.add(res)
            urls.append(f"local://{res.name}")
            hashes[label] = file_sha256(res)
        return urls, hashes


def _resolve_output_path(
    data_dir: Path,
    filename: str,
    *,
    tier: ConnectorTier | Literal["auto"],
    pure_tier_a: bool,
    out_dir: Path | None,
) -> tuple[Path, ConnectorTier]:
    resolved_tier: ConnectorTier = ("A" if pure_tier_a else "C") if tier == "auto" else tier
    if resolved_tier not in {"A", "B", "C"}:
        raise ValueError(f"Unsupported tier for mart_9: {tier!r}")
    if out_dir is not None:
        target_dir = Path(out_dir).resolve()
    else:
        subdir = "companions" if resolved_tier == "A" else "companions_local"
        target_dir = (Path(data_dir).resolve() / "enriched" / subdir / "marts").resolve()
    processed_dir = (Path(data_dir).resolve() / "processed").resolve()
    try:
        target_dir.relative_to(processed_dir)
    except ValueError:
        pass
    else:
        raise ValueError(f"Refusing to write mart_9 artifact inside data/processed/: {target_dir}")
    return target_dir / filename, resolved_tier


def _clean_text_upper(val: object) -> str:
    s = clean_opt_str_scalar(val)
    if not s:
        return ""
    return _MULTI_SPACE_RE.sub(" ", s.upper().strip())


def _norm_ne_town(val: object, *, strip_nh_zero: bool = False) -> str:
    up = _clean_text_upper(val)
    if not up:
        return ""
    if strip_nh_zero:
        up = _NH_WARD_ZERO_RE.sub("", up).strip()
    up = _MA_TOWN_SUFFIX_RE.sub("", up).strip()
    up = _NON_ALNUM_SPACE_RE.sub(" ", up)
    return _MULTI_SPACE_RE.sub(" ", up).strip()


def _norm_me_medsl_town(val: object) -> str:
    """Normalize Maine municipality names for MEDSL fallback matching (primary town before '/')."""
    up = _clean_text_upper(val)
    if not up:
        return ""
    if "/" in up:
        up = up.split("/", 1)[0].strip()
    up = up.replace("'", "").replace("\u2019", "")
    up = re.sub(r"^ST\.?\s+", "SAINT ", up)
    up = _ME_VOTING_DIST_SUFFIX_RE.sub("", up).strip()
    up = _ME_SUFFIX_STRIP_RE.sub("", up).strip()
    up = _NON_ALNUM_SPACE_RE.sub(" ", up)
    return _MULTI_SPACE_RE.sub(" ", up).strip()


def _compact_alnum(val: str) -> str:
    return _NON_ALNUM_COMPACT_RE.sub("", val)


def _norm_irs990_st_token(val: str) -> str:
    return re.sub(r"\bST\.\s+", "ST ", val)


def _parse_irs990_vcu_recipient(raw_name: object, state_abbr: str) -> tuple[str, str, str | None]:
    """Return ``(prefixed_core, stripped_base, muni_type)`` for an IRS 990 VCU recipient name."""
    s = _clean_text_upper(raw_name)
    if not s:
        return "", "", None
    # Reject explicit county governments (e.g., "COOK COUNTY", "DUPAGE COUNTY CLERK").
    has_muni_prefix = bool(
        re.match(
            r"^(?:THE\s+)?(?:CHARTER\s+TOWNSHIP|TOWNSHIP|CITY|TOWN|VILLAGE|BOROUGH)\s+OF\b",
            s,
        )
    )
    if re.match(r"^(?:THE\s+)?COUNTY\s+OF\b", s) or (
        re.search(r"\bCOUNTY\b", s) and not has_muni_prefix
    ):
        return "", "", None

    s = re.sub(r"^THE\s+", "", s).strip()
    st_re = _IRS990_STATE_SUFFIX_PATTERNS.get(state_abbr)
    prev: str | None = None
    while prev != s:
        prev = s
        s = re.sub(r"\s*\([^)]*\)\s*$", "", s).strip(" ,-/")
        s = _IRS990_OFFICE_TAIL_RE.sub("", s).strip(" ,-/")
        if st_re is not None:
            s = st_re.sub("", s).strip(" ,-/")

    m_type = _IRS990_MUNI_TYPE_RE.match(s)
    muni_t: str | None = None
    prefixed_core = s
    if m_type:
        raw_t = m_type.group(1).lower()
        muni_t = "township" if "township" in raw_t else raw_t
        prefixed_core = s[m_type.end() :].strip(" ,-/")

    prefixed_core = _norm_irs990_st_token(prefixed_core)
    base = normalize_irs990_muni_name(s)
    if st_re is not None and base:
        base = st_re.sub("", base).strip(" ,-/")
    base = _norm_irs990_st_token(base)
    return prefixed_core, base, muni_t


def _norm_wi_comptroller_name(val: object) -> str:
    up = _clean_text_upper(val)
    if not up:
        return ""
    up = re.sub(r"^SAINT\s+", "ST. ", up)
    up = re.sub(r"^ST\s+", "ST. ", up)
    up = re.sub(r"^MOUNT\s+", "MT. ", up)
    up = re.sub(r"^MT\s+", "MT. ", up)
    up = re.sub(r"\bLA\s+FAYETTE\b", "LAFAYETTE", up)
    up = re.sub(r"[^A-Z0-9\s\.\-]", " ", up)
    return _MULTI_SPACE_RE.sub(" ", up).strip()


def _parse_wi_spine_type_and_name(jname: object) -> tuple[str | None, str]:
    up = _clean_text_upper(jname)
    if not up:
        return None, ""
    core = _WI_COUNTY_TRAILER_RE.sub("", up).strip()
    m = _WI_PREFIX_TYPE_RE.match(core)
    if m:
        return m.group(1).lower(), _norm_wi_comptroller_name(m.group(2))
    return None, _norm_wi_comptroller_name(core)


def _safe_num(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").astype("float64")


def _safe_rate(num: pd.Series, den: pd.Series, *, max_val: float | None = 1.0) -> pd.Series:
    n = _safe_num(num)
    d = _safe_num(den)
    valid = n.notna() & d.notna() & (d > 0.0) & (n >= 0.0)
    if max_val is not None:
        valid = valid & (n <= d * max_val + 1e-12)
    with np.errstate(divide="ignore", invalid="ignore"):
        res = np.where(valid, n / d, np.nan)
    out = pd.Series(res, index=num.index, dtype="float64")
    if max_val is not None:
        out = out.clip(lower=0.0, upper=max_val)
    return out


def _build_unambiguous_map(pairs: Sequence[tuple[Any, str]]) -> dict[Any, str]:
    """Return mapping keeping only keys that map to a single unique canonical_geo_id."""
    out: dict[Any, str] = {}
    ambig: set[Any] = set()
    for k, cid in pairs:
        if k is None or k == "" or k in ambig:
            continue
        prev = out.get(k)
        if prev is not None and prev != cid:
            del out[k]
            ambig.add(k)
        else:
            out[k] = cid
    return out


def _first_non_null(series: pd.Series) -> Any:
    non_null = series.dropna()
    if non_null.empty:
        return None
    return non_null.iloc[0]


# ---------------------------------------------------------------------------
# Spine builder & Core EAVS + Safety Guards
# ---------------------------------------------------------------------------


def _load_vcu_spine(
    data_dir: Path,
    *,
    preloaded: Any = None,
) -> tuple[pd.DataFrame, list[Path]]:
    """Load Core EAVS spine filtered to VCU resolutions and deduplicated on PK."""
    bridge_path = getattr(preloaded, "geo_bridge_path", None) or (
        data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    )
    ts_path = getattr(preloaded, "ts_path", None) or (data_dir / "cleaned" / "timeseries.parquet")

    bridge_cols_wanted = [
        "eavs_row_id",
        "Year",
        "State_Abbr",
        "FIPSCode",
        "Jurisdiction_Name",
        "canonical_geo_id",
        "county_fips_2022",
        "county_fips_2020",
        "geo_resolution",
    ]
    if preloaded is not None and getattr(preloaded, "ts_raw", None) is not None:
        pre_bridge = getattr(preloaded, "geo_bridge", None)
        if pre_bridge is None:
            return pd.DataFrame(), [p for p in (bridge_path, ts_path) if p and Path(p).is_file()]
        bridge_read_cols = [c for c in bridge_cols_wanted if c in pre_bridge.columns]
        bridge_df = pre_bridge.loc[:, bridge_read_cols].copy()
        pre_ts = preloaded.ts_raw
        ts_read_cols = ["eavs_row_id"] + [c for c in _EAVS_CORE_NUMERIC_COLS if c in pre_ts.columns]
        ts_df = pre_ts.loc[:, [c for c in ts_read_cols if c in pre_ts.columns]].copy()
    else:
        if not bridge_path.is_file():
            raise FileNotFoundError(f"Missing required Core geo bridge: {bridge_path}")
        if not ts_path.is_file():
            raise FileNotFoundError(f"Missing required Core timeseries: {ts_path}")
        bridge_avail = set(pq.ParquetFile(bridge_path).schema_arrow.names)
        bridge_read_cols = [c for c in bridge_cols_wanted if c in bridge_avail]
        bridge_df = pd.read_parquet(bridge_path, columns=bridge_read_cols)

        ts_avail = set(pq.ParquetFile(ts_path).schema_arrow.names)
        ts_read_cols = ["eavs_row_id"] + [c for c in _EAVS_CORE_NUMERIC_COLS if c in ts_avail]
        ts_df = pd.read_parquet(ts_path, columns=ts_read_cols)

    if bridge_df.empty or "geo_resolution" not in bridge_df.columns:
        return pd.DataFrame(), [bridge_path, ts_path]

    bridge_df = bridge_df.loc[
        bridge_df["geo_resolution"].astype("string").isin(_VCU_GEO_RESOLUTIONS)
    ].copy()
    if bridge_df.empty:
        return pd.DataFrame(), [bridge_path, ts_path]

    merged = bridge_df.merge(ts_df, on="eavs_row_id", how="left", validate="one_to_one")

    # Ensure every expected numeric column exists and drop negative sentinels (< 0 -> NaN).
    for col in _EAVS_CORE_NUMERIC_COLS:
        if col not in merged.columns:
            merged[col] = np.nan
        else:
            s = _safe_num(merged[col])
            merged[col] = s.where(s >= 0.0, np.nan)

    for id_col in (
        "FIPSCode",
        "Jurisdiction_Name",
        "county_fips_2022",
        "county_fips_2020",
        "geo_resolution",
    ):
        if id_col not in merged.columns:
            merged[id_col] = pd.NA

    merged["Year"] = pd.to_numeric(merged["Year"], errors="coerce").astype("Int64")
    merged["State_Abbr"] = merged["State_Abbr"].astype("string").str.strip().str.upper()
    merged["canonical_geo_id"] = merged["canonical_geo_id"].astype("string").str.strip()
    merged = merged.dropna(subset=["Year", "State_Abbr", "canonical_geo_id"]).copy()

    # CRITICAL 2012|NH Duplicate Dedup Guard:
    # Sort so rows with non-null regist_tot (and more populated EAVS metrics) sort first,
    # then aggregate on (Year, State_Abbr, canonical_geo_id): sum numeric cols with min_count=1
    # and take first non-null for identity metadata.
    merged["_has_regist"] = merged["regist_tot"].notna().astype("int8")
    merged["_nn_count"] = merged[list(_EAVS_CORE_NUMERIC_COLS)].notna().sum(axis=1).astype("int16")
    merged = merged.sort_values(
        ["Year", "State_Abbr", "canonical_geo_id", "_has_regist", "_nn_count", "eavs_row_id"],
        ascending=[True, True, True, False, False, True],
        kind="mergesort",
        na_position="last",
    )

    pk_cols = ["Year", "State_Abbr", "canonical_geo_id"]
    if merged.duplicated(subset=pk_cols).any():
        dup_n = int(merged.duplicated(subset=pk_cols).sum())
        logger.info(
            f"Collapsing {dup_n} duplicate VCU primary-key row(s) on {tuple(pk_cols)} "
            "(preferring non-null regist_tot identity metadata and summing numeric counts)."
        )
        id_agg_cols = [
            "Jurisdiction_Name",
            "FIPSCode",
            "county_fips_2022",
            "county_fips_2020",
            "geo_resolution",
            "eavs_row_id",
        ]
        grouped = merged.groupby(pk_cols, sort=True, as_index=False)
        id_part = grouped[id_agg_cols].agg(_first_non_null)
        num_part = grouped[list(_EAVS_CORE_NUMERIC_COLS)].sum(min_count=1)
        spine = id_part.merge(num_part, on=pk_cols, how="inner", validate="one_to_one")
    else:
        spine = merged.drop(columns=["_has_regist", "_nn_count"]).reset_index(drop=True)

    assert not spine.duplicated(subset=pk_cols).any(), "VCU spine contains duplicate PKs!"

    # Normalize identity fields
    spine["geo_resolution"] = spine["geo_resolution"].astype("string").str.strip()
    spine["is_multi_county_vcu"] = (spine["geo_resolution"] == "multi_county").fillna(False)

    # Multi-county VCUs must keep county_fips_2022 NULL (consistent with dim_vcu_jurisdiction).
    for c_col in ("county_fips_2022", "county_fips_2020"):
        cleaned = spine[c_col].map(
            lambda v: s if (s := clean_opt_str_scalar(v)) and _FIVE_DIGIT_RE.match(s) else None
        )
        if c_col == "county_fips_2022":
            cleaned = cleaned.mask(spine["is_multi_county_vcu"], None)
        spine[c_col] = pd.Series(cleaned.tolist(), index=spine.index, dtype="string")

    # Populate 10-digit FIPS from FIPSCode (or canonical_geo_id if 10 digits), else NULL.
    f10_vals: list[str | None] = []
    for raw_f, raw_cid in zip(
        spine["FIPSCode"].tolist(), spine["canonical_geo_id"].tolist(), strict=True
    ):
        f_s = clean_opt_str_scalar(raw_f)
        c_s = clean_opt_str_scalar(raw_cid)
        if f_s and _TEN_DIGIT_RE.match(f_s):
            f10_vals.append(f_s)
        elif c_s and _TEN_DIGIT_RE.match(c_s):
            f10_vals.append(c_s)
        else:
            f10_vals.append(None)
    spine["fips_10_digit"] = pd.Series(f10_vals, index=spine.index, dtype="string")

    spine["vcu_admin_grain"] = classify_vcu_admin_grain_series(
        spine,
        state_col="State_Abbr",
        name_col="Jurisdiction_Name",
        resolution_col="geo_resolution",
    )

    return spine, [bridge_path, ts_path]


def _load_sentinel_mode_flags(
    data_dir: Path,
    spine: pd.DataFrame,
) -> tuple[pd.Series, pd.Series, bool]:
    """Return ``(ed_is_na_sentinel, ev_is_na_sentinel, sentinels_available)`` aligned to spine."""
    sent_path = data_dir / "cleaned" / "timeseries_sentinels.parquet"
    if not sent_path.is_file() or spine.empty or "eavs_row_id" not in spine.columns:
        false_s = pd.Series(False, index=spine.index, dtype="bool")
        return false_s, false_s, False

    avail = set(pq.ParquetFile(sent_path).schema_arrow.names)
    cols = ["eavs_row_id"] + [c for c in ("turnout_ed", "turnout_ev") if c in avail]
    if len(cols) == 1:
        false_s = pd.Series(False, index=spine.index, dtype="bool")
        return false_s, false_s, False

    s_df = pd.read_parquet(sent_path, columns=cols).drop_duplicates("eavs_row_id", keep="first")
    m = spine[["eavs_row_id"]].merge(s_df, on="eavs_row_id", how="left")
    ed_na = (
        pd.to_numeric(m["turnout_ed"], errors="coerce").isin([-88.0, -77.0]).fillna(False)
        if "turnout_ed" in m.columns
        else pd.Series(False, index=m.index, dtype="bool")
    )
    ev_na = (
        pd.to_numeric(m["turnout_ev"], errors="coerce").isin([-88.0, -77.0]).fillna(False)
        if "turnout_ev" in m.columns
        else pd.Series(False, index=m.index, dtype="bool")
    )
    return (
        pd.Series(ed_na.to_numpy(dtype="bool"), index=spine.index),
        pd.Series(ev_na.to_numpy(dtype="bool"), index=spine.index),
        True,
    )


def _load_vcu_errata_keys() -> tuple[set[tuple[int, str, str]], set[tuple[int, str]]]:
    """Parse upstream_errata.csv for jurisdiction-level and statewide EAVS errata keys."""
    juris_keys: set[tuple[int, str, str]] = set()
    state_year_keys: set[tuple[int, str]] = set()
    # Errata handled by dedicated dynamic/specific detectors or non-VCU scopes:
    skip_statewide_ids = {
        "MA_2024_PWORKER_STATUTORY_FLOOR",
        "MA_2020_MEDSL_BLANKS_IN_OTHER",
        "ME_2020_MEDSL_BLANKS_IN_OTHER",
        "VT_S_TOWN_FIPS_SHIFT",
    }
    try:
        err_df = load_upstream_errata()
    except Exception:
        return juris_keys, state_year_keys

    for row in err_df.itertuples(index=False):
        err_id = str(getattr(row, "erratum_id", "") or "").strip()
        if err_id in skip_statewide_ids:
            continue
        scope = str(getattr(row, "scope", "") or "").strip().lower()
        st = str(getattr(row, "state_abbr", "") or "").strip().upper()
        years_raw = str(getattr(row, "years", "") or "")
        years = [int(y.strip()) for y in years_raw.split(";") if y.strip().isdigit()]
        evidence = (
            str(getattr(row, "evidence_summary", "") or "")
            + " "
            + str(getattr(row, "pipeline_handling", "") or "")
        )
        for m_yr, m_st, m_f10 in _ERRATA_FIPS10_RE.findall(evidence):
            juris_keys.add((int(m_yr), m_st.upper(), m_f10))
        if scope == "statewide" and st:
            for yr in years:
                state_year_keys.add((yr, st))
    return juris_keys, state_year_keys


def _apply_core_eavs_rates_and_guards(
    spine: pd.DataFrame,
    *,
    data_dir: Path,
    pbw_das_risk_cids: set[str] | None = None,
) -> pd.DataFrame:
    """Compute core EAVS columns, derived rates, and all safety/privacy guards."""
    df = spine.copy()

    # Rename core EAVS numeric columns into mart_9 names
    rename_map = {
        "regist_tot": "eavs_regist_tot",
        "regist_actv": "eavs_regist_actv",
        "turnout_tot": "eavs_turnout_tot",
        "turnout_ed": "eavs_turnout_ed",
        "turnout_ev": "eavs_turnout_ev",
        "turnout_mail": "eavs_turnout_mail",
        "mail_trans_tot": "eavs_mail_trans_tot",
        "mail_ret": "eavs_mail_ret",
        "mail_count": "eavs_mail_count",
        "mail_rej_tot": "eavs_mail_rej_tot",
        "remov_tot": "eavs_remov_tot",
        "remov_novote": "eavs_remov_novote_a12e",
        "pworker_tot": "eavs_pworker_tot",
        "prov_tot": "eavs_prov_tot",
        "prov_rej": "eavs_prov_rej",
    }
    for src, dst in rename_map.items():
        df[dst] = _safe_num(df[src]) if src in df.columns else np.nan

    # 1. Dynamic 4x pollworker statutory floor detection (>=95% of >=10 units per state-year)
    floor_sy: set[tuple[int, str]] = set()
    if "precinct_tot" in df.columns:
        prec = _safe_num(df["precinct_tot"])
        pw = df["eavs_pworker_tot"]
        for (yr_val, st_val), idx in df.groupby(["Year", "State_Abbr"]).groups.items():
            sub_pw = pw.loc[idx]
            sub_pr = prec.loc[idx]
            valid = sub_pw.notna() & sub_pr.notna() & (sub_pr > 0.0)
            n_valid = int(valid.sum())
            if n_valid >= _PWORKER_FLOOR_MIN_UNITS:
                exact_4x = (sub_pw.loc[valid] == 4.0 * sub_pr.loc[valid]).mean()
                if float(exact_4x) >= _PWORKER_FLOOR_MIN_SHARE:
                    floor_sy.add((int(yr_val), str(st_val)))

    sy_pairs = list(
        zip(df["Year"].astype(int).tolist(), df["State_Abbr"].astype(str).tolist(), strict=True)
    )
    pworker_floor_flag = pd.Series(
        [pair in floor_sy for pair in sy_pairs], index=df.index, dtype="bool"
    )
    df["eavs_pworker_statutory_floor_flag"] = pworker_floor_flag

    # 2. Vermont VT_S_TOWN_FIPS_SHIFT quarantine flag (2014, 2016, 2020, 2024)
    vt_quarantine = (
        ((df["State_Abbr"] == "VT") & df["Year"].isin(_VT_SHIFT_YEARS)).fillna(False).astype("bool")
    )
    df["vt_shift_quarantine_flag"] = vt_quarantine

    # 3. CT 2024 Windsor/Stratford & RI 2020 DF-swap + upstream_errata.csv flags
    ct_2024_purge_err = (
        (df["State_Abbr"] == "CT")
        & (df["Year"] == 2024)
        & df["canonical_geo_id"].isin(_CT_2024_PURGE_ERRATA_CIDS)
    ).fillna(False)
    ri_2020_pw_err = (
        (df["State_Abbr"] == "RI")
        & (df["Year"] == 2020)
        & df["canonical_geo_id"].isin(_RI_2020_PWORKER_ERRATA_CIDS)
    ).fillna(False)

    err_juris_keys, err_sy_keys = _load_vcu_errata_keys()
    err_juris_match = pd.Series(
        [
            (int(yr), str(st), str(f10)) in err_juris_keys if f10 is not None else False
            for yr, st, f10 in zip(
                df["Year"].astype(int).tolist(),
                df["State_Abbr"].astype(str).tolist(),
                df["fips_10_digit"].tolist(),
                strict=True,
            )
        ],
        index=df.index,
        dtype="bool",
    )
    err_sy_match = pd.Series(
        [pair in err_sy_keys for pair in sy_pairs], index=df.index, dtype="bool"
    )
    df["has_upstream_errata_flag"] = (
        vt_quarantine
        | pworker_floor_flag
        | ct_2024_purge_err
        | ri_2020_pw_err
        | err_juris_match
        | err_sy_match
    ).astype("bool")

    # 4. Core derived rates (before small-N & VT quarantine)
    df["eavs_turnout_rate_registered"] = _safe_rate(
        df["eavs_turnout_tot"], df["eavs_regist_tot"], max_val=1.0
    )

    # Mail return & rejection rates with RI 2020 split (identical to mart_2)
    sent = df["eavs_mail_trans_tot"]
    ret = df["eavs_mail_ret"]
    mcnt = df["eavs_mail_count"]
    rej = df["eavs_mail_rej_tot"]
    tmail = df["eavs_turnout_mail"]

    is_ri_2020_sent_eq_counted = (
        (df["State_Abbr"] == "RI")
        & (df["Year"] == 2020)
        & sent.notna()
        & mcnt.notna()
        & ret.notna()
        & rej.notna()
        & (sent == mcnt)
        & (ret == (mcnt + rej))
        & (ret > 0.0)
        & (rej >= 0.0)
    ).fillna(False)

    mail_base_bad = (
        (rej > ret).fillna(False)
        | (ret < mcnt).fillna(False)
        | ((mcnt == ret).fillna(False) & (rej > 0.0).fillna(False))
        | ((sent == 0.0).fillna(False) & (ret == 0.0).fillna(False) & (tmail > 0.0).fillna(False))
    )
    mail_ret_rate_bad = mail_base_bad | (ret > sent).fillna(False) | is_ri_2020_sent_eq_counted
    mail_rej_rate_bad = mail_base_bad | ((ret > sent).fillna(False) & (~is_ri_2020_sent_eq_counted))

    df["eavs_mail_return_rate"] = _safe_rate(ret, sent, max_val=1.0).mask(mail_ret_rate_bad, np.nan)
    df["eavs_mail_rejection_rate"] = _safe_rate(rej, ret, max_val=1.0).mask(
        mail_rej_rate_bad, np.nan
    )

    # Purge rate (mask CT 2024 Windsor & Stratford)
    df["eavs_purge_rate_tot"] = _safe_rate(
        df["eavs_remov_tot"], df["eavs_regist_tot"], max_val=1.0
    ).mask(ct_2024_purge_err, np.nan)

    # Provisional rejection rate
    df["eavs_provisional_rejection_rate"] = _safe_rate(
        df["eavs_prov_rej"], df["eavs_prov_tot"], max_val=1.0
    )

    # Voters per pollworker (in-person ED + EV numerator, pworker_tot >= 1, masked on 4x floor)
    ed_turn = df["eavs_turnout_ed"]
    ev_turn = df["eavs_turnout_ev"]
    ed_na_s, ev_na_s, sent_avail = _load_sentinel_mode_flags(data_dir, df)
    both_ip = ed_turn.notna() & ev_turn.notna()
    if sent_avail:
        ed_only_ok = ed_turn.notna() & ev_turn.isna() & ev_na_s
        ev_only_ok = ed_turn.isna() & ev_turn.notna() & ed_na_s
    else:
        ed_only_ok = ed_turn.notna() & ev_turn.isna()
        ev_only_ok = ed_turn.isna() & ev_turn.notna()
    in_person_num = pd.Series(np.nan, index=df.index, dtype="float64")
    in_person_num = in_person_num.mask(both_ip, ed_turn + ev_turn)
    in_person_num = in_person_num.mask(ed_only_ok, ed_turn)
    in_person_num = in_person_num.mask(ev_only_ok, ev_turn)
    in_person_num = in_person_num.where(in_person_num > 0.0, np.nan)
    pw_clean = df["eavs_pworker_tot"].where(df["eavs_pworker_tot"] >= 1.0, np.nan)
    vpp = _safe_rate(in_person_num, pw_clean, max_val=None)
    vpp = vpp.where(vpp > 0.0, np.nan)
    vpp = vpp.mask(pworker_floor_flag | ri_2020_pw_err, np.nan)
    df["eavs_voters_per_pollworker"] = vpp

    # 5. Vermont VT_S_TOWN_FIPS_SHIFT quarantine: mask ALL 15 eavs_* counts & ALL 6 eavs_* rates
    if vt_quarantine.any():
        for col in (*_EAVS_COUNT_OUTPUT_COLS, *_EAVS_RATE_OUTPUT_COLS):
            df[col] = df[col].mask(vt_quarantine, np.nan)

    # 6. Small-N suppression (< 30, Kuriwaki et al. 2023) on non-VT-quarantined rows:
    # - When 0 < eavs_regist_tot < 30, suppress ALL 6 derived EAVS rates.
    # - Suppress ballot/provisional rates when their own positive denominator < 30.
    # - Suppress eavs_voters_per_pollworker when its positive in-person turnout numerator < 30
    #   (leaving medium towns with e.g. 15 pollworkers and 1,500 in-person voters unsuppressed).
    small_reg = (
        (~vt_quarantine)
        & df["eavs_regist_tot"].notna()
        & (df["eavs_regist_tot"] > 0.0)
        & (df["eavs_regist_tot"] < _SMALL_N_DENOM_THRESHOLD)
    )
    small_mtrans = (
        (~vt_quarantine)
        & df["eavs_mail_trans_tot"].notna()
        & (df["eavs_mail_trans_tot"] > 0.0)
        & (df["eavs_mail_trans_tot"] < _SMALL_N_DENOM_THRESHOLD)
    )
    small_mret = (
        (~vt_quarantine)
        & df["eavs_mail_ret"].notna()
        & (df["eavs_mail_ret"] > 0.0)
        & (df["eavs_mail_ret"] < _SMALL_N_DENOM_THRESHOLD)
    )
    small_prov = (
        (~vt_quarantine)
        & df["eavs_prov_tot"].notna()
        & (df["eavs_prov_tot"] > 0.0)
        & (df["eavs_prov_tot"] < _SMALL_N_DENOM_THRESHOLD)
    )
    small_in_person = (
        (~vt_quarantine)
        & in_person_num.notna()
        & (in_person_num > 0.0)
        & (in_person_num < _SMALL_N_DENOM_THRESHOLD)
    )

    for rate_col in _EAVS_RATE_OUTPUT_COLS:
        df[rate_col] = df[rate_col].mask(small_reg, np.nan)
    df["eavs_mail_return_rate"] = df["eavs_mail_return_rate"].mask(small_mtrans, np.nan)
    df["eavs_mail_rejection_rate"] = df["eavs_mail_rejection_rate"].mask(small_mret, np.nan)
    df["eavs_provisional_rejection_rate"] = df["eavs_provisional_rejection_rate"].mask(
        small_prov, np.nan
    )
    df["eavs_voters_per_pollworker"] = df["eavs_voters_per_pollworker"].mask(
        small_in_person, np.nan
    )
    df["small_n_suppressed_flag"] = (
        small_reg | small_mtrans | small_mret | small_prov | small_in_person
    ).astype("bool")

    # 7. DAS small-area risk flag (Kenny et al. 2021): eavs_regist_tot < 100 or pbw flag
    das_flag = (
        df["eavs_regist_tot"].notna() & (df["eavs_regist_tot"] < _DAS_SMALL_AREA_REGIST_THRESHOLD)
    ).fillna(False)
    if pbw_das_risk_cids:
        das_flag = das_flag | df["canonical_geo_id"].isin(pbw_das_risk_cids).fillna(False)
    df["das_small_area_risk_flag"] = das_flag.astype("bool")

    # Convert integer EAVS counts cleanly (nullable Int64 before final Arrow cast)
    for int_col in ("eavs_mail_rej_tot", "eavs_remov_novote_a12e"):
        df[int_col] = np.floor(df[int_col]).where(df[int_col].notna(), np.nan)

    return df


# ---------------------------------------------------------------------------
# Companion VCU joins (all gracefully optional)
# ---------------------------------------------------------------------------


def _attach_ma_sec(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach MA SEC registration and turnout/mail town pillars (351/351 MA towns)."""
    ma_sub = df.loc[
        df["State_Abbr"] == "MA", ["canonical_geo_id", "Jurisdiction_Name"]
    ].drop_duplicates()
    if ma_sub.empty:
        return df

    ma_name_to_cid = _build_unambiguous_map(
        [
            (_norm_ne_town(nm), str(cid))
            for cid, nm in zip(
                ma_sub["canonical_geo_id"].tolist(),
                ma_sub["Jurisdiction_Name"].tolist(),
                strict=True,
            )
        ]
    )

    reg_path = tracker.find_first("ma_sec_registration", ("ma_sec_registration*.parquet",))
    if reg_path is not None:
        reg_df = pd.read_parquet(reg_path)
        if not reg_df.empty and {"Year", "jurisdiction_name", "registered_voters"}.issubset(
            reg_df.columns
        ):
            if "geo_level" in reg_df.columns:
                reg_df = reg_df.loc[
                    reg_df["geo_level"].astype("string").str.strip().str.lower() == "municipality"
                ].copy()
            reg_df["Year"] = pd.to_numeric(reg_df["Year"], errors="coerce").astype("Int64")
            reg_df["canonical_geo_id"] = [
                ma_name_to_cid.get(_norm_ne_town(nm)) for nm in reg_df["jurisdiction_name"].tolist()
            ]
            reg_df["ma_sec_registered_voters"] = pd.to_numeric(
                reg_df["registered_voters"], errors="coerce"
            )
            reg_clean = (
                reg_df.dropna(subset=["Year", "canonical_geo_id"])
                .groupby(["Year", "canonical_geo_id"], as_index=False)["ma_sec_registered_voters"]
                .sum(min_count=1)
            )
            reg_clean["State_Abbr"] = "MA"
            df = df.merge(
                reg_clean,
                on=["Year", "State_Abbr", "canonical_geo_id"],
                how="left",
                validate="one_to_one",
            )

    tm_path = tracker.find_first("ma_sec_turnout_mail", ("ma_sec_turnout_mail*.parquet",))
    if tm_path is not None:
        tm_df = pd.read_parquet(tm_path)
        if not tm_df.empty and {"Year", "town_name"}.issubset(tm_df.columns):
            tm_df["Year"] = pd.to_numeric(tm_df["Year"], errors="coerce").astype("Int64")
            tm_df["canonical_geo_id"] = [
                ma_name_to_cid.get(_norm_ne_town(nm)) for nm in tm_df["town_name"].tolist()
            ]
            col_map = {
                "ballots_cast": "ma_sec_ballots_cast",
                "mail_ballots_mailed": "ma_sec_mail_ballots_mailed",
                "mail_ballots_returned": "ma_sec_mail_ballots_returned",
                "mail_ballots_accepted": "ma_sec_mail_ballots_accepted",
                "mail_ballots_rejected": "ma_sec_mail_ballots_rejected",
            }
            present_dsts: list[str] = []
            for src_c, dst_c in col_map.items():
                if src_c in tm_df.columns:
                    tm_df[dst_c] = pd.to_numeric(tm_df[src_c], errors="coerce")
                    present_dsts.append(dst_c)
            if present_dsts:
                tm_clean = (
                    tm_df.dropna(subset=["Year", "canonical_geo_id"])
                    .groupby(["Year", "canonical_geo_id"], as_index=False)[present_dsts]
                    .sum(min_count=1)
                )
                tm_clean["State_Abbr"] = "MA"
                df = df.merge(
                    tm_clean,
                    on=["Year", "State_Abbr", "canonical_geo_id"],
                    how="left",
                    validate="one_to_one",
                )
    return df


def _attach_verified_voting(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach 2024 Verified Voting DRE audit at native jurisdiction grain."""
    vv_path = tracker.find_first(
        "verified_voting_dre_audit_2024_jurisdiction",
        ("verified_voting_dre_audit_2024_jurisdiction*.parquet",),
    )
    if vv_path is None:
        return df

    vv = pd.read_parquet(vv_path)
    if vv.empty:
        return df

    # Primary join on eavs_row_id
    out_flag = pd.Series(pd.NA, index=df.index, dtype="boolean")
    out_status = pd.Series(pd.NA, index=df.index, dtype="string")

    if "eavs_row_id" in vv.columns and "eavs_row_id" in df.columns:
        vv_id = vv.dropna(subset=["eavs_row_id"]).drop_duplicates("eavs_row_id", keep="first")
        m_id = df[["eavs_row_id"]].merge(
            vv_id[
                [
                    c
                    for c in (
                        "eavs_row_id",
                        "verifier_has_paperless_dre",
                        "dre_agreement_status",
                    )
                    if c in vv_id.columns
                ]
            ],
            on="eavs_row_id",
            how="left",
        )
        if "verifier_has_paperless_dre" in m_id.columns:
            out_flag = pd.Series(
                m_id["verifier_has_paperless_dre"].astype("boolean").to_numpy(),
                index=df.index,
                dtype="boolean",
            )
        if "dre_agreement_status" in m_id.columns:
            out_status = pd.Series(
                m_id["dre_agreement_status"].astype("string").to_numpy(),
                index=df.index,
                dtype="string",
            )

    # Fallback join on (Year, State_Abbr, fips_10_digit) where Year == 2024
    if {"Year", "State_Abbr", "fips_10_digit"}.issubset(vv.columns):
        vv_f = vv.copy()
        vv_f["Year"] = pd.to_numeric(vv_f["Year"], errors="coerce").astype("Int64")
        vv_f["State_Abbr"] = vv_f["State_Abbr"].astype("string").str.strip().str.upper()
        vv_f["fips_10_digit"] = vv_f["fips_10_digit"].astype("string").str.strip()
        vv_f = vv_f.loc[(vv_f["Year"] == 2024) & vv_f["fips_10_digit"].notna()].drop_duplicates(
            ["Year", "State_Abbr", "fips_10_digit"], keep="first"
        )
        if not vv_f.empty:
            m_f = df[["Year", "State_Abbr", "fips_10_digit"]].merge(
                vv_f[
                    [
                        c
                        for c in (
                            "Year",
                            "State_Abbr",
                            "fips_10_digit",
                            "verifier_has_paperless_dre",
                            "dre_agreement_status",
                        )
                        if c in vv_f.columns
                    ]
                ],
                on=["Year", "State_Abbr", "fips_10_digit"],
                how="left",
            )
            if "verifier_has_paperless_dre" in m_f.columns:
                fb_flag = pd.Series(
                    m_f["verifier_has_paperless_dre"].astype("boolean").to_numpy(),
                    index=df.index,
                    dtype="boolean",
                )
                out_flag = out_flag.where(out_flag.notna(), fb_flag)
            if "dre_agreement_status" in m_f.columns:
                fb_st = pd.Series(
                    m_f["dre_agreement_status"].astype("string").to_numpy(),
                    index=df.index,
                    dtype="string",
                )
                out_status = out_status.where(out_status.notna(), fb_st)

    # Validate agreement status enum strictly
    out_status = out_status.where(out_status.isin(DRE_AGREEMENT_STATUSES), pd.NA)
    df["vv_has_paperless_dre"] = out_flag
    df["vv_dre_agreement_status"] = out_status
    return df


def _attach_publici_polling(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach Public Integrity polling site/precinct counts (Year <= 2020) at VCU grain."""
    pub_path = tracker.find_first(
        "publici_polling_jurisdiction_panel",
        ("publici_polling_jurisdiction_panel*.parquet",),
    )
    if pub_path is None:
        return df

    pub = pd.read_parquet(pub_path)
    if pub.empty or not {"Year", "State_Abbr", "jurisdiction_name"}.issubset(pub.columns):
        return df

    pub["Year"] = pd.to_numeric(pub["Year"], errors="coerce").astype("Int64")
    pub["State_Abbr"] = pub["State_Abbr"].astype("string").str.strip().str.upper()
    pub = pub.loc[pub["Year"].notna() & (pub["Year"] <= 2020)].copy()
    if pub.empty:
        return df

    # Build spine lookups per state
    spine_unique = df[
        ["State_Abbr", "canonical_geo_id", "Jurisdiction_Name", "geo_resolution"]
    ].drop_duplicates(["State_Abbr", "canonical_geo_id"])

    ne6_pairs: list[tuple[tuple[str, str], str]] = []
    wi_pairs: list[tuple[tuple[str | None, str], str]] = []
    il_mo_pairs: list[tuple[tuple[str, str], str]] = []

    for row in spine_unique.itertuples(index=False):
        st = str(row.State_Abbr)
        cid = str(row.canonical_geo_id)
        nm = row.Jurisdiction_Name
        if st in _NE6_STATES:
            norm = _norm_ne_town(nm, strip_nh_zero=(st == "NH"))
            if norm:
                ne6_pairs.append(((st, norm), cid))
        elif st == "WI":
            mtype, base = _parse_wi_spine_type_and_name(nm)
            if base:
                wi_pairs.append(((mtype, base), cid))
        elif st in {"IL", "MO"}:
            up = _clean_text_upper(nm)
            if up:
                il_mo_pairs.append(((st, up), cid))
                stripped = _MA_TOWN_SUFFIX_RE.sub("", up).strip()
                if stripped:
                    il_mo_pairs.append(((st, stripped), cid))

    ne6_map = _build_unambiguous_map(ne6_pairs)
    wi_map = _build_unambiguous_map(wi_pairs)
    il_mo_map = _build_unambiguous_map(il_mo_pairs)

    mapped_cids: list[str | None] = []
    for st_val, raw_name in zip(
        pub["State_Abbr"].tolist(), pub["jurisdiction_name"].tolist(), strict=True
    ):
        st = str(st_val)
        jname = _clean_text_upper(raw_name)
        cid_hit: str | None = None
        if st in _NE6_STATES:
            cid_hit = ne6_map.get((st, _norm_ne_town(jname, strip_nh_zero=(st == "NH"))))
        elif st == "WI":
            rhs = jname.split(" | ", 1)[1].strip() if " | " in jname else jname
            mtype, base = _parse_wi_spine_type_and_name(rhs)
            cid_hit = wi_map.get((mtype, base))
        elif st == "IL":
            m_city = _IL_CITY_OF_RE.match(jname)
            cand = f"{m_city.group(1).strip()} CITY" if m_city else jname
            cid_hit = il_mo_map.get((st, cand))
        elif st == "MO":
            cid_hit = il_mo_map.get((st, jname))
        mapped_cids.append(cid_hit)

    pub["canonical_geo_id"] = pd.Series(mapped_cids, index=pub.index, dtype="string")
    pub["publici_distinct_site_count"] = (
        pd.to_numeric(pub["distinct_site_count"], errors="coerce")
        if "distinct_site_count" in pub.columns
        else np.nan
    )
    pub["publici_distinct_precinct_count"] = (
        pd.to_numeric(pub["distinct_precinct_count"], errors="coerce")
        if "distinct_precinct_count" in pub.columns
        else np.nan
    )
    matched = pub.dropna(subset=["Year", "State_Abbr", "canonical_geo_id"])
    if matched.empty:
        return df

    agg = matched.groupby(["Year", "State_Abbr", "canonical_geo_id"], as_index=False)[
        ["publici_distinct_site_count", "publici_distinct_precinct_count"]
    ].sum(min_count=1)
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_mohr_vcu_finance(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach Mohr General Finance at native VCU/town grain via Wave 1C export_vcu_mohr_general."""
    mohr_path = tracker.find_first("mohr_general_finance", ("mohr_general_finance*.parquet",))
    if mohr_path is None:
        return df

    mohr_raw = pd.read_parquet(mohr_path)
    if mohr_raw.empty:
        return df

    vcu_mohr = export_vcu_mohr_general(mohr_raw)
    if vcu_mohr.empty:
        return df

    vcu_mohr = vcu_mohr.loc[
        vcu_mohr["Year"].notna()
        & ((vcu_mohr["Year"] % 2) == 0)
        & vcu_mohr["total_expenditure"].notna()
    ].copy()
    if vcu_mohr.empty:
        return df

    valid_cids = set(df["canonical_geo_id"].dropna().astype(str).tolist())
    # CT last-5 MCD lookup (bridges legacy 090xx vs PR 091xx prefixes if needed)
    ct_last5_map = _build_unambiguous_map(
        [
            (str(cid)[-5:], str(cid))
            for cid in df.loc[df["State_Abbr"] == "CT", "canonical_geo_id"].dropna().unique()
            if len(str(cid)) == 10
        ]
    )
    # Municipal-board fallback lookup (e.g., IL Chicago/Rockford/Bloomington/East St. Louis)
    board_spine = df.loc[
        df["geo_resolution"] == "municipal_board",
        ["State_Abbr", "canonical_geo_id", "Jurisdiction_Name"],
    ].drop_duplicates(["State_Abbr", "canonical_geo_id"])
    board_name_map = _build_unambiguous_map(
        [
            ((str(st), _norm_ne_town(nm)), str(cid))
            for st, cid, nm in zip(
                board_spine["State_Abbr"].tolist(),
                board_spine["canonical_geo_id"].tolist(),
                board_spine["Jurisdiction_Name"].tolist(),
                strict=True,
            )
            if _norm_ne_town(nm)
        ]
    )

    cids: list[str | None] = []
    jnames = (
        vcu_mohr["jurisdiction_name"].tolist()
        if "jurisdiction_name" in vcu_mohr.columns
        else [None] * len(vcu_mohr)
    )
    for st_val, f10_val, ct_val, jname_val in zip(
        vcu_mohr["State_Abbr"].tolist(),
        vcu_mohr["fips_10_digit"].tolist(),
        vcu_mohr["ct_town_fips"].tolist(),
        jnames,
        strict=True,
    ):
        st = clean_opt_str_scalar(st_val) or ""
        f10 = clean_opt_str_scalar(f10_val)
        ctf = clean_opt_str_scalar(ct_val)
        hit: str | None = None
        if f10 and f10 in valid_cids:
            hit = f10
        elif st == "CT":
            tok = ctf or f10
            if tok and len(tok) >= 5:
                hit = ct_last5_map.get(tok[-5:])
        elif jname_val is not None:
            norm_j = _norm_ne_town(jname_val)
            if norm_j:
                hit = board_name_map.get((st, norm_j))
        cids.append(hit)

    vcu_mohr["canonical_geo_id"] = pd.Series(cids, index=vcu_mohr.index, dtype="string")
    matched = vcu_mohr.dropna(subset=["Year", "State_Abbr", "canonical_geo_id"]).copy()
    if matched.empty:
        return df

    agg = (
        matched.groupby(["Year", "State_Abbr", "canonical_geo_id"], as_index=False)[
            "total_expenditure"
        ]
        .sum(min_count=1)
        .rename(columns={"total_expenditure": "mohr_vcu_total_expenditure_usd"})
    )
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_state_comptroller(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach CT OPM UCOA and WI DOR CMREB municipal spending at native VCU grain."""
    sc_path = tracker.find_first(
        "state_comptroller_elections", ("state_comptroller_elections*.parquet",)
    )
    if sc_path is None:
        return df

    sc = pd.read_parquet(sc_path)
    if sc.empty or not {"Year", "State_Abbr", "reported_amount_usd"}.issubset(sc.columns):
        return df

    sc["Year"] = pd.to_numeric(sc["Year"], errors="coerce").astype("Int64")
    sc["State_Abbr"] = sc["State_Abbr"].astype("string").str.strip().str.upper()
    sc["reported_amount_usd"] = pd.to_numeric(sc["reported_amount_usd"], errors="coerce")
    sc = sc.loc[
        sc["Year"].notna() & ((sc["Year"] % 2) == 0) & sc["reported_amount_usd"].notna()
    ].copy()
    if sc.empty:
        return df

    jtype_low = (
        sc["jurisdiction_type"].astype("string").str.strip().str.lower().fillna("")
        if "jurisdiction_type" in sc.columns
        else pd.Series("", index=sc.index, dtype="string")
    )
    sc = sc.loc[jtype_low != "county"].copy()
    if sc.empty:
        return df

    # Build CT last-5 MCD map & year-scoped WI maps from spine (keying by Year prevents
    # cross-year FIPS change collisions such as WI_31550 -> WI_31525 Village of Greenville).
    ct_last5_map = _build_unambiguous_map(
        [
            (str(cid)[-5:], str(cid))
            for cid in df.loc[df["State_Abbr"] == "CT", "canonical_geo_id"].dropna().unique()
            if len(str(cid)) == 10
        ]
    )
    wi_spine = df.loc[
        df["State_Abbr"] == "WI",
        ["Year", "canonical_geo_id", "Jurisdiction_Name", "county_fips_2022"],
    ].drop_duplicates(["Year", "canonical_geo_id"])
    wi_yr_county_pairs: list[tuple[tuple[int, str | None, str, str], str]] = []
    wi_yr_compact_county_pairs: list[tuple[tuple[int, str | None, str, str], str]] = []
    wi_yr_fallback_pairs: list[tuple[tuple[int, str | None, str], str]] = []
    wi_yr_compact_fallback_pairs: list[tuple[tuple[int, str | None, str], str]] = []
    wi_yr_tv_county_pairs: list[tuple[tuple[int, str, str], str]] = []
    wi_yr_tv_compact_county_pairs: list[tuple[tuple[int, str, str], str]] = []
    for row in wi_spine.itertuples(index=False):
        yr = int(row.Year)
        cid = str(row.canonical_geo_id)
        mtype, base = _parse_wi_spine_type_and_name(row.Jurisdiction_Name)
        cfips = clean_opt_str_scalar(row.county_fips_2022)
        if base:
            cbase = _compact_alnum(base)
            wi_yr_fallback_pairs.append(((yr, mtype, base), cid))
            if cbase:
                wi_yr_compact_fallback_pairs.append(((yr, mtype, cbase), cid))
            if cfips:
                wi_yr_county_pairs.append(((yr, mtype, base, cfips), cid))
                if cbase:
                    wi_yr_compact_county_pairs.append(((yr, mtype, cbase, cfips), cid))
                if mtype in {"town", "village"}:
                    wi_yr_tv_county_pairs.append(((yr, base, cfips), cid))
                    if cbase:
                        wi_yr_tv_compact_county_pairs.append(((yr, cbase, cfips), cid))
    wi_yr_county_map = _build_unambiguous_map(wi_yr_county_pairs)
    wi_yr_compact_county_map = _build_unambiguous_map(wi_yr_compact_county_pairs)
    wi_yr_fallback_map = _build_unambiguous_map(wi_yr_fallback_pairs)
    wi_yr_compact_fallback_map = _build_unambiguous_map(wi_yr_compact_fallback_pairs)
    wi_yr_tv_county_map = _build_unambiguous_map(wi_yr_tv_county_pairs)
    wi_yr_tv_compact_county_map = _build_unambiguous_map(wi_yr_tv_compact_county_pairs)

    cids: list[str | None] = []
    for row in sc.itertuples(index=False):
        yr = int(row.Year)
        st = str(getattr(row, "State_Abbr", "") or "").upper()
        portal = str(getattr(row, "source_portal", "") or "").lower()
        hit: str | None = None
        if st == "CT" or portal == "ct_opm_ucoa":
            ct_tf = clean_opt_str_scalar(getattr(row, "ct_town_fips", None))
            if ct_tf and len(ct_tf) >= 5:
                hit = ct_last5_map.get(ct_tf[-5:])
        elif st == "WI" or portal == "wi_dor_cmreb":
            jt = (clean_opt_str_scalar(getattr(row, "jurisdiction_type", None)) or "").lower()
            nm = _norm_wi_comptroller_name(getattr(row, "jurisdiction_name", None))
            cf = clean_opt_str_scalar(getattr(row, "county_fips_2022", None))
            if nm:
                cnm = _compact_alnum(nm)
                if cf:
                    hit = wi_yr_county_map.get((yr, jt, nm, cf))
                    if hit is None and cnm:
                        hit = wi_yr_compact_county_map.get((yr, jt, cnm, cf))
                if hit is None:
                    hit = wi_yr_fallback_map.get((yr, jt, nm))
                if hit is None and cnm:
                    hit = wi_yr_compact_fallback_map.get((yr, jt, cnm))
                # Unambiguous same-county Town<->Village fallback (e.g., municipal incorporation)
                if hit is None and cf and jt in {"town", "village"}:
                    hit = wi_yr_tv_county_map.get((yr, nm, cf))
                    if hit is None and cnm:
                        hit = wi_yr_tv_compact_county_map.get((yr, cnm, cf))
        cids.append(hit)

    sc["canonical_geo_id"] = pd.Series(cids, index=sc.index, dtype="string")
    matched = sc.dropna(subset=["Year", "State_Abbr", "canonical_geo_id"]).copy()
    if matched.empty:
        return df

    if "coa_scope_grade" not in matched.columns:
        matched["coa_scope_grade"] = pd.NA

    agg = matched.groupby(["Year", "State_Abbr", "canonical_geo_id"], as_index=False).agg(
        comptroller_vcu_spend_total_usd=("reported_amount_usd", lambda s: s.sum(min_count=1)),
        comptroller_vcu_coa_scope_grade=("coa_scope_grade", _first_non_null),
    )
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_irs990_vcu_grants(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach IRS Form 990 municipal election grants at native VCU grain (Boston, Kenosha, etc.)."""
    irs_path = tracker.find_first(
        "irs_990_election_grants_2021_2025",
        ("irs_990_election_grants_2021_2025*.parquet",),
    )
    if irs_path is None:
        return df

    irs = pd.read_parquet(irs_path)
    if irs.empty or not {
        "tax_year",
        "recipient_state",
        "recipient_name",
        "total_grant_usd",
    }.issubset(irs.columns):
        return df

    # Filter strictly to governmental grantees, excluding statewide agencies & NYC 5-borough BoE.
    irc_col = (
        irs["recipient_irc_section"].tolist()
        if "recipient_irc_section" in irs.columns
        else [None] * len(irs)
    )
    keep_flags: list[bool] = []
    for r_name, r_irc in zip(irs["recipient_name"].tolist(), irc_col, strict=True):
        name_s = clean_opt_str_scalar(r_name) or ""
        if not name_s:
            keep_flags.append(False)
            continue
        if _IRS990_STATEWIDE_AGENCY_RE.search(name_s) or _IRS990_NYC_BOE_RE.search(name_s):
            keep_flags.append(False)
            continue
        keep_flags.append(classify_irs990_government_grantee(name_s, r_irc))

    gov = irs.loc[keep_flags].copy()
    if gov.empty:
        return df

    gov["tax_year_num"] = pd.to_numeric(gov["tax_year"], errors="coerce")
    gov["total_grant_usd"] = pd.to_numeric(gov["total_grant_usd"], errors="coerce")
    gov["State_Abbr"] = gov["recipient_state"].astype("string").str.strip().str.upper()
    gov = gov.dropna(subset=["tax_year_num", "State_Abbr", "total_grant_usd"]).copy()
    if gov.empty:
        return df

    gov["Year"] = (((gov["tax_year_num"].astype("int64") + 1) // 2) * 2).astype("Int64")

    # Build year-scoped unambiguous county+state maps from VCU spine (avoids cross-year FIPS
    # collisions and disambiguates duplicate WI town names when county_fips_2022 is present).
    spine_unique = df[
        [
            "Year",
            "State_Abbr",
            "canonical_geo_id",
            "Jurisdiction_Name",
            "vcu_admin_grain",
            "county_fips_2022",
        ]
    ].drop_duplicates(["Year", "State_Abbr", "canonical_geo_id"])
    typed_cf_pairs: list[tuple[tuple[int, str, str, str, str], str]] = []
    typed_pairs: list[tuple[tuple[int, str, str, str], str]] = []
    bare_cf_pairs: list[tuple[tuple[int, str, str, str], str]] = []
    bare_pairs: list[tuple[tuple[int, str, str], str]] = []
    for row in spine_unique.itertuples(index=False):
        yr = int(row.Year)
        st = str(row.State_Abbr)
        cid = str(row.canonical_geo_id)
        cf = clean_opt_str_scalar(row.county_fips_2022)
        jname = row.Jurisdiction_Name
        base = _norm_irs990_st_token(
            normalize_irs990_muni_name(
                _NH_WARD_ZERO_RE.sub("", str(jname or "").strip()) if st == "NH" else jname
            )
        )
        if not base:
            continue
        bare_pairs.append(((yr, st, base), cid))
        if cf:
            bare_cf_pairs.append(((yr, st, cf, base), cid))
        grain = str(row.vcu_admin_grain or "").lower()
        if grain in {"city", "town", "village", "township"}:
            typed_pairs.append(((yr, st, grain, base), cid))
            if cf:
                typed_cf_pairs.append(((yr, st, cf, grain, base), cid))
        # Also allow bare name with MA ' T' stripped
        if st == "MA":
            ma_base = _norm_irs990_st_token(_norm_ne_town(jname))
            if ma_base:
                bare_pairs.append(((yr, st, ma_base), cid))
                if cf:
                    bare_cf_pairs.append(((yr, st, cf, ma_base), cid))

    typed_cf_map = _build_unambiguous_map(typed_cf_pairs)
    typed_map = _build_unambiguous_map(typed_pairs)
    bare_cf_map = _build_unambiguous_map(bare_cf_pairs)
    bare_map = _build_unambiguous_map(bare_pairs)

    cf_col = (
        gov["county_fips_2022"].tolist() if "county_fips_2022" in gov.columns else [None] * len(gov)
    )
    matched_cids: list[str | None] = []
    for yr_val, st_val, cf_val, r_name in zip(
        gov["Year"].tolist(),
        gov["State_Abbr"].tolist(),
        cf_col,
        gov["recipient_name"].tolist(),
        strict=True,
    ):
        yr = int(yr_val)
        st = str(st_val)
        cf = clean_opt_str_scalar(cf_val)
        prefixed_core, base, muni_t = _parse_irs990_vcu_recipient(r_name, st)
        cand_keys = [k for k in dict.fromkeys((prefixed_core, base)) if k]
        hit: str | None = None
        for key in cand_keys:
            if cf and muni_t:
                hit = typed_cf_map.get((yr, st, cf, muni_t, key))
            if hit is None and muni_t:
                hit = typed_map.get((yr, st, muni_t, key))
            if hit is None and cf:
                hit = bare_cf_map.get((yr, st, cf, key))
            if hit is None:
                hit = bare_map.get((yr, st, key))
            if hit is not None:
                break
        matched_cids.append(hit)

    gov["canonical_geo_id"] = pd.Series(matched_cids, index=gov.index, dtype="string")
    matched = gov.dropna(subset=["Year", "State_Abbr", "canonical_geo_id"]).copy()
    if matched.empty:
        return df

    agg = (
        matched.groupby(["Year", "State_Abbr", "canonical_geo_id"], as_index=False)[
            "total_grant_usd"
        ]
        .sum(min_count=1)
        .rename(columns={"total_grant_usd": "irs990_vcu_grants_usd"})
    )
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_vra_sec203_mcd(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach VRA Section 203 MCD-level coverage per cycle (determination_year <= Year)."""
    sec_path = tracker.find_first("vra_sec203", ("vra_sec203*.parquet",))
    if sec_path is None:
        return df

    sec_df = pd.read_parquet(sec_path)
    if sec_df.empty or "determination_year" not in sec_df.columns:
        return df

    sec_df = sec_df.copy()
    sec_df["determination_year"] = pd.to_numeric(sec_df["determination_year"], errors="coerce")
    avail_det_years = sorted(
        int(y) for y in sec_df["determination_year"].dropna().unique().tolist()
    )
    if not avail_det_years:
        return df

    covered_series = pd.Series(pd.NA, index=df.index, dtype="boolean")
    lang_cnt_series = pd.Series(pd.NA, index=df.index, dtype="Int64")

    for yr_val, idx in df.groupby("Year").groups.items():
        yr_int = int(yr_val)
        eligible = [d for d in avail_det_years if d <= yr_int]
        if not eligible:
            continue
        active_det = max(eligible)
        sec_slice = sec_df.loc[sec_df["determination_year"] == active_det].copy()
        sub = df.loc[idx].copy()

        # Construct slim EAVS + geo_bridge frames compatible with join_sec203_to_eavs
        # Use FIPSCode (preserving 5-digit WI codes and 10-digit NE COUSUB codes).
        sub_eavs = pd.DataFrame(
            {
                "eavs_row_id": sub["eavs_row_id"].astype("string"),
                "Year": sub["Year"].astype("int64"),
                "State_Abbr": sub["State_Abbr"].astype("string"),
                "FIPSCode": sub["FIPSCode"].astype("string"),
                "Jurisdiction_Name": sub["Jurisdiction_Name"].astype("string"),
            },
            index=sub.index,
        )
        sub_bridge = pd.DataFrame(
            {
                "eavs_row_id": sub["eavs_row_id"].astype("string"),
                "Year": sub["Year"].astype("int64"),
                "State_Abbr": sub["State_Abbr"].astype("string"),
                "FIPSCode": sub["FIPSCode"].astype("string"),
                "Jurisdiction_Name": sub["Jurisdiction_Name"].astype("string"),
                "canonical_geo_id": sub["canonical_geo_id"].astype("string"),
                "county_fips_2020": sub["county_fips_2020"].astype("string"),
                "county_fips_2022": sub["county_fips_2022"].astype("string"),
                "geo_resolution": sub["geo_resolution"].astype("string"),
            },
            index=sub.index,
        )
        joined = join_sec203_to_eavs(
            sec_slice,
            sub_eavs,
            geo_bridge_df=sub_bridge,
            include_all_eavs_cols=False,
        )
        cov_lvl = joined["sec203_coverage_level"].astype("string").fillna("none")
        is_mcd = (cov_lvl == "mcd").to_numpy(dtype="bool")
        langs_raw = joined["sec203_languages"].tolist()
        counts: list[int] = []
        for flag, lstr in zip(is_mcd, langs_raw, strict=True):
            if not flag:
                counts.append(0)
            else:
                parts = [p.strip() for p in str(lstr or "").split(";") if p.strip()]
                counts.append(max(len(parts), 1))
        covered_series.loc[idx] = is_mcd
        lang_cnt_series.loc[idx] = counts

    df["vra_sec203_mcd_covered"] = covered_series
    df["vra_sec203_mcd_language_count"] = lang_cnt_series
    return df


def _attach_wi_list_maintenance(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach WI municipal list maintenance (report_year 2023 -> 2024) via exact uppercase name."""
    wi_path = tracker.find_first("wi_list_maintenance_muni", ("wi_list_maintenance_muni*.parquet",))
    if wi_path is None:
        return df

    wi = pd.read_parquet(wi_path)
    if wi.empty or not {"report_year", "municipality_name"}.issubset(wi.columns):
        return df

    wi["report_year_num"] = pd.to_numeric(wi["report_year"], errors="coerce")
    wi = wi.dropna(subset=["report_year_num", "municipality_name"]).copy()
    if wi.empty:
        return df

    wi["Year"] = (((wi["report_year_num"].astype("int64") + 1) // 2) * 2).astype("Int64")
    wi["_name_upper"] = wi["municipality_name"].astype("string").str.strip().str.upper()

    wi_spine = df.loc[
        df["State_Abbr"] == "WI", ["Year", "canonical_geo_id", "Jurisdiction_Name"]
    ].copy()
    wi_spine["_name_upper"] = wi_spine["Jurisdiction_Name"].astype("string").str.strip().str.upper()
    key_map = _build_unambiguous_map(
        [
            ((int(yr), str(nm)), str(cid))
            for yr, nm, cid in zip(
                wi_spine["Year"].tolist(),
                wi_spine["_name_upper"].tolist(),
                wi_spine["canonical_geo_id"].tolist(),
                strict=True,
            )
            if nm
        ]
    )

    wi["canonical_geo_id"] = [
        key_map.get((int(yr), str(nm)))
        for yr, nm in zip(wi["Year"].tolist(), wi["_name_upper"].tolist(), strict=True)
    ]
    wi["wi_list_maint_total_deactivated"] = (
        pd.to_numeric(wi["total_deactivated"], errors="coerce")
        if "total_deactivated" in wi.columns
        else np.nan
    )
    wi["wi_list_maint_no_response"] = (
        pd.to_numeric(wi["no_response"], errors="coerce") if "no_response" in wi.columns else np.nan
    )
    matched = wi.dropna(subset=["Year", "canonical_geo_id"]).copy()
    if matched.empty:
        return df

    agg = matched.groupby(["Year", "canonical_geo_id"], as_index=False)[
        ["wi_list_maint_total_deactivated", "wi_list_maint_no_response"]
    ].sum(min_count=1)
    agg["State_Abbr"] = "WI"
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_ri_rla(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach RI RLA sampled batch counts and audited ballots by municipality."""
    ri_path = tracker.find_first("ri_rla_sampled_batches", ("ri_rla_sampled_batches*.parquet",))
    if ri_path is None:
        return df

    ri = pd.read_parquet(ri_path)
    if ri.empty or not {"election_year", "municipality_name"}.issubset(ri.columns):
        return df

    ri_spine = df.loc[
        df["State_Abbr"] == "RI", ["canonical_geo_id", "Jurisdiction_Name"]
    ].drop_duplicates("canonical_geo_id")
    ri_map = _build_unambiguous_map(
        [
            (_norm_ne_town(nm), str(cid))
            for cid, nm in zip(
                ri_spine["canonical_geo_id"].tolist(),
                ri_spine["Jurisdiction_Name"].tolist(),
                strict=True,
            )
        ]
    )
    ri["Year"] = pd.to_numeric(ri["election_year"], errors="coerce").astype("Int64")
    ri["canonical_geo_id"] = [
        ri_map.get(_norm_ne_town(nm)) for nm in ri["municipality_name"].tolist()
    ]
    ri["ballots_in_batch"] = (
        pd.to_numeric(ri["ballots_in_batch"], errors="coerce")
        if "ballots_in_batch" in ri.columns
        else np.nan
    )
    matched = ri.dropna(subset=["Year", "canonical_geo_id"]).copy()
    if matched.empty:
        return df

    agg = matched.groupby(["Year", "canonical_geo_id"], as_index=False).agg(
        ri_rla_batches_audited=("municipality_name", "size"),
        ri_rla_ballots_audited=("ballots_in_batch", lambda s: s.sum(min_count=1)),
    )
    agg["State_Abbr"] = "RI"
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_me_absentee(df: pd.DataFrame, tracker: _VcuSourceTracker) -> pd.DataFrame:
    """Attach Maine absentee summary (calling Wave 1A footer-stripper first)."""
    me_path = tracker.find_first("me_absentee_summary", ("me_absentee_summary*.parquet",))
    if me_path is None:
        return df

    me_raw = pd.read_parquet(me_path)
    if me_raw.empty:
        return df

    me_clean = clean_me_absentee_summary_frame(me_raw)
    if me_clean.empty or not {"Year", "municipality", "ballot_status", "ballot_count"}.issubset(
        me_clean.columns
    ):
        return df

    me_spine = df.loc[
        df["State_Abbr"] == "ME", ["canonical_geo_id", "Jurisdiction_Name"]
    ].drop_duplicates("canonical_geo_id")
    exact_pairs: list[tuple[str, str]] = []
    bare_pairs: list[tuple[str, str]] = []
    for cid, nm in zip(
        me_spine["canonical_geo_id"].tolist(),
        me_spine["Jurisdiction_Name"].tolist(),
        strict=True,
    ):
        norm = normalize_me_municipality_name(nm)
        if not norm:
            continue
        exact_pairs.append((norm, str(cid)))
        bare = _ME_SUFFIX_STRIP_RE.sub("", norm).strip()
        if bare and bare != norm:
            bare_pairs.append((bare, str(cid)))
    exact_map = _build_unambiguous_map(exact_pairs)
    bare_map = _build_unambiguous_map(bare_pairs)

    cids: list[str | None] = []
    for raw_muni in me_clean["municipality"].tolist():
        norm = normalize_me_municipality_name(raw_muni)
        hit = exact_map.get(norm)
        if hit is None and norm:
            bare = _ME_SUFFIX_STRIP_RE.sub("", norm).strip()
            hit = exact_map.get(bare) or bare_map.get(bare)
        cids.append(hit)

    me_clean["Year"] = pd.to_numeric(me_clean["Year"], errors="coerce").astype("Int64")
    me_clean["canonical_geo_id"] = pd.Series(cids, index=me_clean.index, dtype="string")
    me_clean["ballot_count"] = pd.to_numeric(me_clean["ballot_count"], errors="coerce").fillna(0)
    status_up = me_clean["ballot_status"].astype("string").str.strip().str.upper().fillna("")
    me_clean["_acc"] = np.where(status_up.isin(_ME_ACCEPTED_STATUSES), me_clean["ballot_count"], 0)
    me_clean["_rej"] = np.where(status_up.isin(_ME_REJECTED_STATUSES), me_clean["ballot_count"], 0)

    matched = me_clean.dropna(subset=["Year", "canonical_geo_id"]).copy()
    if matched.empty:
        return df

    agg = (
        matched.groupby(["Year", "canonical_geo_id"], as_index=False)[["_acc", "_rej"]]
        .sum()
        .rename(
            columns={
                "_acc": "me_absentee_ballots_accepted",
                "_rej": "me_absentee_ballots_rejected",
            }
        )
    )
    agg["State_Abbr"] = "ME"
    return df.merge(
        agg, on=["Year", "State_Abbr", "canonical_geo_id"], how="left", validate="one_to_one"
    )


def _attach_2024_precinct_presidential(
    df: pd.DataFrame, tracker: _VcuSourceTracker
) -> pd.DataFrame:
    """Attach 2024 precinct presidential totals (MEDSL primary, NYT fallback where NULL)."""
    spine_2024 = df.loc[df["Year"] == 2024].copy()
    if spine_2024.empty:
        return df

    vcu_states_2024 = sorted(spine_2024["State_Abbr"].dropna().unique().tolist())
    valid_st_cids_2024: set[tuple[str, str]] = set(
        zip(
            spine_2024["State_Abbr"].astype(str).tolist(),
            spine_2024["canonical_geo_id"].astype(str).tolist(),
            strict=True,
        )
    )

    # MA town map (used by both MEDSL and NYT)
    ma_2024 = spine_2024.loc[
        spine_2024["State_Abbr"] == "MA", ["canonical_geo_id", "Jurisdiction_Name"]
    ].drop_duplicates("canonical_geo_id")
    ma_name_to_cid = _build_unambiguous_map(
        [
            (_norm_ne_town(nm), str(cid))
            for cid, nm in zip(
                ma_2024["canonical_geo_id"].tolist(),
                ma_2024["Jurisdiction_Name"].tolist(),
                strict=True,
            )
        ]
    )

    # NH city-ward maps for MEDSL (e.g., 'MANCHESTER WARD 1' -> 'MANCHESTER 01' 3301145141)
    nh_ward_cf_pairs: list[tuple[tuple[str, str, int], str]] = []
    nh_ward_pairs: list[tuple[tuple[str, int], str]] = []
    for row in (
        spine_2024.loc[
            spine_2024["State_Abbr"] == "NH",
            ["canonical_geo_id", "Jurisdiction_Name", "county_fips_2022"],
        ]
        .drop_duplicates("canonical_geo_id")
        .itertuples(index=False)
    ):
        cid = str(row.canonical_geo_id)
        cf = clean_opt_str_scalar(row.county_fips_2022)
        nm_up = _clean_text_upper(row.Jurisdiction_Name)
        m_sp = _NH_SPINE_WARD_RE.match(nm_up)
        if m_sp:
            norm_city = _norm_ne_town(m_sp.group(1))
            ward_num = int(m_sp.group(2))
            if norm_city:
                nh_ward_pairs.append(((norm_city, ward_num), cid))
                if cf:
                    nh_ward_cf_pairs.append(((cf, norm_city, ward_num), cid))
    nh_ward_cf_map = _build_unambiguous_map(nh_ward_cf_pairs)
    nh_ward_map = _build_unambiguous_map(nh_ward_pairs)

    # ME normalized town fallback maps for MEDSL (missing/mismatched COUSUB FIPS, '/' combos)
    me_cf_pairs: list[tuple[tuple[str, str], str]] = []
    me_nm_pairs: list[tuple[str, str]] = []
    for row in (
        spine_2024.loc[
            spine_2024["State_Abbr"] == "ME",
            ["canonical_geo_id", "Jurisdiction_Name", "county_fips_2022"],
        ]
        .drop_duplicates("canonical_geo_id")
        .itertuples(index=False)
    ):
        cid = str(row.canonical_geo_id)
        cf = clean_opt_str_scalar(row.county_fips_2022)
        norm_me = _norm_me_medsl_town(row.Jurisdiction_Name)
        if norm_me:
            me_nm_pairs.append((norm_me, cid))
            if cf:
                me_cf_pairs.append(((cf, norm_me), cid))
    me_cf_map = _build_unambiguous_map(me_cf_pairs)
    me_nm_map = _build_unambiguous_map(me_nm_pairs)

    # MO municipal-board name map for MEDSL (maps 'KANSAS CITY' -> 2938000000)
    mo_name_pairs: list[tuple[str, str]] = []
    for row in (
        spine_2024.loc[
            spine_2024["State_Abbr"] == "MO",
            ["canonical_geo_id", "Jurisdiction_Name"],
        ]
        .drop_duplicates("canonical_geo_id")
        .itertuples(index=False)
    ):
        cid = str(row.canonical_geo_id)
        up = _clean_text_upper(row.Jurisdiction_Name)
        if up:
            mo_name_pairs.append((up, cid))
            stripped = _MA_TOWN_SUFFIX_RE.sub("", up).strip()
            if stripped:
                mo_name_pairs.append((stripped, cid))
    mo_name_map = _build_unambiguous_map(mo_name_pairs)

    medsl_agg = pd.DataFrame()
    medsl_path = tracker.find_first(
        "medsl_2024_official_precinct", ("medsl_2024_official_precinct*.parquet",)
    )
    if medsl_path is not None:
        dset = ds.dataset(medsl_path, format="parquet")
        avail_cols = set(dset.schema.names)
        wanted = [
            c
            for c in (
                "State_Abbr",
                "county_fips_2022",
                "jurisdiction_fips",
                "jurisdiction_name",
                "precinct",
                "office",
                "stage",
                "special",
                "party_simplified",
                "votes",
                "is_mode_total_duplicate",
                "is_residual_or_non_candidate",
            )
            if c in avail_cols
        ]
        if {"State_Abbr", "office", "votes"}.issubset(avail_cols):
            filt = (ds.field("State_Abbr").isin(vcu_states_2024)) & (
                ds.field("office") == "US PRESIDENT"
            )
            mdf = dset.to_table(columns=wanted, filter=filt).to_pandas()
            if not mdf.empty:
                keep = pd.Series(True, index=mdf.index, dtype="bool")
                if "stage" in mdf.columns:
                    keep = keep & (
                        mdf["stage"].astype("string").str.strip().str.upper() == "GEN"
                    ).fillna(False)
                if "is_mode_total_duplicate" in mdf.columns:
                    keep = keep & (~mdf["is_mode_total_duplicate"].astype("boolean").fillna(False))
                if "special" in mdf.columns:
                    keep = keep & (~mdf["special"].astype("boolean").fillna(False))
                if "is_residual_or_non_candidate" in mdf.columns:
                    keep = keep & (
                        ~mdf["is_residual_or_non_candidate"].astype("boolean").fillna(False)
                    )
                mdf = mdf.loc[keep].copy()
                mdf["votes"] = pd.to_numeric(mdf["votes"], errors="coerce")
                mdf = mdf.loc[mdf["votes"].notna() & (mdf["votes"] >= 0.0)].copy()

                if not mdf.empty:
                    cids: list[str | None] = []
                    cf_col = (
                        mdf["county_fips_2022"].tolist()
                        if "county_fips_2022" in mdf.columns
                        else [None] * len(mdf)
                    )
                    jf_col = (
                        mdf["jurisdiction_fips"].tolist()
                        if "jurisdiction_fips" in mdf.columns
                        else [None] * len(mdf)
                    )
                    jn_col = (
                        mdf["jurisdiction_name"].tolist()
                        if "jurisdiction_name" in mdf.columns
                        else [None] * len(mdf)
                    )
                    pr_col = (
                        mdf["precinct"].tolist() if "precinct" in mdf.columns else [None] * len(mdf)
                    )
                    for st_v, cf_v, jf_v, jn_v, pr_v in zip(
                        mdf["State_Abbr"].tolist(), cf_col, jf_col, jn_col, pr_col, strict=True
                    ):
                        st = str(st_v).upper()
                        cf = clean_opt_str_scalar(cf_v)
                        jf = clean_opt_str_scalar(jf_v)
                        jn = clean_opt_str_scalar(jn_v)
                        pr_s = clean_opt_str_scalar(pr_v) or ""
                        hit: str | None = None
                        if st == "MA":
                            town_raw = _MEDSL_MA_WARD_RE.sub("", pr_s).strip()
                            hit = ma_name_to_cid.get(_norm_ne_town(town_raw))
                        elif st == "WI":
                            if jf and len(jf) >= 5 and jf[-5:].isdigit():
                                cand = f"WI_{jf[-5:]}"
                                if (st, cand) in valid_st_cids_2024:
                                    hit = cand
                        elif st == "NH":
                            if jf and _TEN_DIGIT_RE.match(jf) and (st, jf) in valid_st_cids_2024:
                                hit = jf
                            else:
                                m_wd = _MEDSL_NH_WARD_RE.search(pr_s)
                                if m_wd:
                                    ward_num = int(m_wd.group(1))
                                    city_raw = jn or _MEDSL_NH_WARD_RE.sub("", pr_s).strip()
                                    norm_city = _norm_ne_town(city_raw, strip_nh_zero=True)
                                    if norm_city:
                                        if cf:
                                            hit = nh_ward_cf_map.get((cf, norm_city, ward_num))
                                        if hit is None:
                                            hit = nh_ward_map.get((norm_city, ward_num))
                        elif st == "ME":
                            if jf and _TEN_DIGIT_RE.match(jf) and (st, jf) in valid_st_cids_2024:
                                hit = jf
                            else:
                                norm_me = _norm_me_medsl_town(jn or pr_s)
                                if norm_me:
                                    if cf:
                                        hit = me_cf_map.get((cf, norm_me))
                                    if hit is None:
                                        hit = me_nm_map.get(norm_me)
                        elif st == "MO":
                            if jf and _TEN_DIGIT_RE.match(jf) and (st, jf) in valid_st_cids_2024:
                                hit = jf
                            elif jf == "36000" and (st, _MO_KANSAS_CITY_CID) in valid_st_cids_2024:
                                hit = _MO_KANSAS_CITY_CID
                            elif jn:
                                hit = mo_name_map.get(_clean_text_upper(jn))
                        elif st in {"CT", "RI", "VT", "IL"}:
                            if jf and _TEN_DIGIT_RE.match(jf) and (st, jf) in valid_st_cids_2024:
                                hit = jf
                        cids.append(hit)

                    mdf["canonical_geo_id"] = pd.Series(cids, index=mdf.index, dtype="string")
                    mdf = mdf.dropna(subset=["canonical_geo_id"]).copy()
                    if not mdf.empty:
                        party = (
                            mdf["party_simplified"]
                            .astype("string")
                            .str.strip()
                            .str.upper()
                            .fillna("")
                            if "party_simplified" in mdf.columns
                            else pd.Series("", index=mdf.index, dtype="string")
                        )
                        mdf["_dem"] = np.where(party == "DEMOCRAT", mdf["votes"], 0.0)
                        mdf["_rep"] = np.where(party == "REPUBLICAN", mdf["votes"], 0.0)
                        medsl_agg = mdf.groupby(
                            ["State_Abbr", "canonical_geo_id"], as_index=False
                        ).agg(
                            precinct_pres_votes_total=("votes", "sum"),
                            precinct_pres_votes_dem=("_dem", "sum"),
                            precinct_pres_votes_rep=("_rep", "sum"),
                        )
                        medsl_agg["Year"] = pd.Series(
                            [2024] * len(medsl_agg), index=medsl_agg.index, dtype="Int64"
                        )
                        medsl_agg["precinct_pres_source"] = "medsl_2024_official"

    # NYT 2024 fallback ONLY where MEDSL 2024 is absent
    medsl_keys: set[tuple[str, str]] = (
        set(
            zip(
                medsl_agg["State_Abbr"].astype(str).tolist(),
                medsl_agg["canonical_geo_id"].astype(str).tolist(),
                strict=True,
            )
        )
        if not medsl_agg.empty
        else set()
    )

    nyt_agg = pd.DataFrame()
    nyt_path = tracker.find_first("nyt_2024_pres_precincts", ("nyt_2024_pres_precincts*.parquet",))
    if nyt_path is not None:
        nyt = pd.read_parquet(nyt_path)
        if not nyt.empty and {"State_Abbr", "GEOID", "votes_total"}.issubset(nyt.columns):
            nyt["State_Abbr"] = nyt["State_Abbr"].astype("string").str.strip().str.upper()
            nyt = nyt.loc[nyt["State_Abbr"].isin(vcu_states_2024)].copy()
            if not nyt.empty:
                # Read-time ME fix: backfill county_fips_2022 = GEOID[:5] when 10 digits
                if "county_fips_2022" not in nyt.columns:
                    nyt["county_fips_2022"] = pd.Series(
                        [None] * len(nyt), index=nyt.index, dtype="string"
                    )
                geoid_s = nyt["GEOID"].astype("string").str.strip().fillna("")
                me_need_cf = (
                    (nyt["State_Abbr"] == "ME")
                    & nyt["county_fips_2022"].isna()
                    & geoid_s.str.match(_TEN_DIGIT_RE, na=False)
                )
                if me_need_cf.any():
                    nyt.loc[me_need_cf, "county_fips_2022"] = geoid_s.loc[me_need_cf].str.slice(
                        0, 5
                    )

                # Build town lookups for CT/NH/RI/VT and WI
                ct_nh_ri_vt_cf_pairs: list[tuple[tuple[str, str, str], str]] = []
                ct_nh_ri_vt_pairs: list[tuple[tuple[str, str], str]] = []
                wi_cf_pairs: list[tuple[tuple[str | None, str, str], str]] = []
                wi_fb_pairs: list[tuple[tuple[str | None, str], str]] = []

                for row in spine_2024[
                    ["State_Abbr", "canonical_geo_id", "Jurisdiction_Name", "county_fips_2022"]
                ].itertuples(index=False):
                    st = str(row.State_Abbr)
                    cid = str(row.canonical_geo_id)
                    cf = clean_opt_str_scalar(row.county_fips_2022)
                    if st in {"CT", "NH", "RI", "VT"}:
                        norm = _norm_ne_town(row.Jurisdiction_Name, strip_nh_zero=(st == "NH"))
                        if norm:
                            ct_nh_ri_vt_pairs.append(((st, norm), cid))
                            if cf:
                                ct_nh_ri_vt_cf_pairs.append(((st, cf, norm), cid))
                    elif st == "WI":
                        mtype, base = _parse_wi_spine_type_and_name(row.Jurisdiction_Name)
                        if base:
                            wi_fb_pairs.append(((mtype, base), cid))
                            if cf:
                                wi_cf_pairs.append(((mtype, base, cf), cid))

                ne_cf_map = _build_unambiguous_map(ct_nh_ri_vt_cf_pairs)
                ne_map = _build_unambiguous_map(ct_nh_ri_vt_pairs)
                wi_cf_map = _build_unambiguous_map(wi_cf_pairs)
                wi_fb_map = _build_unambiguous_map(wi_fb_pairs)

                nyt_cids: list[str | None] = []
                for st_v, gid_v, cf_v in zip(
                    nyt["State_Abbr"].tolist(),
                    geoid_s.tolist(),
                    nyt["county_fips_2022"].tolist(),
                    strict=True,
                ):
                    st = str(st_v)
                    gid = str(gid_v)
                    cf = clean_opt_str_scalar(cf_v)
                    hit: str | None = None
                    if st == "ME":
                        if _TEN_DIGIT_RE.match(gid) and (st, gid) in valid_st_cids_2024:
                            hit = gid
                    elif st in {"CT", "NH", "RI", "VT"}:
                        town_raw = _NYT_CT_NH_RI_VT_PREFIX_RE.sub("", gid).strip()
                        norm = _norm_ne_town(town_raw, strip_nh_zero=(st == "NH"))
                        if norm:
                            if cf:
                                hit = ne_cf_map.get((st, cf, norm))
                            if hit is None:
                                hit = ne_map.get((st, norm))
                    elif st == "MA":
                        no_pref = _NYT_PREFIX_5_RE.sub("", gid).strip()
                        town_raw = _NYT_MA_PRECINCT_SUFFIX_RE.sub("", no_pref).strip()
                        hit = ma_name_to_cid.get(_norm_ne_town(town_raw))
                    elif st == "WI":
                        no_pref = _NYT_PREFIX_5_RE.sub("", gid).strip()
                        muni_raw = _NYT_WI_WARD_SUFFIX_RE.sub("", no_pref).strip()
                        mtype, base = _parse_wi_spine_type_and_name(muni_raw)
                        if base:
                            if cf:
                                hit = wi_cf_map.get((mtype, base, cf))
                            if hit is None:
                                hit = wi_fb_map.get((mtype, base))
                    nyt_cids.append(hit)

                nyt["canonical_geo_id"] = pd.Series(nyt_cids, index=nyt.index, dtype="string")
                nyt["votes_total"] = pd.to_numeric(nyt["votes_total"], errors="coerce")
                nyt["votes_dem"] = (
                    pd.to_numeric(nyt["votes_dem"], errors="coerce")
                    if "votes_dem" in nyt.columns
                    else np.nan
                )
                nyt["votes_rep"] = (
                    pd.to_numeric(nyt["votes_rep"], errors="coerce")
                    if "votes_rep" in nyt.columns
                    else np.nan
                )
                nyt_m = nyt.dropna(subset=["canonical_geo_id", "votes_total"]).copy()
                nyt_m = nyt_m.loc[nyt_m["votes_total"] >= 0.0].copy()
                if not nyt_m.empty:
                    nyt_agg = nyt_m.groupby(["State_Abbr", "canonical_geo_id"], as_index=False).agg(
                        precinct_pres_votes_total=("votes_total", "sum"),
                        precinct_pres_votes_dem=("votes_dem", lambda s: s.sum(min_count=1)),
                        precinct_pres_votes_rep=("votes_rep", lambda s: s.sum(min_count=1)),
                    )
                    # Keep NYT strictly as fallback where MEDSL 2024 is absent
                    if medsl_keys:
                        keep_fb = [
                            (str(st), str(cid)) not in medsl_keys
                            for st, cid in zip(
                                nyt_agg["State_Abbr"].tolist(),
                                nyt_agg["canonical_geo_id"].tolist(),
                                strict=True,
                            )
                        ]
                        nyt_agg = nyt_agg.loc[keep_fb].copy()
                    if not nyt_agg.empty:
                        nyt_agg["Year"] = pd.Series(
                            [2024] * len(nyt_agg), index=nyt_agg.index, dtype="Int64"
                        )
                        nyt_agg["precinct_pres_source"] = "nyt_2024_pres"

    parts = [p for p in (medsl_agg, nyt_agg) if not p.empty]
    if not parts:
        return df

    combined = pd.concat(parts, ignore_index=True).drop_duplicates(
        subset=["Year", "State_Abbr", "canonical_geo_id"], keep="first"
    )
    return df.merge(
        combined,
        on=["Year", "State_Abbr", "canonical_geo_id"],
        how="left",
        validate="one_to_one",
    )


def _discover_pbw_das_risk_cids(tracker: _VcuSourceTracker) -> set[str]:
    """Optionally inspect local precinct block weights for ``das_small_area_risk_flag``."""
    pbw_path = tracker.find_first(
        "precinct_block_weights",
        ("precinct_2024_block_weights*.parquet", "precinct_block_weights*.parquet"),
    )
    if pbw_path is None:
        return set()
    try:
        avail = set(pq.ParquetFile(pbw_path).schema_arrow.names)
        if "das_small_area_risk_flag" not in avail:
            return set()
        id_col = next(
            (c for c in ("canonical_geo_id", "cousub_geoid_10", "fips_10_digit") if c in avail),
            None,
        )
        if id_col is None:
            return set()
        pbw = pd.read_parquet(pbw_path, columns=[id_col, "das_small_area_risk_flag"])
        flagged = pbw.loc[pbw["das_small_area_risk_flag"].astype("boolean").fillna(False)]
        return {str(v).strip() for v in flagged[id_col].dropna().tolist() if str(v).strip()}
    except Exception:
        return set()


# ---------------------------------------------------------------------------
# Public Builder & CLI Entrypoint
# ---------------------------------------------------------------------------


def build_mart_9_vcu_jurisdictions(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto", "A", "C"] = "C",
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    allowed_tiers: Collection[str] | None = None,
    skip_if_empty: bool = False,
    _preloaded: Any = None,
) -> dict[str, Any]:
    """Build Mart 9 (`mart_9_vcu_jurisdictions.parquet`) natively at VCU/town grain.

    Matches the return dict contract of ``mart_1..8`` builders so ``MART_BUILDERS`` and
    ``build_all_marts`` can invoke it directly. Runs 100% offline in Tier A on Core EAVS;
    all companion joins are gracefully optional and leave columns ``NULL`` when absent.
    """
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _VcuSourceTracker.create(base, extra_roots, allowed_tiers=allowed_tiers)

    spine, core_paths = _load_vcu_spine(base, preloaded=_preloaded)
    if spine.empty:
        out_path, resolved_tier = _resolve_output_path(
            base,
            f"{MART_9_KEY}.parquet",
            tier=tier,
            pure_tier_a=tracker.pure_tier_a,
            out_dir=out_dir,
        )
        if skip_if_empty:
            reason = f"{MART_9_KEY} produced 0 rows (no sub-county VCU rows in eavs_geo_bridge)."
            if out_path.is_file():
                try:
                    stale_rows = int(pq.read_metadata(out_path).num_rows)
                except (pa.ArrowInvalid, OSError):
                    stale_rows = -1
                if stale_rows == 0:
                    out_path.unlink()
                    stale_receipt = receipt_path_for(out_path)
                    if stale_receipt.is_file():
                        stale_receipt.unlink()
                    logger.info(f"Removed stale 0-row {MART_9_KEY} artifact at {out_path.name}.")
            logger.warning(f"Skipping empty mart {MART_9_KEY}: {reason}")
            return {
                "mart_key": MART_9_KEY,
                "parquet_path": None,
                "odcs_path": None,
                "receipt_path": None,
                "tier": resolved_tier,
                "row_count": 0,
                "col_count": int(len(MART_9_SCHEMA.names)),
                "attached_sources": sorted(tracker.attached.keys()),
                "source_datasets": sorted(tracker.attached.keys()),
                "missing_sources": sorted(set(tracker.missing)),
                "skipped_empty": True,
                "skip_reason": reason,
            }
        empty_df = apply_arrow_schema(pd.DataFrame(), MART_9_SCHEMA)
        source_urls, raw_hashes = tracker.provenance(core_paths)
        pq_path, rec_path = write_parquet_with_receipt(
            empty_df,
            out_path,
            source_urls=source_urls,
            entity_grain=ENTITY_GRAIN,
            tier=resolved_tier,
            raw_sha256=raw_hashes,
            extra_meta={"mart_key": MART_9_KEY, "pure_tier_a": tracker.pure_tier_a},
        )
        if verify_odcs:
            spec = replace(DATASET_SPECS[MART_9_KEY], tier=resolved_tier)
            contract = build_odcs_contract_from_parquet(pq_path, spec)
            assert_odcs_arrow_parity(pq_path, contract)
        return {
            "mart_key": MART_9_KEY,
            "parquet_path": pq_path,
            "odcs_path": None,
            "receipt_path": rec_path,
            "tier": resolved_tier,
            "row_count": 0,
            "col_count": int(len(empty_df.columns)),
            "attached_sources": sorted(tracker.attached.keys()),
            "source_datasets": sorted(tracker.attached.keys()),
            "missing_sources": sorted(set(tracker.missing)),
            "skipped_empty": False,
        }

    pbw_das_cids = _discover_pbw_das_risk_cids(tracker)
    df = _apply_core_eavs_rates_and_guards(spine, data_dir=base, pbw_das_risk_cids=pbw_das_cids)

    # Attach all optional native VCU companion pillars
    df = _attach_ma_sec(df, tracker)
    df = _attach_verified_voting(df, tracker)
    df = _attach_publici_polling(df, tracker)
    df = _attach_mohr_vcu_finance(df, tracker)
    df = _attach_state_comptroller(df, tracker)
    df = _attach_irs990_vcu_grants(df, tracker)
    df = _attach_vra_sec203_mcd(df, tracker)
    df = _attach_wi_list_maintenance(df, tracker)
    df = _attach_ri_rla(df, tracker)
    df = _attach_me_absentee(df, tracker)
    df = _attach_2024_precinct_presidential(df, tracker)

    # Project strictly to exact 62-column MART_9_SCHEMA and sort deterministically on PK
    for field in MART_9_SCHEMA:
        if field.name not in df.columns:
            df[field.name] = pd.NA

    df = (
        df.loc[:, list(MART_9_SCHEMA.names)]
        .sort_values(["Year", "State_Abbr", "canonical_geo_id"], kind="mergesort")
        .reset_index(drop=True)
    )
    typed_df = apply_arrow_schema(df, MART_9_SCHEMA)

    pk = list(DATASET_SPECS[MART_9_KEY].primary_key)
    if typed_df.duplicated(subset=pk).any():
        raise ValueError(f"Mart {MART_9_KEY} produced duplicate primary_key rows on {tuple(pk)}.")

    out_path, resolved_tier = _resolve_output_path(
        base,
        DATASET_SPECS[MART_9_KEY].physical_name or f"{MART_9_KEY}.parquet",
        tier=tier,
        pure_tier_a=tracker.pure_tier_a,
        out_dir=out_dir,
    )
    source_urls, raw_hashes = tracker.provenance(core_paths)
    attached_sorted = sorted(tracker.attached.keys())
    missing_clean = sorted(m for m in set(tracker.missing) if m not in tracker.attached)
    extra_meta = {
        "mart_key": MART_9_KEY,
        "attached_sources": attached_sorted,
        "missing_sources": missing_clean,
        "pure_tier_a": tracker.pure_tier_a,
    }
    pq_path, rec_path = write_parquet_with_receipt(
        typed_df,
        out_path,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=resolved_tier,
        raw_sha256=raw_hashes,
        extra_meta=extra_meta,
    )

    if verify_odcs:
        spec = replace(DATASET_SPECS[MART_9_KEY], tier=resolved_tier)
        contract = build_odcs_contract_from_parquet(pq_path, spec)
        assert_odcs_arrow_parity(pq_path, contract)

    logger.info(
        f"Built {MART_9_KEY}: {pq_path} ({len(typed_df)} rows, {len(typed_df.columns)} cols, "
        f"tier={resolved_tier}, attached={len(attached_sorted)})"
    )
    return {
        "mart_key": MART_9_KEY,
        "parquet_path": pq_path,
        "odcs_path": None,
        "receipt_path": rec_path,
        "tier": resolved_tier,
        "row_count": int(len(typed_df)),
        "col_count": int(len(typed_df.columns)),
        "attached_sources": attached_sorted,
        "source_datasets": attached_sorted,
        "missing_sources": missing_clean,
        "skipped_empty": False,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Build Mart 9 (mart_9_vcu_jurisdictions) natively at sub-county Vote-Counting Unit "
            "(VCU) grain with provenance receipt and ODCS v3.2.0 Arrow parity verification."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Root EAVS data directory containing cleaned/timeseries.parquet.",
    )
    parser.add_argument(
        "--extra-root",
        action="append",
        type=Path,
        default=[],
        dest="extra_roots",
        help="Additional directory root(s) to scan recursively for companion Parquets.",
    )
    parser.add_argument(
        "--tier",
        choices=("auto", "A", "C"),
        default="C",
        help="Output companion tier directory (default: C -> enriched/companions_local/marts).",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Explicit output directory for mart_9 Parquet (never inside data/processed/).",
    )
    parser.add_argument(
        "--no-verify-odcs",
        action="store_true",
        help="Skip ODCS v3.2.0 contract generation and Arrow parity verification.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    build_mart_9_vcu_jurisdictions(
        data_dir=args.data_dir,
        extra_roots=args.extra_roots,
        tier=args.tier,
        out_dir=args.out_dir,
        verify_odcs=not args.no_verify_odcs,
    )


if __name__ == "__main__":
    main()
