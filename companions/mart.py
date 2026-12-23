"""Cross-pillar analytical marts combining Core EAVS v2.0 with optional companion Parquets.

Builds all 8 analytical marts under ``data/enriched/{companions|companions_local}/marts/``
(NEVER ``data/processed/``) using strictly the 8 pinned runtime dependencies:

1. ``mart_1_turnout_residual_votes.parquet`` - EAVS state/county turnout + UF VEP + MIT EPI +
   FEC + MEDSL Presidential/Senate residual vote rates.
2. ``mart_2_mail_rejection_lost_votes.parquet`` - EAVS mail sent/returned/rejected/cured +
   state mail/cure admin sources + 7-state mail lifecycle funnel + USPS SPM Election Mail
   (county rollup / ZCTA3->County bridged) + postal/storm late-risk tiers + lost-votes
   understatement caveat flag (Meredith et al. 2024).
3. ``mart_3_list_maintenance_policy.parquet`` - EAVS ``A12e`` (``remov_novote``, strictly NOT
   ``A12d`` felony ``remov_convic``) + ERIC timeline + COVI + SDI 2.0 + MAP + jloffredo/LegiScan/
   OpenStates legislation + state NVRA removals + Expected-Churn Residualized Purge Detector +
   Sentinel voter-roll churn & neutral anomaly scores (k >= 11, self-reported race gated).
4. ``mart_4_polling_access_voter_exp.parquet`` - PublicI 2012-2020 + 50-feed National Polling/
   Drop-Box Registry + FL/MD PDF drop boxes + MIT SPAE 2024 (state & HUD county) + CT-bridged
   Cumulative CES + polling consolidation/distance shocks + scale-separated live wait telemetry.
5. ``mart_5_tech_audits_certification.parquet`` - Verified Voting 2006-2026 equipment & Audit
   Laws 2022-2026 + EAC VVSG/VSTL + Federal Register EAC notices + state RLA/audits.
6. ``mart_6_governance_finance_shocks.parquet`` - Mohr + CTCL + USAspending HAVA + CA SCO +
   harmonized COA election budgets + ALFIN Code 89 macro context + vendor checkbooks/contracts +
   Ferrer + LDE + BPC + Hall VBM + Voteview + OpenFEMA 2004-2026 + NOAA Storm Events 2004-2026.
7. ``mart_7_equity_disability_tribal_litigation.parquet`` - Self-reported race/SVRA anchors
   (AL/FL/LA/NC/SC statutory; excludes modeled WA UWED) + CDC SVI + ACS B18101/S1810/Mobility/
   Broadband/LEP + Hur-Achen raked CPS Disability + Tribal AIANNH/CVAP + PDB 2026 + BLS LAUS +
   UMich VRA Section 2 + CourtListener v4 + TX SSVR.
8. ``mart_8_cd_rollups_cvr_forensics.parquet`` - CD118/CD119/CD120 county-to-district rollups
   via :func:`aggregate_county_to_cd_manski` (sharp Manski ``[lower, upper]`` bounds whenever
   ``exact_share < 0.50``) + bitemporal precinct-to-block spine + Open CVR ballot forensics.
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from email.utils import parsedate_to_datetime
import fnmatch
import json
import math
from pathlib import Path
import re
from typing import Any, Literal

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    write_parquet_with_receipt,
)
from companions.crosswalks.cd_sld_manski import (
    MANSKI_GEO_AGG_SCHEMA,
    VALID_MANSKI_AGGREGATION_MODES,
    WEIGHT_BASIS_AREALAND_2020_FALLBACK,
    WEIGHT_BASIS_BLOCK_VAP_2020,
    WEIGHT_BASIS_POP_2020_GEOCORR,
    WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
    WEIGHT_BASIS_STATEWIDE_AT_LARGE,
    WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
    _map_state_pbw_to_vcu,
    aggregate_county_to_cd_manski,
    aggregate_geo_to_cd_manski,
    build_county_cd_vap_from_precinct_weights,
    build_vcu_cd_vap_weights,
    resolve_cd_crosswalk_weights,
)
from companions.crosswalks.precinct_block_spine import UNIFIED_2024_W6_STATES, VALID_QA_STATUSES
from companions.dimensions import (
    build_all_dimensions,
    build_county_dimensions_and_bridge,
    build_dim_vcu_jurisdiction,
    default_dimensions_dir,
)
from companions.finance.budget_harmonizer import (
    VALID_ALFIN_UNIT_SCOPES,
    VALID_AUTHORITY_COVERAGE_TIERS,
    VALID_COA_SCOPE_GRADES,
    VALID_SPEND_BASES,
    _default_authority_coverage_tier,
    prepare_alfin_county_denominator,
    select_mart6_budget_rows,
)
from companions.finance.irs_990_grants import (
    build_county_name_lookup,
    build_vcu_name_lookup,
    classify_irs990_government_grantee,
    resolve_irs990_county_fips,
)
from companions.governance.bpc import MAX_PLAUSIBLE_BPC_ANNUAL_SALARY
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    _sql_zero_rule,
    _with_not_null_rules,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from companions.shocks_polls.wait_times_ingest import summarize_telemetry_by_county
from companions.shocks_polls.wait_times_mrp_ingest import (
    VALID_CONSOLIDATION_SHOCK_SOURCES,
    VALID_TELEMETRY_MEASUREMENT_TYPES,
)
from companions.state_admin.direct_em_me import clean_me_absentee_summary_frame
from companions.state_admin.eric_exit_panel import (
    VALID_ERIC_STATUSES as ERIC_EXIT_VALID_STATUSES,
)
from companions.state_admin.mail_late_risk_ingest import (
    CT_PLANNING_REGION_FIPS,
    VALID_RISK_TIERS,
    VALID_STORM_TIERS,
)
from companions.state_admin.sentinel_churn_ingest import (
    ALLOWED_DATA_LICENSES,
    ALLOWED_DATA_SOURCE_TIERS,
)
from companions.state_admin.sentinel_churn_ingest import (
    ALLOWED_ERIC_STATUSES as SENTINEL_ALLOWED_ERIC_STATUSES,
)
from eavs.config import resolve_data_dir
from eavs.cvap import race_schema_vintage_for_acs_year
from eavs.fips import (
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_ABBR,
    load_ct_planning_region_map,
    load_historical_overrides,
)
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str,
    clean_opt_str_scalar,
    file_sha256,
    safe_rate,
)
from eavs.policy_survey import ERIC_INTERCYCLE_STATUSES, derive_eric_cycle_membership
from eavs.provenance import (
    A12E_NONVOTING_REMOVALS_NOTE,
    CONGRESSIONAL_MANSKI_BOUNDS_NOTE,
    CPS_HUR_ACHEN_RAKING_NOTE,
    ECOLOGICAL_FALLACY_KURIWAKI_MCCARTAN_NOTE,
    FINANCE_COA_HARMONIZATION_NOTE,
    LIST_MAINTENANCE_METHODOLOGY_NOTE,
    MAIL_LIFECYCLE_USPS_SPM_NOTE,
    MAIL_REJECTION_LOST_VOTES_MEREDITH_NOTE,
    POLLING_WAIT_SCALE_SEPARATION_NOTE,
    PRECINCT_SPINE_BITEMPORAL_DAS_NOTE,
    SENTINEL_CHURN_NEUTRAL_K11_NOTE,
    load_upstream_errata,
)
from eavs.state_topic_metrics import (
    compute_confirmation_notice_reason_shares,
    compute_confirmation_notice_state_ratios,
    compute_dropbox_metrics,
    compute_equipment_and_pollworker_metrics,
    compute_mail_curing_metrics,
    compute_sdr_metrics,
    compute_uocava_metrics,
)

ENTITY_GRAIN: EntityGrain = "voter_aggregate"
MART_SUBDIR: str = "marts"
SELF_REPORTED_RACE_STATES: frozenset[str] = frozenset({"AL", "FL", "LA", "NC", "SC"})
EXCESS_PURGE_RATIO_THRESHOLD: float = 2.0

_DIM_COUNTY_2022_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning Regions).",
)
_DIM_COUNTY_2020_REL = RelationshipSpec(
    from_columns=("county_fips_2020",),
    to_dataset="dim_county_2020",
    to_columns=("county_fips_2020",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Nullable foreign key to single-PK dim_county_2020 (populated only on 1:1 county mappings; "
        "null on multi-legacy-county CT Planning Regions, join via bridge_county_2020_2022)."
    ),
)
_STATE_RATES_REL = RelationshipSpec(
    from_columns=("Year", "State_Abbr"),
    to_dataset="state_rates",
    to_columns=("Year", "State_Abbr"),
    when_equals=("has_state_rates", True),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "State-year anchor joining Core EAVS state_rates.parquet "
        "(2020-2024 cycles only; PR absent in 2022)."
    ),
)
_STATE_YEAR_MART_REL = RelationshipSpec(
    from_columns=("Year", "State_Abbr"),
    to_dataset="mart_1_turnout_residual_votes",
    to_columns=("Year", "State_Abbr"),
    description="The state's own totals for the same election year (Mart 1).",
)
_DIM_STATE_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)
_CT_LEGACY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
_CT_PLANNING_REGION_FIPS: frozenset[str] = CT_PLANNING_REGION_FIPS


def _derive_ct_multi_county_pr_fips() -> frozenset[str]:
    """Return 2022+ CT Planning Regions spanning >1 legacy 2020 county."""
    counties_by_pr: dict[str, set[str]] = {}
    for cousub_fips, pr_fips in load_ct_planning_region_map().items():
        if len(cousub_fips) >= 5:
            counties_by_pr.setdefault(pr_fips, set()).add(cousub_fips[:5])
    return frozenset(pr for pr, legacy_cos in counties_by_pr.items() if len(legacy_cos) > 1)


_CT_MULTI_COUNTY_PR_FIPS: frozenset[str] = _derive_ct_multi_county_pr_fips()
_EVIC_SIZE_TIERS: tuple[str, ...] = ("0_5k", "5k_25k", "25k_100k", "over_100k")
_STATE_RLA_SOURCES: tuple[str, ...] = (
    "co_rla",
    "ga_rla",
    "nc_sample_audit",
    "nm_audit_pdf",
    "ri_rla",
)
_SENTINEL_RACE_DISPARITY_SOURCES: tuple[str, ...] = (
    "self_reported",
    "birdie_validated",
    "suppressed_kill_gate",
)
_EAVS_PUBLIC_DOMAIN_LICENSE: str = "EAVS_PUBLIC_DOMAIN"
_MART3_SENTINEL_SOURCE_LICENSES: frozenset[str] = ALLOWED_DATA_LICENSES | {
    _EAVS_PUBLIC_DOMAIN_LICENSE
}
_WEIGHT_BASIS_DIRECT_CD_CITY_SCOPED: str = "direct_cd_city_scoped"
_MART8_ALL_METRIC_NAMES: tuple[str, ...] = (
    "mail_rejection_rate",
    "provisional_rejection_rate",
    "purge_rate",
    "turnout_rate_registered",
    "cvr_forensics_only",
    "cvr_state_summary",
)
_MART8_AGGREGATION_MODES: tuple[str, ...] = (
    *sorted(VALID_MANSKI_AGGREGATION_MODES),
    "statewide_at_large",
    "cvr_only",
    "state_fallback",
)
_MART8_WEIGHT_BASES: tuple[str, ...] = (
    WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
    WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
    WEIGHT_BASIS_BLOCK_VAP_2020,
    WEIGHT_BASIS_POP_2020_GEOCORR,
    WEIGHT_BASIS_AREALAND_2020_FALLBACK,
    WEIGHT_BASIS_STATEWIDE_AT_LARGE,
    _WEIGHT_BASIS_DIRECT_CD_CITY_SCOPED,
    "state_fallback",
)
_MART8_CD_AGGREGATION_GRAINS: tuple[str, ...] = (
    "precinct",
    "vcu_town",
    "county",
    "statewide_at_large",
    "state_fallback",
)
_VCU_CD_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "WI"})
# All 6 VCU-CD states retained identical 2020-cycle congressional district maps across the 118th,
# 119th, and 120th Congresses (verified against county_to_cd_vap_weights and mcdc_geocorr2022).
_VCU_CD_UNCHANGED_118_119_120_STATES: frozenset[str] = _VCU_CD_STATES
_SUBCOUNTY_VCU_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT", "WI"})
# Offline Tier-A fallback Census 2020 PL 94-171 block-VAP county shares for VRA Section 203
# covered multi-county WI municipalities (used when local WI precinct_block_weights are absent;
# City of Milwaukee's Washington/Waukesha industrial slivers carry 0 residential VAP).
_WI_SEC203_MULTICOUNTY_VAP_SHARES_FALLBACK: dict[str, tuple[tuple[str, float], ...]] = {
    "53000": (("55079", 1.0),),
    "00100": (
        ("55019", 1215.0 / 1665.0),
        ("55073", 450.0 / 1665.0),
    ),
}
VALID_GEO_REPORTING_GRAINS: tuple[str, ...] = ("county", "municipality", "county_and_board")
VALID_VRA_SEC203_SCOPES: tuple[str, ...] = ("statewide", "county", "mcd_subset", "none")
_PARTIAL_COUNTY_POLLING_FEEDS: dict[str, str] = {
    "ma_cambridge_ed": "Cambridge",
    "ma_boston_ed": "Boston",
    "mi_detroit_ed": "Detroit",
    "wi_milwaukee_ed": "Milwaukee",
}
_MART8_PRECINCT_SPINE_JOIN_LEVELS: tuple[str, ...] = (
    "block_to_cd_direct",
    "county_exact_cd_only",
    "county_split_masked",
    "qa_warn_drift_masked",
    "qa_gated_masked",
)
VALID_COUNTY_COMPLETENESS_TIERS: tuple[str, ...] = (
    "complete",
    "partial_intra_county",
    "partial_dropped_mcds_minor",
    "partial_dropped_mcds_material",
)
_COUNTY_GRAIN_CAVEAT: str = (
    "County-year grain covers 50 states + DC county equivalents and excludes Alaska's "
    "statewide reporter (02000), all 5 U.S. territories (AS/GU/MP/PR/VI), Maine's UOCAVA-ME "
    "statewide unit, and multi-county Wisconsin towns, which are reported in statewide tables "
    "(state_rates, mart_1, mart_5), timeseries, and town/VCU tables rather than county-grain "
    "marts. New England (CT, MA, ME, NH, RI, VT) and Wisconsin administer and report EAVS at "
    "town/municipality grain rolled up into statistical counties (geo_reporting_grain="
    "'municipality', is_statistical_county_rollup=True; IL and MO counties with separate "
    "municipal boards use 'county_and_board'), while Michigan administers elections across "
    "~1,520 cities/townships even though it reports EAVS rolled up to 83 counties. Vermont "
    "shifted S*-town FIPS cycles (VT_S_TOWN_FIPS_SHIFT: 2014, 2016, 2020, 2024) quarantine "
    "corrupted county-prefix EAVS metrics in mart_2/3/4/6/7 while preserving statewide totals in "
    "mart_1 and state_rates. Single-city polling feeds (Cambridge/Boston MA, Detroit MI, "
    "Milwaukee WI) cover only one municipality inside their statistical county, and Census "
    "ALFIN fiscal denominators distinguish county-government-only totals from "
    "all-local-units-combined totals where county governments were abolished (e.g., 9 of 14 "
    "MA counties, CT, and RI)."
)
_ERS_VINTAGE_MIN_YEAR: int = 2020

_STATE_ABBR_CONSTRAINT: dict[str, Any] = {
    "minLength": 2,
    "maxLength": 2,
    "pattern": r"^[A-Z]{2}$",
}
_FIPS5_CONSTRAINT: dict[str, Any] = {
    "minLength": 5,
    "maxLength": 5,
    "pattern": r"^[0-9]{5}$",
}


def _sql_in_list(values: Iterable[str]) -> str:
    return ", ".join(f"'{v}'" for v in sorted(values))


_ERRATA_FIPS10_RE = re.compile(r"\b(\d{4})\|([A-Z]{2})\|(\d{10})\b")


@dataclass(frozen=True)
class _ErrataIndex:
    """Parsed upstream EAC errata lookup tables derived once from `load_upstream_errata()`."""

    all_county_keys: frozenset[tuple[int, str, str]]
    all_juris_fips10_keys: frozenset[tuple[int, str, str]]
    all_state_year_keys: frozenset[tuple[int, str]]
    mart3_mask_counties: frozenset[tuple[int, str, str]]
    mart3_mask_juris_fips10: frozenset[tuple[int, str, str]]
    mart3_sentinel_mask_counties: frozenset[tuple[int, str, str]]
    vt_shift_state_years: frozenset[tuple[int, str]]
    mail_swap_counties: frozenset[tuple[int, str, str]]
    mail_swap_state_years: frozenset[tuple[int, str]]
    pollworker_swap_counties: frozenset[tuple[int, str, str]]
    pollworker_swap_state_years: frozenset[tuple[int, str]]
    pollworker_floor_state_years: frozenset[tuple[int, str]]
    turnout_errata_counties: frozenset[tuple[int, str, str]]
    turnout_errata_state_years: frozenset[tuple[int, str]]
    medsl_blanks_folded_state_years: frozenset[tuple[int, str]]


def _load_errata_index() -> _ErrataIndex:
    """Parse `eavs/assets/upstream_errata.csv` into category-indexed key sets."""
    errata_df = load_upstream_errata()
    all_county: set[tuple[int, str, str]] = set()
    all_fips10: set[tuple[int, str, str]] = set()
    all_sy: set[tuple[int, str]] = set()
    m3_mask: set[tuple[int, str, str]] = set()
    m3_juris_fips10: set[tuple[int, str, str]] = set()
    m3_sentinel_mask: set[tuple[int, str, str]] = set()
    vt_shift_sy: set[tuple[int, str]] = set()
    mail_co: set[tuple[int, str, str]] = set()
    mail_sy: set[tuple[int, str]] = set()
    pw_co: set[tuple[int, str, str]] = set()
    pw_sy: set[tuple[int, str]] = set()
    pw_floor_sy: set[tuple[int, str]] = set()
    turnout_co: set[tuple[int, str, str]] = set()
    turnout_sy: set[tuple[int, str]] = set()
    medsl_blanks_sy: set[tuple[int, str]] = set()

    mail_swap_ids = {
        "IL_2020_ST_CLAIR_SECTION_A_SWAP",
        "IL_2020_STARK_SECTION_A_SWAP",
        "IL_2022_PERRY_SECTION_AC_ANOMALY",
        "UT_2022_WASHINGTON_MAIL_RET_MISENTRY",
        "KS_2020_JOHNSON_MAIL_RET_ZERO",
    }
    turnout_err_sy_ids = {
        "AL_2014_PRE2020_TURNOUT_OMISSION",
        "IA_2006_PRE2020_TURNOUT_PARTIAL",
        "MA_2006_PRE2020_TURNOUT_PARTIAL",
        "VT_2006_PRE2020_TURNOUT_PARTIAL",
        "MD_2006_PRE2020_REPORTING_GAPS",
        "NY_2006_PRE2020_REPORTING_GAPS",
        "WI_2006_PRE2020_REPORTING_GAPS",
    }
    turnout_err_co_ids = {
        "NJ_2006_PRE2020_TURNOUT_ED_OMISSION",
        "IL_2018_JERSEY_REMOV_MAIL_ANOMALY",
        "AR_2024_MISSING_TURNOUT_CVAP_BIAS",
        "CT_2024_TURNOUT_ANOMALY",
        "RI_2020_NEWPORT_NEW_SHOREHAM_DF_SWAP",
        "RI_2020_WEST_GREENWICH_DF_ANOMALY",
        "IL_2022_PERRY_SECTION_AC_ANOMALY",
    }

    ct_pr_map = load_ct_planning_region_map()
    for row in errata_df.itertuples(index=False):
        err_id = str(row.erratum_id)
        st = str(row.state_abbr).upper()
        scope = str(row.scope).lower()
        cols = {t.strip() for t in str(row.affected_columns).split(";") if t.strip()}
        years = [int(t.strip()) for t in str(row.years).split(";") if t.strip()]
        fips_matches = _ERRATA_FIPS10_RE.findall(str(row.evidence_summary))

        is_m3_err = err_id.endswith("_SECTION_A_SWAP") or (
            "regist_tot" in cols and "remov_tot" in cols
        )
        is_mail_err = err_id in mail_swap_ids
        is_pw_err = "pworker_tot" in cols
        is_turnout_co_err = err_id in turnout_err_co_ids

        if (
            scope == "jurisdiction"
            or (scope == "multi_jurisdiction" and (is_m3_err or is_turnout_co_err))
        ) and not fips_matches:
            raise ValueError(
                f"Erratum {err_id!r} has scope={scope!r} but no canonical "
                "YYYY|ST|FIPS10 token in evidence_summary."
            )

        if err_id == "VT_S_TOWN_FIPS_SHIFT":
            for yr in years:
                vt_shift_sy.add((yr, st))
                all_sy.add((yr, st))
        elif err_id == "MA_2024_PWORKER_STATUTORY_FLOOR":
            # Section-D-scoped advisory routed to mart_4, mart_5, and mart_9 (never all_sy).
            for yr in years:
                pw_sy.add((yr, st))
                pw_floor_sy.add((yr, st))
        elif err_id.endswith("_MEDSL_BLANKS_IN_OTHER"):
            # Upstream MEDSL blank absorption routed strictly to mart_1 (NEVER pollutes all_sy).
            for yr in years:
                medsl_blanks_sy.add((yr, st))
        elif scope == "statewide":
            for yr in years:
                all_sy.add((yr, st))
                if err_id == "WI_2008_MAIL_RET_REJ_COLUMN_SWAP":
                    mail_sy.add((yr, st))
                if err_id == "TX_2012_POLLPLACE_TURNOUT_SWAP" or is_pw_err:
                    pw_sy.add((yr, st))
        if err_id in turnout_err_sy_ids:
            for yr in years:
                turnout_sy.add((yr, st))
                all_sy.add((yr, st))

        for yr_str, m_st, fips10 in fips_matches:
            yr_i = int(yr_str)
            co5 = ct_pr_map.get(fips10, fips10[:5]) if m_st == "CT" else fips10[:5]
            all_fips10.add((yr_i, m_st, fips10))
            all_county.add((yr_i, m_st, co5))
            if is_m3_err:
                if m_st in _SUBCOUNTY_VCU_STATES and fips10[5:] != "00000":
                    m3_juris_fips10.add((yr_i, m_st, fips10))
                    m3_sentinel_mask.add((yr_i, m_st, co5))
                else:
                    m3_mask.add((yr_i, m_st, co5))
                    m3_sentinel_mask.add((yr_i, m_st, co5))
            if is_mail_err:
                mail_co.add((yr_i, m_st, co5))
            if is_pw_err:
                pw_co.add((yr_i, m_st, co5))
            if is_turnout_co_err:
                turnout_co.add((yr_i, m_st, co5))

    return _ErrataIndex(
        all_county_keys=frozenset(all_county),
        all_juris_fips10_keys=frozenset(all_fips10),
        all_state_year_keys=frozenset(all_sy),
        mart3_mask_counties=frozenset(m3_mask),
        mart3_mask_juris_fips10=frozenset(m3_juris_fips10),
        mart3_sentinel_mask_counties=frozenset(m3_sentinel_mask),
        vt_shift_state_years=frozenset(vt_shift_sy),
        mail_swap_counties=frozenset(mail_co),
        mail_swap_state_years=frozenset(mail_sy),
        pollworker_swap_counties=frozenset(pw_co),
        pollworker_swap_state_years=frozenset(pw_sy),
        pollworker_floor_state_years=frozenset(pw_floor_sy),
        turnout_errata_counties=frozenset(turnout_co),
        turnout_errata_state_years=frozenset(turnout_sy),
        medsl_blanks_folded_state_years=frozenset(medsl_blanks_sy),
    )


def _mart3_churn_errata_sql() -> str:
    idx = _load_errata_index()
    clauses = [
        f'("Year" = {yr} AND "State_Abbr" = \'{st}\' AND "county_fips_2022" = \'{co}\')'
        for yr, st, co in sorted(idx.mart3_mask_counties)
    ]
    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def _mart3_sentinel_errata_sql() -> str:
    idx = _load_errata_index()
    clauses = [
        f'("Year" = {yr} AND "State_Abbr" = \'{st}\' AND "county_fips_2022" = \'{co}\')'
        for yr, st, co in sorted(idx.mart3_sentinel_mask_counties)
    ]
    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def _vt_shift_sql() -> str:
    return _state_year_keys_sql(_load_errata_index().vt_shift_state_years)


def _state_year_keys_sql(keys: Iterable[tuple[int, str]]) -> str:
    clauses = [f'("Year" = {int(yr)} AND "State_Abbr" = \'{st}\')' for yr, st in sorted(keys)]
    return "(" + " OR ".join(clauses) + ")" if clauses else "FALSE"


def _mart1_turnout_errata_sql() -> str:
    return _state_year_keys_sql(_load_errata_index().turnout_errata_state_years)


def _mart4_pollworker_errata_sy_sql() -> str:
    return _state_year_keys_sql(_load_errata_index().pollworker_swap_state_years)


def _statewide_literal_zero_state_years(
    ts_df: pd.DataFrame,
    num_col: str,
    den_col: str,
    *,
    min_reporting_units: int = 2,
    zero_share_threshold: float = 0.95,
) -> frozenset[tuple[int, str]]:
    """Identify ``(Year, State_Abbr)`` keys where ``num_col`` is >=95% literal 0 while den > 0."""
    if ts_df.empty or num_col not in ts_df.columns or den_col not in ts_df.columns:
        return frozenset()
    w = pd.DataFrame(
        {
            "_yr": pd.to_numeric(ts_df["Year"], errors="coerce"),
            "_st": ts_df["State_Abbr"].astype("string").str.upper(),
            "_num": _num_series(ts_df, num_col),
            "_den": _num_series(ts_df, den_col),
        }
    ).dropna(subset=["_yr", "_st"])
    if w.empty:
        return frozenset()
    bad: set[tuple[int, str]] = set()
    for (y_v, s_v), grp in w.groupby(["_yr", "_st"], sort=False):
        n_nn = grp["_num"].dropna()
        if len(n_nn) < min_reporting_units:
            continue
        if not (grp["_den"].dropna() > 0.0).any():
            continue
        if float((n_nn == 0.0).mean()) >= zero_share_threshold:
            bad.add((int(y_v), str(s_v)))
    return frozenset(bad)


def _statewide_pollplace_turnout_swap_state_years(
    ts_df: pd.DataFrame,
    *,
    min_matching_counties: int = 10,
) -> frozenset[tuple[int, str]]:
    """Detect ``(Year, State_Abbr)`` swaps copying ``pollplace_ed_tot`` into ``turnout_ed``."""
    req = {"Year", "State_Abbr", "pollplace_ed_tot", "turnout_ed", "turnout_tot"}
    if ts_df.empty or not req.issubset(ts_df.columns):
        return frozenset()
    w = pd.DataFrame(
        {
            "_yr": pd.to_numeric(ts_df["Year"], errors="coerce"),
            "_st": ts_df["State_Abbr"].astype("string").str.upper(),
            "_ped": _num_series(ts_df, "pollplace_ed_tot"),
            "_ted": _num_series(ts_df, "turnout_ed"),
            "_ttot": _num_series(ts_df, "turnout_tot"),
        }
    ).dropna(subset=["_yr", "_st"])
    swap_hit = (
        w["_ped"].notna()
        & (w["_ped"] > 0.0)
        & w["_ted"].notna()
        & (w["_ted"] == w["_ped"])
        & w["_ttot"].notna()
        & (w["_ttot"] > 10.0 * w["_ted"])
    )
    if not swap_hit.any():
        return frozenset()
    hits = w.loc[swap_hit].groupby(["_yr", "_st"], sort=False).size()
    return frozenset(
        (int(y_v), str(s_v)) for (y_v, s_v), cnt in hits.items() if cnt >= min_matching_counties
    )


def _statewide_pworker_statutory_floor_state_years(
    ts_df: pd.DataFrame,
    *,
    min_reporting_units: int = 10,
    match_share_threshold: float = 0.95,
) -> frozenset[tuple[int, str]]:
    """Detect ``(Year, State_Abbr)`` cycles where ``pworker_tot == 4 * precinct_tot`` (>=95%)."""
    req = {"Year", "State_Abbr", "pworker_tot", "precinct_tot"}
    if ts_df.empty or not req.issubset(ts_df.columns):
        return frozenset()
    w = pd.DataFrame(
        {
            "_yr": pd.to_numeric(ts_df["Year"], errors="coerce"),
            "_st": ts_df["State_Abbr"].astype("string").str.upper(),
            "_pw": _num_series(ts_df, "pworker_tot"),
            "_pct": _num_series(ts_df, "precinct_tot"),
        }
    ).dropna(subset=["_yr", "_st", "_pw", "_pct"])
    w = w.loc[w["_pct"] > 0.0]
    if w.empty:
        return frozenset()
    w["_eq4"] = (w["_pw"] == (4.0 * w["_pct"])).to_numpy(dtype="bool")
    hits: set[tuple[int, str]] = set()
    for (y_v, s_v), grp in w.groupby(["_yr", "_st"], sort=False):
        if len(grp) < min_reporting_units:
            continue
        if float(grp["_eq4"].mean()) >= match_share_threshold:
            hits.add((int(y_v), str(s_v)))
    return frozenset(hits)


def _row_key_mask(
    df: pd.DataFrame,
    *,
    county_keys: frozenset[tuple[int, str, str]] = frozenset(),
    state_year_keys: frozenset[tuple[int, str]] = frozenset(),
) -> pd.Series:
    """Boolean mask matching `(Year, State_Abbr, county_fips_2022)` or `(Year, State_Abbr)`."""
    if df.empty or (not county_keys and not state_year_keys):
        return pd.Series(False, index=df.index, dtype="bool")
    yr_list = pd.to_numeric(df["Year"], errors="coerce").tolist()
    st_list = df["State_Abbr"].astype("string").tolist()
    co_list = (
        df["county_fips_2022"].astype("string").tolist()
        if county_keys and "county_fips_2022" in df.columns
        else [pd.NA] * len(df)
    )
    hits: list[bool] = []
    for y_v, s_v, c_v in zip(yr_list, st_list, co_list, strict=True):
        if pd.isna(y_v) or pd.isna(s_v):
            hits.append(False)
            continue
        yi = int(y_v)
        ss = str(s_v)
        hit = (yi, ss) in state_year_keys
        if not hit and county_keys and pd.notna(c_v):
            hit = (yi, ss, str(c_v)) in county_keys
        hits.append(hit)
    return pd.Series(hits, index=df.index, dtype="bool")


def _build_mart_constraints(
    *,
    base: Mapping[str, Mapping[str, Any]],
    nonneg_cols: Sequence[str] = (),
    unit_cols: Sequence[str] = (),
    enums: Mapping[str, Iterable[str]] | None = None,
    extra: Mapping[str, Mapping[str, Any]] | None = None,
    not_null_cols: Sequence[str] = (),
) -> dict[str, dict[str, Any]]:
    """Build validated ODCS property constraints without duplicating common column bounds."""
    out: dict[str, dict[str, Any]] = {k: dict(v) for k, v in base.items()}
    for col in nonneg_cols:
        out[col] = {"minimum": 0}
    for col in unit_cols:
        out[col] = {"minimum": 0.0, "maximum": 1.0}
    if enums:
        for col, allowed in enums.items():
            out[col] = {"enum": sorted(set(allowed))}
    if extra:
        for col, spec_opts in extra.items():
            out[col] = dict(spec_opts)
    return _with_not_null_rules(out, not_null_cols)


def _county_mart_constraints(
    *,
    nonneg_cols: Sequence[str] = (),
    unit_cols: Sequence[str] = (),
    enums: Mapping[str, Iterable[str]] | None = None,
    extra: Mapping[str, Mapping[str, Any]] | None = None,
    not_null_extra: Sequence[str] = (),
) -> dict[str, dict[str, Any]]:
    base: dict[str, dict[str, Any]] = {
        "Year": {"minimum": 2004},
        "State_Abbr": _STATE_ABBR_CONSTRAINT,
        "county_fips_2022": _FIPS5_CONSTRAINT,
        "county_fips_2020": _FIPS5_CONSTRAINT,
        "eavs_jurisdiction_count": {"minimum": 1},
        "dropped_muni_voter_share": {"minimum": 0.0, "maximum": 1.0},
        "excluded_errata_voter_share": {"minimum": 0.0, "maximum": 1.0},
    }
    merged_enums: dict[str, Iterable[str]] = {
        "county_rollup_completeness_tier": VALID_COUNTY_COMPLETENESS_TIERS,
        "geo_reporting_grain": VALID_GEO_REPORTING_GRAINS,
        **(dict(enums) if enums else {}),
    }
    return _build_mart_constraints(
        base=base,
        nonneg_cols=nonneg_cols,
        unit_cols=unit_cols,
        enums=merged_enums,
        extra=extra,
        not_null_cols=(
            "Year",
            "State_Abbr",
            "county_fips_2022",
            "eavs_jurisdiction_count",
            "is_partial_county_reporting",
            "dropped_muni_voter_share",
            "county_rollup_completeness_tier",
            "geo_reporting_grain",
            "is_statistical_county_rollup",
            "excluded_errata_voter_share",
            *not_null_extra,
        ),
    )


def _county_mart_base_quality(mart_prefix: str) -> tuple[dict[str, Any], ...]:
    return (
        _sql_zero_rule(
            f"{mart_prefix}-year-even",
            '"Year" IS NULL OR ("Year" % 2) <> 0',
            "EAVS county mart Year must be a non-null even federal cycle.",
        ),
        _sql_zero_rule(
            f"{mart_prefix}-ct-pr-2020-fips-null",
            f'("county_fips_2020" IN ({_CT_PR_SQL})) OR '
            f'("county_fips_2022" IN ({_CT_MULTI_COUNTY_PR_SQL}) AND '
            '"county_fips_2020" IS NOT NULL)',
            "Multi-legacy-county CT Planning Regions must keep county_fips_2020 NULL, "
            "and no row may place a 091xx Planning Region code into county_fips_2020.",
        ),
        _sql_zero_rule(
            f"{mart_prefix}-completeness-tier-consistency",
            '"county_rollup_completeness_tier" IS NULL OR '
            '"dropped_muni_voter_share" IS NULL OR '
            '"is_partial_county_reporting" IS NULL OR '
            '("dropped_muni_voter_share" > 0.0 AND NOT "is_partial_county_reporting") OR '
            '("dropped_muni_voter_share" >= 0.05 AND '
            "\"county_rollup_completeness_tier\" <> 'partial_dropped_mcds_material') OR "
            '("dropped_muni_voter_share" > 0.0 AND "dropped_muni_voter_share" < 0.05 AND '
            "\"county_rollup_completeness_tier\" <> 'partial_dropped_mcds_minor') OR "
            '("dropped_muni_voter_share" = 0.0 AND "is_partial_county_reporting" AND '
            "\"county_rollup_completeness_tier\" <> 'partial_intra_county') OR "
            '("dropped_muni_voter_share" = 0.0 AND NOT "is_partial_county_reporting" AND '
            "\"county_rollup_completeness_tier\" <> 'complete')",
            "county_rollup_completeness_tier must match dropped_muni_voter_share and "
            "is_partial_county_reporting.",
        ),
        _sql_zero_rule(
            f"{mart_prefix}-statistical-rollup-grain-consistency",
            '"geo_reporting_grain" IS NULL OR '
            '"is_statistical_county_rollup" IS NULL OR '
            "(\"geo_reporting_grain\" = 'municipality' AND "
            'NOT "is_statistical_county_rollup") OR '
            "(\"geo_reporting_grain\" <> 'municipality' AND "
            '"is_statistical_county_rollup")',
            "geo_reporting_grain and is_statistical_county_rollup must be non-null and agree "
            "(True iff geo_reporting_grain == 'municipality').",
        ),
        _sql_zero_rule(
            f"{mart_prefix}-excluded-errata-share-partial-flag",
            '"excluded_errata_voter_share" IS NULL OR '
            '"excluded_errata_voter_share" < 0.0 OR '
            '"excluded_errata_voter_share" > 1.0 OR '
            '("excluded_errata_voter_share" > 0.0 AND '
            'NOT COALESCE("is_partial_county_reporting", FALSE))',
            "excluded_errata_voter_share must be in [0, 1] and imply "
            "is_partial_county_reporting=True whenever positive.",
        ),
    )


_SELF_REPORTED_RACE_SQL = _sql_in_list(SELF_REPORTED_RACE_STATES)
_CT_PR_SQL = _sql_in_list(_CT_PLANNING_REGION_FIPS)
_CT_MULTI_COUNTY_PR_SQL = _sql_in_list(_CT_MULTI_COUNTY_PR_FIPS)
_NONCONT_TELEMETRY_SQL = _sql_in_list(VALID_TELEMETRY_MEASUREMENT_TYPES - {"continuous"})
_MART8_RETRO_SQL = (
    '(("congress" = 118 AND "Year" < 2022) OR '
    '("congress" = 119 AND "Year" < 2024) OR '
    '("congress" = 120 AND "Year" < 2026))'
)
_MART8_ACTIVE_SQL = (
    '(("congress" = 118 AND "Year" >= 2022 AND "Year" < 2024) OR '
    '("congress" = 119 AND "Year" >= 2024 AND "Year" < 2026) OR '
    '("congress" = 120 AND "Year" >= 2026 AND "Year" < 2028))'
)

# ---------------------------------------------------------------------------
# Explicit Arrow Schemas for all 8 Analytical Marts
# ---------------------------------------------------------------------------

MART_1_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("eavs_county_count", pa.int64()),
        ("eavs_turnout_tot", pa.float64()),
        ("eavs_regist_tot", pa.float64()),
        ("eavs_regist_actv", pa.float64()),
        ("eavs_regist_jurisdiction_coverage_share", pa.float64()),
        ("eavs_turnout_jurisdiction_coverage_share", pa.float64()),
        ("eavs_is_pre2020_ungated_sum", pa.bool_()),
        ("eavs_turnout_all_zero_flag", pa.bool_()),
        ("eavs_regist_all_zero_flag", pa.bool_()),
        ("has_upstream_errata_flag", pa.bool_()),
        ("eavs_cvap_est", pa.int64()),
        ("eavs_registration_rate", pa.float64()),
        ("eavs_turnout_rate_registered", pa.float64()),
        ("eavs_turnout_rate_coverage_share", pa.float64()),
        ("eavs_turnout_rate_cvap", pa.float64()),
        ("eavs_turnout_rate_cvap_coverage_share", pa.float64()),
        ("eavs_active_registration_rate", pa.float64()),
        ("eavs_active_registration_rate_exceeds_one_flag", pa.bool_()),
        ("uf_vep", pa.int64()),
        ("uf_vap", pa.float64()),
        ("uf_total_ballots_counted", pa.float64()),
        ("uf_highest_office_votes", pa.float64()),
        ("uf_vep_turnout_rate", pa.float64()),
        ("uf_vap_turnout_rate", pa.float64()),
        ("uf_ineligible_felons_total", pa.float64()),
        ("eavs_vs_uf_ballots_ratio", pa.float64()),
        ("eavs_cvap_vs_uf_vep_turnout_gap", pa.float64()),
        ("mit_epi_index", pa.float64()),
        ("mit_epi_release_year", pa.int64()),
        ("fec_pres_total_votes", pa.float64()),
        ("fec_senate_total_votes", pa.float64()),
        ("fec_house_total_votes", pa.float64()),
        ("fec_highest_office_votes", pa.float64()),
        ("fec_highest_office_kind", pa.string()),
        ("fec_pres_margin_pct", pa.float64()),
        ("eavs_vs_fec_highest_office_ratio", pa.float64()),
        ("implied_eavs_fec_residual_rate", pa.float64()),
        ("medsl_pres_total_votes", pa.float64()),
        ("medsl_pres_residual_votes", pa.float64()),
        ("medsl_pres_residual_vote_rate", pa.float64()),
        ("medsl_pres_margin_pct", pa.float64()),
        ("medsl_senate_total_votes", pa.float64()),
        ("medsl_senate_residual_votes", pa.float64()),
        ("medsl_senate_residual_vote_rate", pa.float64()),
        ("medsl_county_matched_jurisdictions", pa.int64()),
        ("medsl_county_pres_total_votes", pa.float64()),
        ("eavs_vs_medsl_county_ratio", pa.float64()),
        ("medsl_blanks_folded_into_other_flag", pa.bool_()),
        ("felony_disenfranchised_total", pa.float64()),
        ("felony_disenfranchised_pct_vep", pa.float64()),
        ("felony_disenfranchisement_category", pa.string()),
        ("felony_disenfranchised_black", pa.float64()),
        ("felony_disenfranchised_latino", pa.float64()),
        ("fvap_pevs_national_uocava_records", pa.int64()),
        ("fvap_pevs_series_count", pa.int64()),
        ("fvap_pevs_state_leo_jurisdictions", pa.int64()),
        ("eavs_uocava_trans_tot", pa.float64()),
        ("eavs_uocava_retrn_tot", pa.float64()),
        ("eavs_uocava_count_tot", pa.float64()),
        ("eavs_uocava_rej_tot", pa.float64()),
        ("eavs_uocava_return_rate", pa.float64()),
        ("eavs_uocava_count_rate", pa.float64()),
        ("eavs_uocava_rejection_rate", pa.float64()),
        ("eavs_uocava_late_rejection_share", pa.float64()),
        ("eavs_uocava_signature_rejection_share", pa.float64()),
        ("eavs_fpca_rejection_rate", pa.float64()),
        ("eavs_uocava_structural_quarantine_flag", pa.bool_()),
        ("eavs_uocava_rate_exceeds_one_flag", pa.bool_()),
        ("eavs_uocava_cross_item_anomaly_count", pa.int64()),
        ("eavs_sdr_tot", pa.float64()),
        ("eavs_sdr_share_of_turnout", pa.float64()),
        ("eavs_sdr_election_day_share", pa.float64()),
        ("eavs_sdr_non_election_day_share", pa.float64()),
        ("eavs_sdr_rate_exceeds_one_flag", pa.bool_()),
        ("has_state_rates", pa.bool_()),
        ("sources_attached_count", pa.int64()),
    ]
)

MART_2_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("is_partial_county_reporting", pa.bool_()),
        ("dropped_muni_voter_share", pa.float64()),
        ("county_rollup_completeness_tier", pa.string()),
        ("has_upstream_errata_flag", pa.bool_()),
        ("geo_reporting_grain", pa.string()),
        ("is_statistical_county_rollup", pa.bool_()),
        ("excluded_errata_voter_share", pa.float64()),
        ("eavs_mail_trans_tot", pa.float64()),
        ("eavs_mail_ret", pa.float64()),
        ("eavs_mail_count", pa.float64()),
        ("eavs_mail_rej_tot", pa.int64()),
        ("eavs_mail_rej_late", pa.float64()),
        ("eavs_mail_rej_novotersign", pa.float64()),
        ("eavs_mail_rej_nomatchsign", pa.float64()),
        ("eavs_mail_cure_tot", pa.float64()),
        ("eavs_mail_cure_count", pa.float64()),
        ("eavs_mail_cure_rej", pa.float64()),
        ("eavs_mail_return_rate", pa.float64()),
        ("eavs_mail_rejection_rate", pa.float64()),
        ("eavs_mail_cure_success_rate", pa.float64()),
        ("eavs_mail_cure_rejection_rate", pa.float64()),
        ("eavs_mail_cure_rate", pa.float64()),
        ("eavs_cured_share_of_returned_mail", pa.float64()),
        ("state_mail_cure_success_rate", pa.float64()),
        ("state_mail_cure_rejection_rate", pa.float64()),
        ("state_cured_share_of_returned_mail", pa.float64()),
        ("state_mail_cure_share_sum_exceeds_one_flag", pa.bool_()),
        ("eavs_unreturned_mail_count", pa.float64()),
        ("eavs_unreturned_mail_rate", pa.float64()),
        ("state_admin_mail_sent", pa.float64()),
        ("state_admin_mail_returned", pa.float64()),
        ("state_admin_mail_accepted", pa.float64()),
        ("state_admin_mail_rejected", pa.float64()),
        ("state_admin_mail_cured", pa.float64()),
        ("state_admin_mail_rejection_rate", pa.float64()),
        ("state_admin_mail_cure_success_rate", pa.float64()),
        ("state_admin_mail_source", pa.string()),
        ("state_admin_mail_channel", pa.string()),
        ("state_admin_mail_conservation_bad_flag", pa.bool_()),
        ("has_state_admin_mail_detail", pa.bool_()),
        ("usps_spm_on_time_pct", pa.float64()),
        ("usps_spm_on_time_plus1_pct", pa.float64()),
        ("usps_spm_avg_days_to_deliver", pa.float64()),
        ("usps_spm_zcta3_count", pa.int64()),
        ("usps_spm_bridged_flag", pa.bool_()),
        ("estimated_unreturned_plus_rejected_mail", pa.float64()),
        ("lost_votes_understate_caveat_flag", pa.bool_()),
        ("mail_funnel_channel", pa.string()),
        ("mail_funnel_requested_count", pa.float64()),
        ("mail_funnel_sent_count", pa.float64()),
        ("mail_funnel_returned_count", pa.float64()),
        ("mail_funnel_accepted_count", pa.float64()),
        ("mail_funnel_accepted_gt_returned_flag", pa.bool_()),
        ("mail_funnel_rejected_late_count", pa.float64()),
        ("mail_funnel_cured_count", pa.float64()),
        ("mail_funnel_unreturned_rate", pa.float64()),
        ("mail_funnel_late_rejection_rate", pa.float64()),
        ("usps_spm_election_mail_ontime_pct", pa.float64()),
        ("usps_spm_election_mail_days_mean", pa.float64()),
        ("usps_mod_has_sdc_or_mpfr", pa.bool_()),
        ("postal_delay_risk_tier", pa.string()),
        ("usps_sdc_active_flag", pa.bool_()),
        ("usps_mpfr_lpc_affected_flag", pa.bool_()),
        ("usps_suspended_po_count", pa.int64()),
        ("noaa_ev_storm_exposure_tier", pa.string()),
        ("mail_late_risk_kill_gate_passed", pa.bool_()),
        ("mail_predicted_late_rate", pa.float64()),
        ("usps_rto_gt50mi_share", pa.float64()),
        ("usps_rto_majority_gt50mi_flag", pa.bool_()),
        ("usps_rto_mean_hub_distance_miles", pa.float64()),
        ("usps_rto_imb_probe_stratum", pa.string()),
        ("lif_mail_cure_flag", pa.bool_()),
        ("lif_mail_receipt_deadline_kind", pa.string()),
        ("lif_all_mail_voting_flag", pa.bool_()),
        ("lif_mail_excuse_required_flag", pa.bool_()),
    ]
)

MART_3_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("is_partial_county_reporting", pa.bool_()),
        ("dropped_muni_voter_share", pa.float64()),
        ("county_rollup_completeness_tier", pa.string()),
        ("has_upstream_errata_flag", pa.bool_()),
        ("geo_reporting_grain", pa.string()),
        ("is_statistical_county_rollup", pa.bool_()),
        ("excluded_errata_voter_share", pa.float64()),
        ("eavs_regist_tot", pa.float64()),
        ("eavs_regist_actv", pa.float64()),
        ("eavs_regist_inctv", pa.float64()),
        ("eavs_remov_tot", pa.float64()),
        ("eavs_remov_moved", pa.float64()),
        ("eavs_remov_death", pa.float64()),
        ("eavs_remov_convic_a12d", pa.float64()),
        ("eavs_remov_novote_a12e", pa.int64()),
        ("eavs_a12e_verified_not_a12d", pa.bool_()),
        ("eavs_confnotc_tot", pa.float64()),
        ("eavs_confnotc_udeliv", pa.float64()),
        ("eavs_confnotc_unret", pa.float64()),
        ("eavs_confnotc_nochange", pa.float64()),
        ("eavs_confnotc_update", pa.float64()),
        ("eavs_confnotc_rate_of_registered", pa.float64()),
        ("eavs_confnotc_unreturned_share", pa.float64()),
        ("eavs_confnotc_undeliverable_share", pa.float64()),
        ("eavs_confnotc_update_share", pa.float64()),
        ("eavs_confnotc_nochange_share", pa.float64()),
        ("eavs_active_share_of_registered", pa.float64()),
        ("state_confnotc_rate_of_registered", pa.float64()),
        ("state_confnotc_rate_exceeds_one_flag", pa.bool_()),
        ("state_confnotc_unreturned_share", pa.float64()),
        ("state_confnotc_undeliverable_share", pa.float64()),
        ("state_confnotc_update_share", pa.float64()),
        ("state_confnotc_nochange_share", pa.float64()),
        ("state_confnotc_share_sum_exceeds_one_flag", pa.bool_()),
        ("state_confnotc_reasons_accounted_share", pa.float64()),
        ("state_confnotc_top_reason_key", pa.string()),
        ("state_confnotc_top_reason_share", pa.float64()),
        ("eavs_purge_rate_tot", pa.float64()),
        ("eavs_a12e_nonvoting_removal_rate", pa.float64()),
        ("eric_member_election_day", pa.bool_()),
        ("eric_member_intercycle", pa.string()),
        ("covi_final_score", pa.float64()),
        ("covi_final_rank", pa.float64()),
        ("covi_2022_irt", pa.float64()),
        ("sdi_democracy_mcmc", pa.float64()),
        ("sdi_democracy_additive", pa.float64()),
        ("map_overall_score", pa.float64()),
        ("map_overall_score_pct", pa.float64()),
        ("map_score_year", pa.int64()),
        ("jloffredo_ncsl_bill_count", pa.int64()),
        ("jloffredo_ncsl_enacted_count", pa.int64()),
        ("jloffredo_vrl_bill_count", pa.int64()),
        ("jloffredo_vrl_expansive_count", pa.int64()),
        ("jloffredo_vrl_restrictive_count", pa.int64()),
        ("legiscan_election_bills_count", pa.int64()),
        ("legiscan_enacted_election_bills", pa.int64()),
        ("openstates_election_bill_count", pa.int64()),
        ("state_nvra_removals_total", pa.float64()),
        ("state_nvra_inactive_purge", pa.float64()),
        ("state_nvra_removals_statewide", pa.float64()),
        ("state_nvra_geo_level", pa.string()),
        ("state_nvra_source", pa.string()),
        ("expected_migration_outflow_count", pa.float64()),
        ("expected_adult_deaths_count", pa.float64()),
        ("expected_natural_churn_count", pa.float64()),
        ("expected_natural_churn_rate", pa.float64()),
        ("churn_components_complete", pa.bool_()),
        ("purge_vs_expected_churn_ratio", pa.float64()),
        ("excess_removals_above_churn", pa.float64()),
        ("excess_purge_anomaly_flag", pa.bool_()),
        ("voter_churn_rate", pa.float64()),
        ("sentinel_expected_churn_rate", pa.float64()),
        ("sentinel_eb_posterior_churn_rate", pa.float64()),
        ("sentinel_churn_anomaly_z", pa.float64()),
        ("sentinel_nmf_residual", pa.float64()),
        ("sentinel_churn_anomaly_flag", pa.bool_()),
        ("sentinel_data_source_tier", pa.string()),
        ("sentinel_eric_status", pa.string()),
        ("sentinel_interval_days", pa.float64()),
        ("sentinel_snapshot_t0_date", pa.string()),
        ("sentinel_snapshot_t1_date", pa.string()),
        ("sentinel_black_vs_white_removal_gap_pp", pa.float64()),
        ("sentinel_hisp_vs_white_removal_gap_pp", pa.float64()),
        ("sentinel_race_disparity_source", pa.string()),
        ("sentinel_source_license", pa.string()),
        ("lif_voter_identification_tier", pa.string()),
        ("lif_same_day_registration_flag", pa.bool_()),
        ("lif_automatic_registration_flag", pa.bool_()),
        ("lif_pre_election_judicial_events_count", pa.int64()),
        ("lif_pre_election_scotus_shadow_orders_count", pa.int64()),
        ("lif_pre_election_dd_emergency_count", pa.int64()),
        ("jansa_dori_score", pa.float64()),
        ("eric_panel_active_registered", pa.float64()),
        ("eric_panel_removed_total", pa.float64()),
        ("eric_panel_eric_membership_status", pa.string()),
        ("has_policy_survey", pa.bool_()),
        ("has_jansa_dori", pa.bool_()),
    ]
)

MART_4_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("is_partial_county_reporting", pa.bool_()),
        ("dropped_muni_voter_share", pa.float64()),
        ("county_rollup_completeness_tier", pa.string()),
        ("has_upstream_errata_flag", pa.bool_()),
        ("geo_reporting_grain", pa.string()),
        ("is_statistical_county_rollup", pa.bool_()),
        ("excluded_errata_voter_share", pa.float64()),
        ("eavs_turnout_tot", pa.float64()),
        ("eavs_turnout_ed", pa.float64()),
        ("eavs_turnout_ev", pa.float64()),
        ("eavs_turnout_mail", pa.float64()),
        ("eavs_regist_actv", pa.float64()),
        ("eavs_dropbox_tot", pa.float64()),
        ("eavs_mail_ret_dropbox_tot", pa.float64()),
        ("eavs_dropbox_mail_return_share", pa.float64()),
        ("eavs_dropboxes_per_100k_registered", pa.float64()),
        ("state_dropbox_mail_return_share", pa.float64()),
        ("state_dropboxes_per_100k_registered", pa.float64()),
        ("eavs_pworker_tot", pa.float64()),
        ("eavs_pworker_new", pa.float64()),
        ("eavs_new_pollworker_share", pa.float64()),
        ("eavs_voters_per_pollworker", pa.float64()),
        ("eavs_pworker_statutory_floor_flag", pa.bool_()),
        ("publici_state_site_count", pa.float64()),
        ("publici_state_precinct_count", pa.float64()),
        ("registry_polling_site_count", pa.int64()),
        ("registry_dropbox_count", pa.int64()),
        ("registry_early_vote_site_count", pa.int64()),
        ("registry_ada_accessible_share", pa.float64()),
        ("registry_is_partial_county_feed", pa.bool_()),
        ("registry_covered_jurisdiction_name", pa.string()),
        ("pdf_dropbox_site_count", pa.int64()),
        ("pdf_ev_site_count", pa.int64()),
        ("spae_state_wait_mean_minutes", pa.float64()),
        ("spae_state_wait_over_30m_share", pa.float64()),
        ("spae_state_polling_difficult_share", pa.float64()),
        ("spae_state_reg_problem_rate", pa.float64()),
        ("spae_state_confidence_own_share", pa.float64()),
        ("spae_county_unweighted_n", pa.int64()),
        ("spae_county_wait_mean_minutes", pa.float64()),
        ("spae_county_wait_over_30m_share", pa.float64()),
        ("spae_county_polling_difficult_share", pa.float64()),
        ("spae_county_equipment_problem_rate", pa.float64()),
        ("ces_county_unweighted_n", pa.int64()),
        ("ces_county_vv_turnout_rate", pa.float64()),
        ("ces_county_self_turnout_rate", pa.float64()),
        ("ces_county_mode_mail_share", pa.float64()),
        ("ces_state_vv_turnout_rate", pa.float64()),
        ("ces_state_mode_mail_share", pa.float64()),
        ("ghcn_ed_station_count", pa.int64()),
        ("ghcn_ed_prcp_mean_mm", pa.float64()),
        ("ghcn_ed_rain_any_flag", pa.bool_()),
        ("ghcn_ed_heavy_rain_flag", pa.bool_()),
        ("ghcn_ed_snow_mean_mm", pa.float64()),
        ("ghcn_ed_tmax_mean_c", pa.float64()),
        ("ghcn_ed_tmin_mean_c", pa.float64()),
        ("ghcn_ed_freeze_flag", pa.bool_()),
        ("ghcn_ev_prcp_mean_daily_mm", pa.float64()),
        ("ghcn_ev_rainy_day_share", pa.float64()),
        ("ghcn_ev_snow_day_share", pa.float64()),
        ("lodes_rac_total_jobs", pa.float64()),
        ("lodes_wac_total_jobs", pa.float64()),
        ("lodes_jobs_to_resident_workers_ratio", pa.float64()),
        ("lodes_res_cross_county_commute_share", pa.float64()),
        ("lodes_res_out_of_state_commute_share", pa.float64()),
        ("lodes_work_cross_county_inflow_share", pa.float64()),
        ("lodes_od_year", pa.int64()),
        ("polling_wait_minutes_live_mean", pa.float64()),
        ("polling_wait_minutes_live_p90", pa.float64()),
        ("polling_wait_live_site_count", pa.int32()),
        ("polling_wait_coded_gt60min_share", pa.float64()),
        ("polling_wait_telemetry_scale_type", pa.string()),
        ("consolidation_load_spike_gt100pct", pa.bool_()),
        ("distance_jump_gt025mi", pa.bool_()),
        ("catchment_radius_jump_miles", pa.float64()),
        ("site_load_spike_pct", pa.float64()),
        ("consolidation_shock_source", pa.string()),
        ("density_calibrated_site_load", pa.float64()),
        ("vote_center_indicator", pa.bool_()),
        ("ces_geo_bridged_ct_flag", pa.bool_()),
        ("mrp_wait_minutes_mean", pa.float64()),
        ("mrp_kill_gate_passed", pa.bool_()),
        ("wait_model_mode", pa.string()),
        ("chen_2016_wait_min_ebayes", pa.float64()),
        ("chen_2016_wait_racial_gap_ebayes", pa.float64()),
        ("chen_2016_wait_n", pa.int64()),
        ("tenex_hourly_telemetry_available_flag", pa.bool_()),
        ("tenex_ed_checkins_total", pa.int64()),
        ("nc_polling_site_count", pa.int64()),
        ("nc_polling_site_exit_rate_next_cycle", pa.float64()),
        ("has_chen_2016_wait_times", pa.bool_()),
        ("ers_rucc_2023", pa.int64()),
        ("ers_uic_2024", pa.int64()),
        ("ers_rural_flag", pa.bool_()),
    ]
)

MART_5_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("eavs_turnout_tot", pa.float64()),
        ("eavs_in_person_turnout", pa.float64()),
        ("eavs_pworker_tot", pa.float64()),
        ("eavs_pworker_new", pa.float64()),
        ("eavs_in_person_voters_per_pollworker", pa.float64()),
        ("eavs_pworker_statutory_floor_flag", pa.bool_()),
        ("eavs_new_pollworker_share", pa.float64()),
        ("eavs_paperless_dre_jurisdictions", pa.int64()),
        ("eavs_paperless_dre_voter_share", pa.float64()),
        ("eavs_epb_jurisdictions", pa.int64()),
        ("eavs_epb_voter_share", pa.float64()),
        ("eavs_pworker_recruit_difficult_jurisdiction_share", pa.float64()),
        ("eavs_pworker_recruit_difficult_voter_share", pa.float64()),
        ("eavs_pworker_recruit_response_share", pa.float64()),
        ("vv_jurisdiction_count", pa.int64()),
        ("vv_paperless_dre_count", pa.int64()),
        ("vv_standalone_paperless_dre_count", pa.int64()),
        ("vv_hybrid_paperless_dre_count", pa.int64()),
        ("vv_all_mail_count", pa.int64()),
        ("vv_has_audit_law", pa.bool_()),
        ("vv_has_rla", pa.bool_()),
        ("vv_audit_is_binding", pa.bool_()),
        ("vv_all_ballots_audited", pa.bool_()),
        ("vv_audit_main_text", pa.string()),
        ("eac_certified_systems_total", pa.int64()),
        ("eac_vvsg_2_0_systems_total", pa.int64()),
        ("eac_accredited_vstls_total", pa.int64()),
        ("eac_state_vstls_count", pa.int64()),
        ("fedreg_eac_notice_count", pa.int64()),
        ("state_rla_contests_audited", pa.int64()),
        ("state_rla_batches_or_precincts_audited", pa.int64()),
        ("state_rla_total_abs_variance", pa.float64()),
        ("state_rla_source", pa.string()),
        ("has_state_rla_audit_data", pa.bool_()),
        ("has_state_rates", pa.bool_()),
    ]
)

MART_6_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("is_partial_county_reporting", pa.bool_()),
        ("dropped_muni_voter_share", pa.float64()),
        ("county_rollup_completeness_tier", pa.string()),
        ("has_upstream_errata_flag", pa.bool_()),
        ("geo_reporting_grain", pa.string()),
        ("is_statistical_county_rollup", pa.bool_()),
        ("excluded_errata_voter_share", pa.float64()),
        ("eavs_turnout_tot", pa.float64()),
        ("eavs_regist_tot", pa.float64()),
        ("eavs_mail_ret", pa.float64()),
        ("eavs_mail_rej_tot", pa.int64()),
        ("mohr_total_expenditure", pa.float64()),
        ("mohr_reporting_jurisdiction_count", pa.int64()),
        ("mohr_is_partial_county", pa.bool_()),
        ("mohr_cost_per_registered_voter", pa.float64()),
        ("mohr_cost_per_ballot", pa.float64()),
        ("mohr_operating_total", pa.float64()),
        ("mohr_capital_total", pa.float64()),
        ("ctcl_grant_amount_usd", pa.float64()),
        ("ctcl_grant_per_capita", pa.float64()),
        ("ctcl_received_grant", pa.bool_()),
        ("hava_state_award_count", pa.int64()),
        ("hava_state_total_award_amount", pa.float64()),
        ("hava_state_covid_cares_amount", pa.float64()),
        ("ca_sco_total_election_expenditure", pa.float64()),
        ("ca_sco_expenditure_per_capita", pa.float64()),
        ("ferrer_clerk_turnover", pa.float64()),
        ("ferrer_clerk_party", pa.string()),
        ("ferrer_has_incumbent", pa.bool_()),
        ("lde_contest_count", pa.int64()),
        ("lde_contested_share", pa.float64()),
        ("lde_incumbent_turnover_rate", pa.float64()),
        ("bpc_state_job_posting_count", pa.int64()),
        ("bpc_state_mean_salary", pa.float64()),
        ("hall_vca_first_year", pa.int64()),
        ("hall_vbm_adopted_flag", pa.bool_()),
        ("voteview_mean_nominate_dim1", pa.float64()),
        ("voteview_sd_nominate_dim1", pa.float64()),
        ("voteview_dem_share", pa.float64()),
        ("voteview_rep_share", pa.float64()),
        ("fema_disaster_count", pa.int64()),
        ("fema_has_pre_election_dr", pa.bool_()),
        ("fema_state_has_tribal_decl", pa.bool_()),
        ("noaa_storm_event_count", pa.int64()),
        ("noaa_election_day_event_count", pa.int64()),
        ("noaa_severe_storm_event_count", pa.int64()),
        ("noaa_damage_property_usd", pa.float64()),
        ("evic_jurisdiction_size_tier", pa.string()),
        ("evic_natl_tier_retire_elig_pct", pa.float64()),
        ("evic_natl_tier_leave_leo_pct", pa.float64()),
        ("evic_natl_tier_harass_myself_pct", pa.float64()),
        ("alarm_cd2020_n_districts", pa.int64()),
        ("alarm_cd2020_enacted_e_dem", pa.float64()),
        ("alarm_cd2020_sim_e_dem_mean", pa.float64()),
        ("alarm_cd2020_enacted_egap", pa.float64()),
        ("alarm_cd2020_sim_egap_mean", pa.float64()),
        ("alarm_cd2020_enacted_pbias", pa.float64()),
        ("alarm_cd2020_sim_pbias_mean", pa.float64()),
        ("alarm_cd2020_enacted_county_splits", pa.float64()),
        ("alarm_cd2020_sim_county_splits_mean", pa.float64()),
        ("state_cf_txn_count", pa.int64()),
        ("state_cf_total_dollars", pa.float64()),
        ("state_cf_small_txn_count_le200", pa.int64()),
        ("state_cf_small_txn_dollars_le200", pa.float64()),
        ("state_cf_source", pa.string()),
        ("election_spend_operating_usd", pa.float64()),
        ("election_spend_capital_usd", pa.float64()),
        ("election_spend_debt_usd", pa.float64()),
        ("election_spend_total_usd", pa.float64()),
        ("election_spend_per_reg_voter_usd", pa.float64()),
        ("cycle4_operating_spend_per_active_voter", pa.float64()),
        ("cycle4_total_spend_per_active_voter", pa.float64()),
        ("coa_scope_grade", pa.string()),
        ("spend_basis", pa.string()),
        ("is_headline_comparable", pa.bool_()),
        ("is_admissible_county_budget", pa.bool_()),
        ("finance_harmonized_source", pa.string()),
        ("alfin_code89_general_gov_usd", pa.float64()),
        ("alfin_total_direct_exp_usd", pa.float64()),
        ("alfin_survey_kind", pa.string()),
        ("alfin_has_county_gov", pa.bool_()),
        ("alfin_unit_scope", pa.string()),
        ("election_share_of_county_budget", pa.float64()),
        ("vendor_contract_usd", pa.float64()),
        ("vendor_ceiling_award_usd", pa.float64()),
        ("vendor_canonical_count", pa.int32()),
        ("coa_authority_tier", pa.string()),
        ("chicago_boec_vendor_cash_usd", pa.float64()),
        ("liberty_vote_rebrand_flag", pa.bool_()),
        ("irs990_election_grants_usd", pa.float64()),
        ("irs990_election_grants_count", pa.int64()),
        ("ers_rucc_2023", pa.int64()),
        ("ers_rural_flag", pa.bool_()),
    ]
)

MART_7_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("is_partial_county_reporting", pa.bool_()),
        ("dropped_muni_voter_share", pa.float64()),
        ("county_rollup_completeness_tier", pa.string()),
        ("has_upstream_errata_flag", pa.bool_()),
        ("geo_reporting_grain", pa.string()),
        ("is_statistical_county_rollup", pa.bool_()),
        ("excluded_errata_voter_share", pa.float64()),
        ("eavs_turnout_tot", pa.float64()),
        ("eavs_regist_tot", pa.float64()),
        ("eavs_regist_actv", pa.float64()),
        ("eavs_mail_rej_tot", pa.int64()),
        ("eavs_prov_rej", pa.float64()),
        ("eavs_remov_tot", pa.float64()),
        ("is_self_reported_race_state", pa.bool_()),
        ("ecological_fallacy_guard_flag", pa.bool_()),
        ("svra_black_share", pa.float64()),
        ("svra_hispanic_share", pa.float64()),
        ("svra_white_share", pa.float64()),
        ("svra_asian_share", pa.float64()),
        ("svra_source", pa.string()),
        ("svi_rpl_themes", pa.float64()),
        ("svi_rpl_theme1_ses", pa.float64()),
        ("svi_rpl_theme3_minority", pa.float64()),
        ("svi_ep_disabl", pa.float64()),
        ("svi_ep_limeng", pa.float64()),
        ("svi_ep_noint", pa.float64()),
        ("svi_vintage_year", pa.int64()),
        ("acs_b18101_adult_disability_rate", pa.float64()),
        ("acs_b18101_senior_65plus_disability_rate", pa.float64()),
        ("acs_s1810_adult_disability_share", pa.float64()),
        ("acs_s1810_ambulatory_18plus_share", pa.float64()),
        ("acs_s1810_vision_18plus_share", pa.float64()),
        ("acs_mobility_rate_1yr", pa.float64()),
        ("acs_broadband_any_share", pa.float64()),
        ("acs_no_internet_share", pa.float64()),
        ("acs_adult_18plus_lep_share", pa.float64()),
        ("cps_raked_turnout_rate", pa.float64()),
        ("cps_raked_disability_turnout_rate", pa.float64()),
        ("cps_raked_nondisability_turnout_rate", pa.float64()),
        ("cps_raked_disability_turnout_gap", pa.float64()),
        ("cps_hur_achen_raked_flag", pa.bool_()),
        ("has_aiannh_overlap", pa.bool_()),
        ("aiannh_land_area_share", pa.float64()),
        ("aian_cvap_share", pa.float64()),
        ("aiannh_tract_cvap_share", pa.float64()),
        ("tribal_total_cvap_est", pa.int64()),
        ("pdb_low_response_score_pop_wtd", pa.float64()),
        ("pdb_self_response_rate_cen_2020", pa.float64()),
        ("pdb_pct_rural_pop_cen_2020", pa.float64()),
        ("pdb_med_hhd_inc", pa.float64()),
        ("bls_unemployment_rate", pa.float64()),
        ("bls_labor_force_count", pa.float64()),
        ("state_vra_case_count", pa.int64()),
        ("state_vra_plaintiff_success_count", pa.int64()),
        ("state_vra_violation_found_count", pa.int64()),
        ("state_courtlistener_opinion_count", pa.int64()),
        ("state_courtlistener_published_opinion_count", pa.int64()),
        ("tx_ssvr_share", pa.float64()),
        ("tx_ss_turnout_share", pa.float64()),
        ("urban_ed_n_leas", pa.int64()),
        ("urban_ed_number_of_schools", pa.float64()),
        ("urban_ed_ccd_total_enrollment", pa.float64()),
        ("urban_ed_saipe_child_poverty_rate", pa.float64()),
        ("urban_ed_locale_rural_share", pa.float64()),
        ("urban_ed_locale_city_share", pa.float64()),
        ("urban_ed_data_year", pa.int64()),
        ("state_felony_disenfranchised_black", pa.float64()),
        ("state_felony_disenfranchised_black_pct_vep", pa.float64()),
        ("state_felony_disenfranchised_latino", pa.float64()),
        ("state_felony_disenfranchised_latino_pct_vep", pa.float64()),
        ("vra_sec203_covered", pa.bool_()),
        ("vra_sec203_language_count", pa.int64()),
        ("vra_sec203_determination_year", pa.int64()),
        ("vra_sec203_scope", pa.string()),
        ("vra_sec203_covered_mcd_count", pa.int64()),
        ("vra_sec203_covered_vap_share", pa.float64()),
        ("county_cvap_5yr_est", pa.float64()),
        ("county_cvap_5yr_moe", pa.float64()),
        ("county_cvap_high_moe_flag", pa.bool_()),
        ("county_cvap_suppression_reason", pa.string()),
        ("county_cvap_5yr_vintage", pa.string()),
        ("race_schema_vintage", pa.string()),
    ]
)

MART_8_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("congress", pa.int64()),
        ("cd_geoid", pa.string()),
        ("State_Abbr", pa.string()),
        ("metric_name", pa.string()),
        ("aggregation_mode", pa.string()),
        ("weight_basis", pa.string()),
        ("n_counties_total", pa.int64()),
        ("n_unsplit_counties", pa.int64()),
        ("n_split_counties", pa.int64()),
        ("exact_share", pa.float64()),
        ("has_split_counties", pa.bool_()),
        ("requires_manski_bounds", pa.bool_()),
        ("cd_metric_lower", pa.float64()),
        ("cd_metric_weighted_est", pa.float64()),
        ("cd_metric_upper", pa.float64()),
        ("manski_bound_width", pa.float64()),
        ("cd_denom_weighted_est", pa.float64()),
        ("cd_metric_point_safe", pa.float64()),
        ("cd_aggregation_grain", pa.string()),
        ("vcu_unit_count", pa.int64()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("cvr_ballot_contest_evaluations", pa.float64()),
        ("cvr_undervotes", pa.float64()),
        ("cvr_overvotes", pa.float64()),
        ("cvr_residual_votes", pa.float64()),
        ("cvr_residual_vote_rate", pa.float64()),
        ("cvr_observed_vap_share", pa.float64()),
        ("cvr_rcv_ballots_cast", pa.float64()),
        ("cvr_rcv_exhausted_ballots", pa.float64()),
        ("cvr_rcv_exhaustion_rate", pa.float64()),
        ("cvr_sources", pa.string()),
        ("cvr_contest_scope", pa.string()),
        ("has_cvr_forensics", pa.bool_()),
        ("is_retrojected_boundary", pa.bool_()),
        ("is_active_congress_boundary", pa.bool_()),
        ("precinct_spine_join_level", pa.string()),
        ("precinct_spine_weight_basis", pa.string()),
        ("precinct_spine_canonical_count", pa.int32()),
        ("precinct_spine_geographic_votes", pa.float64()),
        ("precinct_spine_nongeo_vote_share", pa.float64()),
        ("precinct_spine_block_vap_2020", pa.float64()),
        ("precinct_spine_das_small_area_share", pa.float64()),
        ("precinct_spine_race_taxonomy_vintage", pa.string()),
        ("precinct_spine_qa_status", pa.string()),
    ]
)

# ---------------------------------------------------------------------------
# Declarative ODCS v3.2.0 DatasetSpecs for all 8 Marts
# ---------------------------------------------------------------------------

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mart_1_turnout_residual_votes": DatasetSpec(
        dataset_id="mart_1_turnout_residual_votes",
        table_name="mart_1_turnout_residual_votes",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_RATES_REL, _DIM_STATE_REL),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "eavs_cvap_est": "cvap-adult-citizen",
            "uf_vep": "uf-vep",
            "medsl_pres_residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "EAVS turnout denominators (CVAP vs. UF VEP) differ systematically by non-citizen, "
            "felony disenfranchisement, and overseas citizen adjustments.",
            "FVAP PEVS UOCAVA counts separate national voter-survey respondent totals "
            "(fvap_pevs_national_uocava_records, restricted strictly to survey_* scopes "
            "adm/ocps/vao) from state-level administrative LEO jurisdiction tallies "
            "(fvap_pevs_state_leo_jurisdictions).",
            "EAVS UOCAVA (eavs_uocava_*, eavs_fpca_*) and Same-Day Registration (eavs_sdr_*) "
            "ratios are computed in memory from Core EAVS timeseries + timeseries_sentinels on "
            "2020+ cycles under the 80% matched-coverage gate, preserving Alabama 2024 UOCAVA "
            "structural quarantine and Maine UOCAVA-ME statewide unit exemption.",
            "EAC EAVS Time Series v2.0 encodes missing 2006 turnout_tot as literal 0 rather than "
            "NULL in MD, NY, and WI (and regist_tot as 0 in NY and NH); eavs_turnout_all_zero_flag "
            "and eavs_regist_all_zero_flag surface states where counts equal 0 despite "
            "eavs_jurisdiction_count > 0 so coverage_share == 1.0 never implies valid counts.",
            "Midterm fec_highest_office_votes (fec_highest_office_kind='house' when no U.S. "
            "Senate race is on the ballot) can undercount total ballots cast due to uncontested "
            "U.S. House districts or higher-turnout gubernatorial races; "
            "implied_eavs_fec_residual_rate is suppressed to NULL whenever "
            "eavs_turnout_rate_cvap_coverage_share < 0.95 or eavs_turnout_all_zero_flag is True.",
            "Victory margin columns (fec_pres_margin_pct, medsl_pres_margin_pct) use proportion "
            "[0, 1] scale (NOT [0, 100] percentage points).",
            "Pairwise EAVS SDR shares (eavs_sdr_election_day_share, "
            "eavs_sdr_non_election_day_share) use independent matched-coverage denominators and "
            "are NOT guaranteed to sum additively to 1.0.",
            "Confirmed state-year EAVS turnout omissions/duplications (upstream_errata.csv: "
            "2014 AL where turnout_tot equals regist_tot across all 67 counties, and 2006 "
            "IA/MA/VT/MD/NY/WI partial or literal-zero turnout): raw L1 eavs_turnout_tot stays "
            "has_upstream_errata_flag=True while derived turnout ratios "
            "(eavs_vs_uf_ballots_ratio, eavs_vs_fec_highest_office_ratio, "
            "eavs_vs_medsl_county_ratio, eavs_turnout_rate_registered, eavs_turnout_rate_cvap, "
            "eavs_cvap_vs_uf_vep_turnout_gap, implied_eavs_fec_residual_rate) are masked to NULL.",
            "medsl_pres_residual_votes is sparse before 2016 and populates only where state "
            "MEDSL returns report total ballots cast alongside presidential totals. Upstream "
            "MEDSL countypres folds 2020 MA and ME blank/undervotes into OTHER; "
            "medsl_blanks_folded_into_other_flag surfaces those cycles and masks "
            "eavs_vs_medsl_county_ratio to NULL while retaining exact medsl_state_summary "
            "residual vote columns.",
        ),
        description=(
            "Mart 1: State-year turnout and residual-vote benchmark panel joining Core EAVS with "
            "UF VEP, MIT EPI, FEC federal totals, MEDSL returns, Sentencing Project felony "
            "disenfranchisement, and FVAP PEVS UOCAVA summaries."
        ),
        physical_name="mart_1_turnout_residual_votes.parquet",
        tags=("mart", "mart1", "turnout", "residual-votes"),
        column_constraints=_build_mart_constraints(
            base={
                "Year": {"minimum": 2004},
                "State_Abbr": _STATE_ABBR_CONSTRAINT,
                "eavs_jurisdiction_count": {"minimum": 1},
            },
            nonneg_cols=(
                "eavs_county_count",
                "eavs_turnout_tot",
                "eavs_regist_tot",
                "eavs_regist_actv",
                "eavs_cvap_est",
                "eavs_registration_rate",
                "eavs_turnout_rate_registered",
                "eavs_turnout_rate_cvap",
                "eavs_active_registration_rate",
                "uf_vep",
                "uf_vap",
                "uf_total_ballots_counted",
                "uf_highest_office_votes",
                "uf_vep_turnout_rate",
                "uf_vap_turnout_rate",
                "uf_ineligible_felons_total",
                "eavs_vs_uf_ballots_ratio",
                "fec_pres_total_votes",
                "fec_senate_total_votes",
                "fec_house_total_votes",
                "fec_highest_office_votes",
                "eavs_vs_fec_highest_office_ratio",
                "medsl_pres_total_votes",
                "medsl_senate_total_votes",
                "medsl_county_matched_jurisdictions",
                "medsl_county_pres_total_votes",
                "eavs_vs_medsl_county_ratio",
                "felony_disenfranchised_total",
                "felony_disenfranchised_pct_vep",
                "felony_disenfranchised_black",
                "felony_disenfranchised_latino",
                "fvap_pevs_national_uocava_records",
                "fvap_pevs_series_count",
                "fvap_pevs_state_leo_jurisdictions",
                "eavs_uocava_trans_tot",
                "eavs_uocava_retrn_tot",
                "eavs_uocava_count_tot",
                "eavs_uocava_rej_tot",
                "eavs_uocava_return_rate",
                "eavs_uocava_count_rate",
                "eavs_uocava_rejection_rate",
                "eavs_uocava_late_rejection_share",
                "eavs_uocava_signature_rejection_share",
                "eavs_fpca_rejection_rate",
                "eavs_uocava_cross_item_anomaly_count",
                "eavs_sdr_tot",
                "eavs_sdr_share_of_turnout",
                "eavs_sdr_election_day_share",
                "eavs_sdr_non_election_day_share",
                "sources_attached_count",
            ),
            unit_cols=(
                "eavs_regist_jurisdiction_coverage_share",
                "eavs_turnout_jurisdiction_coverage_share",
                "eavs_turnout_rate_coverage_share",
                "eavs_turnout_rate_cvap_coverage_share",
            ),
            enums={
                "fec_highest_office_kind": ("pres", "sen", "house"),
            },
            not_null_cols=(
                "Year",
                "State_Abbr",
                "eavs_jurisdiction_count",
                "eavs_county_count",
                "eavs_regist_jurisdiction_coverage_share",
                "eavs_turnout_jurisdiction_coverage_share",
                "eavs_is_pre2020_ungated_sum",
                "eavs_turnout_all_zero_flag",
                "eavs_regist_all_zero_flag",
                "has_upstream_errata_flag",
                "medsl_blanks_folded_into_other_flag",
                "has_state_rates",
                "sources_attached_count",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "mart1-year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "Mart 1 Year must be a non-null even EAVS cycle.",
            ),
            _sql_zero_rule(
                "mart1-has-state-rates-cycle-gate",
                '"has_state_rates" IS NULL OR ("has_state_rates" AND "Year" < 2020)',
                "has_state_rates must be non-null and False for Year < 2020 cycles.",
            ),
            _sql_zero_rule(
                "mart1-pre2020-ungated-flag",
                '"eavs_is_pre2020_ungated_sum" IS NULL OR '
                '("Year" < 2020 AND NOT "eavs_is_pre2020_ungated_sum") OR '
                '("Year" >= 2020 AND "eavs_is_pre2020_ungated_sum")',
                "eavs_is_pre2020_ungated_sum must be non-null and True iff Year < 2020.",
            ),
            _sql_zero_rule(
                "mart1-turnout-all-zero-flag-consistency",
                '"eavs_turnout_all_zero_flag" IS NULL OR '
                '((COALESCE("eavs_turnout_tot", -1) = 0 AND "eavs_jurisdiction_count" > 0) '
                'AND NOT "eavs_turnout_all_zero_flag") OR '
                '(NOT (COALESCE("eavs_turnout_tot", -1) = 0 AND "eavs_jurisdiction_count" > 0) '
                'AND "eavs_turnout_all_zero_flag")',
                "eavs_turnout_all_zero_flag must be non-null and True iff eavs_turnout_tot == 0 "
                "with eavs_jurisdiction_count > 0.",
            ),
            _sql_zero_rule(
                "mart1-regist-all-zero-flag-consistency",
                '"eavs_regist_all_zero_flag" IS NULL OR '
                '((COALESCE("eavs_regist_tot", -1) = 0 AND "eavs_jurisdiction_count" > 0) '
                'AND NOT "eavs_regist_all_zero_flag") OR '
                '(NOT (COALESCE("eavs_regist_tot", -1) = 0 AND "eavs_jurisdiction_count" > 0) '
                'AND "eavs_regist_all_zero_flag")',
                "eavs_regist_all_zero_flag must be non-null and True iff eavs_regist_tot == 0 "
                "with eavs_jurisdiction_count > 0.",
            ),
            _sql_zero_rule(
                "mart1-active-rate-flag-consistency",
                '("eavs_active_registration_rate" IS NULL) <> '
                '("eavs_active_registration_rate_exceeds_one_flag" IS NULL) OR '
                '("eavs_active_registration_rate" IS NOT NULL AND ('
                '("eavs_active_registration_rate" > 1.0 AND '
                'NOT "eavs_active_registration_rate_exceeds_one_flag") OR '
                '("eavs_active_registration_rate" <= 1.0 AND '
                '"eavs_active_registration_rate_exceeds_one_flag")))',
                "eavs_active_registration_rate_exceeds_one_flag must match > 1.0 with null parity.",
            ),
            _sql_zero_rule(
                "mart1-uocava-sdr-flags-null-honest",
                '(("eavs_uocava_return_rate" IS NULL AND "eavs_uocava_count_rate" IS NULL AND '
                '"eavs_uocava_rejection_rate" IS NULL AND '
                '"eavs_uocava_late_rejection_share" IS NULL AND '
                '"eavs_uocava_signature_rejection_share" IS NULL AND '
                '"eavs_fpca_rejection_rate" IS NULL) AND '
                '"eavs_uocava_rate_exceeds_one_flag" IS NOT NULL) OR '
                '(("eavs_sdr_share_of_turnout" IS NULL AND "eavs_sdr_election_day_share" IS NULL '
                'AND "eavs_sdr_non_election_day_share" IS NULL) AND '
                '"eavs_sdr_rate_exceeds_one_flag" IS NOT NULL)',
                "UOCAVA and SDR exceeds-one flags must stay NULL when component rates are NULL.",
            ),
            _sql_zero_rule(
                "mart1-cvap-vep-gap-identity",
                '(("eavs_turnout_rate_cvap" IS NULL OR "uf_vep_turnout_rate" IS NULL) '
                'AND "eavs_cvap_vs_uf_vep_turnout_gap" IS NOT NULL) OR '
                '("eavs_turnout_rate_cvap" IS NOT NULL AND "uf_vep_turnout_rate" IS NOT NULL '
                'AND ("eavs_cvap_vs_uf_vep_turnout_gap" IS NULL OR '
                'ABS("eavs_cvap_vs_uf_vep_turnout_gap" - '
                '("eavs_turnout_rate_cvap" - "uf_vep_turnout_rate")) > 1e-9))',
                "eavs_cvap_vs_uf_vep_turnout_gap must equal CVAP turnout minus UF VEP turnout.",
            ),
            _sql_zero_rule(
                "mart1-turnout-errata-ratios-masked",
                f"({_mart1_turnout_errata_sql()}) AND ("
                '"eavs_vs_uf_ballots_ratio" IS NOT NULL OR '
                '"eavs_vs_fec_highest_office_ratio" IS NOT NULL OR '
                '"eavs_vs_medsl_county_ratio" IS NOT NULL OR '
                '"eavs_turnout_rate_registered" IS NOT NULL OR '
                '"eavs_turnout_rate_cvap" IS NOT NULL OR '
                '"eavs_cvap_vs_uf_vep_turnout_gap" IS NOT NULL OR '
                '"implied_eavs_fec_residual_rate" IS NOT NULL)',
                "Turnout-dependent benchmark ratios must remain NULL on documented state-year "
                "turnout errata cycles (2014 AL, 2006 IA/MA/VT/MD/NY/WI).",
            ),
            _sql_zero_rule(
                "mart1-medsl-blanks-folded-ratio-masked",
                '"medsl_blanks_folded_into_other_flag" IS NULL OR '
                '("medsl_blanks_folded_into_other_flag" AND '
                '"eavs_vs_medsl_county_ratio" IS NOT NULL)',
                "medsl_blanks_folded_into_other_flag must be non-null and mask "
                "eavs_vs_medsl_county_ratio to NULL when upstream MEDSL folds blanks into OTHER.",
            ),
        ),
    ),
    "mart_2_mail_rejection_lost_votes": DatasetSpec(
        dataset_id="mart_2_mail_rejection_lost_votes",
        table_name="mart_2_mail_rejection_lost_votes",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _DIM_COUNTY_2022_REL,
            _DIM_COUNTY_2020_REL,
            _DIM_STATE_REL,
            _STATE_YEAR_MART_REL,
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "eavs_mail_rej_tot": "mail-rejection-count",
        },
        caveats=(
            MAIL_REJECTION_LOST_VOTES_MEREDITH_NOTE,
            MAIL_LIFECYCLE_USPS_SPM_NOTE,
            "USPS SPM Election Mail delivery metrics prefer HUD residential-weighted county "
            "rollups (W41-W44) before falling back to 3-digit ZCTA3 bridging.",
            "USPS post-RTO 50-mile hub exposure columns (usps_rto_*) are strictly gated to "
            "Year >= 2026 (NULL on Year <= 2024) to prevent 2026 post-RTO look-ahead on "
            "historical cycles.",
            "Law-in-Force mail rule indicators (lif_mail_*) join on (State_Abbr, Year) with "
            "strictly resolved election-day rules.",
            "State-year mail curing benchmarks (state_mail_cure_*, "
            "state_cured_share_of_returned_mail) are 80% matched-coverage state-cycle ratios "
            "(Year >= 2022; success/rejection Year >= 2024) repeated across counties for context.",
            "Upstream EAVS mail_count can exceed mail_ret in specific counties (e.g. FL 2024 "
            "Broward/Lake); mail_funnel_accepted_gt_returned_flag surfaces rows where "
            "mail_funnel_accepted_count > mail_funnel_returned_count, and "
            "mail_funnel_unreturned_rate / mail_funnel_late_rejection_rate are masked to NULL on "
            "those rows.",
            "Exact alias/pair notes: eavs_mail_cure_success_rate and eavs_mail_cure_rate carry "
            "identical county cure-success proportions; usps_spm_on_time_pct / "
            "usps_spm_election_mail_ontime_pct and usps_spm_avg_days_to_deliver / "
            "usps_spm_election_mail_days_mean report Election Mail series from the USPS SPM "
            "county rollup vs. late-risk table. usps_mod_has_sdc_or_mpfr uses Kleene three-valued "
            "OR (True if either SDC or MPFR flag is True; False only when both are False; NULL "
            "when one is NULL and the other is False/NULL).",
            "Strict EAVS Section C mail conservation enforces eavs_mail_count + eavs_mail_rej_tot "
            "<= eavs_mail_ret with no eavs_mail_cure_count bypass (cured ballots belong inside "
            "C1b/C8 totals; e.g., 2022|KS|20143, 2022|IL|17043, 2024|UT|49029, and 2024|VT|50007 "
            "report mail_count == mail_ret with mail_rej_tot > 0 and mask all derived mail rates). "
            "Counties where eavs_mail_count < eavs_mail_ret yet sub-1% cure/duplicate-ballot "
            "overlap causes mail_count + mail_rej_tot > mail_ret (e.g., 2022 OR) mask "
            "estimated_unreturned_plus_rejected_mail while retaining valid county "
            "eavs_mail_return_rate and eavs_mail_rejection_rate. state_admin_mail_channel "
            "distinguishes heterogeneous sources: "
            "ut_master uses counted_mail_dropbox (Grand County UT 49019 is absent in the staged "
            "ut_master extract), nj_periodic_pdf uses vbm_historical_chart / pl2023_c131_periodic "
            "(2020 accepted exceeds EAVS mail_ret by +104,836), nc_absentee MAIL includes UOCAVA "
            "(not domestic-only), and wa_sos all-mail reconciliation rows with accepted + rejected "
            "> returned (including 2010|WA|53053) set state_admin_mail_conservation_bad_flag=True "
            "and mask both state_admin_mail_rejection_rate and state_admin_mail_cure_success_rate. "
            "For RI 2020 where upstream EAVS reports mail_trans_tot == mail_count and "
            "mail_ret == mail_count + mail_rej_tot, eavs_mail_rejection_rate emits exact "
            "rej / ret while eavs_mail_return_rate, eavs_unreturned_mail_count, "
            "eavs_unreturned_mail_rate, and estimated_unreturned_plus_rejected_mail stay NULL. "
            "CT 2024 raw EAC mail_ret is NULL across all 9 Planning Regions and is left NULL "
            "rather than fabricated from mail_count + mail_rej_tot.",
            _COUNTY_GRAIN_CAVEAT,
        ),
        description=(
            "Mart 2: County-year mail ballot rejection, curing, 7-state lifecycle funnel, "
            "state-admin detail, USPS SPM Election Mail delivery, and postal/storm risk tiers "
            "with Meredith et al. (2024) lost-votes caveat."
        ),
        physical_name="mart_2_mail_rejection_lost_votes.parquet",
        tags=("mart", "mart2", "mail", "curing", "usps", "mail-lifecycle"),
        column_constraints=_county_mart_constraints(
            nonneg_cols=(
                "eavs_mail_trans_tot",
                "eavs_mail_ret",
                "eavs_mail_count",
                "eavs_mail_rej_tot",
                "eavs_mail_rej_late",
                "eavs_mail_rej_novotersign",
                "eavs_mail_rej_nomatchsign",
                "eavs_mail_cure_tot",
                "eavs_mail_cure_count",
                "eavs_mail_cure_rej",
                "eavs_mail_cure_rate",
                "eavs_unreturned_mail_count",
                "estimated_unreturned_plus_rejected_mail",
                "state_admin_mail_sent",
                "state_admin_mail_returned",
                "state_admin_mail_accepted",
                "state_admin_mail_rejected",
                "state_admin_mail_cured",
                "state_admin_mail_rejection_rate",
                "state_admin_mail_cure_success_rate",
                "usps_spm_zcta3_count",
                "mail_funnel_requested_count",
                "mail_funnel_sent_count",
                "mail_funnel_returned_count",
                "mail_funnel_accepted_count",
                "mail_funnel_rejected_late_count",
                "mail_funnel_cured_count",
                "usps_suspended_po_count",
                "usps_rto_mean_hub_distance_miles",
            ),
            unit_cols=(
                "eavs_mail_return_rate",
                "eavs_mail_rejection_rate",
                "eavs_mail_cure_success_rate",
                "eavs_mail_cure_rejection_rate",
                "eavs_cured_share_of_returned_mail",
                "eavs_unreturned_mail_rate",
                "usps_rto_gt50mi_share",
            ),
            enums={
                "postal_delay_risk_tier": VALID_RISK_TIERS,
                "noaa_ev_storm_exposure_tier": VALID_STORM_TIERS,
            },
            not_null_extra=(
                "has_state_admin_mail_detail",
                "usps_spm_bridged_flag",
            ),
        ),
        quality=(
            *_county_mart_base_quality("mart2"),
            _sql_zero_rule(
                "mart2-vt-shift-quarantined",
                f"({_vt_shift_sql()}) AND ("
                '"eavs_mail_trans_tot" IS NOT NULL OR '
                '"eavs_mail_ret" IS NOT NULL OR '
                '"eavs_mail_count" IS NOT NULL OR '
                '"eavs_mail_rej_tot" IS NOT NULL OR '
                '"eavs_mail_return_rate" IS NOT NULL OR '
                '"eavs_mail_rejection_rate" IS NOT NULL OR '
                '"estimated_unreturned_plus_rejected_mail" IS NOT NULL)',
                "VT_S_TOWN_FIPS_SHIFT cycles (2014/2016/2020/2024 VT) must quarantine "
                "county-prefix EAVS mail counts and derived rates to NULL in mart_2.",
            ),
            _sql_zero_rule(
                "mart2-mail-late-risk-kill-gate",
                '(NOT COALESCE("mail_late_risk_kill_gate_passed", FALSE)) '
                'AND "mail_predicted_late_rate" IS NOT NULL',
                "mail_predicted_late_rate must remain NULL unless mail_late_risk_kill_gate_passed.",
            ),
            _sql_zero_rule(
                "mart2-usps-rto-temporal-gate",
                '"Year" < 2026 AND ("usps_rto_gt50mi_share" IS NOT NULL '
                'OR "usps_rto_majority_gt50mi_flag" IS NOT NULL '
                'OR "usps_rto_mean_hub_distance_miles" IS NOT NULL '
                'OR "usps_rto_imb_probe_stratum" IS NOT NULL)',
                "USPS post-RTO 2026 metrics must remain NULL on Year < 2026.",
            ),
            _sql_zero_rule(
                "mart2-lost-votes-understate-flag",
                '("estimated_unreturned_plus_rejected_mail" IS NULL AND '
                '"lost_votes_understate_caveat_flag" IS NOT NULL) OR '
                '("estimated_unreturned_plus_rejected_mail" IS NOT NULL AND ('
                '"lost_votes_understate_caveat_flag" IS NULL OR '
                '((COALESCE("eavs_mail_trans_tot", 0) > 0 OR COALESCE("eavs_mail_ret", 0) > 0 '
                'OR COALESCE("eavs_mail_rej_tot", 0) > 0) '
                'AND NOT "lost_votes_understate_caveat_flag") OR '
                '((COALESCE("eavs_mail_trans_tot", 0) <= 0 AND COALESCE("eavs_mail_ret", 0) <= 0 '
                'AND COALESCE("eavs_mail_rej_tot", 0) <= 0) '
                'AND "lost_votes_understate_caveat_flag")))',
                "lost_votes_understate_caveat_flag must be NULL when "
                "estimated_unreturned_plus_rejected_mail is NULL, else reflect positive EAVS mail.",
            ),
            _sql_zero_rule(
                "mart2-est-lost-votes-conservation",
                '"estimated_unreturned_plus_rejected_mail" IS NOT NULL AND ('
                '"eavs_mail_rej_tot" IS NULL OR "eavs_mail_trans_tot" IS NULL OR '
                '"eavs_mail_ret" IS NULL OR '
                '"eavs_mail_ret" > "eavs_mail_trans_tot" OR '
                '"eavs_mail_rej_tot" > "eavs_mail_ret" OR '
                '("eavs_mail_count" IS NOT NULL AND ('
                '"eavs_mail_count" > "eavs_mail_ret" OR '
                '("eavs_mail_count" + "eavs_mail_rej_tot") > "eavs_mail_ret")) OR '
                'ABS("estimated_unreturned_plus_rejected_mail" - '
                '(("eavs_mail_trans_tot" - "eavs_mail_ret") + "eavs_mail_rej_tot")) > 1e-6)',
                "estimated_unreturned_plus_rejected_mail requires non-null eavs_mail_rej_tot, "
                "eavs_mail_ret <= eavs_mail_trans_tot, eavs_mail_rej_tot <= eavs_mail_ret, "
                "strict (eavs_mail_count + eavs_mail_rej_tot) <= eavs_mail_ret, and exact "
                "conservation (trans - ret) + rej.",
            ),
            _sql_zero_rule(
                "mart2-state-admin-mail-conservation",
                '"state_admin_mail_accepted" IS NOT NULL AND '
                '"state_admin_mail_rejected" IS NOT NULL AND '
                '"state_admin_mail_returned" IS NOT NULL AND '
                '("state_admin_mail_accepted" + "state_admin_mail_rejected" > '
                '"state_admin_mail_returned") AND ('
                '"state_admin_mail_rejection_rate" IS NOT NULL OR '
                '"state_admin_mail_cure_success_rate" IS NOT NULL OR '
                'COALESCE("state_admin_mail_conservation_bad_flag", FALSE) = FALSE)',
                "When state_admin_mail_accepted + state_admin_mail_rejected > "
                "state_admin_mail_returned, state_admin_mail_conservation_bad_flag must be True "
                "and both rejection and cure success rates must be NULL.",
            ),
            _sql_zero_rule(
                "mart2-mail-funnel-rates-masked-on-acc-gt-ret",
                '"mail_funnel_accepted_gt_returned_flag" IS TRUE AND ('
                '"mail_funnel_unreturned_rate" IS NOT NULL OR '
                '"mail_funnel_late_rejection_rate" IS NOT NULL)',
                "mail_funnel_unreturned_rate and mail_funnel_late_rejection_rate must be NULL "
                "when mail_funnel_accepted_gt_returned_flag is True.",
            ),
            _sql_zero_rule(
                "mart2-mail-funnel-accepted-gt-returned-consistent",
                '(("mail_funnel_accepted_count" IS NULL OR "mail_funnel_returned_count" IS NULL) '
                'AND "mail_funnel_accepted_gt_returned_flag" IS NOT NULL) OR '
                '("mail_funnel_accepted_count" IS NOT NULL AND '
                '"mail_funnel_returned_count" IS NOT NULL AND '
                '("mail_funnel_accepted_gt_returned_flag" IS NULL OR '
                '("mail_funnel_accepted_count" > "mail_funnel_returned_count" AND '
                'NOT "mail_funnel_accepted_gt_returned_flag") OR '
                '("mail_funnel_accepted_count" <= "mail_funnel_returned_count" AND '
                '"mail_funnel_accepted_gt_returned_flag")))',
                "mail_funnel_accepted_gt_returned_flag must match accepted > returned with "
                "null parity.",
            ),
        ),
    ),
    "mart_3_list_maintenance_policy": DatasetSpec(
        dataset_id="mart_3_list_maintenance_policy",
        table_name="mart_3_list_maintenance_policy",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _DIM_COUNTY_2022_REL,
            _DIM_COUNTY_2020_REL,
            _DIM_STATE_REL,
            _STATE_YEAR_MART_REL,
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="policy_survey",
                to_columns=("Year", "State_Abbr"),
                when_equals=("has_policy_survey", True),
                description=(
                    "The state's EAVS Policy Survey answers for that year "
                    "(2008+ cycles only; no Policy Survey exists for 2004 or 2006)."
                ),
            ),
            RelationshipSpec(
                from_columns=("State_Abbr", "Year"),
                to_dataset="jansa_dori_2004_2024",
                to_columns=("State_Abbr", "Year"),
                when_equals=("has_jansa_dori", True),
                description=(
                    "The state's voter-registration rules for that year "
                    "(50 U.S. states, 2004-2024; excludes DC, territories, and post-2024 cycles; "
                    "scoped via has_jansa_dori)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "eavs_remov_novote_a12e": "nvra-removal-nonvoting-a12e",
            "voter_churn_rate": "voter-churn-rate",
        },
        caveats=(
            A12E_NONVOTING_REMOVALS_NOTE,
            LIST_MAINTENANCE_METHODOLOGY_NOTE,
            SENTINEL_CHURN_NEUTRAL_K11_NOTE,
            "Law-in-Force litigation counts (lif_pre_election_*) strictly exclude post-election "
            "90-day filings to prevent post-election look-ahead.",
            "ERIC-exit multistate panel county counts (eric_panel_active_registered, "
            "eric_panel_removed_total) populate strictly from county-level disclosures "
            "(FL/MD/CO) and NEVER broadcast state totals (e.g., VA or MD statewide removals) "
            "onto county rows.",
            "State-year confirmation notice benchmarks (state_confnotc_*) are 80% matched-coverage "
            "state-cycle ratios (Year >= 2020; update share & top reason summary Year >= 2024) "
            "repeated across counties for context; full 12-reason breakdowns live on timeseries "
            "(confrsn_*). County-level eavs_confnotc_rate_of_registered intentionally clamps to "
            "[0, 1] via strict-binomial pairwise guarding, whereas state-level "
            "state_confnotc_rate_of_registered permits values > 1.0 when cumulative 2-year NVRA "
            "notices exceed end-of-cycle registered voters.",
            "MAP Democracy Maps scores (map_overall_score, map_overall_score_pct, map_score_year) "
            "apply a forward-looking map_score_year=2026 snapshot to Year >= 2024 cycles and stay "
            "NULL before 2024 (filter map_score_year <= Year for strict pre-election causal "
            "modeling; historical'_pct' suffix uses signed [-1, 1] scale, not [0, 100]).",
            "Confirmed Section A/A-E swap and registration/removal errata "
            "(upstream_errata.csv: 2020|IL|17053/17093/17163/17169/17175, 2022|IL|17145, "
            "2024|IL|17081, 2020|AL|01095, 2006|VA|51001, 2008|NE|31119, "
            "and KY/WA/TX non-IL remov_tot > regist_tot rows): raw retained L1 counts remain "
            "preserved, while mart_3 masks purge_vs_expected_churn_ratio, "
            "excess_removals_above_churn, excess_purge_anomaly_flag, eavs_purge_rate_tot, "
            "eavs_a12e_nonvoting_removal_rate, eavs_confnotc_rate_of_registered, "
            "eavs_active_share_of_registered, and all six sentinel_* columns "
            "(voter_churn_rate, sentinel_expected_churn_rate, sentinel_eb_posterior_churn_rate, "
            "sentinel_churn_anomaly_z, sentinel_nmf_residual, sentinel_churn_anomaly_flag) "
            "to NULL. For sub-county town errata in New England/WI (e.g. CT 2024 Windsor "
            "in 09110 and Stratford in 09120), affected towns are excluded prior to county rate "
            "aggregation when excluded_errata_voter_share < 0.10 (flagging "
            "is_partial_county_reporting=True and partial_intra_county), while all six "
            "pre-baked sentinel_* columns remain strictly NULL on those counties and on "
            "quarantined VT_S_TOWN_FIPS_SHIFT cycles.",
            "Churn-rate horizon and denominator alignment: expected_natural_churn_rate (r) and "
            "expected_natural_churn_count (c) remain 1-year annual Census-CVAP benchmarks, while "
            "purge_vs_expected_churn_ratio = eavs_purge_rate_tot / (r * (2 - r)) and "
            "excess_removals_above_churn = matched_remov_tot - matched_regist_tot * r * (2 - r) "
            "both evaluate on the exact same pairwise 0 <= remov_tot <= regist_tot EAVS base so "
            "EXCESS_PURGE_RATIO_THRESHOLD = 2.0 corresponds strictly to > 2x biennial compounded "
            "expected churn with zero sign divergence against ratio > 1.0.",
            "Statewide literal-zero missingness (>=95% of >=2 reporting units literally 0 while "
            "the paired denominator is positive) masks affected county rates to NULL across "
            "mart_2 (mail_rej_tot), mart_3 (remov_tot, confnotc_tot), and mart_4 (pworker_tot). "
            "state_confnotc_top_reason_key and state_confnotc_top_reason_share are suppressed to "
            "NULL when state_confnotc_reasons_accounted_share < 0.50 (e.g., 2024|AL at 0.0067); "
            "state_confnotc_reasons_accounted_share may exceed 1.0 (e.g., AZ, MD, OH, OK) when "
            "jurisdictions report overlapping statutory reason categories.",
            _COUNTY_GRAIN_CAVEAT,
        ),
        description=(
            "Mart 3: County-year NVRA list-maintenance, A12e non-voting removals, ERIC/COVI/SDI/"
            "MAP policy & legislation context, Expected-Churn Residualized Purge Detector, and "
            "sentinel k >= 11 voter-roll churn anomaly diagnostics."
        ),
        physical_name="mart_3_list_maintenance_policy.parquet",
        tags=("mart", "mart3", "list-maintenance", "nvra", "expected-churn", "sentinel-churn"),
        column_constraints=_county_mart_constraints(
            nonneg_cols=(
                "eavs_regist_tot",
                "eavs_regist_actv",
                "eavs_regist_inctv",
                "eavs_remov_tot",
                "eavs_remov_moved",
                "eavs_remov_death",
                "eavs_remov_convic_a12d",
                "eavs_remov_novote_a12e",
                "eavs_confnotc_tot",
                "eavs_confnotc_udeliv",
                "eavs_confnotc_unret",
                "eavs_confnotc_nochange",
                "eavs_confnotc_update",
                "expected_migration_outflow_count",
                "expected_adult_deaths_count",
                "expected_natural_churn_count",
                "expected_natural_churn_rate",
                "state_confnotc_reasons_accounted_share",
                "purge_vs_expected_churn_ratio",
                "sentinel_interval_days",
                "eric_panel_active_registered",
                "eric_panel_removed_total",
            ),
            unit_cols=(
                "eavs_confnotc_unreturned_share",
                "eavs_confnotc_undeliverable_share",
                "eavs_confnotc_update_share",
                "eavs_confnotc_nochange_share",
                "eavs_active_share_of_registered",
            ),
            enums={
                "eric_member_intercycle": ERIC_INTERCYCLE_STATUSES,
                "sentinel_data_source_tier": ALLOWED_DATA_SOURCE_TIERS,
                "sentinel_eric_status": SENTINEL_ALLOWED_ERIC_STATUSES,
                "sentinel_race_disparity_source": _SENTINEL_RACE_DISPARITY_SOURCES,
                "sentinel_source_license": _MART3_SENTINEL_SOURCE_LICENSES,
                "eric_panel_eric_membership_status": ERIC_EXIT_VALID_STATUSES,
            },
            not_null_extra=(
                "eavs_a12e_verified_not_a12d",
                "churn_components_complete",
                "has_policy_survey",
                "has_jansa_dori",
            ),
        ),
        quality=(
            *_county_mart_base_quality("mart3"),
            _sql_zero_rule(
                "mart3-has-policy-survey-cycle-gate",
                '"has_policy_survey" IS NULL OR ("has_policy_survey" AND "Year" < 2008)',
                "has_policy_survey must be non-null and False for Year < 2008 cycles.",
            ),
            _sql_zero_rule(
                "mart3-has-jansa-dori-scope-gate",
                '"has_jansa_dori" IS NULL OR ("has_jansa_dori" AND "State_Abbr" = \'DC\')',
                "has_jansa_dori must be non-null and False for DC.",
            ),
            _sql_zero_rule(
                "mart3-a12e-verified-flag",
                '"eavs_a12e_verified_not_a12d" IS NULL OR '
                '("eavs_a12e_verified_not_a12d" <> '
                '("eavs_remov_novote_a12e" IS NOT NULL OR "eavs_remov_convic_a12d" IS NOT NULL))',
                "eavs_a12e_verified_not_a12d must be True iff A12e or A12d is populated.",
            ),
            _sql_zero_rule(
                "mart3-state-confnotc-exceeds-one-consistent",
                '("state_confnotc_rate_of_registered" IS NULL) <> '
                '("state_confnotc_rate_exceeds_one_flag" IS NULL) OR '
                '("state_confnotc_rate_of_registered" IS NOT NULL AND ('
                '("state_confnotc_rate_of_registered" > 1.0 AND '
                'NOT "state_confnotc_rate_exceeds_one_flag") OR '
                '("state_confnotc_rate_of_registered" <= 1.0 AND '
                '"state_confnotc_rate_exceeds_one_flag")))',
                "state_confnotc_rate_exceeds_one_flag must match > 1.0 with null parity.",
            ),
            _sql_zero_rule(
                "mart3-eric-membership-consistency",
                '("eric_member_intercycle" IS NULL) <> ("eric_member_election_day" IS NULL) OR '
                '("eric_member_intercycle" IN '
                "('full_cycle_member', 'joined_mid_cycle', 'rejoined_mid_cycle') "
                'AND NOT "eric_member_election_day") OR '
                "(\"eric_member_intercycle\" IN ('non_member', 'exited_mid_cycle') "
                'AND "eric_member_election_day")',
                "ERIC Election Day membership must match eric_member_intercycle when populated.",
            ),
            _sql_zero_rule(
                "mart3-excess-purge-flag-consistency",
                '("purge_vs_expected_churn_ratio" IS NULL) <> '
                '("excess_purge_anomaly_flag" IS NULL) OR '
                '("purge_vs_expected_churn_ratio" IS NOT NULL AND ('
                f'("purge_vs_expected_churn_ratio" > {EXCESS_PURGE_RATIO_THRESHOLD} AND '
                'NOT "excess_purge_anomaly_flag") OR '
                f'("purge_vs_expected_churn_ratio" <= {EXCESS_PURGE_RATIO_THRESHOLD} AND '
                '"excess_purge_anomaly_flag")))',
                f"excess_purge_anomaly_flag must match ratio > {EXCESS_PURGE_RATIO_THRESHOLD} "
                "with null parity.",
            ),
            _sql_zero_rule(
                "mart3-map-snapshot-vintage-gate",
                '"Year" < 2024 AND ("map_overall_score" IS NOT NULL OR '
                '"map_overall_score_pct" IS NOT NULL OR "map_score_year" IS NOT NULL)',
                "MAP Democracy Maps snapshot columns must remain NULL before Year=2024.",
            ),
            _sql_zero_rule(
                "mart3-churn-conservation",
                '(("purge_vs_expected_churn_ratio" IS NULL) <> '
                '("excess_removals_above_churn" IS NULL)) OR '
                '("purge_vs_expected_churn_ratio" IS NOT NULL AND ('
                'NOT COALESCE("churn_components_complete", FALSE) OR '
                '"expected_natural_churn_rate" IS NULL OR "expected_natural_churn_rate" <= 0 OR '
                '"expected_natural_churn_rate" > 1 OR '
                '"eavs_purge_rate_tot" IS NULL OR "eavs_purge_rate_tot" < 0 OR '
                '"eavs_purge_rate_tot" > 1 OR '
                '"eavs_regist_tot" IS NULL OR "eavs_regist_tot" <= 0 OR '
                f'({_mart3_churn_errata_sql()} OR "excluded_errata_voter_share" >= 0.10) OR '
                'ABS("purge_vs_expected_churn_ratio" - ("eavs_purge_rate_tot" / '
                '("expected_natural_churn_rate" * '
                '(2.0 - "expected_natural_churn_rate")))) > 1e-6 OR '
                '(("purge_vs_expected_churn_ratio" > 1.0 + 1e-9 AND '
                '"excess_removals_above_churn" <= 0.0) OR '
                '("purge_vs_expected_churn_ratio" < 1.0 - 1e-9 AND '
                '"excess_removals_above_churn" >= 0.0)) OR '
                '(NOT COALESCE("is_partial_county_reporting", FALSE) AND '
                '"eavs_remov_tot" IS NOT NULL AND "eavs_remov_tot" <= "eavs_regist_tot" AND '
                'ABS("excess_removals_above_churn" - ("eavs_remov_tot" - ('
                '"eavs_regist_tot" * "expected_natural_churn_rate" * '
                '(2.0 - "expected_natural_churn_rate")))) > 1e-6))) OR '
                '(COALESCE("churn_components_complete", FALSE) AND '
                '"expected_natural_churn_rate" IS NOT NULL AND "expected_natural_churn_rate" > 0 '
                'AND "expected_natural_churn_rate" <= 1 '
                'AND "eavs_purge_rate_tot" IS NOT NULL '
                'AND "eavs_regist_tot" IS NOT NULL AND "eavs_regist_tot" > 0 '
                'AND "eavs_remov_tot" IS NOT NULL AND "eavs_remov_tot" >= 0 '
                'AND "eavs_remov_tot" <= "eavs_regist_tot" '
                f'AND NOT ({_mart3_churn_errata_sql()} OR "excluded_errata_voter_share" >= 0.10) '
                'AND "purge_vs_expected_churn_ratio" IS NULL)',
                "purge_vs_expected_churn_ratio and excess_removals_above_churn must share "
                "matched EAVS registered-voter denominators against compounded biennial churn "
                "r * (2 - r) with strict sign agreement and documented errata exclusions.",
            ),
            _sql_zero_rule(
                "mart3-sentinel-anomaly-flag-null-honest",
                '"sentinel_churn_anomaly_z" IS NULL AND "sentinel_churn_anomaly_flag" IS NOT NULL',
                "sentinel_churn_anomaly_flag must stay NULL whenever sentinel_churn_anomaly_z "
                "is NULL.",
            ),
            _sql_zero_rule(
                "mart3-a12e-rate-le-purge-rate",
                '"eavs_a12e_nonvoting_removal_rate" IS NOT NULL AND '
                '"eavs_purge_rate_tot" IS NOT NULL AND '
                '"eavs_a12e_nonvoting_removal_rate" > "eavs_purge_rate_tot" + 1e-9',
                "eavs_a12e_nonvoting_removal_rate must not exceed eavs_purge_rate_tot.",
            ),
            _sql_zero_rule(
                "mart3-vt-shift-quarantined",
                f"({_vt_shift_sql()}) AND ("
                '"eavs_regist_tot" IS NOT NULL OR '
                '"eavs_remov_tot" IS NOT NULL OR '
                '"eavs_purge_rate_tot" IS NOT NULL OR '
                '"eavs_a12e_nonvoting_removal_rate" IS NOT NULL OR '
                '"purge_vs_expected_churn_ratio" IS NOT NULL OR '
                '"voter_churn_rate" IS NOT NULL OR '
                '"sentinel_churn_anomaly_z" IS NOT NULL)',
                "VT_S_TOWN_FIPS_SHIFT cycles (2014/2016/2020/2024 VT) must quarantine "
                "county-prefix EAVS registration/removal counts, derived rates, and sentinel "
                "scores to NULL in mart_3.",
            ),
            _sql_zero_rule(
                "mart3-sentinel-errata-masked",
                f"({_mart3_sentinel_errata_sql()} OR {_vt_shift_sql()} OR "
                '"excluded_errata_voter_share" >= 0.10) AND ('
                '"voter_churn_rate" IS NOT NULL OR '
                '"sentinel_expected_churn_rate" IS NOT NULL OR '
                '"sentinel_eb_posterior_churn_rate" IS NOT NULL OR '
                '"sentinel_churn_anomaly_z" IS NOT NULL OR '
                '"sentinel_nmf_residual" IS NOT NULL OR '
                '"sentinel_churn_anomaly_flag" IS NOT NULL)',
                "All six sentinel_* columns must remain NULL on documented Section A/A-E errata "
                "counties (including CT 2024 09110/09120), VT shifted cycles, and counties with "
                "excluded_errata_voter_share >= 0.10.",
            ),
        ),
    ),
    "mart_4_polling_access_voter_exp": DatasetSpec(
        dataset_id="mart_4_polling_access_voter_exp",
        table_name="mart_4_polling_access_voter_exp",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _DIM_COUNTY_2022_REL,
            _DIM_COUNTY_2020_REL,
            _DIM_STATE_REL,
            _STATE_YEAR_MART_REL,
            RelationshipSpec(
                from_columns=("Year", "State_Abbr", "county_fips_2022"),
                to_dataset="polling_wait_times_mrp_county",
                to_columns=("Year", "State_Abbr", "county_fips_2022"),
                when_equals=("Year", 2024),
                description="The county's 2024 modeled wait times (Year == 2024 rows only).",
            ),
            RelationshipSpec(
                from_columns=("Year", "county_fips_2022"),
                to_dataset="county_polling_shock_features",
                to_columns=("Year", "county_fips_2022"),
                when_equals=("Year", 2024),
                description="The county's 2024 polling-place changes (Year == 2024 rows only).",
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="chen_2016_county_wait_times",
                to_columns=("county_fips_2020",),
                when_equals=("has_chen_2016_wait_times", True),
                description=(
                    "The county's 2016 wait times from smartphone data "
                    "(2,307 matched rows of 2,313 in chen_2016; CT Planning Regions masked in "
                    "mart_4; scoped via has_chen_2016_wait_times on Year == 2016 rows)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "polling_wait_minutes_live_mean": "polling-wait-minutes",
            "mrp_wait_minutes_mean": "polling-wait-minutes",
            "chen_2016_wait_min_ebayes": "polling-wait-minutes",
        },
        caveats=(
            POLLING_WAIT_SCALE_SEPARATION_NOTE,
            "HUD ZIP-to-county SPAE estimates carry small-sample uncertainty; county point "
            "estimates (spae_county_wait_mean_minutes, spae_county_wait_over_30m_share, "
            "spae_county_polling_difficult_share, spae_county_equipment_problem_rate) are "
            "suppressed to NULL whenever spae_county_unweighted_n < 10 (preserving "
            "spae_county_unweighted_n for sample-size audits).",
            "eavs_voters_per_pollworker uses in-person turnout (turnout_ed + turnout_ev, requiring "
            "explicit -88/-77 sentinel when either sibling mode is NULL and strictly positive "
            "total > 0, never falling back to all-mail turnout_tot) and masks fractional "
            "pworker_tot < 1.0, Section D/F errata rows (2012 TX pollplace-copied-into-turnout "
            "swap, IL 2020, RI 2020, OH 2008), Election-Day-only statutory floors where "
            "pworker_tot == 4 * precinct_tot across >=95% of reporting units (e.g., MA 2022/2024, "
            "flagged via eavs_pworker_statutory_floor_flag=True), < 2% in-person turnout share "
            "counties (all-mail regimes where in-person denominator < 0.02 * eavs_turnout_tot), "
            "and extreme uncalibrated outliers (> 5,000 voters/pollworker when pworker_tot <= 5). "
            "Single-city polling registry feeds (ma_cambridge_ed, ma_boston_ed, mi_detroit_ed, "
            "wi_milwaukee_ed) set registry_is_partial_county_feed=True and record the covered "
            "municipality in registry_covered_jurisdiction_name.",
            "ces_county_vv_turnout_rate and ces_county_self_turnout_rate are suppressed to NULL "
            "whenever ces_county_unweighted_n < 10 (preserving ces_county_unweighted_n); exercise "
            "margin-of-error caution on small-sample counties with 10 <= n < 30.",
            "ces_county_self_turnout_rate exhibits substantial social-desirability "
            "over-reporting bias relative to validated ces_county_vv_turnout_rate "
            "(inspect distribution medians directly across cycles rather than fixed point values); "
            "prefer validated turnout for causal or cross-county comparisons.",
            "vote_center_indicator in county_polling_shock_features is a multi-precinct-site ratio "
            "proxy (precincts_per_ed_site_2024 >= 2.0), NOT statutory countywide vote-center "
            "authorization; states without statutory vote centers (e.g., NY) may show True, and "
            "2024|NY|36097/36105 reflect anomalous EAVS 2024 polling-place drops to 1-2 sites. "
            "EAVS-derived consolidation_load_spike_gt100pct and site_load_spike_pct are masked to "
            "NULL when eavs_turnout_ed is missing or < 100 (e.g., all-mail/low-ED CA 06011, "
            "UT 49055, TX 48261); use caution on early-voting-heavy counties (e.g., GA 13011) "
            "where Election-Day site ratios amplify small denominators.",
            "nc_polling_site_exit_rate_next_cycle is a forward-looking t -> t+2 outcome "
            "(including 2024 -> 2026 pre-election registry exit) and must not be used as a "
            "contemporaneous predictor of cycle-t outcomes.",
            "consolidation_shock_source == 'publici_2012_2020' is vintage-gated strictly to "
            "Year <= 2020 and masked to NULL on later cycles.",
            "Connecticut CES legacy county rows (09001-09015) are bitemporally bridged onto "
            "2022+ Planning Regions (09110-09190) using voter shares from bridge_county_2020_2022 "
            "and flagged via ces_geo_bridged_ct_flag=True.",
            "NOAA GHCN Election-Day boolean flags (ghcn_ed_rain_any_flag, ghcn_ed_heavy_rain_flag, "
            "ghcn_ed_freeze_flag) are masked to NULL whenever the underlying precipitation or "
            "temperature observation is missing (never coerced to False).",
            "Census LODES 8 commuting shares (lodes_*) are static latest-vintage cross-sectional "
            "county covariates repeated across election years; do not interpret as time-varying "
            "within-county panel shocks.",
            "Chen et al. (2016) smartphone wait times (chen_2016_wait_*) and "
            "has_chen_2016_wait_times are strictly scoped to non-CT-PR Year == 2016 via "
            "county_fips_2020 (masked to NULL / False on CT 2022+ Planning Regions); EB point "
            "estimates (chen_2016_wait_min_ebayes, chen_2016_wait_racial_gap_ebayes) are masked to "
            "NULL when chen_2016_wait_n < 30 while preserving chen_2016_wait_n, and racial-gap "
            "estimates can exhibit high variance in small minority samples.",
            "Tenex ElectionLink hourly check-in telemetry (tenex_*) is strictly matched on "
            "(county_fips_2022, Year) for Year in {2024, 2026}; tenex_ed_checkins_total sums "
            "election_day check-ins only and remains NULL for early-voting-only counties.",
            "State-year drop-box benchmarks (state_dropbox_mail_return_share, "
            "state_dropboxes_per_100k_registered) are 80% matched-coverage state-cycle ratios "
            "(Year >= 2022) repeated across counties for context; county-grain dropbox and "
            "new-pollworker shares (eavs_dropbox_*, eavs_new_pollworker_share) are gated to "
            "Year >= 2022.",
            _COUNTY_GRAIN_CAVEAT,
        ),
        description=(
            "Mart 4: County-year polling place access, consolidation/distance shocks, scale-"
            "separated live wait telemetry, drop-box registries, poll-worker load, MIT SPAE, "
            "CT-bridged Cumulative CES, NOAA GHCN Election-Day weather, and Census LODES 8 flows."
        ),
        physical_name="mart_4_polling_access_voter_exp.parquet",
        tags=("mart", "mart4", "polling-places", "spae", "ces", "wait-times"),
        column_constraints=_county_mart_constraints(
            nonneg_cols=(
                "eavs_turnout_tot",
                "eavs_turnout_ed",
                "eavs_turnout_ev",
                "eavs_turnout_mail",
                "eavs_regist_actv",
                "eavs_dropbox_tot",
                "eavs_mail_ret_dropbox_tot",
                "eavs_pworker_tot",
                "eavs_pworker_new",
                "eavs_voters_per_pollworker",
                "publici_state_site_count",
                "publici_state_precinct_count",
                "registry_polling_site_count",
                "registry_dropbox_count",
                "registry_early_vote_site_count",
                "pdf_dropbox_site_count",
                "pdf_ev_site_count",
                "spae_county_unweighted_n",
                "ces_county_unweighted_n",
                "ghcn_ed_station_count",
                "ghcn_ed_prcp_mean_mm",
                "ghcn_ed_snow_mean_mm",
                "ghcn_ev_prcp_mean_daily_mm",
                "lodes_rac_total_jobs",
                "lodes_wac_total_jobs",
                "polling_wait_minutes_live_mean",
                "polling_wait_minutes_live_p90",
                "polling_wait_live_site_count",
                "mrp_wait_minutes_mean",
                "chen_2016_wait_min_ebayes",
                "chen_2016_wait_n",
                "tenex_ed_checkins_total",
                "nc_polling_site_count",
            ),
            unit_cols=("eavs_new_pollworker_share",),
            enums={
                "consolidation_shock_source": VALID_CONSOLIDATION_SHOCK_SOURCES,
                "polling_wait_telemetry_scale_type": VALID_TELEMETRY_MEASUREMENT_TYPES | {"mixed"},
            },
            extra={
                "ers_rucc_2023": {"minimum": 1, "maximum": 9},
                "ers_uic_2024": {"minimum": 1, "maximum": 12},
            },
            not_null_extra=(
                "eavs_pworker_statutory_floor_flag",
                "tenex_hourly_telemetry_available_flag",
                "has_chen_2016_wait_times",
            ),
        ),
        quality=(
            *_county_mart_base_quality("mart4"),
            _sql_zero_rule(
                "mart4-ers-rural-flag-consistency",
                '("ers_rucc_2023" IS NULL) <> ("ers_rural_flag" IS NULL) OR '
                '("ers_rucc_2023" IS NOT NULL AND ('
                '("ers_rucc_2023" >= 4 AND NOT "ers_rural_flag") OR '
                '("ers_rucc_2023" < 4 AND "ers_rural_flag"))) OR '
                '("Year" < 2020 AND ("ers_rucc_2023" IS NOT NULL OR '
                '"ers_uic_2024" IS NOT NULL OR "ers_rural_flag" IS NOT NULL))',
                "ers_rural_flag must match ers_rucc_2023 >= 4 and stay NULL before 2020.",
            ),
            _sql_zero_rule(
                "mart4-mrp-kill-gate",
                '(NOT COALESCE("mrp_kill_gate_passed", FALSE)) '
                'AND "mrp_wait_minutes_mean" IS NOT NULL',
                "mrp_wait_minutes_mean must remain NULL unless mrp_kill_gate_passed.",
            ),
            _sql_zero_rule(
                "mart4-chen-2016-scope-gate",
                f'("Year" <> 2016 OR "county_fips_2022" IN ({_CT_PR_SQL})) AND '
                '("chen_2016_wait_min_ebayes" IS NOT NULL '
                'OR "chen_2016_wait_racial_gap_ebayes" IS NOT NULL '
                'OR "chen_2016_wait_n" IS NOT NULL)',
                "Chen 2016 wait times must remain NULL outside Year=2016 or in CT PRs.",
            ),
            _sql_zero_rule(
                "mart4-has-chen-2016-cycle-gate",
                '"has_chen_2016_wait_times" IS NULL OR '
                '("has_chen_2016_wait_times" AND '
                f'("Year" <> 2016 OR "county_fips_2022" IN ({_CT_PR_SQL})))',
                "has_chen_2016_wait_times must be non-null and False outside Year=2016 or in "
                "CT PRs.",
            ),
            _sql_zero_rule(
                "mart4-voters-per-pollworker-positive",
                '"eavs_voters_per_pollworker" IS NOT NULL AND "eavs_voters_per_pollworker" <= 0.0',
                "eavs_voters_per_pollworker must remain strictly positive or NULL.",
            ),
            _sql_zero_rule(
                "mart4-voters-per-pollworker-in-person-regime",
                '"eavs_voters_per_pollworker" IS NOT NULL AND ('
                f"{_mart4_pollworker_errata_sy_sql()} OR "
                '("eavs_turnout_tot" IS NOT NULL AND "eavs_turnout_tot" > 0 AND '
                '(COALESCE("eavs_turnout_ed", 0.0) + COALESCE("eavs_turnout_ev", 0.0)) '
                '/ "eavs_turnout_tot" < 0.02))',
                "eavs_voters_per_pollworker must remain NULL on statewide pollplace-turnout swap "
                "errata (2012 TX) and when in-person turnout is < 2% of total turnout.",
            ),
            _sql_zero_rule(
                "mart4-tenex-cycle-gate",
                '"Year" NOT IN (2024, 2026) AND ("tenex_hourly_telemetry_available_flag" '
                'OR "tenex_ed_checkins_total" IS NOT NULL)',
                "Tenex ElectionLink telemetry is gated strictly to 2024 and 2026 cycles.",
            ),
            _sql_zero_rule(
                "mart4-ces-county-min-n",
                '"ces_county_unweighted_n" IS NOT NULL AND "ces_county_unweighted_n" < 10 AND ('
                '"ces_county_vv_turnout_rate" IS NOT NULL OR '
                '"ces_county_self_turnout_rate" IS NOT NULL)',
                "County CES turnout rates must remain NULL when ces_county_unweighted_n < 10.",
            ),
            _sql_zero_rule(
                "mart4-noncontinuous-telemetry-no-continuous-minutes",
                f'"polling_wait_telemetry_scale_type" IN ({_NONCONT_TELEMETRY_SQL}) AND '
                '("polling_wait_minutes_live_mean" IS NOT NULL OR '
                '"polling_wait_minutes_live_p90" IS NOT NULL)',
                "Non-continuous wait telemetry must not populate continuous live-minute stats.",
            ),
            _sql_zero_rule(
                "mart4-snapshot-vintage-gates",
                '("Year" < 2020 AND ("lodes_rac_total_jobs" IS NOT NULL OR '
                '"lodes_wac_total_jobs" IS NOT NULL OR "lodes_od_year" IS NOT NULL)) OR '
                '("Year" < 2024 AND ("registry_polling_site_count" IS NOT NULL OR '
                '"registry_dropbox_count" IS NOT NULL OR '
                '"registry_early_vote_site_count" IS NOT NULL)) OR '
                '("Year" > 2020 AND "consolidation_shock_source" = \'publici_2012_2020\')',
                "LODES 8 covariates require Year >= 2020, 2024 polling registry requires "
                "Year >= 2024, and publici_2012_2020 shocks must stay NULL on Year > 2020.",
            ),
            _sql_zero_rule(
                "mart4-spae-county-min-n",
                '"spae_county_unweighted_n" IS NOT NULL AND "spae_county_unweighted_n" < 10 AND ('
                '"spae_county_wait_mean_minutes" IS NOT NULL OR '
                '"spae_county_wait_over_30m_share" IS NOT NULL OR '
                '"spae_county_polling_difficult_share" IS NOT NULL OR '
                '"spae_county_equipment_problem_rate" IS NOT NULL)',
                "County SPAE point estimates must be NULL when spae_county_unweighted_n < 10.",
            ),
            _sql_zero_rule(
                "mart4-vt-shift-quarantined",
                f"({_vt_shift_sql()}) AND ("
                '"eavs_turnout_tot" IS NOT NULL OR '
                '"eavs_regist_actv" IS NOT NULL OR '
                '"eavs_pworker_tot" IS NOT NULL OR '
                '"eavs_voters_per_pollworker" IS NOT NULL OR '
                "(\"consolidation_shock_source\" IN ('eavs_2020_2024', 'both') AND ("
                '"site_load_spike_pct" IS NOT NULL OR '
                '"consolidation_load_spike_gt100pct" IS NOT NULL)))',
                "VT_S_TOWN_FIPS_SHIFT cycles (2014/2016/2020/2024 VT) must quarantine "
                "county-prefix EAVS polling counts, pollworker ratios, and EAVS-sourced "
                "consolidation shocks to NULL in mart_4.",
            ),
            _sql_zero_rule(
                "mart4-pworker-statutory-floor-masked",
                '"eavs_pworker_statutory_floor_flag" IS NULL OR '
                '("eavs_pworker_statutory_floor_flag" AND ('
                '"eavs_voters_per_pollworker" IS NOT NULL OR '
                'NOT COALESCE("has_upstream_errata_flag", FALSE)))',
                "eavs_pworker_statutory_floor_flag must be non-null; when True, "
                "eavs_voters_per_pollworker must be NULL and has_upstream_errata_flag True.",
            ),
            _sql_zero_rule(
                "mart4-registry-partial-feed-consistency",
                '("Year" < 2024 AND ("registry_is_partial_county_feed" IS NOT NULL OR '
                '"registry_covered_jurisdiction_name" IS NOT NULL)) OR '
                '("registry_polling_site_count" IS NULL AND ('
                '"registry_is_partial_county_feed" IS NOT NULL OR '
                '"registry_covered_jurisdiction_name" IS NOT NULL)) OR '
                '("registry_polling_site_count" IS NOT NULL AND '
                '"registry_is_partial_county_feed" IS NULL) OR '
                '(COALESCE("registry_is_partial_county_feed", FALSE) AND '
                '"registry_covered_jurisdiction_name" IS NULL) OR '
                '(NOT COALESCE("registry_is_partial_county_feed", FALSE) AND '
                '"registry_covered_jurisdiction_name" IS NOT NULL)',
                "registry_is_partial_county_feed must populate iff registry_polling_site_count "
                "populates (Year >= 2024), and registry_covered_jurisdiction_name must populate "
                "iff registry_is_partial_county_feed is True.",
            ),
        ),
    ),
    "mart_5_tech_audits_certification": DatasetSpec(
        dataset_id="mart_5_tech_audits_certification",
        table_name="mart_5_tech_audits_certification",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_RATES_REL, _DIM_STATE_REL, _STATE_YEAR_MART_REL),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
        },
        caveats=(
            "Verified Voting paperless DRE counts distinguish standalone vs. hybrid equipment "
            "deployments; EAC VVSG/VSTL counts reflect national federal certification registries.",
            "EAVS equipment and poll-worker ratios (eavs_in_person_voters_per_pollworker, "
            "eavs_new_pollworker_share, eavs_paperless_dre_voter_share, eavs_epb_voter_share, "
            "eavs_pworker_recruit_*) are 80% matched-coverage state-cycle ratios computed in "
            "memory from Core EAVS timeseries + timeseries_sentinels (2020+; new_pollworker_share "
            "2022+; epb_voter_share 2024+). eavs_epb_jurisdictions is NULL before 2024 and "
            "eavs_paperless_dre_jurisdictions is NULL before 2008 where those EAVS items were "
            "not collected. Statutory 4x Election-Day precinct pollworker floors (e.g. MA "
            "2022/2024, flagged via eavs_pworker_statutory_floor_flag=True) mask "
            "eavs_in_person_voters_per_pollworker to NULL while keeping raw eavs_pworker_tot "
            "intact.",
            "eac_vvsg_2_0_systems_total = 0 across 2004-2024 is historically accurate: the first "
            "EAC VVSG 2.0 voting system certifications occurred in July 2025.",
        ),
        description=(
            "Mart 5: State-year voting technology, Verified Voting equipment & audit laws, EAC "
            "VVSG/VSTL certification counts, Federal Register notices, and state RLA/audit logs."
        ),
        physical_name="mart_5_tech_audits_certification.parquet",
        tags=("mart", "mart5", "voting-tech", "audits", "rla"),
        column_constraints=_build_mart_constraints(
            base={
                "Year": {"minimum": 2004},
                "State_Abbr": _STATE_ABBR_CONSTRAINT,
                "eavs_jurisdiction_count": {"minimum": 1},
            },
            nonneg_cols=(
                "eavs_turnout_tot",
                "eavs_in_person_turnout",
                "eavs_pworker_tot",
                "eavs_pworker_new",
                "eavs_in_person_voters_per_pollworker",
                "eavs_new_pollworker_share",
                "eavs_paperless_dre_jurisdictions",
                "eavs_paperless_dre_voter_share",
                "eavs_epb_jurisdictions",
                "eavs_epb_voter_share",
                "vv_jurisdiction_count",
                "vv_paperless_dre_count",
                "vv_standalone_paperless_dre_count",
                "vv_hybrid_paperless_dre_count",
                "vv_all_mail_count",
                "eac_certified_systems_total",
                "eac_vvsg_2_0_systems_total",
                "eac_accredited_vstls_total",
                "eac_state_vstls_count",
                "fedreg_eac_notice_count",
                "state_rla_contests_audited",
                "state_rla_batches_or_precincts_audited",
                "state_rla_total_abs_variance",
            ),
            enums={"state_rla_source": _STATE_RLA_SOURCES},
            not_null_cols=(
                "Year",
                "State_Abbr",
                "eavs_jurisdiction_count",
                "eavs_pworker_statutory_floor_flag",
                "has_state_rla_audit_data",
                "has_state_rates",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "mart5-year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "Mart 5 Year must be a non-null even EAVS cycle.",
            ),
            _sql_zero_rule(
                "mart5-has-state-rates-cycle-gate",
                '"has_state_rates" IS NULL OR ("has_state_rates" AND "Year" < 2020)',
                "has_state_rates must be non-null and False for Year < 2020 cycles.",
            ),
            _sql_zero_rule(
                "mart5-eavs-dre-epb-le-jurisdictions",
                '"eavs_paperless_dre_jurisdictions" > "eavs_jurisdiction_count" '
                'OR "eavs_epb_jurisdictions" > "eavs_jurisdiction_count"',
                "EAVS DRE and EPB jurisdiction counts cannot exceed eavs_jurisdiction_count.",
            ),
            _sql_zero_rule(
                "mart5-vv-dre-bounds",
                '("vv_jurisdiction_count" IS NOT NULL OR "vv_paperless_dre_count" IS NOT NULL '
                'OR "vv_standalone_paperless_dre_count" IS NOT NULL '
                'OR "vv_hybrid_paperless_dre_count" IS NOT NULL '
                'OR "vv_all_mail_count" IS NOT NULL) AND ('
                '"vv_jurisdiction_count" IS NULL OR '
                '"vv_paperless_dre_count" IS NULL OR '
                '"vv_standalone_paperless_dre_count" IS NULL OR '
                '"vv_hybrid_paperless_dre_count" IS NULL OR '
                '"vv_all_mail_count" IS NULL OR '
                '"vv_paperless_dre_count" > "vv_jurisdiction_count" OR '
                '"vv_standalone_paperless_dre_count" > "vv_paperless_dre_count" OR '
                '"vv_hybrid_paperless_dre_count" > "vv_paperless_dre_count" OR '
                '"vv_paperless_dre_count" > '
                '("vv_standalone_paperless_dre_count" + "vv_hybrid_paperless_dre_count") OR '
                '"vv_all_mail_count" > "vv_jurisdiction_count")',
                "Verified Voting paperless DRE union and all-mail counts must respect bounds.",
            ),
            _sql_zero_rule(
                "mart5-rla-flag-consistency",
                '"has_state_rla_audit_data" IS NULL OR '
                '("has_state_rla_audit_data" AND "state_rla_source" IS NULL) OR '
                '(NOT "has_state_rla_audit_data" AND "state_rla_source" IS NOT NULL)',
                "has_state_rla_audit_data must be true iff state_rla_source is populated.",
            ),
            _sql_zero_rule(
                "mart5-vvsg-2-0-post-2021-only",
                '"Year" < 2022 AND "eac_vvsg_2_0_systems_total" > 0',
                "VVSG 2.0 was adopted in 2021; eac_vvsg_2_0_systems_total must be 0 or NULL "
                "before 2022.",
            ),
            _sql_zero_rule(
                "mart5-dre-epb-cycle-null-gate",
                '("Year" < 2024 AND "eavs_epb_jurisdictions" IS NOT NULL) OR '
                '("Year" < 2008 AND "eavs_paperless_dre_jurisdictions" IS NOT NULL)',
                "eavs_epb_jurisdictions must be NULL before 2024 and "
                "eavs_paperless_dre_jurisdictions must be NULL before 2008.",
            ),
            _sql_zero_rule(
                "mart5-pworker-floor-masks-vpp",
                '"eavs_pworker_statutory_floor_flag" IS NULL OR '
                '("eavs_pworker_statutory_floor_flag" AND '
                '"eavs_in_person_voters_per_pollworker" IS NOT NULL)',
                "eavs_pworker_statutory_floor_flag must be non-null; when True, "
                "eavs_in_person_voters_per_pollworker must be masked to NULL.",
            ),
        ),
    ),
    "mart_6_governance_finance_shocks": DatasetSpec(
        dataset_id="mart_6_governance_finance_shocks",
        table_name="mart_6_governance_finance_shocks",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _DIM_COUNTY_2022_REL,
            _DIM_COUNTY_2020_REL,
            _DIM_STATE_REL,
            _STATE_YEAR_MART_REL,
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "eavs_mail_rej_tot": "mail-rejection-count",
            "election_spend_operating_usd": "election-spend-operating-usd",
            "election_spend_capital_usd": "election-spend-capital-usd",
            "vendor_contract_usd": "vendor-cash-disbursement-usd",
        },
        caveats=(
            FINANCE_COA_HARMONIZATION_NOTE,
            "OpenFEMA tribal non-county declarations (fips_county_code=000) are strictly excluded "
            "from county disaster indicators and tracked via fema_state_has_tribal_decl. "
            "OpenFEMA filters on incident_begin_date (so pre-election 2024 storms with "
            "post-election declaration_date lags up to Mar 2025 are included); Tier-C bulk "
            "OpenFEMA covers 2004-2024 with 0 NULLs on covered cycles, whereas offline Tier-A "
            "covers 2024 only (2004-2022 remain NULL).",
            "OpenFEMA and NOAA county shocks join via county_fips_2020 without false owl:sameAs.",
            "EVIC LEO survey metrics (evic_natl_tier_*) are national jurisdiction-size-tier "
            "survey benchmarks matched by (Year, evic_jurisdiction_size_tier), not county counts.",
            "ALARM 50-state CD2020 simulation benchmarks (alarm_cd2020_*) are static 2020 "
            "redistricting cross-sectional state context repeated across election years.",
            "CO TRACER and NY Socrata campaign finance summaries (state_cf_*) are state-level "
            "contextual measures; CO TRACER reflects filing-year contribution totals, and "
            "state_cf_small_txn_* counts individual <=$200 transactions rather than deduplicated "
            "unique donors.",
            "Unified county_election_budgets_harmonized plus optional mi_wa_va_county_rollup "
            "selects preferred election_only rows first (restricting MI strictly to "
            "coa_authority_tier=county_plus_muni_twp_total and never double-counting "
            "county_gov_only, while preserving VA boe_unreported_or_bundled and WA "
            "non_filer_audit_missing exclusions), with solo-source general_admin_proxy fallback "
            "for uncovered CT/WI keys kept attached with is_admissible_county_budget=False, "
            "is_headline_comparable=False, and operating/capital/share/per-voter NULL so "
            "WHERE is_admissible_county_budget strictly selects election-only county budgets. "
            "election_spend_per_reg_voter_usd is masked to NULL whenever "
            "is_headline_comparable=False or dropped_muni_voter_share > 0.05. "
            "alfin_has_county_gov and alfin_unit_scope distinguish county_gov_only denominators "
            "from all_local_units_combined denominators (e.g., MA counties without county "
            "governments, CT, RI); election_share_of_county_budget uses county-government total "
            "direct expenditure (alfin_total_direct_exp_usd, NEVER Code 89) and remains NULL for "
            "MI county_plus_muni_twp_total, general_admin_proxy rows, and all_local_units_combined "
            "x county_gov_only scope mismatches.",
            "Unified election_vendor_checkbooks (15 portals) separates county cash disbursements "
            "(vendor_contract_usd), contract ceilings (vendor_ceiling_award_usd), and Chicago BoEC "
            "1714000000 (chicago_boec_vendor_cash_usd) while excluding statewide CT/NJ/DE rows "
            "with NULL county_fips_2022 and multi-county NYC 3651000. liberty_vote_rebrand_flag "
            "is strictly gated to Year >= 2025 so retroactive ERP vendor-master overwrites never "
            "flag pre-rebrand historical payments.",
            "IRS 990 election grants (irs990_election_grants_*) map each tax_year cleanly to one "
            "even election cycle (Year - 1, Year], resolve county FIPS county-name-first "
            "(overriding mailing/fiscal-agent ZIP mismatches and recovering NULL-ZIP counties), "
            "and strictly include verified local/county government election-office grantees only "
            "(excluding nongovernmental 501(c)/watchdog HQ grants, statewide agencies on capital "
            "counties, and 5-borough NYC BoE quarantined from Manhattan 36061; full nonprofit HQ "
            "grants remain in irs_990_election_grants_2021_2025.parquet). Year == 2020 IRS 990 "
            "CTCL government grants overlap with positive legacy ctcl_grant_amount_usd (> 0); "
            "never sum both columns together.",
            "ferrer_clerk_turnover aggregates clerk transitions across each 2-year inter-election "
            "window {Y-1, Y} mapped onto EAVS cycle Y using ((yr + 1) // 2) * 2 (capturing "
            "odd-year policy_year turnovers alongside even-year records via nullable any()). "
            "Ferrer et al. clerk-turnover observation ends after 2020; ferrer_clerk_turnover, "
            "ferrer_clerk_party, and ferrer_has_incumbent are strictly masked to NULL for "
            "Year > 2020.",
            "bpc_state_mean_salary is suppressed to NULL whenever bpc_state_job_posting_count < 3 "
            "(preserving bpc_state_job_posting_count for sample-size audits) to suppress n=1/2 "
            "salary noise.",
            "Raw EAVS counts (eavs_turnout_tot, eavs_regist_tot, eavs_mail_ret, eavs_mail_rej_tot) "
            "remain unmasked on has_upstream_errata_flag=True rows; consumers summing raw counts "
            "should filter WHERE NOT has_upstream_errata_flag.",
            "mohr_capital_total is signed USD and may be negative where counties booked "
            "prior-year capital credit adjustments (e.g., 2016|CA|06081 -$3,836). "
            "mohr_cost_per_ballot and mohr_cost_per_registered_voter use matched ratio-of-sums "
            "(SUM(exp) / SUM(matched_denom)) gated on >= 80% coverage vs EAVS turnout/registration "
            "(flagging partial counties via mohr_is_partial_county=True and nulling unit costs "
            "when partial; mohr_cost_per_ballot also masks registered EAVS turnout errata rows "
            "(2014 AL, 2006 NJ) and values <= 0 or > $500/ballot). "
            "mohr_reporting_jurisdiction_count counts non-null expenditure reporters only. "
            "is_headline_comparable governs Harmonized COA expenditure scope comparability "
            "(never EAVS turnout denominator validity). "
            "Raw Mohr NY elect_tot_expnd includes election_serv_charges_revenue ($377.96M across "
            "2004-2016; cross-check of 285 overlapping 2012-2016 rows vs ny_osc_st3 shows it "
            "behaves as a misshifted NY OSC A1450 operating expenditure header, matching A1450 "
            "within $1 on 269/285 rows, NOT offsetting revenue, so it is retained rather than "
            "subtracted). FL/NE/NV exhibit raw op+cap vs elect_tot_expnd divergence "
            "(NY 1,257/1,269, FL 311/311, NE 726/727, NV 73/73); mohr_operating_total and "
            "mohr_capital_total are masked to NULL whenever |op + cap - tot| > max($1, 0.01 * "
            "|tot|) (and NY op/cap stay NULL). is_headline_comparable is forced False "
            "when election_spend_total_usd < $500 or election_spend_per_reg_voter_usd < $0.25.",
            _COUNTY_GRAIN_CAVEAT,
        ),
        description=(
            "Mart 6: County-year harmonized COA election finance (Mohr/State Comptrollers/CA SCO/"
            "ALFIN Code 89/vendor contracts/CTCL/HAVA/CO TRACER/NY Socrata), local governance "
            "(Ferrer/LDE/BPC/Hall VBM/Voteview/EVIC/ALARM), and weather/disaster shocks."
        ),
        physical_name="mart_6_governance_finance_shocks.parquet",
        tags=("mart", "mart6", "finance", "coa-harmonization", "governance", "shocks"),
        column_constraints=_county_mart_constraints(
            nonneg_cols=(
                "eavs_turnout_tot",
                "eavs_regist_tot",
                "eavs_mail_ret",
                "eavs_mail_rej_tot",
                "mohr_reporting_jurisdiction_count",
                "hava_state_award_count",
                "fema_disaster_count",
                "noaa_storm_event_count",
                "noaa_election_day_event_count",
                "noaa_severe_storm_event_count",
                "state_cf_txn_count",
                "state_cf_small_txn_count_le200",
                "vendor_canonical_count",
                "irs990_election_grants_count",
                "alfin_total_direct_exp_usd",
            ),
            enums={
                "coa_scope_grade": VALID_COA_SCOPE_GRADES,
                "spend_basis": VALID_SPEND_BASES,
                "coa_authority_tier": VALID_AUTHORITY_COVERAGE_TIERS,
                "alfin_unit_scope": VALID_ALFIN_UNIT_SCOPES,
                "evic_jurisdiction_size_tier": _EVIC_SIZE_TIERS,
            },
            extra={
                "election_share_of_county_budget": {
                    "minimum": 0.0,
                    "exclusiveMaximum": 1.0,
                },
                "ers_rucc_2023": {"minimum": 1, "maximum": 9},
            },
        ),
        quality=(
            *_county_mart_base_quality("mart6"),
            _sql_zero_rule(
                "mart6-fema-dr-consistency",
                '("fema_disaster_count" IS NULL) <> ("fema_has_pre_election_dr" IS NULL) OR '
                '("fema_disaster_count" IS NOT NULL AND ('
                '("fema_disaster_count" > 0 AND NOT "fema_has_pre_election_dr") OR '
                '("fema_disaster_count" <= 0 AND "fema_has_pre_election_dr")))',
                "fema_has_pre_election_dr must match fema_disaster_count > 0 with null parity.",
            ),
            _sql_zero_rule(
                "mart6-ers-rural-flag-consistency",
                '("ers_rucc_2023" IS NULL) <> ("ers_rural_flag" IS NULL) OR '
                '("ers_rucc_2023" IS NOT NULL AND ('
                '("ers_rucc_2023" >= 4 AND NOT "ers_rural_flag") OR '
                '("ers_rucc_2023" < 4 AND "ers_rural_flag"))) OR '
                '("Year" < 2020 AND ("ers_rucc_2023" IS NOT NULL OR "ers_rural_flag" IS NOT NULL))',
                "ers_rural_flag must match ers_rucc_2023 >= 4 and stay NULL before 2020.",
            ),
            _sql_zero_rule(
                "mart6-mi-muni-budget-share-null",
                "\"coa_authority_tier\" = 'county_plus_muni_twp_total' "
                'AND "election_share_of_county_budget" IS NOT NULL',
                "MI county+muni/twp rows must leave election_share_of_county_budget NULL.",
            ),
            _sql_zero_rule(
                "mart6-liberty-vote-temporal-gate",
                '"Year" < 2025 AND "liberty_vote_rebrand_flag"',
                "liberty_vote_rebrand_flag must not be True (False or NULL) on Year < 2025.",
            ),
            _sql_zero_rule(
                "mart6-ctcl-grants-2020-only",
                '"Year" <> 2020 AND ("ctcl_grant_amount_usd" IS NOT NULL OR '
                '"ctcl_received_grant" IS NOT NULL)',
                "CTCL 2020 COVID grant amounts and receipt flags must populate strictly on "
                "Year=2020.",
            ),
            _sql_zero_rule(
                "mart6-hall-vbm-scope-honesty",
                '("State_Abbr" <> \'CA\' AND ("hall_vbm_adopted_flag" IS NOT NULL OR '
                '"hall_vca_first_year" IS NOT NULL)) OR '
                '("hall_vca_first_year" IS NOT NULL AND ('
                '"hall_vbm_adopted_flag" IS NULL OR '
                '("Year" >= "hall_vca_first_year" AND NOT "hall_vbm_adopted_flag") OR '
                '("Year" < "hall_vca_first_year" AND "hall_vbm_adopted_flag")))',
                "Hall CA Voter's Choice Act columns must stay NULL outside CA and agree with "
                "Year >= hall_vca_first_year when populated.",
            ),
            _sql_zero_rule(
                "mart6-budget-share-requires-complete-alfin",
                '"election_share_of_county_budget" IS NOT NULL AND ('
                '"alfin_code89_general_gov_usd" IS NULL OR '
                '"alfin_code89_general_gov_usd" <= 0 OR '
                '"alfin_total_direct_exp_usd" IS NULL OR '
                '"alfin_total_direct_exp_usd" <= 0)',
                "election_share_of_county_budget requires complete positive ALFIN Code 89 and "
                "total direct expenditure denominators.",
            ),
            _sql_zero_rule(
                "mart6-alarm-cd2020-vintage-gate",
                '"Year" < 2020 AND ("alarm_cd2020_n_districts" IS NOT NULL OR '
                '"alarm_cd2020_enacted_e_dem" IS NOT NULL)',
                "ALARM 2020 enacted-map benchmarks must stay NULL before Year=2020.",
            ),
            _sql_zero_rule(
                "mart6-bpc-min-postings",
                '"bpc_state_job_posting_count" IS NOT NULL AND '
                '"bpc_state_job_posting_count" < 3 AND '
                '"bpc_state_mean_salary" IS NOT NULL',
                "bpc_state_mean_salary must remain NULL when bpc_state_job_posting_count < 3.",
            ),
            _sql_zero_rule(
                "mart6-ferrer-post2020-null",
                '"Year" > 2020 AND ('
                '"ferrer_clerk_turnover" IS NOT NULL OR '
                '"ferrer_clerk_party" IS NOT NULL OR '
                '"ferrer_has_incumbent" IS NOT NULL)',
                "Ferrer et al. observation ends after 2020; all ferrer_* columns must be NULL "
                "for Year > 2020.",
            ),
            _sql_zero_rule(
                "mart6-mohr-juris-count-matches-exp",
                '("mohr_total_expenditure" IS NULL) <> '
                '("mohr_reporting_jurisdiction_count" IS NULL) OR '
                'COALESCE("mohr_reporting_jurisdiction_count" < 1, FALSE)',
                "mohr_reporting_jurisdiction_count must be >= 1 iff mohr_total_expenditure is "
                "populated.",
            ),
            _sql_zero_rule(
                "mart6-alfin-survey-kind-requires-dollars",
                '"alfin_survey_kind" IS NOT NULL AND '
                '"alfin_code89_general_gov_usd" IS NULL AND '
                '"alfin_total_direct_exp_usd" IS NULL',
                "alfin_survey_kind must stay NULL whenever both ALFIN dollar columns are NULL.",
            ),
            _sql_zero_rule(
                "mart6-vt-shift-quarantined",
                f"({_vt_shift_sql()}) AND ("
                '"eavs_turnout_tot" IS NOT NULL OR '
                '"eavs_regist_tot" IS NOT NULL OR '
                '"eavs_mail_ret" IS NOT NULL OR '
                '"eavs_mail_rej_tot" IS NOT NULL)',
                "VT_S_TOWN_FIPS_SHIFT cycles (2014/2016/2020/2024 VT) must quarantine "
                "county-prefix EAVS counts to NULL in mart_6.",
            ),
            _sql_zero_rule(
                "mart6-alfin-unit-scope-requires-dollars",
                '"alfin_unit_scope" IS NOT NULL AND '
                '"alfin_code89_general_gov_usd" IS NULL AND '
                '"alfin_total_direct_exp_usd" IS NULL',
                "alfin_unit_scope must stay NULL whenever both ALFIN dollar columns are NULL.",
            ),
            _sql_zero_rule(
                "mart6-alfin-has-county-gov-requires-dollars",
                '"alfin_has_county_gov" IS NOT NULL AND '
                '"alfin_code89_general_gov_usd" IS NULL AND '
                '"alfin_total_direct_exp_usd" IS NULL',
                "alfin_has_county_gov must stay NULL whenever both ALFIN dollar columns are NULL.",
            ),
            _sql_zero_rule(
                "mart6-alfin-scope-mismatch-share-null",
                '"election_share_of_county_budget" IS NOT NULL AND ('
                "(\"alfin_unit_scope\" = 'all_local_units_combined' AND "
                "\"coa_authority_tier\" = 'county_gov_only') OR "
                "\"coa_scope_grade\" = 'general_admin_proxy')",
                "election_share_of_county_budget must remain NULL when ALFIN all-local-units "
                "totals mismatch county_gov_only spend or coa_scope_grade is general_admin_proxy.",
            ),
        ),
    ),
    "mart_7_equity_disability_tribal_litigation": DatasetSpec(
        dataset_id="mart_7_equity_disability_tribal_litigation",
        table_name="mart_7_equity_disability_tribal_litigation",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _DIM_COUNTY_2022_REL,
            _DIM_COUNTY_2020_REL,
            _DIM_STATE_REL,
            _STATE_YEAR_MART_REL,
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "eavs_mail_rej_tot": "mail-rejection-count",
            "tribal_total_cvap_est": "cvap-adult-citizen",
            "race_schema_vintage": "race-schema-vintage",
        },
        caveats=(
            ECOLOGICAL_FALLACY_KURIWAKI_MCCARTAN_NOTE,
            CPS_HUR_ACHEN_RAKING_NOTE,
            "State-year litigation and felony disenfranchisement fields "
            "(state_vra_*, state_courtlistener_*, state_felony_disenfranchised_*) repeat "
            "state-cycle values across every county in that state-year for policy/equity context "
            "and MUST NEVER be summed across counties.",
            "Urban Institute CCD/SAIPE education metrics (urban_ed_*) are static latest-vintage "
            "cross-sectional county covariates repeated across election years; 13 counties "
            "(including Benton WA 53005 and CT Planning Regions absent from legacy-county Urban "
            "CCD/SAIPE extracts) are left NULL upstream.",
            "Exact alias & guard notes: acs_b18101_adult_disability_rate equals "
            "acs_s1810_adult_disability_share identically when both ACS tables share the same "
            "adult disability definition; is_self_reported_race_state covers statutory "
            "self-reported voter-registration race states (AL, FL, LA, NC, SC), while actual "
            "attached svra_source currently covers AL 2020/2024 (al_race_pdf) only (FL/LA/SC "
            "have no attached SVRA file, and post-2024 NC voter-roll snapshots are excluded from "
            "2024). ecological_fallacy_guard_flag is True whenever no cycle-matched statutory "
            "SVRA anchor is attached. Vintage/look-ahead note: county_cvap_5yr_vintage attaches "
            "the closest 5-year ACS window within CVAP_VINTAGE_GAP_WARN_YEARS (e.g., 2020-2024 "
            "attached to Year=2022 introduces look-ahead into 2023-2024), "
            "tribal_total_cvap_est / aian_cvap_share / aiannh_tract_cvap_share (2020-2024 CVAP "
            "Special Tabulation) follow the same Year >= 2022 gate so Year=2020 remains NULL "
            "(preserving TIGER/Line 2020+ has_aiannh_overlap and aiannh_land_area_share), and "
            "svi_vintage_year (2022) repeats across Year >= 2020.",
            "Raw EAVS counts remain unmasked on has_upstream_errata_flag=True rows; consumers "
            "summing raw counts should filter WHERE NOT has_upstream_errata_flag. VRA Section 203 "
            "coverage exposes vra_sec203_scope (statewide, county, mcd_subset, none), "
            "vra_sec203_covered_mcd_count, and vra_sec203_covered_vap_share (using EAVS "
            "regist_tot shares as a proxy on MCD-grain CT/MA/RI/WI counties with Census 2020 "
            "block-VAP allocation for multi-county WI municipalities such as City of Milwaukee "
            "and City of Abbotsford, 1.0 on statewide/county determinations, 0.0 when uncovered, "
            "and NULL on county-grain MI partial_county_mcd rollups).",
            _COUNTY_GRAIN_CAVEAT,
        ),
        description=(
            "Mart 7: County-year voting equity, self-reported race/SVRA anchors, disability "
            "(ACS B18101/S1810 & Hur-Achen raked CPS), tribal AIANNH/CVAP, PDB, BLS, Urban "
            "Education CCD/SAIPE, Sentencing Project state racial equity, and VRA/CL litigation."
        ),
        physical_name="mart_7_equity_disability_tribal_litigation.parquet",
        tags=("mart", "mart7", "equity", "disability", "tribal", "litigation"),
        column_constraints=_county_mart_constraints(
            nonneg_cols=(
                "eavs_turnout_tot",
                "eavs_regist_tot",
                "eavs_regist_actv",
                "eavs_mail_rej_tot",
                "eavs_prov_rej",
                "eavs_remov_tot",
                "tribal_total_cvap_est",
                "bls_labor_force_count",
                "state_vra_case_count",
                "state_vra_plaintiff_success_count",
                "state_vra_violation_found_count",
                "state_courtlistener_opinion_count",
                "state_courtlistener_published_opinion_count",
                "urban_ed_n_leas",
                "urban_ed_number_of_schools",
                "urban_ed_ccd_total_enrollment",
                "state_felony_disenfranchised_black",
                "state_felony_disenfranchised_latino",
                "vra_sec203_language_count",
                "vra_sec203_covered_mcd_count",
                "county_cvap_5yr_est",
                "county_cvap_5yr_moe",
            ),
            unit_cols=("vra_sec203_covered_vap_share",),
            enums={"vra_sec203_scope": VALID_VRA_SEC203_SCOPES},
            extra={
                "vra_sec203_determination_year": {"minimum": 1975},
            },
            not_null_extra=(
                "is_self_reported_race_state",
                "ecological_fallacy_guard_flag",
            ),
        ),
        quality=(
            *_county_mart_base_quality("mart7"),
            _sql_zero_rule(
                "mart7-vra-sec203-consistency",
                '("vra_sec203_covered" IS NULL) <> ("vra_sec203_language_count" IS NULL) OR '
                '("vra_sec203_covered" IS NULL) <> ("vra_sec203_determination_year" IS NULL) OR '
                '("vra_sec203_covered" IS NOT NULL AND ('
                '("vra_sec203_covered" AND "vra_sec203_language_count" <= 0) OR '
                '(NOT "vra_sec203_covered" AND "vra_sec203_language_count" <> 0)))',
                "vra_sec203_covered must agree with vra_sec203_language_count and "
                "vra_sec203_determination_year.",
            ),
            _sql_zero_rule(
                "mart7-vra-sec203-scope-consistency",
                '("vra_sec203_covered" IS NULL) <> ("vra_sec203_scope" IS NULL) OR '
                '("vra_sec203_covered" IS NULL) <> ("vra_sec203_covered_mcd_count" IS NULL) OR '
                '("vra_sec203_covered" IS NULL AND "vra_sec203_covered_vap_share" IS NOT NULL) OR '
                '("vra_sec203_covered" IS NOT NULL AND ('
                '(NOT "vra_sec203_covered" AND ("vra_sec203_scope" <> \'none\' OR '
                '"vra_sec203_covered_mcd_count" <> 0 OR '
                '"vra_sec203_covered_vap_share" IS NULL OR '
                'ABS("vra_sec203_covered_vap_share") > 1e-9)) OR '
                '("vra_sec203_covered" AND "vra_sec203_scope" = \'none\') OR '
                "(\"vra_sec203_scope\" IN ('statewide', 'county') AND ("
                '"vra_sec203_covered_mcd_count" <> 0 OR '
                '"vra_sec203_covered_vap_share" IS NULL OR '
                'ABS("vra_sec203_covered_vap_share" - 1.0) > 1e-9)) OR '
                "(\"vra_sec203_scope\" = 'mcd_subset' AND "
                '"vra_sec203_covered_mcd_count" <= 0)))',
                "vra_sec203_scope, vra_sec203_covered_mcd_count, and "
                "vra_sec203_covered_vap_share must agree with vra_sec203_covered (allowing NULL "
                "share on county-grain MI partial_county_mcd rollups).",
            ),
            _sql_zero_rule(
                "mart7-county-cvap-high-moe-consistency",
                '("county_cvap_5yr_est" IS NULL AND ('
                '"county_cvap_5yr_moe" IS NOT NULL OR "county_cvap_high_moe_flag" IS NOT NULL)) OR '
                '("county_cvap_5yr_est" IS NOT NULL AND "county_cvap_high_moe_flag" IS NULL) OR '
                '("county_cvap_5yr_est" IS NOT NULL AND "county_cvap_5yr_est" > 0 AND '
                '"county_cvap_5yr_moe" IS NOT NULL AND ('
                '("county_cvap_5yr_moe" / NULLIF("county_cvap_5yr_est", 0) > 0.20 AND '
                'NOT "county_cvap_high_moe_flag") OR '
                '("county_cvap_5yr_moe" / NULLIF("county_cvap_5yr_est", 0) <= 0.20 AND '
                '"county_cvap_high_moe_flag"))) OR '
                '(("county_cvap_5yr_est" = 0 OR "county_cvap_5yr_moe" IS NULL) AND '
                '"county_cvap_high_moe_flag")',
                "county_cvap_high_moe_flag must match county_cvap_5yr_moe / "
                "county_cvap_5yr_est > 0.20 with null parity on county_cvap_5yr_est.",
            ),
            _sql_zero_rule(
                "mart7-ecological-fallacy-guard",
                '"is_self_reported_race_state" IS NULL OR '
                '"ecological_fallacy_guard_flag" IS NULL OR '
                f'("State_Abbr" IN ({_SELF_REPORTED_RACE_SQL}) AND '
                'NOT "is_self_reported_race_state") OR '
                f'("State_Abbr" NOT IN ({_SELF_REPORTED_RACE_SQL}) AND '
                '"is_self_reported_race_state") OR '
                '("svra_black_share" IS NOT NULL AND "ecological_fallacy_guard_flag") OR '
                '("svra_black_share" IS NULL AND NOT "ecological_fallacy_guard_flag")',
                "is_self_reported_race_state reflects statutory state scope while "
                "ecological_fallacy_guard_flag is False iff actual SVRA data is attached.",
            ),
            _sql_zero_rule(
                "mart7-cps-raked-flag-null-honest",
                '(("cps_raked_turnout_rate" IS NOT NULL OR '
                '"cps_raked_disability_turnout_rate" IS NOT NULL) AND '
                'NOT COALESCE("cps_hur_achen_raked_flag", FALSE)) OR '
                '("cps_raked_turnout_rate" IS NULL AND '
                '"cps_raked_disability_turnout_rate" IS NULL AND '
                'COALESCE("cps_hur_achen_raked_flag", FALSE))',
                "cps_hur_achen_raked_flag must stay NULL or False when raked CPS rates are "
                "absent and True when raked CPS turnout rates are populated.",
            ),
            _sql_zero_rule(
                "mart7-modern-snapshot-vintage-gate",
                '"Year" < 2020 AND ("svi_rpl_themes" IS NOT NULL OR '
                '"svi_vintage_year" IS NOT NULL OR '
                '"acs_b18101_adult_disability_rate" IS NOT NULL OR '
                '"acs_s1810_adult_disability_share" IS NOT NULL OR '
                '"acs_mobility_rate_1yr" IS NOT NULL OR '
                '"pdb_self_response_rate_cen_2020" IS NOT NULL OR '
                '"urban_ed_n_leas" IS NOT NULL OR '
                '"has_aiannh_overlap" IS NOT NULL)',
                "Modern 2020+ cross-sectional equity snapshots (SVI/ACS/PDB/Urban/Tribal) "
                "must stay NULL before Year=2020.",
            ),
            _sql_zero_rule(
                "mart7-tribal-cvap-vintage-gate",
                '"Year" < 2022 AND ("tribal_total_cvap_est" IS NOT NULL OR '
                '"aian_cvap_share" IS NOT NULL OR '
                '"aiannh_tract_cvap_share" IS NOT NULL)',
                "2020-2024 Tribal CVAP estimates must remain NULL before Year=2022.",
            ),
            _sql_zero_rule(
                "mart7-vra-outcome-le-cases",
                '("state_vra_case_count" IS NOT NULL OR '
                '"state_vra_plaintiff_success_count" IS NOT NULL OR '
                '"state_vra_violation_found_count" IS NOT NULL) AND ('
                '"state_vra_case_count" IS NULL OR '
                '"state_vra_plaintiff_success_count" IS NULL OR '
                '"state_vra_violation_found_count" IS NULL OR '
                '"state_vra_plaintiff_success_count" > "state_vra_case_count" OR '
                '"state_vra_violation_found_count" > "state_vra_case_count")',
                "State VRA plaintiff-success and violation counts cannot exceed "
                "state_vra_case_count.",
            ),
            _sql_zero_rule(
                "mart7-vt-shift-quarantined",
                f"({_vt_shift_sql()}) AND ("
                '"eavs_turnout_tot" IS NOT NULL OR '
                '"eavs_regist_tot" IS NOT NULL OR '
                '"eavs_regist_actv" IS NOT NULL OR '
                '"eavs_mail_rej_tot" IS NOT NULL OR '
                '"eavs_prov_rej" IS NOT NULL OR '
                '"eavs_remov_tot" IS NOT NULL)',
                "VT_S_TOWN_FIPS_SHIFT cycles (2014/2016/2020/2024 VT) must quarantine "
                "county-prefix EAVS counts to NULL in mart_7.",
            ),
        ),
    ),
    "mart_8_cd_rollups_cvr_forensics": DatasetSpec(
        dataset_id="mart_8_cd_rollups_cvr_forensics",
        table_name="mart_8_cd_rollups_cvr_forensics",
        tier="C",
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "congress", "cd_geoid", "metric_name"),
        relationships=(
            _DIM_STATE_REL,
            *(
                RelationshipSpec(
                    from_columns=("cd_geoid",),
                    to_dataset=f"dim_cd_{congress}",
                    to_columns=(f"cd_geoid_{congress}",),
                    when_equals=("congress", congress),
                    description=f"The congressional district, for {congress}th Congress rows.",
                )
                for congress in (118, 119, 120)
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "congress": "congress-number",
            "State_Abbr": "state-abbr",
            "weight_basis": "weight-basis",
            "cvr_residual_vote_rate": "all-contest-cvr-residual-vote-rate",
            "precinct_spine_weight_basis": "weight-basis",
            "precinct_spine_race_taxonomy_vintage": "race-taxonomy-vintage",
        },
        caveats=(
            CONGRESSIONAL_MANSKI_BOUNDS_NOTE,
            PRECINCT_SPINE_BITEMPORAL_DAS_NOTE,
            "Manski bounds on split counties are conditional on VAP/population-proportional "
            "denominator allocation (D_{c,d} = w_{c,d} * D_c) across split counties; whenever any "
            "crosswalk county in a CD is unobserved, exact_share is penalized by missing VAP "
            "weight, requires_manski_bounds is forced True, and cd_metric_point_safe is masked. "
            "Rows in the intermediate band 0.50 <= exact_share < 1.0 carry neither "
            "requires_manski_bounds=True nor non-null cd_metric_point_safe when all crosswalk "
            "counties are observed (unobserved crosswalk counties force "
            "requires_manski_bounds=True even when exact_share >= 0.50); "
            "cd_metric_weighted_est is masked to NULL whenever cd_denom_weighted_est < 10.0.",
            "Scope: covers 436 state + DC congressional districts across CD118/CD119/CD120 (5 "
            "territory non-voting delegate districts are excluded); state-fallback rows emit "
            "congress = 0 with is_retrojected_boundary = False and is_active_congress_boundary = "
            "False. Populating precinct_spine_* columns requires staging a certified precinct-"
            "spine bundle (unified 2024 spine or Wave 6 + QA-certified Wave 7-B partitions).",
            "Open CVR forensics reflect available ballot-level disclosures (AK, Clark NV, NV "
            "statewide, NYC ED & RCV, Kuriwaki 2020 incl. at-large DE, GA, Dane WI, Minneapolis "
            "RCV routed directly to MN-05) and are not a nationally representative sample. "
            "cvr_observed_vap_share records observed crosswalk coverage in [0, 1]; "
            "cvr_residual_vote_rate is masked to NULL whenever cvr_observed_vap_share < 0.50 or "
            "cvr_ballot_contest_evaluations < 100 (preserving raw evaluations/residual counts), "
            "and pre-2026 CVRs never map to CD120+.",
            "cvr_ballot_contest_evaluations sums ballot-contest evaluations across available "
            "contests (not unique voter turnout) and is attached strictly on dedicated "
            "metric_name='cvr_forensics_only' rows for the single active Congress per cycle so "
            "summing across rows never double-counts. cvr_rcv_ballots_cast scopes strictly to "
            "multi-round RCV contests (is_rcv=True and rcv_rounds>1, or dedicated RCV exhaustion "
            "files) as the sole denominator for cvr_rcv_exhaustion_rate. In overlapping NYC "
            "borough-years, nyc_ed supplies general-election residual votes while nyc_rcv "
            "supplies only RCV exhaustion. clark_nv_cvr reflects an all_contests multi-contest "
            "disclosure including local/municipal races alongside federal contests.",
            "Dominion Democracy Suite 4-row 0/1 tabular CSV exports (GA and 15 NV Dominion "
            "counties) fold overvotes into residual_votes (ballots_cast - valid_ballots); "
            "residual_votes is exact, while undervotes vs. overvotes decomposition is not "
            "separable without raw CvrExport.json.",
            "Allocation weight provenance is tracked per row in weight_basis "
            "(precinct_block_vap_nlcd_2020 for direct precinct-block VAP, vcu_block_vap_2020 for "
            "direct sub-county VCU/town block-VAP in CT/MA/ME/NH/RI/WI, block_vap_2020 for "
            "Census 2020 exact block-VAP, pop_2020_geocorr for MCDC Geocorr 2022, "
            "arealand_2020_fallback for Census rel2020 land-area fallback, statewide_at_large for "
            "single-CD statewide reporters, direct_cd_city_scoped for Minneapolis -> MN-05). "
            "cd_aggregation_grain tracks the native aggregation grain (precinct, vcu_town, "
            "county, statewide_at_large, state_fallback), vcu_unit_count counts contributing "
            "sub-county VCUs on vcu_town rows, and das_small_area_risk_flag surfaces Census "
            "DAS small-area noise risk on sub-county VCU splits.",
            "Unified 51-state precinct_crosswalk_2024 (with embedded qa_status) and "
            "precinct_block_weights_2024 join strictly where qa_status == PASS (cross-checked "
            "against internal precinct_crosswalk_2024_qa when present, pairing 45 PASS states "
            "incl. 67/67 FL with Census RDO 2027 CD120 BEF for direct block-to-CD120 weights); "
            "WARN_DRIFT (IN/MI/NY/SD/UT) and GATED (AK) states are masked via "
            "precinct_spine_qa_status and never treated as certified block-exact PASS.",
        ),
        description=(
            "Mart 8: CD118/CD119/CD120 county-to-district rollups with exact block-VAP or "
            "Geocorr weights, bitemporal precinct-block spine diagnostics, sharp Manski "
            "[lower, upper] bounds, and Open CVR ballot forensics."
        ),
        physical_name="mart_8_cd_rollups_cvr_forensics.parquet",
        tags=(
            "mart",
            "mart8",
            "manski",
            "cd118",
            "cd119",
            "cd120",
            "block-vap",
            "precinct-spine",
            "cvr",
        ),
        column_constraints=_build_mart_constraints(
            base={
                "Year": {"minimum": 2000},
                "congress": {"minimum": 0},
                "cd_geoid": {
                    "minLength": 4,
                    "maxLength": 4,
                    "pattern": r"^[0-9]{2}(?:[0-9]{2}|ZZ)$",
                },
                "State_Abbr": _STATE_ABBR_CONSTRAINT,
            },
            nonneg_cols=(
                "n_counties_total",
                "n_unsplit_counties",
                "n_split_counties",
                "manski_bound_width",
                "cd_denom_weighted_est",
                "vcu_unit_count",
                "cvr_ballot_contest_evaluations",
                "cvr_undervotes",
                "cvr_overvotes",
                "cvr_residual_votes",
                "cvr_rcv_ballots_cast",
                "cvr_rcv_exhausted_ballots",
                "precinct_spine_canonical_count",
                "precinct_spine_geographic_votes",
                "precinct_spine_block_vap_2020",
            ),
            unit_cols=("exact_share", "cvr_observed_vap_share"),
            enums={
                "metric_name": _MART8_ALL_METRIC_NAMES,
                "aggregation_mode": _MART8_AGGREGATION_MODES,
                "weight_basis": _MART8_WEIGHT_BASES,
                "cd_aggregation_grain": _MART8_CD_AGGREGATION_GRAINS,
                "precinct_spine_join_level": _MART8_PRECINCT_SPINE_JOIN_LEVELS,
                "precinct_spine_weight_basis": _MART8_WEIGHT_BASES,
                "precinct_spine_qa_status": VALID_QA_STATUSES,
                "cvr_contest_scope": ("top_federal_only", "all_contests", "mixed"),
            },
            not_null_cols=(
                "Year",
                "congress",
                "cd_geoid",
                "State_Abbr",
                "metric_name",
                "aggregation_mode",
                "weight_basis",
                "cd_aggregation_grain",
                "has_split_counties",
                "requires_manski_bounds",
                "has_cvr_forensics",
                "is_retrojected_boundary",
                "is_active_congress_boundary",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "mart8-manski-county-count-conservation",
                '("n_counties_total" IS NOT NULL OR "n_unsplit_counties" IS NOT NULL '
                'OR "n_split_counties" IS NOT NULL) AND ('
                '"n_counties_total" IS NULL OR "n_unsplit_counties" IS NULL OR '
                '"n_split_counties" IS NULL OR '
                '"n_counties_total" IS DISTINCT FROM ("n_unsplit_counties" + "n_split_counties"))',
                "n_counties_total must equal n_unsplit_counties + n_split_counties.",
            ),
            _sql_zero_rule(
                "mart8-manski-bounds-ordering",
                '("cd_metric_lower" IS NOT NULL OR "cd_metric_weighted_est" IS NOT NULL '
                'OR "cd_metric_upper" IS NOT NULL) AND ('
                '"cd_metric_lower" IS NULL OR "cd_metric_upper" IS NULL OR '
                '("cd_metric_weighted_est" IS NULL AND '
                '("cd_denom_weighted_est" IS NULL OR "cd_denom_weighted_est" >= 10.0)) OR '
                '("cd_metric_weighted_est" IS NOT NULL AND ('
                '"cd_metric_lower" > "cd_metric_weighted_est" + 1e-12 OR '
                '"cd_metric_weighted_est" > "cd_metric_upper" + 1e-12)) OR '
                '"cd_metric_lower" > "cd_metric_upper" + 1e-12)',
                "Manski bounds must satisfy lower <= weighted_est <= upper (allowing NULL "
                "cd_metric_weighted_est when cd_denom_weighted_est < 10.0).",
            ),
            _sql_zero_rule(
                "mart8-congress-valid",
                '("aggregation_mode" = \'state_fallback\' AND "congress" <> 0) OR '
                '("aggregation_mode" <> \'state_fallback\' AND "congress" NOT IN (118, 119, 120))',
                "state_fallback rows must use congress=0 while CD rows must use 118, 119, or 120.",
            ),
            _sql_zero_rule(
                "mart8-manski-width-conservation",
                '"cd_metric_lower" IS NOT NULL AND "cd_metric_upper" IS NOT NULL AND ('
                '"manski_bound_width" IS NULL OR '
                'ABS("manski_bound_width" - ("cd_metric_upper" - "cd_metric_lower")) > 1e-9)',
                "manski_bound_width must equal cd_metric_upper - cd_metric_lower.",
            ),
            _sql_zero_rule(
                "mart8-point-safe-split-mask",
                '"has_split_counties" AND "cd_metric_point_safe" IS NOT NULL',
                "cd_metric_point_safe must remain NULL whenever has_split_counties is True.",
            ),
            _sql_zero_rule(
                "mart8-precinct-spine-qa-masking",
                "\"precinct_spine_qa_status\" IN ('WARN_DRIFT', 'GATED') AND ("
                '"precinct_spine_canonical_count" IS NOT NULL OR '
                '"precinct_spine_geographic_votes" IS NOT NULL OR '
                '"precinct_spine_nongeo_vote_share" IS NOT NULL OR '
                '"precinct_spine_block_vap_2020" IS NOT NULL OR '
                '"precinct_spine_das_small_area_share" IS NOT NULL)',
                "WARN_DRIFT and GATED precinct spines must mask numeric diagnostics to NULL.",
            ),
            _sql_zero_rule(
                "mart8-retrojected-boundary-consistency",
                '"is_retrojected_boundary" IS NULL OR '
                f'({_MART8_RETRO_SQL} AND NOT "is_retrojected_boundary") OR '
                f'(NOT {_MART8_RETRO_SQL} AND "is_retrojected_boundary")',
                "is_retrojected_boundary must reflect (congress, Year) enactment cutoffs.",
            ),
            _sql_zero_rule(
                "mart8-active-congress-boundary-consistency",
                '"is_active_congress_boundary" IS NULL OR '
                f'({_MART8_ACTIVE_SQL} AND NOT "is_active_congress_boundary") OR '
                f'(NOT {_MART8_ACTIVE_SQL} AND "is_active_congress_boundary")',
                "is_active_congress_boundary must reflect both start and end bounds of each "
                "Congress cycle.",
            ),
            _sql_zero_rule(
                "mart8-cvr-single-canonical-row",
                "(\"metric_name\" NOT IN ('cvr_forensics_only', 'cvr_state_summary') AND "
                '("has_cvr_forensics" OR "cvr_ballot_contest_evaluations" IS NOT NULL OR '
                '"cvr_residual_votes" IS NOT NULL)) OR '
                '("has_cvr_forensics" AND ("Year", "cd_geoid") IN ('
                'SELECT "Year", "cd_geoid" FROM ${object} WHERE "has_cvr_forensics" '
                'GROUP BY "Year", "cd_geoid" HAVING COUNT(*) > 1))',
                "CVR counts must attach strictly to one canonical cvr_forensics_only row per "
                "(Year, cd_geoid) with zero duplication across Manski metrics or Congresses.",
            ),
            _sql_zero_rule(
                "mart8-cvr-inseparable-under-over-null",
                '("cvr_undervotes" = 0 AND "cvr_overvotes" = 0 AND "cvr_residual_votes" > 0) OR '
                '(("cvr_undervotes" IS NULL) <> ("cvr_overvotes" IS NULL)) OR '
                '("cvr_undervotes" IS NOT NULL AND "cvr_overvotes" IS NOT NULL AND '
                '"cvr_residual_votes" IS NOT NULL AND '
                'ABS(("cvr_undervotes" + "cvr_overvotes") - "cvr_residual_votes") > 1e-4) OR '
                "(((';' || \"cvr_sources\" || ';') LIKE '%;ga_cvr;%' OR "
                "(';' || \"cvr_sources\" || ';') LIKE '%;clark_nv_cvr;%' OR "
                "(';' || \"cvr_sources\" || ';') LIKE '%;nyc_ed_cvr;%') AND "
                '"cvr_residual_votes" > 0 AND '
                '("cvr_undervotes" IS NOT NULL OR "cvr_overvotes" IS NOT NULL))',
                "Inseparable or partially null CVR residual votes must emit NULL for both "
                "undervotes and overvotes and never violate under + over == residual (> 1e-4).",
            ),
            _sql_zero_rule(
                "mart8-cvr-contest-scope-consistency",
                '("has_cvr_forensics" AND "cvr_contest_scope" IS NULL) OR '
                '(NOT "has_cvr_forensics" AND "cvr_contest_scope" IS NOT NULL)',
                "cvr_contest_scope must be populated iff has_cvr_forensics is True.",
            ),
            _sql_zero_rule(
                "mart8-cvr-pre2026-no-cd120",
                '"has_cvr_forensics" AND "Year" < 2026 AND "congress" >= 120',
                "Pre-2026 CVR forensics must never attach to enacted CD120+ maps.",
            ),
            _sql_zero_rule(
                "mart8-cvr-rate-coverage-gate",
                '"cvr_residual_vote_rate" IS NOT NULL AND ('
                '"cvr_observed_vap_share" IS NULL OR '
                '"cvr_observed_vap_share" < 0.50 - 1e-9 OR '
                '"cvr_ballot_contest_evaluations" IS NULL OR '
                '"cvr_ballot_contest_evaluations" < 100.0)',
                "cvr_residual_vote_rate must stay NULL when cvr_observed_vap_share < 0.50 or "
                "cvr_ballot_contest_evaluations < 100.",
            ),
            _sql_zero_rule(
                "mart8-vcu-unit-count-grain-consistency",
                '"cd_aggregation_grain" IS NULL OR '
                "(\"cd_aggregation_grain\" = 'vcu_town' AND "
                '("vcu_unit_count" IS NULL OR "vcu_unit_count" < 1)) OR '
                '("cd_aggregation_grain" <> \'vcu_town\' AND "vcu_unit_count" IS NOT NULL)',
                "cd_aggregation_grain must be non-null; vcu_unit_count must be >= 1 iff "
                "cd_aggregation_grain == 'vcu_town' and NULL otherwise.",
            ),
        ),
    ),
}


# ---------------------------------------------------------------------------
# Companion Parquet Discovery & Provenance Tracking
# ---------------------------------------------------------------------------


_COUNTY_GOV_COMPATIBLE_AUTHORITY_TIERS: frozenset[str] = frozenset(
    {
        "county_gov_full_authority",
        "county_or_independent_city_full_authority",
        "county_gov_only",
    }
)
_TIER_A_REL_PREFIXES: tuple[tuple[str, ...], ...] = (
    ("external", "medsl"),
    ("external", "usda_ers"),
    ("external", "verified_voting"),
    ("external", "companions"),
)


def _classify_rel_tier(rel: Path) -> ConnectorTier:
    """Classify a path relative to ``data_dir`` using an explicit Tier-A allowlist."""
    parts = rel.parts
    if len(parts) == 2 and parts[0] in {"external", "enriched"}:
        return "A"
    if parts[:2] == ("external", "companions_api"):
        return "B"
    if any(parts[: len(prefix)] == prefix for prefix in _TIER_A_REL_PREFIXES):
        return "A"
    return "C"


@dataclass
class _SourceTracker:
    """Tracks discovered companion Parquets, SHA-256 digests, and highest tier used."""

    data_dir: Path
    extra_roots: tuple[Path, ...]
    files: list[Path] = field(default_factory=list)
    attached: dict[str, Path] = field(default_factory=dict)
    missing: list[str] = field(default_factory=list)
    used_tiers: set[ConnectorTier] = field(default_factory=set)
    used_extra_root: bool = False

    @classmethod
    def discover(
        cls,
        data_dir: Path,
        extra_roots: Sequence[Path] = (),
        *,
        allowed_tiers: Collection[ConnectorTier] | None = None,
    ) -> _SourceTracker:
        base = Path(data_dir).resolve()
        tier_filter = set(allowed_tiers) if allowed_tiers is not None else {"A", "B", "C"}
        resolved_extras = (
            tuple(Path(r).resolve() for r in extra_roots if Path(r).exists())
            if "C" in tier_filter
            else ()
        )
        search_dirs: list[Path] = []
        if "A" in tier_filter:
            search_dirs.append(base / "external" / "companions")
        if "B" in tier_filter:
            search_dirs.append(base / "external" / "companions_api")
        if "C" in tier_filter:
            search_dirs.append(base / "external" / "companions_local")
        search_dirs.extend([base / "external", base / "enriched", *resolved_extras])

        seen: set[Path] = set()
        found: list[Path] = []
        for sdir in search_dirs:
            if not sdir.is_dir():
                continue
            for p in sorted(sdir.rglob("*.parquet")):
                if not p.is_file():
                    continue
                if any(
                    part.startswith(".") for part in p.relative_to(sdir).parts
                ) or p.name.endswith(".tmp"):
                    continue
                # Never re-ingest mart outputs or L2 dimension anchors as companion inputs!
                if "marts" in p.parts and p.name.startswith("mart_"):
                    continue
                if "dimensions" in p.parts and (
                    p.name.startswith("dim_") or p.name.startswith("bridge_")
                ):
                    continue
                rp = p.resolve()
                # Enforce allowed_tiers strictly via explicit Tier-A allowlist; default to C.
                try:
                    p_tier = _classify_rel_tier(rp.relative_to(base))
                except ValueError:
                    p_tier = "C"
                if p_tier not in tier_filter:
                    continue
                if rp not in seen:
                    seen.add(rp)
                    found.append(rp)
        return cls(data_dir=base, extra_roots=resolved_extras, files=found)

    def _classify_path(self, path: Path) -> tuple[ConnectorTier, bool]:
        try:
            return _classify_rel_tier(path.relative_to(self.data_dir)), False
        except ValueError:
            return "C", True

    def _portable_label(self, path: Path) -> str:
        try:
            return path.relative_to(self.data_dir).as_posix()
        except ValueError:
            for idx, er in enumerate(self.extra_roots):
                try:
                    return f"extra_root_{idx}/{path.relative_to(er).as_posix()}"
                except ValueError:
                    continue
            return path.name

    @staticmethod
    def _is_excluded(path: Path, exclude_patterns: Sequence[str]) -> bool:
        name_low = path.name.lower()
        return any(fnmatch.fnmatch(name_low, ep.lower()) for ep in exclude_patterns)

    def find_all(
        self,
        patterns: Sequence[str],
        *,
        exclude_patterns: Sequence[str] = (),
    ) -> list[Path]:
        matched: list[Path] = []
        seen: set[Path] = set()
        for pat in patterns:
            pat_low = pat.lower()
            pat_hits = [
                p
                for p in self.files
                if p not in seen
                and fnmatch.fnmatch(p.name.lower(), pat_low)
                and not self._is_excluded(p, exclude_patterns)
            ]
            pat_hits.sort(key=lambda p: (p.name.lower(), p.as_posix()))
            for p in pat_hits:
                seen.add(p)
                matched.append(p)
        return matched

    def load_first(
        self,
        label: str,
        patterns: Sequence[str],
        *,
        columns: Sequence[str] | None = None,
        exclude_patterns: Sequence[str] = (),
    ) -> pd.DataFrame | None:
        """Load newest deterministic match from the highest-priority matching pattern."""
        for pat in patterns:
            pat_low = pat.lower()
            hits = [
                p
                for p in self.files
                if fnmatch.fnmatch(p.name.lower(), pat_low)
                and not self._is_excluded(p, exclude_patterns)
            ]
            if hits:
                hits.sort(
                    key=lambda p: (
                        not self._classify_path(p)[1],
                        p.name.lower(),
                        p.as_posix(),
                    )
                )
                chosen = hits[-1]
                return self._read_and_record(label, chosen, columns=columns)
        self.missing.append(label)
        return None

    def load_concat(
        self,
        label: str,
        patterns: Sequence[str],
        *,
        exclude_patterns: Sequence[str] = (),
    ) -> pd.DataFrame | None:
        matches = self.find_all(patterns, exclude_patterns=exclude_patterns)
        if not matches:
            self.missing.append(label)
            return None
        frames: list[pd.DataFrame] = []
        for idx, path in enumerate(matches):
            df = self._read_and_record(
                label if len(matches) == 1 else f"{label}[{idx}]",
                path,
            )
            if df is not None and not df.empty:
                frames.append(df)
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def find_partitioned_dir(
        self,
        parent_dir_name: str,
        pattern: str = "state=*.parquet",
    ) -> list[Path]:
        """Return sorted Hive-partitioned Parquet paths scoped to ``p.parent.name``."""
        parent_low = parent_dir_name.lower()
        pat_low = pattern.lower()
        return sorted(
            (
                p
                for p in self.files
                if p.parent.name.lower() == parent_low and fnmatch.fnmatch(p.name.lower(), pat_low)
            ),
            key=lambda p: p.as_posix(),
        )

    def load_partitioned_dir(
        self,
        label: str,
        parent_dir_name: str,
        pattern: str = "state=*.parquet",
        columns: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """Load Hive-partitioned Parquets scoped to ``p.parent.name == parent_dir_name``."""
        matches = self.find_partitioned_dir(parent_dir_name, pattern=pattern)
        if not matches:
            self.missing.append(label)
            return pd.DataFrame()
        frames: list[pd.DataFrame] = []
        for idx, path in enumerate(matches):
            df = self._read_and_record(
                label if len(matches) == 1 else f"{label}[{idx}]",
                path,
                columns=columns,
            )
            if df is not None and not df.empty:
                frames.append(df)
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def _read_and_record(
        self,
        label: str,
        path: Path,
        *,
        columns: Sequence[str] | None = None,
    ) -> pd.DataFrame | None:
        try:
            if columns is not None:
                import pyarrow.parquet as pq

                avail = set(pq.read_schema(path).names)
                use_cols = [c for c in columns if c in avail]
                if not use_cols:
                    return None
                df = pd.read_parquet(path, columns=use_cols)
            else:
                df = pd.read_parquet(path)
        except Exception as exc:  # pragma: no cover - defensive against corrupt optional files
            logger.warning(f"Skipping unreadable companion Parquet {path.name} ({label}): {exc}")
            self.missing.append(label)
            return None
        tier, is_extra = self._classify_path(path)
        self.used_tiers.add(tier)
        if is_extra:
            self.used_extra_root = True
        self.attached[label] = path
        return df

    @property
    def pure_tier_a(self) -> bool:
        return (self.used_tiers <= {"A"}) and (not self.used_extra_root)

    def receipt_provenance(self, core_paths: Iterable[Path]) -> tuple[list[str], dict[str, str]]:
        urls: list[str] = []
        hashes: dict[str, str] = {}
        for cp in core_paths:
            if cp is not None and Path(cp).is_file():
                lbl = self._portable_label(Path(cp).resolve())
                urls.append(lbl)
                hashes[lbl] = file_sha256(cp)
        for _lbl, path in sorted(self.attached.items()):
            plbl = self._portable_label(path)
            if plbl not in hashes:
                urls.append(plbl)
                hashes[plbl] = file_sha256(path)
        return sorted(set(urls)), hashes


# ---------------------------------------------------------------------------
# Core EAVS Spine Builders & Safe Numeric Helpers
# ---------------------------------------------------------------------------


def _num_series(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df.columns:
        return pd.Series(np.nan, index=df.index, dtype="float64")
    return pd.to_numeric(df[col], errors="coerce").astype("float64")


def _bool_series(df: pd.DataFrame, col: str) -> pd.Series:
    """Coerce an optional bool/string/int column to non-null bool without pandas warnings."""
    if col not in df.columns:
        return pd.Series(False, index=df.index, dtype="bool")
    s = df[col]
    if pd.api.types.is_bool_dtype(s):
        return s.astype("boolean").fillna(False).astype("bool")
    if pd.api.types.is_numeric_dtype(s):
        return (pd.to_numeric(s, errors="coerce").fillna(0.0) != 0.0).astype("bool")
    low = s.astype("string").str.strip().str.lower()
    return low.isin({"true", "t", "yes", "y", "1"}).fillna(False).astype("bool")


def _nullable_bool_series(df: pd.DataFrame, col: str) -> pd.Series:
    """Coerce an optional bool/string/int column to nullable pandas 'boolean' (preserving NA)."""
    if col not in df.columns:
        return pd.Series(pd.NA, index=df.index, dtype="boolean")
    s = df[col]
    if pd.api.types.is_bool_dtype(s):
        return s.astype("boolean")
    if pd.api.types.is_numeric_dtype(s):
        num = pd.to_numeric(s, errors="coerce")
        return (num != 0.0).where(num.notna(), pd.NA).astype("boolean")
    low = s.astype("string").str.strip().str.lower()
    out = pd.Series(pd.NA, index=df.index, dtype="boolean")
    out = out.mask(low.isin({"true", "t", "yes", "y", "1"}), True)
    out = out.mask(low.isin({"false", "f", "no", "n", "0"}), False)
    return out


_PAIRWISE_ANOMALOUS_SUPPRESS_SHARE: float = 0.20
_NON_SEPARABLE_CVR_SOURCES: frozenset[str] = frozenset({"ga_cvr", "clark_nv_cvr", "nyc_ed_cvr"})


def _county_row_weights(
    valid_ts: pd.DataFrame,
    group_keys: Sequence[str] | None = None,
) -> np.ndarray:
    """Compute per-jurisdiction voter weights with per-county fallback."""
    n = len(valid_ts)
    if n == 0:
        return np.empty(0, dtype="float64")
    reg = (
        _num_series(valid_ts, "regist_tot").fillna(0.0).clip(lower=0.0)
        if "regist_tot" in valid_ts.columns
        else pd.Series(0.0, index=valid_ts.index, dtype="float64")
    )
    turn = (
        _num_series(valid_ts, "turnout_tot").fillna(0.0).clip(lower=0.0)
        if "turnout_tot" in valid_ts.columns
        else pd.Series(0.0, index=valid_ts.index, dtype="float64")
    )
    if group_keys:
        # Intentional unit-consistency choice: fall back from registration to turnout at the
        # county-group level (never row-by-row) so one denominator never mixes registration counts
        # with turnout counts across jurisdictions in the same county.
        keys = [valid_ts[c] for c in group_keys]
        reg_sum = reg.groupby(keys, sort=False, dropna=False).transform("sum")
        turn_sum = turn.groupby(keys, sort=False, dropna=False).transform("sum")
        wt = np.where(reg_sum > 0.0, reg, np.where(turn_sum > 0.0, turn, 1.0))
        return wt.astype("float64", copy=False)
    if float(reg.sum()) > 0.0:
        return reg.to_numpy(dtype="float64")
    if float(turn.sum()) > 0.0:
        return turn.to_numpy(dtype="float64")
    return np.ones(n, dtype="float64")


def _apply_pairwise_exclusion_flags(
    df: pd.DataFrame,
    group_keys: list[str],
    excl_keys: pd.DataFrame,
) -> pd.DataFrame:
    """Propagate multi-jurisdiction pairwise exclusions into completeness flags & tier."""
    if df.empty or excl_keys.empty:
        return df
    uniq = excl_keys.loc[:, group_keys].drop_duplicates().assign(_pw_excl=True)
    merged = df.merge(uniq, on=group_keys, how="left")
    flag = merged.pop("_pw_excl").eq(True).to_numpy(dtype="bool")
    if not flag.any():
        return df
    out = df.copy()
    cur_partial = (
        out["is_partial_county_reporting"].fillna(False).to_numpy(dtype="bool")
        if "is_partial_county_reporting" in out.columns
        else np.zeros(len(out), dtype="bool")
    )
    out["is_partial_county_reporting"] = cur_partial | flag
    if "county_rollup_completeness_tier" in out.columns:
        tier_s = out["county_rollup_completeness_tier"].astype("string")
        out["county_rollup_completeness_tier"] = tier_s.where(
            ~(flag & (tier_s == "complete").fillna(False)),
            "partial_intra_county",
        )
    return out


def _pairwise_binomial_rate(
    valid_ts: pd.DataFrame,
    group_keys: list[str],
    num_col: str,
    den_col: str,
    *,
    out_col: str,
    return_exclusions: bool = False,
    return_totals: bool = False,
    num_out_col: str | None = None,
    den_out_col: str | None = None,
) -> pd.DataFrame | tuple[pd.DataFrame, pd.DataFrame]:
    """Compute county binomial rate ``sum(N)/sum(D)`` strictly on pairwise ``0 <= N <= D`` rows.

    When ``return_exclusions=True``, also returns the DataFrame of multi-jurisdiction county keys
    where any constituent was excluded due to an anomalous ``N > D`` violation or asymmetric NULL
    numerator/denominator, and suppresses the county rate to ``NaN`` whenever anomalous ``N > D``
    exclusions drop ``>= 20%`` of the county's voters (matching the state 80% coverage discipline).
    When ``return_totals=True``, includes the matched numerator/denominator sums (``num_out_col``
    and ``den_out_col``) suppressed identically when the rate is suppressed.
    """
    n_dst = num_out_col or f"{out_col}_num"
    d_dst = den_out_col or f"{out_col}_den"
    rate_cols = [*group_keys, out_col, *([n_dst, d_dst] if return_totals else [])]
    empty_rate = pd.DataFrame(columns=rate_cols)
    empty_excl = pd.DataFrame(columns=group_keys)
    if valid_ts.empty or num_col not in valid_ts.columns or den_col not in valid_ts.columns:
        return (empty_rate, empty_excl) if return_exclusions else empty_rate
    num = _num_series(valid_ts, num_col)
    den = _num_series(valid_ts, den_col)
    ok = num.notna() & den.notna() & (den > 0.0) & (num >= 0.0) & (num <= den)
    anomalous_gt = (num.notna() & den.notna() & (den > 0.0) & (num > den)) | (
        num.notna() & den.notna() & (den == 0.0) & (num > 0.0)
    )
    asym_null = num.notna() ^ den.notna()

    # Track per-county anomalous exclusions & excluded voter share across multi-jurisdiction rows.
    work = valid_ts.loc[:, group_keys].copy()
    wt = _county_row_weights(valid_ts, group_keys=group_keys)
    work["_ok"] = ok.to_numpy(dtype="bool")
    work["_anom"] = anomalous_gt.to_numpy(dtype="bool")
    work["_asym"] = asym_null.to_numpy(dtype="bool")
    work["_wt"] = wt
    work["_anom_wt"] = np.where(work["_anom"], wt, 0.0)
    work["_tot_n"] = 1
    diag = work.groupby(group_keys, as_index=False, sort=True).agg(
        _n_rows=("_tot_n", "sum"),
        _n_ok=("_ok", "sum"),
        _has_anom=("_anom", "any"),
        _has_asym=("_asym", "any"),
        _wt_sum=("_wt", "sum"),
        _anom_wt_sum=("_anom_wt", "sum"),
    )
    anom_share = np.where(
        diag["_wt_sum"] > 0.0,
        diag["_anom_wt_sum"] / np.maximum(diag["_wt_sum"], 1e-12),
        0.0,
    )
    diag["_anom_share"] = anom_share
    # Flag multi-jurisdiction counties where any constituent was dropped anomalously (N > D)
    # or asymmetrically while at least one sibling was used.
    multi_excl_mask = (diag["_n_rows"] > 1) & (
        diag["_has_anom"] | (diag["_has_asym"] & (diag["_n_ok"] > 0))
    )
    excl_df = diag.loc[multi_excl_mask, group_keys].reset_index(drop=True)

    if not ok.any():
        return (empty_rate, excl_df) if return_exclusions else empty_rate
    sub = valid_ts.loc[ok, group_keys].copy()
    sub["_n"] = num.loc[ok].to_numpy(dtype="float64")
    sub["_d"] = den.loc[ok].to_numpy(dtype="float64")
    agg = sub.groupby(group_keys, as_index=False, sort=True)[["_n", "_d"]].sum()
    agg[out_col] = safe_rate(agg["_n"], agg["_d"])
    agg = agg.merge(diag[[*group_keys, "_n_rows", "_anom_share"]], on=group_keys, how="left")
    suppress_mask = (agg["_n_rows"] > 1) & (
        agg["_anom_share"] >= _PAIRWISE_ANOMALOUS_SUPPRESS_SHARE
    )
    agg[out_col] = agg[out_col].where(~suppress_mask, np.nan)
    if return_totals:
        agg[n_dst] = agg["_n"].where(~suppress_mask, np.nan)
        agg[d_dst] = agg["_d"].where(~suppress_mask, np.nan)
    rate_out = agg.loc[:, rate_cols]
    return (rate_out, excl_df) if return_exclusions else rate_out


def _pivot_sentencing_project(sp_df: pd.DataFrame) -> pd.DataFrame:
    """Pivot Sentencing Project Locked Out table to unique ``(Year, State_Abbr)`` grain."""
    if sp_df.empty:
        return pd.DataFrame()
    work = pd.DataFrame(
        {
            "Year": _safe_year_col(sp_df, ("Year", "year")),
            "State_Abbr": _safe_state_col(sp_df),
            "state_name": sp_df.get("state_name", pd.Series("", index=sp_df.index))
            .astype("string")
            .str.strip()
            .str.lower(),
            "demo": sp_df.get("demographic_group", pd.Series("total", index=sp_df.index))
            .astype("string")
            .str.strip()
            .str.lower(),
            "cat": clean_opt_str(
                sp_df.get("disenfranchisement_category", pd.Series(pd.NA, index=sp_df.index))
            ),
            "tot": _num_series(sp_df, "total_disenfranchised"),
            "pct": _num_series(sp_df, "pct_disenfranchised"),
        }
    ).dropna(subset=["Year", "State_Abbr"])
    # Exclude national aggregate / Total summary rows so state joins remain strictly 1:1.
    is_nat = (work["State_Abbr"] == "US") | work["state_name"].isin(
        {"total", "united states", "u.s.", "us", "national"}
    )
    work = work.loc[~is_nat].copy()
    if work.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for (yr, st), grp in work.groupby(["Year", "State_Abbr"], sort=True):
        rec: dict[str, Any] = {
            "Year": int(yr),
            "State_Abbr": str(st),
            "felony_disenfranchised_total": np.nan,
            "felony_disenfranchised_pct_vep": np.nan,
            "felony_disenfranchisement_category": pd.NA,
            "felony_disenfranchised_black": np.nan,
            "felony_disenfranchised_black_pct_vep": np.nan,
            "felony_disenfranchised_latino": np.nan,
            "felony_disenfranchised_latino_pct_vep": np.nan,
        }
        tot_g = grp.loc[grp["demo"] == "total"]
        if not tot_g.empty:
            first_tot = tot_g.iloc[0]
            rec["felony_disenfranchised_total"] = first_tot["tot"]
            rec["felony_disenfranchised_pct_vep"] = first_tot["pct"]
            rec["felony_disenfranchisement_category"] = first_tot["cat"]
        blk_g = grp.loc[grp["demo"].str.contains("black|african", na=False)]
        if not blk_g.empty:
            first_blk = blk_g.iloc[0]
            rec["felony_disenfranchised_black"] = first_blk["tot"]
            rec["felony_disenfranchised_black_pct_vep"] = first_blk["pct"]
        lat_g = grp.loc[grp["demo"].str.contains("latino|latinx|hisp", na=False)]
        if not lat_g.empty:
            first_lat = lat_g.iloc[0]
            rec["felony_disenfranchised_latino"] = first_lat["tot"]
            rec["felony_disenfranchised_latino_pct_vep"] = first_lat["pct"]
        rows.append(rec)
    return pd.DataFrame(rows)


def _summarize_fvap_pevs_uocava(
    fvap_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return ``(cycle_national_df, state_year_df)`` from ``fvap_pevs_uocava.parquet``."""
    if fvap_df.empty:
        return pd.DataFrame(), pd.DataFrame()
    rec_raw = _num_series(fvap_df, "record_count")
    # Guard against negative DoD/FVAP sentinel codes (e.g. <= -90) or negative counts.
    rec_clean = rec_raw.where(rec_raw >= 0.0, np.nan)
    has_scope_col = "table_scope" in fvap_df.columns
    work = pd.DataFrame(
        {
            "Year": _safe_year_col(fvap_df, ("fvap_cycle_year", "Year", "year")),
            "series": fvap_df.get("fvap_survey_series", pd.Series("", index=fvap_df.index))
            .astype("string")
            .str.strip()
            .str.lower(),
            "table_scope": (
                fvap_df["table_scope"].astype("string").str.strip().str.lower()
                if has_scope_col
                else pd.Series("", index=fvap_df.index, dtype="string")
            ),
            "source_table": fvap_df.get("fvap_source_table", pd.Series("", index=fvap_df.index))
            .astype("string")
            .str.strip(),
            "state_raw": fvap_df.get("state_raw", pd.Series("", index=fvap_df.index))
            .astype("string")
            .str.strip(),
            "rec": rec_clean,
        }
    ).dropna(subset=["Year"])
    # Exclude metadata/Data Dictionary worksheets before any cycle or state aggregation.
    work = work.loc[~work["source_table"].str.lower().str.contains("data dictionary", na=False)]
    if work.empty:
        return pd.DataFrame(), pd.DataFrame()

    # Cycle-level voter-survey respondent summary: strictly restrict to national survey_* scopes
    # (adm, ocps, vao) so 2014 administrative leo_* jurisdiction tables never mix with respondents.
    nat_mask = work["state_raw"].str.upper() == "NATIONAL_OR_UNSPECIFIED"
    if has_scope_col:
        survey_scope_mask = work["table_scope"].str.startswith("survey_", na=False)
    else:
        survey_scope_mask = work["series"].isin({"adm", "ocps", "vao"})
    nat_survey_mask = nat_mask & survey_scope_mask
    nat_rows: list[dict[str, Any]] = []
    for yr, grp in work.groupby("Year", sort=True):
        nat_grp = grp.loc[nat_survey_mask.loc[grp.index]]
        if nat_grp.empty:
            continue
        nat_sum = _sum_min1(nat_grp["rec"])
        nat_rows.append(
            {
                "Year": int(yr),
                "fvap_pevs_national_uocava_records": nat_sum,
                "fvap_pevs_series_count": int(
                    nat_grp["series"].replace("", pd.NA).dropna().nunique()
                ),
            }
        )
    cycle_df = pd.DataFrame(nat_rows)

    # State-level LEO jurisdiction counts: keep strictly valid 2-letter USPS codes (excluding
    # "Not Imputed" duplicates, "PEV8_States", "Data Dictionary", and header/national tokens).
    st_up = work["state_raw"].str.upper()
    valid_st = st_up.isin(STATE_ABBR_TO_FIPS.keys())
    tbl_low = work["source_table"].str.lower()
    is_not_imputed = tbl_low.str.contains("not imputed|data dictionary|pev8_states", na=False)
    is_seo = work["series"] == "seo"
    st_sub = work.loc[valid_st & (~is_not_imputed) & (~is_seo)].copy()
    if not st_sub.empty:
        st_sub["State_Abbr"] = st_sub["state_raw"].str.upper()
        state_df = st_sub.groupby(["Year", "State_Abbr"], as_index=False).agg(
            fvap_pevs_state_leo_jurisdictions=("rec", _sum_min1),
        )
    else:
        state_df = pd.DataFrame()
    return cycle_df, state_df


def _classify_evic_size_tier(reg_series: pd.Series) -> pd.Series:
    """Map county registered voters onto EVIC's 4 official jurisdiction size tiers."""
    t_0_5k, t_5k_25k, t_25k_100k, t_over_100k = _EVIC_SIZE_TIERS
    reg = pd.to_numeric(reg_series, errors="coerce")
    out = pd.Series(pd.NA, index=reg.index, dtype="string")
    out = out.mask((reg >= 0.0) & (reg <= 5_000.0), t_0_5k)
    out = out.mask((reg > 5_000.0) & (reg <= 25_000.0), t_5k_25k)
    out = out.mask((reg > 25_000.0) & (reg <= 100_000.0), t_25k_100k)
    out = out.mask(reg > 100_000.0, t_over_100k)
    return out


def _parse_pct_token(val: object) -> float:
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return float("nan")
    text = str(val).strip().rstrip("%").strip()
    if not text:
        return float("nan")
    try:
        return float(text)
    except ValueError:
        return float("nan")


def _extract_evic_tier_benchmarks(evic_df: pd.DataFrame) -> pd.DataFrame:
    """Extract EVIC national size-tier LEO benchmarks at unique ``(Year, tier)`` grain.

    Parses exact tier percentages from ``raw_row_json`` when available (avoiding upstream
    column shifts on ``size_5k_25k_pct``), falling back to structured ``size_*_pct`` columns.
    """
    if evic_df.empty:
        return pd.DataFrame()
    target_vars = {
        "RETIREMENTELIG": "evic_natl_tier_retire_elig_pct",
        "LEAVELEO": "evic_natl_tier_leave_leo_pct",
        "HARASS_MYSELF": "evic_natl_tier_harass_myself_pct",
    }
    var_up = (
        evic_df.get("variable_code", pd.Series("", index=evic_df.index))
        .astype("string")
        .str.strip()
        .str.upper()
    )
    resp_low = (
        evic_df.get("response_option", pd.Series("", index=evic_df.index))
        .astype("string")
        .str.strip()
        .str.lower()
    )
    sub = evic_df.loc[var_up.isin(target_vars.keys()) & (resp_low == "yes")].copy()
    if sub.empty:
        return pd.DataFrame()
    sub["_yr"] = _safe_year_col(sub, ("survey_year", "Year", "year"))
    sub["_var"] = var_up.loc[sub.index]
    sub = sub.dropna(subset=["_yr"])
    if sub.empty:
        return pd.DataFrame()

    tier_keys_json: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("0_5k", ("0 to 5,000", "0-5,000")),
        ("5k_25k", ("5,001 to 25,000", "5,001-25,000")),
        ("25k_100k", ("25,001 to 100,000", "25,001-100,000")),
        ("over_100k", ("> 100,000", "100,000+", ">100,000")),
    )
    tier_cols_fallback: dict[str, str] = {
        "0_5k": "size_0_5k_pct",
        "5k_25k": "size_5k_25k_pct",
        "25k_100k": "size_25k_100k_pct",
        "over_100k": "size_over_100k_pct",
    }

    pivoted: dict[tuple[int, str], dict[str, Any]] = {}
    for rec in sub.to_dict(orient="records"):
        yr = int(rec["_yr"])
        dst_col = target_vars[str(rec["_var"])]
        raw_obj: dict[str, Any] = {}
        raw_json = rec.get("raw_row_json")
        if isinstance(raw_json, str) and raw_json.strip().startswith("{"):
            try:
                loaded = json.loads(raw_json)
                if isinstance(loaded, dict):
                    raw_obj = loaded
            except ValueError:
                raw_obj = {}

        for tier_id, json_keys in tier_keys_json:
            val = float("nan")
            if raw_obj:
                for jk in json_keys:
                    if jk in raw_obj:
                        val = _parse_pct_token(raw_obj[jk])
                        break
            else:
                fb_col = tier_cols_fallback[tier_id]
                if fb_col in rec:
                    val = _parse_pct_token(rec[fb_col])
            if np.isfinite(val):
                slot = pivoted.setdefault(
                    (yr, tier_id),
                    {"Year": yr, "evic_jurisdiction_size_tier": tier_id},
                )
                slot[dst_col] = val

    if not pivoted:
        return pd.DataFrame()
    return pd.DataFrame(list(pivoted.values()))


def _safe_year_col(df: pd.DataFrame, candidates: Sequence[str] = ("Year", "year")) -> pd.Series:
    for c in candidates:
        if c in df.columns:
            return pd.to_numeric(df[c], errors="coerce").astype("Int64")
    return pd.Series(pd.NA, index=df.index, dtype="Int64")


def _safe_state_col(
    df: pd.DataFrame,
    candidates: Sequence[str] = ("State_Abbr", "state_abbr", "state"),
) -> pd.Series:
    for c in candidates:
        if c in df.columns:
            s = df[c].astype("string").str.strip().str.upper()
            return s.where(s.str.match(r"^[A-Z]{2}$", na=False), pd.NA)
    return pd.Series(pd.NA, index=df.index, dtype="string")


def _safe_county_col(
    df: pd.DataFrame,
    candidates: Sequence[str] = ("county_fips_2022", "county_fips", "county_fips_2020"),
) -> pd.Series:
    for c in candidates:
        if c in df.columns:
            try:
                return normalize_county_fips(df[c])
            except ValueError:
                cleaned = df[c].astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
                digits = cleaned.str.replace(r"\D", "", regex=True)
                valid_len = digits.str.len().between(1, 5, inclusive="both").fillna(False)
                out = digits.where(valid_len, pd.NA).str.zfill(5)
                return out.where(out.str.match(r"^\d{5}$", na=False), pd.NA)
    return pd.Series(pd.NA, index=df.index, dtype="string")


def _resolve_mart_output_path(
    data_dir: Path,
    filename: str,
    *,
    tier: ConnectorTier | Literal["auto"],
    pure_tier_a: bool,
    out_dir: Path | None,
) -> tuple[Path, ConnectorTier]:
    resolved_tier: ConnectorTier = ("A" if pure_tier_a else "C") if tier == "auto" else tier
    base = Path(data_dir).resolve()
    if out_dir is not None:
        target_dir = Path(out_dir).resolve()
    else:
        target_dir = paths_for(base, tier=resolved_tier, subdir=MART_SUBDIR).enriched_dir
    proc_dir = (base / "processed").resolve()
    if target_dir == proc_dir or proc_dir in target_dir.parents:
        raise ValueError(f"Analytical marts must NEVER write into data/processed/: {target_dir}")
    return target_dir / filename, resolved_tier


def _finalize_mart(
    df: pd.DataFrame,
    *,
    spec_key: str,
    schema: pa.Schema,
    data_dir: Path,
    tracker: _SourceTracker,
    core_paths: Sequence[Path],
    tier: ConnectorTier | Literal["auto"],
    out_dir: Path | None,
    verify_odcs: bool,
    skip_if_empty: bool = False,
    empty_skip_reason: str | None = None,
) -> dict[str, Any]:
    spec_template = DATASET_SPECS[spec_key]
    out_path, resolved_tier = _resolve_mart_output_path(
        data_dir,
        spec_template.physical_name or f"{spec_template.table_name}.parquet",
        tier=tier,
        pure_tier_a=tracker.pure_tier_a,
        out_dir=out_dir,
    )
    typed_df = apply_arrow_schema(df, schema)
    attached_bases = {k.split("[", 1)[0] for k in tracker.attached}
    missing_clean = sorted(m for m in set(tracker.missing) if m not in attached_bases)

    if skip_if_empty and typed_df.empty:
        reason = empty_skip_reason or (
            f"{spec_key} produced 0 rows (required upstream inputs not staged)."
        )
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
                logger.info(f"Removed stale 0-row {spec_key} artifact at {out_path.name}.")
        logger.warning(f"Skipping empty mart {spec_key}: {reason}")
        return {
            "mart_key": spec_key,
            "parquet_path": None,
            "receipt_path": None,
            "tier": resolved_tier,
            "row_count": 0,
            "col_count": int(len(typed_df.columns)),
            "attached_sources": sorted(tracker.attached.keys()),
            "missing_sources": missing_clean,
            "skipped_empty": True,
            "skip_reason": reason,
        }

    pk = list(spec_template.primary_key)
    if not typed_df.empty and pk and all(c in typed_df.columns for c in pk):
        if typed_df.duplicated(subset=pk).any():
            raise ValueError(f"Mart {spec_key} produced duplicate primary_key rows on {tuple(pk)}.")
    source_urls, raw_hashes = tracker.receipt_provenance(core_paths)
    extra_meta = {
        "mart_key": spec_key,
        "attached_sources": sorted(tracker.attached.keys()),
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
    spec = replace(spec_template, tier=resolved_tier)
    if verify_odcs:
        contract = build_odcs_contract_from_parquet(pq_path, spec)
        assert_odcs_arrow_parity(pq_path, contract)
    logger.info(
        f"Built {spec_key}: {pq_path} ({len(typed_df)} rows, {len(typed_df.columns)} cols, "
        f"tier={resolved_tier}, attached={len(tracker.attached)})"
    )
    return {
        "mart_key": spec_key,
        "parquet_path": pq_path,
        "receipt_path": rec_path,
        "tier": resolved_tier,
        "row_count": int(len(typed_df)),
        "col_count": int(len(typed_df.columns)),
        "attached_sources": sorted(tracker.attached.keys()),
        "missing_sources": missing_clean,
        "skipped_empty": False,
    }


_EAVS_TS_BRIDGE_KEY_COLS: tuple[str, ...] = (
    "Year",
    "State_Abbr",
    "eavs_row_id",
    "FIPSCode",
    "county_fips",
)
_EAVS_BRIDGE_PROJ_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Abbr",
    "FIPSCode",
    "canonical_geo_id",
    "county_fips_2022",
    "county_fips_2020",
    "geo_resolution",
)
_EAVS_TOPIC_TS_KEY_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Full",
    "State_Abbr",
    "FIPSCode",
    "county_fips",
    "Jurisdiction_Name",
)
_EAVS_SENT_KEY_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Abbr",
    "FIPSCode",
    "Jurisdiction_Name",
)
_STATE_SPINE_TS_COLS: tuple[str, ...] = (
    "drenovvpat_use",
    "epb_use",
    "turnout_tot",
    "regist_tot",
    "regist_actv",
)
_STATE_RATES_SPINE_COLS: tuple[str, ...] = (
    "Year",
    "State_Abbr",
    "cvap_est",
    "registration_rate",
    "turnout_rate",
    "turnout_rate_coverage_share",
    "turnout_rate_cvap",
    "turnout_rate_cvap_coverage_share",
    "active_registration_rate",
)
_MART1_TOPIC_TS_COLS: tuple[str, ...] = (
    "regist_tot",
    "turnout_tot",
    "mail_trans_tot",
    "trans_tot",
    "retrn_tot",
    "count_tot",
    "rej_tot",
    "rej_late_tot",
    "rej_sign_tot",
    "rej_postmark_tot",
    "rej_oth_tot",
    "fpca_tot",
    "fpca_rej_tot",
    "fwab_rec_tot",
    "fwab_count_tot",
    "fwab_rej_tot",
    "sdr_tot",
    "sdr_ed",
    "sdr_noed",
)
_MART1_TOPIC_SENT_COLS: tuple[str, ...] = (
    "trans_tot",
    "retrn_tot",
    "count_tot",
    "rej_tot",
    "rej_late_tot",
    "rej_sign_tot",
    "fpca_tot",
    "fpca_rej_tot",
    "sdr_tot",
    "sdr_ed",
    "sdr_noed",
    "turnout_tot",
)
_MART2_TOPIC_TS_COLS: tuple[str, ...] = (
    "regist_tot",
    "turnout_tot",
    "turnout_mail",
    "mail_ret",
    "mail_cure_tot",
    "mail_cure_count",
    "mail_cure_rej",
)
_MART2_TOPIC_SENT_COLS: tuple[str, ...] = (
    "mail_ret",
    "mail_cure_tot",
    "mail_cure_count",
    "mail_cure_rej",
)
_MART3_TOPIC_TS_COLS: tuple[str, ...] = (
    "regist_tot",
    "regist_actv",
    "turnout_tot",
    "confnotc_tot",
    "confnotc_udeliv",
    "confnotc_unret",
    "confnotc_nochange",
    "confnotc_update",
    "confnotc_invalid",
    "confrsn_undeliv",
    "confrsn_moved",
    "confrsn_novote",
    "confrsn_convic",
    "confrsn_voterreq",
    "confrsn_incomp",
    "confrsn_death",
    "confrsn_license",
    "confrsn_nocontct",
    "confrsn_routine",
    "confrsn_duplicate",
    "confrsn_oth1",
    "confrsn_oth2",
    "confrsn_oth3",
)
_MART3_TOPIC_SENT_COLS: tuple[str, ...] = (
    "regist_tot",
    "regist_actv",
    "confnotc_tot",
    "confnotc_udeliv",
    "confnotc_unret",
    "confnotc_nochange",
    "confnotc_update",
    "confrsn_undeliv",
    "confrsn_moved",
    "confrsn_novote",
    "confrsn_convic",
    "confrsn_voterreq",
    "confrsn_incomp",
    "confrsn_death",
    "confrsn_license",
    "confrsn_nocontct",
    "confrsn_routine",
    "confrsn_duplicate",
    "confrsn_oth1",
    "confrsn_oth2",
    "confrsn_oth3",
)
_MART4_TOPIC_TS_COLS: tuple[str, ...] = (
    "regist_tot",
    "turnout_tot",
    "turnout_mail",
    "mail_ret",
    "dropbox_tot",
    "dropbox_ed_tot",
    "dropbox_ev_tot",
    "mail_ret_dropbox_tot",
)
_MART4_TOPIC_SENT_COLS: tuple[str, ...] = (
    "regist_tot",
    "mail_ret",
    "dropbox_tot",
    "mail_ret_dropbox_tot",
    "turnout_ed",
    "turnout_ev",
)
_MART5_TOPIC_TS_COLS: tuple[str, ...] = (
    "regist_tot",
    "turnout_tot",
    "turnout_ed",
    "turnout_ev",
    "pworker_tot",
    "pworker_ed",
    "pworker_ev",
    "pworker_new",
    "pworker_recruit",
    "precinct_tot",
    "drenovvpat_use",
    "epb_use",
)
_MART5_TOPIC_SENT_COLS: tuple[str, ...] = (
    "regist_tot",
    "turnout_tot",
    "turnout_ed",
    "turnout_ev",
    "pworker_tot",
    "pworker_new",
    "drenovvpat_use",
    "epb_use",
)


def _read_parquet_projected(
    path: Path,
    columns: Collection[str] | None = None,
) -> pd.DataFrame:
    """Read Parquet with column projection, intersecting requested names with schema."""
    if columns is None:
        return pd.read_parquet(path)
    avail = set(pq.read_schema(path).names)
    seen: set[str] = set()
    use_cols: list[str] = []
    for col in columns:
        if col in avail and col not in seen:
            use_cols.append(col)
            seen.add(col)
    if not use_cols:
        return pd.read_parquet(path)
    return pd.read_parquet(path, columns=use_cols)


@dataclass(frozen=True)
class _PreloadedCoreInputs:
    """Single-read Core EAVS inputs shared across ``build_all_marts()`` builders."""

    ts_with_bridge: pd.DataFrame
    ts_bridge_paths: tuple[Path, ...]
    ts_raw: pd.DataFrame
    ts_path: Path
    sent_raw: pd.DataFrame | None
    sent_path: Path | None
    geo_bridge: pd.DataFrame | None
    geo_bridge_path: Path | None
    county_bridge_df: pd.DataFrame | None = None


_ALL_MARTS_TS_UNION_COLS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_EAVS_TS_BRIDGE_KEY_COLS,
            *_EAVS_TOPIC_TS_KEY_COLS,
            *_STATE_SPINE_TS_COLS,
            *_MART1_TOPIC_TS_COLS,
            *_MART2_TOPIC_TS_COLS,
            *_MART3_TOPIC_TS_COLS,
            *_MART4_TOPIC_TS_COLS,
            *_MART5_TOPIC_TS_COLS,
            # County spine & Mart 2/3/4/6/7/8 numeric & extra columns
            "mail_trans_tot",
            "mail_ret",
            "mail_count",
            "mail_rej_tot",
            "mail_rej_late",
            "mail_rej_novotersign",
            "mail_rej_nomatchsign",
            "mail_cure_tot",
            "mail_cure_count",
            "mail_cure_rej",
            "regist_inctv",
            "remov_tot",
            "remov_moved",
            "remov_death",
            "remov_convic",
            "remov_novote",
            "confnotc_tot",
            "confnotc_udeliv",
            "confnotc_unret",
            "confnotc_nochange",
            "confnotc_update",
            "turnout_ed",
            "turnout_ev",
            "turnout_mail",
            "dropbox_tot",
            "mail_ret_dropbox_tot",
            "pworker_tot",
            "pworker_new",
            "precinct_tot",
            "prov_tot",
            "prov_rej",
            "pollplace_ed_tot",
        )
    )
)
_ALL_MARTS_SENT_UNION_COLS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_EAVS_SENT_KEY_COLS,
            *_MART1_TOPIC_SENT_COLS,
            *_MART2_TOPIC_SENT_COLS,
            *_MART3_TOPIC_SENT_COLS,
            *_MART4_TOPIC_SENT_COLS,
            *_MART5_TOPIC_SENT_COLS,
            "regist_tot",
            "regist_actv",
            "turnout_tot",
        )
    )
)
_ALL_MARTS_BRIDGE_UNION_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Abbr",
    "FIPSCode",
    "Jurisdiction_Name",
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
)


def _merge_ts_with_bridge(
    ts_in: pd.DataFrame,
    bridge: pd.DataFrame | None,
) -> pd.DataFrame:
    """Attach canonical ``county_fips_2022`` / ``county_fips_2020`` from geo bridge onto ``ts``."""
    ts = ts_in.copy()
    ts["Year"] = pd.to_numeric(ts["Year"], errors="coerce").astype("Int64")
    ts["State_Abbr"] = normalize_state_abbr(ts["State_Abbr"])

    if bridge is not None and not bridge.empty:
        if "eavs_row_id" in ts.columns and "eavs_row_id" in bridge.columns:
            b_cols = [
                c
                for c in (
                    "eavs_row_id",
                    "county_fips_2022",
                    "county_fips_2020",
                    "canonical_geo_id",
                    "geo_resolution",
                )
                if c in bridge.columns and (c == "eavs_row_id" or c not in ts.columns)
            ]
            if len(b_cols) > 1:
                b_sub = bridge.loc[:, b_cols].drop_duplicates(subset=["eavs_row_id"], keep="last")
                ts = ts.merge(b_sub, on="eavs_row_id", how="left")
        elif {"Year", "State_Abbr", "FIPSCode"}.issubset(ts.columns) and {
            "Year",
            "State_Abbr",
            "FIPSCode",
        }.issubset(bridge.columns):
            b_cols = [
                c
                for c in (
                    "Year",
                    "State_Abbr",
                    "FIPSCode",
                    "county_fips_2022",
                    "county_fips_2020",
                    "canonical_geo_id",
                    "geo_resolution",
                )
                if c in bridge.columns
                and (c in {"Year", "State_Abbr", "FIPSCode"} or c not in ts.columns)
            ]
            if len(b_cols) > 3:
                b_sub = bridge.loc[:, b_cols].drop_duplicates(
                    subset=["Year", "State_Abbr", "FIPSCode"], keep="last"
                )
                ts = ts.merge(b_sub, on=["Year", "State_Abbr", "FIPSCode"], how="left")

    if "county_fips_2022" not in ts.columns:
        ts["county_fips_2022"] = (
            _safe_county_col(ts, ("county_fips",))
            if "county_fips" in ts.columns
            else pd.Series(pd.NA, index=ts.index, dtype="string")
        )
    else:
        ts["county_fips_2022"] = _safe_county_col(ts, ("county_fips_2022", "county_fips"))

    if "county_fips_2020" not in ts.columns:
        ts["county_fips_2020"] = ts["county_fips_2022"]
    else:
        ts["county_fips_2020"] = _safe_county_col(
            ts, ("county_fips_2020", "county_fips_2022", "county_fips")
        )
    return ts


def _preload_core_inputs(data_dir: Path) -> _PreloadedCoreInputs | None:
    """Read Core EAVS ``timeseries``, ``eavs_geo_bridge``, and ``timeseries_sentinels`` ONCE."""
    base = Path(data_dir).resolve()
    ts_path = base / "cleaned" / "timeseries.parquet"
    if not ts_path.is_file():
        return None
    ts_raw = _read_parquet_projected(ts_path, _ALL_MARTS_TS_UNION_COLS)
    bridge_path = base / "cleaned" / "eavs_geo_bridge.parquet"
    geo_bridge: pd.DataFrame | None = None
    ts_bridge_paths: list[Path] = [ts_path]
    if bridge_path.is_file():
        ts_bridge_paths.append(bridge_path)
        geo_bridge = _read_parquet_projected(bridge_path, _ALL_MARTS_BRIDGE_UNION_COLS)
    ts_with_bridge = _merge_ts_with_bridge(ts_raw, geo_bridge)

    sent_path = base / "cleaned" / "timeseries_sentinels.parquet"
    sent_raw: pd.DataFrame | None = None
    sent_used: Path | None = None
    if sent_path.is_file():
        sent_used = sent_path
        sent_raw = _read_parquet_projected(sent_path, _ALL_MARTS_SENT_UNION_COLS)

    county_bridge_df: pd.DataFrame | None = None
    b_pq = default_dimensions_dir(base) / "bridge_county_2020_2022.parquet"
    if b_pq.is_file():
        try:
            county_bridge_df = pd.read_parquet(b_pq)
        except Exception:
            county_bridge_df = None

    return _PreloadedCoreInputs(
        ts_with_bridge=ts_with_bridge,
        ts_bridge_paths=tuple(ts_bridge_paths),
        ts_raw=ts_raw,
        ts_path=ts_path,
        sent_raw=sent_raw,
        sent_path=sent_used,
        geo_bridge=geo_bridge,
        geo_bridge_path=bridge_path if bridge_path.is_file() else None,
        county_bridge_df=county_bridge_df,
    )


def _load_or_build_county_bridge(
    data_dir: Path,
    *,
    preloaded: _PreloadedCoreInputs | None = None,
) -> pd.DataFrame:
    """Read materialized ``bridge_county_2020_2022.parquet`` directly; fall back only if absent."""
    if preloaded is not None and preloaded.county_bridge_df is not None:
        return preloaded.county_bridge_df
    bridge_pq = default_dimensions_dir(Path(data_dir).resolve()) / "bridge_county_2020_2022.parquet"
    if bridge_pq.is_file():
        try:
            return pd.read_parquet(bridge_pq)
        except Exception:
            pass
    try:
        _, _, bridge_df = build_county_dimensions_and_bridge(data_dir)
        return bridge_df
    except Exception:
        return pd.DataFrame()


def _load_eavs_timeseries_with_bridge(
    data_dir: Path,
    *,
    columns: Collection[str] | None = None,
) -> tuple[pd.DataFrame, list[Path]]:
    base = Path(data_dir).resolve()
    ts_path = base / "cleaned" / "timeseries.parquet"
    if not ts_path.is_file():
        raise FileNotFoundError(f"Required Core EAVS timeseries Parquet not found: {ts_path}")
    core_paths: list[Path] = [ts_path]
    ts_proj = (*_EAVS_TS_BRIDGE_KEY_COLS, *columns) if columns is not None else None
    ts_raw = _read_parquet_projected(ts_path, ts_proj)

    bridge_path = base / "cleaned" / "eavs_geo_bridge.parquet"
    bridge: pd.DataFrame | None = None
    if bridge_path.is_file():
        core_paths.append(bridge_path)
        bridge = _read_parquet_projected(bridge_path, _EAVS_BRIDGE_PROJ_COLS)
    ts = _merge_ts_with_bridge(ts_raw, bridge)
    return ts, core_paths


def _load_eavs_ts_and_sentinels(
    data_dir: Path,
    *,
    ts_columns: Collection[str] | None = None,
    sent_columns: Collection[str] | None = None,
    preloaded: _PreloadedCoreInputs | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame | None, list[Path]]:
    """Load raw Core EAVS ``timeseries.parquet`` and optional ``timeseries_sentinels.parquet``."""
    if preloaded is not None:
        paths = [preloaded.ts_path]
        if preloaded.sent_path is not None:
            paths.append(preloaded.sent_path)
        return preloaded.ts_raw, preloaded.sent_raw, paths
    base = Path(data_dir).resolve()
    ts_path = base / "cleaned" / "timeseries.parquet"
    if not ts_path.is_file():
        return pd.DataFrame(), None, []
    paths = [ts_path]
    ts_proj = (*_EAVS_TOPIC_TS_KEY_COLS, *ts_columns) if ts_columns is not None else None
    ts = _read_parquet_projected(ts_path, ts_proj)
    sent_path = base / "cleaned" / "timeseries_sentinels.parquet"
    sent: pd.DataFrame | None = None
    if sent_path.is_file():
        paths.append(sent_path)
        sent_proj = (*_EAVS_SENT_KEY_COLS, *sent_columns) if sent_columns is not None else None
        sent = _read_parquet_projected(sent_path, sent_proj)
    return ts, sent, paths


def _topic_years(ts: pd.DataFrame, *, min_year: int) -> tuple[int, ...]:
    if ts.empty or "Year" not in ts.columns:
        return ()
    return tuple(
        sorted(
            {
                int(y)
                for y in pd.to_numeric(ts["Year"], errors="coerce").dropna().tolist()
                if int(y) >= min_year
            }
        )
    )


def _pairwise_ratio_rate(
    valid_ts: pd.DataFrame,
    group_keys: list[str],
    num_col: str,
    den_col: str,
    *,
    out_col: str,
    scale: float = 1.0,
    return_exclusions: bool = False,
) -> pd.DataFrame | tuple[pd.DataFrame, pd.DataFrame]:
    """Compute county ratio ``scale * sum(N)/sum(D)`` on pairwise non-null ``N >= 0, D > 0``."""
    empty_rate = pd.DataFrame(columns=[*group_keys, out_col])
    empty_excl = pd.DataFrame(columns=group_keys)
    if valid_ts.empty or num_col not in valid_ts.columns or den_col not in valid_ts.columns:
        return (empty_rate, empty_excl) if return_exclusions else empty_rate
    num = _num_series(valid_ts, num_col)
    den = _num_series(valid_ts, den_col)
    ok = num.notna() & den.notna() & (den > 0.0) & (num >= 0.0)
    asym_null = num.notna() ^ den.notna()
    zero_den_pos = num.notna() & den.notna() & (den == 0.0) & (num > 0.0)
    work = valid_ts.loc[:, group_keys].copy()
    work["_ok"] = ok.to_numpy(dtype="bool")
    work["_excl"] = (asym_null | zero_den_pos).to_numpy(dtype="bool")
    work["_n"] = 1
    diag = work.groupby(group_keys, as_index=False, sort=True).agg(
        _n_rows=("_n", "sum"),
        _n_ok=("_ok", "sum"),
        _has_excl=("_excl", "any"),
    )
    excl_df = diag.loc[
        (diag["_n_rows"] > 1) & diag["_has_excl"] & (diag["_n_ok"] > 0), group_keys
    ].reset_index(drop=True)
    if not ok.any():
        return (empty_rate, excl_df) if return_exclusions else empty_rate
    sub = valid_ts.loc[ok, group_keys].copy()
    sub["_n"] = num.loc[ok].to_numpy(dtype="float64")
    sub["_d"] = den.loc[ok].to_numpy(dtype="float64")
    agg = sub.groupby(group_keys, as_index=False, sort=True)[["_n", "_d"]].sum()
    agg[out_col] = scale * safe_rate(agg["_n"], agg["_d"])
    rate_out = agg.loc[:, [*group_keys, out_col]]
    return (rate_out, excl_df) if return_exclusions else rate_out


def _sum_min1(series: pd.Series) -> float:
    valid = pd.to_numeric(series, errors="coerce").dropna()
    if valid.empty:
        return float("nan")
    return float(valid.sum())


def _agg_cvr_with_strict_uo(
    df: pd.DataFrame,
    group_keys: Sequence[str],
    *,
    under_col: str,
    over_col: str,
    resid_col: str,
    out_under_col: str | None = None,
    out_over_col: str | None = None,
    extra_aggs: Mapping[str, tuple[str, Any]],
) -> pd.DataFrame:
    """Aggregate CVR rows propagating NULL under/overvotes when any resid>0 row is incomplete."""
    work = df.copy()
    u_s = _num_series(work, under_col)
    o_s = _num_series(work, over_col)
    r_s = _num_series(work, resid_col)
    work["_uo_incomplete"] = ((r_s > 0.0).fillna(False) & (u_s.isna() | o_s.isna())).to_numpy(
        dtype="bool"
    )
    agg = work.groupby(list(group_keys), as_index=False).agg(
        **extra_aggs,
        _u_sum=(under_col, _sum_min1),
        _o_sum=(over_col, _sum_min1),
        _uo_inc=("_uo_incomplete", "any"),
    )
    inc = agg["_uo_inc"].fillna(False).to_numpy(dtype="bool")
    dst_u = out_under_col or under_col
    dst_o = out_over_col or over_col
    agg[dst_u] = agg["_u_sum"].mask(inc, np.nan)
    agg[dst_o] = agg["_o_sum"].mask(inc, np.nan)
    return agg.drop(columns=["_u_sum", "_o_sum", "_uo_inc"])


_GEN_ELECTION_RE = re.compile(
    r"(?:^|[\s_\-])gen(?:eral)?(?:$|[\s_\-])|(?:\d{2,4})ge?\b|\bnov(?:ember)?\b",
    re.IGNORECASE,
)
_NON_GEN_ELECTION_RE = re.compile(
    r"(?:^|[\s_\-])prim(?:ary)?(?:$|[\s_\-])|(?:\d{2,4})pe?\b|\brunoff\b|\bppp\b|\bspecial\b",
    re.IGNORECASE,
)
_RACE_SUMMARY_TOKENS: frozenset[str] = frozenset(
    {
        "all",
        "all races",
        "all voters",
        "county total",
        "grand total",
        "statewide total",
        "subtotal",
        "total",
        "total voters",
    }
)


def _filter_general_election(
    df: pd.DataFrame,
    *,
    year_candidates: Sequence[str] = ("Year", "year"),
    label_candidates: Sequence[str] = (
        "election_type",
        "election_label",
        "election_code",
        "election_id",
        "election_name",
    ),
) -> pd.DataFrame:
    """Keep General rows per ``Year`` when present (avoids Primary+General double-count)."""
    if df.empty:
        return df
    present_labels = [c for c in label_candidates if c in df.columns]
    if not present_labels:
        return df

    work = df.copy()
    years = _safe_year_col(work, year_candidates)
    combined_label = work[present_labels[0]].astype("string").fillna("")
    for c in present_labels[1:]:
        combined_label = combined_label + " " + work[c].astype("string").fillna("")
    is_gen = combined_label.str.contains(_GEN_ELECTION_RE, na=False)
    is_non_gen = combined_label.str.contains(_NON_GEN_ELECTION_RE, na=False)
    pure_gen = is_gen & (~is_non_gen)

    keep_mask = pd.Series(True, index=work.index, dtype="bool")
    for yr in years.dropna().unique().tolist():
        yr_mask = years == yr
        if (yr_mask & pure_gen).any():
            keep_mask.loc[yr_mask] = pure_gen.loc[yr_mask]
        elif (yr_mask & (~is_non_gen)).any() and (yr_mask & is_non_gen).any():
            keep_mask.loc[yr_mask] = ~is_non_gen.loc[yr_mask]
    return work.loc[keep_mask].reset_index(drop=True)


def _classify_county_geo_reporting_grain(grp: pd.DataFrame) -> str:
    """Classify a county-year EAVS group's native reporting grain."""
    if "geo_resolution" in grp.columns:
        res_vals = {
            str(v).strip().lower()
            for v in grp["geo_resolution"].dropna().tolist()
            if str(v).strip()
        }
        if res_vals:
            if "municipal_board" in res_vals:
                return "county_and_board"
            if res_vals.issubset({"municipality_single_county", "multi_county", "municipality"}):
                return "municipality"
            if "municipality_single_county" in res_vals and "county" in res_vals:
                return "county_and_board"
            return "county"
    # Fallback when synthetic fixtures omit eavs_geo_bridge.geo_resolution.
    st_vals = {
        str(v).strip().upper() for v in grp["State_Abbr"].dropna().tolist() if str(v).strip()
    }
    if st_vals and st_vals.issubset(_SUBCOUNTY_VCU_STATES) and "FIPSCode" in grp.columns:
        fips_vals = [str(v).strip() for v in grp["FIPSCode"].dropna().tolist() if str(v).strip()]
        if fips_vals and all(len(f) == 10 and f[5:] != "00000" for f in fips_vals):
            return "municipality"
    return "county"


def _build_eavs_county_spine_with_rows(
    data_dir: Path,
    numeric_cols: Sequence[str],
    *,
    extra_cols: Collection[str] = (),
    mask_vt_shift: bool = False,
    preloaded: tuple[pd.DataFrame, list[Path]] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, list[Path]]:
    """Aggregate Core EAVS timeseries to unique ``(Year, State_Abbr, county_fips_2022)`` grain.

    Returns ``(county_spine_df, valid_jurisdiction_rows_df, core_paths)`` so callers like
    Mart 2 & Mart 3 can compute pairwise-matched strict-binomial rates directly from
    jurisdiction rows without re-reading ``timeseries.parquet``. When ``mask_vt_shift=True``,
    quarantines ``VT_S_TOWN_FIPS_SHIFT`` cycles (2014/2016/2020/2024 VT) by masking every
    ``eavs_{c}`` column on ``out`` and every ``c`` in ``numeric_cols`` on ``valid`` to ``NaN``.
    """
    if preloaded is not None:
        ts, core_paths = preloaded[0], list(preloaded[1])
    else:
        ts, core_paths = _load_eavs_timeseries_with_bridge(
            data_dir,
            columns=(*numeric_cols, "regist_tot", "turnout_tot", *extra_cols),
        )
    group_keys = ["Year", "State_Abbr", "county_fips_2022"]
    ts_has_yr_st = ts.loc[ts["Year"].notna() & ts["State_Abbr"].notna()].copy()
    valid = ts_has_yr_st.loc[ts_has_yr_st["county_fips_2022"].notna()].copy()
    if valid.empty:
        cols = [
            "Year",
            "State_Abbr",
            "county_fips_2022",
            "county_fips_2020",
            "eavs_jurisdiction_count",
            "is_partial_county_reporting",
            "dropped_muni_voter_share",
            "county_rollup_completeness_tier",
            "has_upstream_errata_flag",
            "geo_reporting_grain",
            "is_statistical_county_rollup",
            "excluded_errata_voter_share",
            *[f"eavs_{c}" for c in numeric_cols],
        ]
        return pd.DataFrame(columns=cols), valid, core_paths

    for col in numeric_cols:
        valid[col] = _num_series(valid, col)

    err_idx = _load_errata_index()
    if mask_vt_shift and err_idx.vt_shift_state_years:
        vt_valid_mask = _row_key_mask(valid, state_year_keys=err_idx.vt_shift_state_years)
        if vt_valid_mask.any():
            for col in numeric_cols:
                valid[col] = valid[col].mask(vt_valid_mask, np.nan)

    # State-year share of voters/rows excluded from county spine due to null county_fips_2022
    # (e.g. WI multi-county MCDs or unmapped municipalities).
    ts_has_yr_st["_is_dropped"] = ts_has_yr_st["county_fips_2022"].isna()
    weight_basis_col = (
        "regist_tot"
        if "regist_tot" in ts_has_yr_st.columns
        else ("turnout_tot" if "turnout_tot" in ts_has_yr_st.columns else None)
    )
    if weight_basis_col is not None:
        ts_has_yr_st["_wt"] = (
            _num_series(ts_has_yr_st, weight_basis_col).fillna(0.0).clip(lower=0.0)
        )
    else:
        ts_has_yr_st["_wt"] = 1.0
    ts_has_yr_st["_drop_wt"] = np.where(ts_has_yr_st["_is_dropped"], ts_has_yr_st["_wt"], 0.0)
    ts_has_yr_st["_drop_cnt"] = ts_has_yr_st["_is_dropped"].astype("float64")
    st_drop = ts_has_yr_st.groupby(["Year", "State_Abbr"], as_index=False, sort=True).agg(
        _tot_wt=("_wt", "sum"),
        _drop_wt=("_drop_wt", "sum"),
        _tot_cnt=("Year", "size"),
        _drop_cnt=("_drop_cnt", "sum"),
    )
    st_drop["dropped_muni_voter_share"] = np.where(
        st_drop["_tot_wt"] > 0.0,
        st_drop["_drop_wt"] / np.maximum(st_drop["_tot_wt"], 1e-12),
        st_drop["_drop_cnt"] / np.maximum(st_drop["_tot_cnt"].astype("float64"), 1.0),
    )

    # Never collapse multi-legacy-county CT Planning Regions via lossy .first(): emit null when
    # >1 distinct county_fips_2020 maps into one county_fips_2022, and never fill CT PRs with self.
    def _exact_unique_2020(s: pd.Series) -> object:
        vals = sorted({str(v) for v in s.dropna().tolist() if str(v).strip()})
        return vals[0] if len(vals) == 1 else pd.NA

    meta_agg = valid.groupby(group_keys, as_index=False, sort=True).agg(
        county_fips_2020=("county_fips_2020", _exact_unique_2020),
        eavs_jurisdiction_count=("Year", "size"),
    )
    grain_rows = [
        {
            "Year": key[0],
            "State_Abbr": key[1],
            "county_fips_2022": key[2],
            "geo_reporting_grain": _classify_county_geo_reporting_grain(grp),
        }
        for key, grp in valid.groupby(group_keys, sort=True)
    ]
    grain_df = pd.DataFrame(grain_rows)
    meta_agg = meta_agg.merge(grain_df, on=group_keys, how="left")
    meta_agg["geo_reporting_grain"] = (
        meta_agg["geo_reporting_grain"].astype("string").fillna("county")
    )
    meta_agg["is_statistical_county_rollup"] = (
        meta_agg["geo_reporting_grain"] == "municipality"
    ).astype("bool")

    is_ct_pr = meta_agg["county_fips_2022"].astype("string").isin(_CT_PLANNING_REGION_FIPS)
    meta_agg["county_fips_2020"] = meta_agg["county_fips_2020"].where(
        meta_agg["county_fips_2020"].notna() | is_ct_pr,
        meta_agg["county_fips_2022"],
    )

    # Detect within-county partial reporting across multi-jurisdiction MCD counties.
    num_list = list(numeric_cols)
    nn_counts = valid.groupby(group_keys, as_index=False, sort=True)[num_list].count()
    tot_j = meta_agg["eavs_jurisdiction_count"].to_numpy(dtype="int64")
    partial_intra = np.zeros(len(meta_agg), dtype=bool)
    for col in num_list:
        c_nn = nn_counts[col].to_numpy(dtype="int64")
        partial_intra |= (tot_j > 1) & (c_nn > 0) & (c_nn < tot_j)

    num_agg = (
        valid.groupby(group_keys, as_index=False, sort=True)[num_list]
        .sum(min_count=1)
        .rename(columns={c: f"eavs_{c}" for c in num_list})
    )
    out = meta_agg.merge(num_agg, on=group_keys, how="inner")
    out = out.merge(
        st_drop[["Year", "State_Abbr", "dropped_muni_voter_share"]],
        on=["Year", "State_Abbr"],
        how="left",
    )
    out["dropped_muni_voter_share"] = out["dropped_muni_voter_share"].fillna(0.0).clip(0.0, 1.0)
    dropped_share = out["dropped_muni_voter_share"].to_numpy(dtype="float64")
    out["is_partial_county_reporting"] = partial_intra | (dropped_share > 0.0)
    tier_arr = np.where(
        dropped_share >= 0.05,
        "partial_dropped_mcds_material",
        np.where(
            dropped_share > 0.0,
            "partial_dropped_mcds_minor",
            np.where(partial_intra, "partial_intra_county", "complete"),
        ),
    )
    out["county_rollup_completeness_tier"] = pd.Series(tier_arr, index=out.index, dtype="string")
    out["excluded_errata_voter_share"] = pd.Series(0.0, index=out.index, dtype="float64")
    out["Year"] = out["Year"].astype("int64")
    if mask_vt_shift and err_idx.vt_shift_state_years:
        vt_out_mask = _row_key_mask(out, state_year_keys=err_idx.vt_shift_state_years)
        if vt_out_mask.any():
            for col in numeric_cols:
                out[f"eavs_{col}"] = _num_series(out, f"eavs_{col}").mask(vt_out_mask, np.nan)
    err_mask = _row_key_mask(
        out,
        county_keys=err_idx.all_county_keys,
        state_year_keys=err_idx.all_state_year_keys,
    )
    # Also match exact 10-digit jurisdiction FIPS codes onto CT 2022+ Planning Regions where
    # county_fips_2022 (09110-09190) differs from legacy county prefix FIPSCode[:5] (09001-09015).
    if err_idx.all_juris_fips10_keys and "FIPSCode" in valid.columns:
        v_fips = valid["FIPSCode"].astype("string").str.strip()
        v_yr = pd.to_numeric(valid["Year"], errors="coerce").tolist()
        v_st = valid["State_Abbr"].astype("string").tolist()
        v_fp = v_fips.tolist()
        hit_rows = [
            (
                pd.notna(y_v)
                and pd.notna(s_v)
                and pd.notna(f_v)
                and (int(y_v), str(s_v), str(f_v)) in err_idx.all_juris_fips10_keys
            )
            for y_v, s_v, f_v in zip(v_yr, v_st, v_fp, strict=True)
        ]
        if any(hit_rows):
            hit_co = valid.loc[hit_rows, group_keys].drop_duplicates().assign(_juris_err=True)
            hit_merge = out.loc[:, group_keys].merge(hit_co, on=group_keys, how="left")
            err_mask = err_mask | hit_merge["_juris_err"].eq(True).to_numpy(dtype="bool")
    out["has_upstream_errata_flag"] = pd.Series(
        err_mask.to_numpy(dtype="bool"), index=out.index, dtype="boolean"
    )
    return out.sort_values(group_keys, kind="mergesort").reset_index(drop=True), valid, core_paths


def _build_eavs_county_spine(
    data_dir: Path,
    numeric_cols: Sequence[str],
    *,
    mask_vt_shift: bool = False,
    preloaded: tuple[pd.DataFrame, list[Path]] | None = None,
) -> tuple[pd.DataFrame, list[Path]]:
    """Aggregate Core EAVS timeseries to unique ``(Year, State_Abbr, county_fips_2022)`` grain."""
    out, _, core_paths = _build_eavs_county_spine_with_rows(
        data_dir, numeric_cols, mask_vt_shift=mask_vt_shift, preloaded=preloaded
    )
    return out, core_paths


def _build_eavs_county_2020_spine(
    data_dir: Path,
    numeric_cols: Sequence[str],
    *,
    mask_vt_shift: bool = False,
    preloaded: tuple[pd.DataFrame, list[Path]] | None = None,
) -> tuple[pd.DataFrame, list[Path]]:
    """Aggregate Core EAVS timeseries directly onto ``(Year, State_Abbr, county_fips_2020)``."""
    if preloaded is not None:
        ts, core_paths = preloaded[0], list(preloaded[1])
    else:
        ts, core_paths = _load_eavs_timeseries_with_bridge(data_dir, columns=numeric_cols)
    valid = ts.loc[
        ts["Year"].notna() & ts["State_Abbr"].notna() & ts["county_fips_2020"].notna()
    ].copy()
    if valid.empty:
        cols = [
            "Year",
            "State_Abbr",
            "county_fips_2020",
            "eavs_jurisdiction_count",
            *[f"eavs_{c}" for c in numeric_cols],
        ]
        return pd.DataFrame(columns=cols), core_paths

    for col in numeric_cols:
        valid[col] = _num_series(valid, col)

    err_idx = _load_errata_index()
    if mask_vt_shift and err_idx.vt_shift_state_years:
        vt_valid_mask = _row_key_mask(valid, state_year_keys=err_idx.vt_shift_state_years)
        if vt_valid_mask.any():
            for col in numeric_cols:
                valid[col] = valid[col].mask(vt_valid_mask, np.nan)

    group_keys = ["Year", "State_Abbr", "county_fips_2020"]
    meta_agg = valid.groupby(group_keys, as_index=False, sort=True).agg(
        eavs_jurisdiction_count=("Year", "size"),
    )
    num_agg = (
        valid.groupby(group_keys, as_index=False, sort=True)[list(numeric_cols)]
        .sum(min_count=1)
        .rename(columns={c: f"eavs_{c}" for c in numeric_cols})
    )
    out = meta_agg.merge(num_agg, on=group_keys, how="inner")
    out["Year"] = out["Year"].astype("int64")
    if mask_vt_shift and err_idx.vt_shift_state_years:
        vt_out_mask = _row_key_mask(out, state_year_keys=err_idx.vt_shift_state_years)
        if vt_out_mask.any():
            for col in numeric_cols:
                out[f"eavs_{col}"] = _num_series(out, f"eavs_{col}").mask(vt_out_mask, np.nan)
    return out.sort_values(group_keys, kind="mergesort").reset_index(drop=True), core_paths


def _county_2020_to_2022_bridge_from_ts(ts: pd.DataFrame) -> pd.DataFrame:
    """Extract unique ``(Year, State_Abbr, county_fips_2020, county_fips_2022)`` bridge pairs."""
    valid = ts.loc[
        ts["Year"].notna()
        & ts["State_Abbr"].notna()
        & ts["county_fips_2020"].notna()
        & ts["county_fips_2022"].notna(),
        ["Year", "State_Abbr", "county_fips_2020", "county_fips_2022"],
    ].copy()
    if valid.empty:
        return pd.DataFrame(columns=["Year", "State_Abbr", "county_fips_2020", "county_fips_2022"])
    valid["Year"] = pd.to_numeric(valid["Year"], errors="coerce").astype("Int64")
    valid["State_Abbr"] = valid["State_Abbr"].astype("string")
    valid["county_fips_2020"] = valid["county_fips_2020"].astype("string")
    valid["county_fips_2022"] = valid["county_fips_2022"].astype("string")
    return valid.drop_duplicates().reset_index(drop=True)


def _build_county_2020_to_2022_bridge(data_dir: Path) -> pd.DataFrame:
    """Return unique ``(Year, State_Abbr, county_fips_2020, county_fips_2022)`` bridge pairs."""
    ts, _ = _load_eavs_timeseries_with_bridge(data_dir, columns=())
    return _county_2020_to_2022_bridge_from_ts(ts)


def _build_eavs_state_spine(
    data_dir: Path,
    *,
    preloaded: _PreloadedCoreInputs | None = None,
) -> tuple[pd.DataFrame, list[Path]]:
    """Build Core EAVS ``(Year, State_Abbr)`` spine from ``timeseries`` + ``state_rates``."""
    if preloaded is not None:
        ts, core_paths = preloaded.ts_with_bridge, list(preloaded.ts_bridge_paths)
    else:
        ts, core_paths = _load_eavs_timeseries_with_bridge(data_dir, columns=_STATE_SPINE_TS_COLS)
    base = Path(data_dir).resolve()
    valid = ts.loc[ts["Year"].notna() & ts["State_Abbr"].notna()].copy()

    ts_rows: list[dict[str, Any]] = []
    for (yr, st), grp in valid.groupby(["Year", "State_Abbr"], sort=True):
        yr_int = int(yr)
        n_jur = int(len(grp))
        dre_s = _num_series(grp, "drenovvpat_use") if "drenovvpat_use" in grp.columns else None
        epb_s = _num_series(grp, "epb_use") if "epb_use" in grp.columns else None
        dre_pos: int | object = (
            int((dre_s > 0).fillna(False).sum())
            if (dre_s is not None and int(dre_s.notna().sum()) > 0)
            else pd.NA
        )
        epb_pos: int | object = (
            int((epb_s > 0).fillna(False).sum())
            if (epb_s is not None and int(epb_s.notna().sum()) > 0)
            else pd.NA
        )
        turnout_sum = _sum_min1(grp["turnout_tot"]) if "turnout_tot" in grp.columns else np.nan
        reg_tot_sum = _sum_min1(grp["regist_tot"]) if "regist_tot" in grp.columns else np.nan
        reg_actv_sum = _sum_min1(grp["regist_actv"]) if "regist_actv" in grp.columns else np.nan
        reg_nn = (
            int(_num_series(grp, "regist_tot").notna().sum()) if "regist_tot" in grp.columns else 0
        )
        turn_nn = (
            int(_num_series(grp, "turnout_tot").notna().sum())
            if "turnout_tot" in grp.columns
            else 0
        )
        ts_rows.append(
            {
                "Year": yr_int,
                "State_Abbr": str(st),
                "eavs_jurisdiction_count": n_jur,
                "eavs_county_count": int(grp["county_fips_2022"].dropna().nunique()),
                "eavs_turnout_tot": turnout_sum,
                "eavs_regist_tot": reg_tot_sum,
                "eavs_regist_actv": reg_actv_sum,
                "eavs_regist_jurisdiction_coverage_share": (
                    float(reg_nn) / float(n_jur) if n_jur > 0 else np.nan
                ),
                "eavs_turnout_jurisdiction_coverage_share": (
                    float(turn_nn) / float(n_jur) if n_jur > 0 else np.nan
                ),
                "eavs_is_pre2020_ungated_sum": bool(yr_int < 2020),
                "eavs_turnout_all_zero_flag": bool(
                    pd.notna(turnout_sum) and float(turnout_sum) == 0.0 and n_jur > 0
                ),
                "eavs_regist_all_zero_flag": bool(
                    pd.notna(reg_tot_sum) and float(reg_tot_sum) == 0.0 and n_jur > 0
                ),
                "eavs_paperless_dre_jurisdictions": dre_pos,
                "eavs_epb_jurisdictions": epb_pos,
            }
        )
    if ts_rows:
        spine = pd.DataFrame(ts_rows)
        for _cnt_col in ("eavs_paperless_dre_jurisdictions", "eavs_epb_jurisdictions"):
            spine[_cnt_col] = pd.Series(spine[_cnt_col], dtype="Int64")
    else:
        spine = pd.DataFrame(
            columns=[
                "Year",
                "State_Abbr",
                "eavs_jurisdiction_count",
                "eavs_county_count",
                "eavs_turnout_tot",
                "eavs_regist_tot",
                "eavs_regist_actv",
                "eavs_regist_jurisdiction_coverage_share",
                "eavs_turnout_jurisdiction_coverage_share",
                "eavs_is_pre2020_ungated_sum",
                "eavs_turnout_all_zero_flag",
                "eavs_regist_all_zero_flag",
                "eavs_paperless_dre_jurisdictions",
                "eavs_epb_jurisdictions",
                "has_state_rates",
            ]
        )

    sr_path = base / "processed" / "state_rates.parquet"
    if sr_path.is_file():
        core_paths.append(sr_path)
        sr = _read_parquet_projected(sr_path, _STATE_RATES_SPINE_COLS)
        sr["Year"] = pd.to_numeric(sr["Year"], errors="coerce").astype("Int64")
        sr["State_Abbr"] = normalize_state_abbr(sr["State_Abbr"])
        sr_keep = pd.DataFrame(
            {
                "Year": sr["Year"],
                "State_Abbr": sr["State_Abbr"],
                "eavs_cvap_est": _num_series(sr, "cvap_est"),
                "eavs_registration_rate": _num_series(sr, "registration_rate"),
                "eavs_turnout_rate_registered": _num_series(sr, "turnout_rate"),
                "eavs_turnout_rate_coverage_share": _num_series(sr, "turnout_rate_coverage_share"),
                "eavs_turnout_rate_cvap": _num_series(sr, "turnout_rate_cvap"),
                "eavs_turnout_rate_cvap_coverage_share": _num_series(
                    sr, "turnout_rate_cvap_coverage_share"
                ),
                "eavs_active_registration_rate": _num_series(sr, "active_registration_rate"),
            }
        ).drop_duplicates(subset=["Year", "State_Abbr"], keep="last")
        if spine.empty:
            for col in (
                "eavs_cvap_est",
                "eavs_registration_rate",
                "eavs_turnout_rate_registered",
                "eavs_turnout_rate_coverage_share",
                "eavs_turnout_rate_cvap",
                "eavs_turnout_rate_cvap_coverage_share",
                "eavs_active_registration_rate",
            ):
                spine[col] = pd.Series(dtype="float64")
            spine["has_state_rates"] = pd.Series(dtype="bool")
        else:
            spine = spine.merge(
                sr_keep, on=["Year", "State_Abbr"], how="left", indicator="_sr_match"
            )
            spine["has_state_rates"] = spine.pop("_sr_match").eq("both").astype("bool")
    else:
        spine["eavs_cvap_est"] = np.nan
        spine["eavs_registration_rate"] = np.nan
        spine["eavs_turnout_rate_registered"] = safe_rate(
            spine["eavs_turnout_tot"], spine["eavs_regist_tot"]
        )
        spine["eavs_turnout_rate_coverage_share"] = np.nan
        spine["eavs_turnout_rate_cvap"] = np.nan
        spine["eavs_turnout_rate_cvap_coverage_share"] = np.nan
        spine["eavs_active_registration_rate"] = np.nan
        spine["has_state_rates"] = False

    if not spine.empty:
        spine = spine.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return spine, core_paths


def _left_merge_unique(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    on: Sequence[str],
    indicator: str | None = None,
) -> pd.DataFrame:
    if left.empty or right.empty:
        return left
    key_cols = list(on)
    clean_r = right.dropna(subset=key_cols).drop_duplicates(subset=key_cols, keep="last").copy()
    if clean_r.empty:
        return left
    out_l = left.copy()
    for col in key_cols:
        if col in {"Year", "congress"}:
            out_l[col] = pd.to_numeric(out_l[col], errors="coerce").astype("Int64")
            clean_r[col] = pd.to_numeric(clean_r[col], errors="coerce").astype("Int64")
        else:
            out_l[col] = out_l[col].astype("string")
            clean_r[col] = clean_r[col].astype("string")
    return out_l.merge(
        clean_r,
        on=key_cols,
        how="left",
        indicator=indicator if indicator is not None else False,
    )


def _inner_merge_bridge(
    bridge: pd.DataFrame,
    right: pd.DataFrame,
    *,
    on: Sequence[str],
) -> pd.DataFrame:
    """Inner-join a bitemporal county bridge with dtype-aligned keys (Int64/string)."""
    if bridge.empty or right.empty:
        return pd.DataFrame()
    key_cols = list(on)
    out_l = bridge.copy()
    out_r = right.dropna(subset=key_cols).copy()
    if out_r.empty:
        return pd.DataFrame()
    for col in key_cols:
        if col in {"Year", "congress"}:
            out_l[col] = pd.to_numeric(out_l[col], errors="coerce").astype("Int64")
            out_r[col] = pd.to_numeric(out_r[col], errors="coerce").astype("Int64")
        else:
            out_l[col] = out_l[col].astype("string")
            out_r[col] = out_r[col].astype("string")
    return out_l.merge(out_r, on=key_cols, how="inner")


def _first_present_col(df: pd.DataFrame, candidates: Sequence[str]) -> str | None:
    for c in candidates:
        if c in df.columns:
            return c
    return None


def _load_usda_ers_table(
    tracker: _SourceTracker,
    *,
    measure: Literal["RUCC", "UIC"],
    year: int,
) -> pd.DataFrame | None:
    """Load canonical USDA ERS RUCC/UIC Parquet cleanly by parent dir without basename collision."""
    measure_up = measure.upper()
    label = f"usda_ers_{measure_up.lower()}_{year}"
    exact_hits = sorted(
        (
            p
            for p in tracker.files
            if p.parent.name.upper() == measure_up and p.name.lower() == f"{year}.parquet"
        ),
        key=lambda p: p.as_posix(),
    )
    if exact_hits:
        return tracker._read_and_record(label, exact_hits[-1])
    fallback_pat = f"*{measure_up.lower()}*{year}*.parquet"
    return tracker.load_first(label, (fallback_pat,))


def _attach_usda_ers_covariates(
    df: pd.DataFrame,
    tracker: _SourceTracker,
    *,
    include_uic: bool = False,
) -> pd.DataFrame:
    """Attach USDA ERS RUCC 2023 (and optional UIC 2024) with CT dual-vintage coalescing."""
    if df.empty:
        return df

    def _lookup_series(
        ers_df: pd.DataFrame | None,
        value_col_candidates: Sequence[str],
    ) -> pd.Series | None:
        if ers_df is None or ers_df.empty:
            return None
        val_col = _first_present_col(ers_df, value_col_candidates)
        if val_col is None:
            return None
        fips_s = _safe_county_col(
            ers_df, ("county_fips", "county_fips_2022", "ers_fips_code", "FIPS")
        )
        vals = pd.to_numeric(ers_df[val_col], errors="coerce")
        tbl = (
            pd.DataFrame({"_fips": fips_s, "_val": vals})
            .dropna(subset=["_fips"])
            .drop_duplicates(subset=["_fips"], keep="last")
        )
        if tbl.empty:
            return None
        mapping = dict(zip(tbl["_fips"].tolist(), tbl["_val"].tolist(), strict=True))
        primary = df["county_fips_2022"].astype("string").map(mapping)
        if "county_fips_2020" in df.columns:
            fallback = df["county_fips_2020"].astype("string").map(mapping)
            merged_vals = primary.where(primary.notna(), fallback)
        else:
            merged_vals = primary
        merged_vals = pd.to_numeric(merged_vals, errors="coerce")
        yr_ok = (pd.to_numeric(df["Year"], errors="coerce") >= _ERS_VINTAGE_MIN_YEAR).fillna(False)
        return merged_vals.where(yr_ok, np.nan)

    rucc_df = _load_usda_ers_table(tracker, measure="RUCC", year=2023)
    rucc_s = _lookup_series(rucc_df, ("rural_urban_continuum_code_2023", "RUCC_2023"))
    if rucc_s is not None:
        rucc_valid = rucc_s.where((rucc_s >= 1) & (rucc_s <= 9), np.nan)
        df["ers_rucc_2023"] = rucc_valid
        rural = pd.Series(pd.NA, index=df.index, dtype="boolean")
        has_rucc = rucc_valid.notna()
        rural.loc[has_rucc] = (rucc_valid.loc[has_rucc] >= 4).to_numpy()
        df["ers_rural_flag"] = rural

    if include_uic:
        uic_df = _load_usda_ers_table(tracker, measure="UIC", year=2024)
        uic_s = _lookup_series(uic_df, ("urban_influence_code_2024", "UIC_2024"))
        if uic_s is not None:
            df["ers_uic_2024"] = uic_s.where((uic_s >= 1) & (uic_s <= 12), np.nan)
    return df


def _load_geo_bridge_for_context(base: Path) -> pd.DataFrame | None:
    """Load minimal ``eavs_geo_bridge.parquet`` columns for census_context joins if present."""
    bridge_path = base / "cleaned" / "eavs_geo_bridge.parquet"
    if not bridge_path.is_file():
        return None
    want = (
        "eavs_row_id",
        "Year",
        "State_Abbr",
        "FIPSCode",
        "Jurisdiction_Name",
        "canonical_geo_id",
        "county_fips_2020",
        "county_fips_2022",
        "geo_resolution",
    )
    avail = set(pq.read_schema(bridge_path).names)
    use = [c for c in want if c in avail]
    return pd.read_parquet(bridge_path, columns=use) if use else None


def _load_wi_multicounty_county_vap_shares(
    tracker: _SourceTracker,
    base: Path,
) -> dict[str, tuple[tuple[str, float], ...]]:
    """Return Census 2020 block-VAP county allocation shares for multi-county WI MCDs.

    Keys are 5-digit WI MCD codes (e.g. ``"53000"`` for City of Milwaukee, ``"00100"`` for
    City of Abbotsford). Uses local WI ``precinct_block_weights`` + ``dim_vcu_jurisdiction``
    when staged, with deterministic Census 2020 PL 94-171 fallback shares for VRA Section 203
    covered multi-county WI municipalities so both Tier-A and Tier-C runs remain accurate.
    """
    shares: dict[str, tuple[tuple[str, float], ...]] = dict(
        _WI_SEC203_MULTICOUNTY_VAP_SHARES_FALLBACK
    )
    wi_pbw_path: Path | None = None
    for part_dir in (
        "precinct_block_weights_2024",
        "precinct_2024_block_weights",
        "precinct_block_weights_2020",
    ):
        for p in tracker.find_partitioned_dir(part_dir):
            if _state_from_hive_parquet_path(p) == "WI":
                wi_pbw_path = p
                break
        if wi_pbw_path is not None:
            break
    if wi_pbw_path is None:
        return shares

    dim_vcu_df = pd.DataFrame()
    dim_vcu_pq = default_dimensions_dir(base) / "dim_vcu_jurisdiction.parquet"
    if dim_vcu_pq.is_file():
        try:
            dim_vcu_df = pd.read_parquet(dim_vcu_pq)
        except Exception:
            dim_vcu_df = pd.DataFrame()
    if dim_vcu_df.empty:
        try:
            dim_vcu_df = build_dim_vcu_jurisdiction(base, extra_roots=tracker.extra_roots)
        except Exception:
            dim_vcu_df = pd.DataFrame()
    if dim_vcu_df.empty or "State_Abbr" not in dim_vcu_df.columns:
        return shares

    vcu_wi = dim_vcu_df.loc[normalize_state_abbr(dim_vcu_df["State_Abbr"]) == "WI"].copy()
    if "is_sub_county_vcu" in vcu_wi.columns:
        vcu_wi = vcu_wi.loc[
            vcu_wi["is_sub_county_vcu"].astype("boolean").fillna(False).astype(bool)
        ].copy()
    if vcu_wi.empty:
        return shares

    if "is_multi_county_vcu" in vcu_wi.columns:
        mc_cids = set(
            vcu_wi.loc[
                vcu_wi["is_multi_county_vcu"].astype("boolean").fillna(False).astype(bool),
                "canonical_geo_id",
            ]
            .dropna()
            .astype(str)
            .tolist()
        )
    else:
        mc_cids = set(
            vcu_wi.loc[vcu_wi["county_fips_2022"].isna(), "canonical_geo_id"]
            .dropna()
            .astype(str)
            .tolist()
        )
    if not mc_cids:
        return shares

    try:
        wi_pbw = _read_parquet_projected(
            wi_pbw_path,
            (
                "election_year",
                "State_Abbr",
                "county_fips_2022",
                "county_fips_2020",
                "precinct_id_canonical",
                "precinct_raw",
                "block_vap_2020",
                "block_to_precinct_weight",
                "block_vap20_allocated",
            ),
        )
    except Exception:
        return shares
    if wi_pbw.empty:
        return shares

    co_col = (
        "county_fips_2022"
        if "county_fips_2022" in wi_pbw.columns
        else ("county_fips_2020" if "county_fips_2020" in wi_pbw.columns else None)
    )
    if co_col is None:
        return shares
    if "block_vap20_allocated" in wi_pbw.columns:
        vap_s = pd.to_numeric(wi_pbw["block_vap20_allocated"], errors="coerce").astype("float64")
    elif {"block_vap_2020", "block_to_precinct_weight"}.issubset(wi_pbw.columns):
        vap_s = pd.to_numeric(wi_pbw["block_vap_2020"], errors="coerce").astype(
            "float64"
        ) * pd.to_numeric(wi_pbw["block_to_precinct_weight"], errors="coerce").astype("float64")
    else:
        return shares

    mapped_cids = _map_state_pbw_to_vcu("WI", wi_pbw, vcu_wi)
    co_norm = normalize_county_fips(wi_pbw[co_col])
    ok = mapped_cids.isin(mc_cids) & co_norm.notna() & np.isfinite(vap_s) & (vap_s > 0.0)
    if not ok.any():
        return shares

    work = pd.DataFrame(
        {
            "cid": mapped_cids.loc[ok].astype(str),
            "co": co_norm.loc[ok].astype(str),
            "vap": vap_s.loc[ok].to_numpy(dtype="float64"),
        }
    )
    agg = work.groupby(["cid", "co"], as_index=False, sort=True)["vap"].sum()
    for cid_val, grp in agg.groupby("cid", sort=True):
        cid_s = str(cid_val)
        mcd5 = (
            cid_s[3:]
            if cid_s.startswith("WI_") and len(cid_s) == 8 and cid_s[3:].isdigit()
            else (cid_s if len(cid_s) == 5 and cid_s.isdigit() else None)
        )
        if not mcd5:
            continue
        tot_v = float(grp["vap"].sum())
        if tot_v <= 0.0:
            continue
        pairs = tuple(
            (str(co_v), float(v_v) / tot_v)
            for co_v, v_v in zip(grp["co"].tolist(), grp["vap"].tolist(), strict=True)
            if float(v_v) > 0.0
        )
        if pairs:
            shares[mcd5] = pairs
    return shares


def _attach_vra_sec203_to_mart_7(
    df: pd.DataFrame,
    valid_ts: pd.DataFrame,
    tracker: _SourceTracker,
    *,
    geo_bridge: pd.DataFrame | None,
    ts_all: pd.DataFrame | None = None,
    data_dir: Path | None = None,
) -> pd.DataFrame:
    """Attach VRA Section 203 county coverage preserving county, CT/NE/WI MCD, and MI rollups."""
    sec203 = tracker.load_first("vra_sec203", ("vra_sec203*.parquet",))
    if sec203 is None or sec203.empty or df.empty or valid_ts.empty:
        return df

    from census_context.sec203 import DEFAULT_DETERMINATION_YEAR, join_sec203_to_eavs

    det_s = (
        pd.to_numeric(sec203["determination_year"], errors="coerce")
        if "determination_year" in sec203.columns
        else pd.Series(DEFAULT_DETERMINATION_YEAR, index=sec203.index)
    )
    det_years = sorted({int(y) for y in det_s.dropna().tolist()})
    if not det_years:
        return df

    source_ts = (
        ts_all.loc[ts_all["Year"].notna() & ts_all["State_Abbr"].notna()].copy()
        if (ts_all is not None and not ts_all.empty)
        else valid_ts
    )
    wi_mc_shares: dict[str, tuple[tuple[str, float], ...]] | None = None

    cycle_years = sorted({int(y) for y in pd.to_numeric(df["Year"], errors="coerce").dropna()})
    agg_rows: list[dict[str, Any]] = []
    for yr in cycle_years:
        eligible = [d for d in det_years if d <= yr]
        if not eligible:
            continue
        d_yr = eligible[-1]
        s203_d = sec203.loc[det_s == d_yr]
        ts_yr = source_ts.loc[source_ts["Year"] == yr].reset_index(drop=True)
        if ts_yr.empty or s203_d.empty:
            continue
        gb_yr = (
            geo_bridge.loc[pd.to_numeric(geo_bridge["Year"], errors="coerce") == yr]
            if (geo_bridge is not None and "Year" in geo_bridge.columns)
            else geo_bridge
        )
        if gb_yr is None and "county_fips_2022" in ts_yr.columns:
            gb_cols = [
                c
                for c in (
                    "eavs_row_id",
                    "Year",
                    "State_Abbr",
                    "FIPSCode",
                    "Jurisdiction_Name",
                    "canonical_geo_id",
                    "county_fips_2020",
                    "county_fips_2022",
                    "geo_resolution",
                )
                if c in ts_yr.columns
            ]
            gb_yr = ts_yr.loc[:, gb_cols].copy()
        joined_yr = join_sec203_to_eavs(
            s203_d, ts_yr, geo_bridge_df=gb_yr, include_all_eavs_cols=False
        ).reset_index(drop=True)
        keys_yr = ts_yr.loc[:, ["Year", "State_Abbr", "county_fips_2022"]].copy()
        keys_yr["_cov"] = joined_yr["sec203_covered"].fillna(False).to_numpy(dtype=bool)
        keys_yr["_langs"] = joined_yr["sec203_languages"].astype("string")
        keys_yr["_lvl"] = (
            joined_yr["sec203_coverage_level"].astype("string").str.strip().str.lower()
            if "sec203_coverage_level" in joined_yr.columns
            else pd.Series("none", index=keys_yr.index, dtype="string")
        )
        keys_yr["_sw_cov"] = (
            joined_yr["sec203_statewide_covered"].fillna(False).to_numpy(dtype=bool)
            if "sec203_statewide_covered" in joined_yr.columns
            else np.zeros(len(keys_yr), dtype=bool)
        )
        keys_yr["_co_cov"] = (
            joined_yr["sec203_county_covered"].fillna(False).to_numpy(dtype=bool)
            if "sec203_county_covered" in joined_yr.columns
            else np.zeros(len(keys_yr), dtype=bool)
        )
        keys_yr["_partial_mcd"] = (
            joined_yr["sec203_partial_county_mcd"].fillna(False).to_numpy(dtype=bool)
            if "sec203_partial_county_mcd" in joined_yr.columns
            else np.zeros(len(keys_yr), dtype=bool)
        )
        keys_yr["_partial_mcds"] = (
            joined_yr["sec203_partial_county_mcds"].astype("string")
            if "sec203_partial_county_mcds" in joined_yr.columns
            else pd.Series(pd.NA, index=keys_yr.index, dtype="string")
        )
        keys_yr["_reg"] = (
            _num_series(ts_yr, "regist_tot")
            if "regist_tot" in ts_yr.columns
            else pd.Series(np.nan, index=keys_yr.index, dtype="float64")
        )

        # Allocate multi-county WI municipalities (e.g. City of Milwaukee 55-53000 & City of
        # Abbotsford 55-00100, which carry county_fips_2022 = <NA> in EAVS) onto their
        # constituent counties by Census 2020 block VAP so covered MCDs and voter shares are
        # never dropped by groupby(["State_Abbr", "county_fips_2022"]).
        unassigned_wi_mask = keys_yr["county_fips_2022"].isna() & (
            keys_yr["State_Abbr"].astype("string").str.upper() == "WI"
        )
        if unassigned_wi_mask.any():
            if wi_mc_shares is None:
                wi_mc_shares = _load_wi_multicounty_county_vap_shares(
                    tracker, data_dir if data_dir is not None else tracker.data_dir
                )
            alloc_rows: list[dict[str, Any]] = []
            fips_col = (
                ts_yr["FIPSCode"].astype("string").str.strip()
                if "FIPSCode" in ts_yr.columns
                else pd.Series(pd.NA, index=ts_yr.index, dtype="string")
            )
            cid_col = (
                ts_yr["canonical_geo_id"].astype("string").str.strip()
                if "canonical_geo_id" in ts_yr.columns
                else pd.Series(pd.NA, index=ts_yr.index, dtype="string")
            )
            for idx in keys_yr.index[unassigned_wi_mask].tolist():
                f_val = clean_opt_str_scalar(fips_col.iat[idx])
                c_val = clean_opt_str_scalar(cid_col.iat[idx])
                mcd5: str | None = None
                if f_val and f_val.isdigit():
                    if len(f_val) == 5:
                        mcd5 = f_val
                    elif len(f_val) == 10 and f_val.startswith("55"):
                        mcd5 = f_val[5:10]
                if (
                    mcd5 is None
                    and c_val
                    and c_val.startswith("WI_")
                    and len(c_val) == 8
                    and c_val[3:].isdigit()
                ):
                    mcd5 = c_val[3:]
                if not mcd5:
                    continue
                county_splits = wi_mc_shares.get(mcd5)
                if not county_splits:
                    continue
                base_rec = keys_yr.loc[idx].to_dict()
                orig_reg = base_rec.get("_reg")
                for co_fips, share in county_splits:
                    if share <= 0.0:
                        continue
                    rec = dict(base_rec)
                    rec["county_fips_2022"] = co_fips
                    rec["_reg"] = (
                        float(orig_reg) * float(share)
                        if (orig_reg is not None and pd.notna(orig_reg))
                        else float("nan")
                    )
                    alloc_rows.append(rec)
            keys_yr = keys_yr.loc[keys_yr["county_fips_2022"].notna()].copy()
            if alloc_rows:
                alloc_df = pd.DataFrame(alloc_rows, columns=keys_yr.columns)
                for col_name, col_dtype in keys_yr.dtypes.items():
                    alloc_df[col_name] = alloc_df[col_name].astype(col_dtype)
                keys_yr = pd.concat([keys_yr, alloc_df], ignore_index=True)

        for (st_val, cfips_val), grp in keys_yr.groupby(
            ["State_Abbr", "county_fips_2022"], sort=True
        ):
            langs: set[str] = set()
            for raw_l in grp["_langs"].dropna().tolist():
                for tok in str(raw_l).split(";"):
                    clean_tok = tok.strip()
                    if clean_tok:
                        langs.add(clean_tok)
            covered = bool(grp["_cov"].any()) and bool(langs)
            if not covered:
                sec_scope = "none"
                mcd_cnt = 0
                vap_share: float = 0.0
            else:
                lvls = set(grp["_lvl"].dropna().tolist())
                if bool(grp["_sw_cov"].any()) or "statewide" in lvls:
                    sec_scope = "statewide"
                    mcd_cnt = 0
                    vap_share = 1.0
                elif bool(grp["_co_cov"].any()) or "county" in lvls:
                    sec_scope = "county"
                    mcd_cnt = 0
                    vap_share = 1.0
                elif bool(grp["_partial_mcd"].any()) or "partial_county_mcd" in lvls:
                    sec_scope = "mcd_subset"
                    mcd_names: set[str] = set()
                    for raw_m in grp["_partial_mcds"].dropna().tolist():
                        for tok in str(raw_m).split(";"):
                            clean_m = tok.strip()
                            if clean_m:
                                mcd_names.add(clean_m)
                    mcd_cnt = len(mcd_names) if mcd_names else 1
                    vap_share = float("nan")
                else:
                    sec_scope = "mcd_subset"
                    cov_mask = grp["_cov"].to_numpy(dtype=bool)
                    mcd_cnt = int(cov_mask.sum())
                    reg_s = grp["_reg"]
                    tot_reg_ok = reg_s.notna() & (reg_s >= 0.0)
                    cov_reg_ok = pd.Series(cov_mask, index=grp.index) & tot_reg_ok
                    tot_reg_sum = float(reg_s.loc[tot_reg_ok].sum()) if tot_reg_ok.any() else 0.0
                    if tot_reg_sum > 0.0 and cov_reg_ok.any():
                        cov_reg_sum = float(reg_s.loc[cov_reg_ok].sum())
                        vap_share = max(0.0, min(1.0, cov_reg_sum / tot_reg_sum))
                    else:
                        vap_share = float("nan")
            agg_rows.append(
                {
                    "Year": yr,
                    "State_Abbr": str(st_val),
                    "county_fips_2022": str(cfips_val),
                    "vra_sec203_covered": covered,
                    "vra_sec203_language_count": len(langs) if covered else 0,
                    "vra_sec203_determination_year": d_yr,
                    "vra_sec203_scope": sec_scope,
                    "vra_sec203_covered_mcd_count": mcd_cnt,
                    "vra_sec203_covered_vap_share": vap_share,
                }
            )
    if not agg_rows:
        return df
    return _left_merge_unique(
        df, pd.DataFrame(agg_rows), on=("Year", "State_Abbr", "county_fips_2022")
    )


def _attach_county_cvap_to_mart_7(
    df: pd.DataFrame,
    valid_ts: pd.DataFrame,
    base: Path,
    tracker: _SourceTracker,
    *,
    geo_bridge: pd.DataFrame | None,
    core_paths: list[Path] | None = None,
    preloaded: _PreloadedCoreInputs | None = None,
) -> pd.DataFrame:
    """Attach ACS 5-year county CVAP preserving vintage alignment and WI/VT/partial suppression."""
    cvap_co = tracker.load_first("county_cvap_5yr", ("county_cvap_5yr*.parquet",))
    if cvap_co is None or cvap_co.empty or df.empty or valid_ts.empty:
        return df

    from census_context.cvap_county import (
        CVAP_VINTAGE_GAP_WARN_YEARS,
        _extract_row_acs_end_years,
        join_county_cvap_to_eavs,
    )

    cv = cvap_co.copy()
    if "cvap_5yr_vintage" not in cv.columns:
        cv["cvap_5yr_vintage"] = "2020-2024"
    if "race_schema_vintage" not in cv.columns:
        cv["race_schema_vintage"] = "spd15_1997"
    if "cvap_rounding_grid" not in cv.columns:
        cv["cvap_rounding_grid"] = 1

    acs_end = _extract_row_acs_end_years(cv)
    avail_ends = sorted({int(y) for y in acs_end.dropna().tolist()})
    if not avail_ends:
        return df

    cycle_years = sorted({int(y) for y in pd.to_numeric(df["Year"], errors="coerce").dropna()})
    years_by_vintage: dict[int, list[int]] = {}
    for yr in cycle_years:
        candidates = [ey for ey in avail_ends if abs(yr - ey) <= CVAP_VINTAGE_GAP_WARN_YEARS]
        if not candidates:
            continue
        best_end = min(candidates, key=lambda ey: (abs(yr - ey), 0 if ey >= yr else 1, -ey))
        years_by_vintage.setdefault(best_end, []).append(yr)
    if not years_by_vintage:
        return df

    sent_path = base / "cleaned" / "timeseries_sentinels.parquet"
    sent_df: pd.DataFrame | None = None
    if preloaded is not None and preloaded.sent_raw is not None:
        sent_df = preloaded.sent_raw
        if (
            core_paths is not None
            and preloaded.sent_path is not None
            and preloaded.sent_path not in core_paths
        ):
            core_paths.append(preloaded.sent_path)
    elif sent_path.is_file():
        want_s = (
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "Jurisdiction_Name",
            "regist_tot",
            "regist_actv",
            "turnout_tot",
        )
        avail_s = set(pq.read_schema(sent_path).names)
        use_s = [c for c in want_s if c in avail_s]
        if use_s:
            sent_df = pd.read_parquet(sent_path, columns=use_s)
            if core_paths is not None and sent_path not in core_paths:
                core_paths.append(sent_path)

    eff_bridge = geo_bridge
    if eff_bridge is None and "county_fips_2022" in valid_ts.columns:
        gb_cols = [
            c
            for c in (
                "eavs_row_id",
                "Year",
                "State_Abbr",
                "FIPSCode",
                "Jurisdiction_Name",
                "county_fips_2022",
                "geo_resolution",
            )
            if c in valid_ts.columns
        ]
        eff_bridge = valid_ts.loc[:, gb_cols].copy()

    cvap_frames: list[pd.DataFrame] = []
    for end_yr, yrs_for_v in sorted(years_by_vintage.items()):
        cv_v = cv.loc[acs_end == end_yr].drop_duplicates(subset=["county_fips_2022"], keep="last")
        if cv_v.empty:
            continue
        vint_vals = clean_opt_str(cv_v["cvap_5yr_vintage"]).dropna()
        vint_label = str(vint_vals.iloc[0]) if not vint_vals.empty else pd.NA
        joined_cv = join_county_cvap_to_eavs(
            cv_v,
            valid_ts,
            eff_bridge,
            sentinels_df=sent_df,
            year=tuple(yrs_for_v),
        )
        if joined_cv.empty:
            continue
        matched = joined_cv.loc[joined_cv["cvap_5yr_est"].notna()].copy()
        if matched.empty:
            continue
        cvap_frames.append(
            pd.DataFrame(
                {
                    "Year": pd.to_numeric(matched["Year"], errors="coerce").astype("Int64"),
                    "State_Abbr": normalize_state_abbr(matched["State_Abbr"]),
                    "county_fips_2022": _safe_county_col(matched, ("county_fips_2022",)),
                    "county_cvap_5yr_est": pd.to_numeric(
                        matched["cvap_5yr_est"], errors="coerce"
                    ).astype("float64"),
                    "county_cvap_5yr_moe": pd.to_numeric(
                        matched["cvap_5yr_moe"], errors="coerce"
                    ).astype("float64"),
                    "county_cvap_high_moe_flag": matched["cvap_high_moe_flag"].astype("boolean"),
                    "county_cvap_suppression_reason": clean_opt_str(
                        matched["county_rate_suppressed_reason"]
                    ),
                    "county_cvap_5yr_vintage": pd.Series(
                        vint_label, index=matched.index, dtype="string"
                    ),
                }
            )
        )
    if not cvap_frames:
        return df
    cvap_all = pd.concat(cvap_frames, ignore_index=True)
    return _left_merge_unique(df, cvap_all, on=("Year", "State_Abbr", "county_fips_2022"))


# ---------------------------------------------------------------------------
# Mart 1: Turnout & Residual Votes
# ---------------------------------------------------------------------------


def build_mart_1_turnout_residual_votes(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 1: EAVS turnout + UF VEP + MIT EPI + FEC + MEDSL Pres/Senate residual votes."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    df, core_paths = _build_eavs_state_spine(base, preloaded=_preloaded)

    # 1. UF Election Lab VEP Turnout
    uf = tracker.load_first("uf_vep", ("uf_vep_turnout*.parquet",))
    if uf is not None and not uf.empty:
        uf_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(uf),
                "State_Abbr": _safe_state_col(uf),
                "uf_vep": _num_series(uf, "vep"),
                "uf_vap": _num_series(uf, "vap"),
                "uf_total_ballots_counted": _num_series(uf, "total_ballots_counted"),
                "uf_highest_office_votes": _num_series(uf, "highest_office_votes"),
                "uf_vep_turnout_rate": _num_series(uf, "vep_turnout_rate"),
                "uf_vap_turnout_rate": _num_series(uf, "vap_turnout_rate"),
                "uf_ineligible_felons_total": _num_series(uf, "ineligible_felons_total"),
            }
        )
        df = _left_merge_unique(df, uf_sub, on=("Year", "State_Abbr"))

    # 2. MIT Elections Performance Index (EPI)
    epi = tracker.load_first("mit_epi", ("mit_epi_indicators*.parquet",))
    if epi is not None and not epi.empty:
        epi_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(epi),
                "State_Abbr": _safe_state_col(epi),
                "mit_epi_index": _num_series(epi, "epi_index"),
                "mit_epi_release_year": _num_series(epi, "epi_release_year"),
            }
        )
        df = _left_merge_unique(df, epi_sub, on=("Year", "State_Abbr"))

    # 3. FEC Federal Elections state summary
    fec = tracker.load_first("fec_state_summary", ("fec_state_summary*.parquet",))
    if fec is not None and not fec.empty:
        fec_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(fec),
                "State_Abbr": _safe_state_col(fec),
                "fec_pres_total_votes": _num_series(fec, "fec_pres_total_votes"),
                "fec_senate_total_votes": _num_series(fec, "fec_senate_total_votes"),
                "fec_house_total_votes": _num_series(fec, "fec_house_total_votes"),
                "fec_highest_office_votes": _num_series(fec, "fec_highest_office_votes"),
                "fec_pres_margin_pct": _num_series(fec, "margin_pct"),
            }
        )
        df = _left_merge_unique(df, fec_sub, on=("Year", "State_Abbr"))

    # 4. MEDSL State Summary (Presidential & US Senate residual vote rates)
    medsl_st = tracker.load_first("medsl_state_summary", ("medsl_state_summary*.parquet",))
    if medsl_st is not None and not medsl_st.empty:
        ms = medsl_st.copy()
        ms["Year"] = _safe_year_col(ms)
        ms["State_Abbr"] = _safe_state_col(ms)
        office_up = (
            ms.get("office", pd.Series("", index=ms.index)).astype("string").str.strip().str.upper()
        )
        if "special" in ms.columns:
            non_spec = ~_bool_series(ms, "special")
        else:
            non_spec = pd.Series(True, index=ms.index)
        if "stage" in ms.columns:
            stage_up = ms["stage"].astype("string").str.strip().str.upper()
            is_gen_stage = stage_up.isin(["GEN", "GENERAL"])
            if is_gen_stage.any():
                non_spec = non_spec & is_gen_stage
        pres = ms.loc[office_up.str.contains("PRES", na=False) & non_spec]
        if not pres.empty:
            p_sub = pd.DataFrame(
                {
                    "Year": pres["Year"],
                    "State_Abbr": pres["State_Abbr"],
                    "medsl_pres_total_votes": _num_series(pres, "total_votes"),
                    "medsl_pres_residual_votes": _num_series(pres, "residual_votes"),
                    "medsl_pres_residual_vote_rate": _num_series(pres, "residual_vote_rate"),
                    "medsl_pres_margin_pct": _num_series(pres, "margin_pct"),
                }
            )
            df = _left_merge_unique(df, p_sub, on=("Year", "State_Abbr"))
        sen = ms.loc[office_up.str.contains("SENATE", na=False) & non_spec]
        if not sen.empty:
            s_sub = pd.DataFrame(
                {
                    "Year": sen["Year"],
                    "State_Abbr": sen["State_Abbr"],
                    "medsl_senate_total_votes": _num_series(sen, "total_votes"),
                    "medsl_senate_residual_votes": _num_series(sen, "residual_votes"),
                    "medsl_senate_residual_vote_rate": _num_series(sen, "residual_vote_rate"),
                }
            )
            df = _left_merge_unique(df, s_sub, on=("Year", "State_Abbr"))

    # 5. Existing MEDSL County Presidential enriched table (state rollup)
    medsl_co = tracker.load_first("eavs_medsl_presidential", ("eavs_medsl_presidential.parquet",))
    if medsl_co is not None and not medsl_co.empty:
        mc = medsl_co.copy()
        mc["Year"] = _safe_year_col(mc)
        mc["State_Abbr"] = _safe_state_col(mc)
        matched = (
            _bool_series(mc, "medsl_matched")
            if "medsl_matched" in mc.columns
            else pd.Series(True, index=mc.index)
        )
        vote_col = _first_present_col(
            mc, ("total_pres_votes", "medsl_totalvotes", "totalvotes", "pres_total_votes")
        )
        mc["_matched_int"] = matched.astype("int64")
        mc["_votes"] = _num_series(mc, vote_col) if vote_col else np.nan
        mc["_blanks_folded"] = (
            _bool_series(mc, "medsl_blanks_folded_into_other_flag")
            if "medsl_blanks_folded_into_other_flag" in mc.columns
            else pd.Series(False, index=mc.index, dtype="bool")
        )
        mc_agg = (
            mc.dropna(subset=["Year", "State_Abbr"])
            .groupby(["Year", "State_Abbr"], as_index=False)
            .agg(
                medsl_county_matched_jurisdictions=("_matched_int", "sum"),
                medsl_county_pres_total_votes=("_votes", _sum_min1),
                _medsl_blanks_folded=("_blanks_folded", "any"),
            )
        )
        df = _left_merge_unique(df, mc_agg, on=("Year", "State_Abbr"))

    # 6. Sentencing Project Locked Out (state-year felony disenfranchisement, unique 1:1 pivot)
    sp_df = tracker.load_first(
        "sentencing_project_locked_out", ("sentencing_project_locked_out*.parquet",)
    )
    if sp_df is not None and not sp_df.empty:
        sp_piv = _pivot_sentencing_project(sp_df)
        if not sp_piv.empty:
            sp_m1 = sp_piv.loc[
                :,
                [
                    "Year",
                    "State_Abbr",
                    "felony_disenfranchised_total",
                    "felony_disenfranchised_pct_vep",
                    "felony_disenfranchisement_category",
                    "felony_disenfranchised_black",
                    "felony_disenfranchised_latino",
                ],
            ]
            df = _left_merge_unique(df, sp_m1, on=("Year", "State_Abbr"))

    # 7. FVAP PEVS UOCAVA survey summary (separate national cycle totals vs state LEO counts)
    fvap_df = tracker.load_first("fvap_pevs_uocava", ("fvap_pevs_uocava*.parquet",))
    if fvap_df is not None and not fvap_df.empty:
        fvap_cycle, fvap_state = _summarize_fvap_pevs_uocava(fvap_df)
        if not fvap_cycle.empty:
            df = _left_merge_unique(df, fvap_cycle, on=("Year",))
        if not fvap_state.empty:
            df = _left_merge_unique(df, fvap_state, on=("Year", "State_Abbr"))

    # 8. Coverage-gated EAVS UOCAVA & Same-Day Registration (SDR) state-cycle metrics (2020+)
    ts_raw, sent_raw, topic_paths = _load_eavs_ts_and_sentinels(
        base,
        ts_columns=_MART1_TOPIC_TS_COLS,
        sent_columns=_MART1_TOPIC_SENT_COLS,
        preloaded=_preloaded,
    )
    for p in topic_paths:
        if p not in core_paths:
            core_paths.append(p)
    yrs_2020_plus = _topic_years(ts_raw, min_year=2020)
    if yrs_2020_plus:
        uoc_df, _ = compute_uocava_metrics(ts_raw, sentinels=sent_raw, years=yrs_2020_plus)
        if not uoc_df.empty:
            uoc_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(uoc_df),
                    "State_Abbr": _safe_state_col(uoc_df),
                    "eavs_uocava_trans_tot": _num_series(uoc_df, "trans_tot_clean"),
                    "eavs_uocava_retrn_tot": _num_series(uoc_df, "retrn_tot_clean"),
                    "eavs_uocava_count_tot": _num_series(uoc_df, "count_tot_clean"),
                    "eavs_uocava_rej_tot": _num_series(uoc_df, "rej_tot_clean"),
                    "eavs_uocava_return_rate": _num_series(uoc_df, "uocava_return_rate"),
                    "eavs_uocava_count_rate": _num_series(uoc_df, "uocava_count_rate"),
                    "eavs_uocava_rejection_rate": _num_series(uoc_df, "uocava_rejection_rate"),
                    "eavs_uocava_late_rejection_share": _num_series(
                        uoc_df, "uocava_late_rejection_share"
                    ),
                    "eavs_uocava_signature_rejection_share": _num_series(
                        uoc_df, "uocava_signature_rejection_share"
                    ),
                    "eavs_fpca_rejection_rate": _num_series(uoc_df, "fpca_rejection_rate"),
                    "eavs_uocava_structural_quarantine_flag": _nullable_bool_series(
                        uoc_df, "uocava_structural_quarantine_flag"
                    ),
                    "eavs_uocava_rate_exceeds_one_flag": _nullable_bool_series(
                        uoc_df, "uocava_rate_exceeds_one_flag"
                    ),
                    "eavs_uocava_cross_item_anomaly_count": _num_series(
                        uoc_df, "uocava_cross_item_anomaly_count"
                    ),
                }
            )
            df = _left_merge_unique(df, uoc_sub, on=("Year", "State_Abbr"))

        sdr_df = compute_sdr_metrics(ts_raw, sentinels=sent_raw, years=yrs_2020_plus)
        if not sdr_df.empty:
            sdr_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(sdr_df),
                    "State_Abbr": _safe_state_col(sdr_df),
                    "eavs_sdr_tot": _num_series(sdr_df, "sdr_tot"),
                    "eavs_sdr_share_of_turnout": _num_series(sdr_df, "sdr_share_of_turnout"),
                    "eavs_sdr_election_day_share": _num_series(sdr_df, "sdr_election_day_share"),
                    "eavs_sdr_non_election_day_share": _num_series(
                        sdr_df, "sdr_non_election_day_share"
                    ),
                    "eavs_sdr_rate_exceeds_one_flag": _nullable_bool_series(
                        sdr_df, "sdr_rate_exceeds_one_flag"
                    ),
                }
            )
            df = _left_merge_unique(df, sdr_sub, on=("Year", "State_Abbr"))

    # Derived diagnostic ratios (safe division; nullable boolean preserves NA when rate is NULL)
    act_reg_rate = _num_series(df, "eavs_active_registration_rate")
    act_reg_gt1 = pd.Series(pd.NA, index=df.index, dtype="boolean")
    act_reg_gt1.loc[act_reg_rate.notna()] = (
        act_reg_rate.loc[act_reg_rate.notna()] > 1.0
    ).to_numpy()
    df["eavs_active_registration_rate_exceeds_one_flag"] = act_reg_gt1
    df["eavs_vs_uf_ballots_ratio"] = safe_rate(
        _num_series(df, "eavs_turnout_tot"), _num_series(df, "uf_total_ballots_counted")
    )
    df["eavs_cvap_vs_uf_vep_turnout_gap"] = _num_series(df, "eavs_turnout_rate_cvap") - _num_series(
        df, "uf_vep_turnout_rate"
    )
    df["eavs_vs_fec_highest_office_ratio"] = safe_rate(
        _num_series(df, "eavs_turnout_tot"), _num_series(df, "fec_highest_office_votes")
    )
    eavs_tot = _num_series(df, "eavs_turnout_tot")
    fec_hi = _num_series(df, "fec_highest_office_votes")
    fec_pres = _num_series(df, "fec_pres_total_votes")
    fec_sen = _num_series(df, "fec_senate_total_votes")
    fec_hou = _num_series(df, "fec_house_total_votes")
    fec_kind = pd.Series(pd.NA, index=df.index, dtype="string")
    has_fec_hi = fec_hi.notna()
    fec_kind = fec_kind.mask(has_fec_hi & (fec_hou == fec_hi).fillna(False), "house")
    fec_kind = fec_kind.mask(has_fec_hi & (fec_sen == fec_hi).fillna(False), "sen")
    fec_kind = fec_kind.mask(has_fec_hi & (fec_pres == fec_hi).fillna(False), "pres")
    df["fec_highest_office_kind"] = fec_kind

    cvap_cov = _num_series(df, "eavs_turnout_rate_cvap_coverage_share")
    turn_all_zero = _bool_series(df, "eavs_turnout_all_zero_flag")
    suppress_fec_resid = (cvap_cov < 0.95).fillna(False) | turn_all_zero
    df["implied_eavs_fec_residual_rate"] = safe_rate(eavs_tot - fec_hi, eavs_tot).mask(
        suppress_fec_resid, np.nan
    )
    df["eavs_vs_medsl_county_ratio"] = safe_rate(
        eavs_tot, _num_series(df, "medsl_county_pres_total_votes")
    )
    _err_idx_m1 = _load_errata_index()
    blanks_from_errata = _row_key_mask(
        df, state_year_keys=_err_idx_m1.medsl_blanks_folded_state_years
    )
    blanks_from_table = (
        _bool_series(df, "_medsl_blanks_folded")
        if "_medsl_blanks_folded" in df.columns
        else pd.Series(False, index=df.index, dtype="bool")
    )
    blanks_folded_mask = blanks_from_errata | blanks_from_table
    df = df.drop(columns=["_medsl_blanks_folded"], errors="ignore")
    df["medsl_blanks_folded_into_other_flag"] = pd.Series(
        blanks_folded_mask.to_numpy(dtype="bool"), index=df.index, dtype="boolean"
    )
    if blanks_folded_mask.any():
        df["eavs_vs_medsl_county_ratio"] = _num_series(df, "eavs_vs_medsl_county_ratio").mask(
            blanks_folded_mask, np.nan
        )
    df["has_upstream_errata_flag"] = pd.Series(
        _row_key_mask(df, state_year_keys=_err_idx_m1.all_state_year_keys).to_numpy(dtype="bool"),
        index=df.index,
        dtype="boolean",
    )
    m1_turnout_mask = _row_key_mask(df, state_year_keys=_err_idx_m1.turnout_errata_state_years)
    if m1_turnout_mask.any():
        for _tcol in (
            "eavs_vs_uf_ballots_ratio",
            "eavs_vs_fec_highest_office_ratio",
            "eavs_vs_medsl_county_ratio",
            "eavs_turnout_rate_registered",
            "eavs_turnout_rate_cvap",
            "eavs_cvap_vs_uf_vep_turnout_gap",
            "implied_eavs_fec_residual_rate",
        ):
            if _tcol in df.columns:
                df[_tcol] = _num_series(df, _tcol).mask(m1_turnout_mask, np.nan)

    # Count non-null external source families actually attached to each state-year row.
    def _any_nn(*cols: str) -> pd.Series:
        out_m = pd.Series(False, index=df.index, dtype="bool")
        for col_name in cols:
            if col_name in df.columns:
                out_m = out_m | df[col_name].notna().to_numpy(dtype="bool")
        return out_m

    src_family_hits = [
        _any_nn("uf_vep", "uf_total_ballots_counted", "uf_vep_turnout_rate"),
        _any_nn("mit_epi_index"),
        _any_nn(
            "fec_highest_office_votes",
            "fec_pres_total_votes",
            "fec_senate_total_votes",
            "fec_house_total_votes",
        ),
        _any_nn("medsl_pres_total_votes", "medsl_senate_total_votes"),
        _any_nn("medsl_county_pres_total_votes")
        | (_num_series(df, "medsl_county_matched_jurisdictions") > 0).fillna(False),
        _any_nn("felony_disenfranchised_total", "felony_disenfranchised_pct_vep"),
        _any_nn("fvap_pevs_national_uocava_records", "fvap_pevs_state_leo_jurisdictions"),
    ]
    df["sources_attached_count"] = sum(m.astype("int64") for m in src_family_hits)

    return _finalize_mart(
        df,
        spec_key="mart_1_turnout_residual_votes",
        schema=MART_1_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 2: Mail Rejection, Curing & Lost Votes (Meredith et al. 2024)
# ---------------------------------------------------------------------------


def _build_me_town_to_county_lookup(
    data_dir: Path,
    *,
    extra_roots: Sequence[Path] = (),
    valid_ts: pd.DataFrame | None = None,
) -> dict[str, str]:
    """Build deterministic Maine municipality -> 5-digit ``county_fips_2022`` map."""
    lookup: dict[str, str] = {}
    vcu_df = pd.DataFrame()
    dim_pq = default_dimensions_dir(Path(data_dir).resolve()) / "dim_vcu_jurisdiction.parquet"
    if dim_pq.is_file():
        try:
            vcu_df = pd.read_parquet(
                dim_pq, columns=["State_Abbr", "Jurisdiction_Name", "county_fips_2022"]
            )
        except Exception:
            vcu_df = pd.DataFrame()
    if vcu_df.empty:
        try:
            vcu_df = build_dim_vcu_jurisdiction(data_dir, extra_roots=extra_roots)
        except Exception:
            vcu_df = pd.DataFrame()
    if not vcu_df.empty and {"State_Abbr", "Jurisdiction_Name", "county_fips_2022"}.issubset(
        vcu_df.columns
    ):
        me_vcu = vcu_df.loc[normalize_state_abbr(vcu_df["State_Abbr"]) == "ME"]
        for nm, fips in zip(
            me_vcu["Jurisdiction_Name"].tolist(),
            _safe_county_col(me_vcu, ("county_fips_2022",)).tolist(),
            strict=True,
        ):
            if pd.notna(nm) and pd.notna(fips) and str(nm).strip():
                lookup[str(nm).strip()] = str(fips)
    if not lookup and valid_ts is not None and not valid_ts.empty:
        if {"State_Abbr", "Jurisdiction_Name", "county_fips_2022"}.issubset(valid_ts.columns):
            me_ts = valid_ts.loc[normalize_state_abbr(valid_ts["State_Abbr"]) == "ME"]
            for nm, fips in zip(
                me_ts["Jurisdiction_Name"].tolist(),
                _safe_county_col(me_ts, ("county_fips_2022",)).tolist(),
                strict=True,
            ):
                if pd.notna(nm) and pd.notna(fips) and str(nm).strip():
                    lookup[str(nm).strip()] = str(fips)
    return lookup


def _collect_state_admin_mail_detail(
    tracker: _SourceTracker,
    *,
    me_town_to_county: Mapping[str, str] | None = None,
) -> pd.DataFrame:
    """Normalize available state mail/cure Parquets onto ``(Year, county_fips_2022)``."""
    frames: list[pd.DataFrame] = []

    def _agg_std(
        df: pd.DataFrame | None,
        *,
        source: str,
        channel: str,
        sent_col: str | None = None,
        ret_col: str | None = None,
        acc_col: str | None = None,
        rej_col: str | None = None,
        cured_col: str | None = None,
    ) -> None:
        if df is None or df.empty:
            return
        w = pd.DataFrame(
            {
                "Year": _safe_year_col(df),
                "county_fips_2022": _safe_county_col(df),
                "sent": _num_series(df, sent_col) if sent_col else np.nan,
                "ret": _num_series(df, ret_col) if ret_col else np.nan,
                "acc": _num_series(df, acc_col) if acc_col else np.nan,
                "rej": _num_series(df, rej_col) if rej_col else np.nan,
                "cured": _num_series(df, cured_col) if cured_col else np.nan,
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if w.empty:
            return
        agg = w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
            state_admin_mail_sent=("sent", _sum_min1),
            state_admin_mail_returned=("ret", _sum_min1),
            state_admin_mail_accepted=("acc", _sum_min1),
            state_admin_mail_rejected=("rej", _sum_min1),
            state_admin_mail_cured=("cured", _sum_min1),
        )
        agg["state_admin_mail_source"] = source
        agg["state_admin_mail_channel"] = channel
        frames.append(agg)

    # CA VoteCal rejections / historical VBM (General election only when Primary & General coexist)
    ca_rej = tracker.load_first(
        "ca_votecal_rejections",
        ("ca_votecal_vbm_rejections*.parquet", "ca_votecal_rejections*.parquet"),
    )
    if ca_rej is not None and not ca_rej.empty:
        ca_rej = _filter_general_election(ca_rej)
    _agg_std(
        ca_rej,
        source="ca_votecal",
        channel="ca_votecal_vbm",
        sent_col="vbm_issued",
        ret_col="vbm_returned",
        acc_col="vbm_accepted",
        rej_col="vbm_rejected",
    )
    # PA DOS mail summary / SURE mail summary (General election only)
    pa_dos = tracker.load_first("pa_dos_mail", ("pa_dos_mail_summary_county*.parquet",))
    if pa_dos is not None and not pa_dos.empty:
        pa_dos = _filter_general_election(pa_dos)
    _agg_std(
        pa_dos,
        source="pa_dos_mail",
        channel="pa_dos_mail",
        sent_col="total_ballots",
        ret_col="returned_ballots",
        acc_col="recorded_ballots",
    )
    if pa_dos is None or pa_dos.empty:
        pa_sure = tracker.load_first("pa_sure_mail", ("pa_sure_mail_summary*.parquet",))
        _agg_std(
            pa_sure,
            source="pa_sure_mail",
            channel="pa_sure_mail",
            sent_col="total_requests",
            ret_col="total_returned",
        )
    # NV VIVID mail curing
    nv_cure = tracker.load_first("nv_vivid_mail_cure", ("nv_vivid_mail_cure*.parquet",))
    _agg_std(
        nv_cure,
        source="nv_vivid",
        channel="nv_vivid_mail_cure",
        sent_col="sent_total",
        ret_col="received_total",
        acc_col="accepted_total",
        rej_col="rejected_total",
        cured_col="successfully_cured_total",
    )
    # UT master aggregated (General; rejected=not_cured+non_curable, cured=challenged-not_cured)
    ut_mail = tracker.load_first("ut_master_aggregated", ("ut_master_aggregated*.parquet",))
    if ut_mail is not None and not ut_mail.empty:
        ut_gen = _filter_general_election(ut_mail)
        not_cured = _num_series(ut_gen, "total_not_cured")
        non_curable = _num_series(ut_gen, "total_rejected_non_curable")
        challenged = _num_series(ut_gen, "total_challenged_ballots")
        has_rej = not_cured.notna() | non_curable.notna()
        ut_gen = ut_gen.copy()
        ut_gen["_ut_rej"] = (not_cured.fillna(0.0) + non_curable.fillna(0.0)).where(has_rej, np.nan)
        ut_gen["_ut_cured"] = (
            (challenged - not_cured)
            .clip(lower=0.0)
            .where(challenged.notna() & not_cured.notna(), np.nan)
        )
        _agg_std(
            ut_gen,
            source="ut_master",
            channel="counted_mail_dropbox",
            acc_col="counted_mail_dropbox",
            rej_col="_ut_rej",
            cured_col="_ut_cured",
        )
    # OR Multnomah return sources
    or_mult = tracker.load_first("or_multnomah_returns", ("or_multnomah_return_sources*.parquet",))
    _agg_std(
        or_mult,
        source="or_multnomah",
        channel="or_multnomah_returns",
        ret_col="ballots_returned",
    )
    # NC absentee agg (strictly general-election MAIL requests; exclude non-returned statuses)
    nc_abs = tracker.load_first("nc_absentee_agg", ("nc_absentee_agg*.parquet",))
    if nc_abs is not None and not nc_abs.empty:
        nc = _filter_general_election(nc_abs).copy()
        if "ballot_req_type" in nc.columns:
            req_type = nc["ballot_req_type"].astype("string").str.upper().str.strip().fillna("")
            nc = nc.loc[req_type == "MAIL"].copy()
        if not nc.empty:
            status = (
                nc.get("ballot_rtn_status", pd.Series("", index=nc.index))
                .astype("string")
                .str.upper()
                .str.strip()
                .fillna("")
            )
            is_acc = status.str.startswith("ACCEPTED", na=False)
            non_ret_statuses = {
                "",
                "UNKNOWN",
                "PENDING",
                "NOT RETURNED",
                "CANCELLED",
                "CANCELED",
                "SPOILED-EV",
                "SPOILED - EV",
                "SPOILED",
                "RETURNED UNDELIVERABLE",
                "UNDELIVERABLE",
                "NOT VOTED",
                "DUPLICATE",
            }
            has_non_ret_tok = status.str.contains(
                r"UNDELIVERABLE|SPOILED|CANCELLED|CANCELED|NOT VOTED|DUPLICATE",
                regex=True,
                na=False,
            )
            is_ret = is_acc | ~(status.isin(non_ret_statuses) | has_non_ret_tok)
            is_cured = is_acc & status.str.contains("CURED", na=False)
            cnt = _num_series(nc, "ballot_count").fillna(0.0)
            nc["_sent"] = cnt
            nc["_ret"] = np.where(is_ret, cnt, 0.0)
            nc["_acc"] = np.where(is_acc, cnt, 0.0)
            nc["_cured"] = np.where(is_cured, cnt, 0.0)
            nc["_rej"] = np.where(is_ret & ~is_acc, cnt, 0.0)
            _agg_std(
                nc,
                source="nc_absentee",
                channel="mail_incl_uocava",
                sent_col="_sent",
                ret_col="_ret",
                acc_col="_acc",
                rej_col="_rej",
                cured_col="_cured",
            )
    # GA absentee county summary
    ga_abs = tracker.load_first("ga_absentee_summary", ("ga_absentee_*county_summary*.parquet",))
    if ga_abs is not None and not ga_abs.empty:
        ga = ga_abs.copy()
        st_s = ga.get("ballot_status", pd.Series("", index=ga.index)).astype("string").str.upper()
        cnt = _num_series(ga, "voter_count").fillna(0.0)
        ga["_sent"] = cnt
        ga["_acc"] = np.where(st_s.str.contains("ACCEPT|^A$", na=False), cnt, 0.0)
        ga["_rej"] = np.where(st_s.str.contains("REJECT|^R$", na=False), cnt, 0.0)
        _agg_std(
            ga,
            source="ga_absentee",
            channel="ga_absentee_summary",
            sent_col="_sent",
            acc_col="_acc",
            rej_col="_rej",
        )
    # OH absentee summary (preserve NULL when ballot_sent / ballot_returned is unobserved)
    oh_abs = tracker.load_first("oh_absentee_summary", ("oh_absentee_summary*.parquet",))
    if oh_abs is not None and not oh_abs.empty:
        oh = oh_abs.copy()
        cnt = _num_series(oh, "record_count")
        sent_b = _nullable_bool_series(oh, "ballot_sent")
        ret_b = _nullable_bool_series(oh, "ballot_returned")
        oh["_sent"] = cnt.where(sent_b.fillna(False), 0.0).where(
            sent_b.notna() & cnt.notna(), np.nan
        )
        oh["_ret"] = cnt.where(ret_b.fillna(False), 0.0).where(ret_b.notna() & cnt.notna(), np.nan)
        _agg_std(
            oh,
            source="oh_absentee",
            channel="oh_absentee_summary",
            sent_col="_sent",
            ret_col="_ret",
        )
    # WI absentee county (exclude statewide total; keep latest as_of_date snapshot per county-year)
    wi_abs = tracker.load_concat("wi_absentee_county", ("wi_absentee_*county*.parquet",))
    if wi_abs is not None and not wi_abs.empty:
        wi = wi_abs.copy()
        if "is_statewide_total" in wi.columns:
            wi = wi.loc[~_bool_series(wi, "is_statewide_total")].copy()
        if "Year" not in wi.columns:
            if "election_label" in wi.columns:
                wi["Year"] = pd.to_numeric(
                    wi["election_label"].astype("string").str.extract(r"(20\d{2})")[0],
                    errors="coerce",
                )
            elif "as_of_date" in wi.columns:
                wi["Year"] = pd.to_numeric(
                    wi["as_of_date"].astype("string").str.slice(0, 4), errors="coerce"
                )
        wi = _filter_general_election(wi)
        wi["_yr"] = _safe_year_col(wi)
        wi["_co"] = _safe_county_col(wi)
        if "as_of_date" in wi.columns:
            wi["_asof"] = wi["as_of_date"].astype("string").fillna("")
            wi = wi.sort_values(["_yr", "_co", "_asof"], kind="mergesort").drop_duplicates(
                subset=["_yr", "_co"], keep="last"
            )
        _agg_std(
            wi,
            source="wi_absentee",
            channel="wi_absentee_county",
            sent_col="ballots_sent",
            ret_col="ballots_returned",
        )
    # ME absentee summary (read-time footer strip + deterministic town->county mapping + CVR codes)
    me_abs = tracker.load_first("me_absentee_summary", ("me_absentee_summary*.parquet",))
    if me_abs is not None and not me_abs.empty:
        me = clean_me_absentee_summary_frame(me_abs, town_to_county=me_town_to_county)
        if not me.empty:
            st_s = (
                me.get("ballot_status", pd.Series("", index=me.index))
                .astype("string")
                .str.strip()
                .str.upper()
            )
            cnt = _num_series(me, "ballot_count").fillna(0.0)
            is_acc = st_s.isin({"ACT", "ACU", "ACH"}) | st_s.str.contains("ACC", na=False)
            is_rej = st_s.isin({"REJ", "RNC"}) | st_s.str.contains("REJ", na=False)
            me["_sent"] = cnt
            me["_acc"] = np.where(is_acc, cnt, 0.0)
            me["_rej"] = np.where(is_rej, cnt, 0.0)
            me["_ret"] = np.where(is_acc | is_rej, cnt, 0.0)
            _agg_std(
                me,
                source="me_absentee",
                channel="me_absentee_summary",
                sent_col="_sent",
                ret_col="_ret",
                acc_col="_acc",
                rej_col="_rej",
            )
    # WA SOS reconciliation (General election only)
    wa_rec = tracker.load_first("wa_sos_reconciliation", ("wa_sos_reconciliation*.parquet",))
    if wa_rec is not None and not wa_rec.empty:
        wa_rec = _filter_general_election(wa_rec)
    _agg_std(
        wa_rec,
        source="wa_sos",
        channel="wa_sos_all_mail_reconciliation",
        ret_col="ballots_received_total",
        acc_col="ballots_counted_total",
        rej_col="ballots_rejected_total",
    )
    # NJ Periodic PDF cast VBM ballots (belongs in Mart 2, NOT Mart 3 NVRA!).
    # Restrict strictly to VBM-scoped report_types (exclude official_turnout_rejected, which pools
    # VBM + provisional rejections) and avoid double-counting vbm_ballots_tallied across
    # pl2023_c131_periodic & vbm_historical_chart!
    nj_pdf = tracker.load_first("nj_periodic_mail", ("nj_periodic_nvra_county*.parquet",))
    if nj_pdf is not None and not nj_pdf.empty:
        nj_gen = _filter_general_election(nj_pdf).copy()
        nj_channel = pd.Series("nj_periodic_pdf", index=nj_gen.index, dtype="string")
        if "report_type" in nj_gen.columns:
            rt_low = nj_gen["report_type"].astype("string").str.strip().str.lower()
            nj_gen = nj_gen.loc[
                rt_low.isin({"pl2023_c131_periodic", "vbm_historical_chart"})
            ].copy()
            prio_map = {
                "pl2023_c131_periodic": 0,
                "vbm_historical_chart": 1,
            }
            nj_gen["_prio"] = rt_low.loc[nj_gen.index].map(prio_map).fillna(9)
            nj_gen = nj_gen.sort_values("_prio", kind="mergesort")
            nj_channel = rt_low.loc[nj_gen.index].astype("string")
        nj_w = pd.DataFrame(
            {
                "Year": _safe_year_col(nj_gen),
                "county_fips_2022": _safe_county_col(nj_gen),
                "sent": _num_series(nj_gen, "vbm_ballots_issued"),
                "ret": _num_series(nj_gen, "vbm_received_svrs"),
                "acc": _num_series(nj_gen, "vbm_ballots_tallied"),
                "rej": (
                    _num_series(nj_gen, "vbm_ballots_rejected")
                    if "vbm_ballots_rejected" in nj_gen.columns
                    else np.nan
                ),
                "channel": nj_channel,
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not nj_w.empty:
            # Take first non-null per priority-ordered report_type so 2024/2026 tallied counts
            # from pl2023_c131_periodic are NOT added on top of vbm_historical_chart!
            nj_agg = nj_w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                state_admin_mail_sent=("sent", "first"),
                state_admin_mail_returned=("ret", "first"),
                state_admin_mail_accepted=("acc", "first"),
                state_admin_mail_rejected=("rej", "first"),
                state_admin_mail_channel=("channel", "first"),
            )
            nj_agg["state_admin_mail_cured"] = np.nan
            nj_agg["state_admin_mail_source"] = "nj_periodic_pdf"
            frames.append(nj_agg)

    if not frames:
        return pd.DataFrame()
    combined = pd.concat(frames, ignore_index=True)
    return combined.drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")


_MAIL_FUNNEL_CHANNEL_RANK: dict[str, int] = {
    "domestic_mail": 1,
    "mail_only_excl_dropbox_uocava": 2,
    "mail_combined_unsplit": 3,
    "all_absentee_county_agg": 4,
}
_MAIL_FUNNEL_EXCLUDED_CHANNELS: frozenset[str] = frozenset(
    {"uocava_mail", "electronic_accessible_other"}
)


def _collect_mail_lifecycle_funnel_7state(tracker: _SourceTracker) -> pd.DataFrame:
    """Load 7-state general-election domestic mail funnel at ``(Year, county_fips_2022)``."""
    funnel = tracker.load_first(
        "mail_lifecycle_funnel_7state", ("mail_lifecycle_funnel_7state*.parquet",)
    )
    if funnel is None or funnel.empty:
        return pd.DataFrame()

    w = funnel.copy()
    if "election_id" in w.columns:
        elec_low = w["election_id"].astype("string").str.strip().str.lower()
        w = w.loc[elec_low.str.endswith("_general", na=False)].copy()
        if w.empty:
            return pd.DataFrame()

    yr = _safe_year_col(w, ("Year", "election_year"))
    if "election_id" in w.columns:
        elec_yr = pd.to_numeric(
            w["election_id"].astype("string").str.strip().str.slice(0, 4), errors="coerce"
        ).astype("Int64")
        yr = yr.fillna(elec_yr)

    chan = (
        clean_opt_str(w["mail_channel"]).str.lower()
        if "mail_channel" in w.columns
        else pd.Series("domestic_mail", index=w.index, dtype="string")
    )
    keep_chan = chan.notna() & (~chan.isin(_MAIL_FUNNEL_EXCLUDED_CHANNELS))
    w = w.loc[keep_chan].copy()
    if w.empty:
        return pd.DataFrame()
    yr = yr.loc[w.index]
    chan = chan.loc[w.index]

    req = _num_series(w, "stage_1_requested")
    sent = _num_series(w, "stage_3_mailed").fillna(_num_series(w, "stage_2_issued"))
    ret = _num_series(w, "stage_4_returned")
    acc = _num_series(w, "stage_7_counted")
    rej_late = _num_series(w, "rej_postal_late")
    cured = _num_series(w, "stage_6a_cured_accepted").fillna(
        _num_series(w, "stage_6_cured_or_substituted")
    )
    ret_rate = _num_series(w, "return_rate")
    unret_from_cnt = safe_rate((sent - ret).where(sent.notna() & ret.notna() & (sent >= ret)), sent)
    unret_from_rr = (1.0 - ret_rate).where(
        ret_rate.notna() & (ret_rate >= 0.0) & (ret_rate <= 1.0), np.nan
    )
    late_rate = _num_series(w, "postal_late_share_of_returned").fillna(
        safe_rate(rej_late.where((rej_late >= 0.0) & (rej_late <= ret), np.nan), ret)
    )

    both_ar = acc.notna() & ret.notna()
    acc_gt_ret = pd.Series(pd.NA, index=w.index, dtype="boolean")
    acc_gt_ret.loc[both_ar] = (acc.loc[both_ar] > ret.loc[both_ar]).to_numpy()
    out = pd.DataFrame(
        {
            "Year": yr,
            "county_fips_2022": _safe_county_col(w),
            "mail_funnel_channel": chan,
            "mail_funnel_requested_count": req,
            "mail_funnel_sent_count": sent,
            "mail_funnel_returned_count": ret,
            "mail_funnel_accepted_count": acc,
            "mail_funnel_accepted_gt_returned_flag": acc_gt_ret,
            "mail_funnel_rejected_late_count": rej_late,
            "mail_funnel_cured_count": cured,
            "mail_funnel_unreturned_rate": unret_from_cnt.fillna(unret_from_rr),
            "mail_funnel_late_rejection_rate": late_rate,
            "_chan_rank": chan.map(lambda c: _MAIL_FUNNEL_CHANNEL_RANK.get(str(c), 9)),
        }
    ).dropna(subset=["Year", "county_fips_2022"])
    if out.empty:
        return pd.DataFrame()
    out = (
        out.sort_values(["Year", "county_fips_2022", "_chan_rank"], kind="mergesort")
        .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
        .drop(columns=["_chan_rank"])
        .reset_index(drop=True)
    )
    return out


def _collect_mail_lifecycle_late_risk(tracker: _SourceTracker) -> pd.DataFrame:
    """Load national mail postal/storm late-risk tiers while honoring the LOSO KILL gate."""
    lr = tracker.load_first("mail_lifecycle_late_risk", ("mail_lifecycle_late_risk*.parquet",))
    if lr is None or lr.empty:
        return pd.DataFrame()

    w = lr.copy()
    if "election_id" in w.columns:
        elec_low = w["election_id"].astype("string").str.strip().str.lower()
        w = w.loc[elec_low.str.endswith("_general", na=False)].copy()
        if w.empty:
            return pd.DataFrame()

    scope_rank = {
        "mail_only_excl_dropbox_uocava": 1,
        "all_absentee_county_agg": 2,
        "eavs_usps_only": 3,
    }
    scope_s = (
        clean_opt_str(w["return_channel_scope"]).str.lower()
        if "return_channel_scope" in w.columns
        else pd.Series("eavs_usps_only", index=w.index, dtype="string")
    )
    killed = _nullable_bool_series(w, "national_late_imputation_killed").fillna(False)
    gate_passed = _nullable_bool_series(w, "late_risk_model_kill_gate_passed")
    pred_raw = (
        _num_series(w, "predicted_late_rejection_rate")
        .fillna(_num_series(w, "predicted_late_rej_share"))
        .fillna(_num_series(w, "mail_predicted_late_rate"))
    )
    # Fail-closed KILL gate: strictly NULL predicted late rates whenever national imputation
    # is killed OR late_risk_model_kill_gate_passed is not explicitly True.
    allow_pred = (~killed) & gate_passed.fillna(False)
    pred_clean = pred_raw.where(allow_pred, np.nan)

    risk_tier = (
        clean_opt_str(w["postal_delay_risk_tier"])
        if "postal_delay_risk_tier" in w.columns
        else (
            clean_opt_str(w["mail_late_risk_tier"])
            if "mail_late_risk_tier" in w.columns
            else pd.Series(pd.NA, index=w.index, dtype="string")
        )
    )
    if "noaa_ev_storm_exposure_tier" in w.columns:
        # Preserve the valid enum value "none" (no storm exposure) rather than coercing it to NA.
        storm_tier = (
            w["noaa_ev_storm_exposure_tier"]
            .astype("string")
            .str.strip()
            .str.lower()
            .replace({"": pd.NA, "nan": pd.NA, "<na>": pd.NA, "null": pd.NA})
        )
    else:
        storm_tier = pd.Series(pd.NA, index=w.index, dtype="string")

    out = pd.DataFrame(
        {
            "Year": _safe_year_col(w, ("Year", "election_year")),
            "county_fips_2022": _safe_county_col(w),
            "postal_delay_risk_tier": risk_tier,
            "usps_sdc_active_flag": _nullable_bool_series(w, "usps_sdc_active_flag"),
            "usps_mpfr_lpc_affected_flag": _nullable_bool_series(w, "usps_mpfr_lpc_affected_flag"),
            "usps_suspended_po_count": _num_series(w, "usps_suspended_po_count"),
            "noaa_ev_storm_exposure_tier": storm_tier,
            "mail_late_risk_kill_gate_passed": gate_passed,
            "mail_predicted_late_rate": pred_clean,
            "_scope_rank": scope_s.map(lambda s: scope_rank.get(str(s), 9)),
        }
    ).dropna(subset=["Year", "county_fips_2022"])
    if out.empty:
        return pd.DataFrame()
    return (
        out.sort_values(["Year", "county_fips_2022", "_scope_rank"], kind="mergesort")
        .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
        .drop(columns=["_scope_rank"])
        .reset_index(drop=True)
    )


def _bridge_usps_spm_to_county(tracker: _SourceTracker) -> pd.DataFrame:
    """Load county USPS SPM (preferring W41-W44 county rollup before ZCTA3 HUD fallback)."""
    rollup = tracker.load_first("usps_spm_county_rollup", ("usps_spm_county_rollup*.parquet",))
    if rollup is not None and not rollup.empty:
        r = rollup.copy()
        r["Year"] = _safe_year_col(r, ("Year", "year"))
        r["county_fips_2022"] = _safe_county_col(r)
        if "week" in r.columns:
            wk_up = r["week"].astype("string").str.strip().str.upper()
            in_win = wk_up.str.endswith(("W41", "W42", "W43", "W44"), na=False)
            if in_win.any():
                r = r.loc[in_win].copy()
        r = r.dropna(subset=["Year", "county_fips_2022"])
        if not r.empty:
            r["_ontime"] = _num_series(r, "weighted_on_time_pct").fillna(
                _num_series(r, "on_time_pct")
            )
            r["_ontime_p1"] = _num_series(r, "weighted_on_time_plus1_pct").fillna(
                _num_series(r, "on_time_plus1_pct")
            )
            r["_days"] = _num_series(r, "weighted_avg_days_to_deliver").fillna(
                _num_series(r, "avg_days_to_deliver")
            )
            r["_zcta_cnt"] = _num_series(r, "zcta3_count")
            # usps_spm_county_rollup carries a static 2026 facility modernization indicator;
            # restrict it strictly to Year >= 2026 so historical cycles (Year <= 2024) never
            # suffer 2026 look-ahead leakage.
            raw_has_mod = _nullable_bool_series(r, "usps_mod_has_sdc_or_mpfr")
            r["_has_mod"] = raw_has_mod.where((r["Year"] >= 2026).fillna(False), pd.NA)
            mclass = (
                r["mail_class"].astype("string").str.strip().str.lower()
                if "mail_class" in r.columns
                else pd.Series("election_mail", index=r.index, dtype="string")
            )
            em = r.loc[mclass == "election_mail"]
            fcm = r.loc[mclass != "election_mail"]

            def _kleene_or_series(s: pd.Series) -> Any:
                if (s == True).fillna(False).any():  # noqa: E712
                    return True
                if len(s) > 0 and s.notna().all():
                    return False
                return pd.NA

            base_keys = (
                r[["Year", "county_fips_2022"]]
                .drop_duplicates()
                .sort_values(["Year", "county_fips_2022"], kind="mergesort")
                .reset_index(drop=True)
            )
            mod_agg = r.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                usps_spm_zcta3_count=("_zcta_cnt", "max"),
                usps_mod_has_sdc_or_mpfr=("_has_mod", _kleene_or_series),
            )
            out = base_keys.merge(mod_agg, on=["Year", "county_fips_2022"], how="left")
            if not em.empty:
                em_agg = em.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                    usps_spm_election_mail_ontime_pct=("_ontime", "mean"),
                    usps_spm_election_mail_days_mean=("_days", "mean"),
                    usps_spm_on_time_pct=("_ontime", "mean"),
                    usps_spm_on_time_plus1_pct=("_ontime_p1", "mean"),
                    usps_spm_avg_days_to_deliver=("_days", "mean"),
                )
                out = out.merge(em_agg, on=["Year", "county_fips_2022"], how="left")
            if not fcm.empty:
                fcm_agg = fcm.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                    _fcm_ontime=("_ontime", "mean"),
                    _fcm_p1=("_ontime_p1", "mean"),
                    _fcm_days=("_days", "mean"),
                )
                out = out.merge(fcm_agg, on=["Year", "county_fips_2022"], how="left")
                for dst, src in (
                    ("usps_spm_on_time_pct", "_fcm_ontime"),
                    ("usps_spm_on_time_plus1_pct", "_fcm_p1"),
                    ("usps_spm_avg_days_to_deliver", "_fcm_days"),
                ):
                    if dst not in out.columns:
                        out[dst] = out[src]
                    else:
                        out[dst] = out[dst].fillna(out[src])
                out = out.drop(columns=["_fcm_ontime", "_fcm_p1", "_fcm_days"])
            out["usps_spm_bridged_flag"] = True
            return out

    spm = tracker.load_first(
        "usps_spm", ("usps_spm_election_mail*.parquet", "usps_spm_zcta3*.parquet")
    )
    zcta = tracker.load_first("zcta3_to_county", ("zcta3_to_county*.parquet",))
    if spm is None or spm.empty or zcta is None or zcta.empty:
        return pd.DataFrame()

    s = spm.copy()
    if "mail_class" in s.columns:
        mc_low = s["mail_class"].astype("string").str.strip().str.lower()
        if (mc_low == "election_mail").any():
            s = s.loc[mc_low == "election_mail"].copy()
    s["Year"] = _safe_year_col(s, ("Year", "year"))
    s["zcta3"] = s.get("zcta3", pd.Series(pd.NA, index=s.index)).astype("string").str.strip()
    s["zcta3"] = s["zcta3"].where(s["zcta3"].str.match(r"^\d{3}$", na=False), pd.NA)
    s["on_time_pct"] = _num_series(s, "on_time_pct")
    s["on_time_plus1_pct"] = _num_series(s, "on_time_plus1_pct")
    s["avg_days_to_deliver"] = _num_series(s, "avg_days_to_deliver")
    s = s.dropna(subset=["Year", "zcta3"])
    if s.empty:
        return pd.DataFrame()
    s_agg = s.groupby(["Year", "zcta3"], as_index=False).agg(
        on_time_pct=("on_time_pct", "mean"),
        on_time_plus1_pct=("on_time_plus1_pct", "mean"),
        avg_days_to_deliver=("avg_days_to_deliver", "mean"),
    )

    z = zcta.copy()
    z["zcta3"] = z.get("zcta3", pd.Series(pd.NA, index=z.index)).astype("string").str.strip()
    z["county_fips_2022"] = _safe_county_col(z)
    z = z.dropna(subset=["zcta3", "county_fips_2022"])
    if "year" in z.columns and "quarter" in z.columns:
        z = z.sort_values(["year", "quarter"], kind="mergesort")
    z = z.drop_duplicates(subset=["zcta3", "county_fips_2022"], keep="last")
    if z.empty:
        return pd.DataFrame()
    res_r = _num_series(z, "res_ratio")
    tot_r = _num_series(z, "tot_ratio")
    res_sum = res_r.fillna(0.0).clip(lower=0.0).groupby(z["county_fips_2022"]).transform("sum")
    z["_w"] = res_r.where(res_sum > 0.0, tot_r)
    z["_w"] = z["_w"].where(z["_w"].notna() & (z["_w"] > 0.0), np.nan)
    z = z.dropna(subset=["_w"])
    if z.empty:
        return pd.DataFrame()

    merged = s_agg.merge(z[["zcta3", "county_fips_2022", "_w"]], on="zcta3", how="inner")
    if merged.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for (yr, fips22), grp in merged.groupby(["Year", "county_fips_2022"], sort=True):
        w = grp["_w"].to_numpy(dtype="float64")

        def _wmean(col: str, _grp: pd.DataFrame = grp, _w: np.ndarray = w) -> float:
            vals = _grp[col].to_numpy(dtype="float64")
            ok = np.isfinite(vals) & np.isfinite(_w) & (_w > 0.0)
            if not ok.any():
                return float("nan")
            return float(np.sum(vals[ok] * _w[ok]) / np.sum(_w[ok]))

        ontime_val = _wmean("on_time_pct")
        days_val = _wmean("avg_days_to_deliver")
        rows.append(
            {
                "Year": int(yr),
                "county_fips_2022": str(fips22),
                "usps_spm_on_time_pct": ontime_val,
                "usps_spm_on_time_plus1_pct": _wmean("on_time_plus1_pct"),
                "usps_spm_avg_days_to_deliver": days_val,
                "usps_spm_election_mail_ontime_pct": ontime_val,
                "usps_spm_election_mail_days_mean": days_val,
                "usps_spm_zcta3_count": int(grp["zcta3"].nunique()),
                "usps_spm_bridged_flag": True,
            }
        )
    return pd.DataFrame(rows)


def _compute_eavs_mail_cure_rate(
    valid_ts: pd.DataFrame,
    group_keys: list[str],
) -> pd.DataFrame:
    """Compute county binomial EAVS mail cure rate (count/tot; fallback count/(count+rej))."""
    if valid_ts.empty or "mail_cure_count" not in valid_ts.columns:
        return pd.DataFrame(columns=[*group_keys, "eavs_mail_cure_rate"])
    cnt = _num_series(valid_ts, "mail_cure_count")
    tot = _num_series(valid_ts, "mail_cure_tot")
    rej = _num_series(valid_ts, "mail_cure_rej")
    # Fallback ONLY when mail_cure_tot is NULL and both count & rej are non-negative.
    # Never fabricate (tot - rej) when mail_cure_count is missing!
    fb_den = (cnt + rej).where(
        tot.isna() & cnt.notna() & rej.notna() & (cnt >= 0.0) & (rej >= 0.0), np.nan
    )
    den = tot.where(tot.notna(), fb_den)
    ok = cnt.notna() & den.notna() & (den > 0.0) & (cnt >= 0.0) & (cnt <= den)
    if not ok.any():
        return pd.DataFrame(columns=[*group_keys, "eavs_mail_cure_rate"])
    sub = valid_ts.loc[ok, group_keys].copy()
    sub["_n"] = cnt.loc[ok].to_numpy(dtype="float64")
    sub["_d"] = den.loc[ok].to_numpy(dtype="float64")
    agg = sub.groupby(group_keys, as_index=False, sort=True)[["_n", "_d"]].sum()
    agg["eavs_mail_cure_rate"] = safe_rate(agg["_n"], agg["_d"])
    return agg.loc[:, [*group_keys, "eavs_mail_cure_rate"]]


def _collect_law_in_force_panel(tracker: _SourceTracker) -> pd.DataFrame:
    """Load Wave 7-A ``law_in_force_master_panel`` at strictly unique ``(Year, State_Abbr)``."""
    lif = tracker.load_first("law_in_force_master_panel", ("law_in_force_master_panel*.parquet",))
    if lif is None or lif.empty:
        return pd.DataFrame()
    work = lif.copy()
    work["Year"] = _safe_year_col(work)
    work["State_Abbr"] = _safe_state_col(work)
    work = work.dropna(subset=["Year", "State_Abbr"])
    if work.empty:
        return pd.DataFrame()

    # Deterministic resolution if an upstream table contains duplicate (State_Abbr, Year) rows
    # (prefer TPM election-day rows and COVID emergency snapshot strictly on Year == 2020).
    has_tpm = _nullable_bool_series(work, "has_tpm_election_row").fillna(False)
    covid_col = (
        "is_covid_emergency_snapshot"
        if "is_covid_emergency_snapshot" in work.columns
        else "has_covi_covid_snapshot"
    )
    is_covid = _nullable_bool_series(work, covid_col).fillna(False)
    want_covid = (work["Year"] == 2020).fillna(False)
    work["_tpm_rank"] = np.where(has_tpm, 0, 1)
    work["_covid_rank"] = np.where(is_covid == want_covid, 0, 1)
    work = (
        work.sort_values(
            ["Year", "State_Abbr", "_tpm_rank", "_covid_rank"],
            kind="mergesort",
        )
        .drop_duplicates(subset=["Year", "State_Abbr"], keep="first")
        .reset_index(drop=True)
    )

    def _raw_opt_str(col: str) -> pd.Series:
        """Trim string column without mapping legitimate policy category 'none' to NA."""
        if col not in work.columns:
            return pd.Series(pd.NA, index=work.index, dtype="string")
        s = work[col].astype("string").str.strip()
        return s.where(s.notna() & (s != ""), pd.NA)

    def _low_str(col: str) -> pd.Series:
        return _raw_opt_str(col).str.lower()

    # Mail rules (Mart 2) - always pass non-null bool masks to Series.mask!
    mc = _low_str("tpm_mail_cure")
    lif_mail_cure = pd.Series(pd.NA, index=work.index, dtype="boolean")
    lif_mail_cure = lif_mail_cure.mask((mc == "notice_and_cure").fillna(False), True)
    lif_mail_cure = lif_mail_cure.mask(mc.isin({"no_notice", "notice_only"}).fillna(False), False)

    ma = _low_str("tpm_mail_automatic")
    lif_all_mail = pd.Series(pd.NA, index=work.index, dtype="boolean")
    lif_all_mail = lif_all_mail.mask((ma == "ballots_mailed").fillna(False), True)
    lif_all_mail = lif_all_mail.mask(ma.isin({"none", "applications_mailed"}).fillna(False), False)
    covi_no_all_mail = _num_series(work, "covi_no_all_mail_voting")
    lif_all_mail = lif_all_mail.mask(
        (lif_all_mail.isna() & (covi_no_all_mail == 0.0)).fillna(False), True
    )
    lif_all_mail = lif_all_mail.mask(
        (lif_all_mail.isna() & (covi_no_all_mail == 1.0)).fillna(False), False
    )

    me = _low_str("tpm_mail_eligibility")
    lif_excuse = pd.Series(pd.NA, index=work.index, dtype="boolean")
    lif_excuse = lif_excuse.mask((me == "excuse_required").fillna(False), True)
    lif_excuse = lif_excuse.mask(
        me.isin({"no_excuse", "excuse_covid_accepted"}).fillna(False), False
    )
    has_covi_covid = _nullable_bool_series(work, "has_covi_covid_snapshot").fillna(False)
    covi_exc_covid = _num_series(work, "covi_covid_absentee_excuse_req")
    covi_exc_base = _num_series(work, "covi_absentee_excuse_req")
    covi_exc = covi_exc_covid.where(has_covi_covid & covi_exc_covid.notna(), covi_exc_base)
    lif_excuse = lif_excuse.mask((lif_excuse.isna() & (covi_exc == 1.0)).fillna(False), True)
    lif_excuse = lif_excuse.mask((lif_excuse.isna() & (covi_exc == 0.0)).fillna(False), False)

    # Registration, ID & strictly pre-election litigation context (Mart 3)
    vid_tpm = _raw_opt_str("tpm_voter_identification")
    vid_covi = _raw_opt_str("covi_voter_identification_tier")
    lif_vid = vid_tpm.where(vid_tpm.notna(), vid_covi)

    sdr = _low_str("tpm_same_day_registration")
    lif_sdr = pd.Series(pd.NA, index=work.index, dtype="boolean")
    lif_sdr = lif_sdr.mask(sdr.isin({"yes", "early_voting_only"}).fillna(False), True)
    lif_sdr = lif_sdr.mask(sdr.isin({"no", "none"}).fillna(False), False)
    covi_no_sdr = _num_series(work, "covi_no_same_day_reg")
    lif_sdr = lif_sdr.mask((lif_sdr.isna() & (covi_no_sdr == 0.0)).fillna(False), True)
    lif_sdr = lif_sdr.mask((lif_sdr.isna() & (covi_no_sdr == 1.0)).fillna(False), False)

    avr = _low_str("tpm_automatic_registration")
    lif_avr = pd.Series(pd.NA, index=work.index, dtype="boolean")
    lif_avr = lif_avr.mask((avr == "yes").fillna(False), True)
    lif_avr = lif_avr.mask(avr.isin({"no", "none"}).fillna(False), False)
    covi_no_avr = _num_series(work, "covi_no_automatic_reg")
    lif_avr = lif_avr.mask((lif_avr.isna() & (covi_no_avr == 0.0)).fillna(False), True)
    lif_avr = lif_avr.mask((lif_avr.isna() & (covi_no_avr == 1.0)).fillna(False), False)

    return pd.DataFrame(
        {
            "Year": work["Year"],
            "State_Abbr": work["State_Abbr"],
            "lif_mail_cure_flag": lif_mail_cure,
            "lif_mail_receipt_deadline_kind": _raw_opt_str("tpm_mail_receipt_deadline"),
            "lif_all_mail_voting_flag": lif_all_mail,
            "lif_mail_excuse_required_flag": lif_excuse,
            "lif_voter_identification_tier": lif_vid,
            "lif_same_day_registration_flag": lif_sdr,
            "lif_automatic_registration_flag": lif_avr,
            "lif_pre_election_judicial_events_count": _num_series(
                work, "pre_election_judicial_events_count"
            ),
            "lif_pre_election_scotus_shadow_orders_count": _num_series(
                work, "pre_election_scotus_shadow_orders_count"
            ),
            "lif_pre_election_dd_emergency_count": _num_series(
                work, "pre_election_dd_emergency_count"
            ),
        }
    )


def build_mart_2_mail_rejection_lost_votes(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 2: EAVS mail + state mail/cure sources + USPS SPM + lost-votes caveat."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    mail_cols = (
        "mail_trans_tot",
        "mail_ret",
        "mail_count",
        "mail_rej_tot",
        "mail_rej_late",
        "mail_rej_novotersign",
        "mail_rej_nomatchsign",
        "mail_cure_tot",
        "mail_cure_count",
        "mail_cure_rej",
        "turnout_mail",
    )
    preloaded_pair = (
        (_preloaded.ts_with_bridge, list(_preloaded.ts_bridge_paths))
        if _preloaded is not None
        else None
    )
    df, valid_ts, core_paths = _build_eavs_county_spine_with_rows(
        base,
        mail_cols,
        extra_cols=("Jurisdiction_Name",),
        mask_vt_shift=True,
        preloaded=preloaded_pair,
    )

    # Compute binomial mail rates strictly on pairwise-matched (0 <= N <= D) jurisdiction rows
    # so partial-MCD reporting or upstream N>D anomalies never leak >1.0 rates into Mart 2,
    # and propagate multi-jurisdiction N>D/asymmetric exclusions into completeness flags & tier.
    group_keys = ["Year", "State_Abbr", "county_fips_2022"]
    excl_frames: list[pd.DataFrame] = []
    for num_c, den_c, rate_col, min_yr in (
        ("mail_ret", "mail_trans_tot", "eavs_mail_return_rate", None),
        ("mail_rej_tot", "mail_ret", "eavs_mail_rejection_rate", None),
        ("mail_cure_count", "mail_cure_tot", "eavs_mail_cure_success_rate", None),
        ("mail_cure_rej", "mail_cure_tot", "eavs_mail_cure_rejection_rate", 2024),
        ("mail_cure_count", "mail_ret", "eavs_cured_share_of_returned_mail", 2022),
    ):
        rate_df, excl_df = _pairwise_binomial_rate(
            valid_ts, group_keys, num_c, den_c, out_col=rate_col, return_exclusions=True
        )
        if not excl_df.empty:
            if min_yr is not None:
                excl_df = excl_df.loc[(excl_df["Year"] >= min_yr).fillna(False)]
            if not excl_df.empty:
                excl_frames.append(excl_df)
        if not rate_df.empty:
            df = _left_merge_unique(df, rate_df, on=group_keys)
        else:
            df[rate_col] = np.nan
        if min_yr is not None and rate_col in df.columns:
            df[rate_col] = df[rate_col].where((df["Year"] >= min_yr).fillna(False), np.nan)
    if excl_frames:
        df = _apply_pairwise_exclusion_flags(
            df, group_keys, pd.concat(excl_frames, ignore_index=True)
        )

    cure_rate_df = _compute_eavs_mail_cure_rate(valid_ts, group_keys)
    if not cure_rate_df.empty:
        df = _left_merge_unique(df, cure_rate_df, on=group_keys)
    else:
        df["eavs_mail_cure_rate"] = np.nan

    # Coverage-gated state-year mail curing benchmarks (explicit state_* grain prefix; 2022+)
    ts_raw, sent_raw, topic_paths = _load_eavs_ts_and_sentinels(
        base,
        ts_columns=_MART2_TOPIC_TS_COLS,
        sent_columns=_MART2_TOPIC_SENT_COLS,
        preloaded=_preloaded,
    )
    for p in topic_paths:
        if p not in core_paths:
            core_paths.append(p)
    yrs_2022_plus = _topic_years(ts_raw, min_year=2022)
    if yrs_2022_plus:
        mc_df = compute_mail_curing_metrics(ts_raw, sentinels=sent_raw, years=yrs_2022_plus)
        if not mc_df.empty:
            mc_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(mc_df),
                    "State_Abbr": _safe_state_col(mc_df),
                    "state_mail_cure_success_rate": _num_series(mc_df, "mail_cure_success_rate"),
                    "state_mail_cure_rejection_rate": _num_series(
                        mc_df, "mail_cure_rejection_rate"
                    ),
                    "state_cured_share_of_returned_mail": _num_series(
                        mc_df, "cured_share_of_returned_mail"
                    ),
                    "state_mail_cure_share_sum_exceeds_one_flag": _nullable_bool_series(
                        mc_df, "mail_cure_share_sum_exceeds_one_flag"
                    ),
                }
            )
            df = _left_merge_unique(df, mc_sub, on=("Year", "State_Abbr"))

    sent = _num_series(df, "eavs_mail_trans_tot")
    ret = _num_series(df, "eavs_mail_ret")
    mcnt = _num_series(df, "eavs_mail_count")
    rej = _num_series(df, "eavs_mail_rej_tot")
    tmail = _num_series(df, "eavs_turnout_mail")
    err_idx_m2 = _load_errata_index()
    mail_errata_mask = _row_key_mask(
        df,
        county_keys=err_idx_m2.mail_swap_counties,
        state_year_keys=err_idx_m2.mail_swap_state_years,
    )
    unret_raw = (sent - ret).where(sent.notna() & ret.notna() & (sent >= ret), np.nan)
    # Narrow RI 2020 split: RI 2020 reported mail_trans_tot == mail_count while
    # mail_ret == mail_count + mail_rej_tot, so eavs_mail_rejection_rate = rej / ret is exact
    # while return/unreturned/lost-vote metrics must remain NULL. Keep (mcnt == ret) & (rej > 0)
    # strictly masked everywhere!
    ri20_trans_eq_count = (
        (pd.to_numeric(df["Year"], errors="coerce") == 2020).fillna(False)
        & (df["State_Abbr"].astype("string").str.upper() == "RI").fillna(False)
        & sent.notna()
        & mcnt.notna()
        & ret.notna()
        & rej.notna()
        & (sent == mcnt).fillna(False)
        & (ret == (mcnt + rej)).fillna(False)
        & (rej >= 0.0).fillna(False)
    )
    mail_common_bad = (
        mail_errata_mask
        | (rej > ret).fillna(False)
        | (ret < mcnt).fillna(False)
        | ((mcnt == ret).fillna(False) & (rej > 0.0).fillna(False))
        | ((sent == 0.0).fillna(False) & (ret == 0.0).fillna(False) & (tmail > 0.0).fillna(False))
    )
    mail_ret_rate_bad = (
        mail_common_bad
        | (ret > sent).fillna(False)
        | ((unret_raw + rej) > sent).fillna(False)
        | ri20_trans_eq_count
    )
    mail_rej_rate_bad = (
        mail_common_bad
        | ((ret > sent).fillna(False) & (~ri20_trans_eq_count))
        | (((unret_raw + rej) > sent).fillna(False) & (~ri20_trans_eq_count))
    )
    mail_est_lost_bad = mail_ret_rate_bad | ((mcnt + rej) > ret).fillna(False)
    mail_rej_zero_sy = _statewide_literal_zero_state_years(valid_ts, "mail_rej_tot", "mail_ret")
    mail_rej_zero_mask = _row_key_mask(df, state_year_keys=mail_rej_zero_sy)
    df["eavs_mail_return_rate"] = _num_series(df, "eavs_mail_return_rate").mask(
        mail_ret_rate_bad, np.nan
    )
    df["eavs_mail_rejection_rate"] = _num_series(df, "eavs_mail_rejection_rate").mask(
        mail_rej_rate_bad | mail_rej_zero_mask, np.nan
    )
    unret = unret_raw.mask(mail_ret_rate_bad, np.nan)
    df["eavs_unreturned_mail_count"] = unret
    ret_rate = _num_series(df, "eavs_mail_return_rate")
    df["eavs_unreturned_mail_rate"] = (
        (1.0 - ret_rate)
        .where(ret_rate.notna() & (ret_rate >= 0.0) & (ret_rate <= 1.0), np.nan)
        .mask(mail_ret_rate_bad, np.nan)
    )

    me_town_to_county = (
        _build_me_town_to_county_lookup(base, extra_roots=extra_roots, valid_ts=valid_ts)
        if tracker.find_all(("me_absentee_summary*.parquet",))
        else None
    )
    state_mail = _collect_state_admin_mail_detail(tracker, me_town_to_county=me_town_to_county)
    if not state_mail.empty:
        df = _left_merge_unique(df, state_mail, on=("Year", "county_fips_2022"))
    sa_acc = _num_series(df, "state_admin_mail_accepted")
    sa_rej = _num_series(df, "state_admin_mail_rejected")
    sa_ret = _num_series(df, "state_admin_mail_returned")
    sa_den = sa_ret.fillna(_num_series(df, "state_admin_mail_sent"))
    sa_cons_bad = (
        sa_acc.notna() & sa_rej.notna() & sa_ret.notna() & ((sa_acc + sa_rej) > sa_ret)
    ).fillna(False)
    df["state_admin_mail_rejection_rate"] = safe_rate(
        sa_rej.where((sa_rej >= 0) & (sa_rej <= sa_den), np.nan), sa_den
    ).mask(sa_cons_bad, np.nan)
    sa_cured = _num_series(df, "state_admin_mail_cured")
    sa_cure_den = sa_cured + sa_rej
    df["state_admin_mail_cure_success_rate"] = safe_rate(
        sa_cured.where((sa_cured >= 0) & (sa_rej >= 0) & (sa_cured <= sa_cure_den), np.nan),
        sa_cure_den,
    ).mask(sa_cons_bad, np.nan)
    has_sa_metric = pd.Series(False, index=df.index, dtype="bool")
    for _sa_col in (
        "state_admin_mail_sent",
        "state_admin_mail_returned",
        "state_admin_mail_accepted",
        "state_admin_mail_rejected",
        "state_admin_mail_cured",
        "state_admin_mail_rejection_rate",
    ):
        if _sa_col in df.columns:
            has_sa_metric = has_sa_metric | df[_sa_col].notna().to_numpy(dtype="bool")
    if "state_admin_mail_source" in df.columns:
        df["state_admin_mail_source"] = df["state_admin_mail_source"].mask(~has_sa_metric, pd.NA)
    if "state_admin_mail_channel" in df.columns:
        df["state_admin_mail_channel"] = df["state_admin_mail_channel"].mask(~has_sa_metric, pd.NA)
    sa_bad_flag = pd.Series(pd.NA, index=df.index, dtype="boolean")
    sa_bad_flag.loc[has_sa_metric] = sa_cons_bad.loc[has_sa_metric].to_numpy(dtype="bool")
    df["state_admin_mail_conservation_bad_flag"] = sa_bad_flag
    has_sa_src = (
        df["state_admin_mail_source"].notna().to_numpy(dtype="bool")
        if "state_admin_mail_source" in df.columns
        else np.zeros(len(df), dtype="bool")
    )
    df["has_state_admin_mail_detail"] = has_sa_src & has_sa_metric

    usps_co = _bridge_usps_spm_to_county(tracker)
    if not usps_co.empty:
        df = _left_merge_unique(df, usps_co, on=("Year", "county_fips_2022"))
    df["usps_spm_bridged_flag"] = _bool_series(df, "usps_spm_bridged_flag")

    funnel_df = _collect_mail_lifecycle_funnel_7state(tracker)
    if not funnel_df.empty:
        df = _left_merge_unique(df, funnel_df, on=("Year", "county_fips_2022"))
        acc_gt_ret_m = (
            _nullable_bool_series(df, "mail_funnel_accepted_gt_returned_flag")
            .eq(True)
            .fillna(False)
        )
        if acc_gt_ret_m.any():
            for _fn_rate in ("mail_funnel_unreturned_rate", "mail_funnel_late_rejection_rate"):
                if _fn_rate in df.columns:
                    df[_fn_rate] = _num_series(df, _fn_rate).mask(acc_gt_ret_m, np.nan)

    late_risk_df = _collect_mail_lifecycle_late_risk(tracker)
    if not late_risk_df.empty:
        df = _left_merge_unique(df, late_risk_df, on=("Year", "county_fips_2022"))
        # Time-aligned mail_lifecycle_late_risk governs usps_mod_has_sdc_or_mpfr using strict
        # Kleene three-valued OR: True if either flag is True, False ONLY if both flags are
        # explicitly False, and pd.NA whenever one flag is NA and the other is False/NA.
        sdc_b = _nullable_bool_series(df, "usps_sdc_active_flag")
        mpfr_b = _nullable_bool_series(df, "usps_mpfr_lpc_affected_flag")
        any_true = (sdc_b == True).fillna(False) | (mpfr_b == True).fillna(False)  # noqa: E712
        both_false = (sdc_b == False).fillna(False) & (mpfr_b == False).fillna(False)  # noqa: E712
        derived_mod = pd.Series(pd.NA, index=df.index, dtype="boolean")
        derived_mod = derived_mod.mask(any_true, True)
        derived_mod = derived_mod.mask(both_false, False)
        existing_mod = (
            _nullable_bool_series(df, "usps_mod_has_sdc_or_mpfr")
            if "usps_mod_has_sdc_or_mpfr" in df.columns
            else pd.Series(pd.NA, index=df.index, dtype="boolean")
        )
        # Restrict static usps_spm_county_rollup modernization fallback strictly to Year >= 2026.
        rollup_fallback = existing_mod.where((df["Year"] >= 2026).fillna(False), pd.NA)
        df["usps_mod_has_sdc_or_mpfr"] = derived_mod.where(derived_mod.notna(), rollup_fallback)

    # Wave 7-E: USPS post-RTO 50-mile hub routing exposure (STRICTLY gated to Year >= 2026!)
    usps_rto = tracker.load_first(
        "usps_rto_county_exposure_2026", ("usps_rto_county_exposure_2026*.parquet",)
    )
    if usps_rto is not None and not usps_rto.empty:
        rto_sub = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(usps_rto, ("county_fips_2022",)),
                "usps_rto_gt50mi_share": _num_series(usps_rto, "rto_gt50mi_res_share"),
                "usps_rto_majority_gt50mi_flag": _nullable_bool_series(
                    usps_rto, "is_rto_gt50mi_majority_county"
                ),
                "usps_rto_mean_hub_distance_miles": _num_series(
                    usps_rto, "res_weighted_dist_to_hub_miles"
                ),
                "usps_rto_imb_probe_stratum": (
                    clean_opt_str(usps_rto["imb_probe_sampling_stratum"])
                    if "imb_probe_sampling_stratum" in usps_rto.columns
                    else pd.Series(pd.NA, index=usps_rto.index, dtype="string")
                ),
            }
        ).dropna(subset=["county_fips_2022"])
        if not rto_sub.empty:
            df = _left_merge_unique(df, rto_sub, on=("county_fips_2022",))
            is_post_rto = (df["Year"] >= 2026).fillna(False)
            for col in (
                "usps_rto_gt50mi_share",
                "usps_rto_majority_gt50mi_flag",
                "usps_rto_mean_hub_distance_miles",
                "usps_rto_imb_probe_stratum",
            ):
                if col in df.columns:
                    df[col] = df[col].where(is_post_rto, pd.NA)

    # Wave 7-A: Law-in-Force master panel mail rules on (Year, State_Abbr)
    lif_df = _collect_law_in_force_panel(tracker)
    if not lif_df.empty:
        df = _left_merge_unique(
            df,
            lif_df[
                [
                    "Year",
                    "State_Abbr",
                    "lif_mail_cure_flag",
                    "lif_mail_receipt_deadline_kind",
                    "lif_all_mail_voting_flag",
                    "lif_mail_excuse_required_flag",
                ]
            ],
            on=("Year", "State_Abbr"),
        )

    est_lost = (unret + rej).where(unret.notna() & rej.notna() & (~mail_est_lost_bad), np.nan)
    df["estimated_unreturned_plus_rejected_mail"] = est_lost
    # Meredith et al. (2024): EAVS mail rejection totals strictly understate lost mail votes.
    has_mail = (sent > 0).fillna(False) | (ret > 0).fillna(False) | (rej > 0).fillna(False)
    caveat_flag = pd.Series(pd.NA, index=df.index, dtype="boolean")
    has_est = est_lost.notna()
    caveat_flag.loc[has_est] = has_mail.loc[has_est].to_numpy(dtype="bool")
    df["lost_votes_understate_caveat_flag"] = caveat_flag

    return _finalize_mart(
        df,
        spec_key="mart_2_mail_rejection_lost_votes",
        schema=MART_2_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 3: List Maintenance, Policy & Expected-Churn Purge Detector
# ---------------------------------------------------------------------------


def _collect_state_nvra_removals(tracker: _SourceTracker) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return ``(county_nvra_df, state_nvra_df)`` from KY (statewide) and WI/UT/TN (county)."""
    county_frames: list[pd.DataFrame] = []
    state_frames: list[pd.DataFrame] = []

    # KY monthly removals (strictly state-level -> never broadcast into county removals!)
    ky = tracker.load_first("ky_removals_monthly", ("ky_removals_monthly*.parquet",))
    if ky is not None and not ky.empty:
        w = pd.DataFrame(
            {
                "Year": _safe_year_col(ky, ("report_year", "Year")),
                "State_Abbr": _safe_state_col(ky),
                "tot": _num_series(ky, "total_removals"),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not w.empty:
            agg = w.groupby(["Year", "State_Abbr"], as_index=False).agg(
                state_nvra_removals_statewide=("tot", _sum_min1),
            )
            agg["state_nvra_source"] = "ky_removals"
            agg["state_nvra_geo_level"] = "state"
            state_frames.append(agg)

    # WI municipal list maintenance -> county rollup (map odd biennial report_year 2023 -> 2024).
    # Exclude the 58 multi-county municipalities ("MULTIPLE COUNTIES", e.g., City of Milwaukee)
    # so county-grain state_nvra_removals_total aligns strictly apples-to-apples with EAVS county
    # denominators (all 58 multi-county municipalities remain at full fidelity in mart_9).
    wi = tracker.load_first("wi_list_maintenance", ("wi_list_maintenance_muni*.parquet",))
    if wi is not None and not wi.empty:
        wi_single = wi.copy()
        muni_col = _first_present_col(wi_single, ("municipality_name", "Jurisdiction_Name"))
        if muni_col is not None:
            is_mc = (
                wi_single[muni_col]
                .astype("string")
                .str.upper()
                .str.contains("MULTIPLE COUNTIES", na=False)
            )
            wi_single = wi_single.loc[~is_mc].copy()
        if "is_multi_county" in wi_single.columns:
            wi_single = wi_single.loc[
                ~_nullable_bool_series(wi_single, "is_multi_county").fillna(False)
            ].copy()
        yr_raw = _safe_year_col(wi_single, ("report_year", "Year"))
        yr_cycle = ((yr_raw + 1) // 2) * 2
        w = pd.DataFrame(
            {
                "Year": yr_cycle,
                "county_fips_2022": _safe_county_col(wi_single),
                "tot": _num_series(wi_single, "total_deactivated"),
                "inact": _num_series(wi_single, "no_response"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not w.empty:
            agg = w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                state_nvra_removals_total=("tot", _sum_min1),
                state_nvra_inactive_purge=("inact", _sum_min1),
            )
            agg["state_nvra_source"] = "wi_list_maint"
            agg["state_nvra_geo_level"] = "county"
            county_frames.append(agg)

    # UT monthly NVRA county (filter strictly to record_category == "voters_removed"!)
    ut = tracker.load_first("ut_nvra_monthly", ("ut_nvra_monthly_county*.parquet",))
    if ut is not None and not ut.empty:
        ut_filtered = ut.copy()
        if "record_category" in ut_filtered.columns:
            cat_low = ut_filtered["record_category"].astype("string").str.strip().str.lower()
            ut_filtered = ut_filtered.loc[cat_low == "voters_removed"].copy()
        w = pd.DataFrame(
            {
                "Year": _safe_year_col(ut_filtered),
                "county_fips_2022": _safe_county_col(ut_filtered),
                "tot": _num_series(ut_filtered, "record_count"),
                "reason": ut_filtered.get("removal_reason", pd.Series("", index=ut_filtered.index))
                .astype("string")
                .str.lower(),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not w.empty:
            w["inact"] = np.where(
                w["reason"].str.contains("inact|no.?vote|confirm|nvra", na=False), w["tot"], 0.0
            )
            agg = w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                state_nvra_removals_total=("tot", _sum_min1),
                state_nvra_inactive_purge=("inact", _sum_min1),
            )
            agg["state_nvra_source"] = "ut_nvra"
            agg["state_nvra_geo_level"] = "county"
            county_frames.append(agg)

    # TN 6-month PDF reg/purge
    tn = tracker.load_first("tn_sixmonth_purge", ("tn_sixmonth_reg_purge*.parquet",))
    if tn is not None and not tn.empty:
        w = pd.DataFrame(
            {
                "Year": _safe_year_col(tn),
                "county_fips_2022": _safe_county_col(tn),
                "tot": _num_series(tn, "purge_total"),
                "inact": _num_series(tn, "purge_inactive"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not w.empty:
            agg = w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                state_nvra_removals_total=("tot", _sum_min1),
                state_nvra_inactive_purge=("inact", _sum_min1),
            )
            agg["state_nvra_source"] = "tn_sixmonth_pdf"
            agg["state_nvra_geo_level"] = "county"
            county_frames.append(agg)

    co_df = (
        pd.concat(county_frames, ignore_index=True).drop_duplicates(
            subset=["Year", "county_fips_2022"], keep="first"
        )
        if county_frames
        else pd.DataFrame()
    )
    st_df = (
        pd.concat(state_frames, ignore_index=True).drop_duplicates(
            subset=["Year", "State_Abbr"], keep="first"
        )
        if state_frames
        else pd.DataFrame()
    )
    return co_df, st_df


def _reconcile_expected_churn_bitemporal(
    churn: pd.DataFrame,
    *,
    data_dir: Path,
) -> pd.DataFrame:
    """Reconcile legacy 2020 county mortality rows (SD 46113, CT 09001-09015) onto 2022 FIPS.

    Handles both freshly built bridged ``expected_churn_county_year`` tables (no-op) and
    previously staged harvests where CDC WONDER ``county_fips_2020`` rows were outer-joined
    directly without bitemporal bridging.
    """
    if churn.empty:
        return churn
    work = pd.DataFrame(
        {
            "Year": _safe_year_col(churn),
            "county_fips_2022": _safe_county_col(churn),
            "migration_outflow_count": _num_series(churn, "migration_outflow_count"),
            "adult_deaths_count": _num_series(churn, "adult_deaths_count"),
            "denominator_population": _num_series(churn, "denominator_population"),
            "expected_natural_churn_count": _num_series(churn, "expected_natural_churn_count"),
            "expected_natural_churn_rate": _num_series(churn, "expected_natural_churn_rate"),
            "churn_components_complete": (
                _bool_series(churn, "churn_components_complete")
                if "churn_components_complete" in churn.columns
                else _num_series(churn, "expected_natural_churn_count").notna()
            ),
            "_mort_suppressed": (
                _bool_series(churn, "is_mortality_suppressed").fillna(False).astype(bool)
                if "is_mortality_suppressed" in churn.columns
                else pd.Series(False, index=churn.index, dtype=bool)
            ),
        }
    ).dropna(subset=["Year", "county_fips_2022"])
    if work.empty:
        return work

    # 1. Exact 1:1 historical renames/merges (e.g. Shannon 46113 -> Oglala Lakota 46102,
    # Bedford City 51515 -> Bedford County 51019)
    overrides = load_historical_overrides()
    rename_map: dict[str, str] = {}
    for rec in overrides.to_dict(orient="records"):
        c20 = str(rec.get("county_fips_2020") or "").strip()
        c22 = str(rec.get("county_fips_2022") or "").strip()
        if len(c20) == 5 and c20.isdigit() and len(c22) == 5 and c22.isdigit() and c20 != c22:
            rename_map[c20] = c22

    # Separate CT legacy rows (09001-09015) so we can allocate them onto 09110-09190 if needed.
    ct_leg_mask = work["county_fips_2022"].isin(_CT_LEGACY_FIPS)
    ct_leg_rows = work.loc[ct_leg_mask & work["adult_deaths_count"].notna()].copy()
    non_ct_leg = work.loc[~ct_leg_mask].copy()

    # Apply 1:1 historical renames on non-CT rows and coalesce split migration + mortality rows
    non_ct_leg["_was_renamed"] = non_ct_leg["county_fips_2022"].isin(rename_map)
    if rename_map and non_ct_leg["_was_renamed"].any():
        non_ct_leg["county_fips_2022"] = non_ct_leg["county_fips_2022"].replace(rename_map)

    # A coalesced constituent fails closed on mortality if explicitly suppressed OR if a
    # renamed legacy mortality-only row carries NaN deaths (matching expected_churn.py).
    non_ct_leg["_constituent_mort_suppressed"] = non_ct_leg["_mort_suppressed"] | (
        non_ct_leg["_was_renamed"]
        & non_ct_leg["adult_deaths_count"].isna()
        & non_ct_leg["migration_outflow_count"].isna()
    )
    non_ct_leg["_force_recompute"] = False

    if non_ct_leg.duplicated(subset=["Year", "county_fips_2022"]).any():
        grp = non_ct_leg.groupby(["Year", "county_fips_2022"], as_index=False).agg(
            migration_outflow_count=("migration_outflow_count", _sum_min1),
            adult_deaths_count=("adult_deaths_count", _sum_min1),
            denominator_population=("denominator_population", _sum_min1),
            expected_natural_churn_count=("expected_natural_churn_count", "first"),
            expected_natural_churn_rate=("expected_natural_churn_rate", "first"),
            churn_components_complete=("churn_components_complete", "any"),
            _any_suppressed=("_constituent_mort_suppressed", "any"),
            _row_count=("_was_renamed", "size"),
        )
        coalesced = grp["_row_count"] > 1
        # Fail closed when any coalesced constituent had suppressed/missing mortality.
        grp.loc[coalesced & grp["_any_suppressed"], "adult_deaths_count"] = np.nan
        grp["_force_recompute"] = coalesced
        non_ct_leg = grp.drop(columns=["_any_suppressed", "_row_count"])
    else:
        non_ct_leg = non_ct_leg.drop(
            columns=["_mort_suppressed", "_was_renamed", "_constituent_mort_suppressed"]
        )

    # 2. Allocate unbridged CT legacy county deaths -> CT Planning Regions via voter shares
    if not ct_leg_rows.empty:
        ct_pr_missing = non_ct_leg["county_fips_2022"].isin(_CT_PLANNING_REGION_FIPS) & (
            non_ct_leg["adult_deaths_count"].isna()
        )
        if ct_pr_missing.any():
            bridge_df = _load_or_build_county_bridge(data_dir)
            share_col = (
                "voter_share_of_2020_county"
                if "voter_share_of_2020_county" in bridge_df.columns
                else "town_share_of_2020_county"
            )
            if not bridge_df.empty and share_col in bridge_df.columns:
                ct_br = bridge_df.loc[
                    bridge_df["county_fips_2020"].isin(_CT_LEGACY_FIPS)
                    & bridge_df["county_fips_2022"].isin(_CT_PLANNING_REGION_FIPS),
                    ["county_fips_2020", "county_fips_2022", share_col],
                ].copy()
                if not ct_br.empty:
                    expected_parts = ct_br.groupby("county_fips_2022")["county_fips_2020"].nunique()
                    leg_deaths = (
                        ct_leg_rows.groupby(["Year", "county_fips_2022"], as_index=False)[
                            "adult_deaths_count"
                        ]
                        .first()
                        .rename(columns={"county_fips_2022": "county_fips_2020"})
                    )
                    alloc_m = leg_deaths.merge(ct_br, on="county_fips_2020", how="inner")
                    if not alloc_m.empty:
                        alloc_m["_part_d"] = alloc_m["adult_deaths_count"].astype(
                            "float64"
                        ) * alloc_m[share_col].astype("float64")
                        pr_agg = alloc_m.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                            _alloc_d=("_part_d", "sum"),
                            _n_parts=("county_fips_2020", "nunique"),
                        )
                        pr_agg["_exp_parts"] = pr_agg["county_fips_2022"].map(expected_parts)
                        pr_valid = pr_agg.loc[pr_agg["_n_parts"] == pr_agg["_exp_parts"]].copy()
                        if not pr_valid.empty:
                            non_ct_leg = non_ct_leg.merge(
                                pr_valid[["Year", "county_fips_2022", "_alloc_d"]],
                                on=["Year", "county_fips_2022"],
                                how="left",
                            )
                            filled_ct = (
                                non_ct_leg["adult_deaths_count"].isna()
                                & non_ct_leg["_alloc_d"].notna()
                            )
                            non_ct_leg["adult_deaths_count"] = non_ct_leg[
                                "adult_deaths_count"
                            ].fillna(non_ct_leg["_alloc_d"])
                            non_ct_leg["_force_recompute"] = (
                                non_ct_leg["_force_recompute"] | filled_ct
                            )
                            non_ct_leg = non_ct_leg.drop(columns=["_alloc_d"])

    # Recompute expected churn unconditionally on coalesced/allocated rows (never retaining
    # stale pre-merge counts/rates) and fill missing values where both components now exist.
    mig = _num_series(non_ct_leg, "migration_outflow_count")
    deaths = _num_series(non_ct_leg, "adult_deaths_count")
    denom = _num_series(non_ct_leg, "denominator_population")
    both_ok = mig.notna() & deaths.notna()
    recalc_cnt = (mig + deaths).where(both_ok, np.nan)
    recalc_rate = safe_rate(recalc_cnt, denom)
    force_mask = non_ct_leg["_force_recompute"].astype(bool)

    non_ct_leg["expected_natural_churn_count"] = np.where(
        force_mask,
        recalc_cnt,
        non_ct_leg["expected_natural_churn_count"].fillna(recalc_cnt),
    )
    non_ct_leg["expected_natural_churn_rate"] = np.where(
        force_mask,
        recalc_rate,
        non_ct_leg["expected_natural_churn_rate"].fillna(
            safe_rate(non_ct_leg["expected_natural_churn_count"], denom)
        ),
    )
    non_ct_leg["churn_components_complete"] = np.where(
        force_mask,
        both_ok,
        non_ct_leg["churn_components_complete"].astype(bool) | both_ok,
    )
    return non_ct_leg.drop(columns=["_force_recompute"])


_SENTINEL_FORBIDDEN_RACE_VINTAGES: tuple[str, ...] = ("bisg", "birdie", "modeled", "imputed")
_SENTINEL_REMOVAL_TRANSITIONS: frozenset[str] = frozenset(
    {
        "active_to_removed",
        "inactive_to_removed",
        "active_to_dropped_from_file",
        "inactive_to_dropped_from_file",
    }
)


def _extract_k11_panel_and_race_gaps(k11_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Extract snapshot metadata and strictly self-reported k >= 11 racial removal gaps."""
    if k11_df.empty:
        return pd.DataFrame(), pd.DataFrame()
    w = k11_df.copy()
    w["county_fips_2022"] = _safe_county_col(w)
    w["State_Abbr"] = _safe_state_col(w)
    w["snapshot_t0_date"] = clean_opt_str(
        w.get("snapshot_t0_date", pd.Series(pd.NA, index=w.index))
    )
    w["snapshot_t1_date"] = clean_opt_str(
        w.get("snapshot_t1_date", pd.Series(pd.NA, index=w.index))
    )
    t1_yr = pd.to_numeric(w["snapshot_t1_date"].str.slice(0, 4), errors="coerce").astype("Int64")
    w["Year"] = _safe_year_col(w, ("Year", "election_year")).fillna(t1_yr)
    t0_dt = pd.to_datetime(w["snapshot_t0_date"], errors="coerce")
    t1_dt = pd.to_datetime(w["snapshot_t1_date"], errors="coerce")
    w["_interval_days"] = (t1_dt - t0_dt).dt.days.astype("float64")
    w = w.dropna(subset=["Year", "county_fips_2022"])
    if w.empty:
        return pd.DataFrame(), pd.DataFrame()

    # Select longest interval_days window per (Year, county_fips_2022)
    win_cols = [
        "Year",
        "county_fips_2022",
        "snapshot_t0_date",
        "snapshot_t1_date",
        "_interval_days",
    ]
    best_win = (
        w[win_cols]
        .drop_duplicates()
        .sort_values(
            ["Year", "county_fips_2022", "_interval_days", "snapshot_t1_date", "snapshot_t0_date"],
            ascending=[True, True, False, False, False],
            kind="mergesort",
        )
        .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
    )
    w = w.merge(
        best_win[["Year", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"]],
        on=["Year", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"],
        how="inner",
    )

    # 1. Overall t0_panel churn fallback + snapshot metadata
    cohort = (
        w["cohort_group"].astype("string").str.strip().str.lower()
        if "cohort_group" in w.columns
        else pd.Series("t0_panel", index=w.index, dtype="string")
    )
    sdim = (
        w["stratification_dim"].astype("string").str.strip().str.lower()
        if "stratification_dim" in w.columns
        else pd.Series("overall", index=w.index, dtype="string")
    )
    trans = (
        w["status_transition"].astype("string").str.strip().str.lower()
        if "status_transition" in w.columns
        else pd.Series("", index=w.index, dtype="string")
    )
    suppressed = _bool_series(w, "is_suppressed")

    meta_rows: list[dict[str, Any]] = []
    for (yr, cfips), grp in w.groupby(["Year", "county_fips_2022"], sort=True):
        ov_mask = (cohort.loc[grp.index] == "t0_panel") & (sdim.loc[grp.index] == "overall")
        ov = grp.loc[ov_mask]
        rem_ov = ov.loc[(trans.loc[ov.index] == "active_to_removed") & (~suppressed.loc[ov.index])]
        churn_val = (
            float(_num_series(rem_ov, "voter_churn_rate").iloc[0])
            if not rem_ov.empty and _num_series(rem_ov, "voter_churn_rate").notna().any()
            else float("nan")
        )
        iv = grp["_interval_days"].dropna()
        lic = (
            clean_opt_str(grp["data_license"]).dropna()
            if "data_license" in grp.columns
            else pd.Series(dtype="string")
        )
        meta_rows.append(
            {
                "Year": int(yr),
                "county_fips_2022": str(cfips),
                "_k11_voter_churn_rate": churn_val,
                "_k11_interval_days": float(iv.iloc[0]) if not iv.empty else float("nan"),
                "sentinel_snapshot_t0_date": grp["snapshot_t0_date"].iloc[0],
                "sentinel_snapshot_t1_date": grp["snapshot_t1_date"].iloc[0],
                "sentinel_source_license": str(lic.iloc[0]) if not lic.empty else pd.NA,
            }
        )
    meta_df = pd.DataFrame(meta_rows)

    # 2. Strictly self-reported race removal gaps (honoring KILL_birdie_race_disparity_publishing)
    race_rows: list[dict[str, Any]] = []
    if "stratification_dim" in w.columns and "stratum_value" in w.columns:
        sr_mask = (
            (cohort == "t0_panel")
            & (sdim == "self_reported_race")
            & w["State_Abbr"].isin(SELF_REPORTED_RACE_STATES)
        )
        if "race_taxonomy_vintage" in w.columns:
            rv_low = w["race_taxonomy_vintage"].astype("string").str.strip().str.lower().fillna("")
            for tok in _SENTINEL_FORBIDDEN_RACE_VINTAGES:
                sr_mask = sr_mask & (~rv_low.str.contains(tok, regex=False))
        sr = w.loc[sr_mask].copy()
        if not sr.empty:
            sr["_race"] = sr["stratum_value"].astype("string").str.strip().str.upper()
            sr["_trans"] = trans.loc[sr.index]
            sr["_supp"] = suppressed.loc[sr.index]
            sr["_cnt"] = _num_series(sr, "voter_count")
            for (yr, cfips), grp in sr.groupby(["Year", "county_fips_2022"], sort=True):
                rates: dict[str, float] = {}
                for r_tok in ("WHITE", "BLACK", "HISPANIC"):
                    sub = grp.loc[grp["_race"] == r_tok]
                    # Fail closed if ANY transition cell in this race cohort is suppressed or null
                    if sub.empty or sub["_supp"].any() or sub["_cnt"].isna().any():
                        continue
                    tot_n = float(sub["_cnt"].sum())
                    if tot_n < 11.0:
                        continue
                    rem_sub = sub.loc[sub["_trans"].isin(_SENTINEL_REMOVAL_TRANSITIONS)]
                    rem_n = float(rem_sub["_cnt"].sum()) if not rem_sub.empty else 0.0
                    # Enforce k >= 11 on positive numerator counts as well (0 allowed cleanly)
                    if 0.0 < rem_n < 11.0:
                        continue
                    rates[r_tok] = rem_n / tot_n
                if "WHITE" in rates and ("BLACK" in rates or "HISPANIC" in rates):
                    bw_gap = (
                        (rates["BLACK"] - rates["WHITE"]) * 100.0
                        if "BLACK" in rates
                        else float("nan")
                    )
                    hw_gap = (
                        (rates["HISPANIC"] - rates["WHITE"]) * 100.0
                        if "HISPANIC" in rates
                        else float("nan")
                    )
                    race_rows.append(
                        {
                            "Year": int(yr),
                            "county_fips_2022": str(cfips),
                            "_k11_bw_gap_pp": bw_gap,
                            "_k11_hw_gap_pp": hw_gap,
                            "_k11_race_source": "self_reported",
                        }
                    )
    race_df = pd.DataFrame(race_rows)
    return meta_df, race_df


def _collect_sentinel_churn_and_anomalies(tracker: _SourceTracker) -> pd.DataFrame:
    """Load Wave 2 sentinel churn anomaly scores and k >= 11 transitions (self-reported gated)."""
    anom = tracker.load_first(
        "sentinel_churn_anomaly_scores", ("sentinel_churn_anomaly_scores*.parquet",)
    )
    k11 = tracker.load_first("sentinel_voter_churn_k11", ("sentinel_voter_churn_k11*.parquet",))
    if k11 is None or k11.empty:
        k11 = tracker.load_first(
            "county_status_transitions", ("county_status_transitions*.parquet",)
        )

    k11_meta, k11_race = (
        _extract_k11_panel_and_race_gaps(k11)
        if k11 is not None and not k11.empty
        else (pd.DataFrame(), pd.DataFrame())
    )

    if anom is not None and not anom.empty:
        a = anom.copy()
        a["county_fips_2022"] = _safe_county_col(a)
        t1_s = (
            clean_opt_str(a["snapshot_t1_date"])
            if "snapshot_t1_date" in a.columns
            else pd.Series(pd.NA, index=a.index, dtype="string")
        )
        t0_s = (
            clean_opt_str(a["snapshot_t0_date"])
            if "snapshot_t0_date" in a.columns
            else pd.Series(pd.NA, index=a.index, dtype="string")
        )
        a["Year"] = _safe_year_col(a, ("Year", "election_year")).fillna(
            pd.to_numeric(t1_s.str.slice(0, 4), errors="coerce").astype("Int64")
        )
        tier_s = (
            clean_opt_str(a["data_source_tier"]).str.lower()
            if "data_source_tier" in a.columns
            else pd.Series("sentinel_roll_panel", index=a.index, dtype="string")
        )
        # Prefer sentinel_roll_panel (rank 1) over eavs_a12_national (rank 2) when same Year
        a["_tier_rank"] = np.where((tier_s == "sentinel_roll_panel").fillna(False), 1, 2)
        win_days = _num_series(a, "window_days").fillna(_num_series(a, "interval_days"))
        a["_win_days"] = win_days
        a["_t1_sort"] = t1_s.fillna("")
        a["_t0_sort"] = t0_s.fillna("")
        a = a.dropna(subset=["Year", "county_fips_2022"])
        if not a.empty:
            a = (
                a.sort_values(
                    ["Year", "county_fips_2022", "_tier_rank", "_win_days", "_t1_sort", "_t0_sort"],
                    ascending=[True, True, True, False, False, False],
                    kind="mergesort",
                )
                .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
                .reset_index(drop=True)
            )
            eric_col = _first_present_col(a, ("eric_status", "eric_regime_at_cycle"))
            obs_rate = _num_series(a, "observed_removal_rate").fillna(
                _num_series(a, "voter_churn_rate")
            )
            exp_rate = _num_series(a, "expected_demographic_churn_rate").fillna(
                _num_series(a, "expected_churn_rate")
            )
            z_score = _num_series(a, "excess_churn_zscore").fillna(
                _num_series(a, "sentinel_churn_anomaly_z")
            )
            a_tier = (
                clean_opt_str(a["data_source_tier"]).str.lower()
                if "data_source_tier" in a.columns
                else pd.Series("sentinel_roll_panel", index=a.index, dtype="string")
            )
            lic_s = (
                clean_opt_str(a["data_license"])
                if "data_license" in a.columns
                else (
                    clean_opt_str(a["sentinel_source_license"])
                    if "sentinel_source_license" in a.columns
                    else pd.Series(pd.NA, index=a.index, dtype="string").mask(
                        (a_tier == "eavs_a12_national").fillna(False),
                        _EAVS_PUBLIC_DOMAIN_LICENSE,
                    )
                )
            )
            # Gate any directly embedded racial removal gaps strictly by self_reported / blind gate
            bw_raw = _num_series(a, "black_vs_white_removal_gap_pp").fillna(
                _num_series(a, "sentinel_black_vs_white_removal_gap_pp")
            )
            hw_raw = _num_series(a, "hisp_vs_white_removal_gap_pp").fillna(
                _num_series(a, "sentinel_hisp_vs_white_removal_gap_pp")
            )
            r_src_raw = (
                clean_opt_str(a["race_disparity_source"]).str.lower()
                if "race_disparity_source" in a.columns
                else pd.Series(pd.NA, index=a.index, dtype="string")
            )
            birdie_ok = _nullable_bool_series(a, "birdie_gate_passed").fillna(False)
            is_self_rep = (r_src_raw == "self_reported").fillna(False)
            allow_gap = is_self_rep | birdie_ok
            has_raw_gap = (bw_raw.notna() | hw_raw.notna() | r_src_raw.notna()).fillna(False)
            r_src_out = pd.Series(pd.NA, index=a.index, dtype="string")
            r_src_out = r_src_out.mask(is_self_rep, "self_reported")
            r_src_out = r_src_out.mask((~is_self_rep) & birdie_ok, "birdie_validated")
            r_src_out = r_src_out.mask(has_raw_gap & (~allow_gap), "suppressed_kill_gate")

            res = pd.DataFrame(
                {
                    "Year": a["Year"],
                    "county_fips_2022": a["county_fips_2022"],
                    "voter_churn_rate": obs_rate,
                    "sentinel_expected_churn_rate": exp_rate,
                    "sentinel_eb_posterior_churn_rate": _num_series(a, "eb_posterior_churn_rate"),
                    "sentinel_churn_anomaly_z": z_score,
                    "sentinel_nmf_residual": _num_series(a, "nmf_reconstruction_residual"),
                    "sentinel_churn_anomaly_flag": _nullable_bool_series(
                        a, "is_churn_anomaly_flag"
                    ),
                    "sentinel_data_source_tier": (
                        clean_opt_str(a["data_source_tier"])
                        if "data_source_tier" in a.columns
                        else pd.Series("sentinel_roll_panel", index=a.index, dtype="string")
                    ),
                    "sentinel_eric_status": (
                        clean_opt_str(a[eric_col])
                        if eric_col
                        else pd.Series(pd.NA, index=a.index, dtype="string")
                    ),
                    "sentinel_interval_days": a["_win_days"],
                    "sentinel_snapshot_t0_date": (
                        clean_opt_str(a["snapshot_t0_date"])
                        if "snapshot_t0_date" in a.columns
                        else pd.Series(pd.NA, index=a.index, dtype="string")
                    ),
                    "sentinel_snapshot_t1_date": (
                        clean_opt_str(a["snapshot_t1_date"])
                        if "snapshot_t1_date" in a.columns
                        else pd.Series(pd.NA, index=a.index, dtype="string")
                    ),
                    "sentinel_black_vs_white_removal_gap_pp": bw_raw.where(allow_gap, np.nan),
                    "sentinel_hisp_vs_white_removal_gap_pp": hw_raw.where(allow_gap, np.nan),
                    "sentinel_race_disparity_source": r_src_out,
                    "sentinel_source_license": lic_s,
                }
            )
            if not k11_meta.empty:
                res = res.merge(
                    k11_meta.rename(
                        columns={
                            "sentinel_snapshot_t0_date": "_k11_t0",
                            "sentinel_snapshot_t1_date": "_k11_t1",
                            "sentinel_source_license": "_k11_lic",
                        }
                    ),
                    on=["Year", "county_fips_2022"],
                    how="left",
                )
                # Scope k11 provenance fallback strictly to sentinel_roll_panel rows so future
                # <= 2024 k11 snapshots never overwrite eavs_a12_national dates or licenses.
                is_panel_row = (
                    clean_opt_str(res["sentinel_data_source_tier"]).str.lower()
                    == "sentinel_roll_panel"
                ).fillna(False)
                res["voter_churn_rate"] = res["voter_churn_rate"].where(
                    (~is_panel_row) | res["voter_churn_rate"].notna(),
                    res["_k11_voter_churn_rate"],
                )
                res["sentinel_interval_days"] = res["sentinel_interval_days"].where(
                    (~is_panel_row) | res["sentinel_interval_days"].notna(),
                    res["_k11_interval_days"],
                )
                res["sentinel_snapshot_t0_date"] = (
                    res["sentinel_snapshot_t0_date"]
                    .astype("string")
                    .where(
                        (~is_panel_row) | res["sentinel_snapshot_t0_date"].notna(),
                        res["_k11_t0"].astype("string"),
                    )
                )
                res["sentinel_snapshot_t1_date"] = (
                    res["sentinel_snapshot_t1_date"]
                    .astype("string")
                    .where(
                        (~is_panel_row) | res["sentinel_snapshot_t1_date"].notna(),
                        res["_k11_t1"].astype("string"),
                    )
                )
                res["sentinel_source_license"] = (
                    res["sentinel_source_license"]
                    .astype("string")
                    .where(
                        (~is_panel_row) | res["sentinel_source_license"].notna(),
                        res["_k11_lic"].astype("string"),
                    )
                )
                res = res.drop(
                    columns=[
                        "_k11_voter_churn_rate",
                        "_k11_interval_days",
                        "_k11_t0",
                        "_k11_t1",
                        "_k11_lic",
                    ]
                )
            if not k11_race.empty:
                res = res.merge(k11_race, on=["Year", "county_fips_2022"], how="left")
                # Never overwrite kill-gated suppressed rows with k11 numeric race gaps.
                allow_k11_race = (
                    clean_opt_str(res["sentinel_race_disparity_source"]).str.lower()
                    != "suppressed_kill_gate"
                ).fillna(True)
                res["sentinel_black_vs_white_removal_gap_pp"] = res[
                    "sentinel_black_vs_white_removal_gap_pp"
                ].where(
                    (~allow_k11_race) | res["sentinel_black_vs_white_removal_gap_pp"].notna(),
                    res["_k11_bw_gap_pp"],
                )
                res["sentinel_hisp_vs_white_removal_gap_pp"] = res[
                    "sentinel_hisp_vs_white_removal_gap_pp"
                ].where(
                    (~allow_k11_race) | res["sentinel_hisp_vs_white_removal_gap_pp"].notna(),
                    res["_k11_hw_gap_pp"],
                )
                res["sentinel_race_disparity_source"] = (
                    res["sentinel_race_disparity_source"]
                    .astype("string")
                    .where(
                        res["sentinel_race_disparity_source"].notna(),
                        res["_k11_race_source"].astype("string"),
                    )
                )
                res = res.drop(columns=["_k11_bw_gap_pp", "_k11_hw_gap_pp", "_k11_race_source"])
            return res

    # Fallback when sentinel_churn_anomaly_scores is absent: emit k >= 11 panel churn & gaps
    if not k11_meta.empty:
        fb = pd.DataFrame(
            {
                "Year": k11_meta["Year"],
                "county_fips_2022": k11_meta["county_fips_2022"],
                "voter_churn_rate": k11_meta["_k11_voter_churn_rate"],
                "sentinel_interval_days": k11_meta["_k11_interval_days"],
                "sentinel_snapshot_t0_date": k11_meta["sentinel_snapshot_t0_date"],
                "sentinel_snapshot_t1_date": k11_meta["sentinel_snapshot_t1_date"],
                "sentinel_data_source_tier": "sentinel_roll_panel",
                "sentinel_source_license": k11_meta["sentinel_source_license"],
            }
        )
        if not k11_race.empty:
            fb = fb.merge(
                k11_race.rename(
                    columns={
                        "_k11_bw_gap_pp": "sentinel_black_vs_white_removal_gap_pp",
                        "_k11_hw_gap_pp": "sentinel_hisp_vs_white_removal_gap_pp",
                        "_k11_race_source": "sentinel_race_disparity_source",
                    }
                ),
                on=["Year", "county_fips_2022"],
                how="left",
            )
        return fb
    return pd.DataFrame()


def _collect_eric_exit_panel_annual(
    tracker: _SourceTracker,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Summarize Wave 7-E ``eric_exit_multistate_panel_2009_2026`` to annual county + state status.

    Returns ``(county_df, state_status_df)`` where ``county_df`` strictly uses ``geo_level ==
    "county"`` rows (stock snapshot for ``active_registered`` preferring Nov > Oct > latest; sum
    for monthly ``removed_total`` flows) and ``state_status_df`` carries ONLY state-level
    ``eric_membership_status`` fallback (e.g., VA) without ever broadcasting state counts.
    """
    eric = tracker.load_first(
        "eric_exit_multistate_panel", ("eric_exit_multistate_panel*.parquet",)
    )
    if eric is None or eric.empty:
        return pd.DataFrame(), pd.DataFrame()
    work = eric.copy()
    work["Year"] = _safe_year_col(work)
    work["State_Abbr"] = _safe_state_col(work)
    work["county_fips_2022"] = _safe_county_col(work, ("county_fips_2022",))
    work["_geo"] = (
        clean_opt_str(work["geo_level"]).str.lower()
        if "geo_level" in work.columns
        else pd.Series("county", index=work.index, dtype="string")
    )
    mo = _num_series(work, "Month").fillna(0.0)
    # Prefer Nov (11), then Oct (10), then Dec (12), then latest non-null month in Year.
    snap_rank = pd.Series(100.0 - mo, index=work.index, dtype="float64")
    snap_rank = snap_rank.mask(mo == 11.0, 0.0)
    snap_rank = snap_rank.mask(mo == 10.0, 1.0)
    snap_rank = snap_rank.mask(mo == 12.0, 2.0)
    work["_snap_rank"] = snap_rank
    work["_act"] = _num_series(work, "active_registered")
    work["_rem"] = _num_series(work, "removed_total")
    work["_status"] = (
        clean_opt_str(work["eric_membership_status"])
        if "eric_membership_status" in work.columns
        else pd.Series(pd.NA, index=work.index, dtype="string")
    )

    def _first_nonnull(s: pd.Series) -> Any:
        nn = s.dropna()
        return nn.iloc[0] if not nn.empty else np.nan

    def _first_nonnull_str(s: pd.Series) -> Any:
        nn = s.dropna()
        return str(nn.iloc[0]) if not nn.empty else pd.NA

    co_sub = (
        work.loc[work["_geo"] == "county"]
        .dropna(subset=["Year", "county_fips_2022"])
        .sort_values(["Year", "county_fips_2022", "_snap_rank"], kind="mergesort")
    )
    co_df = (
        co_sub.groupby(["Year", "county_fips_2022"], as_index=False).agg(
            eric_panel_active_registered=("_act", _first_nonnull),
            eric_panel_removed_total=("_rem", _sum_min1),
            eric_panel_eric_membership_status=("_status", _first_nonnull_str),
        )
        if not co_sub.empty
        else pd.DataFrame()
    )

    st_sub = (
        work.loc[work["_geo"] == "state"]
        .dropna(subset=["Year", "State_Abbr"])
        .sort_values(["Year", "State_Abbr", "_snap_rank"], kind="mergesort")
    )
    st_df = (
        st_sub.groupby(["Year", "State_Abbr"], as_index=False).agg(
            _st_eric_status=("_status", _first_nonnull_str),
        )
        if not st_sub.empty
        else pd.DataFrame()
    )
    return co_df, st_df


def build_mart_3_list_maintenance_policy(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 3: EAVS A12e removals + ERIC/COVI/SDI/MAP/Leg + Expected-Churn detector."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    lm_cols = (
        "regist_tot",
        "regist_actv",
        "regist_inctv",
        "remov_tot",
        "remov_moved",
        "remov_death",
        "remov_convic",
        "remov_novote",
        "confnotc_tot",
        "confnotc_udeliv",
        "confnotc_unret",
        "confnotc_nochange",
        "confnotc_update",
    )
    preloaded_pair = (
        (_preloaded.ts_with_bridge, list(_preloaded.ts_bridge_paths))
        if _preloaded is not None
        else None
    )
    df, valid_ts, core_paths = _build_eavs_county_spine_with_rows(
        base, lm_cols, mask_vt_shift=True, preloaded=preloaded_pair
    )
    # Gate confnotc_update to Year >= 2024 (introduced in EAVS 2024).
    if "eavs_confnotc_update" in df.columns:
        df["eavs_confnotc_update"] = df["eavs_confnotc_update"].where(
            (df["Year"] >= 2024).fillna(False), np.nan
        )
    # Explicit A12e vs A12d disambiguation (NEVER conflate remov_novote with remov_convic!).
    df = df.rename(
        columns={
            "eavs_remov_convic": "eavs_remov_convic_a12d",
            "eavs_remov_novote": "eavs_remov_novote_a12e",
        }
    )
    df["eavs_a12e_verified_not_a12d"] = (
        df["eavs_remov_novote_a12e"].notna() | df["eavs_remov_convic_a12d"].notna()
    ).astype("bool")
    # Exclude sub-county Section A town-level errata (e.g., CT 2024 Windsor 0900387000 in 09110
    # and Stratford 0900174190 in 09120) prior to pairwise county rate aggregation while tracking
    # excluded_errata_voter_share and setting is_partial_county_reporting / partial_intra_county.
    group_keys = ["Year", "State_Abbr", "county_fips_2022"]
    _err_idx_m3 = _load_errata_index()
    valid_ts_for_rates = valid_ts
    if (
        _err_idx_m3.mart3_mask_juris_fips10
        and not valid_ts.empty
        and "FIPSCode" in valid_ts.columns
    ):
        v_yr_m3 = pd.to_numeric(valid_ts["Year"], errors="coerce").tolist()
        v_st_m3 = valid_ts["State_Abbr"].astype("string").str.upper().tolist()
        v_fp_m3 = valid_ts["FIPSCode"].astype("string").str.strip().tolist()
        juris_excl = np.array(
            [
                (
                    pd.notna(y_v)
                    and pd.notna(s_v)
                    and pd.notna(f_v)
                    and (int(y_v), str(s_v), str(f_v)) in _err_idx_m3.mart3_mask_juris_fips10
                )
                for y_v, s_v, f_v in zip(v_yr_m3, v_st_m3, v_fp_m3, strict=True)
            ],
            dtype=bool,
        )
        if juris_excl.any():
            reg_wt = _num_series(valid_ts, "regist_tot").fillna(0.0).clip(lower=0.0)
            wt_df = valid_ts.loc[:, group_keys].copy()
            wt_df["_reg_w"] = reg_wt.to_numpy(dtype="float64")
            wt_df["_ex_w"] = np.where(juris_excl, wt_df["_reg_w"], 0.0)
            wt_df["_cnt"] = 1.0
            wt_df["_ex_cnt"] = juris_excl.astype("float64")
            excl_agg = wt_df.groupby(group_keys, as_index=False, sort=True).agg(
                _tot_w=("_reg_w", "sum"),
                _ex_w=("_ex_w", "sum"),
                _tot_c=("_cnt", "sum"),
                _ex_c=("_ex_cnt", "sum"),
            )
            excl_agg["_excl_err_share"] = np.where(
                excl_agg["_tot_w"] > 0.0,
                excl_agg["_ex_w"] / np.maximum(excl_agg["_tot_w"], 1e-12),
                excl_agg["_ex_c"] / np.maximum(excl_agg["_tot_c"], 1.0),
            )
            excl_hits = excl_agg.loc[
                excl_agg["_ex_c"] > 0.0, [*group_keys, "_excl_err_share"]
            ].copy()
            if not excl_hits.empty:
                df = _left_merge_unique(df, excl_hits, on=group_keys)
                excl_s = _num_series(df, "_excl_err_share").fillna(0.0).clip(0.0, 1.0)
                df["excluded_errata_voter_share"] = excl_s
                df = df.drop(columns=["_excl_err_share"], errors="ignore")
                has_err_excl = (excl_s > 0.0).fillna(False)
                df["is_partial_county_reporting"] = (
                    _bool_series(df, "is_partial_county_reporting") | has_err_excl
                )
                zero_drop = (_num_series(df, "dropped_muni_voter_share") == 0.0).fillna(True)
                df["county_rollup_completeness_tier"] = (
                    df["county_rollup_completeness_tier"]
                    .astype("string")
                    .mask(has_err_excl & zero_drop, "partial_intra_county")
                )
            valid_ts_for_rates = valid_ts.loc[~juris_excl].copy()
    # Pairwise strict-binomial rates (0 <= N <= D) prevent MCD/upstream >1.0 purge/notice leaks.
    excl_frames_m3: list[pd.DataFrame] = []
    for num_c, den_c, rate_col, min_yr in (
        ("remov_tot", "regist_tot", "eavs_purge_rate_tot", None),
        ("remov_novote", "regist_tot", "eavs_a12e_nonvoting_removal_rate", None),
        ("confnotc_tot", "regist_tot", "eavs_confnotc_rate_of_registered", None),
        ("confnotc_unret", "confnotc_tot", "eavs_confnotc_unreturned_share", None),
        ("confnotc_udeliv", "confnotc_tot", "eavs_confnotc_undeliverable_share", None),
        ("confnotc_update", "confnotc_tot", "eavs_confnotc_update_share", 2024),
        ("confnotc_nochange", "confnotc_tot", "eavs_confnotc_nochange_share", None),
        ("regist_actv", "regist_tot", "eavs_active_share_of_registered", None),
    ):
        want_totals = rate_col == "eavs_purge_rate_tot"
        rate_df, excl_df = _pairwise_binomial_rate(
            valid_ts_for_rates,
            group_keys,
            num_c,
            den_c,
            out_col=rate_col,
            return_exclusions=True,
            return_totals=want_totals,
            num_out_col="_m3_rem_tot" if want_totals else None,
            den_out_col="_m3_reg_tot" if want_totals else None,
        )
        if not excl_df.empty:
            if min_yr is not None:
                excl_df = excl_df.loc[(excl_df["Year"] >= min_yr).fillna(False)]
            if not excl_df.empty:
                excl_frames_m3.append(excl_df)
        if not rate_df.empty:
            df = _left_merge_unique(df, rate_df, on=group_keys)
        else:
            df[rate_col] = np.nan
        if min_yr is not None and rate_col in df.columns:
            df[rate_col] = df[rate_col].where((df["Year"] >= min_yr).fillna(False), np.nan)
    if excl_frames_m3:
        df = _apply_pairwise_exclusion_flags(
            df, group_keys, pd.concat(excl_frames_m3, ignore_index=True)
        )
    # Enforce A12e subset containment (remov_novote <= remov_tot <= regist_tot) so
    # eavs_a12e_nonvoting_removal_rate never exceeds eavs_purge_rate_tot.
    rem_novote_s = _num_series(df, "eavs_remov_novote_a12e")
    rem_tot_s = _num_series(df, "eavs_remov_tot")
    reg_tot_s = _num_series(df, "eavs_regist_tot")
    a12e_bad = (rem_tot_s.notna() & rem_novote_s.notna() & (rem_novote_s > rem_tot_s)).fillna(
        False
    ) | (rem_tot_s.notna() & reg_tot_s.notna() & (rem_tot_s > reg_tot_s)).fillna(False)
    df["eavs_a12e_nonvoting_removal_rate"] = _num_series(
        df, "eavs_a12e_nonvoting_removal_rate"
    ).mask(a12e_bad, np.nan)
    remov_zero_sy = _statewide_literal_zero_state_years(valid_ts, "remov_tot", "regist_tot")
    confnotc_zero_sy = _statewide_literal_zero_state_years(valid_ts, "confnotc_tot", "regist_tot")
    if remov_zero_sy:
        rz_mask = _row_key_mask(df, state_year_keys=remov_zero_sy)
        df["eavs_purge_rate_tot"] = _num_series(df, "eavs_purge_rate_tot").mask(rz_mask, np.nan)
        if "_m3_rem_tot" in df.columns:
            df["_m3_rem_tot"] = _num_series(df, "_m3_rem_tot").mask(rz_mask, np.nan)
        if "_m3_reg_tot" in df.columns:
            df["_m3_reg_tot"] = _num_series(df, "_m3_reg_tot").mask(rz_mask, np.nan)
        df["eavs_a12e_nonvoting_removal_rate"] = _num_series(
            df, "eavs_a12e_nonvoting_removal_rate"
        ).mask(rz_mask, np.nan)
    if confnotc_zero_sy:
        cz_mask = _row_key_mask(df, state_year_keys=confnotc_zero_sy)
        df["eavs_confnotc_rate_of_registered"] = _num_series(
            df, "eavs_confnotc_rate_of_registered"
        ).mask(cz_mask, np.nan)

    # Coverage-gated state-year confirmation notice benchmarks & 2024 top reason summary
    ts_raw, sent_raw, topic_paths = _load_eavs_ts_and_sentinels(
        base,
        ts_columns=_MART3_TOPIC_TS_COLS,
        sent_columns=_MART3_TOPIC_SENT_COLS,
        preloaded=_preloaded,
    )
    for p in topic_paths:
        if p not in core_paths:
            core_paths.append(p)
    yrs_2020_plus = _topic_years(ts_raw, min_year=2020)
    if yrs_2020_plus:
        cn_df = compute_confirmation_notice_state_ratios(
            ts_raw, sentinels=sent_raw, years=yrs_2020_plus
        ).reset_index()
        if not cn_df.empty:
            cn_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(cn_df),
                    "State_Abbr": _safe_state_col(cn_df),
                    "state_confnotc_rate_of_registered": _num_series(
                        cn_df, "confnotc_rate_of_registered"
                    ),
                    "state_confnotc_unreturned_share": _num_series(
                        cn_df, "confnotc_unreturned_share"
                    ),
                    "state_confnotc_undeliverable_share": _num_series(
                        cn_df, "confnotc_undeliverable_share"
                    ),
                    "state_confnotc_update_share": _num_series(cn_df, "confnotc_update_share"),
                    "state_confnotc_nochange_share": _num_series(cn_df, "confnotc_nochange_share"),
                    "state_confnotc_share_sum_exceeds_one_flag": _nullable_bool_series(
                        cn_df, "confnotc_share_sum_exceeds_one_flag"
                    ),
                }
            )
            df = _left_merge_unique(df, cn_sub, on=("Year", "State_Abbr"))
    sc_rate = _num_series(df, "state_confnotc_rate_of_registered")
    sc_gt1 = pd.Series(pd.NA, index=df.index, dtype="boolean")
    has_sc = sc_rate.notna()
    sc_gt1.loc[has_sc] = (sc_rate.loc[has_sc] > 1.0).to_numpy()
    df["state_confnotc_rate_exceeds_one_flag"] = sc_gt1
    yrs_2024_plus = _topic_years(ts_raw, min_year=2024)
    if yrs_2024_plus:
        cnr_df = compute_confirmation_notice_reason_shares(
            ts_raw, sentinels=sent_raw, years=yrs_2024_plus
        ).reset_index()
        if not cnr_df.empty:
            ok_rsn = (
                _nullable_bool_series(cnr_df, "meets_coverage_threshold").fillna(False)
                & _num_series(cnr_df, "share_of_notices").notna()
            )
            cnr_ok = cnr_df.loc[ok_rsn].copy()
            if not cnr_ok.empty:
                cnr_ok["_share"] = _num_series(cnr_ok, "share_of_notices")
                cnr_ok["reason_key"] = clean_opt_str(cnr_ok["reason_key"])
                cnr_acct = (
                    cnr_ok.groupby(["Year", "State_Abbr"], as_index=False)["_share"]
                    .sum()
                    .rename(columns={"_share": "state_confnotc_reasons_accounted_share"})
                )
                cnr_top = (
                    cnr_ok.sort_values(
                        ["Year", "State_Abbr", "_share", "reason_key"],
                        ascending=[True, True, False, True],
                        kind="mergesort",
                    )
                    .drop_duplicates(subset=["Year", "State_Abbr"], keep="first")
                    .loc[:, ["Year", "State_Abbr", "reason_key", "_share"]]
                    .rename(
                        columns={
                            "reason_key": "state_confnotc_top_reason_key",
                            "_share": "state_confnotc_top_reason_share",
                        }
                    )
                )
                cnr_summary = cnr_acct.merge(cnr_top, on=["Year", "State_Abbr"], how="left")
                insufficient_acct = (
                    _num_series(cnr_summary, "state_confnotc_reasons_accounted_share") < 0.50
                ).fillna(True)
                if insufficient_acct.any():
                    cnr_summary["state_confnotc_top_reason_key"] = cnr_summary[
                        "state_confnotc_top_reason_key"
                    ].mask(insufficient_acct, pd.NA)
                    cnr_summary["state_confnotc_top_reason_share"] = cnr_summary[
                        "state_confnotc_top_reason_share"
                    ].mask(insufficient_acct, np.nan)
                df = _left_merge_unique(df, cnr_summary, on=("Year", "State_Abbr"))

    # 1. ERIC membership timeline (prefer cleaned policy_survey.parquet, else curated asset)
    ps_path = base / "cleaned" / "policy_survey.parquet"
    df["has_policy_survey"] = False
    if ps_path.is_file():
        core_paths.append(ps_path)
        ps_want = ("Year", "State_Abbr", "eric_member_election_day", "eric_member_intercycle")
        ps_avail = set(pq.read_schema(ps_path).names)
        ps = pd.read_parquet(ps_path, columns=[c for c in ps_want if c in ps_avail])
        if {"Year", "State_Abbr", "eric_member_election_day", "eric_member_intercycle"}.issubset(
            ps.columns
        ):
            eric_sub = ps.loc[
                :, ["Year", "State_Abbr", "eric_member_election_day", "eric_member_intercycle"]
            ].copy()
            eric_sub["Year"] = _safe_year_col(eric_sub)
            eric_sub["State_Abbr"] = _safe_state_col(eric_sub)
            df = _left_merge_unique(df, eric_sub, on=("Year", "State_Abbr"), indicator="_ps_match")
            if "_ps_match" in df.columns:
                df["has_policy_survey"] = df.pop("_ps_match").eq("both").astype("bool")
    if "eric_member_election_day" not in df.columns and not df.empty:
        even_years = sorted({int(y) for y in df["Year"].dropna().tolist() if int(y) % 2 == 0})
        states_present = sorted({str(s) for s in df["State_Abbr"].dropna().tolist()})
        if even_years and states_present:
            eric_cycles = derive_eric_cycle_membership(years=even_years, states=states_present)
            df = _left_merge_unique(
                df,
                eric_cycles[
                    ["Year", "State_Abbr", "eric_member_election_day", "eric_member_intercycle"]
                ],
                on=("Year", "State_Abbr"),
            )

    # 2. COVI
    covi = tracker.load_first("covi", ("covi_values*.parquet", "covi_master*.parquet"))
    if covi is not None and not covi.empty:
        covi_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(covi),
                "State_Abbr": _safe_state_col(covi),
                "covi_final_score": _num_series(covi, "final_covi"),
                "covi_final_rank": _num_series(covi, "final_rank"),
                "covi_2022_irt": _num_series(covi, "covi_2022_irt"),
            }
        )
        df = _left_merge_unique(df, covi_sub, on=("Year", "State_Abbr"))

    # 3. SDI 2.0
    sdi = tracker.load_first("sdi_2_0", ("sdi_2_0_scores*.parquet", "sdi_2_0_panel*.parquet"))
    if sdi is not None and not sdi.empty:
        sdi_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(sdi),
                "State_Abbr": _safe_state_col(sdi),
                "sdi_democracy_mcmc": _num_series(sdi, "democracy_mcmc"),
                "sdi_democracy_additive": _num_series(sdi, "democracy_additive"),
            }
        )
        df = _left_merge_unique(df, sdi_sub, on=("Year", "State_Abbr"))

    # 4. MAP Democracy Maps scores (2026 snapshot gated strictly to Year >= 2024)
    map_df = tracker.load_first("map_scores", ("map_scores_2*.parquet",))
    if map_df is not None and not map_df.empty:
        map_sub = pd.DataFrame(
            {
                "State_Abbr": _safe_state_col(map_df),
                "map_overall_score": _num_series(map_df, "overall_score"),
                "map_overall_score_pct": _num_series(map_df, "overall_score_pct"),
                "map_score_year": _safe_year_col(map_df),
            }
        )
        df = _left_merge_unique(df, map_sub, on=("State_Abbr",))
        yr_ge_2024 = (pd.to_numeric(df["Year"], errors="coerce") >= 2024).fillna(False)
        for col in ("map_overall_score", "map_overall_score_pct", "map_score_year"):
            if col in df.columns:
                df[col] = df[col].where(yr_ge_2024, pd.NA)

    # 5. jloffredo NCSL/VRL state-year legislation summary
    jlo = tracker.load_first("jloffredo", ("jloffredo_state_year_summary*.parquet",))
    if jlo is not None and not jlo.empty:
        jlo_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(jlo),
                "State_Abbr": _safe_state_col(jlo),
                "jloffredo_ncsl_bill_count": _num_series(jlo, "ncsl_bill_count"),
                "jloffredo_ncsl_enacted_count": _num_series(jlo, "ncsl_enacted_count"),
                "jloffredo_vrl_bill_count": _num_series(jlo, "vrl_bill_count"),
                "jloffredo_vrl_expansive_count": _num_series(jlo, "vrl_expansive_count"),
                "jloffredo_vrl_restrictive_count": _num_series(jlo, "vrl_restrictive_count"),
            }
        )
        df = _left_merge_unique(df, jlo_sub, on=("Year", "State_Abbr"))

    # 6. LegiScan session summary (rolled up to EAVS cycle year x State_Abbr)
    legi = tracker.load_first("legiscan", ("legiscan_session_summary*.parquet",))
    if legi is not None and not legi.empty:
        yr_start = _safe_year_col(legi, ("Year", "year_start"))
        yr_end = _safe_year_col(legi, ("year_end",))
        # Map biennial sessions (e.g. 2023-2024) to the even EAVS election year (year_end).
        use_end = yr_end.notna() & ((yr_end % 2) == 0)
        legi_yr = yr_end.where(use_end, yr_start)
        eb_col = _first_present_col(legi, ("election_bills", "election_bills_count"))
        en_col = _first_present_col(legi, ("election_enacted_bills", "enacted_election_bills"))
        lg = pd.DataFrame(
            {
                "Year": legi_yr,
                "State_Abbr": _safe_state_col(legi),
                "eb": _num_series(legi, eb_col).fillna(0.0) if eb_col else 0.0,
                "en": _num_series(legi, en_col).fillna(0.0) if en_col else 0.0,
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not lg.empty:
            lg_agg = lg.groupby(["Year", "State_Abbr"], as_index=False).agg(
                legiscan_election_bills_count=("eb", "sum"),
                legiscan_enacted_election_bills=("en", "sum"),
            )
            df = _left_merge_unique(df, lg_agg, on=("Year", "State_Abbr"))

    # 7. OpenStates election bills
    os_df = tracker.load_first("openstates", ("openstates_bills*.parquet",))
    if os_df is not None and not os_df.empty:
        os_w = pd.DataFrame(
            {
                "Year": _safe_year_col(os_df),
                "State_Abbr": _safe_state_col(os_df),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not os_w.empty:
            os_agg = (
                os_w.groupby(["Year", "State_Abbr"], as_index=False)
                .size()
                .rename(columns={"size": "openstates_election_bill_count"})
            )
            df = _left_merge_unique(df, os_agg, on=("Year", "State_Abbr"))

    # 8. State NVRA removal details (county-level in state_nvra_removals_total; state-level ONLY in
    #    state_nvra_removals_statewide so statewide KY totals are NEVER multiplied across counties!)
    co_nvra, st_nvra = _collect_state_nvra_removals(tracker)
    if not co_nvra.empty:
        df = _left_merge_unique(df, co_nvra, on=("Year", "county_fips_2022"))
    if not st_nvra.empty:
        st_ren = st_nvra.rename(
            columns={
                "state_nvra_source": "_st_nvra_src",
                "state_nvra_geo_level": "_st_nvra_geo",
            }
        )
        df = _left_merge_unique(df, st_ren, on=("Year", "State_Abbr"))
        for dst, src in (
            ("state_nvra_source", "_st_nvra_src"),
            ("state_nvra_geo_level", "_st_nvra_geo"),
        ):
            if dst not in df.columns:
                df[dst] = df[src]
            else:
                df[dst] = df[dst].combine_first(df[src])
        df = df.drop(columns=["_st_nvra_src", "_st_nvra_geo"], errors="ignore")

    # 9. Expected-Churn Residualized Purge Detector (with bitemporal SD 46113 / CT reconciliation)
    churn = tracker.load_first("expected_churn", ("expected_churn_county_year*.parquet",))
    if churn is not None and not churn.empty:
        churn_rec = _reconcile_expected_churn_bitemporal(churn, data_dir=base)
        ch_sub = pd.DataFrame(
            {
                "Year": churn_rec["Year"],
                "county_fips_2022": churn_rec["county_fips_2022"],
                "expected_migration_outflow_count": churn_rec["migration_outflow_count"],
                "expected_adult_deaths_count": churn_rec["adult_deaths_count"],
                "expected_natural_churn_count": churn_rec["expected_natural_churn_count"],
                "expected_natural_churn_rate": churn_rec["expected_natural_churn_rate"],
                "churn_components_complete": churn_rec["churn_components_complete"],
            }
        )
        df = _left_merge_unique(df, ch_sub, on=("Year", "county_fips_2022"))

    complete = _bool_series(df, "churn_components_complete")
    df["churn_components_complete"] = complete
    exp_rate = _num_series(df, "expected_natural_churn_rate")
    purge_rate = _num_series(df, "eavs_purge_rate_tot")
    matched_rem = _num_series(df, "_m3_rem_tot")
    matched_reg = _num_series(df, "_m3_reg_tot")
    valid_churn = (
        complete
        & exp_rate.notna()
        & (exp_rate > 0.0)
        & (exp_rate <= 1.0)
        & purge_rate.notna()
        & matched_reg.notna()
        & (matched_reg > 0.0)
        & matched_rem.notna()
        & (matched_rem >= 0.0)
    )
    if remov_zero_sy:
        valid_churn = valid_churn & (~_row_key_mask(df, state_year_keys=remov_zero_sy))
    # Align both purge ratio and excess removals onto the exact same pairwise 0 <= remov_tot
    # <= regist_tot EAVS registered base against 2-year compounded churn rate r * (2 - r).
    r2 = exp_rate * (2.0 - exp_rate)
    ratio = pd.Series(np.nan, index=df.index, dtype="float64")
    ratio.loc[valid_churn] = purge_rate.loc[valid_churn] / r2.loc[valid_churn]
    excess = pd.Series(np.nan, index=df.index, dtype="float64")
    excess.loc[valid_churn] = (
        matched_rem.loc[valid_churn] - matched_reg.loc[valid_churn] * r2.loc[valid_churn]
    )
    df = df.drop(columns=["_m3_rem_tot", "_m3_reg_tot"], errors="ignore")
    df["purge_vs_expected_churn_ratio"] = ratio
    df["excess_removals_above_churn"] = excess
    ex_purge = pd.Series(pd.NA, index=df.index, dtype="boolean")
    ex_purge.loc[ratio.notna()] = (
        ratio.loc[ratio.notna()] > EXCESS_PURGE_RATIO_THRESHOLD
    ).to_numpy()
    df["excess_purge_anomaly_flag"] = ex_purge

    # 10. Wave 2 Sentinel Voter-Roll Churn & Neutral Anomaly Scores (k >= 11, self-reported gated)
    sentinel_df = _collect_sentinel_churn_and_anomalies(tracker)
    if not sentinel_df.empty:
        df = _left_merge_unique(df, sentinel_df, on=("Year", "county_fips_2022"))
    # Enforce null-honest anomaly flag whenever z-score is missing.
    if "sentinel_churn_anomaly_z" in df.columns and "sentinel_churn_anomaly_flag" in df.columns:
        z_na = _num_series(df, "sentinel_churn_anomaly_z").isna()
        if z_na.any():
            df["sentinel_churn_anomaly_flag"] = (
                df["sentinel_churn_anomaly_flag"].astype("boolean").mask(z_na, pd.NA)
            )

    # Mask derived Section A-E swap / registration-drop errata metrics AND all six sentinel_*
    # columns AFTER sentinel merge (loaded from eavs/assets/upstream_errata.csv) while preserving
    # raw retained L1 counts. Sub-county town errata (e.g. CT 2024 Windsor/Stratford) keep clean
    # town rates when excluded_errata_voter_share < 0.10 while masking ALL six pre-baked
    # sentinel_* columns on mart3_sentinel_mask_counties and vt_shift_state_years.
    if not df.empty:
        excl_ge_10 = (_num_series(df, "excluded_errata_voter_share") >= 0.10).fillna(False)
        m3_rate_mask = _row_key_mask(df, county_keys=_err_idx_m3.mart3_mask_counties) | excl_ge_10
        m3_sentinel_mask = (
            _row_key_mask(
                df,
                county_keys=_err_idx_m3.mart3_sentinel_mask_counties,
                state_year_keys=_err_idx_m3.vt_shift_state_years,
            )
            | excl_ge_10
        )
        if m3_rate_mask.any():
            for _fcol in (
                "purge_vs_expected_churn_ratio",
                "excess_removals_above_churn",
                "eavs_purge_rate_tot",
                "eavs_a12e_nonvoting_removal_rate",
                "eavs_confnotc_rate_of_registered",
                "eavs_active_share_of_registered",
            ):
                if _fcol in df.columns:
                    df[_fcol] = _num_series(df, _fcol).mask(m3_rate_mask, np.nan)
            df["excess_purge_anomaly_flag"] = (
                df["excess_purge_anomaly_flag"].astype("boolean").mask(m3_rate_mask, pd.NA)
            )
        if m3_sentinel_mask.any():
            for _scol in (
                "voter_churn_rate",
                "sentinel_expected_churn_rate",
                "sentinel_eb_posterior_churn_rate",
                "sentinel_churn_anomaly_z",
                "sentinel_nmf_residual",
            ):
                if _scol in df.columns:
                    df[_scol] = _num_series(df, _scol).mask(m3_sentinel_mask, np.nan)
            if "sentinel_churn_anomaly_flag" in df.columns:
                df["sentinel_churn_anomaly_flag"] = (
                    df["sentinel_churn_anomaly_flag"]
                    .astype("boolean")
                    .mask(m3_sentinel_mask, pd.NA)
                )

    # 11. Wave 7-A Law-in-Force registration, ID & strictly pre-election litigation counts
    lif_df = _collect_law_in_force_panel(tracker)
    if not lif_df.empty:
        df = _left_merge_unique(
            df,
            lif_df[
                [
                    "Year",
                    "State_Abbr",
                    "lif_voter_identification_tier",
                    "lif_same_day_registration_flag",
                    "lif_automatic_registration_flag",
                    "lif_pre_election_judicial_events_count",
                    "lif_pre_election_scotus_shadow_orders_count",
                    "lif_pre_election_dd_emergency_count",
                ]
            ],
            on=("Year", "State_Abbr"),
        )

    # 12. Wave 7-E Jansa DORI (2004-2024) on (Year, State_Abbr)
    df["has_jansa_dori"] = False
    dori = tracker.load_first(
        "jansa_dori", ("jansa_dori_2004_2024*.parquet", "jansa_dori*.parquet")
    )
    if dori is not None and not dori.empty:
        dori_col = _first_present_col(dori, ("fdori", "odori", "jansa_dori_score"))
        if dori_col is not None:
            dori_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(dori),
                    "State_Abbr": _safe_state_col(dori),
                    "jansa_dori_score": _num_series(dori, dori_col),
                }
            ).dropna(subset=["Year", "State_Abbr"])
            dori_sub = dori_sub.loc[(dori_sub["State_Abbr"] != "DC") & (dori_sub["Year"] <= 2024)]
            if not dori_sub.empty:
                df = _left_merge_unique(
                    df, dori_sub, on=("Year", "State_Abbr"), indicator="_jansa_match"
                )
                if "_jansa_match" in df.columns:
                    df["has_jansa_dori"] = df.pop("_jansa_match").eq("both").astype("bool")

    # 13. Wave 7-E ERIC-exit multistate panel (county stocks/flows + state-only status fallback)
    co_eric, st_eric = _collect_eric_exit_panel_annual(tracker)
    if not co_eric.empty:
        df = _left_merge_unique(df, co_eric, on=("Year", "county_fips_2022"))
    if not st_eric.empty:
        df = _left_merge_unique(df, st_eric, on=("Year", "State_Abbr"))
        if "eric_panel_eric_membership_status" not in df.columns:
            df["eric_panel_eric_membership_status"] = df["_st_eric_status"]
        else:
            df["eric_panel_eric_membership_status"] = (
                df["eric_panel_eric_membership_status"]
                .astype("string")
                .combine_first(df["_st_eric_status"].astype("string"))
            )
        df = df.drop(columns=["_st_eric_status"], errors="ignore")

    return _finalize_mart(
        df,
        spec_key="mart_3_list_maintenance_policy",
        schema=MART_3_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 4: Polling Access & Voter Experience
# ---------------------------------------------------------------------------


_CODED_GT60_CATEGORY_RE = re.compile(
    r">\s*1\s*h|more\s+than\s+1\s*h|>\s*60|over\s+60|60\+", re.IGNORECASE
)


def _bridge_ces_ct_to_planning_regions(
    ces_co: pd.DataFrame,
    *,
    data_dir: Path,
) -> pd.DataFrame:
    """Bridge CT legacy counties (09001-09015) in ``ces_county_year`` to 2022 Planning Regions."""
    if ces_co.empty:
        return pd.DataFrame()
    work = pd.DataFrame(
        {
            "Year": _safe_year_col(ces_co),
            "county_fips_2022": _safe_county_col(
                ces_co, ("county_fips_2022", "county_fips_2020", "county_fips")
            ),
            "ces_county_unweighted_n": _num_series(ces_co, "unweighted_n"),
            "ces_county_vv_turnout_rate": _num_series(ces_co, "vv_turnout_rate"),
            "ces_county_self_turnout_rate": _num_series(ces_co, "self_turnout_rate"),
            "ces_county_mode_mail_share": _num_series(ces_co, "mode_mail_absentee_share"),
        }
    ).dropna(subset=["Year", "county_fips_2022"])
    if work.empty:
        return pd.DataFrame()

    ct_leg_mask = work["county_fips_2022"].isin(_CT_LEGACY_FIPS)
    non_ct = work.loc[~ct_leg_mask].copy()
    non_ct["_ces_ct_bridged"] = False
    ct_leg = work.loc[ct_leg_mask].copy()
    if ct_leg.empty:
        return non_ct

    bridge_df = _load_or_build_county_bridge(data_dir)
    share_col = (
        "voter_share_of_2020_county"
        if "voter_share_of_2020_county" in bridge_df.columns
        else "town_share_of_2020_county"
    )
    if bridge_df.empty or share_col not in bridge_df.columns:
        return non_ct

    ct_br = bridge_df.loc[
        bridge_df["county_fips_2020"].isin(_CT_LEGACY_FIPS)
        & bridge_df["county_fips_2022"].isin(_CT_PLANNING_REGION_FIPS),
        ["county_fips_2020", "county_fips_2022", share_col],
    ].copy()
    if ct_br.empty:
        return non_ct

    leg_src = ct_leg.rename(columns={"county_fips_2022": "county_fips_2020"})
    merged = leg_src.merge(ct_br, on="county_fips_2020", how="inner")
    if merged.empty:
        return non_ct

    existing_pr_keys = set(
        zip(
            non_ct["Year"].astype(int).tolist(),
            non_ct["county_fips_2022"].astype(str).tolist(),
            strict=True,
        )
    )
    bridged_rows: list[dict[str, Any]] = []
    for (yr, pr_fips), grp in merged.groupby(["Year", "county_fips_2022"], sort=True):
        if (int(yr), str(pr_fips)) in existing_pr_keys:
            continue
        sh = grp[share_col].to_numpy(dtype="float64")
        raw_n = grp["ces_county_unweighted_n"].to_numpy(dtype="float64")
        has_n = np.isfinite(raw_n) & (raw_n >= 0.0) & np.isfinite(sh) & (sh > 0.0)
        alloc_n = np.where(has_n, raw_n * sh, np.nan)
        n_sum = float(np.nansum(alloc_n)) if np.any(np.isfinite(alloc_n)) else float("nan")
        rate_w = np.where(
            np.isfinite(alloc_n) & (alloc_n > 0.0), alloc_n, np.where(sh > 0.0, sh, 0.0)
        )

        def _wmean_rate(col: str, _grp: pd.DataFrame = grp, _rw: np.ndarray = rate_w) -> float:
            vals = _grp[col].to_numpy(dtype="float64")
            ok = np.isfinite(vals) & np.isfinite(_rw) & (_rw > 0.0)
            if not ok.any():
                return float("nan")
            return float(np.sum(vals[ok] * _rw[ok]) / np.sum(_rw[ok]))

        bridged_rows.append(
            {
                "Year": int(yr),
                "county_fips_2022": str(pr_fips),
                "_raw_n_sum": n_sum,
                "ces_county_unweighted_n": float("nan"),
                "ces_county_vv_turnout_rate": _wmean_rate("ces_county_vv_turnout_rate"),
                "ces_county_self_turnout_rate": _wmean_rate("ces_county_self_turnout_rate"),
                "ces_county_mode_mail_share": _wmean_rate("ces_county_mode_mail_share"),
                "_ces_ct_bridged": True,
            }
        )
    if not bridged_rows:
        return non_ct
    # Largest-remainder (Hamilton) integer apportionment per Year conserves CT statewide
    # unweighted CES respondent totals to exactly 0 rounding drift across Planning Regions.
    br_df = pd.DataFrame(bridged_rows)
    for _yr_val, idx_grp in br_df.groupby("Year", sort=True).groups.items():
        idxs = list(idx_grp)
        finite_items = [
            (i, float(br_df.at[i, "_raw_n_sum"]), str(br_df.at[i, "county_fips_2022"]))
            for i in idxs
            if np.isfinite(br_df.at[i, "_raw_n_sum"])
        ]
        if not finite_items:
            continue
        target_total = round(sum(val for _, val, _ in finite_items))
        floors = {i: math.floor(val) for i, val, _ in finite_items}
        rem_slots = target_total - sum(floors.values())
        if rem_slots > 0:
            ranked = sorted(
                finite_items,
                key=lambda item: (-(item[1] - floors[item[0]]), item[2]),
            )
            for i, _, _ in ranked[:rem_slots]:
                floors[i] += 1
        elif rem_slots < 0:
            ranked = sorted(
                finite_items,
                key=lambda item: ((item[1] - floors[item[0]]), item[2]),
            )
            for i, _, _ in ranked[:(-rem_slots)]:
                floors[i] -= 1
        for i, alloc_int in floors.items():
            br_df.at[i, "ces_county_unweighted_n"] = float(alloc_int)
    br_df = br_df.drop(columns=["_raw_n_sum"])
    return pd.concat([non_ct, br_df], ignore_index=True)


def _summarize_cycle_matched_wait_telemetry(tracker: _SourceTracker) -> pd.DataFrame:
    """Summarize live wait telemetry per ``(Year, county_fips_2022)`` without scale mixing."""
    tel = tracker.load_first(
        "polling_wait_times_telemetry",
        ("polling_wait_times_telemetry*.parquet", "live_10_feeds_canary_snapshot*.parquet"),
    )
    if tel is None or tel.empty:
        return pd.DataFrame()

    w = tel.copy()
    # Derive strict cycle year: explicit election_year / Year / election_id > polled_utc year.
    # NEVER derive cycle year from source_edit_utc (stale GIS layer timestamps must not contaminate
    # prior election years such as Year=2024 with off-cycle 2026 canary polls).
    yr = _safe_year_col(w, ("election_year", "Year"))
    if "election_id" in w.columns:
        eid_yr = pd.to_numeric(
            w["election_id"].astype("string").str.strip().str.slice(0, 4), errors="coerce"
        ).astype("Int64")
        yr = yr.fillna(eid_yr)
    if "polled_utc" in w.columns:
        poll_yr = pd.to_numeric(
            w["polled_utc"].astype("string").str.strip().str.slice(0, 4), errors="coerce"
        ).astype("Int64")
        yr = yr.fillna(poll_yr)
    w["_tel_year"] = yr
    w = w.dropna(subset=["_tel_year"]).copy()
    if w.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for yr_val, yr_grp in w.groupby("_tel_year", sort=True):
        yr_int = int(yr_val)
        # Validate and aggregate via canonical wait_times_ingest helper (strictly excludes coded
        # right-censored feeds like LA 06037 from continuous minutes).
        by_type = summarize_telemetry_by_county(yr_grp)
        if by_type.empty:
            continue
        yr_cfips = _safe_county_col(yr_grp, ("county_fips_2022",))
        yr_mtype = (
            yr_grp["wait_measurement_type"].astype("string").str.strip().str.lower()
            if "wait_measurement_type" in yr_grp.columns
            else pd.Series("", index=yr_grp.index, dtype="string")
        )
        yr_wait = _num_series(yr_grp, "wait_minutes")
        yr_cat = (
            yr_grp["wait_category"].astype("string").fillna("")
            if "wait_category" in yr_grp.columns
            else pd.Series("", index=yr_grp.index, dtype="string")
        )

        for cfips, cgrp in by_type.groupby("county_fips_2022", sort=True):
            mtypes = sorted(cgrp["wait_measurement_type"].astype(str).unique().tolist())
            scale_type = "mixed" if len(mtypes) > 1 else mtypes[0]
            live_sites = int(cgrp["observed_site_count"].sum())

            cont_rows = yr_grp.loc[(yr_cfips == str(cfips)) & (yr_mtype == "continuous")]
            cont_waits = _num_series(cont_rows, "wait_minutes").dropna().to_numpy(dtype=float)
            live_mean = float(np.mean(cont_waits)) if cont_waits.size > 0 else float("nan")
            cont_summary = cgrp.loc[cgrp["wait_measurement_type"] == "continuous"]
            live_p90 = (
                float(cont_summary["telemetry_wait_p90_minutes"].iloc[0])
                if not cont_summary.empty
                and cont_summary["telemetry_wait_p90_minutes"].notna().any()
                else float("nan")
            )

            coded_mask = (yr_cfips == str(cfips)) & (yr_mtype == "coded_interval_right_censored")
            coded_obs = coded_mask & (yr_wait.notna() | (yr_cat.str.strip() != ""))
            if coded_obs.any():
                gt60 = coded_obs & (
                    (yr_wait >= 61.0).fillna(False)
                    | yr_cat.str.contains(_CODED_GT60_CATEGORY_RE, na=False)
                )
                coded_gt60_share = float(gt60.sum()) / float(coded_obs.sum())
            else:
                coded_gt60_share = float("nan")

            rows.append(
                {
                    "Year": yr_int,
                    "county_fips_2022": str(cfips),
                    "polling_wait_minutes_live_mean": live_mean,
                    "polling_wait_minutes_live_p90": live_p90,
                    "polling_wait_live_site_count": live_sites,
                    "polling_wait_coded_gt60min_share": coded_gt60_share,
                    "polling_wait_telemetry_scale_type": scale_type,
                }
            )
    return pd.DataFrame(rows)


def build_mart_4_polling_access_voter_exp(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 4: PublicI + 50-feed Registry + FL/MD PDF + MIT SPAE + Cumulative CES."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    poll_cols = (
        "turnout_tot",
        "turnout_ed",
        "turnout_ev",
        "turnout_mail",
        "regist_actv",
        "regist_tot",
        "mail_ret",
        "dropbox_tot",
        "mail_ret_dropbox_tot",
        "pworker_tot",
        "pworker_new",
        "pollplace_ed_tot",
    )
    preloaded_pair = (
        (_preloaded.ts_with_bridge, list(_preloaded.ts_bridge_paths))
        if _preloaded is not None
        else None
    )
    df, valid_ts, core_paths = _build_eavs_county_spine_with_rows(
        base,
        poll_cols,
        extra_cols=("precinct_tot",),
        mask_vt_shift=True,
        preloaded=preloaded_pair,
    )
    # Load EAVS topic inputs & sentinels once (used for both -88 mode check on pollworker load
    # and coverage-gated state-year drop-box benchmarks below).
    ts_raw, sent_raw, topic_paths = _load_eavs_ts_and_sentinels(
        base,
        ts_columns=_MART4_TOPIC_TS_COLS,
        sent_columns=_MART4_TOPIC_SENT_COLS,
        preloaded=_preloaded,
    )
    for p in topic_paths:
        if p not in core_paths:
            core_paths.append(p)
    # Align in-person numerator strictly with mart_5 (turnout_ed + turnout_ev requiring
    # explicit -88/-77 sentinel when either sibling mode is NULL and strictly positive > 0;
    # NEVER coerce -99/blank modes or fall back to all-mail turnout_tot) and mask fractional
    # pworker_tot < 1.0, errata swaps, and extreme outliers (> 5,000 when pworker_tot <= 5).
    ed_turn = _num_series(df, "eavs_turnout_ed")
    ev_turn = _num_series(df, "eavs_turnout_ev")
    ed_is_na_sent = pd.Series(False, index=df.index, dtype="bool")
    ev_is_na_sent = pd.Series(False, index=df.index, dtype="bool")
    if (
        sent_raw is not None
        and not sent_raw.empty
        and {"Year", "State_Abbr"}.issubset(sent_raw.columns)
    ):
        s_co = (
            sent_raw["county_fips_2022"].astype("string")
            if "county_fips_2022" in sent_raw.columns
            else _safe_county_col(sent_raw, ("FIPSCode",))
        )
        if "FIPSCode" in sent_raw.columns and "county_fips_2022" not in sent_raw.columns:
            _ct_map = load_ct_planning_region_map()
            _f10 = sent_raw["FIPSCode"].astype("string").str.strip()
            s_co = pd.Series(
                [
                    _ct_map.get(v, v[:5]) if st_v == "CT" and v else (v[:5] if v else pd.NA)
                    for st_v, v in zip(
                        sent_raw["State_Abbr"].astype("string").str.upper().fillna(""),
                        _f10.fillna(""),
                        strict=True,
                    )
                ],
                index=sent_raw.index,
                dtype="string",
            )
        sent_flags = pd.DataFrame(
            {
                "Year": pd.to_numeric(sent_raw["Year"], errors="coerce").astype("Int64"),
                "State_Abbr": sent_raw["State_Abbr"].astype("string").str.upper(),
                "county_fips_2022": s_co,
                "_ed_na_s": (
                    pd.to_numeric(sent_raw["turnout_ed"], errors="coerce")
                    .isin([-88.0, -77.0])
                    .fillna(False)
                    if "turnout_ed" in sent_raw.columns
                    else False
                ),
                "_ev_na_s": (
                    pd.to_numeric(sent_raw["turnout_ev"], errors="coerce")
                    .isin([-88.0, -77.0])
                    .fillna(False)
                    if "turnout_ev" in sent_raw.columns
                    else False
                ),
            }
        ).dropna(subset=["Year", "State_Abbr", "county_fips_2022"])
        if not sent_flags.empty:
            sf_agg = sent_flags.groupby(
                ["Year", "State_Abbr", "county_fips_2022"], as_index=False
            ).agg(_ed_na_s=("_ed_na_s", "all"), _ev_na_s=("_ev_na_s", "all"))
            sf_m = df[["Year", "State_Abbr", "county_fips_2022"]].merge(
                sf_agg, on=["Year", "State_Abbr", "county_fips_2022"], how="left"
            )
            ed_is_na_sent = pd.Series(
                sf_m["_ed_na_s"].astype("boolean").fillna(False).to_numpy(dtype="bool"),
                index=df.index,
            )
            ev_is_na_sent = pd.Series(
                sf_m["_ev_na_s"].astype("boolean").fillna(False).to_numpy(dtype="bool"),
                index=df.index,
            )
    both_ip = ed_turn.notna() & ev_turn.notna()
    ed_only_ok = ed_turn.notna() & ev_turn.isna() & ev_is_na_sent
    ev_only_ok = ed_turn.isna() & ev_turn.notna() & ed_is_na_sent
    in_person_num = pd.Series(np.nan, index=df.index, dtype="float64")
    in_person_num = in_person_num.mask(both_ip, ed_turn + ev_turn)
    in_person_num = in_person_num.mask(ed_only_ok, ed_turn)
    in_person_num = in_person_num.mask(ev_only_ok, ev_turn)
    in_person_num = in_person_num.where(in_person_num > 0.0, np.nan)
    pw_tot = _num_series(df, "eavs_pworker_tot")
    pw_clean = pw_tot.where(pw_tot >= 1.0, np.nan)
    vpp = safe_rate(in_person_num, pw_clean)
    _err_idx_m4 = _load_errata_index()
    pw_errata_mask = _row_key_mask(df, county_keys=_err_idx_m4.pollworker_swap_counties)
    pw_floor_sy = (
        _err_idx_m4.pollworker_floor_state_years
        | _statewide_pworker_statutory_floor_state_years(valid_ts)
    )
    pw_floor_mask = _row_key_mask(df, state_year_keys=pw_floor_sy)
    df["eavs_pworker_statutory_floor_flag"] = pd.Series(
        pw_floor_mask.to_numpy(dtype="bool"), index=df.index, dtype="boolean"
    )
    if pw_floor_mask.any():
        df["has_upstream_errata_flag"] = pd.Series(
            (_bool_series(df, "has_upstream_errata_flag") | pw_floor_mask).to_numpy(dtype="bool"),
            index=df.index,
            dtype="boolean",
        )
    pw_sy_err = (
        _err_idx_m4.pollworker_swap_state_years
        | pw_floor_sy
        | _statewide_pollplace_turnout_swap_state_years(valid_ts)
    )
    pw_sy_mask = _row_key_mask(df, state_year_keys=pw_sy_err)
    t_tot = _num_series(df, "eavs_turnout_tot")
    low_in_person_share = (t_tot.notna() & (t_tot > 0.0) & ((in_person_num / t_tot) < 0.02)).fillna(
        False
    )
    pw_extreme_outlier = (pw_clean <= 5.0).fillna(False) & (vpp > 5_000.0).fillna(False)
    pw_zero_sy = _statewide_literal_zero_state_years(valid_ts, "pworker_tot", "turnout_tot")
    pw_zero_mask = _row_key_mask(df, state_year_keys=pw_zero_sy)
    df["eavs_voters_per_pollworker"] = vpp.mask(
        pw_errata_mask
        | pw_sy_mask
        | pw_floor_mask
        | low_in_person_share
        | pw_extreme_outlier
        | pw_zero_mask,
        np.nan,
    )
    group_keys = ["Year", "State_Abbr", "county_fips_2022"]
    excl_frames_m4: list[pd.DataFrame] = []
    for num_c, den_c, rate_col in (
        ("mail_ret_dropbox_tot", "mail_ret", "eavs_dropbox_mail_return_share"),
        ("pworker_new", "pworker_tot", "eavs_new_pollworker_share"),
    ):
        rate_df, excl_df = _pairwise_binomial_rate(
            valid_ts, group_keys, num_c, den_c, out_col=rate_col, return_exclusions=True
        )
        if not excl_df.empty:
            excl_df = excl_df.loc[(excl_df["Year"] >= 2022).fillna(False)]
            if not excl_df.empty:
                excl_frames_m4.append(excl_df)
        if not rate_df.empty:
            df = _left_merge_unique(df, rate_df, on=group_keys)
        else:
            df[rate_col] = np.nan
        df[rate_col] = df[rate_col].where((df["Year"] >= 2022).fillna(False), np.nan)
    db_per_100k, db_excl = _pairwise_ratio_rate(
        valid_ts,
        group_keys,
        "dropbox_tot",
        "regist_tot",
        out_col="eavs_dropboxes_per_100k_registered",
        scale=100_000.0,
        return_exclusions=True,
    )
    if not db_excl.empty:
        db_excl = db_excl.loc[(db_excl["Year"] >= 2022).fillna(False)]
        if not db_excl.empty:
            excl_frames_m4.append(db_excl)
    if not db_per_100k.empty:
        df = _left_merge_unique(df, db_per_100k, on=group_keys)
    else:
        df["eavs_dropboxes_per_100k_registered"] = np.nan
    df["eavs_dropboxes_per_100k_registered"] = df["eavs_dropboxes_per_100k_registered"].where(
        (df["Year"] >= 2022).fillna(False), np.nan
    )
    if excl_frames_m4:
        df = _apply_pairwise_exclusion_flags(
            df, group_keys, pd.concat(excl_frames_m4, ignore_index=True)
        )
    # Coverage-gated state-year drop-box benchmarks (explicit state_* grain prefix; 2022+)
    yrs_2022_plus = _topic_years(ts_raw, min_year=2022)
    if yrs_2022_plus:
        db_df = compute_dropbox_metrics(ts_raw, sentinels=sent_raw, years=yrs_2022_plus)
        if not db_df.empty:
            db_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(db_df),
                    "State_Abbr": _safe_state_col(db_df),
                    "state_dropbox_mail_return_share": _num_series(
                        db_df, "dropbox_mail_return_share"
                    ),
                    "state_dropboxes_per_100k_registered": _num_series(
                        db_df, "dropboxes_per_100k_registered"
                    ),
                }
            )
            df = _left_merge_unique(df, db_sub, on=("Year", "State_Abbr"))

    # 1. PublicI 2012-2020 polling panel (state-year totals)
    pub = tracker.load_first("publici_polling", ("publici_polling_jurisdiction_panel*.parquet",))
    if pub is not None and not pub.empty:
        pw = pd.DataFrame(
            {
                "Year": _safe_year_col(pub),
                "State_Abbr": _safe_state_col(pub),
                "sites": _num_series(pub, "distinct_site_count"),
                "pcts": _num_series(pub, "distinct_precinct_count"),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not pw.empty:
            p_agg = pw.groupby(["Year", "State_Abbr"], as_index=False).agg(
                publici_state_site_count=("sites", _sum_min1),
                publici_state_precinct_count=("pcts", _sum_min1),
            )
            df = _left_merge_unique(df, p_agg, on=("Year", "State_Abbr"))

    # 2. 50-feed National Polling/Drop-Box Registry (county snapshot + partial-county feed flag)
    reg = tracker.load_first("polling_registry", ("polling_places_national_registry*.parquet",))
    if reg is not None and not reg.empty:
        feed_col = _first_present_col(reg, ("feed_id", "source_feed"))
        rw = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(reg),
                "site_type": reg.get("site_type", pd.Series("", index=reg.index))
                .astype("string")
                .str.lower(),
                "ada": reg["ada_accessible"].astype("float64")
                if "ada_accessible" in reg.columns
                else np.nan,
                "_feed": (
                    clean_opt_str(reg[feed_col]).str.lower()
                    if feed_col is not None
                    else pd.Series(pd.NA, index=reg.index, dtype="string")
                ),
            }
        ).dropna(subset=["county_fips_2022"])
        if not rw.empty:
            rw["_is_db"] = rw["site_type"].str.contains("drop", na=False).astype("int64")
            rw["_is_ev"] = (
                rw["site_type"].str.contains("early|vote.?center", na=False).astype("int64")
            )

            def _partial_feed_info(feeds: pd.Series) -> tuple[bool, object]:
                uniq = sorted({str(v).strip() for v in feeds.dropna().tolist() if str(v).strip()})
                if uniq and all(f in _PARTIAL_COUNTY_POLLING_FEEDS for f in uniq):
                    names = sorted({_PARTIAL_COUNTY_POLLING_FEEDS[f] for f in uniq})
                    return True, "; ".join(names)
                return False, pd.NA

            r_agg = rw.groupby("county_fips_2022", as_index=False).agg(
                registry_polling_site_count=("site_type", "count"),
                registry_dropbox_count=("_is_db", "sum"),
                registry_early_vote_site_count=("_is_ev", "sum"),
                registry_ada_accessible_share=("ada", "mean"),
            )
            p_rows = []
            for co_k, grp_f in rw.groupby("county_fips_2022", sort=False):
                is_part, cov_nm = _partial_feed_info(grp_f["_feed"])
                p_rows.append(
                    {
                        "county_fips_2022": str(co_k),
                        "registry_is_partial_county_feed": is_part,
                        "registry_covered_jurisdiction_name": cov_nm,
                    }
                )
            r_agg = r_agg.merge(pd.DataFrame(p_rows), on="county_fips_2022", how="left")
            df = _left_merge_unique(df, r_agg, on=("county_fips_2022",))
            yr_ge_2024 = (pd.to_numeric(df["Year"], errors="coerce") >= 2024).fillna(False)
            for col in (
                "registry_polling_site_count",
                "registry_dropbox_count",
                "registry_early_vote_site_count",
                "registry_ada_accessible_share",
                "registry_is_partial_county_feed",
                "registry_covered_jurisdiction_name",
            ):
                if col in df.columns:
                    df[col] = df[col].where(yr_ge_2024, pd.NA)

    # 3. FL & MD PDF drop-box / early-voting locations (General election only)
    pdf_frames: list[pd.DataFrame] = []
    fl_pdf = tracker.load_first("fl_ev_dropbox_pdf", ("fl_ev_dropbox_locations*.parquet",))
    if fl_pdf is not None and not fl_pdf.empty:
        fl_gen = _filter_general_election(fl_pdf)
        fw = pd.DataFrame(
            {
                "Year": _safe_year_col(fl_gen),
                "county_fips_2022": _safe_county_col(fl_gen),
                "_db": _bool_series(fl_gen, "has_drop_box").astype("int64"),
                "_ev": 1,
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not fw.empty:
            pdf_frames.append(fw)
    md_pdf = tracker.load_first("md_dropbox_pdf", ("md_dropbox_locations*.parquet",))
    if md_pdf is not None and not md_pdf.empty:
        mw = pd.DataFrame(
            {
                "Year": _safe_year_col(md_pdf),
                "county_fips_2022": _safe_county_col(md_pdf),
                "_db": 1,
                "_ev": 0,
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not mw.empty:
            pdf_frames.append(mw)
    if pdf_frames:
        pdf_all = pd.concat(pdf_frames, ignore_index=True)
        pdf_agg = pdf_all.groupby(["Year", "county_fips_2022"], as_index=False).agg(
            pdf_dropbox_site_count=("_db", "sum"),
            pdf_ev_site_count=("_ev", "sum"),
        )
        df = _left_merge_unique(df, pdf_agg, on=("Year", "county_fips_2022"))

    # 4. MIT SPAE (state + HUD county)
    spae_st = tracker.load_concat("spae_state", ("spae_*_state.parquet",))
    if spae_st is not None and not spae_st.empty:
        ss = pd.DataFrame(
            {
                "Year": _safe_year_col(spae_st),
                "State_Abbr": _safe_state_col(spae_st),
                "spae_state_wait_mean_minutes": _num_series(spae_st, "wait_mean_minutes"),
                "spae_state_wait_over_30m_share": _num_series(spae_st, "wait_over_30m_share"),
                "spae_state_polling_difficult_share": _num_series(
                    spae_st, "polling_place_difficult_share"
                ),
                "spae_state_reg_problem_rate": _num_series(spae_st, "reg_problem_rate"),
                "spae_state_confidence_own_share": _num_series(spae_st, "confidence_own_share"),
            }
        )
        df = _left_merge_unique(df, ss, on=("Year", "State_Abbr"))

    spae_co = tracker.load_concat("spae_county_hud", ("spae_*_county_hud.parquet",))
    if spae_co is not None and not spae_co.empty:
        sc = pd.DataFrame(
            {
                "Year": _safe_year_col(spae_co),
                "county_fips_2022": _safe_county_col(spae_co),
                "spae_county_unweighted_n": _num_series(spae_co, "unweighted_n"),
                "spae_county_wait_mean_minutes": _num_series(spae_co, "wait_mean_minutes"),
                "spae_county_wait_over_30m_share": _num_series(spae_co, "wait_over_30m_share"),
                "spae_county_polling_difficult_share": _num_series(
                    spae_co, "polling_place_difficult_share"
                ),
                "spae_county_equipment_problem_rate": _num_series(
                    spae_co, "equipment_problem_rate"
                ),
            }
        )
        df = _left_merge_unique(df, sc, on=("Year", "county_fips_2022"))
        low_n = (_num_series(df, "spae_county_unweighted_n") < 10.0).fillna(False)
        if low_n.any():
            for _spae_col in (
                "spae_county_wait_mean_minutes",
                "spae_county_wait_over_30m_share",
                "spae_county_polling_difficult_share",
                "spae_county_equipment_problem_rate",
            ):
                if _spae_col in df.columns:
                    df[_spae_col] = _num_series(df, _spae_col).mask(low_n, np.nan)

    # 5. Cumulative CES 2006-2025 (county + state, with CT 2020->2022 Planning Region bridge)
    ces_co = tracker.load_first("ces_county_year", ("ces_county_year*.parquet",))
    if ces_co is not None and not ces_co.empty:
        cc = _bridge_ces_ct_to_planning_regions(ces_co, data_dir=base)
        if not cc.empty:
            df = _left_merge_unique(df, cc, on=("Year", "county_fips_2022"))
            low_ces_n = (_num_series(df, "ces_county_unweighted_n") < 10.0).fillna(False)
            if low_ces_n.any():
                for _ces_col in ("ces_county_vv_turnout_rate", "ces_county_self_turnout_rate"):
                    if _ces_col in df.columns:
                        df[_ces_col] = _num_series(df, _ces_col).mask(low_ces_n, np.nan)

    ces_st = tracker.load_first("ces_state_year", ("ces_state_year*.parquet",))
    if ces_st is not None and not ces_st.empty:
        cs = pd.DataFrame(
            {
                "Year": _safe_year_col(ces_st),
                "State_Abbr": _safe_state_col(ces_st),
                "ces_state_vv_turnout_rate": _num_series(ces_st, "vv_turnout_rate"),
                "ces_state_mode_mail_share": _num_series(ces_st, "mode_mail_absentee_share"),
            }
        )
        df = _left_merge_unique(df, cs, on=("Year", "State_Abbr"))

    # 6. NOAA GHCN Election-Day & Early-Voting county weather controls (2004-2026)
    ghcn = tracker.load_first("noaa_ghcn_election_day", ("noaa_ghcn_election_day_county*.parquet",))
    if ghcn is not None and not ghcn.empty:
        ed_stations = _num_series(ghcn, "ed_station_count")
        ed_prcp = _num_series(ghcn, "ed_prcp_mean_mm")
        ed_tmin = _num_series(ghcn, "ed_tmin_mean_c")
        station_ok = ed_stations.isna() | (ed_stations > 0.0)
        has_ed_prcp = ed_prcp.notna() & station_ok
        has_ed_tmin = ed_tmin.notna() & station_ok
        gw = pd.DataFrame(
            {
                "Year": _safe_year_col(ghcn),
                "county_fips_2022": _safe_county_col(ghcn),
                "ghcn_ed_station_count": ed_stations,
                "ghcn_ed_prcp_mean_mm": ed_prcp,
                "ghcn_ed_rain_any_flag": _nullable_bool_series(ghcn, "ed_rain_any_flag").where(
                    has_ed_prcp, pd.NA
                ),
                "ghcn_ed_heavy_rain_flag": _nullable_bool_series(ghcn, "ed_heavy_rain_flag").where(
                    has_ed_prcp, pd.NA
                ),
                "ghcn_ed_snow_mean_mm": _num_series(ghcn, "ed_snow_mean_mm"),
                "ghcn_ed_tmax_mean_c": _num_series(ghcn, "ed_tmax_mean_c"),
                "ghcn_ed_tmin_mean_c": ed_tmin,
                "ghcn_ed_freeze_flag": _nullable_bool_series(ghcn, "ed_freeze_flag").where(
                    has_ed_tmin, pd.NA
                ),
                "ghcn_ev_prcp_mean_daily_mm": _num_series(ghcn, "ev_prcp_mean_daily_mm"),
                "ghcn_ev_rainy_day_share": _num_series(ghcn, "ev_rainy_day_share"),
                "ghcn_ev_snow_day_share": _num_series(ghcn, "ev_snow_day_share"),
            }
        )
        df = _left_merge_unique(df, gw, on=("Year", "county_fips_2022"))

    # 7. Census LODES 8 county commuting & job accessibility context
    lodes = tracker.load_first(
        "census_lodes8_commuting", ("census_lodes8_county_commuting*.parquet",)
    )
    if lodes is not None and not lodes.empty:
        rac_jobs = _num_series(lodes, "rac_total_jobs")
        wac_jobs = _num_series(lodes, "wac_total_jobs")
        jobs_ratio = _num_series(lodes, "jobs_to_resident_workers_ratio")
        # Defensive vintage guard: mask RAC and jobs-to-resident ratio whenever rac_year !=
        # wac_year (e.g. unpatched AK 2024 RAC vs 2016 WAC or MI 2024 RAC vs 2021 WAC).
        if "rac_year" in lodes.columns and "wac_year" in lodes.columns:
            ry = _safe_year_col(lodes, ("rac_year",))
            wy = _safe_year_col(lodes, ("wac_year",))
            year_mismatch = ry.notna() & wy.notna() & (ry != wy)
            rac_jobs = rac_jobs.mask(year_mismatch, np.nan)
            jobs_ratio = jobs_ratio.mask(year_mismatch, np.nan)
        lw = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(lodes),
                "lodes_rac_total_jobs": rac_jobs,
                "lodes_wac_total_jobs": wac_jobs,
                "lodes_jobs_to_resident_workers_ratio": jobs_ratio,
                "lodes_res_cross_county_commute_share": _num_series(
                    lodes, "od_res_cross_county_commute_share"
                ),
                "lodes_res_out_of_state_commute_share": _num_series(
                    lodes, "od_res_out_of_state_commute_share"
                ),
                "lodes_work_cross_county_inflow_share": _num_series(
                    lodes, "od_work_cross_county_inflow_share"
                ),
                "lodes_od_year": _safe_year_col(lodes, ("od_year", "wac_year", "rac_year", "Year")),
            }
        )
        df = _left_merge_unique(df, lw, on=("county_fips_2022",))
        yr_ge_2020 = (pd.to_numeric(df["Year"], errors="coerce") >= 2020).fillna(False)
        for col in (
            "lodes_rac_total_jobs",
            "lodes_wac_total_jobs",
            "lodes_jobs_to_resident_workers_ratio",
            "lodes_res_cross_county_commute_share",
            "lodes_res_out_of_state_commute_share",
            "lodes_work_cross_county_inflow_share",
            "lodes_od_year",
        ):
            if col in df.columns:
                df[col] = df[col].where(yr_ge_2020, pd.NA)

    # 8. Wave 1/2 Polling Consolidation Shocks, Scale-Separated Live Telemetry & MRP (KILL-gated)
    shocks = tracker.load_first(
        "county_polling_shock_features", ("county_polling_shock_features*.parquet",)
    )
    if shocks is not None and not shocks.empty:
        sh_w = pd.DataFrame(
            {
                "Year": _safe_year_col(shocks),
                "county_fips_2022": _safe_county_col(shocks),
                "consolidation_load_spike_gt100pct": _nullable_bool_series(
                    shocks, "consolidation_load_spike_gt100pct"
                ),
                "distance_jump_gt025mi": _nullable_bool_series(shocks, "distance_jump_gt025mi"),
                "catchment_radius_jump_miles": _num_series(shocks, "catchment_radius_jump_miles"),
                "site_load_spike_pct": _num_series(shocks, "site_load_spike_pct"),
                "consolidation_shock_source": (
                    clean_opt_str(shocks["consolidation_shock_source"])
                    if "consolidation_shock_source" in shocks.columns
                    else pd.Series(pd.NA, index=shocks.index, dtype="string")
                ),
                "density_calibrated_site_load": _num_series(shocks, "density_calibrated_site_load"),
                "vote_center_indicator": _nullable_bool_series(shocks, "vote_center_indicator"),
                "_shock_ct_bridged": _nullable_bool_series(shocks, "ces_geo_bridged_ct_flag"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not sh_w.empty:
            df = _left_merge_unique(df, sh_w, on=("Year", "county_fips_2022"))
            # Vintage-gate publici_2012_2020 consolidation shocks strictly to Year <= 2020.
            pub_post2020 = df["consolidation_shock_source"].astype("string").eq(
                "publici_2012_2020"
            ).fillna(False) & (pd.to_numeric(df["Year"], errors="coerce") > 2020).fillna(False)
            if pub_post2020.any():
                for _sh_col in (
                    "consolidation_load_spike_gt100pct",
                    "distance_jump_gt025mi",
                    "catchment_radius_jump_miles",
                    "site_load_spike_pct",
                    "consolidation_shock_source",
                    "density_calibrated_site_load",
                    "vote_center_indicator",
                ):
                    if _sh_col in df.columns:
                        df[_sh_col] = df[_sh_col].mask(pub_post2020, pd.NA)
            # Cross-check EAVS 2020->2024 endpoint integrity: mask site_load_spike_pct and
            # consolidation_load_spike_gt100pct when either endpoint (t or t-4) has corrupted
            # regist_actv < turnout_tot or Section-A erratum, and force gt100pct=False when
            # eavs_pollplace_ed_tot stayed flat or increased on eavs_2020_2024 rows.
            ep_df = pd.DataFrame(
                {
                    "_yr": pd.to_numeric(df["Year"], errors="coerce").astype("Int64"),
                    "_st": df["State_Abbr"].astype("string").str.upper(),
                    "_co": df["county_fips_2022"].astype("string"),
                    "_ep_actv": _num_series(df, "eavs_regist_actv"),
                    "_ep_turn": _num_series(df, "eavs_turnout_tot"),
                    "_ep_sites": _num_series(df, "eavs_pollplace_ed_tot"),
                }
            )
            ep_df["_ep_bad"] = (
                ep_df["_ep_actv"].notna()
                & ep_df["_ep_turn"].notna()
                & (ep_df["_ep_actv"] < ep_df["_ep_turn"])
            ).fillna(False) | _row_key_mask(
                df, county_keys=_err_idx_m4.mart3_mask_counties
            ).to_numpy(dtype="bool")
            ep_dedup = ep_df.drop_duplicates(subset=["_yr", "_co"], keep="first")
            cur_ep = pd.DataFrame(
                {
                    "_yr": pd.to_numeric(df["Year"], errors="coerce").astype("Int64"),
                    "_co": df["county_fips_2022"].astype("string"),
                }
            )
            cur_ep["_yr_prev"] = cur_ep["_yr"] - 4
            t_ep = cur_ep[["_yr", "_co"]].merge(
                ep_dedup[["_yr", "_co", "_ep_bad", "_ep_sites"]],
                on=["_yr", "_co"],
                how="left",
            )
            t0_ep = cur_ep[["_yr_prev", "_co"]].merge(
                ep_dedup[["_yr", "_co", "_ep_bad", "_ep_sites"]].rename(
                    columns={
                        "_yr": "_yr_prev",
                        "_ep_bad": "_ep0_bad",
                        "_ep_sites": "_ep0_sites",
                    }
                ),
                on=["_yr_prev", "_co"],
                how="left",
            )
            sh_src_s = df["consolidation_shock_source"].astype("string")
            is_eavs_shock = sh_src_s.isin({"eavs_2020_2024", "both"}).fillna(False)
            is_eavs_only = sh_src_s.eq("eavs_2020_2024").fillna(False)
            ep_corrupt = pd.Series(
                (
                    t_ep["_ep_bad"].astype("boolean").fillna(False)
                    | t0_ep["_ep0_bad"].astype("boolean").fillna(False)
                ).to_numpy(dtype="bool"),
                index=df.index,
            )
            ed_low_or_missing = (
                _num_series(df, "eavs_turnout_ed").isna()
                | (_num_series(df, "eavs_turnout_ed") < 100.0)
            ).fillna(True)
            vt_shift_m4 = _row_key_mask(df, state_year_keys=_err_idx_m4.vt_shift_state_years)
            mask_corrupt = is_eavs_shock & (ep_corrupt | ed_low_or_missing | vt_shift_m4)
            if mask_corrupt.any():
                df["site_load_spike_pct"] = _num_series(df, "site_load_spike_pct").mask(
                    mask_corrupt, np.nan
                )
                df["consolidation_load_spike_gt100pct"] = _nullable_bool_series(
                    df, "consolidation_load_spike_gt100pct"
                ).mask(mask_corrupt, pd.NA)
            s_t = pd.Series(t_ep["_ep_sites"].to_numpy(dtype="float64"), index=df.index)
            s_t0 = pd.Series(t0_ep["_ep0_sites"].to_numpy(dtype="float64"), index=df.index)
            no_site_drop = (
                is_eavs_only & (~mask_corrupt) & s_t.notna() & s_t0.notna() & (s_t >= s_t0)
            )
            if no_site_drop.any():
                df["consolidation_load_spike_gt100pct"] = _nullable_bool_series(
                    df, "consolidation_load_spike_gt100pct"
                ).mask(no_site_drop, False)

    # Combine Mart 4 CT CES bridge flag with shock-feature CT bridge flag cleanly.
    ces_br = _nullable_bool_series(df, "_ces_ct_bridged")
    shk_br = _nullable_bool_series(df, "_shock_ct_bridged")
    df["ces_geo_bridged_ct_flag"] = (ces_br.fillna(False) | shk_br.fillna(False)).where(
        ces_br.notna() | shk_br.notna(), pd.NA
    )
    df = df.drop(columns=["_ces_ct_bridged", "_shock_ct_bridged"], errors="ignore")

    tel_agg = _summarize_cycle_matched_wait_telemetry(tracker)
    if not tel_agg.empty:
        df = _left_merge_unique(df, tel_agg, on=("Year", "county_fips_2022"))

    mrp = tracker.load_first(
        "polling_wait_times_mrp_county", ("polling_wait_times_mrp_county*.parquet",)
    )
    if mrp is not None and not mrp.empty:
        killed = _nullable_bool_series(mrp, "mrp_point_estimates_killed").fillna(False)
        gate_passed = _nullable_bool_series(mrp, "mrp_kill_gate_passed")
        mrp_mean_raw = _num_series(mrp, "mrp_wait_mean_minutes").fillna(
            _num_series(mrp, "mrp_wait_minutes_mean")
        )
        allow_mrp = (~killed) & gate_passed.fillna(False)
        mrp_mean_clean = mrp_mean_raw.where(allow_mrp, np.nan)
        if "wait_model_mode" in mrp.columns:
            mode_s = clean_opt_str(mrp["wait_model_mode"])
        else:
            mode_s = pd.Series(
                np.where(
                    allow_mrp,
                    "mrp_validated",
                    "descriptive_shock_and_telemetry_only",
                ),
                index=mrp.index,
                dtype="string",
            )
        mrp_w = pd.DataFrame(
            {
                "Year": _safe_year_col(mrp),
                "county_fips_2022": _safe_county_col(mrp),
                "mrp_wait_minutes_mean": mrp_mean_clean,
                "mrp_kill_gate_passed": gate_passed.where(
                    gate_passed.notna(), (~killed).astype("boolean")
                ),
                "wait_model_mode": mode_s,
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not mrp_w.empty:
            df = _left_merge_unique(df, mrp_w, on=("Year", "county_fips_2022"))

    # If live telemetry exists on rows without an MRP row, label wait_model_mode="telemetry_only"
    if "polling_wait_telemetry_scale_type" in df.columns:
        has_tel = df["polling_wait_telemetry_scale_type"].notna()
        if "wait_model_mode" not in df.columns:
            df["wait_model_mode"] = pd.Series(pd.NA, index=df.index, dtype="string").mask(
                has_tel, "telemetry_only"
            )
        else:
            df["wait_model_mode"] = df["wait_model_mode"].mask(
                df["wait_model_mode"].isna() & has_tel, "telemetry_only"
            )

    # 9. Wave 7-D Chen et al. (2016) smartphone wait times (strictly Year == 2016 & non-CT-PR!)
    df["has_chen_2016_wait_times"] = False
    chen = tracker.load_first(
        "chen_2016_county_wait_times", ("chen_2016_county_wait_times*.parquet",)
    )
    if chen is not None and not chen.empty:
        chen_yr = _safe_year_col(chen, ("election_year", "Year"))
        chen_sub = pd.DataFrame(
            {
                "Year": chen_yr.fillna(2016).astype("Int64"),
                "county_fips_2020": _safe_county_col(chen, ("county_fips_2020", "county_fips")),
                "chen_2016_wait_min_ebayes": _num_series(chen, "county_waittime_avg_ebayes"),
                "chen_2016_wait_racial_gap_ebayes": _num_series(chen, "county_coef_ebayes"),
                "chen_2016_wait_n": _num_series(chen, "county_waittime_n"),
            }
        ).dropna(subset=["Year", "county_fips_2020"])
        chen_sub = chen_sub.loc[chen_sub["Year"] == 2016].drop_duplicates(
            subset=["Year", "county_fips_2020"], keep="first"
        )
        if not chen_sub.empty:
            df = _left_merge_unique(
                df, chen_sub, on=("Year", "county_fips_2020"), indicator="_chen_match"
            )
            ct_pr_or_other_yr = (df["Year"] != 2016).fillna(True) | df["county_fips_2022"].isin(
                _CT_PLANNING_REGION_FIPS
            )
            if "_chen_match" in df.columns:
                df["has_chen_2016_wait_times"] = (
                    df.pop("_chen_match").eq("both")
                    & (~ct_pr_or_other_yr)
                    & df["county_fips_2020"].notna()
                ).astype("bool")
            for col in (
                "chen_2016_wait_min_ebayes",
                "chen_2016_wait_racial_gap_ebayes",
                "chen_2016_wait_n",
            ):
                if col in df.columns:
                    df[col] = df[col].mask(ct_pr_or_other_yr, np.nan)

    # 10. Wave 7-D Tenex ElectionLink hourly check-in telemetry (Year in {2024, 2026})
    tenex = tracker.load_first(
        "tenex_hourly_checkins_2024_2026", ("tenex_hourly_checkins_2024_2026*.parquet",)
    )
    if tenex is not None and not tenex.empty:
        if "election_date" in tenex.columns:
            tx_yr = pd.to_numeric(
                tenex["election_date"].astype("string").str.strip().str.slice(0, 4),
                errors="coerce",
            ).astype("Int64")
        else:
            tx_yr = _safe_year_col(tenex, ("election_year", "Year"))
        phase_low = (
            clean_opt_str(tenex["voting_phase"]).str.lower()
            if "voting_phase" in tenex.columns
            else pd.Series(pd.NA, index=tenex.index, dtype="string")
        )
        chk = _num_series(tenex, "checkins_count")
        tx_w = pd.DataFrame(
            {
                "Year": tx_yr,
                "county_fips_2022": _safe_county_col(tenex, ("county_fips_2022",)),
                "_ed_chk": chk.where(phase_low == "election_day", np.nan),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        tx_w = tx_w.loc[tx_w["Year"].isin({2024, 2026})]
        if not tx_w.empty:
            tx_agg = tx_w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                tenex_ed_checkins_total=("_ed_chk", _sum_min1),
            )
            tx_agg["tenex_hourly_telemetry_available_flag"] = True
            df = _left_merge_unique(df, tx_agg, on=("Year", "county_fips_2022"))
    df["tenex_hourly_telemetry_available_flag"] = _bool_series(
        df, "tenex_hourly_telemetry_available_flag"
    )

    # 11. Wave 7-D NC 2020-2026 polling-place panel (deduplicated sites & next-cycle exit rate)
    nc_pp = tracker.load_first(
        "nc_2020_2026_polling_places", ("nc_2020_2026_polling_places*.parquet",)
    )
    if nc_pp is not None and not nc_pp.empty:
        site_norm = (
            clean_opt_str(nc_pp["site_key_norm"])
            if "site_key_norm" in nc_pp.columns
            else pd.Series(pd.NA, index=nc_pp.index, dtype="string")
        )
        site_id_fb = (
            clean_opt_str(nc_pp["polling_place_id"])
            if "polling_place_id" in nc_pp.columns
            else pd.Series(pd.NA, index=nc_pp.index, dtype="string")
        )
        nc_w = pd.DataFrame(
            {
                "Year": _safe_year_col(nc_pp, ("election_year", "Year")),
                "county_fips_2022": _safe_county_col(nc_pp, ("county_fips_2022",)),
                "_site": site_norm.combine_first(site_id_fb),
                "_next": _nullable_bool_series(nc_pp, "site_present_next_cycle"),
            }
        ).dropna(subset=["Year", "county_fips_2022", "_site"])
        if not nc_w.empty:
            # Collapse multiple precinct rows sharing one physical site: present next cycle
            # is True if any row is True, False if all observed are False, NA if all NA.
            nc_w["_next_num"] = nc_w["_next"].astype("float64")
            site_dedup = nc_w.groupby(["Year", "county_fips_2022", "_site"], as_index=False).agg(
                _next_max=("_next_num", "max")
            )
            site_dedup["_exited"] = np.where(
                site_dedup["_next_max"].notna(), 1.0 - site_dedup["_next_max"], np.nan
            )
            nc_agg = site_dedup.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                nc_polling_site_count=("_site", "nunique"),
                nc_polling_site_exit_rate_next_cycle=("_exited", "mean"),
            )
            df = _left_merge_unique(df, nc_agg, on=("Year", "county_fips_2022"))

    # 12. USDA ERS RUCC 2023 & UIC 2024 county rurality covariates (2020+, CT dual-vintage)
    df = _attach_usda_ers_covariates(df, tracker, include_uic=True)

    return _finalize_mart(
        df,
        spec_key="mart_4_polling_access_voter_exp",
        schema=MART_4_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 5: Voting Technology, Audits & Federal Certification
# ---------------------------------------------------------------------------


def _collect_state_rla_audits(tracker: _SourceTracker) -> pd.DataFrame:
    """Summarize CO, RI, GA, NC, NM post-election RLA/audit tables to ``(Year, State_Abbr)``."""
    rows: list[dict[str, Any]] = []

    co_c = tracker.load_first("co_rla_contests", ("co_rla_contest_list*.parquet",))
    co_b = tracker.load_first("co_rla_batches", ("co_rla_batch_comparison*.parquet",))
    if (co_c is not None and not co_c.empty) or (co_b is not None and not co_b.empty):
        years: set[int] = set()
        if co_c is not None and not co_c.empty:
            years.update(int(y) for y in _safe_year_col(co_c, ("election_year", "Year")).dropna())
        if co_b is not None and not co_b.empty:
            years.update(int(y) for y in _safe_year_col(co_b, ("election_year", "Year")).dropna())
        for yr in sorted(years):
            c_cnt = 0
            b_cnt = 0
            abs_var = 0.0
            if co_c is not None and not co_c.empty:
                sub = co_c.loc[_safe_year_col(co_c, ("election_year", "Year")) == yr]
                c_cnt = (
                    int(sub["contest_name"].nunique())
                    if "contest_name" in sub.columns
                    else len(sub)
                )
            if co_b is not None and not co_b.empty:
                sub = co_b.loc[_safe_year_col(co_b, ("election_year", "Year")) == yr]
                b_cnt = int(len(sub))
                abs_var = float(_num_series(sub, "difference").abs().sum())
            rows.append(
                {
                    "Year": yr,
                    "State_Abbr": "CO",
                    "state_rla_contests_audited": c_cnt,
                    "state_rla_batches_or_precincts_audited": b_cnt,
                    "state_rla_total_abs_variance": abs_var,
                    "state_rla_source": "co_rla",
                    "has_state_rla_audit_data": True,
                }
            )

    ri = tracker.load_first("ri_rla_batches", ("ri_rla_sampled_batches*.parquet",))
    if ri is not None and not ri.empty:
        ri_y = _safe_year_col(ri, ("election_year", "Year"))
        for yr, grp in ri.groupby(ri_y, sort=True):
            if pd.isna(yr):
                continue
            rows.append(
                {
                    "Year": int(yr),
                    "State_Abbr": "RI",
                    "state_rla_contests_audited": int(grp["contest_name"].nunique())
                    if "contest_name" in grp.columns
                    else 0,
                    "state_rla_batches_or_precincts_audited": int(len(grp)),
                    "state_rla_total_abs_variance": float(
                        _num_series(grp, "change_in_results").abs().sum()
                    ),
                    "state_rla_source": "ri_rla",
                    "has_state_rla_audit_data": True,
                }
            )

    ga = tracker.load_first(
        "ga_rla_audits", ("ga_rla_audit_comparisons*.parquet", "ga_05_discrepancy_report*.parquet")
    )
    if ga is not None and not ga.empty:
        ga_y = _safe_year_col(ga)
        for yr, grp in ga.groupby(ga_y, sort=True):
            if pd.isna(yr):
                continue
            var_col = _first_present_col(grp, ("difference", "total_discrepancies"))
            rows.append(
                {
                    "Year": int(yr),
                    "State_Abbr": "GA",
                    "state_rla_contests_audited": int(grp["contest_name"].nunique())
                    if "contest_name" in grp.columns
                    else 0,
                    "state_rla_batches_or_precincts_audited": int(len(grp)),
                    "state_rla_total_abs_variance": float(
                        _num_series(grp, var_col).abs().sum() if var_col else 0.0
                    ),
                    "state_rla_source": "ga_rla",
                    "has_state_rla_audit_data": True,
                }
            )

    nc = tracker.load_first("nc_sample_audit", ("nc_sample_audit*.parquet",))
    if nc is not None and not nc.empty:
        nc_y = _safe_year_col(nc)
        for yr, grp in nc.groupby(nc_y, sort=True):
            if pd.isna(yr):
                continue
            rows.append(
                {
                    "Year": int(yr),
                    "State_Abbr": "NC",
                    "state_rla_contests_audited": int(grp["contest_name"].nunique())
                    if "contest_name" in grp.columns
                    else 0,
                    "state_rla_batches_or_precincts_audited": int(len(grp)),
                    "state_rla_total_abs_variance": float(
                        _num_series(grp, "difference").abs().sum()
                    ),
                    "state_rla_source": "nc_sample_audit",
                    "has_state_rla_audit_data": True,
                }
            )

    nm = tracker.load_first("nm_vr_audits_pdf", ("nm_vr_audits_county*.parquet",))
    if nm is not None and not nm.empty:
        nm_aud = (
            nm.loc[nm["record_type"].astype("string").str.lower().str.contains("audit", na=False)]
            if "record_type" in nm.columns
            else nm
        )
        if not nm_aud.empty:
            nm_y = _safe_year_col(nm_aud)
            for yr, grp in nm_aud.groupby(nm_y, sort=True):
                if pd.isna(yr):
                    continue
                rows.append(
                    {
                        "Year": int(yr),
                        "State_Abbr": "NM",
                        "state_rla_contests_audited": int(
                            _num_series(grp, "audit_contests_checked").fillna(0).sum()
                        ),
                        "state_rla_batches_or_precincts_audited": int(
                            _num_series(grp, "audit_precincts_checked").fillna(0).sum()
                        ),
                        "state_rla_total_abs_variance": float(
                            _num_series(grp, "audit_abs_variance_total").abs().sum()
                        ),
                        "state_rla_source": "nm_audit_pdf",
                        "has_state_rla_audit_data": True,
                    }
                )

    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows).drop_duplicates(subset=["Year", "State_Abbr"], keep="first")


def build_mart_5_tech_audits_certification(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 5: Verified Voting equipment & Audit Laws + EAC VVSG/VSTL + FedReg + RLA."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    spine, core_paths = _build_eavs_state_spine(base, preloaded=_preloaded)
    df = spine.loc[
        :,
        [
            "Year",
            "State_Abbr",
            "eavs_jurisdiction_count",
            "eavs_turnout_tot",
            "eavs_paperless_dre_jurisdictions",
            "eavs_epb_jurisdictions",
            "has_state_rates",
        ],
    ].copy()

    # 1. Verified Voting equipment 2006-2026 (prefer multi-year panel, else year-scoped Parquets;
    #    explicitly exclude audit_laws & dre_audit files and confirm equipment columns!)
    vv_eq = tracker.load_first("verified_voting_equipment", ("verified_voting_panel.parquet",))
    if vv_eq is None or vv_eq.empty:
        vv_eq = tracker.load_concat(
            "verified_voting_equipment",
            ("verified_voting_2*.parquet", "verifier_*.parquet"),
            exclude_patterns=("*audit_laws*", "*dre_audit*"),
        )
    if vv_eq is not None and not vv_eq.empty and "verifier_has_paperless_dre" in vv_eq.columns:
        vw = pd.DataFrame(
            {
                "Year": _safe_year_col(vv_eq),
                "State_Abbr": _safe_state_col(vv_eq),
                "dre": _bool_series(vv_eq, "verifier_has_paperless_dre").astype("int64"),
                "dre_st": _bool_series(vv_eq, "verifier_has_standalone_paperless_dre").astype(
                    "int64"
                ),
                "dre_hy": _bool_series(vv_eq, "verifier_has_hybrid_paperless_dre").astype("int64"),
                "all_mail": _bool_series(vv_eq, "verifier_all_mail_ballot").astype("int64"),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not vw.empty:
            v_agg = vw.groupby(["Year", "State_Abbr"], as_index=False).agg(
                vv_jurisdiction_count=("dre", "count"),
                vv_paperless_dre_count=("dre", "sum"),
                vv_standalone_paperless_dre_count=("dre_st", "sum"),
                vv_hybrid_paperless_dre_count=("dre_hy", "sum"),
                vv_all_mail_count=("all_mail", "sum"),
            )
            df = _left_merge_unique(df, v_agg, on=("Year", "State_Abbr"))

    # 2. Verified Voting Audit Laws 2022-2026
    vv_laws = tracker.load_concat("verified_voting_audit_laws", ("*audit_laws*.parquet",))
    if vv_laws is not None and not vv_laws.empty:
        al = pd.DataFrame(
            {
                "Year": _safe_year_col(vv_laws),
                "State_Abbr": _safe_state_col(vv_laws),
                "vv_has_audit_law": vv_laws.get("has_audit_law", pd.NA),
                "vv_has_rla": vv_laws.get("has_rla", pd.NA),
                "vv_audit_is_binding": vv_laws.get("is_binding", pd.NA),
                "vv_all_ballots_audited": vv_laws.get("all_ballots_audited", pd.NA),
                "vv_audit_main_text": clean_opt_str(
                    vv_laws.get("audit_main_text", pd.Series(pd.NA, index=vv_laws.index))
                ),
            }
        )
        df = _left_merge_unique(df, al, on=("Year", "State_Abbr"))

    # 3. EAC VVSG voting systems & accredited VSTLs (strictly require certification_date and
    #    exclude decertified/withdrawn/rescinded as well as in-testing/pending applications!)
    eac_sys = tracker.load_first("eac_voting_systems", ("eac_voting_systems*.parquet",))
    if eac_sys is not None and not eac_sys.empty:
        cert_yr = pd.to_numeric(
            eac_sys.get("certification_date", pd.Series("", index=eac_sys.index))
            .astype("string")
            .str.slice(0, 4),
            errors="coerce",
        )
        status_low = (
            eac_sys.get("certification_status", pd.Series("", index=eac_sys.index))
            .astype("string")
            .str.lower()
        )
        pending_status = status_low.str.contains(
            r"in\s*testing|testing|pending|application|under\s*review|submitted|denied|reject",
            na=False,
        )
        inactive_status = status_low.str.contains(
            r"decert|rescind|withdraw|terminat|revok|inactive|obsolete", na=False
        )
        end_yrs = pd.concat(
            [
                pd.to_numeric(
                    eac_sys.get(col, pd.Series("", index=eac_sys.index))
                    .astype("string")
                    .str.slice(0, 4),
                    errors="coerce",
                )
                for col in ("rescinded_date", "terminated_date", "withdrawn_decertified_date")
            ],
            axis=1,
        ).min(axis=1)
        std = (
            eac_sys.get("testing_standard", pd.Series("", index=eac_sys.index))
            .astype("string")
            .str.upper()
        )
        is_vvsg2 = std.str.contains("2\\.0|2_0|VVSG 2", na=False)

        def _active_in_year(year_val: int) -> pd.Series:
            started = cert_yr.notna() & (cert_yr <= year_val)
            ended = end_yrs.notna() & (end_yrs <= year_val)
            # Exclude in-testing/pending/unapproved rows and decertified rows without future end yr.
            status_excluded = pending_status | (inactive_status & end_yrs.isna())
            return started & (~ended) & (~status_excluded)

        df["eac_certified_systems_total"] = [
            int(_active_in_year(int(y)).sum()) if pd.notna(y) else 0 for y in df["Year"].tolist()
        ]
        df["eac_vvsg_2_0_systems_total"] = [
            int((is_vvsg2 & _active_in_year(int(y))).sum()) if pd.notna(y) else 0
            for y in df["Year"].tolist()
        ]

    eac_labs = tracker.load_first("eac_testing_labs", ("eac_testing_labs*.parquet",))
    if eac_labs is not None and not eac_labs.empty:
        acc_mask = (
            eac_labs.get("accreditation_status", pd.Series("accredited", index=eac_labs.index))
            .astype("string")
            .str.lower()
            .str.contains("accred|active", na=True)
        )
        acc_labs = eac_labs.loc[acc_mask].copy()
        acc_date_col = _first_present_col(
            acc_labs,
            (
                "initial_accreditation_date",
                "accreditation_date",
                "accredited_date",
                "date_accredited",
            ),
        )
        acc_yrs = (
            pd.to_numeric(acc_labs[acc_date_col].astype("string").str.slice(0, 4), errors="coerce")
            if acc_date_col is not None
            else pd.Series(np.nan, index=acc_labs.index, dtype="float64")
        )
        if acc_yrs.notna().any():
            acc_st = _safe_state_col(acc_labs)
            vstl_totals: list[object] = []
            vstl_state_counts: list[object] = []
            for y_val, st_val in zip(df["Year"].tolist(), df["State_Abbr"].tolist(), strict=True):
                if pd.isna(y_val):
                    vstl_totals.append(pd.NA)
                    vstl_state_counts.append(pd.NA)
                    continue
                active_l = acc_yrs.notna() & (acc_yrs <= int(y_val))
                vstl_totals.append(int(active_l.sum()))
                vstl_state_counts.append(int((active_l & (acc_st == str(st_val))).sum()))
            df["eac_accredited_vstls_total"] = pd.Series(vstl_totals, index=df.index, dtype="Int64")
            df["eac_state_vstls_count"] = pd.Series(
                vstl_state_counts, index=df.index, dtype="Int64"
            )
        else:
            # Snapshot-only VSTL registry without historical accreditation dates: gate strictly
            # to Year >= 2024 so current VSTL counts are never broadcast back to 2004-2022.
            lab_st = _safe_state_col(acc_labs).value_counts().to_dict()
            yr_ge_2024 = (pd.to_numeric(df["Year"], errors="coerce") >= 2024).fillna(False)
            df["eac_accredited_vstls_total"] = pd.Series(
                int(len(acc_labs)), index=df.index, dtype="Int64"
            ).where(yr_ge_2024, pd.NA)
            df["eac_state_vstls_count"] = pd.Series(
                [int(lab_st.get(str(st), 0)) for st in df["State_Abbr"].tolist()],
                index=df.index,
                dtype="Int64",
            ).where(yr_ge_2024, pd.NA)

    # 4. Federal Register EAC notices (by publication_year -> Year)
    fedreg = tracker.load_first("fedreg_documents", ("fedreg_documents*.parquet",))
    if fedreg is not None and not fedreg.empty:
        fy = _safe_year_col(fedreg, ("publication_year", "Year"))
        counts = fy.dropna().astype(int).value_counts().to_dict()
        df["fedreg_eac_notice_count"] = [
            int(counts.get(int(y), 0)) if pd.notna(y) else 0 for y in df["Year"].tolist()
        ]

    # 5. State RLA & post-election audits
    rla_df = _collect_state_rla_audits(tracker)
    if not rla_df.empty:
        df = _left_merge_unique(df, rla_df, on=("Year", "State_Abbr"))
    df["has_state_rla_audit_data"] = _bool_series(df, "has_state_rla_audit_data")

    # 6. Coverage-gated EAVS equipment & poll-worker state-cycle metrics (2020+)
    ts_raw, sent_raw, topic_paths = _load_eavs_ts_and_sentinels(
        base,
        ts_columns=_MART5_TOPIC_TS_COLS,
        sent_columns=_MART5_TOPIC_SENT_COLS,
        preloaded=_preloaded,
    )
    for p in topic_paths:
        if p not in core_paths:
            core_paths.append(p)
    yrs_2020_plus = _topic_years(ts_raw, min_year=2020)
    if yrs_2020_plus:
        eq_df = compute_equipment_and_pollworker_metrics(
            ts_raw, sentinels=sent_raw, years=yrs_2020_plus
        )
        if not eq_df.empty:
            eq_sub = pd.DataFrame(
                {
                    "Year": _safe_year_col(eq_df),
                    "State_Abbr": _safe_state_col(eq_df),
                    "eavs_in_person_turnout": _num_series(eq_df, "in_person_turnout"),
                    "eavs_pworker_tot": _num_series(eq_df, "pworker_tot"),
                    "eavs_pworker_new": _num_series(eq_df, "pworker_new"),
                    "eavs_in_person_voters_per_pollworker": _num_series(
                        eq_df, "in_person_voters_per_pollworker"
                    ),
                    "eavs_new_pollworker_share": _num_series(eq_df, "new_pollworker_share"),
                    "eavs_paperless_dre_voter_share": _num_series(
                        eq_df, "paperless_dre_voter_share"
                    ),
                    "eavs_epb_voter_share": _num_series(eq_df, "epb_voter_share"),
                    "eavs_pworker_recruit_difficult_jurisdiction_share": _num_series(
                        eq_df, "pworker_recruit_difficult_jurisdiction_share"
                    ),
                    "eavs_pworker_recruit_difficult_voter_share": _num_series(
                        eq_df, "pworker_recruit_difficult_voter_share"
                    ),
                    "eavs_pworker_recruit_response_share": _num_series(
                        eq_df, "pworker_recruit_response_share"
                    ),
                }
            )
            df = _left_merge_unique(df, eq_sub, on=("Year", "State_Abbr"))

    # Guard statutory 4x Election-Day precinct pollworker floors (e.g. MA 2022 & 2024): flag
    # via eavs_pworker_statutory_floor_flag=True and mask eavs_in_person_voters_per_pollworker
    # to NULL while retaining raw eavs_pworker_tot intact (matching mart_4 & mart_9).
    _err_idx_m5 = _load_errata_index()
    pw_floor_sy_m5 = (
        _err_idx_m5.pollworker_floor_state_years
        | _statewide_pworker_statutory_floor_state_years(ts_raw)
    )
    pw_floor_mask_m5 = _row_key_mask(df, state_year_keys=pw_floor_sy_m5)
    df["eavs_pworker_statutory_floor_flag"] = pd.Series(
        pw_floor_mask_m5.to_numpy(dtype="bool"), index=df.index, dtype="boolean"
    )
    if pw_floor_mask_m5.any() and "eavs_in_person_voters_per_pollworker" in df.columns:
        df["eavs_in_person_voters_per_pollworker"] = _num_series(
            df, "eavs_in_person_voters_per_pollworker"
        ).mask(pw_floor_mask_m5, np.nan)

    return _finalize_mart(
        df,
        spec_key="mart_5_tech_audits_certification",
        schema=MART_5_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 6: Governance, Finance & External Shocks
# ---------------------------------------------------------------------------


_COA_SCOPE_RANK: dict[str, int] = {
    "election_only": 1,
    "election_plus_registration": 2,
    "county_clerk_partial_authority": 3,
    "clerk_elections_bundled": 4,
    "general_admin_proxy": 5,
    "macro_other_gov_only": 6,
}
_FINANCE_SOURCE_RANK: dict[str, int] = {
    "ny_osc_st3": 1,
    "ca_sco": 2,
    "mi_treasury_f65": 3,
    "wa_sao_fit": 4,
    "va_apa_exhibit_c1": 5,
    "mohr_mit_opcap": 6,
    "state_comptroller": 7,
    "mohr_general": 8,
    "wi_dor_cmreb": 9,
    "ct_opm_ucoa": 10,
}
_NON_ADMISSIBLE_BUDGET_FLAGS: frozenset[str] = frozenset(
    {
        "boe_unreported_or_bundled",
        "non_filer_audit_missing",
        "mi_partial_unit_panel",
        "mi_county_clerk_partial_authority_excludes_munis",
    }
)
_NYC_MULTI_COUNTY_FIPS: str = "3651000"
_CHICAGO_BOEC_FIPS: str = "1714000000"


def _collect_harmonized_election_budgets(tracker: _SourceTracker) -> pd.DataFrame:
    """Load harmonized COA election budgets + MI/WA/VA county rollup + ALFIN fiscal context."""
    harm = tracker.load_first(
        "county_election_budgets_harmonized", ("county_election_budgets_harmonized*.parquet",)
    )
    mwv = tracker.load_first("mi_wa_va_county_rollup", ("mi_wa_va_county_rollup*.parquet",))
    alfin = tracker.load_first("alfin_county_units", ("alfin_county_units*.parquet",))

    budget_df = pd.DataFrame()
    has_harm = harm is not None and not harm.empty
    has_mwv = mwv is not None and not mwv.empty
    if has_harm or has_mwv:
        harm_in = harm.copy() if has_harm else pd.DataFrame()
        if not harm_in.empty and "coa_scope_grade" not in harm_in.columns:
            pref_s = (
                _nullable_bool_series(harm_in, "is_preferred_source").fillna(False)
                if "is_preferred_source" in harm_in.columns
                else pd.Series(True, index=harm_in.index, dtype="bool")
            )
            harm_in["coa_scope_grade"] = np.where(pref_s, "election_only", pd.NA)
        if not harm_in.empty and "spend_basis" not in harm_in.columns:
            harm_in["spend_basis"] = "actual_expenditure"
        h = select_mart6_budget_rows(
            harm_in,
            mi_wa_va_rollup_df=mwv if has_mwv else None,
        )
        if not h.empty:
            h["Year"] = _safe_year_col(h, ("Year", "fiscal_year"))
            h["county_fips_2022"] = _safe_county_col(h, ("county_fips_2022",))
            h = h.dropna(subset=["Year", "county_fips_2022"]).reset_index(drop=True)
        if not h.empty:
            coa_s = (
                clean_opt_str(h["coa_scope_grade"]).str.lower()
                if "coa_scope_grade" in h.columns
                else pd.Series(pd.NA, index=h.index, dtype="string")
            )
            src_s = (
                clean_opt_str(h["source_system"])
                if "source_system" in h.columns
                else pd.Series(pd.NA, index=h.index, dtype="string")
            )
            auth_tier = (
                clean_opt_str(h["authority_coverage_tier"])
                if "authority_coverage_tier" in h.columns
                else pd.Series(pd.NA, index=h.index, dtype="string")
            )
            if auth_tier.isna().any():
                st_fb = (
                    _safe_state_col(h)
                    if "State_Abbr" in h.columns
                    else normalize_state_abbr(
                        h["county_fips_2022"]
                        .astype("string")
                        .str.slice(0, 2)
                        .map(STATE_FIPS_TO_ABBR)
                    )
                )
                derived_tiers: list[object] = []
                for cur_t, s_val, c_val, st_val in zip(
                    auth_tier.tolist(),
                    src_s.tolist(),
                    coa_s.tolist(),
                    st_fb.tolist(),
                    strict=True,
                ):
                    if pd.notna(cur_t) and str(cur_t).strip():
                        derived_tiers.append(str(cur_t).strip())
                    else:
                        derived_tiers.append(
                            _default_authority_coverage_tier(
                                str(s_val) if pd.notna(s_val) else "",
                                str(c_val) if pd.notna(c_val) else "",
                                str(st_val) if pd.notna(st_val) else None,
                            )
                        )
                auth_tier = pd.Series(derived_tiers, index=h.index, dtype="string")
            alfin_c89_h = _num_series(h, "alfin_code89_general_gov_usd")
            alfin_c89_h = alfin_c89_h.where(alfin_c89_h > 0.0, np.nan)
            alfin_dir_h = _num_series(h, "alfin_total_direct_exp_usd")
            alfin_dir_h = alfin_dir_h.where(alfin_dir_h > 0.0, np.nan)
            has_alfin_dollars_h = alfin_c89_h.notna() | alfin_dir_h.notna()
            alfin_has_cg_h = (
                _nullable_bool_series(h, "alfin_has_county_gov").where(has_alfin_dollars_h, pd.NA)
                if "alfin_has_county_gov" in h.columns
                else pd.Series(pd.NA, index=h.index, dtype="boolean")
            )
            alfin_scope_h = (
                clean_opt_str(h["alfin_unit_scope"]).where(has_alfin_dollars_h, pd.NA)
                if "alfin_unit_scope" in h.columns
                else pd.Series(pd.NA, index=h.index, dtype="string")
            )
            budget_share = _num_series(h, "election_share_of_county_budget")
            is_mi_total_tier = (auth_tier.str.lower() == "county_plus_muni_twp_total").fillna(False)
            is_proxy_grade = (coa_s == "general_admin_proxy").fillna(False)
            is_scope_mismatch = (alfin_scope_h.str.lower() == "all_local_units_combined").fillna(
                False
            ) & (auth_tier.str.lower() == "county_gov_only").fillna(False)
            alfin_complete_h = alfin_c89_h.notna() & alfin_dir_h.notna()
            budget_share = budget_share.where(
                (~is_mi_total_tier) & (~is_proxy_grade) & (~is_scope_mismatch) & alfin_complete_h,
                np.nan,
            )
            budget_df = pd.DataFrame(
                {
                    "Year": h["Year"],
                    "county_fips_2022": h["county_fips_2022"],
                    "election_spend_operating_usd": _num_series(h, "election_spend_operating_usd"),
                    "election_spend_capital_usd": _num_series(h, "election_spend_capital_usd"),
                    "election_spend_debt_usd": (
                        _num_series(h, "election_spend_debt_usd")
                        if "election_spend_debt_usd" in h.columns
                        else np.nan
                    ),
                    "election_spend_total_usd": _num_series(h, "election_spend_total_usd"),
                    "cycle4_operating_spend_per_active_voter": _num_series(
                        h, "cycle4_operating_spend_per_active_voter"
                    ),
                    "cycle4_total_spend_per_active_voter": _num_series(
                        h, "cycle4_total_spend_per_active_voter"
                    ),
                    "coa_scope_grade": (
                        clean_opt_str(h["coa_scope_grade"])
                        if "coa_scope_grade" in h.columns
                        else pd.Series(pd.NA, index=h.index, dtype="string")
                    ),
                    "coa_authority_tier": auth_tier,
                    "spend_basis": (
                        clean_opt_str(h["spend_basis"])
                        if "spend_basis" in h.columns
                        else pd.Series(pd.NA, index=h.index, dtype="string")
                    ),
                    "is_headline_comparable": _nullable_bool_series(h, "is_headline_comparable"),
                    "is_admissible_county_budget": (
                        _nullable_bool_series(h, "is_admissible_county_budget").where(
                            ~is_proxy_grade, False
                        )
                        if "is_admissible_county_budget" in h.columns
                        else pd.Series(~is_proxy_grade, index=h.index, dtype="boolean")
                    ),
                    "finance_harmonized_source": (
                        clean_opt_str(h["source_system"])
                        if "source_system" in h.columns
                        else pd.Series("budget_harmonizer", index=h.index, dtype="string")
                    ),
                    "alfin_code89_general_gov_usd": alfin_c89_h,
                    "alfin_total_direct_exp_usd": alfin_dir_h,
                    "alfin_survey_kind": (
                        clean_opt_str(h["alfin_survey_kind"]).where(has_alfin_dollars_h, pd.NA)
                        if "alfin_survey_kind" in h.columns
                        else pd.Series(pd.NA, index=h.index, dtype="string")
                    ),
                    "alfin_has_county_gov": alfin_has_cg_h,
                    "alfin_unit_scope": alfin_scope_h,
                    "election_share_of_county_budget": budget_share,
                }
            )
    else:
        # Wave 1 fallback: state_comptroller_elections (dedup NY op+cap; county-only for WI)
        sc = tracker.load_first(
            "state_comptroller_elections", ("state_comptroller_elections*.parquet",)
        )
        if sc is not None and not sc.empty:
            s = sc.copy()
            s["Year"] = _safe_year_col(s)
            s["county_fips_2022"] = _safe_county_col(s, ("county_fips_2022",))
            s["State_Abbr"] = _safe_state_col(s)
            jtype_col = _first_present_col(s, ("jurisdiction_type", "gov_level"))
            if jtype_col is not None:
                jt_low = s[jtype_col].astype("string").str.strip().str.lower()
                # Filter WI strictly to county government rows so municipal rows never overwrite
                s = s.loc[(s["State_Abbr"] != "WI") | (jt_low == "county")].copy()
            s = s.dropna(subset=["Year", "county_fips_2022"])
            if not s.empty:
                s["_op"] = _num_series(s, "election_spend_operating_usd")
                s["_cap"] = _num_series(s, "election_spend_capital_usd")
                s["_rep"] = _num_series(s, "reported_amount_usd")
                s["_coa"] = (
                    clean_opt_str(s["coa_scope_grade"])
                    if "coa_scope_grade" in s.columns
                    else pd.Series("general_admin_proxy", index=s.index, dtype="string")
                )
                s["_basis"] = (
                    clean_opt_str(s["spend_basis"])
                    if "spend_basis" in s.columns
                    else pd.Series("actual_expenditure", index=s.index, dtype="string")
                )
                s["_src"] = (
                    clean_opt_str(s["source_portal"])
                    if "source_portal" in s.columns
                    else pd.Series("state_comptroller", index=s.index, dtype="string")
                )
                agg = s.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                    election_spend_operating_usd=("_op", _sum_min1),
                    election_spend_capital_usd=("_cap", _sum_min1),
                    _rep_sum=("_rep", _sum_min1),
                    coa_scope_grade=("_coa", "first"),
                    spend_basis=("_basis", "first"),
                    finance_harmonized_source=("_src", "first"),
                )
                op_c = agg["election_spend_operating_usd"]
                cap_c = agg["election_spend_capital_usd"]
                tot_from_parts = (op_c.fillna(0.0) + cap_c.fillna(0.0)).where(
                    op_c.notna() | cap_c.notna(), np.nan
                )
                agg["election_spend_total_usd"] = tot_from_parts.fillna(agg["_rep_sum"])
                agg["is_headline_comparable"] = (
                    agg["coa_scope_grade"].astype("string").str.lower() == "election_only"
                )
                agg["is_admissible_county_budget"] = (
                    agg["coa_scope_grade"].astype("string").str.lower() != "general_admin_proxy"
                )
                budget_df = agg.drop(columns=["_rep_sum"])

    # Enrich missing ALFIN Code 89 macro fiscal context via the canonical harmonizer helper
    # (STRICTLY positive county-gov grain denominator, ZERO $0.00 leaks, ZERO unsampled
    # county-gov annual_sample leaks, NEVER imputed election spend dollars!).
    if alfin is not None and not alfin.empty:
        al_clean = prepare_alfin_county_denominator(alfin)
        if not al_clean.empty:
            al = pd.DataFrame(
                {
                    "Year": _safe_year_col(al_clean),
                    "county_fips_2022": _safe_county_col(al_clean, ("county_fips_2022",)),
                    "_alfin_c89": _num_series(al_clean, "alfin_code89_general_gov_usd"),
                    "_alfin_direct": _num_series(al_clean, "alfin_total_direct_exp_usd"),
                    "_alfin_kind": clean_opt_str(al_clean["alfin_survey_kind"]),
                    "_alfin_has_cg": _nullable_bool_series(al_clean, "alfin_has_county_gov"),
                    "_alfin_scope": clean_opt_str(al_clean["alfin_unit_scope"]),
                }
            ).dropna(subset=["Year", "county_fips_2022"])
            al["_alfin_c89"] = al["_alfin_c89"].where(al["_alfin_c89"] > 0.0, np.nan)
            al["_alfin_direct"] = al["_alfin_direct"].where(al["_alfin_direct"] > 0.0, np.nan)
            al_has_dollars = al["_alfin_c89"].notna() | al["_alfin_direct"].notna()
            al["_alfin_kind"] = al["_alfin_kind"].where(al_has_dollars, pd.NA)
            al["_alfin_has_cg"] = al["_alfin_has_cg"].where(al_has_dollars, pd.NA)
            al["_alfin_scope"] = al["_alfin_scope"].where(al_has_dollars, pd.NA)
            if not al.empty:
                al = al.drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
                if budget_df.empty:
                    budget_df = al.rename(
                        columns={
                            "_alfin_c89": "alfin_code89_general_gov_usd",
                            "_alfin_direct": "alfin_total_direct_exp_usd",
                            "_alfin_kind": "alfin_survey_kind",
                            "_alfin_has_cg": "alfin_has_county_gov",
                            "_alfin_scope": "alfin_unit_scope",
                        }
                    )
                else:
                    budget_df = budget_df.merge(al, on=["Year", "county_fips_2022"], how="outer")
                    if "alfin_code89_general_gov_usd" not in budget_df.columns:
                        budget_df["alfin_code89_general_gov_usd"] = budget_df["_alfin_c89"]
                    else:
                        c89_cur = _num_series(budget_df, "alfin_code89_general_gov_usd")
                        c89_cur = c89_cur.where(c89_cur > 0.0, np.nan)
                        budget_df["alfin_code89_general_gov_usd"] = c89_cur.fillna(
                            budget_df["_alfin_c89"]
                        )
                    if "alfin_total_direct_exp_usd" not in budget_df.columns:
                        budget_df["alfin_total_direct_exp_usd"] = budget_df["_alfin_direct"]
                    else:
                        dir_cur = _num_series(budget_df, "alfin_total_direct_exp_usd")
                        dir_cur = dir_cur.where(dir_cur > 0.0, np.nan)
                        budget_df["alfin_total_direct_exp_usd"] = dir_cur.fillna(
                            budget_df["_alfin_direct"]
                        )
                    if "alfin_survey_kind" not in budget_df.columns:
                        budget_df["alfin_survey_kind"] = budget_df["_alfin_kind"]
                    else:
                        kind_cur = budget_df["alfin_survey_kind"].astype("string")
                        budget_df["alfin_survey_kind"] = kind_cur.where(
                            kind_cur.notna(), budget_df["_alfin_kind"].astype("string")
                        )
                    if "alfin_has_county_gov" not in budget_df.columns:
                        budget_df["alfin_has_county_gov"] = budget_df["_alfin_has_cg"]
                    else:
                        cg_cur = _nullable_bool_series(budget_df, "alfin_has_county_gov")
                        budget_df["alfin_has_county_gov"] = cg_cur.where(
                            cg_cur.notna(), budget_df["_alfin_has_cg"].astype("boolean")
                        )
                    if "alfin_unit_scope" not in budget_df.columns:
                        budget_df["alfin_unit_scope"] = budget_df["_alfin_scope"]
                    else:
                        sc_cur = budget_df["alfin_unit_scope"].astype("string")
                        budget_df["alfin_unit_scope"] = sc_cur.where(
                            sc_cur.notna(), budget_df["_alfin_scope"].astype("string")
                        )
                    budget_df = budget_df.drop(
                        columns=[
                            "_alfin_c89",
                            "_alfin_direct",
                            "_alfin_kind",
                            "_alfin_has_cg",
                            "_alfin_scope",
                        ]
                    )
    return budget_df


def _collect_vendor_checkbooks(tracker: _SourceTracker) -> pd.DataFrame:
    """Aggregate unified ``election_vendor_checkbooks`` cleanly at county grain.

    Strictly requires single-county 5-digit ``county_fips_2022`` (excluding statewide CT/NJ/DE
    rows and multi-borough NYC ``3651000``), separates cash disbursements from contract ceiling
    awards, isolates Chicago BoEC (``1714000000``) from Suburban Cook County (``1703100000``) on
    shared ``county_fips_2022 == "17031"``, and gates ``liberty_vote_rebrand_flag`` to
    ``Year >= 2025``.
    """
    vc = tracker.load_first(
        "election_vendor_checkbooks",
        ("election_vendor_checkbooks*.parquet",),
    )
    if vc is None or vc.empty or "county_fips_2022" not in vc.columns:
        return pd.DataFrame()

    w = vc.copy()
    w["county_fips_2022"] = _safe_county_col(w, ("county_fips_2022",))
    if "is_multi_county_jurisdiction" in w.columns:
        multi = _nullable_bool_series(w, "is_multi_county_jurisdiction").fillna(False)
        w = w.loc[~multi].copy()
    if "jurisdiction_fips" in w.columns:
        jf_all = w["jurisdiction_fips"].astype("string").str.strip()
        w = w.loc[jf_all != _NYC_MULTI_COUNTY_FIPS].copy()

    w["Year"] = _safe_year_col(w, ("Year", "fiscal_year"))
    w = w.dropna(subset=["Year", "county_fips_2022"]).copy()
    if w.empty:
        return pd.DataFrame()

    basis_col = _first_present_col(w, ("award_or_paid_basis", "usd_basis"))
    amt_col = _first_present_col(w, ("award_or_paid_usd", "vendor_contract_usd"))
    if basis_col is None or amt_col is None:
        return pd.DataFrame()

    jf = (
        clean_opt_str(w["jurisdiction_fips"])
        if "jurisdiction_fips" in w.columns
        else pd.Series(pd.NA, index=w.index, dtype="string")
    )
    scope = (
        clean_opt_str(w["jurisdiction_scope"]).str.lower()
        if "jurisdiction_scope" in w.columns
        else pd.Series(pd.NA, index=w.index, dtype="string")
    )
    is_chicago = (jf == _CHICAGO_BOEC_FIPS).fillna(False) | (scope == "chicago_boec").fillna(False)

    basis = clean_opt_str(w[basis_col]).str.lower()
    amt = _num_series(w, amt_col)
    is_cash = basis.isin({"cash_disbursement", "annual_cash_disbursement"}).fillna(False)
    is_ceil = (basis == "contract_ceiling_award").fillna(False)

    w["_cash_co"] = amt.where(is_cash & (~is_chicago), np.nan)
    w["_ceil_co"] = amt.where(is_ceil & (~is_chicago), np.nan)
    w["_cash_chi"] = amt.where(is_cash & is_chicago, np.nan)
    w["_vendor"] = (
        clean_opt_str(w["vendor_canonical"])
        if "vendor_canonical" in w.columns
        else pd.Series(pd.NA, index=w.index, dtype="string")
    )
    w["_rebrand"] = _nullable_bool_series(w, "rebrand_post_oct2025_flag").fillna(False) & (
        w["Year"] >= 2025
    ).fillna(False)

    return w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
        vendor_contract_usd=("_cash_co", _sum_min1),
        vendor_ceiling_award_usd=("_ceil_co", _sum_min1),
        vendor_canonical_count=("_vendor", lambda s: int(s.dropna().nunique())),
        chicago_boec_vendor_cash_usd=("_cash_chi", _sum_min1),
        liberty_vote_rebrand_flag=("_rebrand", "any"),
    )


_IRS990_STATEWIDE_AGENCY_NAME_RE = re.compile(
    r"\b(?:SECRETARY OF (?:THE )?STATE|DEPARTMENT OF STATE"
    r"|STATE BOARD OF ELECTIONS|MARYLAND BOARD OF ELECTIONS)\b",
    re.IGNORECASE,
)
_IRS990_NYC_5BOROUGH_BOE_RE = re.compile(
    r"\b(?:BOARD OF ELECTIONS IN THE CITY OF NEW YORK|NEW YORK CITY BOARD OF ELECTIONS)\b",
    re.IGNORECASE,
)


def _collect_w7c_irs990_grants(
    tracker: _SourceTracker,
    *,
    data_dir: Path | None = None,
) -> pd.DataFrame:
    """Aggregate Wave 7-C IRS 990 verified local/county government grants to ``(Year-1, Year]``.

    Re-classifies grantees via :func:`classify_irs990_government_grantee` (excluding 501(c) and
    watchdog HQ nonprofits), resolves county FIPS county-name-first via
    :func:`resolve_irs990_county_fips` against ``dim_county_2022`` (overriding fiscal-agent ZIPs
    and recovering NULL-ZIP counties), excludes statewide agencies mapped to capital counties,
    and quarantines 5-borough NYC BoE from Manhattan ``36061``.
    """
    irs = tracker.load_first(
        "irs_990_election_grants_2021_2025", ("irs_990_election_grants_*.parquet",)
    )
    if irs is None or irs.empty or "county_fips_2022" not in irs.columns:
        return pd.DataFrame()
    sub = irs.copy()
    has_name = "recipient_name" in sub.columns
    if has_name:
        rname_all = sub["recipient_name"].astype("string").str.strip().fillna("")
        irc_all = (
            sub["recipient_irc_section"].astype("string").str.strip().fillna("")
            if "recipient_irc_section" in sub.columns
            else pd.Series("", index=sub.index, dtype="string")
        )
        is_gov = [
            classify_irs990_government_grantee(n, i)
            for n, i in zip(rname_all.tolist(), irc_all.tolist(), strict=True)
        ]
        sub = sub.loc[is_gov].copy()
    elif "is_government_grantee" in sub.columns:
        sub = sub.loc[_nullable_bool_series(sub, "is_government_grantee").fillna(False)].copy()
    if sub.empty:
        return pd.DataFrame()

    county_lookup: dict[str, dict[str, str]] = {}
    vcu_lookup: dict[str, dict[str, str]] = {}
    if data_dir is not None and has_name:
        base_dir = Path(data_dir).resolve()
        dim_dir = default_dimensions_dir(base_dir)
        dim_pq = dim_dir / "dim_county_2022.parquet"
        dim22 = pd.DataFrame()
        if dim_pq.is_file():
            try:
                dim22 = pd.read_parquet(dim_pq)
            except Exception:
                dim22 = pd.DataFrame()
        if dim22.empty:
            try:
                _, dim22, _ = build_county_dimensions_and_bridge(data_dir)
            except Exception:
                dim22 = pd.DataFrame()
        if not dim22.empty:
            county_lookup = build_county_name_lookup(dim22)

        vcu_frames: list[pd.DataFrame] = []
        vcu_pq = dim_dir / "dim_vcu_jurisdiction.parquet"
        dim_vcu = pd.DataFrame()
        if vcu_pq.is_file():
            try:
                dim_vcu = pd.read_parquet(
                    vcu_pq, columns=["State_Abbr", "Jurisdiction_Name", "county_fips_2022"]
                )
            except Exception:
                dim_vcu = pd.DataFrame()
        if dim_vcu.empty:
            try:
                dim_vcu = build_dim_vcu_jurisdiction(base_dir, extra_roots=tracker.extra_roots)
            except Exception:
                dim_vcu = pd.DataFrame()
        if dim_vcu.empty:
            gb_pq = base_dir / "cleaned" / "eavs_geo_bridge.parquet"
            if gb_pq.is_file():
                try:
                    dim_vcu = _read_parquet_projected(
                        gb_pq, ("State_Abbr", "Jurisdiction_Name", "county_fips_2022")
                    )
                except Exception:
                    dim_vcu = pd.DataFrame()
        if not dim_vcu.empty and {"State_Abbr", "Jurisdiction_Name", "county_fips_2022"}.issubset(
            dim_vcu.columns
        ):
            vcu_frames.append(
                dim_vcu.loc[:, ["State_Abbr", "Jurisdiction_Name", "county_fips_2022"]]
            )
        mi_coa_hits = tracker.find_all(("mi_wa_va_election_coa_actuals*.parquet",))
        if mi_coa_hits:
            try:
                mi_raw = _read_parquet_projected(
                    mi_coa_hits[-1],
                    ("State_Abbr", "jurisdiction_name", "Jurisdiction_Name", "county_fips_2022"),
                )
                if not mi_raw.empty and "State_Abbr" in mi_raw.columns:
                    mi_sub = mi_raw.loc[normalize_state_abbr(mi_raw["State_Abbr"]) == "MI"].copy()
                    nm_c = _first_present_col(mi_sub, ("Jurisdiction_Name", "jurisdiction_name"))
                    if (
                        nm_c is not None
                        and "county_fips_2022" in mi_sub.columns
                        and not mi_sub.empty
                    ):
                        vcu_frames.append(
                            pd.DataFrame(
                                {
                                    "State_Abbr": "MI",
                                    "Jurisdiction_Name": mi_sub[nm_c],
                                    "county_fips_2022": mi_sub["county_fips_2022"],
                                }
                            )
                        )
            except Exception:
                pass
        if vcu_frames:
            vcu_all = pd.concat(vcu_frames, ignore_index=True).dropna(
                subset=["State_Abbr", "Jurisdiction_Name", "county_fips_2022"]
            )
            if not vcu_all.empty:
                vcu_lookup = build_vcu_name_lookup(vcu_all)

    cur_co = _safe_county_col(sub, ("county_fips_2022",))
    rname = (
        sub["recipient_name"].astype("string").str.strip().fillna("")
        if has_name
        else pd.Series("", index=sub.index, dtype="string")
    )
    irc = (
        sub["recipient_irc_section"].astype("string").str.strip().fillna("")
        if "recipient_irc_section" in sub.columns
        else pd.Series("", index=sub.index, dtype="string")
    )
    if has_name:
        st_s = (
            sub["recipient_state"].astype("string").fillna("")
            if "recipient_state" in sub.columns
            else pd.Series("", index=sub.index, dtype="string")
        )
        z5_s = (
            sub["recipient_zip5"].astype("string").fillna("")
            if "recipient_zip5" in sub.columns
            else pd.Series("", index=sub.index, dtype="string")
        )
        m_s = (
            sub["county_match_method"].astype("string").fillna("")
            if "county_match_method" in sub.columns
            else pd.Series("", index=sub.index, dtype="string")
        )
        resolved = [
            resolve_irs990_county_fips(
                nm or None,
                st_v or None,
                z5_v or None,
                county_lookup=county_lookup,
                vcu_lookup=vcu_lookup or None,
                existing_county_fips=None if pd.isna(c_v) else str(c_v),
                existing_match_method=m_v or None,
            )[0]
            for nm, st_v, z5_v, c_v, m_v in zip(
                rname.tolist(),
                st_s.tolist(),
                z5_s.tolist(),
                cur_co.tolist(),
                m_s.tolist(),
                strict=True,
            )
        ]
        co = _safe_county_col(pd.DataFrame({"county_fips_2022": resolved}, index=sub.index))
    else:
        co = cur_co

    is_state_gov = (irc.str.upper() == "STATE GOVERNMENT") | rname.str.contains(
        _IRS990_STATEWIDE_AGENCY_NAME_RE, na=False
    )
    is_nyc_5boro = (co == "36061").fillna(False) & rname.str.contains(
        _IRS990_NYC_5BOROUGH_BOE_RE, na=False
    )
    keep = ~(is_state_gov | is_nyc_5boro)
    sub = sub.loc[keep].copy()
    if sub.empty:
        return pd.DataFrame()

    tax_yr = _safe_year_col(sub, ("tax_year", "Year"))
    # Map every tax_year to strictly one even election cycle (Year - 1, Year]: zero double-counting.
    cycle_yr = tax_yr.where((tax_yr % 2) == 0, tax_yr + 1)
    w = pd.DataFrame(
        {
            "Year": cycle_yr,
            "county_fips_2022": co.loc[sub.index],
            "_amt": _num_series(sub, "total_grant_usd"),
        }
    ).dropna(subset=["Year", "county_fips_2022"])
    if w.empty:
        return pd.DataFrame()
    return w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
        irs990_election_grants_usd=("_amt", _sum_min1),
        irs990_election_grants_count=("_amt", "size"),
    )


def build_mart_6_governance_finance_shocks(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 6: Mohr/CTCL/HAVA/CA SCO + Ferrer/LDE/BPC/Hall/Voteview + OpenFEMA/NOAA."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    preloaded_pair = (
        (_preloaded.ts_with_bridge, list(_preloaded.ts_bridge_paths))
        if _preloaded is not None
        else None
    )
    df, valid_ts, core_paths = _build_eavs_county_spine_with_rows(
        base,
        ("turnout_tot", "regist_tot", "mail_ret", "mail_rej_tot"),
        mask_vt_shift=True,
        preloaded=preloaded_pair,
    )
    geo_20_to_22 = _county_2020_to_2022_bridge_from_ts(valid_ts)

    # 1. Mohr election finance (general + MIT opcap)
    mohr_g = tracker.load_first("mohr_general_finance", ("mohr_general_finance*.parquet",))
    if mohr_g is not None and not mohr_g.empty:
        has_b_col = "ballots_cast" in mohr_g.columns
        has_r_col = "registered_voters" in mohr_g.columns
        exp_s = _num_series(mohr_g, "total_expenditure")
        bal_s = (
            _num_series(mohr_g, "ballots_cast")
            if has_b_col
            else pd.Series(np.nan, index=mohr_g.index, dtype="float64")
        )
        reg_s = (
            _num_series(mohr_g, "registered_voters")
            if has_r_col
            else pd.Series(np.nan, index=mohr_g.index, dtype="float64")
        )
        ok_b = exp_s.notna() & bal_s.notna() & (bal_s > 0.0)
        ok_r = exp_s.notna() & reg_s.notna() & (reg_s > 0.0)
        mg = pd.DataFrame(
            {
                "Year": _safe_year_col(mohr_g),
                "county_fips_2022": _safe_county_col(mohr_g),
                "exp": exp_s,
                "exp_b": exp_s.where(ok_b, np.nan),
                "bal_m": bal_s.where(ok_b, np.nan),
                "exp_r": exp_s.where(ok_r, np.nan),
                "reg_m": reg_s.where(ok_r, np.nan),
                "cpr_fb": _num_series(mohr_g, "cost_per_registered_voter"),
                "cpb_fb": _num_series(mohr_g, "cost_per_ballot"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not mg.empty:
            mg_agg = mg.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                mohr_total_expenditure=("exp", _sum_min1),
                mohr_reporting_jurisdiction_count=("exp", "count"),
                _mohr_exp_b=("exp_b", _sum_min1),
                _mohr_bal_m=("bal_m", _sum_min1),
                _mohr_exp_r=("exp_r", _sum_min1),
                _mohr_reg_m=("reg_m", _sum_min1),
                _mohr_cpr_fb=("cpr_fb", "first"),
                _mohr_cpb_fb=("cpb_fb", "first"),
            )
            mg_agg["mohr_reporting_jurisdiction_count"] = (
                pd.to_numeric(mg_agg["mohr_reporting_jurisdiction_count"], errors="coerce")
                .where(lambda s: s > 0)
                .astype("Int64")
            )
            single_j = mg_agg["mohr_reporting_jurisdiction_count"].eq(1).fillna(False)
            if has_b_col:
                raw_cpb = safe_rate(mg_agg["_mohr_exp_b"], mg_agg["_mohr_bal_m"])
            else:
                raw_cpb = mg_agg["_mohr_cpb_fb"].where(single_j, np.nan)
            if has_r_col:
                raw_cpr = safe_rate(mg_agg["_mohr_exp_r"], mg_agg["_mohr_reg_m"])
            else:
                raw_cpr = mg_agg["_mohr_cpr_fb"].where(single_j, np.nan)
            mg_agg["mohr_cost_per_ballot"] = raw_cpb.where(
                (raw_cpb > 0.0) & (raw_cpb <= 500.0), np.nan
            )
            mg_agg["mohr_cost_per_registered_voter"] = raw_cpr.where(raw_cpr >= 0.0, np.nan)
            df = _left_merge_unique(
                df,
                mg_agg.drop(columns=["_mohr_cpr_fb", "_mohr_cpb_fb"]),
                on=("Year", "county_fips_2022"),
            )
            eavs_t = _num_series(df, "eavs_turnout_tot")
            eavs_r = _num_series(df, "eavs_regist_tot")
            bal_m_s = _num_series(df, "_mohr_bal_m")
            reg_m_s = _num_series(df, "_mohr_reg_m")
            b_cov = safe_rate(bal_m_s, eavs_t.where(eavs_t > 0.0, np.nan))
            r_cov = safe_rate(reg_m_s, eavs_r.where(eavs_r > 0.0, np.nan))
            partial_b = pd.Series(pd.NA, index=df.index, dtype="boolean")
            partial_b.loc[b_cov.notna()] = (b_cov.loc[b_cov.notna()] < 0.80).to_numpy()
            partial_r = pd.Series(pd.NA, index=df.index, dtype="boolean")
            partial_r.loc[r_cov.notna()] = (r_cov.loc[r_cov.notna()] < 0.80).to_numpy()
            is_partial = (partial_b.fillna(False) | partial_r.fillna(False)).where(
                partial_b.notna() | partial_r.notna(), pd.NA
            )
            df["mohr_is_partial_county"] = is_partial
            partial_mask = is_partial.eq(True).fillna(False)
            if partial_mask.any():
                df["mohr_cost_per_ballot"] = _num_series(df, "mohr_cost_per_ballot").mask(
                    partial_mask, np.nan
                )
                df["mohr_cost_per_registered_voter"] = _num_series(
                    df, "mohr_cost_per_registered_voter"
                ).mask(partial_mask, np.nan)
            _err_idx_m6 = _load_errata_index()
            turnout_err_mask = _row_key_mask(
                df,
                county_keys=_err_idx_m6.turnout_errata_counties,
                state_year_keys=_err_idx_m6.turnout_errata_state_years,
            )
            if turnout_err_mask.any():
                df["mohr_cost_per_ballot"] = _num_series(df, "mohr_cost_per_ballot").mask(
                    turnout_err_mask, np.nan
                )
            df = df.drop(
                columns=["_mohr_exp_b", "_mohr_bal_m", "_mohr_exp_r", "_mohr_reg_m"],
                errors="ignore",
            )

    mohr_oc = tracker.load_first("mohr_mit_opcap", ("mohr_mit_opcap_finance*.parquet",))
    if mohr_oc is not None and not mohr_oc.empty:
        mo = pd.DataFrame(
            {
                "Year": _safe_year_col(mohr_oc),
                "county_fips_2022": _safe_county_col(mohr_oc),
                "op": _num_series(mohr_oc, "operating_total"),
                "cap": _num_series(mohr_oc, "capital_total"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not mo.empty:
            mo_agg = mo.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                mohr_operating_total=("op", _sum_min1),
                mohr_capital_total=("cap", _sum_min1),
            )
            df = _left_merge_unique(df, mo_agg, on=("Year", "county_fips_2022"))
            if "mohr_total_expenditure" in df.columns:
                op_m = _num_series(df, "mohr_operating_total")
                cap_m = _num_series(df, "mohr_capital_total")
                tot_m = _num_series(df, "mohr_total_expenditure")
                tol_m = pd.Series(
                    np.maximum(1.0, 0.01 * tot_m.abs().fillna(0.0).to_numpy()),
                    index=df.index,
                    dtype="float64",
                )
                opcap_bad = (
                    (op_m.notna() | cap_m.notna())
                    & tot_m.notna()
                    & ((op_m.fillna(0.0) + cap_m.fillna(0.0) - tot_m).abs() > tol_m)
                )
                if opcap_bad.any():
                    df["mohr_operating_total"] = op_m.mask(opcap_bad, np.nan)
                    df["mohr_capital_total"] = cap_m.mask(opcap_bad, np.nan)

    # 2. CTCL 2020 grants (strictly Year == 2020; Harvard Dataverse panel repeats 2020 amounts
    #    across 1992-2020 as time-invariant covariates — NEVER broadcast onto pre-2020 cycles!)
    ctcl = tracker.load_first(
        "ctcl_grants", ("ctcl_grants_with_small_counties*.parquet", "ctcl_grants_panel*.parquet")
    )
    if ctcl is not None and not ctcl.empty:
        grant_amt = _num_series(ctcl, "grant_amount_usd")
        ct = pd.DataFrame(
            {
                "Year": _safe_year_col(ctcl),
                "county_fips_2022": _safe_county_col(ctcl),
                "ctcl_grant_amount_usd": grant_amt,
                "ctcl_grant_per_capita": _num_series(ctcl, "grant_amount_per_capita"),
                "ctcl_received_grant": (
                    _nullable_bool_series(ctcl, "received_ctcl_grant")
                    if "received_ctcl_grant" in ctcl.columns
                    else (grant_amt > 0).where(grant_amt.notna(), pd.NA).astype("boolean")
                ),
            }
        )
        ct = ct.loc[(ct["Year"] == 2020).fillna(False)].copy()
        if not ct.empty:
            df = _left_merge_unique(df, ct, on=("Year", "county_fips_2022"))

    # 3. USAspending HAVA state-year
    hava = tracker.load_first("hava_usaspending", ("hava_usaspending_state_year*.parquet",))
    if hava is not None and not hava.empty:
        hv = pd.DataFrame(
            {
                "Year": _safe_year_col(hava),
                "State_Abbr": _safe_state_col(hava),
                "hava_state_award_count": _num_series(hava, "award_count"),
                "hava_state_total_award_amount": _num_series(hava, "total_award_amount"),
                "hava_state_covid_cares_amount": _num_series(hava, "covid_cares_amount"),
            }
        )
        df = _left_merge_unique(df, hv, on=("Year", "State_Abbr"))

    # 4. CA SCO county election expenditures
    ca_sco = tracker.load_first("ca_sco", ("ca_sco_county_elections_annual*.parquet",))
    if ca_sco is not None and not ca_sco.empty:
        sc = pd.DataFrame(
            {
                "Year": _safe_year_col(ca_sco),
                "county_fips_2022": _safe_county_col(ca_sco),
                "ca_sco_total_election_expenditure": _num_series(
                    ca_sco, "total_election_expenditure"
                ),
                "ca_sco_expenditure_per_capita": _num_series(ca_sco, "expenditure_per_capita"),
            }
        )
        df = _left_merge_unique(df, sc, on=("Year", "county_fips_2022"))

    # 5. Ferrer Local Election Officials: roll odd+even 2-year inter-election windows
    #    {Y-1, Y} onto EAVS cycle Y via ((yr + 1) // 2) * 2 so odd-year policy_year transitions
    #    attach cleanly to their following federal election cycle.
    ferrer = tracker.load_first(
        "ferrer_leo", ("ferrer_elec_did*.parquet", "ferrer_did_election_analysis*.parquet")
    )
    if ferrer is not None and not ferrer.empty:
        fr_yr_raw = _safe_year_col(ferrer, ("Year", "policy_year", "clerk_election_year"))
        fr_eavs_yr = ((fr_yr_raw + 1) // 2) * 2
        fr = pd.DataFrame(
            {
                "Year": fr_eavs_yr,
                "county_fips_2022": _safe_county_col(ferrer),
                "turnover": _num_series(ferrer, "clerk_turnover"),
                "party": clean_opt_str(ferrer.get("party", pd.Series(pd.NA, index=ferrer.index))),
                "inc": _num_series(ferrer, "has_inc"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        # Ferrer et al. observation ends after 2020; never emit stale post-2020 turnover/metadata.
        fr = fr.loc[(fr["Year"] <= 2020).fillna(False)].copy()
        if not fr.empty:

            def _nullable_any_float(s: pd.Series) -> float:
                obs = pd.to_numeric(s, errors="coerce").dropna()
                if obs.empty:
                    return float("nan")
                return 1.0 if bool((obs > 0.0).any()) else 0.0

            def _nullable_any_bool(s: pd.Series) -> Any:
                obs = pd.to_numeric(s, errors="coerce").dropna()
                if obs.empty:
                    return pd.NA
                return bool((obs > 0.0).any())

            fr_agg = fr.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                ferrer_clerk_turnover=("turnover", _nullable_any_float),
                ferrer_clerk_party=("party", "first"),
                ferrer_has_incumbent=("inc", _nullable_any_bool),
            )
            df = _left_merge_unique(df, fr_agg, on=("Year", "county_fips_2022"))

    # 6. LDE competitiveness & turnover
    lde = tracker.load_first("lde_competitiveness", ("lde_competitiveness_turnover*.parquet",))
    if lde is not None and not lde.empty:
        ld = pd.DataFrame(
            {
                "Year": _safe_year_col(lde),
                "county_fips_2022": _safe_county_col(lde),
                "cc": _num_series(lde, "contest_count"),
                "cs": _num_series(lde, "contested_share"),
                "tr": _num_series(lde, "incumbent_turnover_rate"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not ld.empty:
            ld_agg = ld.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                lde_contest_count=("cc", _sum_min1),
                lde_contested_share=("cs", "mean"),
                lde_incumbent_turnover_rate=("tr", "mean"),
            )
            df = _left_merge_unique(df, ld_agg, on=("Year", "county_fips_2022"))

    # 7. BPC workforce state-year (prefer direct clean recomputation from bpc_job_descriptions
    #    excluding duplicates, $0 placeholders, and >$500k hourly-multiplier typos).
    bpc = tracker.load_first("bpc_workforce", ("bpc_workforce_state_year*.parquet",))
    bpc_jobs = tracker.load_first("bpc_job_descriptions", ("bpc_job_descriptions*.parquet",))
    bp_clean_sal: pd.DataFrame | None = None
    if bpc_jobs is not None and not bpc_jobs.empty:
        bj = pd.DataFrame(
            {
                "Year": _safe_year_col(bpc_jobs),
                "State_Abbr": _safe_state_col(bpc_jobs),
                "_sal": _num_series(bpc_jobs, "salary_mean"),
                "_dup": _bool_series(bpc_jobs, "is_duplicate_job")
                if "is_duplicate_job" in bpc_jobs.columns
                else pd.Series(False, index=bpc_jobs.index, dtype="bool"),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        bj = bj.loc[~bj["_dup"]].copy()
        if not bj.empty:
            bj["_sal_ok"] = bj["_sal"].where(
                (bj["_sal"] > 0.0) & (bj["_sal"] <= MAX_PLAUSIBLE_BPC_ANNUAL_SALARY), np.nan
            )
            bp_clean_sal = bj.groupby(["Year", "State_Abbr"], as_index=False).agg(
                _jobs_cnt=("Year", "size"),
                _clean_mean_sal=("_sal_ok", "mean"),
            )
    if bpc is not None and not bpc.empty:
        sal_s = _num_series(bpc, "mean_salary_mean")
        sal_s = sal_s.where((sal_s > 0.0) & (sal_s <= MAX_PLAUSIBLE_BPC_ANNUAL_SALARY), np.nan)
        bp = pd.DataFrame(
            {
                "Year": _safe_year_col(bpc),
                "State_Abbr": _safe_state_col(bpc),
                "bpc_state_job_posting_count": _num_series(bpc, "job_posting_count"),
                "bpc_state_mean_salary": sal_s,
            }
        )
        if bp_clean_sal is not None and not bp_clean_sal.empty:
            bp = bp.merge(
                bp_clean_sal[["Year", "State_Abbr", "_clean_mean_sal"]],
                on=["Year", "State_Abbr"],
                how="left",
            )
            bp["bpc_state_mean_salary"] = bp["_clean_mean_sal"].where(
                bp["_clean_mean_sal"].notna(), np.nan
            )
            bp = bp.drop(columns=["_clean_mean_sal"])
        bp["bpc_state_mean_salary"] = _num_series(bp, "bpc_state_mean_salary").mask(
            (_num_series(bp, "bpc_state_job_posting_count") < 3.0).fillna(False), np.nan
        )
        df = _left_merge_unique(df, bp, on=("Year", "State_Abbr"))
    elif bp_clean_sal is not None and not bp_clean_sal.empty:
        bp_fb = bp_clean_sal.rename(
            columns={
                "_jobs_cnt": "bpc_state_job_posting_count",
                "_clean_mean_sal": "bpc_state_mean_salary",
            }
        ).copy()
        bp_fb["bpc_state_mean_salary"] = _num_series(bp_fb, "bpc_state_mean_salary").mask(
            (_num_series(bp_fb, "bpc_state_job_posting_count") < 3.0).fillna(False), np.nan
        )
        df = _left_merge_unique(df, bp_fb, on=("Year", "State_Abbr"))

    # 8. Hall peer-reviewed CA Voter's Choice Act (VCA) adoption (strictly scoped to CA to
    #    match hall_vca_first_year and mart6-hall-vbm-scope-honesty; NEVER fillna(False) outside CA)
    hall = tracker.load_first(
        "hall_vbm", ("hall_ca_vbm_adoption*.parquet", "hall_vbm_panel*.parquet")
    )
    if hall is not None and not hall.empty and "vca_first_year" in hall.columns:
        hl = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(hall),
                "hall_vca_first_year": _num_series(hall, "vca_first_year"),
            }
        ).dropna(subset=["county_fips_2022"])
        if not hl.empty:
            hl_st = normalize_state_abbr(
                hl["county_fips_2022"].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
            )
            non_ca = (hl_st.notna() & (hl_st != "CA")) | hl_st.isna()
            if non_ca.any():
                logger.warning(
                    "Filtering {} non-CA rows from hall_vbm input to preserve CA VCA scope.",
                    int(non_ca.sum()),
                )
                hl = hl.loc[~non_ca].copy()
        if not hl.empty:
            df = _left_merge_unique(df, hl, on=("county_fips_2022",))
            in_hall_scope = df["State_Abbr"] == "CA"
            first_yr = _num_series(df, "hall_vca_first_year")
            adopted = pd.Series(pd.NA, index=df.index, dtype="boolean")
            adopted.loc[in_hall_scope] = (
                (
                    first_yr.loc[in_hall_scope].notna()
                    & (_num_series(df, "Year").loc[in_hall_scope] >= first_yr.loc[in_hall_scope])
                )
                .fillna(False)
                .to_numpy()
            )
            df["hall_vbm_adopted_flag"] = adopted

    # 9. Voteview state delegation ideology
    vv_del = tracker.load_first("voteview_delegation", ("voteview_state_delegation*.parquet",))
    if vv_del is not None and not vv_del.empty:
        vd = pd.DataFrame(
            {
                "Year": _safe_year_col(vv_del, ("election_year", "Year", "congress_start_year")),
                "State_Abbr": _safe_state_col(vv_del),
                "voteview_mean_nominate_dim1": _num_series(vv_del, "mean_nominate_dim1"),
                "voteview_sd_nominate_dim1": _num_series(vv_del, "sd_nominate_dim1"),
                "voteview_dem_share": _num_series(vv_del, "dem_share"),
                "voteview_rep_share": _num_series(vv_del, "rep_share"),
            }
        )
        df = _left_merge_unique(df, vd, on=("Year", "State_Abbr"))

    # 10. OpenFEMA 2004-2026 (separate tribal 000 from county DRs; bridge 2020 -> 2022 counties)
    fema = tracker.load_first(
        "openfema_disasters",
        (
            "openfema_bulk_*.parquet",
            "openfema_disasters*.parquet",
        ),
    )
    if fema is not None and not fema.empty:
        fm = fema.copy()
        fm_yr = _safe_year_col(fm, ("Year", "election_year", "year"))
        if fm_yr.isna().any() and "incident_begin_date" in fm.columns:
            inc_yr = pd.to_numeric(
                fm["incident_begin_date"].astype("string").str.slice(0, 4), errors="coerce"
            ).astype("Int64")
            fm_yr = fm_yr.where(fm_yr.notna(), inc_yr)
        if fm_yr.isna().any() and "declaration_date" in fm.columns:
            decl_yr = pd.to_numeric(
                fm["declaration_date"].astype("string").str.slice(0, 4), errors="coerce"
            ).astype("Int64")
            fm_yr = fm_yr.where(fm_yr.notna(), decl_yr)
        fm["Year"] = fm_yr
        fm["State_Abbr"] = _safe_state_col(fm)
        covered_fema_years = {int(y) for y in fm["Year"].dropna().tolist()}
        is_tribal_row = _bool_series(fm, "is_tribal_noncounty_declaration")
        has_state_tribal = _bool_series(fm, "state_has_tribal_noncounty_declaration")
        tribal_mask = is_tribal_row | has_state_tribal
        tribal_st = (
            fm.loc[tribal_mask, ["Year", "State_Abbr"]]
            .dropna()
            .drop_duplicates()
            .assign(fema_state_has_tribal_decl=True)
        )
        if not tribal_st.empty:
            df = _left_merge_unique(df, tribal_st, on=("Year", "State_Abbr"))

        fm_co = fm.loc[~is_tribal_row].copy()
        fm_co["county_fips_2020"] = _safe_county_col(
            fm_co, ("county_fips_2020", "county_fips_2022", "county_fips")
        )
        fm_co = fm_co.dropna(subset=["Year", "county_fips_2020"])
        if not fm_co.empty:
            # Canonical OpenFEMA declarations: full 2020->2022 bridge so CT PRs union distinct DRs!
            if not geo_20_to_22.empty and "disaster_number" in fm_co.columns:
                fm_br = _inner_merge_bridge(
                    geo_20_to_22,
                    fm_co[["Year", "county_fips_2020", "disaster_number"]].drop_duplicates(),
                    on=("Year", "county_fips_2020"),
                )
                if not fm_br.empty:
                    f_agg_22 = fm_br.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                        fema_disaster_count=("disaster_number", "nunique"),
                    )
                    f_agg_22["fema_has_pre_election_dr"] = f_agg_22["fema_disaster_count"] > 0
                    df = _left_merge_unique(df, f_agg_22, on=("Year", "county_fips_2022"))
            else:
                f_agg_20 = fm_co.groupby(["Year", "county_fips_2020"], as_index=False).agg(
                    fema_disaster_count=("disaster_number", "nunique")
                    if "disaster_number" in fm_co.columns
                    else ("Year", "count"),
                )
                f_agg_20["fema_has_pre_election_dr"] = f_agg_20["fema_disaster_count"] > 0
                df = _left_merge_unique(df, f_agg_20, on=("Year", "county_fips_2020"))

        # Distinguish observed zero-disaster counties in covered cycles (0 / False) from
        # unobserved cycles outside the OpenFEMA file's temporal coverage (strictly <NA>).
        if covered_fema_years and not df.empty:
            in_fema_cov = pd.to_numeric(df["Year"], errors="coerce").isin(covered_fema_years)
            if "fema_disaster_count" not in df.columns:
                df["fema_disaster_count"] = pd.Series(pd.NA, index=df.index, dtype="Int64")
            else:
                df["fema_disaster_count"] = pd.to_numeric(
                    df["fema_disaster_count"], errors="coerce"
                ).astype("Int64")
            df.loc[in_fema_cov & df["fema_disaster_count"].isna(), "fema_disaster_count"] = 0

            fema_dr = _nullable_bool_series(df, "fema_has_pre_election_dr")
            fema_dr.loc[in_fema_cov & fema_dr.isna()] = False
            df["fema_has_pre_election_dr"] = fema_dr

            fema_tr = _nullable_bool_series(df, "fema_state_has_tribal_decl")
            fema_tr.loc[in_fema_cov & fema_tr.isna()] = False
            df["fema_state_has_tribal_decl"] = fema_tr

    # 11. NOAA Storm Events 2004-2026 (bridge full 2020->2022 mapping without CT f20_vals[0] loss)
    noaa = tracker.load_first("noaa_storms", ("noaa_storm_shocks_county*.parquet",))
    if noaa is not None and not noaa.empty:
        nw = pd.DataFrame(
            {
                "Year": _safe_year_col(noaa),
                "county_fips_2020": _safe_county_col(
                    noaa, ("county_fips_2020", "county_fips_2022", "county_fips")
                ),
                "noaa_storm_event_count": _num_series(noaa, "storm_event_count"),
                "noaa_election_day_event_count": _num_series(noaa, "election_day_event_count"),
                "noaa_severe_storm_event_count": _num_series(noaa, "severe_storm_event_count"),
                "noaa_damage_property_usd": _num_series(noaa, "damage_property_usd"),
            }
        ).dropna(subset=["Year", "county_fips_2020"])
        if not nw.empty:
            nw = nw.drop_duplicates(subset=["Year", "county_fips_2020"], keep="last")
            if not geo_20_to_22.empty:
                nw_br = _inner_merge_bridge(geo_20_to_22, nw, on=("Year", "county_fips_2020"))
                if not nw_br.empty:
                    nw_agg_22 = nw_br.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                        noaa_storm_event_count=("noaa_storm_event_count", "max"),
                        noaa_election_day_event_count=("noaa_election_day_event_count", "max"),
                        noaa_severe_storm_event_count=("noaa_severe_storm_event_count", "max"),
                        noaa_damage_property_usd=("noaa_damage_property_usd", "max"),
                    )
                    df = _left_merge_unique(df, nw_agg_22, on=("Year", "county_fips_2022"))
            else:
                df = _left_merge_unique(df, nw, on=("Year", "county_fips_2020"))

    # 12. EVIC Local Election Officials (LEO) survey national jurisdiction-size-tier benchmarks
    evic = tracker.load_first("evic_leo_survey", ("evic_leo_survey*.parquet",))
    if evic is not None and not evic.empty:
        evic_tiers = _extract_evic_tier_benchmarks(evic)
        if not evic_tiers.empty:
            df["evic_jurisdiction_size_tier"] = _classify_evic_size_tier(
                _num_series(df, "eavs_regist_tot")
            )
            df = _left_merge_unique(df, evic_tiers, on=("Year", "evic_jurisdiction_size_tier"))

    # 13. ALARM 50-State Redistricting Simulation benchmarks (2020 enacted CD maps, State_Abbr)
    alarm = tracker.load_first(
        "alarm_50states_cd2020", ("alarm_50states_cd2020_sim_benchmarks*.parquet",)
    )
    if alarm is not None and not alarm.empty:
        al = pd.DataFrame(
            {
                "State_Abbr": _safe_state_col(alarm),
                "alarm_cd2020_n_districts": _num_series(alarm, "n_districts"),
                "alarm_cd2020_enacted_e_dem": _num_series(alarm, "enacted_e_dem"),
                "alarm_cd2020_sim_e_dem_mean": _num_series(alarm, "sim_e_dem_mean"),
                "alarm_cd2020_enacted_egap": _num_series(alarm, "enacted_egap"),
                "alarm_cd2020_sim_egap_mean": _num_series(alarm, "sim_egap_mean"),
                "alarm_cd2020_enacted_pbias": _num_series(alarm, "enacted_pbias"),
                "alarm_cd2020_sim_pbias_mean": _num_series(alarm, "sim_pbias_mean"),
                "alarm_cd2020_enacted_county_splits": _num_series(alarm, "enacted_county_splits"),
                "alarm_cd2020_sim_county_splits_mean": _num_series(alarm, "sim_county_splits_mean"),
            }
        )
        df = _left_merge_unique(df, al, on=("State_Abbr",))
        yr_ge_2020 = (pd.to_numeric(df["Year"], errors="coerce") >= 2020).fillna(False)
        for col in (
            "alarm_cd2020_n_districts",
            "alarm_cd2020_enacted_e_dem",
            "alarm_cd2020_sim_e_dem_mean",
            "alarm_cd2020_enacted_egap",
            "alarm_cd2020_sim_egap_mean",
            "alarm_cd2020_enacted_pbias",
            "alarm_cd2020_sim_pbias_mean",
            "alarm_cd2020_enacted_county_splits",
            "alarm_cd2020_sim_county_splits_mean",
        ):
            if col in df.columns:
                df[col] = df[col].where(yr_ge_2020, pd.NA)

    # 14. State-year campaign finance activity summaries (CO TRACER + NY Socrata, 1:1 State-Year)
    cf_frames: list[pd.DataFrame] = []
    co_cf = tracker.load_first("co_tracer_contributions", ("co_tracer_contributions_agg*.parquet",))
    if co_cf is not None and not co_cf.empty:
        co_dollars = _num_series(co_cf, "contrib_net_dollars").fillna(
            _num_series(co_cf, "contrib_gross_positive_dollars")
        )
        co_w = pd.DataFrame(
            {
                "Year": _safe_year_col(co_cf),
                "State_Abbr": _safe_state_col(co_cf).fillna("CO"),
                "txn": _num_series(co_cf, "contrib_count"),
                "dollars": co_dollars,
                "sm_cnt": _num_series(co_cf, "small_donor_count_le200"),
                "sm_dol": _num_series(co_cf, "small_donor_dollars_le200"),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not co_w.empty:
            co_agg = co_w.groupby(["Year", "State_Abbr"], as_index=False).agg(
                state_cf_txn_count=("txn", _sum_min1),
                state_cf_total_dollars=("dollars", _sum_min1),
                state_cf_small_txn_count_le200=("sm_cnt", _sum_min1),
                state_cf_small_txn_dollars_le200=("sm_dol", _sum_min1),
            )
            co_agg["state_cf_source"] = "co_tracer"
            cf_frames.append(co_agg)

    ny_cf = tracker.load_first(
        "ny_socrata_disclosures",
        ("ny_socrata_disclosures_agg*.parquet", "ny_socrata_contributions_agg*.parquet"),
    )
    if ny_cf is not None and not ny_cf.empty:
        ny_work = ny_cf.copy()
        # Keep contribution schedules (A-D) when disclosures table combines spending/loans/etc.
        if "filing_sched_abbrev" in ny_work.columns:
            sched_up = ny_work["filing_sched_abbrev"].astype("string").str.strip().str.upper()
            contrib_sched = sched_up.isin({"A", "B", "C", "D"})
            if contrib_sched.any():
                ny_work = ny_work.loc[contrib_sched].copy()
        txn_col = _first_present_col(ny_work, ("txn_count", "contrib_count"))
        dol_col = _first_present_col(ny_work, ("total_org_amt", "contrib_dollars"))
        sm_cnt_col = _first_present_col(
            ny_work, ("small_txn_count_le200", "small_donor_count_le200")
        )
        sm_dol_col = _first_present_col(
            ny_work, ("small_txn_dollars_le200", "small_donor_dollars_le200")
        )
        ny_w = pd.DataFrame(
            {
                "Year": _safe_year_col(ny_work),
                "State_Abbr": _safe_state_col(ny_work).fillna("NY"),
                "txn": _num_series(ny_work, txn_col) if txn_col else np.nan,
                "dollars": _num_series(ny_work, dol_col) if dol_col else np.nan,
                "sm_cnt": _num_series(ny_work, sm_cnt_col) if sm_cnt_col else np.nan,
                "sm_dol": _num_series(ny_work, sm_dol_col) if sm_dol_col else np.nan,
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not ny_w.empty:
            ny_agg = ny_w.groupby(["Year", "State_Abbr"], as_index=False).agg(
                state_cf_txn_count=("txn", _sum_min1),
                state_cf_total_dollars=("dollars", _sum_min1),
                state_cf_small_txn_count_le200=("sm_cnt", _sum_min1),
                state_cf_small_txn_dollars_le200=("sm_dol", _sum_min1),
            )
            ny_agg["state_cf_source"] = "ny_socrata"
            cf_frames.append(ny_agg)

    if cf_frames:
        cf_all = pd.concat(cf_frames, ignore_index=True).drop_duplicates(
            subset=["Year", "State_Abbr"], keep="first"
        )
        df = _left_merge_unique(df, cf_all, on=("Year", "State_Abbr"))

    # 15. Unified Harmonized COA Election Budgets (incl. MI/WA/VA actuals) + ALFIN Code 89 Context
    harm_budgets = _collect_harmonized_election_budgets(tracker)
    if not harm_budgets.empty:
        df = _left_merge_unique(df, harm_budgets, on=("Year", "county_fips_2022"))
        cur_share = _num_series(df, "election_share_of_county_budget")
        c89_den = _num_series(df, "alfin_code89_general_gov_usd")
        direct_den = _num_series(df, "alfin_total_direct_exp_usd")
        tier_low = (
            clean_opt_str(df["coa_authority_tier"]).str.lower()
            if "coa_authority_tier" in df.columns
            else pd.Series(pd.NA, index=df.index, dtype="string")
        )
        scope_low = (
            clean_opt_str(df["alfin_unit_scope"]).str.lower()
            if "alfin_unit_scope" in df.columns
            else pd.Series(pd.NA, index=df.index, dtype="string")
        )
        grade_low = (
            clean_opt_str(df["coa_scope_grade"]).str.lower()
            if "coa_scope_grade" in df.columns
            else pd.Series(pd.NA, index=df.index, dtype="string")
        )
        county_gov_tier_ok = tier_low.isin(_COUNTY_GOV_COMPATIBLE_AUTHORITY_TIERS).fillna(False)
        scope_mismatch = (
            (scope_low == "all_local_units_combined").fillna(False)
            & (tier_low == "county_gov_only").fillna(False)
        ) | (grade_low == "general_admin_proxy").fillna(False)
        # Require non-stub ALFIN general-government completeness (Code 89 > 0 AND direct exp > 0)
        # and matching fiscal scope before emitting or preserving election_share_of_county_budget.
        alfin_complete_ok = (c89_den > 0.0).fillna(False) & (direct_den > 0.0).fillna(False)
        share_allowed = county_gov_tier_ok & alfin_complete_ok & (~scope_mismatch)
        cur_share = cur_share.where(share_allowed, np.nan)
        raw_share = safe_rate(
            _num_series(df, "election_spend_total_usd"),
            direct_den.where(alfin_complete_ok, np.nan),
        )
        computed_share = raw_share.where((raw_share >= 0.0) & (raw_share < 1.0), np.nan)
        share_fill = cur_share.isna() & share_allowed & computed_share.notna()
        df["election_share_of_county_budget"] = cur_share.where(~share_fill, computed_share)
        alfin_has_dollars = c89_den.notna() | direct_den.notna()
        if "alfin_survey_kind" in df.columns:
            df["alfin_survey_kind"] = clean_opt_str(df["alfin_survey_kind"]).where(
                alfin_has_dollars, pd.NA
            )
        if "alfin_unit_scope" in df.columns:
            df["alfin_unit_scope"] = clean_opt_str(df["alfin_unit_scope"]).where(
                alfin_has_dollars, pd.NA
            )
        if "alfin_has_county_gov" in df.columns:
            df["alfin_has_county_gov"] = _nullable_bool_series(df, "alfin_has_county_gov").where(
                alfin_has_dollars, pd.NA
            )
        # Reconcile retained pre-Wave-5 budget_harmonizer caches that dropped signed GAAP
        # prior-year capital credit adjustments (e.g., 2016|CA|06081 op=2,522,907 + cap=-3,836
        # == tot=2,519,071), matching harmonize_mohr_mit_opcap().
        if {
            "finance_harmonized_source",
            "election_spend_operating_usd",
            "election_spend_capital_usd",
            "election_spend_total_usd",
            "mohr_operating_total",
            "mohr_capital_total",
        }.issubset(df.columns):
            src_s = df["finance_harmonized_source"].astype("string")
            op_h = _num_series(df, "election_spend_operating_usd")
            cap_h = _num_series(df, "election_spend_capital_usd")
            tot_h = _num_series(df, "election_spend_total_usd")
            op_m = _num_series(df, "mohr_operating_total")
            cap_m = _num_series(df, "mohr_capital_total")
            tol = pd.Series(
                np.maximum(1.0, 0.01 * tot_h.abs().fillna(0.0).to_numpy()),
                index=df.index,
                dtype="float64",
            )
            backfill_mask = (
                src_s.eq("mohr_mit_opcap").fillna(False)
                & op_h.isna()
                & cap_h.isna()
                & tot_h.notna()
                & op_m.notna()
                & (op_m >= 0.0)
                & cap_m.notna()
                & (((op_m + cap_m) - tot_h).abs() <= tol)
            )
            if backfill_mask.any():
                df["election_spend_operating_usd"] = op_h.mask(backfill_mask, op_m)
                df["election_spend_capital_usd"] = cap_h.mask(backfill_mask, cap_m)

    raw_spend_pr = safe_rate(
        _num_series(df, "election_spend_total_usd"), _num_series(df, "eavs_regist_tot")
    )
    if "is_headline_comparable" in df.columns:
        spend_tot = _num_series(df, "election_spend_total_usd")
        implausibly_low = (spend_tot < 500.0).fillna(False) | (raw_spend_pr < 0.25).fillna(False)
        if implausibly_low.any():
            hl_col = _nullable_bool_series(df, "is_headline_comparable")
            df["is_headline_comparable"] = hl_col.mask(implausibly_low, False)
        not_headline = ~_nullable_bool_series(df, "is_headline_comparable").fillna(False)
    else:
        not_headline = pd.Series(False, index=df.index, dtype="bool")
    # Mask per-voter spend when budget is non-comparable (e.g., general_admin_proxy) or when
    # dropped multi-county cities (>5% voter share, e.g. WI Milwaukee/Ashland) distort the
    # county EAVS registered-voter denominator relative to county-wide spend.
    dropped_gt_5pct = (_num_series(df, "dropped_muni_voter_share") > 0.05).fillna(False)
    df["election_spend_per_reg_voter_usd"] = raw_spend_pr.mask(
        not_headline | dropped_gt_5pct, np.nan
    )

    # 16. Unified Election Vendor Checkbooks (15 portals: cash vs ceiling vs Chicago BoEC)
    vendor_df = _collect_vendor_checkbooks(tracker)
    if not vendor_df.empty:
        df = _left_merge_unique(df, vendor_df, on=("Year", "county_fips_2022"))

    # 17. IRS 990 Election Grants (mapped cleanly to even election cycles (Year-1, Year])
    irs990_df = _collect_w7c_irs990_grants(tracker, data_dir=base)
    if not irs990_df.empty:
        df = _left_merge_unique(df, irs990_df, on=("Year", "county_fips_2022"))

    # 18. USDA ERS RUCC 2023 county rurality covariate (2020+, CT dual-vintage)
    df = _attach_usda_ers_covariates(df, tracker, include_uic=False)

    return _finalize_mart(
        df,
        spec_key="mart_6_governance_finance_shocks",
        schema=MART_6_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 7: Equity, Disability, Tribal & Voting Litigation
# ---------------------------------------------------------------------------


def _collect_svra_race_anchors(tracker: _SourceTracker) -> pd.DataFrame:
    """Aggregate self-reported race anchors (AL/FL/LA/NC/SC/WA) to ``(Year, county_fips_2022)``."""
    frames: list[pd.DataFrame] = []

    def _norm_snap_token(val: object) -> str:
        if val is None or pd.isna(val):
            return ""
        text = str(val).strip()
        if text.endswith(".0") and text[:-2].isdigit():
            text = text[:-2]
        return re.sub(r"\d+", lambda m: m.group(0).zfill(10), text)

    def _keep_latest_snapshot(
        df: pd.DataFrame,
        snapshot_cols: Sequence[str],
    ) -> pd.DataFrame:
        present = [c for c in snapshot_cols if c in df.columns]
        if not present or df.empty:
            return df
        work = df.copy()
        work["_yr"] = _safe_year_col(work)
        work["_co"] = _safe_county_col(work)
        snap = pd.Series(
            [_norm_snap_token(v) for v in work[present[0]].tolist()],
            index=work.index,
            dtype="string",
        )
        for c in present[1:]:
            part = pd.Series(
                [_norm_snap_token(v) for v in work[c].tolist()],
                index=work.index,
                dtype="string",
            )
            snap = snap + "|" + part
        work["_snap"] = snap
        max_snap = work.groupby(["_yr", "_co"])["_snap"].transform("max")
        return work.loc[work["_snap"] == max_snap].drop(
            columns=["_yr", "_co", "_snap"], errors="ignore"
        )

    def _from_long_race(
        df: pd.DataFrame | None,
        *,
        source: str,
        race_col: str,
        count_col: str,
        snapshot_cols: Sequence[str] = (),
    ) -> None:
        if df is None or df.empty or race_col not in df.columns or count_col not in df.columns:
            return
        sub = _keep_latest_snapshot(df, snapshot_cols) if snapshot_cols else df
        race_norm = (
            sub[race_col]
            .astype("string")
            .str.lower()
            .str.strip()
            .str.replace(r"\s+", " ", regex=True)
        )
        # Exclude summary/total rows so denominator is never double-counted!
        is_summary = race_norm.isin(_RACE_SUMMARY_TOKENS) | race_norm.str.match(
            r"^(?:grand\s+)?total\b|^all\b", na=False
        )
        sub = sub.loc[~is_summary].copy()
        if sub.empty:
            return
        w = pd.DataFrame(
            {
                "Year": _safe_year_col(sub),
                "county_fips_2022": _safe_county_col(sub),
                "race": race_norm.loc[sub.index],
                "cnt": _num_series(sub, count_col).fillna(0.0),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        w = w.loc[w["cnt"] >= 0.0]
        if w.empty:
            return
        w["_b"] = np.where(w["race"].str.contains("black|african", na=False), w["cnt"], 0.0)
        w["_h"] = np.where(w["race"].str.contains("hisp|latin", na=False), w["cnt"], 0.0)
        w["_w"] = np.where(w["race"].str.contains("white|cauc", na=False), w["cnt"], 0.0)
        w["_a"] = np.where(w["race"].str.contains("asian", na=False), w["cnt"], 0.0)
        agg = w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
            tot=("cnt", "sum"),
            b=("_b", "sum"),
            h=("_h", "sum"),
            w=("_w", "sum"),
            a=("_a", "sum"),
        )
        agg = agg.loc[agg["tot"] > 0.0]
        if agg.empty:
            return
        frames.append(
            pd.DataFrame(
                {
                    "Year": agg["Year"],
                    "county_fips_2022": agg["county_fips_2022"],
                    "svra_black_share": safe_rate(agg["b"], agg["tot"]),
                    "svra_hispanic_share": safe_rate(agg["h"], agg["tot"]),
                    "svra_white_share": safe_rate(agg["w"], agg["tot"]),
                    "svra_asian_share": safe_rate(agg["a"], agg["tot"]),
                    "svra_source": source,
                }
            )
        )

    # AL PDF turnout by race: strictly filter to participation_by_race with non-null race counts
    # so county_ballots_cast rows never shadow al_vr_race_monthly with NULLs!
    al_pdf = tracker.load_first("al_race_turnout_pdf", ("al_race_turnout_county*.parquet",))
    if al_pdf is not None and not al_pdf.empty:
        al_p = _filter_general_election(al_pdf)
        if "report_type" in al_p.columns:
            rt = al_p["report_type"].astype("string").str.strip().str.lower()
            al_p = al_p.loc[rt == "participation_by_race"].copy()
        race_cols_present = [
            c
            for c in (
                "race_black",
                "race_hispanic",
                "race_white",
                "race_asian",
                "race_american_indian",
                "race_federal_only",
                "race_korean",
                "race_other",
                "race_not_identified",
            )
            if c in al_p.columns
        ]
        if not al_p.empty and race_cols_present:
            has_any_race = al_p[race_cols_present].notna().any(axis=1)
            al_p = al_p.loc[has_any_race].copy()
        if not al_p.empty and race_cols_present:
            race_sum = sum(
                (_num_series(al_p, c).fillna(0.0) for c in race_cols_present),
                pd.Series(0.0, index=al_p.index, dtype="float64"),
            )
            tot_raw = _num_series(al_p, "total_ballots_cast").fillna(
                _num_series(al_p, "registered_voters")
            )
            tot = tot_raw.where(tot_raw.notna() & (tot_raw >= race_sum), race_sum)
            w = pd.DataFrame(
                {
                    "Year": _safe_year_col(al_p),
                    "county_fips_2022": _safe_county_col(al_p),
                    "svra_black_share": safe_rate(_num_series(al_p, "race_black"), tot),
                    "svra_hispanic_share": safe_rate(_num_series(al_p, "race_hispanic"), tot),
                    "svra_white_share": safe_rate(_num_series(al_p, "race_white"), tot),
                    "svra_asian_share": safe_rate(_num_series(al_p, "race_asian"), tot),
                    "svra_source": "al_race_pdf",
                }
            ).dropna(subset=["Year", "county_fips_2022"])
            if not w.empty:
                frames.append(w.drop_duplicates(subset=["Year", "county_fips_2022"], keep="last"))

    # AL monthly VR: select registration_status == "total" when available (else exclude "total") +
    # latest monthly snapshot so active + inactive + total are never double-counted!
    al_vr = tracker.load_first("al_vr_race", ("al_vr_race_monthly*.parquet",))
    if al_vr is not None and not al_vr.empty:
        al_v = al_vr.copy()
        if "registration_status" in al_v.columns:
            st_low = al_v["registration_status"].astype("string").str.strip().str.lower()
            if (st_low == "total").any():
                al_v = al_v.loc[st_low == "total"].copy()
            else:
                al_v = al_v.loc[st_low.isin(["active", "inactive"])].copy()
        _from_long_race(
            al_v,
            source="al_vr_race",
            race_col="race_group",
            count_col="voter_count",
            snapshot_cols=("report_month", "sheet_name"),
        )

    fl_bc = tracker.load_first("fl_bookclosing_race", ("fl_bookclosing_race_party*.parquet",))
    if fl_bc is not None and not fl_bc.empty:
        fl_bc = _filter_general_election(fl_bc)
    _from_long_race(
        fl_bc,
        source="fl_bookclosing",
        race_col="race_group",
        count_col="registered_voters",
        snapshot_cols=("election_label",),
    )

    la_vr = tracker.load_first("la_vr_race", ("la_vr_race_party*.parquet",))
    _from_long_race(
        la_vr,
        source="la_vr_race",
        race_col="race_group",
        count_col="voter_count",
        snapshot_cols=("snapshot_date",),
    )

    # NC statewide voter roll snapshot ONLY onto its exact snapshot Year (zero look-ahead onto
    # prior cycles; uses ethnic_code=='HL' for Hispanic and race_code on A/I registered voters).
    nc_roll = tracker.load_first("nc_voter_roll_race", ("nc_voter_roll_county_demo_agg*.parquet",))
    if nc_roll is not None and not nc_roll.empty:
        nc_r = nc_roll.copy()
        snap_yr = _safe_year_col(nc_r, ("Year", "snapshot_date"))
        if snap_yr.isna().all() and "nc_voter_roll_race" in tracker.attached:
            sidecar = Path(f"{tracker.attached['nc_voter_roll_race']}.sha256.json")
            if sidecar.is_file():
                try:
                    sc_meta = json.loads(sidecar.read_text(encoding="utf-8"))
                    raw_lm = sc_meta.get("extra_meta", {}).get("raw_last_modified")
                    if raw_lm:
                        snap_yr = pd.Series(
                            parsedate_to_datetime(str(raw_lm)).year,
                            index=nc_r.index,
                            dtype="Int64",
                        )
                except (OSError, ValueError, TypeError):
                    pass
        if snap_yr.notna().any():
            if "status_cd" in nc_r.columns:
                st_cd = nc_r["status_cd"].astype("string").str.strip().str.upper()
                nc_r = nc_r.loc[st_cd.isin({"A", "I"})].copy()
                snap_yr = snap_yr.loc[nc_r.index]
            if not nc_r.empty:
                rc = (
                    nc_r["race_code"].astype("string").str.strip().str.upper().fillna("")
                    if "race_code" in nc_r.columns
                    else pd.Series("", index=nc_r.index, dtype="string")
                )
                ec = (
                    nc_r["ethnic_code"].astype("string").str.strip().str.upper().fillna("")
                    if "ethnic_code" in nc_r.columns
                    else pd.Series("", index=nc_r.index, dtype="string")
                )
                vc = _num_series(nc_r, "voter_count").fillna(0.0)
                nc_w = pd.DataFrame(
                    {
                        "Year": snap_yr,
                        "county_fips_2022": _safe_county_col(nc_r),
                        "tot": vc,
                        "_b": np.where(rc == "B", vc, 0.0),
                        "_h": np.where(ec == "HL", vc, 0.0),
                        "_w": np.where(rc == "W", vc, 0.0),
                        "_a": np.where(rc == "A", vc, 0.0),
                    }
                ).dropna(subset=["Year", "county_fips_2022"])
                if not nc_w.empty:
                    nc_agg = nc_w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                        tot=("tot", "sum"),
                        b=("_b", "sum"),
                        h=("_h", "sum"),
                        w=("_w", "sum"),
                        a=("_a", "sum"),
                    )
                    nc_agg = nc_agg.loc[nc_agg["tot"] > 0.0]
                    if not nc_agg.empty:
                        frames.append(
                            pd.DataFrame(
                                {
                                    "Year": nc_agg["Year"],
                                    "county_fips_2022": nc_agg["county_fips_2022"],
                                    "svra_black_share": safe_rate(nc_agg["b"], nc_agg["tot"]),
                                    "svra_hispanic_share": safe_rate(nc_agg["h"], nc_agg["tot"]),
                                    "svra_white_share": safe_rate(nc_agg["w"], nc_agg["tot"]),
                                    "svra_asian_share": safe_rate(nc_agg["a"], nc_agg["tot"]),
                                    "svra_source": "nc_voter_roll",
                                }
                            )
                        )

    sc_vr = tracker.load_first("sc_vr_race", ("sc_vr_race_demographics*.parquet",))
    _from_long_race(
        sc_vr,
        source="sc_vr_race",
        race_col="race_group",
        count_col="registered_voters",
        snapshot_cols=("snapshot_date",),
    )

    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True).drop_duplicates(
        subset=["Year", "county_fips_2022"], keep="first"
    )


def build_mart_7_equity_disability_tribal_litigation(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 7: SVRA race anchors + SVI + Disability + Tribal + PDB + BLS + VRA + CL + TX."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    m7_cols = ("turnout_tot", "regist_tot", "regist_actv", "mail_rej_tot", "prov_rej", "remov_tot")
    m7_extra = ("Jurisdiction_Name", "canonical_geo_id", "geo_resolution")
    if _preloaded is not None:
        ts_m7_all, ts_m7_paths = _preloaded.ts_with_bridge, list(_preloaded.ts_bridge_paths)
    else:
        ts_m7_all, ts_m7_paths = _load_eavs_timeseries_with_bridge(
            base, columns=(*m7_cols, *m7_extra)
        )
    df, valid_ts, core_paths = _build_eavs_county_spine_with_rows(
        base,
        m7_cols,
        extra_cols=m7_extra,
        mask_vt_shift=True,
        preloaded=(ts_m7_all, ts_m7_paths),
    )

    df["is_self_reported_race_state"] = df["State_Abbr"].isin(SELF_REPORTED_RACE_STATES)

    # 1. Self-reported race / SVRA anchors (AL/FL/LA/NC/SC statutory; WA modeled UWED excluded)
    svra = _collect_svra_race_anchors(tracker)
    if not svra.empty:
        df = _left_merge_unique(df, svra, on=("Year", "county_fips_2022"))
    # Kuriwaki & McCartan (2026) ecological fallacy guard reflects ACTUAL attached SVRA presence
    # (True whenever svra_black_share is absent, including Tier-A builds & uncovered cycles).
    has_svra_anchor = (
        _num_series(df, "svra_black_share").notna()
        if "svra_black_share" in df.columns
        else pd.Series(False, index=df.index, dtype="bool")
    )
    df["ecological_fallacy_guard_flag"] = (~has_svra_anchor).astype("bool")

    # 2. CDC SVI 2022 county
    svi = tracker.load_first("cdc_svi", ("cdc_svi_*county*.parquet",))
    if svi is not None and not svi.empty:
        sv = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(svi),
                "svi_rpl_themes": _num_series(svi, "rpl_themes"),
                "svi_rpl_theme1_ses": _num_series(svi, "rpl_theme1"),
                "svi_rpl_theme3_minority": _num_series(svi, "rpl_theme3"),
                "svi_ep_disabl": _num_series(svi, "ep_disabl"),
                "svi_ep_limeng": _num_series(svi, "ep_limeng"),
                "svi_ep_noint": _num_series(svi, "ep_noint"),
                "svi_vintage_year": _safe_year_col(svi, ("svi_year", "Year")),
            }
        )
        df = _left_merge_unique(df, sv, on=("county_fips_2022",))

    # 3. ACS B18101 disability county
    b18 = tracker.load_first("acs_b18101", ("acs_b18101_county*.parquet",))
    if b18 is not None and not b18.empty:
        b_sub = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(b18),
                "acs_b18101_adult_disability_rate": _num_series(b18, "adult_disability_rate"),
                "acs_b18101_senior_65plus_disability_rate": _num_series(
                    b18, "senior_65plus_disability_rate"
                ),
            }
        )
        df = _left_merge_unique(df, b_sub, on=("county_fips_2022",))

    # 4. ACS S1810 disability county (Tier B)
    s18 = tracker.load_first("census_s1810", ("census_s1810_county*.parquet",))
    if s18 is not None and not s18.empty:
        s_sub = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(s18),
                "acs_s1810_adult_disability_share": _num_series(
                    s18, "adult_18plus_disability_share"
                ),
                "acs_s1810_ambulatory_18plus_share": _num_series(
                    s18, "ambulatory_difficulty_18plus_share"
                ),
                "acs_s1810_vision_18plus_share": _num_series(s18, "vision_difficulty_18plus_share"),
            }
        )
        df = _left_merge_unique(df, s_sub, on=("county_fips_2022",))

    # 5. ACS Mobility, Broadband & LEP (Tier B)
    mob = tracker.load_first("census_mobility_bb", ("census_mobility_bb_lep_county*.parquet",))
    if mob is not None and not mob.empty:
        m_sub = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(mob),
                "acs_mobility_rate_1yr": _num_series(mob, "mobility_rate_1yr"),
                "acs_broadband_any_share": _num_series(mob, "broadband_any_share"),
                "acs_no_internet_share": _num_series(mob, "no_internet_share"),
                "acs_adult_18plus_lep_share": _num_series(mob, "adult_18plus_lep_share"),
            }
        )
        df = _left_merge_unique(df, m_sub, on=("county_fips_2022",))

    # 6. Hur-Achen Raked CPS Disability (state-year, Tier B; nullable flag stays NA when unmatched)
    cps = tracker.load_first("cps_disability_state", ("cps_voting_disability_state*.parquet",))
    if cps is not None and not cps.empty:
        raked_turn = _num_series(cps, "raked_turnout_rate")
        raked_dis = _num_series(cps, "raked_disability_turnout_rate")
        c_sub = pd.DataFrame(
            {
                "Year": _safe_year_col(cps),
                "State_Abbr": _safe_state_col(cps),
                "cps_raked_turnout_rate": raked_turn,
                "cps_raked_disability_turnout_rate": raked_dis,
                "cps_raked_nondisability_turnout_rate": _num_series(
                    cps, "raked_nondisability_turnout_rate"
                ),
                "cps_raked_disability_turnout_gap": _num_series(
                    cps, "raked_disability_turnout_gap"
                ),
                "cps_hur_achen_raked_flag": (raked_turn.notna() | raked_dis.notna()).astype(
                    "boolean"
                ),
            }
        )
        df = _left_merge_unique(df, c_sub, on=("Year", "State_Abbr"), indicator="_cps_match")
        cps_matched = df.pop("_cps_match").eq("both") if "_cps_match" in df.columns else False
        cps_flag = _nullable_bool_series(df, "cps_hur_achen_raked_flag")
        df["cps_hur_achen_raked_flag"] = cps_flag.where(cps_matched, pd.NA)
    else:
        df["cps_hur_achen_raked_flag"] = pd.Series(pd.NA, index=df.index, dtype="boolean")

    # 7. Tribal AIANNH & CVAP county (preserve nullable has_aiannh_overlap; never coerce CT 09180!)
    tribal = tracker.load_first("tribal_aiannh", ("tribal_aiannh_county*.parquet",))
    if tribal is not None and not tribal.empty:
        land_share_s = _num_series(tribal, "aiannh_land_area_share")
        fallback_overlap = pd.Series(pd.NA, index=tribal.index, dtype="boolean")
        fallback_overlap.loc[land_share_s.notna()] = (
            land_share_s.loc[land_share_s.notna()] > 0
        ).to_numpy()
        tr = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(tribal),
                "has_aiannh_overlap": (
                    _nullable_bool_series(tribal, "has_aiannh_overlap")
                    if "has_aiannh_overlap" in tribal.columns
                    else fallback_overlap
                ),
                "aiannh_land_area_share": land_share_s,
                "aian_cvap_share": _num_series(tribal, "aian_cvap_share"),
                "aiannh_tract_cvap_share": _num_series(tribal, "aiannh_tract_cvap_share"),
                "tribal_total_cvap_est": _num_series(tribal, "total_cvap_est"),
            }
        )
        if "race_schema_vintage" in tribal.columns:
            tr["race_schema_vintage"] = clean_opt_str(tribal["race_schema_vintage"])
        df = _left_merge_unique(df, tr, on=("county_fips_2022",))

    # 8. Census Planning Database (PDB 2026)
    pdb = tracker.load_first("pdb_county", ("pdb_*county*.parquet",))
    if pdb is not None and not pdb.empty:
        pb = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(pdb),
                "pdb_low_response_score_pop_wtd": _num_series(pdb, "low_response_score_pop_wtd"),
                "pdb_self_response_rate_cen_2020": _num_series(pdb, "self_response_rate_cen_2020"),
                "pdb_pct_rural_pop_cen_2020": _num_series(pdb, "pct_rural_pop_cen_2020"),
                "pdb_med_hhd_inc": _num_series(pdb, "med_hhd_inc_acs_20_24"),
            }
        )
        df = _left_merge_unique(df, pb, on=("county_fips_2022",))

    # 9. BLS LAUS county unemployment (prefer annual average M13, else October M10, else mean)
    bls = tracker.load_first("bls_laus", ("bls_laus_county*.parquet",))
    if bls is not None and not bls.empty:
        bw = pd.DataFrame(
            {
                "Year": _safe_year_col(bls),
                "county_fips_2022": _safe_county_col(bls),
                "period": bls.get("period", pd.Series("", index=bls.index))
                .astype("string")
                .str.upper(),
                "ur": _num_series(bls, "unemployment_rate"),
                "lf": _num_series(bls, "labor_force_count"),
            }
        ).dropna(subset=["Year", "county_fips_2022"])
        if not bw.empty:
            # Priority rank: M13 (annual avg) > M10 (Oct pre-election) > other
            bw["_prio"] = np.where(bw["period"] == "M13", 0, np.where(bw["period"] == "M10", 1, 2))
            bw = bw.sort_values(["Year", "county_fips_2022", "_prio"], kind="mergesort")
            b_agg = bw.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                bls_unemployment_rate=("ur", "first"),
                bls_labor_force_count=("lf", "first"),
            )
            df = _left_merge_unique(df, b_agg, on=("Year", "county_fips_2022"))

    # 10. UMich VRA Section 2 litigation (state-year)
    vra = tracker.load_first("umich_vra", ("umich_vra_state_year*.parquet",))
    if vra is not None and not vra.empty:
        vr = pd.DataFrame(
            {
                "Year": _safe_year_col(vra),
                "State_Abbr": _safe_state_col(vra),
                "state_vra_case_count": _num_series(vra, "vra_case_count"),
                "state_vra_plaintiff_success_count": _num_series(
                    vra, "vra_plaintiff_success_count"
                ),
                "state_vra_violation_found_count": _num_series(vra, "vra_violation_found_count"),
            }
        )
        df = _left_merge_unique(df, vr, on=("Year", "State_Abbr"))

    # 11. CourtListener v4 election-law opinions (state-year)
    cl = tracker.load_first(
        "courtlistener",
        (
            "courtlistener_state_year*.parquet",
            "courtlistener_court_state_year*.parquet",
            "courtlistener_opinions*.parquet",
        ),
    )
    if cl is not None and not cl.empty:
        cw = pd.DataFrame(
            {
                "Year": _safe_year_col(cl),
                "State_Abbr": _safe_state_col(cl),
                "op": (
                    _num_series(cl, "opinion_count")
                    if "opinion_count" in cl.columns
                    else pd.Series(1.0, index=cl.index)
                ),
                "pub": (
                    _num_series(cl, "published_opinion_count")
                    if "published_opinion_count" in cl.columns
                    else pd.Series(0.0, index=cl.index)
                ),
            }
        ).dropna(subset=["Year", "State_Abbr"])
        if not cw.empty:
            c_agg = cw.groupby(["Year", "State_Abbr"], as_index=False).agg(
                state_courtlistener_opinion_count=("op", "sum"),
                state_courtlistener_published_opinion_count=("pub", "sum"),
            )
            df = _left_merge_unique(df, c_agg, on=("Year", "State_Abbr"))

    # 12. TX Spanish Surname Voter Registration (SSVR) county (prefer General election rows)
    tx = tracker.load_concat("tx_ssvr_county", ("tx_ssvr_county*.parquet",))
    if tx is not None and not tx.empty:
        tx_gen = _filter_general_election(tx)
        tw = pd.DataFrame(
            {
                "Year": _safe_year_col(tx_gen),
                "county_fips_2022": _safe_county_col(tx_gen),
                "tx_ssvr_share": _num_series(tx_gen, "ssvr_share"),
                "tx_ss_turnout_share": _num_series(tx_gen, "ss_turnout_share_weighted").fillna(
                    _num_series(tx_gen, "ss_turnout_share")
                ),
            }
        )
        df = _left_merge_unique(df, tw, on=("Year", "county_fips_2022"))

    # 13. Urban Institute Education Data county CCD + SAIPE summary
    urb = tracker.load_first("urban_education_county", ("urban_education_county_summary*.parquet",))
    if urb is not None and not urb.empty:
        uw = pd.DataFrame(
            {
                "county_fips_2022": _safe_county_col(urb),
                "urban_ed_n_leas": _num_series(urb, "n_leas"),
                "urban_ed_number_of_schools": _num_series(urb, "number_of_schools"),
                "urban_ed_ccd_total_enrollment": _num_series(urb, "ccd_total_enrollment"),
                "urban_ed_saipe_child_poverty_rate": _num_series(urb, "saipe_child_poverty_rate"),
                "urban_ed_locale_rural_share": _num_series(urb, "enr_locale_rural_share"),
                "urban_ed_locale_city_share": _num_series(urb, "enr_locale_city_share"),
                "urban_ed_data_year": _safe_year_col(urb, ("year", "Year")),
            }
        )
        df = _left_merge_unique(df, uw, on=("county_fips_2022",))

    # 14. Sentencing Project Locked Out state-level Black & Latino disenfranchisement context
    sp_m7 = tracker.load_first(
        "sentencing_project_locked_out", ("sentencing_project_locked_out*.parquet",)
    )
    if sp_m7 is not None and not sp_m7.empty:
        sp_piv = _pivot_sentencing_project(sp_m7)
        if not sp_piv.empty:
            sp_eq = pd.DataFrame(
                {
                    "Year": sp_piv["Year"],
                    "State_Abbr": sp_piv["State_Abbr"],
                    "state_felony_disenfranchised_black": sp_piv["felony_disenfranchised_black"],
                    "state_felony_disenfranchised_black_pct_vep": sp_piv[
                        "felony_disenfranchised_black_pct_vep"
                    ],
                    "state_felony_disenfranchised_latino": sp_piv["felony_disenfranchised_latino"],
                    "state_felony_disenfranchised_latino_pct_vep": sp_piv[
                        "felony_disenfranchised_latino_pct_vep"
                    ],
                }
            )
            df = _left_merge_unique(df, sp_eq, on=("Year", "State_Abbr"))

    # Gate modern 2020+ cross-sectional equity snapshots (SVI 2022, ACS B18101/S1810/Mobility/
    # Broadband/LEP, Tribal AIANNH 2020+, PDB 2020/2026, Urban Education CCD/SAIPE) strictly to
    # Year >= 2020 so 2004-2018 historical cycles never carry 2022-2026 look-ahead values.
    if not df.empty:
        yr_num_m7 = pd.to_numeric(df["Year"], errors="coerce")
        yr_ge_2020 = (yr_num_m7 >= 2020).fillna(False)
        for col in (
            "svi_rpl_themes",
            "svi_rpl_theme1_ses",
            "svi_rpl_theme3_minority",
            "svi_ep_disabl",
            "svi_ep_limeng",
            "svi_ep_noint",
            "svi_vintage_year",
            "acs_b18101_adult_disability_rate",
            "acs_b18101_senior_65plus_disability_rate",
            "acs_s1810_adult_disability_share",
            "acs_s1810_ambulatory_18plus_share",
            "acs_s1810_vision_18plus_share",
            "acs_mobility_rate_1yr",
            "acs_broadband_any_share",
            "acs_no_internet_share",
            "acs_adult_18plus_lep_share",
            "has_aiannh_overlap",
            "aiannh_land_area_share",
            "pdb_low_response_score_pop_wtd",
            "pdb_self_response_rate_cen_2020",
            "pdb_pct_rural_pop_cen_2020",
            "pdb_med_hhd_inc",
            "urban_ed_n_leas",
            "urban_ed_number_of_schools",
            "urban_ed_ccd_total_enrollment",
            "urban_ed_saipe_child_poverty_rate",
            "urban_ed_locale_rural_share",
            "urban_ed_locale_city_share",
            "urban_ed_data_year",
        ):
            if col in df.columns:
                df[col] = df[col].where(yr_ge_2020, pd.NA)
        # Tribal CVAP Special Tabulation covers 2020-2024; gate strictly to Year >= 2022 (matching
        # county_cvap_5yr_est) so Year=2020 has zero 4-year look-ahead.
        yr_ge_2022 = (yr_num_m7 >= 2022).fillna(False)
        for col in (
            "aian_cvap_share",
            "aiannh_tract_cvap_share",
            "tribal_total_cvap_est",
        ):
            if col in df.columns:
                df[col] = df[col].where(yr_ge_2022, pd.NA)

    # 15. VRA Section 203 language coverage & ACS 5-year county CVAP (Tier-A census_context)
    geo_bridge_ctx = (
        _preloaded.geo_bridge
        if (_preloaded is not None and _preloaded.geo_bridge is not None)
        else _load_geo_bridge_for_context(base)
    )
    df = _attach_vra_sec203_to_mart_7(
        df, valid_ts, tracker, geo_bridge=geo_bridge_ctx, ts_all=ts_m7_all, data_dir=base
    )
    df = _attach_county_cvap_to_mart_7(
        df,
        valid_ts,
        base,
        tracker,
        geo_bridge=geo_bridge_ctx,
        core_paths=core_paths,
        preloaded=_preloaded,
    )

    # Propagate OMB SPD 15 race_schema_vintage cleanly for every county-year row
    if not df.empty:
        default_vintage = pd.Series(
            [
                race_schema_vintage_for_acs_year(int(yr)) if pd.notna(yr) else pd.NA
                for yr in df["Year"].tolist()
            ],
            index=df.index,
            dtype="string",
        )
        if "race_schema_vintage" in df.columns:
            df["race_schema_vintage"] = (
                df["race_schema_vintage"].astype("string").fillna(default_vintage)
            )
        else:
            df["race_schema_vintage"] = default_vintage

    return _finalize_mart(
        df,
        spec_key="mart_7_equity_disability_tribal_litigation",
        schema=MART_7_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
    )


# ---------------------------------------------------------------------------
# Mart 8: Congressional District Manski Rollups & Open CVR Forensics
# ---------------------------------------------------------------------------


_COUNTY_NAME_SUFFIX_RE = re.compile(
    r"\s+(?:COUNTY|PARISH|BOROUGH|CENSUS AREA|MUNICIPALITY|CITY AND BOROUGH|PLANNING REGION)$",
    re.IGNORECASE,
)


def _normalize_county_name_token(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).upper().strip()
    if not text or text == "STATEWIDE":
        return None
    text = re.sub(r"\s*\(PART\)\s*$", "", text)
    text = _COUNTY_NAME_SUFFIX_RE.sub("", text)
    text = re.sub(r"[^A-Z0-9]+", " ", text).strip()
    return text or None


def _build_county_name_lookup(
    crosswalk_frames: Sequence[tuple[pd.DataFrame, str]],
) -> dict[tuple[str, str], str]:
    """Build unambiguous ``(State_Abbr, norm_county_name) -> county_fips`` crosswalk lookup."""
    pairs: list[tuple[str, str, str]] = []
    for cw_df, co_col in crosswalk_frames:
        if cw_df is None or cw_df.empty:
            continue
        if not {"State_Abbr", "county_name", co_col}.issubset(cw_df.columns):
            continue
        sub = cw_df.loc[:, ["State_Abbr", "county_name", co_col]].dropna().drop_duplicates()
        for st_val, co_name, fips_val in zip(
            _safe_state_col(sub).tolist(),
            sub["county_name"].tolist(),
            _safe_county_col(sub, (co_col,)).tolist(),
            strict=True,
        ):
            if pd.isna(st_val) or pd.isna(fips_val):
                continue
            # Never bridge historical county names onto CT 2022+ Planning Regions.
            if str(st_val) == "CT" and str(fips_val).startswith("091"):
                continue
            tok = _normalize_county_name_token(co_name)
            if tok:
                pairs.append((str(st_val), tok, str(fips_val)))
    if not pairs:
        return {}
    by_key: dict[tuple[str, str], set[str]] = {}
    for st_val, tok, fips_val in pairs:
        by_key.setdefault((st_val, tok), set()).add(fips_val)
    return {k: next(iter(v)) for k, v in by_key.items() if len(v) == 1}


def _merge_source_tokens(series: pd.Series) -> str:
    tokens = {
        tok.strip()
        for val in series.dropna().astype(str).tolist()
        for tok in val.split(";")
        if tok.strip()
    }
    return ";".join(sorted(tokens))


_MINNEAPOLIS_DIRECT_CD_GEOID: str = "2705"


def _collect_open_cvr_summaries(
    tracker: _SourceTracker,
    *,
    county_name_lookup: dict[tuple[str, str], str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Summarize all Open CVR streams to ``(county_cvr_df, state_cvr_df, direct_cd_cvr_df)``."""
    county_rows: list[pd.DataFrame] = []
    state_rows: list[pd.DataFrame] = []
    direct_cd_rows: list[pd.DataFrame] = []

    def _summarize_cvr(
        df: pd.DataFrame | None,
        *,
        source: str,
        county_mode: bool,
        direct_cd_geoid: str | None = None,
        direct_state_abbr: str | None = None,
        year_col_candidates: Sequence[str] = ("Year", "year", "election_year"),
        county_col_candidates: Sequence[str] = ("county_fips_2022", "county_fips_2020"),
        ballots_col_candidates: Sequence[str] = ("ballots_cast", "ballots"),
        under_col_candidates: Sequence[str] = (
            "undervotes",
            "explicit_undervotes",
            "undervote_ballots",
        ),
        over_col_candidates: Sequence[str] = (
            "overvotes",
            "explicit_overvotes",
            "overvote_ballots",
        ),
        exhaust_col_candidates: Sequence[str] = (),
        resolve_county_names: bool = False,
        rcv_exhaustion_only_mask: pd.Series | None = None,
    ) -> pd.DataFrame | None:
        if df is None or df.empty:
            return None
        bal_col = _first_present_col(df, ballots_col_candidates)
        under_col = _first_present_col(df, under_col_candidates)
        over_col = _first_present_col(df, over_col_candidates)
        exh_col = _first_present_col(df, exhaust_col_candidates) if exhaust_col_candidates else None
        bal_s = _num_series(df, bal_col) if bal_col else pd.Series(np.nan, index=df.index)
        under_s = _num_series(df, under_col) if under_col else pd.Series(np.nan, index=df.index)
        over_s = _num_series(df, over_col) if over_col else pd.Series(np.nan, index=df.index)
        if "residual_votes" in df.columns:
            resid_s = _num_series(df, "residual_votes")
        else:
            has_uo = under_s.notna() | over_s.notna()
            resid_s = (under_s.fillna(0.0) + over_s.fillna(0.0)).where(has_uo, np.nan)
        # Inseparable Dominion / NYC CVR exports fold under+over into residual_votes while emitting
        # 0 for undervotes & overvotes; mask those 0 placeholders to NaN so under+over != residual
        # never misleads downstream analysts.
        inseparable_uo = (
            (under_s == 0.0).fillna(False)
            & (over_s == 0.0).fillna(False)
            & (resid_s > 0.0).fillna(False)
        )
        if source in _NON_SEPARABLE_CVR_SOURCES:
            inseparable_uo = inseparable_uo | (
                (over_s == 0.0).fillna(False)
                & (under_s == resid_s).fillna(False)
                & (resid_s > 0.0).fillna(False)
            )
        if inseparable_uo.any():
            under_s = under_s.mask(inseparable_uo, np.nan)
            over_s = over_s.mask(inseparable_uo, np.nan)

        # Scope cvr_rcv_ballots_cast & cvr_rcv_exhausted_ballots strictly to multi-round RCV
        # contests (is_rcv == True & rcv_rounds > 1 when present, else rows with non-null exh).
        if exh_col is not None:
            exh_raw = _num_series(df, exh_col)
            rcv_mask = exh_raw.notna()
            if "is_rcv" in df.columns:
                rcv_mask = rcv_mask & df["is_rcv"].astype("boolean").fillna(False).astype(bool)
            if "rcv_rounds" in df.columns:
                rounds_num = pd.to_numeric(df["rcv_rounds"], errors="coerce")
                rcv_mask = rcv_mask & (rounds_num > 1)
            rcv_bal_s = bal_s.where(rcv_mask, np.nan)
            exh_s = exh_raw.where(rcv_mask, np.nan)
        else:
            rcv_bal_s = pd.Series(np.nan, index=df.index, dtype="float64")
            exh_s = pd.Series(np.nan, index=df.index, dtype="float64")

        # On keys overlapping an authoritative general-election stream (e.g. NYC ED vs NYC RCV
        # primary), keep ONLY RCV exhaustion columns so primary totals never overwrite general.
        if rcv_exhaustion_only_mask is not None and bool(rcv_exhaustion_only_mask.any()):
            only_m = rcv_exhaustion_only_mask.reindex(df.index, fill_value=False).astype(bool)
            bal_s = bal_s.where(~only_m, np.nan)
            under_s = under_s.where(~only_m, np.nan)
            over_s = over_s.where(~only_m, np.nan)
            resid_s = resid_s.where(~only_m, np.nan)

        w = pd.DataFrame(
            {
                "Year": _safe_year_col(df, year_col_candidates),
                "State_Abbr": (
                    pd.Series(direct_state_abbr, index=df.index, dtype="string")
                    if direct_state_abbr is not None
                    else _safe_state_col(df)
                ),
                "ballots": bal_s,
                "under": under_s,
                "over": over_s,
                "resid": resid_s,
                "rcv_bal": rcv_bal_s,
                "exh": exh_s,
            }
        )
        if direct_cd_geoid is not None:
            w["cd_geoid"] = str(direct_cd_geoid).zfill(4)
            w = w.dropna(subset=["Year", "State_Abbr", "cd_geoid"])
            if w.empty:
                return None
            agg = _agg_cvr_with_strict_uo(
                w,
                ["Year", "State_Abbr", "cd_geoid"],
                under_col="under",
                over_col="over",
                resid_col="resid",
                out_under_col="cvr_undervotes",
                out_over_col="cvr_overvotes",
                extra_aggs={
                    "cvr_ballot_contest_evaluations": ("ballots", _sum_min1),
                    "cvr_residual_votes": ("resid", _sum_min1),
                    "cvr_rcv_ballots_cast": ("rcv_bal", _sum_min1),
                    "cvr_rcv_exhausted_ballots": ("exh", _sum_min1),
                },
            )
            agg["cvr_source"] = source
            direct_cd_rows.append(agg)
            return agg

        if county_mode:
            co_s = _safe_county_col(df, county_col_candidates)
            if (
                resolve_county_names
                and county_name_lookup
                and co_s.isna().any()
                and "county_name" in df.columns
            ):
                resolved_vals: list[object] = []
                for fips_val, st_val, co_name in zip(
                    co_s.tolist(),
                    w["State_Abbr"].tolist(),
                    df["county_name"].tolist(),
                    strict=True,
                ):
                    if pd.notna(fips_val):
                        resolved_vals.append(fips_val)
                    elif pd.notna(st_val):
                        tok = _normalize_county_name_token(co_name)
                        resolved_vals.append(
                            county_name_lookup.get((str(st_val), tok), pd.NA) if tok else pd.NA
                        )
                    else:
                        resolved_vals.append(pd.NA)
                co_s = pd.Series(resolved_vals, index=df.index, dtype="string")
            w["county_fips"] = co_s
            # Derive State_Abbr from 5-digit county_fips when omitted.
            if w["State_Abbr"].isna().any():
                derived_st = normalize_state_abbr(
                    w["county_fips"].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
                )
                w["State_Abbr"] = w["State_Abbr"].where(w["State_Abbr"].notna(), derived_st)
            w = w.dropna(subset=["Year", "State_Abbr", "county_fips"])
            if w.empty:
                return None
            agg = _agg_cvr_with_strict_uo(
                w,
                ["Year", "State_Abbr", "county_fips"],
                under_col="under",
                over_col="over",
                resid_col="resid",
                out_under_col="cvr_undervotes",
                out_over_col="cvr_overvotes",
                extra_aggs={
                    "cvr_ballot_contest_evaluations": ("ballots", _sum_min1),
                    "cvr_residual_votes": ("resid", _sum_min1),
                    "cvr_rcv_ballots_cast": ("rcv_bal", _sum_min1),
                    "cvr_rcv_exhausted_ballots": ("exh", _sum_min1),
                },
            )
            agg["cvr_source"] = source
            county_rows.append(agg)
            return agg
        w = w.dropna(subset=["Year", "State_Abbr"])
        if w.empty:
            return None
        agg = _agg_cvr_with_strict_uo(
            w,
            ["Year", "State_Abbr"],
            under_col="under",
            over_col="over",
            resid_col="resid",
            out_under_col="cvr_undervotes",
            out_over_col="cvr_overvotes",
            extra_aggs={
                "cvr_ballot_contest_evaluations": ("ballots", _sum_min1),
                "cvr_residual_votes": ("resid", _sum_min1),
                "cvr_rcv_ballots_cast": ("rcv_bal", _sum_min1),
                "cvr_rcv_exhausted_ballots": ("exh", _sum_min1),
            },
        )
        agg["cvr_source"] = source
        state_rows.append(agg)
        return agg

    # 1. Alaska RCV CVR (statewide at-large district, 2024G & 2026G)
    ak = tracker.load_first("cvr_ak", ("ak_cvr_rcv_summary*.parquet",))
    _summarize_cvr(
        ak,
        source="ak_cvr",
        county_mode=False,
        exhaust_col_candidates=("rcv_exhausted_ballots", "exhausted_ballots"),
    )

    # 2. Clark County, NV CVR + NV 2026G Statewide CVR (dedup Clark 32003 to prevent double-count!)
    clark = tracker.load_first("cvr_clark_nv", ("clark_nv_cvr_forensics*.parquet",))
    clark_agg = _summarize_cvr(clark, source="clark_nv_cvr", county_mode=True)

    nv_sw = tracker.load_first("cvr_nv_statewide", ("nv_2026g_cvr_statewide*.parquet",))
    if nv_sw is not None and not nv_sw.empty:
        nv_work = nv_sw.copy()
        nv_yr = _safe_year_col(nv_work)
        nv_co = _safe_county_col(nv_work)
        keep_mask = pd.Series(True, index=nv_work.index, dtype="bool")
        # 1. Never let nv_2026g_cvr_statewide overwrite/double-count clark_nv_cvr.
        if clark_agg is not None and not clark_agg.empty:
            clark_keys = set(
                zip(
                    clark_agg["Year"].astype(int).tolist(),
                    clark_agg["county_fips"].astype(str).tolist(),
                    strict=True,
                )
            )
            keep_mask = keep_mask & pd.Series(
                [
                    (pd.isna(y) or pd.isna(c) or (int(y), str(c)) not in clark_keys)
                    for y, c in zip(nv_yr.tolist(), nv_co.tolist(), strict=True)
                ],
                index=nv_work.index,
                dtype="bool",
            )
        # 2. Defensive partial-sample guard: exclude truncated Mail-only Clark County (32003)
        #    rows (~15% of Clark) even when clark_nv_cvr_forensics is absent.
        if "ballot_type" in nv_work.columns:
            clark_rows = (nv_co == "32003") & keep_mask
            if clark_rows.any():
                clark_modes = {
                    str(v).strip().lower()
                    for v in nv_work.loc[clark_rows, "ballot_type"].dropna().unique().tolist()
                }
                if clark_modes and clark_modes <= {"mail", "absentee", "mail-in"}:
                    keep_mask = keep_mask & (~clark_rows)
        nv_work = nv_work.loc[keep_mask].copy()
        _summarize_cvr(nv_work, source="nv_2026g_cvr", county_mode=True)

    # 3. NYC ED-level general-election residual votes (primary) + NYC RCV exhaustion.
    # Never let primary-election nyc_rcv overwrite general-election nyc_ed borough totals!
    nyc_ed = tracker.load_first("cvr_nyc_ed", ("nyc_edlevel_residual_votes*.parquet",))
    nyc_ed_agg = _summarize_cvr(nyc_ed, source="nyc_ed_cvr", county_mode=True)

    nyc_rcv = tracker.load_first("cvr_nyc_rcv", ("nyc_rcv_cvr_exhaustion*.parquet",))
    if nyc_rcv is not None and not nyc_rcv.empty:
        rcv_only_mask: pd.Series | None = None
        if nyc_ed_agg is not None and not nyc_ed_agg.empty:
            ed_keys = set(
                zip(
                    nyc_ed_agg["Year"].astype(int).tolist(),
                    nyc_ed_agg["county_fips"].astype(str).tolist(),
                    strict=True,
                )
            )
            rcv_yr = _safe_year_col(nyc_rcv)
            rcv_co = _safe_county_col(nyc_rcv)
            rcv_only_mask = pd.Series(
                [
                    (pd.notna(y) and pd.notna(c) and (int(y), str(c)) in ed_keys)
                    for y, c in zip(rcv_yr.tolist(), rcv_co.tolist(), strict=True)
                ],
                index=nyc_rcv.index,
                dtype="bool",
            )
        _summarize_cvr(
            nyc_rcv,
            source="nyc_rcv_cvr",
            county_mode=True,
            exhaust_col_candidates=("rcv_exhausted_ballots", "exhausted_ballots"),
            rcv_exhaustion_only_mask=rcv_only_mask,
        )

    # 4. Kuriwaki 2020 multi-state county CVR (with unambiguous county-name fallback; route
    #    STATEWIDE rows to state_rows so single-CD at-large DE 1000 is retained while multi-CD
    #    RI remains excluded downstream).
    kur = tracker.load_first("cvr_kuriwaki", ("kuriwaki_2020_cvr_county*.parquet",))
    if kur is not None and not kur.empty:
        kur_co = _safe_county_col(kur, ("county_fips_2020", "county_fips_2022"))
        is_statewide = (
            kur["county_name"].astype("string").str.strip().str.upper().eq("STATEWIDE")
            & kur_co.isna()
            if "county_name" in kur.columns
            else pd.Series(False, index=kur.index, dtype="bool")
        )
        kur_county = kur.loc[~is_statewide].copy()
        kur_statewide = kur.loc[is_statewide].copy()
        if not kur_county.empty:
            _summarize_cvr(
                kur_county,
                source="kuriwaki_2020",
                county_mode=True,
                county_col_candidates=("county_fips_2020", "county_fips_2022"),
                resolve_county_names=True,
            )
        if not kur_statewide.empty:
            _summarize_cvr(
                kur_statewide,
                source="kuriwaki_2020",
                county_mode=False,
            )

    # 5. Georgia Open CVR forensics (2024G & 2026G)
    ga = tracker.load_first("cvr_ga", ("ga_cvr_forensics*.parquet",))
    _summarize_cvr(ga, source="ga_cvr", county_mode=True)

    # 6. Dane County, WI 2026G Open CVR forensics
    dane = tracker.load_first("cvr_wi_dane", ("wi_dane_2026g_cvr_forensics*.parquet",))
    _summarize_cvr(dane, source="wi_dane_2026g_cvr", county_mode=True)

    # 7. Minneapolis RCV CVRs 2009-2025 unified: route city-scoped Minneapolis directly to MN-05
    #    (2705) because Minneapolis lies 100% inside MN-05 (avoiding suburban smear into MN-03).
    mpls = tracker.load_first(
        "cvr_minneapolis_rcv", ("minneapolis_rcv_cvrs_2009_2025_unified*.parquet",)
    )
    _summarize_cvr(
        mpls,
        source="minneapolis_rcv_cvr",
        county_mode=False,
        direct_cd_geoid=_MINNEAPOLIS_DIRECT_CD_GEOID,
        direct_state_abbr="MN",
        exhaust_col_candidates=("rcv_exhausted_ballots", "exhausted_ballots"),
    )

    co_df = (
        _agg_cvr_with_strict_uo(
            pd.concat(county_rows, ignore_index=True),
            ["Year", "State_Abbr", "county_fips"],
            under_col="cvr_undervotes",
            over_col="cvr_overvotes",
            resid_col="cvr_residual_votes",
            extra_aggs={
                "cvr_ballot_contest_evaluations": ("cvr_ballot_contest_evaluations", _sum_min1),
                "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                "cvr_sources": ("cvr_source", _merge_source_tokens),
            },
        )
        if county_rows
        else pd.DataFrame()
    )
    st_df = (
        _agg_cvr_with_strict_uo(
            pd.concat(state_rows, ignore_index=True),
            ["Year", "State_Abbr"],
            under_col="cvr_undervotes",
            over_col="cvr_overvotes",
            resid_col="cvr_residual_votes",
            extra_aggs={
                "cvr_ballot_contest_evaluations": ("cvr_ballot_contest_evaluations", _sum_min1),
                "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                "cvr_sources": ("cvr_source", _merge_source_tokens),
            },
        )
        if state_rows
        else pd.DataFrame()
    )
    direct_df = (
        _agg_cvr_with_strict_uo(
            pd.concat(direct_cd_rows, ignore_index=True),
            ["Year", "State_Abbr", "cd_geoid"],
            under_col="cvr_undervotes",
            over_col="cvr_overvotes",
            resid_col="cvr_residual_votes",
            extra_aggs={
                "cvr_ballot_contest_evaluations": ("cvr_ballot_contest_evaluations", _sum_min1),
                "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                "cvr_sources": ("cvr_source", _merge_source_tokens),
            },
        )
        if direct_cd_rows
        else pd.DataFrame()
    )
    return co_df, st_df, direct_df


def _bridge_cvr_to_cd(
    co_cvr: pd.DataFrame,
    cw_df: pd.DataFrame,
    *,
    county_col: str,
    cd_col: str,
    county_share_col: str | None = None,
    weight_basis: str | None = None,
) -> pd.DataFrame:
    """Allocate county CVR forensics into CDs using exact VAP/pop/land weights (excluding ZZ)."""
    if co_cvr.empty or cw_df.empty:
        return pd.DataFrame()
    cw_clean, r_co, r_cd, r_share, _r_basis = resolve_cd_crosswalk_weights(
        cw_df,
        county_col=county_col,
        cd_col=cd_col,
        county_share_col=county_share_col,
        weight_basis=weight_basis,
    )
    if cw_clean.empty:
        return pd.DataFrame()
    cw_cols = [r_cd, r_co, r_share]
    for opt_col in ("vap20", "pop20", "arealand_part", "is_split_county"):
        if opt_col in cw_clean.columns and opt_col not in cw_cols:
            cw_cols.append(opt_col)
    cw = cw_clean.loc[:, cw_cols].copy()
    cw["_county_fips"] = _safe_county_col(cw, (r_co,))
    cw["_cd"] = cw[r_cd].astype("string").str.strip().str.zfill(4)
    cw["_w"] = _num_series(cw, r_share).fillna(0.0).clip(0.0, 1.0)
    cw = cw.dropna(subset=["_county_fips", "_cd"])
    cw = cw.loc[cw["_w"] > 0.0].drop_duplicates(subset=["_cd", "_county_fips"], keep="last")
    if cw.empty:
        return pd.DataFrame()

    if "is_split_county" in cw.columns:
        cw["_is_split"] = cw["is_split_county"].astype(bool) | (cw["_w"] < (1.0 - 1e-9))
    else:
        cd_per_co = cw.groupby("_county_fips")["_cd"].transform("nunique")
        cw["_is_split"] = (cd_per_co > 1) | (cw["_w"] < (1.0 - 1e-9))

    if "vap20" in cw.columns and r_share == "county_vap_share_in_cd":
        cw["_base_w"] = _num_series(cw, "vap20").fillna(0.0).clip(lower=0.0)
    elif "pop20" in cw.columns and r_share == "afact_county_to_cd":
        cw["_base_w"] = _num_series(cw, "pop20").fillna(0.0).clip(lower=0.0)
    elif "arealand_part" in cw.columns:
        cw["_base_w"] = _num_series(cw, "arealand_part").fillna(0.0).clip(lower=0.0)
    else:
        cw["_base_w"] = cw["_w"]

    cw_cd_meta = (
        pd.DataFrame(
            {
                "_cd": cw["_cd"],
                "_cw_n_total": 1,
                "_cw_n_unsplit": (~cw["_is_split"]).astype("int64"),
                "_cw_n_split": cw["_is_split"].astype("int64"),
                "_cw_tot_w": cw["_base_w"],
            }
        )
        .groupby("_cd", as_index=False)
        .sum(numeric_only=True)
    )

    merged = co_cvr.merge(
        cw[["_county_fips", "_cd", "_w", "_is_split", "_base_w"]],
        left_on="county_fips",
        right_on="_county_fips",
        how="inner",
    )
    if merged.empty:
        return pd.DataFrame()
    for col in (
        "cvr_ballot_contest_evaluations",
        "cvr_undervotes",
        "cvr_overvotes",
        "cvr_residual_votes",
        "cvr_rcv_ballots_cast",
        "cvr_rcv_exhausted_ballots",
    ):
        merged[col] = _num_series(merged, col) * merged["_w"]
    merged["_obs_n"] = 1
    merged["_obs_tot_w"] = merged["_base_w"]
    merged["_obs_unsplit_w"] = np.where(~merged["_is_split"], merged["_base_w"], 0.0)
    agg = _agg_cvr_with_strict_uo(
        merged,
        ["Year", "_cd"],
        under_col="cvr_undervotes",
        over_col="cvr_overvotes",
        resid_col="cvr_residual_votes",
        extra_aggs={
            "cvr_ballot_contest_evaluations": ("cvr_ballot_contest_evaluations", _sum_min1),
            "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
            "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
            "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
            "cvr_sources": ("cvr_sources", _merge_source_tokens),
            "_obs_n": ("_obs_n", "sum"),
            "_obs_tot_w": ("_obs_tot_w", "sum"),
            "_obs_unsplit_w": ("_obs_unsplit_w", "sum"),
        },
    )
    agg = agg.merge(cw_cd_meta, on="_cd", how="left")
    tot_w = agg["_cw_tot_w"].to_numpy(dtype="float64")
    ex_w = agg["_obs_unsplit_w"].to_numpy(dtype="float64")
    obs_tot_w = agg["_obs_tot_w"].to_numpy(dtype="float64")
    agg["_cvr_exact_share"] = np.where(tot_w > 0.0, np.clip(ex_w / tot_w, 0.0, 1.0), 0.0)
    agg["_cvr_observed_vap_share"] = np.where(
        tot_w > 0.0, np.clip(obs_tot_w / tot_w, 0.0, 1.0), 0.0
    )
    agg["_cvr_n_total"] = agg["_cw_n_total"].astype("int64")
    agg["_cvr_n_unsplit"] = agg["_cw_n_unsplit"].astype("int64")
    agg["_cvr_n_split"] = agg["_cw_n_split"].astype("int64")
    agg["_cvr_has_split"] = agg["_cvr_n_split"] > 0
    agg["_cvr_requires_manski"] = (agg["_cvr_exact_share"] < 0.50) | (
        agg["_obs_n"] < agg["_cvr_n_total"]
    )
    return agg.drop(
        columns=[
            "_obs_n",
            "_obs_tot_w",
            "_obs_unsplit_w",
            "_cw_n_total",
            "_cw_n_unsplit",
            "_cw_n_split",
            "_cw_tot_w",
        ]
    ).rename(columns={"_cd": "cd_geoid"})


def _summarize_precinct_spine_by_county(
    pcw: pd.DataFrame,
    pbw: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate bitemporal precinct crosswalk & 2020 block weights to ``(Year, county_fips_2022)``.

    Strictly deduplicates by ``precinct_id_canonical`` before counting canonical precincts and
    DAS small-area risk flags (preventing M:1 sub-precinct inflation), while summing raw
    additive geographic and quarantined non-geographic vote tallies.
    """
    co_pcw = pd.DataFrame()
    if not pcw.empty:
        w = pcw.copy()
        w["Year"] = _safe_year_col(w, ("election_year", "Year"))
        w["county_fips_2022"] = _safe_county_col(w, ("county_fips_2022",))
        w = w.dropna(subset=["Year", "county_fips_2022"])
        if not w.empty:
            w["_is_geo"] = (
                _nullable_bool_series(w, "is_geographic_precinct").fillna(True).astype(bool)
            )
            w["_v_geo"] = _num_series(w, "votes_geographic_only").where(w["_is_geo"], 0.0)
            w["_v_nongeo"] = _num_series(w, "votes_non_geo_quarantined").fillna(0.0)
            w["_das"] = (
                _nullable_bool_series(w, "das_small_area_risk_flag").fillna(False).astype(bool)
            )
            w["_canon"] = (
                clean_opt_str(w["precinct_id_canonical"])
                if "precinct_id_canonical" in w.columns
                else pd.Series(pd.NA, index=w.index, dtype="string")
            )
            w["_rv"] = (
                clean_opt_str(w["race_taxonomy_vintage"])
                if "race_taxonomy_vintage" in w.columns
                else pd.Series(pd.NA, index=w.index, dtype="string")
            )
            votes_agg = w.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                _votes_geo=("_v_geo", "sum"),
                _votes_nongeo=("_v_nongeo", "sum"),
                _race_vintage=("_rv", "first"),
            )
            canon_dedup = (
                w.loc[w["_canon"].notna(), ["Year", "county_fips_2022", "_canon", "_das"]]
                .groupby(["Year", "county_fips_2022", "_canon"], as_index=False)
                .agg(_das=("_das", "any"))
            )
            canon_agg = canon_dedup.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                _n_canonical=("_canon", "nunique"),
                _n_das_flagged=("_das", "sum"),
            )
            co_pcw = votes_agg.merge(canon_agg, on=["Year", "county_fips_2022"], how="left")

    co_pbw = pd.DataFrame()
    if not pbw.empty:
        b = pbw.copy()
        b["Year"] = _safe_year_col(b, ("election_year", "Year"))
        b["county_fips_2022"] = _safe_county_col(b, ("county_fips_2022",))
        if "block_vap20_allocated" in b.columns:
            b["_alloc_vap"] = _num_series(b, "block_vap20_allocated")
        else:
            b["_alloc_vap"] = _num_series(b, "block_vap_2020") * _num_series(
                b, "block_to_precinct_weight"
            )
        b["_rv"] = (
            clean_opt_str(b["race_taxonomy_vintage"])
            if "race_taxonomy_vintage" in b.columns
            else pd.Series(pd.NA, index=b.index, dtype="string")
        )
        b = b.dropna(subset=["Year", "county_fips_2022"])
        if not b.empty:
            co_pbw = b.groupby(["Year", "county_fips_2022"], as_index=False).agg(
                _block_vap_2020=("_alloc_vap", _sum_min1),
                _pbw_rv=("_rv", "first"),
            )

    if co_pcw.empty and co_pbw.empty:
        return pd.DataFrame()
    if co_pcw.empty:
        return co_pbw.rename(columns={"_pbw_rv": "_race_vintage"})
    if co_pbw.empty:
        return co_pcw
    merged = co_pcw.merge(co_pbw, on=["Year", "county_fips_2022"], how="outer")
    merged["_race_vintage"] = merged["_race_vintage"].combine_first(merged["_pbw_rv"])
    return merged.drop(columns=["_pbw_rv"])


def _build_direct_cd_precinct_spine_summary(
    pbw_yr: pd.DataFrame,
    pcw_yr: pd.DataFrame,
    *,
    cd_col: str,
) -> pd.DataFrame:
    """Case A: direct block-to-CD precinct spine summary when ``cd_geoid_*`` is present."""
    if pbw_yr.empty or cd_col not in pbw_yr.columns:
        return pd.DataFrame()
    b = pbw_yr.copy()
    b["_cd"] = b[cd_col].astype("string").str.strip().str.zfill(4)
    b = b.loc[b["_cd"].notna() & (~b["_cd"].str.upper().str.endswith("ZZ", na=False))].copy()
    if b.empty:
        return pd.DataFrame()
    if "block_vap20_allocated" in b.columns:
        b["_alloc_vap"] = _num_series(b, "block_vap20_allocated")
    else:
        b["_alloc_vap"] = _num_series(b, "block_vap_2020") * _num_series(
            b, "block_to_precinct_weight"
        )
    b = b.loc[b["_alloc_vap"].notna() & (b["_alloc_vap"] > 0.0)].copy()
    if b.empty:
        return pd.DataFrame()

    b["_canon"] = (
        clean_opt_str(b["precinct_id_canonical"])
        if "precinct_id_canonical" in b.columns
        else pd.Series(pd.NA, index=b.index, dtype="string")
    )
    b["_das"] = _nullable_bool_series(b, "das_small_area_risk_flag").fillna(False).astype(bool)
    b["_rv"] = (
        clean_opt_str(b["race_taxonomy_vintage"])
        if "race_taxonomy_vintage" in b.columns
        else pd.Series(pd.NA, index=b.index, dtype="string")
    )

    cd_vap = b.groupby("_cd", as_index=False).agg(
        precinct_spine_block_vap_2020=("_alloc_vap", "sum"),
        precinct_spine_race_taxonomy_vintage=("_rv", "first"),
    )
    canon_cd = (
        b.loc[b["_canon"].notna(), ["_cd", "_canon", "_das", "_alloc_vap"]]
        .groupby(["_cd", "_canon"], as_index=False)
        .agg(_das=("_das", "any"), _p_cd_vap=("_alloc_vap", "sum"))
    )
    canon_cd_agg = canon_cd.groupby("_cd", as_index=False).agg(
        precinct_spine_canonical_count=("_canon", "nunique"),
        _n_das=("_das", "sum"),
    )
    canon_cd_agg["precinct_spine_das_small_area_share"] = safe_rate(
        canon_cd_agg["_n_das"], canon_cd_agg["precinct_spine_canonical_count"]
    )
    out = cd_vap.merge(
        canon_cd_agg[
            ["_cd", "precinct_spine_canonical_count", "precinct_spine_das_small_area_share"]
        ],
        on="_cd",
        how="left",
    )

    # Allocate canonical precinct geographic votes onto CDs using precinct-to-CD VAP shares.
    if not pcw_yr.empty and "precinct_id_canonical" in pcw_yr.columns and not canon_cd.empty:
        p = pcw_yr.copy()
        p["_canon"] = clean_opt_str(p["precinct_id_canonical"])
        p["_is_geo"] = _nullable_bool_series(p, "is_geographic_precinct").fillna(True).astype(bool)
        p["_v_geo"] = _num_series(p, "votes_geographic_only").where(p["_is_geo"], 0.0)
        p["_v_nongeo"] = _num_series(p, "votes_non_geo_quarantined").fillna(0.0)
        p_votes = (
            p.dropna(subset=["_canon"])
            .groupby("_canon", as_index=False)
            .agg(_v_geo=("_v_geo", "sum"), _v_nongeo=("_v_nongeo", "sum"))
        )
        p_tot_vap = canon_cd.groupby("_canon")["_p_cd_vap"].transform("sum")
        canon_cd["_p_share"] = np.where(p_tot_vap > 0.0, canon_cd["_p_cd_vap"] / p_tot_vap, 0.0)
        v_join = canon_cd.merge(p_votes, on="_canon", how="inner")
        if not v_join.empty:
            v_join["_cd_v_geo"] = v_join["_v_geo"] * v_join["_p_share"]
            v_join["_cd_v_nongeo"] = v_join["_v_nongeo"] * v_join["_p_share"]
            v_cd = v_join.groupby("_cd", as_index=False).agg(
                precinct_spine_geographic_votes=("_cd_v_geo", "sum"),
                _cd_v_nongeo=("_cd_v_nongeo", "sum"),
            )
            v_cd["precinct_spine_nongeo_vote_share"] = safe_rate(
                v_cd["_cd_v_nongeo"],
                v_cd["precinct_spine_geographic_votes"] + v_cd["_cd_v_nongeo"],
            )
            out = out.merge(
                v_cd[
                    [
                        "_cd",
                        "precinct_spine_geographic_votes",
                        "precinct_spine_nongeo_vote_share",
                    ]
                ],
                on="_cd",
                how="left",
            )

    out = out.rename(columns={"_cd": "cd_geoid"})
    out["precinct_spine_join_level"] = "block_to_cd_direct"
    out["precinct_spine_weight_basis"] = WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020
    return out


def _bridge_county_precinct_spine_to_cd_case_b(
    county_spine_yr: pd.DataFrame,
    cw_clean: pd.DataFrame,
    *,
    r_co: str,
    r_cd: str,
    r_basis: str,
) -> pd.DataFrame:
    """Case B: county-to-CD precinct spine bridge with strict split-CD ecological-fallacy mask."""
    if county_spine_yr.empty or cw_clean.empty or r_co != "county_fips_2022":
        return pd.DataFrame()
    cw = cw_clean.loc[:, [r_co, r_cd]].copy()
    cw["county_fips_2022"] = normalize_county_fips(cw[r_co])
    cw["cd_geoid"] = cw[r_cd].astype("string").str.strip().str.zfill(4)
    cw = cw.dropna(subset=["county_fips_2022", "cd_geoid"]).drop_duplicates(
        subset=["cd_geoid", "county_fips_2022"]
    )
    if cw.empty:
        return pd.DataFrame()

    cw_tot_cnt = cw.groupby("cd_geoid")["county_fips_2022"].nunique().to_dict()
    joined = cw.merge(county_spine_yr, on="county_fips_2022", how="inner")
    if joined.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    for cd_val, grp in joined.groupby("cd_geoid", sort=True):
        n_cov = int(grp["county_fips_2022"].nunique())
        n_tot = int(cw_tot_cnt.get(str(cd_val), 0))
        v_geo = (
            float(grp["_votes_geo"].sum(min_count=1))
            if "_votes_geo" in grp.columns
            else float("nan")
        )
        v_nongeo = (
            float(grp["_votes_nongeo"].sum(min_count=1))
            if "_votes_nongeo" in grp.columns
            else float("nan")
        )
        n_can = (
            float(grp["_n_canonical"].sum(min_count=1))
            if "_n_canonical" in grp.columns
            else float("nan")
        )
        n_das = (
            float(grp["_n_das_flagged"].sum(min_count=1))
            if "_n_das_flagged" in grp.columns
            else float("nan")
        )
        b_vap = (
            float(grp["_block_vap_2020"].sum(min_count=1))
            if "_block_vap_2020" in grp.columns
            else float("nan")
        )
        rv_s = (
            grp["_race_vintage"].dropna()
            if "_race_vintage" in grp.columns
            else pd.Series(dtype="string")
        )
        rv = str(rv_s.iloc[0]) if not rv_s.empty else pd.NA
        rows.append(
            {
                "cd_geoid": str(cd_val),
                "_ps_full_county_cov": (n_tot > 0) and (n_cov == n_tot),
                "_ps_weight_basis": r_basis,
                "_ps_canonical_count": round(n_can) if np.isfinite(n_can) else float("nan"),
                "_ps_geo_votes": v_geo,
                "_ps_nongeo_share": (
                    (v_nongeo / (v_geo + v_nongeo))
                    if np.isfinite(v_geo) and np.isfinite(v_nongeo) and (v_geo + v_nongeo) > 0.0
                    else float("nan")
                ),
                "_ps_block_vap": b_vap,
                "_ps_das_share": (
                    (n_das / n_can)
                    if np.isfinite(n_das) and np.isfinite(n_can) and n_can > 0.0
                    else float("nan")
                ),
                "_ps_race_vintage": rv,
            }
        )
    return pd.DataFrame(rows)


def _state_from_hive_parquet_path(path: Path) -> str | None:
    """Extract normalized 2-letter State_Abbr from a Hive partition ``state=XX.parquet`` path."""
    stem = path.stem.strip()
    if "=" not in stem:
        return None
    key, val = stem.split("=", 1)
    if key.strip().lower() != "state":
        return None
    st = val.strip().upper()
    return st if len(st) == 2 and st.isalpha() else None


def _select_pbw_cd_col(
    frame: pd.DataFrame,
    cong: int,
    yr: int,
    *,
    state_abbr: str | None = None,
) -> str | None:
    """Select the appropriate congressional district column on a precinct block-weight frame.

    For VCU-CD states whose 2020-cycle congressional district maps are unchanged across the
    118th, 119th, and 120th Congresses (``CT, MA, ME, NH, RI, WI``), allows ``cd_geoid_120``
    (attached from Census RDO 2027 BEF) to serve ``congress=118`` and ``congress=119`` when
    explicit ``cd_geoid_118``/``cd_geoid_119`` columns are absent on the precinct weights.
    """
    if frame.empty:
        return None
    st_up = str(state_abbr).strip().upper() if state_abbr is not None else ""
    unchanged_vcu = st_up in _VCU_CD_UNCHANGED_118_119_120_STATES
    cand_map: dict[int, tuple[str, ...]] = {
        120: ("cd_geoid_120", "cd_geoid_119", "cd_geoid") if yr >= 2026 else ("cd_geoid_120",),
        119: (
            ("cd_geoid_119", "cd_geoid_118", "cd_geoid", "cd_geoid_120")
            if unchanged_vcu
            else ("cd_geoid_119", "cd_geoid_118", "cd_geoid")
        ),
        118: (
            ("cd_geoid_118", "cd_geoid", "cd_geoid_119", "cd_geoid_120")
            if unchanged_vcu
            else ("cd_geoid_118", "cd_geoid")
        ),
    }
    for col in cand_map.get(int(cong), ("cd_geoid_119", "cd_geoid")):
        if col in frame.columns and frame[col].notna().any():
            return col
    return None


def _collect_certified_precinct_spine_summaries(
    tracker: _SourceTracker,
    *,
    dim_vcu_df: pd.DataFrame | None = None,
    ct_town_bridge: pd.DataFrame | None = None,
    cousub_cd_df: pd.DataFrame | None = None,
) -> tuple[
    pd.DataFrame,
    dict[tuple[int, int], pd.DataFrame],
    dict[tuple[int, int], pd.DataFrame],
    dict[tuple[int, int], pd.DataFrame],
    set[str],
    set[str],
]:
    """Stream unified 51-state ``precinct_crosswalk_2024`` + ``precinct_block_weights_2024``.

    Strict certification & honesty gate:
    - Each state partition in ``precinct_crosswalk_2024`` MUST carry a non-null uniform embedded
      ``qa_status`` in ``{"PASS", "WARN_DRIFT", "GATED"}`` (cross-checked against internal
      ``precinct_crosswalk_2024_qa.parquet`` when present). Missing, null, mixed, unknown, or
      contradictory ``qa_status`` values fail closed and are skipped.
    - ONLY ``qa_status == "PASS"`` states (45 states: 20 Wave-6 + 25 Wave-7B incl. 67-county FL)
      are admitted into county and direct CD118/CD119/CD120 aggregations.
    - ``WARN_DRIFT`` (IN/MI/NY/SD/UT) and ``GATED`` (AK) states are returned explicitly so Mart 8
      masks them honestly rather than treating them as certified block-exact PASS.
    - ``census_rdo_2027_bef_cd120_sld26.parquet`` is read one state at a time via PyArrow
      predicate pushdown so peak RAM stays bounded to a single state's blocks.
    """
    import pyarrow.parquet as pq

    pcw_cols = (
        "election_year",
        "State_Abbr",
        "county_fips_2022",
        "precinct_id_canonical",
        "is_geographic_precinct",
        "qa_status",
        "votes_geographic_only",
        "votes_non_geo_quarantined",
        "das_small_area_risk_flag",
        "race_taxonomy_vintage",
        "weight_basis",
    )
    pbw_cols = (
        "election_year",
        "State_Abbr",
        "county_fips_2022",
        "precinct_id_canonical",
        "precinct_raw",
        "block_geoid_2020",
        "block_vap_2020",
        "block_to_precinct_weight",
        "block_vap20_allocated",
        "das_small_area_risk_flag",
        "race_taxonomy_vintage",
        "cd_geoid_118",
        "cd_geoid_119",
        "cd_geoid_120",
        "cd_geoid",
    )

    def _map_by_state(paths: Sequence[Path]) -> dict[str, Path]:
        out: dict[str, Path] = {}
        for p in paths:
            st = _state_from_hive_parquet_path(p)
            if st is not None:
                out[st] = p
        return out

    pcw_by_st = _map_by_state(tracker.find_partitioned_dir("precinct_crosswalk_2024"))
    pbw_by_st = _map_by_state(tracker.find_partitioned_dir("precinct_block_weights_2024"))

    qa_ledger_by_st: dict[str, str] = {}
    fallback_status_by_st: dict[str, str] = {}
    fallback_labels_by_st: dict[str, tuple[str, str]] = {}
    valid_statuses = {"PASS", "WARN_DRIFT", "GATED"}

    if pcw_by_st or pbw_by_st:
        qa_df = tracker.load_first(
            "precinct_crosswalk_2024_qa", ("precinct_crosswalk_2024_qa*.parquet",)
        )
        if qa_df is not None and not qa_df.empty and "qa_status" in qa_df.columns:
            qa_st = _safe_state_col(qa_df)
            qa_status = clean_opt_str(qa_df["qa_status"]).str.upper()
            for st_val, status_val in zip(qa_st.tolist(), qa_status.tolist(), strict=True):
                if pd.isna(st_val) or pd.isna(status_val):
                    continue
                qa_ledger_by_st[str(st_val)] = str(status_val)
    else:
        # Fallback onto Wave 7-B + certified Wave 6 partitions when unified spine is absent.
        w7_pcw = _map_by_state(tracker.find_partitioned_dir("precinct_2024_expansion"))
        w7_pbw = _map_by_state(tracker.find_partitioned_dir("precinct_2024_block_weights"))
        w6_pcw = _map_by_state(tracker.find_partitioned_dir("precinct_canonical_crosswalk"))
        w6_pbw = _map_by_state(tracker.find_partitioned_dir("precinct_block_weights_2020"))
        if w7_pcw or w7_pbw or w6_pcw or w6_pbw:
            w7_qa_df = tracker.load_first(
                "precinct_2024_expansion_qa", ("precinct_2024_expansion_qa*.parquet",)
            )
            if w7_qa_df is not None and not w7_qa_df.empty and "qa_status" in w7_qa_df.columns:
                qa_st = _safe_state_col(w7_qa_df)
                qa_status = clean_opt_str(w7_qa_df["qa_status"]).str.upper()
                for st_val, status_val in zip(qa_st.tolist(), qa_status.tolist(), strict=True):
                    if pd.isna(st_val) or pd.isna(status_val):
                        continue
                    qa_ledger_by_st[str(st_val)] = str(status_val)
            w7_states = set(w7_pcw) | set(w7_pbw)
            for st in sorted(w7_states):
                st_code = qa_ledger_by_st.get(st)
                if st_code not in valid_statuses:
                    logger.warning(
                        f"precinct_2024_expansion[{st}] absent from/invalid in "
                        "precinct_2024_expansion_qa; failing closed."
                    )
                    continue
                if st in w7_pcw:
                    pcw_by_st[st] = w7_pcw[st]
                if st in w7_pbw:
                    pbw_by_st[st] = w7_pbw[st]
                fallback_status_by_st[st] = st_code
                fallback_labels_by_st[st] = (
                    "precinct_2024_expansion",
                    "precinct_2024_block_weights",
                )
            w6_certified = frozenset(UNIFIED_2024_W6_STATES)
            for st in sorted(set(w6_pcw) | set(w6_pbw)):
                if st in w7_states or st in qa_ledger_by_st or st not in w6_certified:
                    continue
                if st in w6_pcw:
                    pcw_by_st[st] = w6_pcw[st]
                if st in w6_pbw:
                    pbw_by_st[st] = w6_pbw[st]
                fallback_status_by_st[st] = "PASS"
                fallback_labels_by_st[st] = (
                    "precinct_canonical_crosswalk",
                    "precinct_block_weights_2020",
                )

    warn_states: set[str] = set()
    gated_states: set[str] = set()
    for st_val, st_code in qa_ledger_by_st.items():
        if st_val not in pcw_by_st:
            if st_code == "WARN_DRIFT":
                warn_states.add(st_val)
            elif st_code == "GATED":
                gated_states.add(st_val)

    bef_hits = tracker.find_all(("census_rdo_2027_bef_cd120_sld26*.parquet",))
    bef_path: Path | None = bef_hits[-1] if bef_hits else None
    bef_has_state_col = False
    bef_used = False
    if bef_path is not None:
        try:
            bef_cols_avail = set(pq.read_schema(bef_path).names)
            if {"block_geoid_2020", "cd120_geoid"}.issubset(bef_cols_avail):
                bef_has_state_col = "State_Abbr" in bef_cols_avail
            else:
                bef_path = None
        except Exception:
            bef_path = None

    all_states = sorted(set(pcw_by_st) | set(pbw_by_st))
    if not all_states:
        if not pcw_by_st:
            tracker.missing.append("precinct_crosswalk_2024")
        if not pbw_by_st:
            tracker.missing.append("precinct_block_weights_2024")
        return pd.DataFrame(), {}, {}, {}, warn_states, gated_states

    county_parts: list[pd.DataFrame] = []
    case_a_cw_parts: dict[tuple[int, int], list[pd.DataFrame]] = {}
    direct_spine_parts: dict[tuple[int, int], list[pd.DataFrame]] = {}
    vcu_cw_parts: dict[tuple[int, int], list[pd.DataFrame]] = {}

    for st in all_states:
        pcw_lbl, pbw_lbl = fallback_labels_by_st.get(
            st, ("precinct_crosswalk_2024", "precinct_block_weights_2024")
        )
        if st not in pcw_by_st:
            logger.warning(
                f"{pbw_lbl}[{st}] has no matching {pcw_lbl} partition to verify qa_status; "
                "failing closed."
            )
            continue
        read_pcw_cols = (
            tuple(c for c in pcw_cols if c != "qa_status")
            if st in fallback_status_by_st
            else pcw_cols
        )
        st_pcw = tracker._read_and_record(f"{pcw_lbl}[{st}]", pcw_by_st[st], columns=read_pcw_cols)
        if st_pcw is None or st_pcw.empty:
            continue
        if st in fallback_status_by_st:
            st_pcw["qa_status"] = fallback_status_by_st[st]
        if "qa_status" not in st_pcw.columns:
            logger.warning(f"{pcw_lbl}[{st}] missing required qa_status column; failing closed.")
            continue
        raw_status = clean_opt_str(st_pcw["qa_status"]).str.upper()
        if raw_status.isna().any():
            logger.warning(f"{pcw_lbl}[{st}] contains null qa_status rows; failing closed.")
            continue
        distinct_status = sorted(set(raw_status.tolist()))
        if len(distinct_status) != 1 or distinct_status[0] not in valid_statuses:
            logger.warning(
                f"{pcw_lbl}[{st}] has invalid/mixed qa_status {distinct_status!r}; failing closed."
            )
            continue
        status_code = distinct_status[0]
        if st in qa_ledger_by_st and qa_ledger_by_st[st] != status_code:
            logger.warning(
                f"{pcw_lbl}[{st}] embedded qa_status={status_code!r} disagrees with "
                f"QA ledger {qa_ledger_by_st[st]!r}; failing closed."
            )
            continue
        if status_code == "WARN_DRIFT":
            warn_states.add(st)
            continue
        if status_code == "GATED":
            gated_states.add(st)
            continue

        st_pbw = (
            tracker._read_and_record(f"{pbw_lbl}[{st}]", pbw_by_st[st], columns=pbw_cols)
            if st in pbw_by_st
            else pd.DataFrame()
        )
        if st_pbw is None:
            st_pbw = pd.DataFrame()

        # Attach exact CD120 block assignment from Census RDO 2027 BEF (state predicate pushdown)
        if (
            not st_pbw.empty
            and bef_path is not None
            and "block_geoid_2020" in st_pbw.columns
            and ("cd_geoid_120" not in st_pbw.columns or not st_pbw["cd_geoid_120"].notna().any())
        ):
            try:
                bef_tbl = pq.read_table(
                    bef_path,
                    columns=["block_geoid_2020", "cd120_geoid"],
                    filters=[("State_Abbr", "=", st)] if bef_has_state_col else None,
                )
            except Exception as exc:  # pragma: no cover - defensive against unreadable BEF
                logger.warning(f"Skipping BEF CD120 read for {st}: {exc}")
                bef_tbl = None
            if bef_tbl is not None and bef_tbl.num_rows > 0:
                bef_df = bef_tbl.to_pandas()
                bef_df["block_geoid_2020"] = clean_opt_str(bef_df["block_geoid_2020"])
                bef_df["cd_geoid_120"] = clean_opt_str(bef_df["cd120_geoid"]).str.pad(
                    4, side="left", fillchar="0"
                )
                bef_df = bef_df.dropna(subset=["block_geoid_2020", "cd_geoid_120"]).drop_duplicates(
                    subset=["block_geoid_2020"], keep="first"
                )
                if not bef_df.empty:
                    st_pbw["block_geoid_2020"] = clean_opt_str(st_pbw["block_geoid_2020"])
                    st_pbw = st_pbw.drop(columns=["cd_geoid_120"], errors="ignore").merge(
                        bef_df[["block_geoid_2020", "cd_geoid_120"]],
                        on="block_geoid_2020",
                        how="left",
                    )
                    bef_used = True

        co_part = _summarize_precinct_spine_by_county(st_pcw, st_pbw)
        if not co_part.empty:
            county_parts.append(co_part)

        if not st_pbw.empty:
            pbw_yrs = _safe_year_col(st_pbw, ("election_year", "Year"))
            pcw_yrs = (
                _safe_year_col(st_pcw, ("election_year", "Year"))
                if not st_pcw.empty
                else pd.Series(dtype="Int64")
            )
            for yr_val in sorted(pbw_yrs.dropna().astype(int).unique().tolist()):
                pbw_yr = st_pbw.loc[pbw_yrs == yr_val]
                pcw_yr = st_pcw.loc[pcw_yrs == yr_val] if not st_pcw.empty else pd.DataFrame()
                # Cache per-cd_col derivations within (st, yr_val) so unchanged VCU-CD states
                # sharing cd_geoid_120 across Congresses 118/119/120 compute once.
                per_col_cache: dict[str, tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]] = {}
                for cong in (118, 119, 120):
                    cd_col = _select_pbw_cd_col(pbw_yr, cong, yr_val, state_abbr=st)
                    if cd_col is None:
                        continue
                    if cd_col not in per_col_cache:
                        cw_part = build_county_cd_vap_from_precinct_weights(pbw_yr, cd_col=cd_col)
                        dir_part = pd.DataFrame()
                        if not cw_part.empty:
                            if cd_col != "cd_geoid":
                                cw_part = cw_part.rename(columns={cd_col: "cd_geoid"})
                            cw_part["cd_geoid"] = (
                                cw_part["cd_geoid"].astype("string").str.strip().str.zfill(4)
                            )
                            dir_part = _build_direct_cd_precinct_spine_summary(
                                pbw_yr, pcw_yr, cd_col=cd_col
                            )
                        vcu_part = (
                            build_vcu_cd_vap_weights(
                                pbw_yr,
                                dim_vcu_df,
                                ct_town_bridge=ct_town_bridge,
                                cousub_cd_df=cousub_cd_df,
                                cd_col=cd_col,
                                states=(st,),
                            )
                            if (
                                st in _VCU_CD_STATES
                                and dim_vcu_df is not None
                                and not dim_vcu_df.empty
                            )
                            else pd.DataFrame()
                        )
                        per_col_cache[cd_col] = (cw_part, dir_part, vcu_part)
                    cw_part, dir_part, vcu_part = per_col_cache[cd_col]
                    if not cw_part.empty:
                        case_a_cw_parts.setdefault((yr_val, cong), []).append(cw_part)
                        if not dir_part.empty:
                            direct_spine_parts.setdefault((yr_val, cong), []).append(dir_part)
                    if not vcu_part.empty:
                        vcu_cw_parts.setdefault((yr_val, cong), []).append(vcu_part)

    if bef_used and bef_path is not None:
        tier_b, is_extra_b = tracker._classify_path(bef_path)
        tracker.used_tiers.add(tier_b)
        if is_extra_b:
            tracker.used_extra_root = True
        tracker.attached["census_rdo_2027_bef_cd120_sld26"] = bef_path

    county_spine = pd.concat(county_parts, ignore_index=True) if county_parts else pd.DataFrame()
    case_a_cw_by_yr_cong = {
        k: pd.concat(v, ignore_index=True) for k, v in case_a_cw_parts.items() if v
    }
    direct_spine_by_yr_cong = {
        k: pd.concat(v, ignore_index=True) for k, v in direct_spine_parts.items() if v
    }
    vcu_cw_by_yr_cong = {k: pd.concat(v, ignore_index=True) for k, v in vcu_cw_parts.items() if v}
    return (
        county_spine,
        case_a_cw_by_yr_cong,
        direct_spine_by_yr_cong,
        vcu_cw_by_yr_cong,
        warn_states,
        gated_states,
    )


def _canonical_cvr_congress(year: int, available_congresses: Collection[int]) -> int | None:
    """Select the single canonical Congress for a CVR year (forbidding CD120+ when Year < 2026)."""
    yr = int(year)
    avail = sorted({int(c) for c in available_congresses if yr >= 2026 or int(c) < 120})
    if not avail:
        return None if yr < 2026 else 120
    if yr >= 2026:
        for pref in (120, 119, 118):
            if pref in avail:
                return pref
        return avail[-1]
    if yr >= 2024:
        for pref in (119, 118):
            if pref in avail:
                return pref
        return avail[-1]
    for pref in (118, 119):
        if pref in avail:
            return pref
    return avail[0]


def build_mart_8_cd_rollups_cvr_forensics(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "auto",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    verify_odcs: bool = True,
    skip_if_empty: bool = False,
    _preloaded: _PreloadedCoreInputs | None = None,
) -> dict[str, Any]:
    """Build Mart 8: CD118/CD119/CD120 Block-VAP/Geocorr Manski rollups + Open CVR forensics."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tracker = _SourceTracker.discover(base, extra_roots, allowed_tiers=allowed_tiers)
    mart8_num_cols = (
        "turnout_tot",
        "regist_tot",
        "mail_ret",
        "mail_rej_tot",
        "prov_tot",
        "prov_rej",
        "remov_tot",
    )
    if _preloaded is not None:
        ts_raw, core_paths = _preloaded.ts_with_bridge, list(_preloaded.ts_bridge_paths)
    else:
        ts_raw, core_paths = _load_eavs_timeseries_with_bridge(base, columns=mart8_num_cols)
    eavs_co_22, _ = _build_eavs_county_spine(
        base, mart8_num_cols, mask_vt_shift=True, preloaded=(ts_raw, core_paths)
    )
    eavs_co_20, _ = _build_eavs_county_2020_spine(
        base, mart8_num_cols, mask_vt_shift=True, preloaded=(ts_raw, core_paths)
    )
    # Build statewide EAVS totals for single-CD at-large states that report statewide (e.g. AK).
    ts_st_valid = ts_raw.loc[ts_raw["Year"].notna() & ts_raw["State_Abbr"].notna()].copy()
    for col in mart8_num_cols:
        ts_st_valid[col] = _num_series(ts_st_valid, col)
    eavs_state_totals = (
        ts_st_valid.groupby(["Year", "State_Abbr"], as_index=False, sort=True)[list(mart8_num_cols)]
        .sum(min_count=1)
        .rename(columns={c: f"eavs_{c}" for c in mart8_num_cols})
        if not ts_st_valid.empty
        else pd.DataFrame(columns=["Year", "State_Abbr", *[f"eavs_{c}" for c in mart8_num_cols]])
    )

    # Crosswalk priority:
    # 1. Census 2020 exact block-tabulated VAP weights (CD118 & CD119, CT Planning Regions)
    # 2. MCDC Geocorr 2022 population weights (CD120, plus CD118/CD119 fallback if VAP absent)
    # 3. Census rel2020 land-area crosswalks (offline Tier A fallback)
    vap_cw = tracker.load_first("cd_vap_weights", ("county_to_cd_vap_weights*.parquet",))
    geocorr_cw = tracker.load_first("mcdc_geocorr_cd", ("mcdc_geocorr2022_county_to_cd*.parquet",))

    crosswalks: list[tuple[int, pd.DataFrame, pd.DataFrame, str, str, str, str]] = []
    covered_congresses: set[int] = set()

    if vap_cw is not None and not vap_cw.empty and "congress" in vap_cw.columns:
        vap_cong = pd.to_numeric(vap_cw["congress"], errors="coerce")
        for cong in (119, 118):
            sub = vap_cw.loc[vap_cong == cong].copy()
            if not sub.empty:
                crosswalks.append(
                    (
                        cong,
                        sub,
                        eavs_co_22,
                        "county_fips_2022",
                        "cd_geoid",
                        "county_vap_share_in_cd",
                        WEIGHT_BASIS_BLOCK_VAP_2020,
                    )
                )
                covered_congresses.add(cong)

    if geocorr_cw is not None and not geocorr_cw.empty and "congress" in geocorr_cw.columns:
        geo_cong = pd.to_numeric(geocorr_cw["congress"], errors="coerce")
        for cong in (120, 119, 118):
            if cong in covered_congresses:
                continue
            sub = geocorr_cw.loc[geo_cong == cong].copy()
            if not sub.empty:
                crosswalks.append(
                    (
                        cong,
                        sub,
                        eavs_co_22,
                        "county_fips_2022",
                        "cd_geoid",
                        "afact_county_to_cd",
                        WEIGHT_BASIS_POP_2020_GEOCORR,
                    )
                )
                covered_congresses.add(cong)

    if 119 not in covered_congresses:
        cd119_22 = tracker.load_first("cd119_county_2022", ("rel2020_cd119_county_2022*.parquet",))
        if cd119_22 is not None and not cd119_22.empty:
            crosswalks.append(
                (
                    119,
                    cd119_22,
                    eavs_co_22,
                    "county_fips_2022",
                    "cd_geoid_119",
                    "county_land_share_in_cd",
                    WEIGHT_BASIS_AREALAND_2020_FALLBACK,
                )
            )
            covered_congresses.add(119)
        else:
            cd119_20 = tracker.load_first(
                "cd119_county_2020", ("rel2020_cd119_county_2020*.parquet",)
            )
            if cd119_20 is not None and not cd119_20.empty:
                crosswalks.append(
                    (
                        119,
                        cd119_20,
                        eavs_co_20,
                        "county_fips_2020",
                        "cd_geoid",
                        "county_land_share_in_cd",
                        WEIGHT_BASIS_AREALAND_2020_FALLBACK,
                    )
                )
                covered_congresses.add(119)

    if 118 not in covered_congresses:
        cd118_20 = tracker.load_first("cd118_county_2020", ("rel2020_cd118_county_2020*.parquet",))
        if cd118_20 is not None and not cd118_20.empty:
            crosswalks.append(
                (
                    118,
                    cd118_20,
                    eavs_co_20,
                    "county_fips_2020",
                    "cd_geoid",
                    "county_land_share_in_cd",
                    WEIGHT_BASIS_AREALAND_2020_FALLBACK,
                )
            )
            covered_congresses.add(118)

    county_name_lookup = _build_county_name_lookup(
        [(cw, co_c) for _, cw, _, co_c, _, _, _ in crosswalks]
    )
    co_cvr, st_cvr, direct_cd_cvr = _collect_open_cvr_summaries(
        tracker, county_name_lookup=county_name_lookup
    )

    # Build sub-county EAVS VCU spine for direct VCU->CD block-VAP rollups in New England &
    # Wisconsin (CT, MA, ME, NH, RI, WI); only load dim_vcu_jurisdiction when VCU rows & CD
    # crosswalks are actually present (preserving single-read eavs_geo_bridge projection!).
    _err_idx_m8 = _load_errata_index()
    eavs_vcu = pd.DataFrame(
        columns=[
            "Year",
            "State_Abbr",
            "canonical_geo_id",
            "_mart3_errata_excl",
            *[f"eavs_{c}" for c in mart8_num_cols],
        ]
    )
    if not ts_st_valid.empty and "canonical_geo_id" in ts_st_valid.columns:
        vcu_rows = ts_st_valid.loc[
            ts_st_valid["State_Abbr"].isin(_VCU_CD_STATES) & ts_st_valid["canonical_geo_id"].notna()
        ].copy()
        if "geo_resolution" in vcu_rows.columns:
            res_low = vcu_rows["geo_resolution"].astype("string").str.strip().str.lower()
            vcu_rows = vcu_rows.loc[
                res_low.isin({"municipality_single_county", "multi_county", "municipal_board"})
            ].copy()
        if not vcu_rows.empty:
            vcu_rows["canonical_geo_id"] = vcu_rows["canonical_geo_id"].astype("string").str.strip()
            if _err_idx_m8.mart3_mask_juris_fips10 and "FIPSCode" in vcu_rows.columns:
                v_yr_m8 = pd.to_numeric(vcu_rows["Year"], errors="coerce").tolist()
                v_st_m8 = vcu_rows["State_Abbr"].astype("string").str.upper().tolist()
                v_fp_m8 = vcu_rows["FIPSCode"].astype("string").str.strip().tolist()
                vcu_rows["_mart3_errata_excl"] = np.array(
                    [
                        (
                            pd.notna(y_v)
                            and pd.notna(s_v)
                            and pd.notna(f_v)
                            and (int(y_v), str(s_v), str(f_v))
                            in _err_idx_m8.mart3_mask_juris_fips10
                        )
                        for y_v, s_v, f_v in zip(v_yr_m8, v_st_m8, v_fp_m8, strict=True)
                    ],
                    dtype=bool,
                )
            else:
                vcu_rows["_mart3_errata_excl"] = False
            eavs_vcu = vcu_rows.groupby(
                ["Year", "State_Abbr", "canonical_geo_id"], as_index=False, sort=True
            ).agg(
                _mart3_errata_excl=("_mart3_errata_excl", "any"),
                **{f"eavs_{c}": (c, _sum_min1) for c in mart8_num_cols},
            )
            eavs_vcu["Year"] = eavs_vcu["Year"].astype("int64")

    dim_vcu_df = pd.DataFrame()
    ct_town_bridge: pd.DataFrame | None = None
    cousub_cd_df: pd.DataFrame | None = None
    if crosswalks and not eavs_vcu.empty:
        dim_vcu_pq = default_dimensions_dir(base) / "dim_vcu_jurisdiction.parquet"
        if dim_vcu_pq.is_file():
            try:
                dim_vcu_df = pd.read_parquet(dim_vcu_pq)
            except Exception:
                dim_vcu_df = pd.DataFrame()
        if dim_vcu_df.empty:
            try:
                dim_vcu_df = build_dim_vcu_jurisdiction(base, extra_roots=extra_roots)
            except Exception:
                dim_vcu_df = pd.DataFrame()
        ct_br_hits = tracker.find_all(("ct_town_planning_crosswalk*.parquet",))
        if ct_br_hits:
            ct_town_bridge = tracker._read_and_record("ct_town_planning_crosswalk", ct_br_hits[-1])
        cousub_hits = tracker.find_all(("*cd119*cousub*.parquet",))
        if cousub_hits:
            cousub_cd_df = tracker._read_and_record("rel2020_cd119_cousub", cousub_hits[-1])

    # Stream Wave 6 + QA-certified Wave 7-B precinct spines state-by-state (bounded RAM + BEF CD120)
    (
        county_precinct_spine,
        case_a_cw_by_yr_cong,
        direct_spine_by_yr_cong,
        vcu_cw_by_yr_cong,
        w7_warn_states,
        w7_gated_states,
    ) = _collect_certified_precinct_spine_summaries(
        tracker,
        dim_vcu_df=dim_vcu_df,
        ct_town_bridge=ct_town_bridge,
        cousub_cd_df=cousub_cd_df,
    )

    metric_specs: tuple[tuple[str, str, str], ...] = (
        ("mail_rejection_rate", "eavs_mail_rej_tot", "eavs_mail_ret"),
        ("provisional_rejection_rate", "eavs_prov_rej", "eavs_prov_tot"),
        ("purge_rate", "eavs_remov_tot", "eavs_regist_tot"),
        ("turnout_rate_registered", "eavs_turnout_tot", "eavs_regist_tot"),
    )

    rollup_frames: list[pd.DataFrame] = []
    cvr_candidate_frames: list[pd.DataFrame] = []
    state_congresses: dict[str, set[int]] = {}
    for congress, cw_df, spine_df, cw_county_col, cw_cd_col, cw_share_col, cw_basis in crosswalks:
        if (
            spine_df.empty
            and eavs_state_totals.empty
            and co_cvr.empty
            and st_cvr.empty
            and direct_cd_cvr.empty
        ):
            continue
        cw_clean, r_co, r_cd, r_share, r_basis = resolve_cd_crosswalk_weights(
            cw_df,
            county_col=cw_county_col,
            cd_col=cw_cd_col,
            county_share_col=cw_share_col,
            weight_basis=cw_basis,
        )
        if cw_clean.empty:
            continue

        # Identify single-CD at-large states (e.g. AK -> 0200, DE -> 1000) and valid CDs.
        valid_cds = set(cw_clean[r_cd].astype("string").str.strip().str.zfill(4).dropna().tolist())
        cw_st_vals = (
            _safe_state_col(cw_clean)
            if "State_Abbr" in cw_clean.columns
            else cw_clean[r_cd]
            .astype("string")
            .str.strip()
            .str.zfill(4)
            .str.slice(0, 2)
            .map(STATE_FIPS_TO_ABBR)
        )
        for st_val in cw_st_vals.dropna().astype(str).unique().tolist():
            state_congresses.setdefault(st_val, set()).add(int(congress))
        at_large_cd_by_st: dict[str, str] = {}
        if "State_Abbr" in cw_clean.columns and r_cd in cw_clean.columns:
            cw_st_cd = cw_clean.loc[:, ["State_Abbr", r_cd]].dropna().copy()
            cw_st_cd["State_Abbr"] = _safe_state_col(cw_st_cd)
            cw_st_cd[r_cd] = cw_st_cd[r_cd].astype("string").str.strip().str.zfill(4)
            for st_key, grp_cd in cw_st_cd.dropna().groupby("State_Abbr"):
                uniq_cds = grp_cd[r_cd].unique().tolist()
                if len(uniq_cds) == 1:
                    at_large_cd_by_st[str(st_key)] = str(uniq_cds[0])

        cd_cvr_full = _bridge_cvr_to_cd(
            co_cvr,
            cw_clean,
            county_col=r_co,
            cd_col=r_cd,
            county_share_col=r_share,
            weight_basis=r_basis,
        )
        direct_cd_in_cong = (
            direct_cd_cvr.loc[direct_cd_cvr["cd_geoid"].isin(valid_cds)].copy()
            if not direct_cd_cvr.empty
            else pd.DataFrame()
        )

        # Restrict state-level CVRs strictly to single-CD at-large states to prevent multi-CD smear.
        st_cvr_at_large = pd.DataFrame()
        if not st_cvr.empty and at_large_cd_by_st:
            al_sub = st_cvr.loc[st_cvr["State_Abbr"].isin(at_large_cd_by_st.keys())].copy()
            if not al_sub.empty:
                al_sub["cd_geoid"] = al_sub["State_Abbr"].map(at_large_cd_by_st)
                st_cvr_at_large = al_sub
        all_years = sorted(
            set(spine_df["Year"].dropna().astype(int).tolist())
            | set(eavs_state_totals["Year"].dropna().astype(int).tolist())
        )
        # Precompute county sets per CD on cw_clean for CD-level Case A completeness guards.
        cw_cd_norm_series = cw_clean[r_cd].astype("string").str.strip().str.zfill(4)
        cw_counties_by_cd: dict[str, set[str]] = {}
        if r_co == "county_fips_2022":
            cw_co_norm = normalize_county_fips(cw_clean[r_co])
            for cd_k, co_k in zip(cw_cd_norm_series.tolist(), cw_co_norm.tolist(), strict=True):
                if pd.notna(cd_k) and pd.notna(co_k):
                    cw_counties_by_cd.setdefault(str(cd_k), set()).add(str(co_k))

        for yr in all_years:
            yr_co = (
                spine_df.loc[spine_df["Year"] == yr]
                if not spine_df.empty
                else pd.DataFrame(columns=spine_df.columns)
            )
            yr_st = (
                eavs_state_totals.loc[eavs_state_totals["Year"] == yr]
                if not eavs_state_totals.empty
                else pd.DataFrame(columns=eavs_state_totals.columns)
            )
            yr_vcu = (
                eavs_vcu.loc[eavs_vcu["Year"] == yr]
                if not eavs_vcu.empty
                else pd.DataFrame(columns=eavs_vcu.columns)
            )
            # Resolve VCU->CD block-VAP weights for this (yr, congress), falling back to 2024
            # (or latest available) VCU weights on the same Congress when >=95% of CD VAP
            # resolves to yr_vcu (so county-only years like 2006 keep county grain cleanly).
            vcu_cw_yr = vcu_cw_by_yr_cong.get((yr, congress), pd.DataFrame())
            if vcu_cw_yr.empty:
                vcu_cw_yr = vcu_cw_by_yr_cong.get((2024, congress), pd.DataFrame())
            if vcu_cw_yr.empty:
                cong_vcu_yrs = sorted(y_k for (y_k, c_k) in vcu_cw_by_yr_cong if c_k == congress)
                if cong_vcu_yrs:
                    vcu_cw_yr = vcu_cw_by_yr_cong[(cong_vcu_yrs[-1], congress)]
            vcu_eligible_cds: set[str] = set()
            if not vcu_cw_yr.empty and not yr_vcu.empty:
                yr_vcu_ids = set(yr_vcu["canonical_geo_id"].dropna().astype(str).tolist())
                if yr_vcu_ids:
                    vcu_chk = vcu_cw_yr.loc[
                        vcu_cw_yr["cd_geoid"].astype(str).isin(valid_cds)
                    ].copy()
                    if not vcu_chk.empty:
                        vcu_chk["_vap"] = _num_series(vcu_chk, "vap20").fillna(0.0).clip(lower=0.0)
                        vcu_chk["_res_vap"] = np.where(
                            vcu_chk["canonical_geo_id"].astype(str).isin(yr_vcu_ids),
                            vcu_chk["_vap"],
                            0.0,
                        )
                        cd_cov = vcu_chk.groupby("cd_geoid", as_index=False).agg(
                            _tot=("_vap", "sum"), _res=("_res_vap", "sum")
                        )
                        for cd_k, tot_v, res_v in zip(
                            cd_cov["cd_geoid"].astype(str).tolist(),
                            cd_cov["_tot"].tolist(),
                            cd_cov["_res"].tolist(),
                            strict=True,
                        ):
                            if tot_v > 0.0 and (res_v / tot_v) >= 0.95:
                                vcu_eligible_cds.add(cd_k)

            # Determine Case A (direct block-to-CD VAP weights) with CD-level county completeness
            # guard so CDs with a county missing from pbw stay honestly on cw_clean (zero silent
            # county drops!) vs Case B (county-level precinct spine with strict split-CD masking).
            case_a_cw = pd.DataFrame()
            case_a_complete_cds: set[str] = set()
            direct_cd_spine = pd.DataFrame()
            case_b_cd_spine = pd.DataFrame()
            raw_case_a = case_a_cw_by_yr_cong.get((yr, congress), pd.DataFrame())
            raw_direct_spine = direct_spine_by_yr_cong.get((yr, congress), pd.DataFrame())
            if not raw_case_a.empty and r_co == "county_fips_2022":
                obs_by_cd: dict[str, set[str]] = {}
                for cd_k, co_k in zip(
                    raw_case_a["cd_geoid"].astype("string").tolist(),
                    normalize_county_fips(raw_case_a["county_fips_2022"]).tolist(),
                    strict=True,
                ):
                    if pd.notna(cd_k) and pd.notna(co_k):
                        obs_by_cd.setdefault(str(cd_k), set()).add(str(co_k))
                case_a_complete_cds = {
                    cd_k
                    for cd_k, obs_cos in obs_by_cd.items()
                    if (cd_k not in cw_counties_by_cd) or cw_counties_by_cd[cd_k].issubset(obs_cos)
                }
                if case_a_complete_cds:
                    case_a_cw = raw_case_a.loc[
                        raw_case_a["cd_geoid"].astype(str).isin(case_a_complete_cds)
                    ].copy()
                    if not raw_direct_spine.empty:
                        direct_cd_spine = raw_direct_spine.loc[
                            raw_direct_spine["cd_geoid"].astype(str).isin(case_a_complete_cds)
                        ].copy()
            if not county_precinct_spine.empty:
                co_sp_yr = county_precinct_spine.loc[county_precinct_spine["Year"] == yr]
                if not co_sp_yr.empty:
                    case_b_cd_spine = _bridge_county_precinct_spine_to_cd_case_b(
                        co_sp_yr, cw_clean, r_co=r_co, r_cd=r_cd, r_basis=r_basis
                    )
                    if not direct_cd_spine.empty and not case_b_cd_spine.empty:
                        direct_cds = set(direct_cd_spine["cd_geoid"].dropna().astype(str).tolist())
                        case_b_cd_spine = case_b_cd_spine.loc[
                            ~case_b_cd_spine["cd_geoid"].astype(str).isin(direct_cds)
                        ].copy()

            for metric_label, num_col, den_col in metric_specs:
                manski_parts: list[pd.DataFrame] = []
                vcu_emitted_cds: set[str] = set()
                if vcu_eligible_cds and not yr_vcu.empty:
                    v_num = _num_series(yr_vcu, num_col)
                    v_den = _num_series(yr_vcu, den_col)
                    # Retain verified-zero units (den == 0 and num == 0) as observed zero
                    # contributions so low-volume metrics (e.g. WI/CT/MA provisional ballots)
                    # do not misclassify zero-ballot towns as missing data.
                    v_valid = (
                        v_num.notna()
                        & v_den.notna()
                        & (v_den >= 0.0)
                        & (v_num >= 0.0)
                        & (v_num <= v_den)
                    )
                    if metric_label == "purge_rate" and "_mart3_errata_excl" in yr_vcu.columns:
                        v_valid = v_valid & (~yr_vcu["_mart3_errata_excl"].fillna(False))
                    sub_vcu_valid = yr_vcu.loc[
                        v_valid, ["canonical_geo_id", num_col, den_col]
                    ].copy()
                    if not sub_vcu_valid.empty:
                        vcu_cw_elig = vcu_cw_yr.loc[
                            vcu_cw_yr["cd_geoid"].astype(str).isin(vcu_eligible_cds)
                        ].copy()
                        manski_vcu = aggregate_geo_to_cd_manski(
                            sub_vcu_valid,
                            vcu_cw_elig,
                            metric_col=num_col,
                            denom_col=den_col,
                            geo_col="canonical_geo_id",
                            cd_col="cd_geoid",
                            geo_share_col="geo_to_cd_vap_share",
                            weight_basis=WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
                            cd_aggregation_grain="vcu_town",
                        )
                        if not manski_vcu.empty:
                            vcu_emitted_cds = set(manski_vcu["cd_geoid"].astype(str).tolist())
                            manski_parts.append(manski_vcu)

                def _tag_county_grain(part: pd.DataFrame) -> pd.DataFrame:
                    out_p = part.copy()
                    out_p["cd_aggregation_grain"] = "county"
                    out_p["vcu_unit_count"] = pd.Series(pd.NA, index=out_p.index, dtype="Int64")
                    out_p["das_small_area_risk_flag"] = pd.Series(
                        pd.NA, index=out_p.index, dtype="boolean"
                    )
                    return out_p

                if not yr_co.empty:
                    num_s = _num_series(yr_co, num_col)
                    den_s = _num_series(yr_co, den_col)
                    # Guard against upstream EAVS binomial anomalies (N > D) before Manski bounds,
                    # while preserving verified-zero counties (D == 0 and N == 0) as observed.
                    valid_mask = (
                        num_s.notna()
                        & den_s.notna()
                        & (den_s >= 0.0)
                        & (num_s >= 0.0)
                        & (num_s <= den_s)
                    )
                    sub_valid = yr_co.loc[valid_mask, [r_co, num_col, den_col]].copy()
                    if not sub_valid.empty:
                        case_a_rem_cds = case_a_complete_cds - vcu_emitted_cds
                        if not case_a_cw.empty and case_a_rem_cds:
                            cw_non_a = cw_clean.loc[
                                ~cw_cd_norm_series.isin(case_a_rem_cds | vcu_emitted_cds)
                            ]
                            if not cw_non_a.empty:
                                manski_non_a = aggregate_county_to_cd_manski(
                                    sub_valid,
                                    cw_non_a,
                                    metric_col=num_col,
                                    denom_col=den_col,
                                    county_col=r_co,
                                    cd_col=r_cd,
                                    county_share_col=r_share,
                                    weight_basis=r_basis,
                                )
                                if not manski_non_a.empty:
                                    manski_parts.append(_tag_county_grain(manski_non_a))
                            case_a_cw_rem = case_a_cw.loc[
                                case_a_cw["cd_geoid"].astype(str).isin(case_a_rem_cds)
                            ]
                            if not case_a_cw_rem.empty:
                                manski_a = aggregate_county_to_cd_manski(
                                    sub_valid,
                                    case_a_cw_rem,
                                    metric_col=num_col,
                                    denom_col=den_col,
                                    county_col="county_fips_2022",
                                    cd_col="cd_geoid",
                                    county_share_col="county_vap_share_in_cd",
                                    weight_basis=WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
                                )
                                if not manski_a.empty:
                                    manski_parts.append(_tag_county_grain(manski_a))
                        else:
                            cw_rem = (
                                cw_clean.loc[~cw_cd_norm_series.isin(vcu_emitted_cds)]
                                if vcu_emitted_cds
                                else cw_clean
                            )
                            if not cw_rem.empty:
                                manski_co = aggregate_county_to_cd_manski(
                                    sub_valid,
                                    cw_rem,
                                    metric_col=num_col,
                                    denom_col=den_col,
                                    county_col=r_co,
                                    cd_col=r_cd,
                                    county_share_col=r_share,
                                    weight_basis=r_basis,
                                )
                                if not manski_co.empty:
                                    manski_parts.append(_tag_county_grain(manski_co))

                emitted_cds = (
                    set(
                        pd.concat(
                            [p["cd_geoid"].astype(str) for p in manski_parts], ignore_index=True
                        ).tolist()
                    )
                    if manski_parts
                    else set()
                )
                # Exact at-large CD rows for statewide EAVS reporters (e.g. AK -> 0200).
                if at_large_cd_by_st and not yr_st.empty:
                    al_rows: list[dict[str, Any]] = []
                    for rec in yr_st.to_dict(orient="records"):
                        st_val = str(rec["State_Abbr"])
                        al_cd = at_large_cd_by_st.get(st_val)
                        if not al_cd or al_cd in emitted_cds:
                            continue
                        n_val = rec.get(num_col)
                        d_val = rec.get(den_col)
                        if (
                            n_val is None
                            or d_val is None
                            or pd.isna(n_val)
                            or pd.isna(d_val)
                            or float(d_val) <= 0.0
                            or float(n_val) < 0.0
                            or float(n_val) > float(d_val)
                        ):
                            continue
                        rate = float(n_val) / float(d_val)
                        al_rows.append(
                            {
                                "cd_geoid": al_cd,
                                "State_Abbr": st_val,
                                "metric_name": metric_label,
                                "aggregation_mode": "statewide_at_large",
                                "weight_basis": WEIGHT_BASIS_STATEWIDE_AT_LARGE,
                                "n_counties_total": 1,
                                "n_unsplit_counties": 1,
                                "n_split_counties": 0,
                                "exact_share": 1.0,
                                "has_split_counties": False,
                                "requires_manski_bounds": False,
                                "cd_metric_lower": rate,
                                "cd_metric_weighted_est": rate,
                                "cd_metric_upper": rate,
                                "manski_bound_width": 0.0,
                                "cd_denom_weighted_est": float(d_val),
                                "cd_metric_point_safe": rate,
                                "cd_aggregation_grain": "statewide_at_large",
                                "vcu_unit_count": pd.NA,
                                "das_small_area_risk_flag": pd.NA,
                            }
                        )
                    if al_rows:
                        manski_parts.append(pd.DataFrame(al_rows))

                if not manski_parts:
                    continue
                if len(manski_parts) == 1:
                    manski = manski_parts[0].copy()
                else:
                    manski = pa.concat_tables(
                        [
                            pa.Table.from_pandas(
                                apply_arrow_schema(part, MANSKI_GEO_AGG_SCHEMA),
                                schema=MANSKI_GEO_AGG_SCHEMA,
                                preserve_index=False,
                            )
                            for part in manski_parts
                        ]
                    ).to_pandas()
                manski["Year"] = int(yr)
                manski["congress"] = int(congress)
                manski["metric_name"] = metric_label

                # Attach precinct-block spine diagnostics: coalesce Case A (direct block-to-CD)
                # over Case B (county-to-CD with split-CD ecological-fallacy masking) by cd_geoid.
                if not direct_cd_spine.empty:
                    manski = _left_merge_unique(manski, direct_cd_spine, on=("cd_geoid",))
                if not case_b_cd_spine.empty:
                    manski = _left_merge_unique(manski, case_b_cd_spine, on=("cd_geoid",))
                    already_a = (
                        manski["precinct_spine_join_level"].notna()
                        if "precinct_spine_join_level" in manski.columns
                        else pd.Series(False, index=manski.index)
                    )
                    has_sp = (~already_a) & manski["_ps_weight_basis"].notna()
                    # Gate Case B exactness strictly on CD boundary geometry & spine coverage
                    # (never on EAVS metric-level exact_share, which varies when an EAVS metric
                    # like provisional_rejection_rate has zero denominator in an unsplit county).
                    ex_ok = (
                        has_sp
                        & (~_bool_series(manski, "has_split_counties"))
                        & _bool_series(manski, "_ps_full_county_cov")
                    )
                    split_masked = has_sp & (~ex_ok)
                    jl_b = pd.Series(pd.NA, index=manski.index, dtype="string")
                    jl_b = jl_b.mask(ex_ok, "county_exact_cd_only")
                    jl_b = jl_b.mask(split_masked, "county_split_masked")
                    if "precinct_spine_join_level" not in manski.columns:
                        manski["precinct_spine_join_level"] = jl_b
                        manski["precinct_spine_weight_basis"] = manski["_ps_weight_basis"]
                        manski["precinct_spine_canonical_count"] = manski[
                            "_ps_canonical_count"
                        ].where(ex_ok, np.nan)
                        manski["precinct_spine_geographic_votes"] = manski["_ps_geo_votes"].where(
                            ex_ok, np.nan
                        )
                        manski["precinct_spine_nongeo_vote_share"] = manski[
                            "_ps_nongeo_share"
                        ].where(ex_ok, np.nan)
                        manski["precinct_spine_block_vap_2020"] = manski["_ps_block_vap"].where(
                            ex_ok, np.nan
                        )
                        manski["precinct_spine_das_small_area_share"] = manski[
                            "_ps_das_share"
                        ].where(ex_ok, np.nan)
                        manski["precinct_spine_race_taxonomy_vintage"] = manski["_ps_race_vintage"]
                    else:
                        manski["precinct_spine_join_level"] = (
                            manski["precinct_spine_join_level"]
                            .astype("string")
                            .where(~has_sp, jl_b)
                        )
                        manski["precinct_spine_weight_basis"] = (
                            manski["precinct_spine_weight_basis"]
                            .astype("string")
                            .where(~has_sp, manski["_ps_weight_basis"].astype("string"))
                        )
                        manski["precinct_spine_race_taxonomy_vintage"] = (
                            manski["precinct_spine_race_taxonomy_vintage"]
                            .astype("string")
                            .where(~has_sp, manski["_ps_race_vintage"].astype("string"))
                        )
                        for dst_c, src_c in (
                            ("precinct_spine_canonical_count", "_ps_canonical_count"),
                            ("precinct_spine_geographic_votes", "_ps_geo_votes"),
                            ("precinct_spine_nongeo_vote_share", "_ps_nongeo_share"),
                            ("precinct_spine_block_vap_2020", "_ps_block_vap"),
                            ("precinct_spine_das_small_area_share", "_ps_das_share"),
                        ):
                            cur_s = (
                                manski[dst_c]
                                if dst_c in manski.columns
                                else pd.Series(np.nan, index=manski.index, dtype="float64")
                            )
                            manski[dst_c] = cur_s.where(~ex_ok, manski[src_c])
                    manski = manski.drop(
                        columns=[
                            "_ps_full_county_cov",
                            "_ps_weight_basis",
                            "_ps_canonical_count",
                            "_ps_geo_votes",
                            "_ps_nongeo_share",
                            "_ps_block_vap",
                            "_ps_das_share",
                            "_ps_race_vintage",
                        ],
                        errors="ignore",
                    )

                # Attach explicit QA certification status (PASS for certified Wave 6 + Wave 7-B;
                # WARN_DRIFT / GATED masked honestly with NULL numeric spine columns on Year==2024).
                has_certified_spine = (
                    manski["precinct_spine_join_level"].notna()
                    if "precinct_spine_join_level" in manski.columns
                    else pd.Series(False, index=manski.index)
                )
                qa_status_s = pd.Series(pd.NA, index=manski.index, dtype="string")
                qa_status_s = qa_status_s.mask(has_certified_spine, "PASS")
                if int(yr) == 2024 and (w7_warn_states or w7_gated_states):
                    st_col = (
                        clean_opt_str(manski["State_Abbr"]).str.upper()
                        if "State_Abbr" in manski.columns
                        else manski["cd_geoid"]
                        .astype("string")
                        .str.slice(0, 2)
                        .map(STATE_FIPS_TO_ABBR)
                    )
                    warn_mask = ((~has_certified_spine) & st_col.isin(w7_warn_states)).fillna(False)
                    gated_mask = ((~has_certified_spine) & st_col.isin(w7_gated_states)).fillna(
                        False
                    )
                    if warn_mask.any() or gated_mask.any():
                        if "precinct_spine_join_level" not in manski.columns:
                            manski["precinct_spine_join_level"] = pd.Series(
                                pd.NA, index=manski.index, dtype="string"
                            )
                        jl_cur = manski["precinct_spine_join_level"].astype("string")
                        jl_cur = jl_cur.mask(warn_mask, "qa_warn_drift_masked")
                        jl_cur = jl_cur.mask(gated_mask, "qa_gated_masked")
                        manski["precinct_spine_join_level"] = jl_cur
                        qa_status_s = qa_status_s.mask(warn_mask, "WARN_DRIFT")
                        qa_status_s = qa_status_s.mask(gated_mask, "GATED")
                manski["precinct_spine_qa_status"] = qa_status_s
                rollup_frames.append(manski)

        # Emit dedicated CVR-forensics rows (metric_name == 'cvr_forensics_only') for ALL CVR
        # years (both EAVS and non-EAVS cycles), then deduplicate across Congresses below so
        # every (Year, cd_geoid) carries CVR counts on strictly ONE canonical row (zero 4x/12x dup).
        cong_cvr_parts: list[pd.DataFrame] = []
        if not cd_cvr_full.empty:
            cd_part = cd_cvr_full.copy()
            cd_part["State_Abbr"] = normalize_state_abbr(
                cd_part["cd_geoid"].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
            )
            cd_part["congress"] = int(congress)
            cd_part["metric_name"] = "cvr_forensics_only"
            cd_part["aggregation_mode"] = "cvr_only"
            cd_part["weight_basis"] = r_basis
            cd_part["cd_aggregation_grain"] = "county"
            cd_part["vcu_unit_count"] = pd.NA
            cd_part["das_small_area_risk_flag"] = pd.NA
            cd_part["n_counties_total"] = cd_part["_cvr_n_total"]
            cd_part["n_unsplit_counties"] = cd_part["_cvr_n_unsplit"]
            cd_part["n_split_counties"] = cd_part["_cvr_n_split"]
            cd_part["exact_share"] = cd_part["_cvr_exact_share"]
            cd_part["cvr_observed_vap_share"] = cd_part["_cvr_observed_vap_share"]
            cd_part["has_split_counties"] = cd_part["_cvr_has_split"]
            cd_part["requires_manski_bounds"] = cd_part["_cvr_requires_manski"]
            cd_part = cd_part.drop(
                columns=[
                    "_cvr_n_total",
                    "_cvr_n_unsplit",
                    "_cvr_n_split",
                    "_cvr_exact_share",
                    "_cvr_observed_vap_share",
                    "_cvr_has_split",
                    "_cvr_requires_manski",
                ]
            )
            cong_cvr_parts.append(cd_part)
        if not direct_cd_in_cong.empty:
            dir_part = direct_cd_in_cong.copy()
            dir_part["congress"] = int(congress)
            dir_part["metric_name"] = "cvr_forensics_only"
            dir_part["aggregation_mode"] = "cvr_only"
            dir_part["weight_basis"] = _WEIGHT_BASIS_DIRECT_CD_CITY_SCOPED
            dir_part["cd_aggregation_grain"] = "precinct"
            dir_part["vcu_unit_count"] = pd.NA
            dir_part["das_small_area_risk_flag"] = pd.NA
            dir_part["n_counties_total"] = 1
            dir_part["n_unsplit_counties"] = 1
            dir_part["n_split_counties"] = 0
            dir_part["exact_share"] = 1.0
            dir_part["cvr_observed_vap_share"] = 1.0
            dir_part["has_split_counties"] = False
            dir_part["requires_manski_bounds"] = False
            cong_cvr_parts.append(dir_part)
        if cong_cvr_parts:
            combined_cd_cvr = pd.concat(cong_cvr_parts, ignore_index=True)
            if combined_cd_cvr.duplicated(subset=["Year", "cd_geoid"]).any():
                # Sum overlapping county-bridged + direct-CD counts (e.g., MN-05) cleanly.
                combined_cd_cvr = _agg_cvr_with_strict_uo(
                    combined_cd_cvr,
                    ["Year", "congress", "cd_geoid", "metric_name"],
                    under_col="cvr_undervotes",
                    over_col="cvr_overvotes",
                    resid_col="cvr_residual_votes",
                    extra_aggs={
                        "State_Abbr": ("State_Abbr", "first"),
                        "aggregation_mode": ("aggregation_mode", "first"),
                        "weight_basis": ("weight_basis", "first"),
                        "cd_aggregation_grain": ("cd_aggregation_grain", "first"),
                        "vcu_unit_count": ("vcu_unit_count", "first"),
                        "das_small_area_risk_flag": ("das_small_area_risk_flag", "first"),
                        "n_counties_total": ("n_counties_total", "first"),
                        "n_unsplit_counties": ("n_unsplit_counties", "first"),
                        "n_split_counties": ("n_split_counties", "first"),
                        "exact_share": ("exact_share", "first"),
                        "cvr_observed_vap_share": ("cvr_observed_vap_share", "max"),
                        "has_split_counties": ("has_split_counties", "first"),
                        "requires_manski_bounds": ("requires_manski_bounds", "first"),
                        "cvr_ballot_contest_evaluations": (
                            "cvr_ballot_contest_evaluations",
                            _sum_min1,
                        ),
                        "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                        "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                        "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                        "cvr_sources": ("cvr_sources", _merge_source_tokens),
                    },
                )
            cvr_candidate_frames.append(combined_cd_cvr)
        if not st_cvr_at_large.empty:
            existing_keys = (
                set(
                    zip(
                        combined_cd_cvr["Year"].astype(int).tolist(),
                        combined_cd_cvr["cd_geoid"].astype(str).tolist(),
                        strict=True,
                    )
                )
                if cong_cvr_parts
                else set()
            )
            st_part = st_cvr_at_large.copy()
            if existing_keys:
                keep_st = [
                    (int(y), str(c)) not in existing_keys
                    for y, c in zip(
                        st_part["Year"].astype(int).tolist(),
                        st_part["cd_geoid"].astype(str).tolist(),
                        strict=True,
                    )
                ]
                st_part = st_part.loc[keep_st].copy()
            if not st_part.empty:
                st_part["congress"] = int(congress)
                st_part["metric_name"] = "cvr_forensics_only"
                st_part["aggregation_mode"] = "cvr_only"
                st_part["weight_basis"] = WEIGHT_BASIS_STATEWIDE_AT_LARGE
                st_part["cd_aggregation_grain"] = "statewide_at_large"
                st_part["vcu_unit_count"] = pd.NA
                st_part["das_small_area_risk_flag"] = pd.NA
                st_part["n_counties_total"] = 1
                st_part["n_unsplit_counties"] = 1
                st_part["n_split_counties"] = 0
                st_part["exact_share"] = 1.0
                st_part["cvr_observed_vap_share"] = 1.0
                st_part["has_split_counties"] = False
                st_part["requires_manski_bounds"] = False
                cvr_candidate_frames.append(st_part)

    if cvr_candidate_frames:
        cvr_all = pd.concat(cvr_candidate_frames, ignore_index=True)
        cvr_all["_yr_int"] = pd.to_numeric(cvr_all["Year"], errors="coerce").astype("Int64")
        cvr_all["_cong_int"] = pd.to_numeric(cvr_all["congress"], errors="coerce").astype("Int64")
        cvr_all["_st_up"] = (
            clean_opt_str(cvr_all["State_Abbr"]).str.upper()
            if "State_Abbr" in cvr_all.columns
            else cvr_all["cd_geoid"].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
        )
        # Gate CVR rows strictly to each (Year, State_Abbr)'s canonical Congress across all
        # available crosswalks and forbid Year < 2026 CVRs from ever landing on CD120+.
        target_cong_by_ys: dict[tuple[int, str], int | None] = {}
        for (yr_k, st_k), grp_ys in cvr_all.groupby(["_yr_int", "_st_up"], sort=False):
            st_avail = state_congresses.get(str(st_k), set())
            avail_c = (
                sorted(st_avail) if st_avail else grp_ys["_cong_int"].dropna().astype(int).tolist()
            )
            target_cong_by_ys[(int(yr_k), str(st_k))] = _canonical_cvr_congress(int(yr_k), avail_c)
        keep_ys_cong = [
            (
                pd.notna(y_v)
                and pd.notna(s_v)
                and pd.notna(c_v)
                and target_cong_by_ys.get((int(y_v), str(s_v))) is not None
                and int(c_v) == target_cong_by_ys.get((int(y_v), str(s_v)))
            )
            for y_v, s_v, c_v in zip(
                cvr_all["_yr_int"].tolist(),
                cvr_all["_st_up"].tolist(),
                cvr_all["_cong_int"].tolist(),
                strict=True,
            )
        ]
        cvr_all = cvr_all.loc[keep_ys_cong].copy()
        # Keep strictly ONE canonical Congress row per (Year, cd_geoid) so summing CVR counts
        # across mart_8 never double-counts across Congress boundaries!
        chosen_indices: list[int] = []
        for (yr_k, _cd_k), grp in cvr_all.groupby(["_yr_int", "cd_geoid"], sort=True):
            avail_c = grp["_cong_int"].dropna().astype(int).tolist()
            target_c = _canonical_cvr_congress(int(yr_k), avail_c)
            if target_c is None:
                continue
            match_rows = grp.loc[grp["_cong_int"] == target_c]
            if not match_rows.empty:
                chosen_indices.append(int(match_rows.index[0]))
        if chosen_indices:
            cvr_canonical = (
                cvr_all.loc[sorted(chosen_indices)]
                .drop(columns=["_yr_int", "_cong_int", "_st_up"], errors="ignore")
                .reset_index(drop=True)
            )
            rollup_frames.append(cvr_canonical)

    if rollup_frames:
        non_empty_rollups = [rf for rf in rollup_frames if not rf.empty]
        if len(non_empty_rollups) == 1:
            df = non_empty_rollups[0].reset_index(drop=True).copy()
        elif non_empty_rollups:
            present_cols: set[str] = set()
            for rf in non_empty_rollups:
                present_cols.update(rf.columns.tolist())
            sub_schema = pa.schema([f for f in MART_8_SCHEMA if f.name in present_cols])
            df = pa.concat_tables(
                [
                    pa.Table.from_pandas(
                        apply_arrow_schema(rf, sub_schema),
                        schema=sub_schema,
                        preserve_index=False,
                    )
                    for rf in non_empty_rollups
                ]
            ).to_pandas()
        else:
            df = pd.DataFrame()
    else:
        # Graceful fallback when no CD crosswalk Parquet is staged: emit state-level CVR summary.
        fb_frames: list[pd.DataFrame] = []
        if not st_cvr.empty:
            fb_frames.append(st_cvr)
        if not co_cvr.empty:
            co_to_st = _agg_cvr_with_strict_uo(
                co_cvr,
                ["Year", "State_Abbr"],
                under_col="cvr_undervotes",
                over_col="cvr_overvotes",
                resid_col="cvr_residual_votes",
                extra_aggs={
                    "cvr_ballot_contest_evaluations": (
                        "cvr_ballot_contest_evaluations",
                        _sum_min1,
                    ),
                    "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                    "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                    "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                    "cvr_sources": ("cvr_sources", _merge_source_tokens),
                },
            )
            fb_frames.append(co_to_st)
        if not direct_cd_cvr.empty:
            dir_to_st = _agg_cvr_with_strict_uo(
                direct_cd_cvr,
                ["Year", "State_Abbr"],
                under_col="cvr_undervotes",
                over_col="cvr_overvotes",
                resid_col="cvr_residual_votes",
                extra_aggs={
                    "cvr_ballot_contest_evaluations": (
                        "cvr_ballot_contest_evaluations",
                        _sum_min1,
                    ),
                    "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                    "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                    "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                    "cvr_sources": ("cvr_sources", _merge_source_tokens),
                },
            )
            fb_frames.append(dir_to_st)
        if fb_frames:
            fb_all = pd.concat(fb_frames, ignore_index=True)
            for _num_fb in (
                "cvr_ballot_contest_evaluations",
                "cvr_undervotes",
                "cvr_overvotes",
                "cvr_residual_votes",
                "cvr_rcv_ballots_cast",
                "cvr_rcv_exhausted_ballots",
            ):
                if _num_fb not in fb_all.columns:
                    fb_all[_num_fb] = np.nan
            if "cvr_sources" not in fb_all.columns:
                fb_all["cvr_sources"] = pd.NA
            fb = _agg_cvr_with_strict_uo(
                fb_all,
                ["Year", "State_Abbr"],
                under_col="cvr_undervotes",
                over_col="cvr_overvotes",
                resid_col="cvr_residual_votes",
                extra_aggs={
                    "cvr_ballot_contest_evaluations": (
                        "cvr_ballot_contest_evaluations",
                        _sum_min1,
                    ),
                    "cvr_residual_votes": ("cvr_residual_votes", _sum_min1),
                    "cvr_rcv_ballots_cast": ("cvr_rcv_ballots_cast", _sum_min1),
                    "cvr_rcv_exhausted_ballots": ("cvr_rcv_exhausted_ballots", _sum_min1),
                    "cvr_sources": ("cvr_sources", _merge_source_tokens),
                },
            )
            fb["congress"] = 0
            fb["cd_geoid"] = [
                "1198" if str(st) == "DC" else f"{STATE_ABBR_TO_FIPS.get(str(st), '00')}00"
                for st in fb["State_Abbr"].tolist()
            ]
            fb["metric_name"] = "cvr_state_summary"
            fb["aggregation_mode"] = "state_fallback"
            fb["weight_basis"] = "state_fallback"
            fb["cd_aggregation_grain"] = "state_fallback"
            fb["vcu_unit_count"] = pd.NA
            fb["das_small_area_risk_flag"] = pd.NA
            fb["cvr_observed_vap_share"] = 1.0
            fb["requires_manski_bounds"] = False
            fb["has_split_counties"] = False
            df = fb
        else:
            df = pd.DataFrame()

    if not df.empty:
        # Ensure State_Abbr populated cleanly from cd_geoid prefix if missing
        if "State_Abbr" not in df.columns:
            df["State_Abbr"] = (
                df["cd_geoid"].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
            )
        if "weight_basis" not in df.columns:
            df["weight_basis"] = WEIGHT_BASIS_AREALAND_2020_FALLBACK
        if "cd_aggregation_grain" not in df.columns:
            df["cd_aggregation_grain"] = "county"
        else:
            df["cd_aggregation_grain"] = (
                df["cd_aggregation_grain"].astype("string").fillna("county")
            )
        if "vcu_unit_count" not in df.columns:
            df["vcu_unit_count"] = pd.Series(pd.NA, index=df.index, dtype="Int64")
        else:
            is_vcu_grain = df["cd_aggregation_grain"].astype("string").eq("vcu_town").fillna(False)
            df["vcu_unit_count"] = (
                pd.to_numeric(df["vcu_unit_count"], errors="coerce")
                .where(is_vcu_grain, np.nan)
                .astype("Int64")
            )
        if "das_small_area_risk_flag" not in df.columns:
            df["das_small_area_risk_flag"] = pd.Series(pd.NA, index=df.index, dtype="boolean")
        cong_num = pd.to_numeric(df["congress"], errors="coerce")
        yr_num = pd.to_numeric(df["Year"], errors="coerce")
        df["is_retrojected_boundary"] = (
            ((cong_num == 118) & (yr_num < 2022))
            | ((cong_num == 119) & (yr_num < 2024))
            | ((cong_num == 120) & (yr_num < 2026))
        ).fillna(False)
        df["is_active_congress_boundary"] = (
            ((cong_num == 118) & (yr_num >= 2022) & (yr_num < 2024))
            | ((cong_num == 119) & (yr_num >= 2024) & (yr_num < 2026))
            | ((cong_num == 120) & (yr_num >= 2026) & (yr_num < 2028))
        ).fillna(False)
        # Mask unreliable small-denominator weighted point estimates (denom < 10.0).
        if {"cd_metric_weighted_est", "cd_denom_weighted_est"}.issubset(df.columns):
            tiny_denom = (_num_series(df, "cd_denom_weighted_est") < 10.0).fillna(False)
            if tiny_denom.any():
                df["cd_metric_weighted_est"] = _num_series(df, "cd_metric_weighted_est").mask(
                    tiny_denom, np.nan
                )
        # Final guard: mask inseparable, mixed non-separable, partially null, or mismatched
        # under/overvotes when residual_votes >= 0.
        if {"cvr_undervotes", "cvr_overvotes", "cvr_residual_votes"}.issubset(df.columns):
            u_s = _num_series(df, "cvr_undervotes")
            o_s = _num_series(df, "cvr_overvotes")
            r_s = _num_series(df, "cvr_residual_votes")
            insep = (
                (
                    (u_s == 0.0).fillna(False)
                    & (o_s == 0.0).fillna(False)
                    & (r_s > 0.0).fillna(False)
                )
                | (u_s.isna() ^ o_s.isna())
                | (
                    (u_s.notna() | o_s.notna())
                    & (r_s.notna() & (r_s >= 0.0))
                    & ((u_s.fillna(0.0) + o_s.fillna(0.0) - r_s).abs() > 1e-4).fillna(False)
                )
            )
            if "cvr_sources" in df.columns:
                nonsep_src = (
                    df["cvr_sources"]
                    .astype("string")
                    .fillna("")
                    .map(
                        lambda s: bool(
                            {tok.strip() for tok in s.split(";") if tok.strip()}
                            & _NON_SEPARABLE_CVR_SOURCES
                        )
                    )
                )
                insep = insep | (
                    nonsep_src & (r_s > 0.0).fillna(False) & (u_s.notna() | o_s.notna())
                )
            if insep.any():
                df["cvr_undervotes"] = u_s.mask(insep, np.nan)
                df["cvr_overvotes"] = o_s.mask(insep, np.nan)
        cvr_rate_raw = safe_rate(
            _num_series(df, "cvr_residual_votes"),
            _num_series(df, "cvr_ballot_contest_evaluations"),
        )
        cvr_cov_s = (
            _num_series(df, "cvr_observed_vap_share")
            if "cvr_observed_vap_share" in df.columns
            else pd.Series(np.nan, index=df.index, dtype="float64")
        )
        cvr_eval_s = _num_series(df, "cvr_ballot_contest_evaluations")
        cvr_low_cov = (cvr_cov_s < 0.50).fillna(False) | (cvr_eval_s < 100.0).fillna(False)
        df["cvr_residual_vote_rate"] = cvr_rate_raw.mask(cvr_low_cov, np.nan)
        df["cvr_rcv_exhaustion_rate"] = safe_rate(
            _num_series(df, "cvr_rcv_exhausted_ballots"), _num_series(df, "cvr_rcv_ballots_cast")
        )
        df["has_cvr_forensics"] = (
            df["cvr_sources"].notna() if "cvr_sources" in df.columns else False
        )
        if "cvr_sources" in df.columns:

            def _derive_cvr_contest_scope(val: object) -> str | None:
                if val is None or pd.isna(val):
                    return None
                toks = {t.strip() for t in str(val).split(";") if t.strip()}
                if not toks:
                    return None
                has_top = "kuriwaki_2020" in toks
                has_all = any(t != "kuriwaki_2020" for t in toks)
                if has_top and has_all:
                    return "mixed"
                return "top_federal_only" if has_top else "all_contests"

            df["cvr_contest_scope"] = pd.Series(
                [_derive_cvr_contest_scope(v) for v in df["cvr_sources"].tolist()],
                index=df.index,
                dtype="string",
            )
        else:
            df["cvr_contest_scope"] = pd.Series(pd.NA, index=df.index, dtype="string")
        pk_cols = ["Year", "congress", "cd_geoid", "metric_name"]
        dup_mask = df.duplicated(subset=pk_cols, keep=False)
        if dup_mask.any():
            sample = df.loc[dup_mask, pk_cols].drop_duplicates().head(5).to_dict(orient="records")
            raise ValueError(
                f"mart_8_cd_rollups_cvr_forensics produced duplicate primary keys: {sample}"
            )
        df = df.sort_values(pk_cols, kind="mergesort").reset_index(drop=True)

    return _finalize_mart(
        df,
        spec_key="mart_8_cd_rollups_cvr_forensics",
        schema=MART_8_SCHEMA,
        data_dir=base,
        tracker=tracker,
        core_paths=core_paths,
        tier=tier,
        out_dir=out_dir,
        verify_odcs=verify_odcs,
        skip_if_empty=skip_if_empty,
        empty_skip_reason=(
            "Congressional District crosswalks (county_to_cd_vap_weights, "
            "mcdc_geocorr2022_county_to_cd, or rel2020_cd*) or CVR inputs are required "
            "to materialize mart_8; stage CD crosswalks or pass --extra-companion-root."
        ),
    )


# ---------------------------------------------------------------------------
# All-9 Mart Orchestrator & CLI Entrypoint
# ---------------------------------------------------------------------------


def _build_mart_9_vcu_jurisdictions(
    data_dir: Path | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Lazy wrapper for Mart 9 (`companions.vcu_mart`) to avoid circular module imports."""
    from companions.vcu_mart import build_mart_9_vcu_jurisdictions

    return build_mart_9_vcu_jurisdictions(data_dir, **kwargs)


MART_BUILDERS: tuple[tuple[str, Any], ...] = (
    ("mart_1_turnout_residual_votes", build_mart_1_turnout_residual_votes),
    ("mart_2_mail_rejection_lost_votes", build_mart_2_mail_rejection_lost_votes),
    ("mart_3_list_maintenance_policy", build_mart_3_list_maintenance_policy),
    ("mart_4_polling_access_voter_exp", build_mart_4_polling_access_voter_exp),
    ("mart_5_tech_audits_certification", build_mart_5_tech_audits_certification),
    ("mart_6_governance_finance_shocks", build_mart_6_governance_finance_shocks),
    (
        "mart_7_equity_disability_tribal_litigation",
        build_mart_7_equity_disability_tribal_litigation,
    ),
    ("mart_8_cd_rollups_cvr_forensics", build_mart_8_cd_rollups_cvr_forensics),
    ("mart_9_vcu_jurisdictions", _build_mart_9_vcu_jurisdictions),
)


def build_all_marts(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    tier: ConnectorTier | Literal["auto"] = "C",
    allowed_tiers: Collection[ConnectorTier] | None = None,
    out_dir: Path | None = None,
    marts: Sequence[str] | None = None,
    verify_odcs: bool = True,
    build_dimensions: bool = True,
    skip_empty_marts: bool = False,
) -> dict[str, dict[str, Any]]:
    """Build all 9 analytical marts cleanly with receipts and ODCS v3.2.0 Arrow parity checks."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    selected = set(marts) if marts is not None else None
    if selected is not None:
        valid_keys = {k for k, _ in MART_BUILDERS}
        unknown = sorted(selected - valid_keys)
        if unknown:
            raise ValueError(f"Unknown mart key(s): {unknown}. Allowed: {sorted(valid_keys)}.")

    if build_dimensions and out_dir is None:
        build_all_dimensions(
            base,
            extra_roots=extra_roots if (allowed_tiers is None or "C" in allowed_tiers) else (),
            verify_odcs=verify_odcs,
        )

    preloaded_core = _preload_core_inputs(base)
    results: dict[str, dict[str, Any]] = {}
    for key, fn in MART_BUILDERS:
        if selected is not None and key not in selected:
            continue
        kwargs: dict[str, Any] = {
            "extra_roots": extra_roots,
            "tier": tier,
            "allowed_tiers": allowed_tiers,
            "out_dir": out_dir,
            "verify_odcs": verify_odcs,
            "_preloaded": preloaded_core,
        }
        if key in {"mart_8_cd_rollups_cvr_forensics", "mart_9_vcu_jurisdictions"}:
            kwargs["skip_if_empty"] = skip_empty_marts
        results[key] = fn(base, **kwargs)
    built_cnt = sum(1 for r in results.values() if not r.get("skipped_empty"))
    skipped_cnt = sum(1 for r in results.values() if r.get("skipped_empty"))
    logger.success(
        f"Built {built_cnt} analytical mart(s) (skipped_empty={skipped_cnt}) under data_dir={base}."
    )
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Build all 9 cross-pillar EAVS + companion analytical marts with provenance receipts "
            "and ODCS v3.2.0 Arrow schema parity verification."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help=(
            "Root EAVS data directory containing cleaned/timeseries.parquet "
            "(default: resolve_data_dir())."
        ),
    )
    parser.add_argument(
        "--extra-root",
        action="append",
        type=Path,
        default=[],
        dest="extra_roots",
        help=(
            "Additional directory root(s) to scan recursively for companion Parquets (repeatable)."
        ),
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
        help="Explicit output directory for mart Parquets (must never be inside data/processed/).",
    )
    parser.add_argument(
        "--marts",
        nargs="+",
        choices=[k for k, _ in MART_BUILDERS],
        default=None,
        help="Optional subset of marts to build (default: all 9).",
    )
    parser.add_argument(
        "--skip-empty-marts",
        action="store_true",
        help=(
            "Skip writing 0-row marts (such as mart_8 without CD crosswalks) "
            "and remove stale 0-row files."
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    build_all_marts(
        data_dir=args.data_dir,
        extra_roots=args.extra_roots,
        tier=args.tier,
        out_dir=args.out_dir,
        marts=args.marts,
        skip_empty_marts=args.skip_empty_marts,
    )


if __name__ == "__main__":
    main()
