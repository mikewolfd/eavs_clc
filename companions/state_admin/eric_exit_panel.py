"""Pure 8-dep Tier C reader, validator, and ODCS v3.2.0 specs for the ERIC-exit natural experiment.

Consumes three zero-PII, receipt-backed Tier C Parquets produced offline by
``scripts/dreams/mail_eric_birdie/build_eric_exit_panel.py``:
1. ``eric_exit_multistate_panel_2009_2026.parquet``:
   Multi-state voter list maintenance and registration panel straddling Florida (March 2023)
   and Virginia (May 2023) ERIC exits alongside active-ERIC control states Maryland and
   Colorado (2017-2026).
2. ``jansa_dori_2004_2024.parquet`` (doi:10.7910/DVN/LZNTJS, CC0-1.0):
   50-state 2004-2024 Date of Registration Index (DORI) and ERIC membership indicators.
3. ``mcdonald_eric_ebu_rct_summary.parquet`` (doi:10.7910/DVN/YDQ7WH, CC0-1.0):
   Zero-PII k >= 11 aggregate treatment vs control summary of the Pennsylvania and Nevada
   ERIC Eligible-But-Unregistered (EBU) mailing field experiments.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
import os
from pathlib import Path
import re
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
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
from companions.state_admin._helpers import (
    FORBIDDEN_PROTECTED_TOKENS as FORBIDDEN_PROTECTED_TOKENS,
)
from companions.state_admin._helpers import (
    assert_no_forbidden_protected_tokens,
    build_state_admin_spec,
    validate_k11_suppression,
)
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_eric_exit_panel"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/eric_exit_panel"

K_SUPPRESSION_THRESHOLD: int = 11
VALID_TREATMENT_GROUPS: frozenset[str] = frozenset(
    {"eric_exit_2023", "eric_active_control", "other"}
)
VALID_ERIC_STATUSES: frozenset[str] = frozenset(
    {"pre_eric_join", "active_eric", "transition_exit_year", "ex_eric", "unknown"}
)
VALID_GEO_LEVELS: frozenset[str] = frozenset({"state", "county"})
_FIPS5_RE = re.compile(r"^\d{5}$")

TABLE_FILENAMES: dict[str, str] = {
    "eric_exit_multistate_panel_2009_2026": "eric_exit_multistate_panel_2009_2026.parquet",
    "jansa_dori_2004_2024": "jansa_dori_2004_2024.parquet",
    "mcdonald_eric_ebu_rct_summary": "mcdonald_eric_ebu_rct_summary.parquet",
    "census_2020_first_last_name_priors": "census_2020_first_last_name_priors.parquet",
    "rosenman_2023_name_race_priors": "rosenman_2023_name_race_priors.parquet",
}

ERIC_EXIT_PANEL_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("geo_level", pa.string()),
        ("county_fips_2022", pa.string()),
        ("geo_name", pa.string()),
        ("Year", pa.int64()),
        ("Month", pa.int64()),
        ("period_granularity", pa.string()),
        ("period_start_date", pa.string()),
        ("period_end_date", pa.string()),
        ("eric_treatment_group", pa.string()),
        ("eric_membership_status", pa.string()),
        ("eric_exit_date", pa.string()),
        ("post_eric_exit_flag", pa.bool_()),
        ("active_registered", pa.int64()),
        ("inactive_registered", pa.int64()),
        ("total_registered", pa.int64()),
        ("new_registrations", pa.int64()),
        ("eric_report_new_registrations", pa.int64()),
        ("avr_registrations", pa.int64()),
        ("address_changes", pa.int64()),
        ("removed_active", pa.int64()),
        ("removed_inactive", pa.int64()),
        ("removed_total", pa.int64()),
        ("removed_deceased", pa.int64()),
        ("removed_felony", pa.int64()),
        ("removed_mental", pa.int64()),
        ("removed_noncitizen", pa.int64()),
        ("removed_moved_oos", pa.int64()),
        ("removed_nvra_mail_verif", pa.int64()),
        ("removed_duplicate", pa.int64()),
        ("removed_voter_request", pa.int64()),
        ("removed_other", pa.int64()),
        ("marked_inactive", pa.int64()),
        ("source_artifact", pa.string()),
    ]
)

JANSA_DORI_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("online_reg", pa.int64()),
        ("edr", pa.int64()),
        ("prereg", pa.int64()),
        ("portability", pa.int64()),
        ("deadline_days", pa.float64()),
        ("avr", pa.int64()),
        ("opt_out_avr", pa.int64()),
        ("eric_member", pa.int64()),
        ("ord_deadline", pa.float64()),
        ("fdori", pa.float64()),
        ("odori", pa.float64()),
        ("data_license", pa.string()),
    ]
)

MCDONALD_RCT_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("stratum_name", pa.string()),
        ("treatment_arm", pa.string()),
        ("eligible_n", pa.int64()),
        ("registered_n", pa.int64()),
        ("registration_rate", pa.float64()),
        ("turnout_n", pa.int64()),
        ("turnout_rate_all", pa.float64()),
        ("turnout_among_registered_denom_n", pa.int64()),
        ("turnout_among_registered_n", pa.int64()),
        ("turnout_among_registered_rate", pa.float64()),
        ("dem_registered_n", pa.int64()),
        ("rep_registered_n", pa.int64()),
        ("other_registered_n", pa.int64()),
        ("rep_two_party_reg_share", pa.float64()),
        ("is_k11_suppressed", pa.bool_()),
        ("data_license", pa.string()),
    ]
)

CENSUS_2020_NAME_PRIORS_SCHEMA: pa.Schema = pa.schema(
    [
        ("name_part", pa.string()),
        ("name_norm", pa.string()),
        ("rank", pa.int64()),
        ("total_count", pa.int64()),
        ("p_white_given_name", pa.float64()),
        ("p_black_given_name", pa.float64()),
        ("p_hispanic_given_name", pa.float64()),
        ("p_asian_nhpi_given_name", pa.float64()),
        ("p_aian_other_given_name", pa.float64()),
        ("p_name_given_white", pa.float64()),
        ("p_name_given_black", pa.float64()),
        ("p_name_given_hispanic", pa.float64()),
        ("p_name_given_asian_nhpi", pa.float64()),
        ("p_name_given_aian_other", pa.float64()),
        ("source_vintage", pa.string()),
    ]
)

ROSENMAN_2023_NAME_PRIORS_SCHEMA: pa.Schema = pa.schema(
    [
        ("name_part", pa.string()),
        ("name_norm", pa.string()),
        ("p_white_given_name", pa.float64()),
        ("p_black_given_name", pa.float64()),
        ("p_hispanic_given_name", pa.float64()),
        ("p_asian_nhpi_given_name", pa.float64()),
        ("p_aian_other_given_name", pa.float64()),
        ("p_name_given_white", pa.float64()),
        ("p_name_given_black", pa.float64()),
        ("p_name_given_hispanic", pa.float64()),
        ("p_name_given_asian_nhpi", pa.float64()),
        ("p_name_given_aian_other", pa.float64()),
        ("data_license", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "eric_exit_multistate_panel_2009_2026": build_state_admin_spec(
        dataset_id="state_admin_eric_exit_multistate_panel_2009_2026",
        table_name="eric_exit_multistate_panel_2009_2026",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("State_Abbr", "geo_level", "geo_name", "Year", "period_start_date"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                description="Nullable foreign key to dim_county_2022 (NULL for statewide rows).",
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Harmonized zero-PII natural-experiment panel comparing 2023 ERIC-exit states FL "
            "(joined 2019-08-01 per eric_membership_timeline.csv, operational Jan 2020, exited "
            "2023-03-06; county x month 2017-2026) and VA (founding 2012-06-01, exited 2023-05-11; "
            "annual Sep-Aug statewide list maintenance 2018-2025) against active-ERIC control "
            "states MD (monthly MSR county + statewide removals 2018-2026, including ERIC REPORT "
            "registrations) and CO (2026 monthly county registrations, transactions, and AVR).",
            "Observed official archives span 2017-2026 (table filename preserves Wave 7 schema "
            "naming). VA 2023 reporting window (2022-09-01 to 2023-08-31) had 8.3/12 months prior "
            "to May 11 exit and is tagged eric_membership_status='transition_exit_year' with "
            "post_eric_exit_flag=False.",
        ),
        description=(
            "Multi-state zero-PII ERIC-exit voter list maintenance natural-experiment panel "
            "(FL, VA exits vs MD, CO active controls)."
        ),
    ),
    "jansa_dori_2004_2024": build_state_admin_spec(
        dataset_id="state_admin_jansa_dori_2004_2024",
        table_name="jansa_dori_2004_2024",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("State_Abbr", "Year"),
        concept_tags={"Year": "election-year", "State_Abbr": "state-abbr"},
        caveats=(
            "Normalized from Jansa (2026) Harvard Dataverse doi:10.7910/DVN/LZNTJS (CC0-1.0), "
            "covering all 50 states from 2004 through 2024.",
        ),
        description=(
            "50-state 2004-2024 Date of Registration Index (DORI) and ERIC membership policy panel "
            "(Jansa 2026, DVN/LZNTJS)."
        ),
    ),
    "mcdonald_eric_ebu_rct_summary": build_state_admin_spec(
        dataset_id="state_admin_mcdonald_eric_ebu_rct_summary",
        table_name="mcdonald_eric_ebu_rct_summary",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("State_Abbr", "stratum_name", "treatment_arm"),
        concept_tags={"State_Abbr": "state-abbr"},
        caveats=(
            "Aggregated strictly from McDonald, Safarpour, Hanmer & Bryant (2026) Harvard "
            "Dataverse doi:10.7910/DVN/YDQ7WH (CC0-1.0) into zero-PII k >= 11 RCT arm summaries "
            "across Pennsylvania strata and Nevada; raw individual files were zero-overwritten "
            "and unlinked immediately after aggregation.",
            "In Nevada, turnout_n can exceed registered_n because upstream 'registration' tracks "
            "post-mailing EBU registrations whereas 'turnout' and 'turnoutamongregistered' "
            "(turnout_among_registered_denom_n) include pre-existing and same-day registrants.",
        ),
        description=(
            "Zero-PII PA and NV ERIC Eligible-But-Unregistered (EBU) mailing RCT treatment vs "
            "control registration, turnout, and partisan balance summary (DVN/YDQ7WH)."
        ),
    ),
    "census_2020_first_last_name_priors": DatasetSpec(
        dataset_id="state_admin_census_2020_first_last_name_priors",
        table_name="census_2020_first_last_name_priors",
        tier="C",
        origin="publisher",
        visibility="internal",
        entity_grain="voter_aggregate",
        primary_key=("name_part", "name_norm"),
        concept_tags={},
        caveats=(
            "Public Census 2020 first-name and surname race/Hispanic frequency priors (CC0-1.0, "
            "April/May 2026 release), zero individual PII.",
            "Marked visibility='internal' for private-VPC partner eBISG/BIRDiE calibration only; "
            "public race-stratified tables remain restricted to self-reported race only per the "
            "Wave 7-E blind BIRDiE rescue oracle (STILL_KILLED).",
        ),
        description=(
            "Zero-PII Census 2020 first-name and last-name race/ethnicity probability priors for "
            "private-VPC partner calibration."
        ),
    ),
    "rosenman_2023_name_race_priors": DatasetSpec(
        dataset_id="state_admin_rosenman_2023_name_race_priors",
        table_name="rosenman_2023_name_race_priors",
        tier="C",
        origin="third_party",
        visibility="internal",
        entity_grain="voter_aggregate",
        primary_key=("name_part", "name_norm"),
        concept_tags={},
        caveats=(
            "Normalized from Rosenman, Olivella & Imai (2023) Harvard Dataverse "
            "doi:10.7910/DVN/SGKW0K (CC0-1.0) first/middle/last P(R|N) and P(N|R) tables.",
            "Marked visibility='internal' for private-VPC partner eBISG/BIRDiE calibration only; "
            "public race-stratified tables remain restricted to self-reported race only per the "
            "Wave 7-E blind BIRDiE rescue oracle (STILL_KILLED).",
        ),
        description=(
            "Zero-PII Rosenman/Olivella/Imai (2023) first/middle/last name-race probability "
            "priors (DVN/SGKW0K) for private-VPC partner calibration."
        ),
    ),
}


@dataclass(frozen=True)
class EricExitIngestResult:
    """Verified Tier C ERIC-exit natural experiment Parquets, receipts, and ODCS contracts."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]


def validate_eric_exit_panel_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, ERIC_EXIT_PANEL_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, ERIC_EXIT_PANEL_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed

    bad_geo = set(typed["geo_level"].dropna().astype(str)) - VALID_GEO_LEVELS
    if bad_geo:
        raise ValueError(f"Invalid geo_level values in eric_exit_panel: {sorted(bad_geo)}")
    bad_grp = set(typed["eric_treatment_group"].dropna().astype(str)) - VALID_TREATMENT_GROUPS
    if bad_grp:
        raise ValueError(f"Invalid eric_treatment_group values: {sorted(bad_grp)}")
    bad_st = set(typed["eric_membership_status"].dropna().astype(str)) - VALID_ERIC_STATUSES
    if bad_st:
        raise ValueError(f"Invalid eric_membership_status values: {sorted(bad_st)}")

    is_county = typed["geo_level"].astype(str) == "county"
    if is_county.any():
        cfips = typed.loc[is_county, "county_fips_2022"]
        if cfips.isna().any() or (~cfips.astype(str).str.match(_FIPS5_RE)).any():
            raise ValueError("County-level rows in eric_exit_panel require valid 5-digit FIPS.")
    is_state = typed["geo_level"].astype(str) == "state"
    if is_state.any() and typed.loc[is_state, "county_fips_2022"].notna().any():
        raise ValueError("State-level rows in eric_exit_panel must leave county_fips_2022 NULL.")

    for col in (
        "active_registered",
        "inactive_registered",
        "total_registered",
        "new_registrations",
        "removed_total",
        "removed_deceased",
        "removed_felony",
    ):
        vals = typed[col].dropna()
        if not vals.empty and (vals < 0).any():
            raise ValueError(f"Negative count in eric_exit_panel.{col}.")

    # Enforce declared ODCS primary key (non-null + unique) plus FIPS/Month/granularity uniqueness.
    pk_cols = list(DATASET_SPECS["eric_exit_multistate_panel_2009_2026"].primary_key)
    for req_col in (*pk_cols, "period_granularity"):
        if typed[req_col].isna().any():
            raise ValueError(f"Primary key column {req_col!r} contains nulls in eric_exit_panel.")
    if typed.duplicated(subset=pk_cols).any():
        n_dup = int(typed.duplicated(subset=pk_cols).sum())
        raise ValueError(f"Duplicate PK rows ({n_dup}) in eric_exit_multistate_panel_2009_2026.")
    pk_proxy = pd.DataFrame(
        {
            "State_Abbr": typed["State_Abbr"].astype(str),
            "geo_level": typed["geo_level"].astype(str),
            "county_fips_2022": typed["county_fips_2022"].fillna("__STATE__").astype(str),
            "Year": typed["Year"].astype(int),
            "Month": typed["Month"].fillna(-1).astype(int),
            "period_granularity": typed["period_granularity"].astype(str),
        }
    )
    if pk_proxy.duplicated().any():
        n_dup = int(pk_proxy.duplicated().sum())
        raise ValueError(f"Duplicate PK rows ({n_dup}) in eric_exit_multistate_panel_2009_2026.")

    assert_no_forbidden_protected_tokens(
        typed,
        table_name="eric_exit_multistate_panel_2009_2026",
        skip_cols=frozenset(
            {
                "State_Abbr",
                "county_fips_2022",
                "period_start_date",
                "period_end_date",
                "eric_exit_date",
            }
        ),
    )

    # Guard against column-shift inversions (e.g. MD wrapped PDF rows): inactive <= active
    both_reg = typed[typed["active_registered"].notna() & typed["inactive_registered"].notna()]
    if not both_reg.empty:
        inverted = both_reg[
            both_reg["inactive_registered"].astype(int) > both_reg["active_registered"].astype(int)
        ]
        if not inverted.empty:
            bad = inverted[["State_Abbr", "geo_name", "Year", "Month"]].head(3).to_dict("records")
            raise ValueError(
                f"inactive_registered exceeds active_registered (possible PDF shift): {bad}"
            )

    # Month-over-month continuity guard on county active_registered (reject >90% single-month drop)
    cnty_mo = typed[
        (typed["geo_level"].astype(str) == "county")
        & typed["Month"].notna()
        & typed["active_registered"].notna()
    ].sort_values(["State_Abbr", "county_fips_2022", "Year", "Month"])
    if not cnty_mo.empty:
        cnty_mo = cnty_mo.assign(
            _ym=cnty_mo["Year"].astype(int) * 12 + cnty_mo["Month"].astype(int)
        )
        grp_mo = cnty_mo.groupby(["State_Abbr", "county_fips_2022"], sort=False)
        prev_act = grp_mo["active_registered"].shift(1)
        ym_diff = grp_mo["_ym"].diff()
        catastrophic = (
            prev_act.notna()
            & (ym_diff == 1)
            & (prev_act.astype(float) >= 10_000.0)
            & (cnty_mo["active_registered"].astype(float) < 0.10 * prev_act.astype(float))
        )
        if bool(catastrophic.any()):
            bad_m = cnty_mo.loc[catastrophic, ["State_Abbr", "geo_name", "Year", "Month"]].head(3)
            raise ValueError(
                "Catastrophic >90% month-over-month active_registered collapse detected: "
                f"{bad_m.to_dict('records')}"
            )
    return typed


def validate_jansa_dori_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, JANSA_DORI_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, JANSA_DORI_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    for col in ("State_Abbr", "Year"):
        if typed[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains nulls in jansa_dori_2004_2024.")
    if typed.duplicated(subset=["State_Abbr", "Year"]).any():
        raise ValueError("Duplicate (State_Abbr, Year) keys in jansa_dori_2004_2024.")
    assert_no_forbidden_protected_tokens(typed, table_name="jansa_dori_2004_2024")
    return typed


def validate_mcdonald_rct_frame(
    df: pd.DataFrame,
    *,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    projected = project_allowlist_columns(df, MCDONALD_RCT_SCHEMA.names, strict=True)
    typed = apply_arrow_schema(projected, MCDONALD_RCT_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    pk_cols = ["State_Abbr", "stratum_name", "treatment_arm"]
    for col in pk_cols:
        if typed[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains nulls in mcdonald_rct.")
    if typed.duplicated(subset=pk_cols).any():
        raise ValueError("Duplicate PK rows in mcdonald_eric_ebu_rct_summary.")
    assert_no_forbidden_protected_tokens(typed, table_name="mcdonald_eric_ebu_rct_summary")
    count_cols = (
        "eligible_n",
        "registered_n",
        "turnout_n",
        "turnout_among_registered_denom_n",
        "turnout_among_registered_n",
        "dem_registered_n",
        "rep_registered_n",
        "other_registered_n",
    )
    validate_k11_suppression(
        typed,
        flag_col="is_k11_suppressed",
        k_min=k_min,
        count_cols=count_cols,
        table_name="mcdonald_eric_ebu_rct_summary",
    )
    for rcol in (
        "registration_rate",
        "turnout_rate_all",
        "turnout_among_registered_rate",
        "rep_two_party_reg_share",
    ):
        vals = typed[rcol].dropna().astype(float)
        if not vals.empty and ((vals < -1e-6).any() or (vals > 1.0 + 1e-6).any()):
            raise ValueError(f"Rate column {rcol!r} outside [0, 1].")
    return typed


def _validate_name_priors_common(
    df: pd.DataFrame, *, schema: pa.Schema, table_name: str
) -> pd.DataFrame:
    projected = project_allowlist_columns(df, schema.names, strict=True)
    typed = apply_arrow_schema(projected, schema)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)
    if typed.empty:
        return typed
    for col in ("name_part", "name_norm"):
        if typed[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains nulls in {table_name}.")
    if typed.duplicated(subset=["name_part", "name_norm"]).any():
        raise ValueError(f"Duplicate (name_part, name_norm) PK rows in {table_name}.")
    for pcol in (
        "p_white_given_name",
        "p_black_given_name",
        "p_hispanic_given_name",
        "p_asian_nhpi_given_name",
        "p_aian_other_given_name",
        "p_name_given_white",
        "p_name_given_black",
        "p_name_given_hispanic",
        "p_name_given_asian_nhpi",
        "p_name_given_aian_other",
    ):
        vals = typed[pcol].dropna().astype(float)
        if not vals.empty and ((vals < -1e-6).any() or (vals > 1.0 + 1e-6).any()):
            raise ValueError(f"Probability column {pcol!r} outside [0, 1] in {table_name}.")
    return typed


def validate_census_2020_name_priors_frame(df: pd.DataFrame) -> pd.DataFrame:
    return _validate_name_priors_common(
        df,
        schema=CENSUS_2020_NAME_PRIORS_SCHEMA,
        table_name="census_2020_first_last_name_priors",
    )


def validate_rosenman_2023_name_priors_frame(df: pd.DataFrame) -> pd.DataFrame:
    return _validate_name_priors_common(
        df,
        schema=ROSENMAN_2023_NAME_PRIORS_SCHEMA,
        table_name="rosenman_2023_name_race_priors",
    )


def read_eric_exit_panel(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_eric_exit_panel_frame(pd.read_parquet(target, engine="pyarrow"))


def read_jansa_dori(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_jansa_dori_frame(pd.read_parquet(target, engine="pyarrow"))


def read_mcdonald_rct_summary(
    path: Path,
    *,
    verify_receipt: bool = True,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_mcdonald_rct_frame(pd.read_parquet(target, engine="pyarrow"), k_min=k_min)


def read_census_2020_name_priors(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_census_2020_name_priors_frame(pd.read_parquet(target, engine="pyarrow"))


def read_rosenman_2023_name_priors(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    target = Path(path)
    if verify_receipt:
        verify_parquet_receipt(target)
    return validate_rosenman_2023_name_priors_frame(pd.read_parquet(target, engine="pyarrow"))


def ingest_eric_exit_panel(
    input_dir: Path | None = None,
    *,
    data_dir: Path | None = None,
    verify_receipts: bool = True,
    emit_odcs: bool = True,
    include_name_priors: bool = True,
) -> EricExitIngestResult:
    """Validate and stage ERIC-exit panel + optional internal name-prior Parquets with ODCS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    source_dir = Path(input_dir).resolve() if input_dir is not None else paths.external_dir
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Missing ERIC-exit source directory: {source_dir}")

    required_readers: dict[str, Any] = {
        "eric_exit_multistate_panel_2009_2026": read_eric_exit_panel,
        "jansa_dori_2004_2024": read_jansa_dori,
        "mcdonald_eric_ebu_rct_summary": read_mcdonald_rct_summary,
    }
    optional_prior_readers: dict[str, Any] = {
        "census_2020_first_last_name_priors": read_census_2020_name_priors,
        "rosenman_2023_name_race_priors": read_rosenman_2023_name_priors,
    }

    readers: dict[str, Any] = dict(required_readers)
    if include_name_priors:
        for tbl_name, fn in optional_prior_readers.items():
            if (source_dir / TABLE_FILENAMES[tbl_name]).is_file():
                readers[tbl_name] = fn

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    built_contracts: dict[str, dict[str, Any]] = {}

    for tbl_name, reader_fn in readers.items():
        src_pq = source_dir / TABLE_FILENAMES[tbl_name]
        if not src_pq.is_file():
            raise FileNotFoundError(f"Missing required ERIC-exit Parquet: {src_pq}")
        df = reader_fn(src_pq, verify_receipt=verify_receipts)
        out_pq, out_rec = write_parquet_with_receipt(
            df,
            paths.external_dir / TABLE_FILENAMES[tbl_name],
            source_urls=[f"eric-exit://{tbl_name}"],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=file_sha256(src_pq),
        )
        artifacts[tbl_name] = out_pq
        receipts[tbl_name] = out_rec
        row_counts[tbl_name] = int(len(df))
        if emit_odcs:
            spec = DATASET_SPECS[tbl_name]
            contract = build_odcs_contract_from_parquet(out_pq, spec)
            assert_odcs_arrow_parity(out_pq, contract, table_name=tbl_name)
            odcs_contracts[tbl_name] = write_odcs_contract(
                contract, out_pq.with_suffix(".odcs.json")
            )
            built_contracts[tbl_name] = contract
        logger.info(f"Staged {tbl_name}: {len(df)} rows -> {out_pq.name}")

    if emit_odcs and built_contracts:
        assert_concept_type_consistency(built_contracts)

    return EricExitIngestResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Validate & stage Tier C ERIC-exit panel tables.")
    ap.add_argument("--input-dir", type=Path, default=None)
    ap.add_argument("--data-dir", type=Path, default=None)
    ap.add_argument("--no-verify-receipts", action="store_true")
    ap.add_argument("--no-odcs", action="store_true")
    args = ap.parse_args(argv)
    in_dir = args.input_dir
    if in_dir is None:
        env_dir = os.environ.get("EAVS_ERIC_EXIT_DIR", "").strip()
        if env_dir:
            in_dir = Path(env_dir)
    ingest_eric_exit_panel(
        in_dir,
        data_dir=args.data_dir,
        verify_receipts=not args.no_verify_receipts,
        emit_odcs=not args.no_odcs,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
