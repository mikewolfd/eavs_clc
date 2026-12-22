"""Self-reported race mail-rejection and cure disparity builder with 3D k>=11 suppression.

Computes ``mail_lifecycle_birdie_disparities_k11.parquet`` strictly from verified self-reported
race ground truth:
1. North Carolina (``nc_absentee_panel.parquet``, 2024 & 2026 general elections): filtered
   strictly to ``voting_method == "MAIL"`` and ``uocava_flag == False`` (domestic mail only,
   excluding Early Voting / In-Person, Drop Box, and UOCAVA;
   ``return_channel_scope="mail_only_excl_dropbox_uocava"``), with strict ``ballot_send_dt`` and
   ``ballot_rtn_dt`` date-window validation for ``late_arrival_t3_t0_share``, plus separated
   ``rej_postal_late_rate``, ``rej_signature_mismatch_rate``, ``rej_objective_envelope_rate``,
   and curable-only ``cure_completion_rate`` (excluding statutorily uncurable
   ``RETURNED AFTER DEADLINE`` ballots under N.C.G.S. 163-231 / SB 747).
2. Florida (``healthy_elections_2020_fl_aggregate.parquet``, 2016 & 2020 presidential primaries,
   all 67 counties; ``election_type="primary"``,
   ``return_channel_scope="all_mail_absentee_county_agg"``): exact integer self-reported race
   counts of mail ballots accepted (``A``) vs. not counted/rejected (``B``).
3. South Carolina (``sc_absentee_race.parquet``, 2026 general election preliminary Nov 4 count,
   all 46 counties; ``election_type="general"``,
   ``return_channel_scope="all_mail_absentee_county_agg"``): exact integer self-reported race
   absentee returned vs. rejected counts.

Enforces strict k >= 11 primary suppression on denominator (1 <= denom < 11), numerator
(1 <= num < 11), binary complement (1 <= denom - num < 11), and 100% attribute disclosure
(num == denom for denom > 0), followed by 3D iterative complementary suppression (within
geography across race groups, across counties within each state regardless of state-row status,
and across shared-denominator rejection reasons) with strictly opaque
``suppression_reason="k11_suppressed"``.

Honoring W1-D6's blind oracle KILL (coarse county Census priors induced -1.52 pp Black-White bias
on BIRDiE full-cohort attrition), ZERO unvalidated coarse-county BIRDiE disparities are published
for race-free states (ME, NV, PA, CA); every row explicitly records
``race_taxonomy_vintage="state_voter_file_legacy"``, ``lost_votes_understatement_flag=True``
(Meredith et al. 2024 >= 47% caveat), and
``birdie_race_free_states_status="gated_on_tract_bg_priors"``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date
import math
import os
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd

from companions.common import (
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin.mail_late_risk_ingest import (
    BIRDIE_DISPARITIES_PARQUET_NAME,
    BIRDIE_RACE_FREE_STATES_STATUS,
    DATASET_SPECS,
    ENTITY_GRAIN,
    K_SUPPRESSION_THRESHOLD,
    MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA,
    RACE_TAXONOMY_VINTAGE_LEGACY,
    SHARED_REJECTION_BREAKDOWN_METRICS,
    audit_k11_disparities_suppression,
    validate_birdie_disparities_frame,
)
from eavs.io import apply_arrow_schema, file_sha256

Z_95: float = 1.959963984540054

NC_ELECTION_DATES: dict[int, date] = {
    2024: date(2024, 11, 5),
    2026: date(2026, 11, 3),
}

# Authoritative Florida Division of Elections 3-letter county code -> Census 2022 5-digit FIPS
FL_CODE3_TO_FIPS: dict[str, str] = {
    "ALA": "12001",
    "BAK": "12003",
    "BAY": "12005",
    "BRA": "12007",
    "BRE": "12009",
    "BRO": "12011",
    "CAL": "12013",
    "CHA": "12015",
    "CIT": "12017",
    "CLA": "12019",
    "CLL": "12021",
    "CLM": "12023",
    "DES": "12027",
    "DIX": "12029",
    "DUV": "12031",
    "ESC": "12033",
    "FLA": "12035",
    "FRA": "12037",
    "GAD": "12039",
    "GIL": "12041",
    "GLA": "12043",
    "GUL": "12045",
    "HAM": "12047",
    "HAR": "12049",
    "HEN": "12051",
    "HER": "12053",
    "HIG": "12055",
    "HIL": "12057",
    "HOL": "12059",
    "IND": "12061",
    "JAC": "12063",
    "JEF": "12065",
    "LAF": "12067",
    "LAK": "12069",
    "LEE": "12071",
    "LEO": "12073",
    "LEV": "12075",
    "LIB": "12077",
    "MAD": "12079",
    "MAN": "12081",
    "MRN": "12083",
    "MRT": "12085",
    "DAD": "12086",
    "MON": "12087",
    "NAS": "12089",
    "OKA": "12091",
    "OKE": "12093",
    "ORA": "12095",
    "OSC": "12097",
    "PAL": "12099",
    "PAS": "12101",
    "PIN": "12103",
    "POL": "12105",
    "PUT": "12107",
    "STJ": "12109",
    "STL": "12111",
    "SAN": "12113",
    "SAR": "12115",
    "SEM": "12117",
    "SUM": "12119",
    "SUW": "12121",
    "TAY": "12123",
    "UNI": "12125",
    "VOL": "12127",
    "WAK": "12129",
    "WAL": "12131",
    "WAS": "12133",
}

FL_RACE_CODE_TO_CANONICAL: dict[int, str] = {
    1: "aian_other_nh",
    2: "asian_nh",
    3: "black_nh",
    4: "hispanic",
    5: "white_nh",
    6: "aian_other_nh",
    7: "aian_other_nh",
}

SC_RACE_TO_CANONICAL: dict[str, str] = {
    "white": "white_nh",
    "black": "black_nh",
    "hispanic": "hispanic",
    "asian": "asian_nh",
    "aian": "aian_other_nh",
    "multiracial": "aian_other_nh",
    "other": "aian_other_nh",
}


def wilson_ci95(num: float, denom: int, *, z: float = Z_95) -> tuple[float, float]:
    """Compute Wilson score 95% binomial proportion confidence interval in ``[0, 1]``."""
    if denom <= 0:
        return (float("nan"), float("nan"))
    p = min(max(float(num) / float(denom), 0.0), 1.0)
    n = float(denom)
    z2 = z * z
    center = (p + z2 / (2.0 * n)) / (1.0 + z2 / n)
    half = (z / (1.0 + z2 / n)) * math.sqrt((p * (1.0 - p) / n) + (z2 / (4.0 * n * n)))
    return (max(0.0, center - half), min(1.0, center + half))


def newcombe_diff_ci95_pp(
    p1: float,
    l1: float,
    u1: float,
    p0: float,
    l0: float,
    u0: float,
) -> tuple[float, float, float]:
    """Compute rate difference ``(p1 - p0) * 100`` and Newcombe-Wilson 95% CI in pp."""
    diff = p1 - p0
    lo = diff - math.sqrt((p1 - l1) ** 2 + (u0 - p0) ** 2)
    hi = diff + math.sqrt((u1 - p1) ** 2 + (p0 - l0) ** 2)
    return (diff * 100.0, lo * 100.0, hi * 100.0)


def map_nc_self_reported_race(race_s: pd.Series, eth_s: pd.Series) -> pd.Series:
    """Map NC voter file self-reported race + ethnicity into canonical 5-category groups."""
    r = race_s.fillna("").astype(str).str.strip().str.upper()
    e = eth_s.fillna("").astype(str).str.strip().str.upper()
    out = pd.Series("unknown", index=race_s.index, dtype="object")
    out.loc[r.isin(["WHITE", "W"])] = "white_nh"
    out.loc[r.str.startswith("BLACK") | (r == "B")] = "black_nh"
    out.loc[r.isin(["ASIAN", "A"])] = "asian_nh"
    out.loc[
        r.isin(
            [
                "INDIAN AMERICAN OR ALASKA NATIVE",
                "NATIVE HAWAIIAN OR PACIFIC ISLANDER",
                "TWO OR MORE RACES",
                "OTHER",
                "I",
                "M",
                "O",
                "P",
            ]
        )
    ] = "aian_other_nh"
    out.loc[e.isin(["HISPANIC OR LATINO", "HL"])] = "hispanic"
    return out


def _classify_nc_status_series(status_s: pd.Series) -> pd.Series:
    """Vectorized equivalent of Wave 1 ``classify_nc_ballot_outcome`` for NC domestic mail."""
    st = status_s.fillna("").astype(str).str.strip().str.upper()
    conditions = [
        (st == "") | st.isin(["UNKNOWN", "PENDING", "NOT RETURNED"]),
        st == "ACCEPTED - CURED",
        st.str.startswith("ACCEPTED"),
        st.str.contains("SPOILED-EV|SPOILED - EV", regex=True),
        st.str.contains("RETURNED AFTER DEADLINE|AFTER DEADLINE|LATE", regex=True),
        st.str.contains("SIGNATURE", regex=False)
        & st.str.contains("MISMATCH|NOT MATCH|INVALID|DIFFERENT", regex=True),
        st.str.contains("SIGNATURE", regex=False) & st.str.contains("MISSING|NO ", regex=True),
        st.str.contains(
            "WITNESS|ASSISTANT|ENVELOPE|PHOTO ID|NO ID|ID NOT PROVIDED|ID EXCEPTION|"
            "NOTARIZ|NOTARY|AFFIDAVIT|NO TIME FOR CURE|CURABLE|NONCOMPLIANT|"
            "E-TRANSMISSION|CONFLICT|WRONG VOTER|PENDING CURE|INCOMPLETE",
            regex=True,
        ),
        st.str.contains("UNDELIVERABLE", regex=False),
        st.str.contains("SPOILED|CANCELLED|CANCELED|NOT VOTED|DUPLICATE", regex=True),
    ]
    choices = [
        "unreturned",
        "accepted_cured",
        "accepted",
        "substituted_in_person",
        "rej_postal_late",
        "rej_signature_mismatch",
        "rej_signature_missing",
        "rej_envelope_objective",
        "undeliverable",
        "spoiled_or_cancelled",
    ]
    return pd.Series(
        np.select(conditions, choices, default="rej_other_admin"),
        index=status_s.index,
        dtype="object",
    )


def build_nc_self_reported_disparity_counts(
    nc_panel_df: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate NC domestic-mail panel into raw state/county x race numerator/denominator rows."""
    if nc_panel_df.empty:
        return pd.DataFrame()

    # Strict domestic_mail filter: MAIL delivery, uocava_flag == False (excl. Early & UOCAVA)
    vm = nc_panel_df["voting_method"].fillna("").astype(str).str.strip().str.upper()
    uo = nc_panel_df["uocava_flag"].astype("boolean").fillna(False)
    dom = nc_panel_df[(vm == "MAIL") & (~uo)].copy()
    if dom.empty:
        return pd.DataFrame()

    dom["race_group"] = map_nc_self_reported_race(dom["race"], dom["ethnicity"])
    dom = dom[dom["race_group"] != "unknown"].copy()
    if dom.empty:
        return pd.DataFrame()

    dom["outcome"] = _classify_nc_status_series(dom["ballot_status"])
    dom["Year"] = pd.to_numeric(dom["election_year"], errors="coerce").astype(int)
    dom["county_fips_2022"] = dom["county_fips_2022"].astype(str).str.strip().str.zfill(5)

    non_returned = {"unreturned", "undeliverable", "spoiled_or_cancelled", "substituted_in_person"}
    dom["is_returned"] = ~dom["outcome"].isin(non_returned)
    dom["is_late"] = dom["outcome"] == "rej_postal_late"
    dom["is_sig_mm"] = dom["outcome"] == "rej_signature_mismatch"
    dom["is_env_obj"] = dom["outcome"].isin(["rej_envelope_objective", "rej_signature_missing"])
    dom["is_cured"] = dom["outcome"] == "accepted_cured"
    # BLOCKER-4: Strictly exclude statutorily uncurable RETURNED AFTER DEADLINE (is_late)
    # under N.C.G.S. 163-231 / SB 747 from the cure_completion_rate denominator!
    dom["is_curable_flagged"] = (
        dom["is_cured"]
        | dom["is_sig_mm"]
        | dom["is_env_obj"]
        | (dom["outcome"] == "rej_other_admin")
    )

    # Strict ballot_send_dt and ballot_rtn_dt date validation for late_arrival_t3_t0_share
    send_dt = pd.to_datetime(dom["ballot_send_dt"], format="%Y-%m-%d", errors="coerce")
    rtn_dt = pd.to_datetime(dom["ballot_rtn_dt"], format="%Y-%m-%d", errors="coerce")
    eday_ts = dom["Year"].map(
        {yr: pd.Timestamp(dt.isoformat()) for yr, dt in NC_ELECTION_DATES.items()}
    )
    delta_ed = (rtn_dt - eday_ts).dt.days
    lag_days = (rtn_dt - send_dt).dt.days
    valid_dates = (
        dom["is_returned"]
        & send_dt.notna()
        & rtn_dt.notna()
        & delta_ed.between(-180, 180)
        & lag_days.between(0, 180)
    )
    dom["has_valid_dates"] = valid_dates
    dom["is_arrived_t3_t0"] = valid_dates & delta_ed.between(-3, 0)

    metric_specs: tuple[tuple[str, str, str], ...] = (
        ("rej_postal_late_rate", "is_late", "is_returned"),
        ("rej_signature_mismatch_rate", "is_sig_mm", "is_returned"),
        ("rej_objective_envelope_rate", "is_env_obj", "is_returned"),
        ("cure_completion_rate", "is_cured", "is_curable_flagged"),
        ("late_arrival_t3_t0_share", "is_arrived_t3_t0", "has_valid_dates"),
    )

    raw_rows: list[dict[str, Any]] = []
    c_agg = dom.groupby(["Year", "county_fips_2022", "race_group"], as_index=False).agg(
        is_returned=("is_returned", "sum"),
        is_late=("is_late", "sum"),
        is_sig_mm=("is_sig_mm", "sum"),
        is_env_obj=("is_env_obj", "sum"),
        is_cured=("is_cured", "sum"),
        is_curable_flagged=("is_curable_flagged", "sum"),
        has_valid_dates=("has_valid_dates", "sum"),
        is_arrived_t3_t0=("is_arrived_t3_t0", "sum"),
    )
    for rec in c_agg.to_dict(orient="records"):
        yr = int(rec["Year"])
        cfips = str(rec["county_fips_2022"])
        rg = str(rec["race_group"])
        for metric_name, num_col, den_col in metric_specs:
            den = int(rec[den_col])
            num = int(rec[num_col])
            if den <= 0:
                continue
            raw_rows.append(
                {
                    "Year": yr,
                    "election_type": "general",
                    "State_Abbr": "NC",
                    "geo_level": "county",
                    "geo_id": cfips,
                    "county_fips_2022": cfips,
                    "return_channel_scope": "mail_only_excl_dropbox_uocava",
                    "outcome_metric": metric_name,
                    "race_group": rg,
                    "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                    "estimator_method": "self_reported_exact",
                    "control_for_first_time_vbm": False,
                    "denominator_n": den,
                    "numerator_n": float(num),
                    "birdie_validation_mae_pp": np.nan,
                    "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                    "lost_votes_understatement_flag": True,
                    "source_dataset_id": f"nc_absentee_panel_{yr}g_domestic_mail",
                }
            )

    s_agg = dom.groupby(["Year", "race_group"], as_index=False).agg(
        is_returned=("is_returned", "sum"),
        is_late=("is_late", "sum"),
        is_sig_mm=("is_sig_mm", "sum"),
        is_env_obj=("is_env_obj", "sum"),
        is_cured=("is_cured", "sum"),
        is_curable_flagged=("is_curable_flagged", "sum"),
        has_valid_dates=("has_valid_dates", "sum"),
        is_arrived_t3_t0=("is_arrived_t3_t0", "sum"),
    )
    for rec in s_agg.to_dict(orient="records"):
        yr = int(rec["Year"])
        rg = str(rec["race_group"])
        for metric_name, num_col, den_col in metric_specs:
            den = int(rec[den_col])
            num = int(rec[num_col])
            if den <= 0:
                continue
            raw_rows.append(
                {
                    "Year": yr,
                    "election_type": "general",
                    "State_Abbr": "NC",
                    "geo_level": "state",
                    "geo_id": "NC",
                    "county_fips_2022": None,
                    "return_channel_scope": "mail_only_excl_dropbox_uocava",
                    "outcome_metric": metric_name,
                    "race_group": rg,
                    "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                    "estimator_method": "self_reported_exact",
                    "control_for_first_time_vbm": False,
                    "denominator_n": den,
                    "numerator_n": float(num),
                    "birdie_validation_mae_pp": np.nan,
                    "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                    "lost_votes_understatement_flag": True,
                    "source_dataset_id": f"nc_absentee_panel_{yr}g_domestic_mail",
                }
            )

    return pd.DataFrame(raw_rows)


def build_fl_self_reported_disparity_counts(fl_agg_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate FL Healthy Elections county x race mail accepted/rejected integer counts."""
    if fl_agg_df.empty:
        return pd.DataFrame()

    work = fl_agg_df[fl_agg_df["vote_mode"].isin(["A", "B"])].copy()
    if work.empty:
        return pd.DataFrame()
    work["race_group"] = pd.to_numeric(work["race"], errors="coerce").map(FL_RACE_CODE_TO_CANONICAL)
    work = work[work["race_group"].notna()].copy()
    work["county_fips_2022"] = (
        work["county"].astype(str).str.strip().str.upper().map(FL_CODE3_TO_FIPS)
    )
    work = work[work["county_fips_2022"].notna()].copy()
    work["Year"] = work["election_date"].astype(str).str.strip().str[-4:].astype(int)
    work["vote_count"] = pd.to_numeric(work["vote_count"], errors="coerce").fillna(0).astype(int)

    piv = work.pivot_table(
        index=["Year", "county_fips_2022", "race_group"],
        columns="vote_mode",
        values="vote_count",
        aggfunc="sum",
        fill_value=0,
    ).reset_index()
    if "A" not in piv.columns:
        piv["A"] = 0
    if "B" not in piv.columns:
        piv["B"] = 0
    piv["denominator_n"] = piv["A"] + piv["B"]
    piv["numerator_n"] = piv["B"]

    raw_rows: list[dict[str, Any]] = []
    for rec in piv.to_dict(orient="records"):
        den = int(rec["denominator_n"])
        if den <= 0:
            continue
        yr = int(rec["Year"])
        cfips = str(rec["county_fips_2022"])
        raw_rows.append(
            {
                "Year": yr,
                "election_type": "primary",
                "State_Abbr": "FL",
                "geo_level": "county",
                "geo_id": cfips,
                "county_fips_2022": cfips,
                "return_channel_scope": "all_mail_absentee_county_agg",
                "outcome_metric": "rej_total_mail_rate",
                "race_group": str(rec["race_group"]),
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": den,
                "numerator_n": float(int(rec["numerator_n"])),
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": f"fl_healthy_elections_{yr}p_mail",
            }
        )

    st_piv = piv.groupby(["Year", "race_group"], as_index=False).agg(
        denominator_n=("denominator_n", "sum"),
        numerator_n=("numerator_n", "sum"),
    )
    for rec in st_piv.to_dict(orient="records"):
        den = int(rec["denominator_n"])
        if den <= 0:
            continue
        yr = int(rec["Year"])
        raw_rows.append(
            {
                "Year": yr,
                "election_type": "primary",
                "State_Abbr": "FL",
                "geo_level": "state",
                "geo_id": "FL",
                "county_fips_2022": None,
                "return_channel_scope": "all_mail_absentee_county_agg",
                "outcome_metric": "rej_total_mail_rate",
                "race_group": str(rec["race_group"]),
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": den,
                "numerator_n": float(int(rec["numerator_n"])),
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": f"fl_healthy_elections_{yr}p_mail",
            }
        )
    return pd.DataFrame(raw_rows)


def build_sc_self_reported_disparity_counts(sc_race_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate SC absentee-by-race county and state returned/rejected integer counts."""
    if sc_race_df.empty:
        return pd.DataFrame()
    work = sc_race_df.copy()
    work["race_canon"] = (
        work["race_group"].astype(str).str.strip().str.lower().map(SC_RACE_TO_CANONICAL)
    )
    work = work[work["race_canon"].notna()].copy()
    if work.empty:
        return pd.DataFrame()
    work["county_fips_2022"] = work["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    work["Year"] = pd.to_numeric(work["Year"], errors="coerce").astype(int)
    work["ret"] = pd.to_numeric(work["ballots_returned"], errors="coerce").fillna(0).astype(int)
    work["rej"] = pd.to_numeric(work["ballots_rejected"], errors="coerce").fillna(0).astype(int)

    c_agg = work.groupby(["Year", "county_fips_2022", "race_canon"], as_index=False).agg(
        denominator_n=("ret", "sum"),
        numerator_n=("rej", "sum"),
    )
    raw_rows: list[dict[str, Any]] = []
    for rec in c_agg.to_dict(orient="records"):
        den = int(rec["denominator_n"])
        if den <= 0:
            continue
        yr = int(rec["Year"])
        cfips = str(rec["county_fips_2022"])
        raw_rows.append(
            {
                "Year": yr,
                "election_type": "general",
                "State_Abbr": "SC",
                "geo_level": "county",
                "geo_id": cfips,
                "county_fips_2022": cfips,
                "return_channel_scope": "all_mail_absentee_county_agg",
                "outcome_metric": "rej_total_mail_rate",
                "race_group": str(rec["race_canon"]),
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": den,
                "numerator_n": float(int(rec["numerator_n"])),
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": f"sc_absentee_race_{yr}g",
            }
        )

    s_agg = c_agg.groupby(["Year", "race_canon"], as_index=False).agg(
        denominator_n=("denominator_n", "sum"),
        numerator_n=("numerator_n", "sum"),
    )
    for rec in s_agg.to_dict(orient="records"):
        den = int(rec["denominator_n"])
        if den <= 0:
            continue
        yr = int(rec["Year"])
        raw_rows.append(
            {
                "Year": yr,
                "election_type": "general",
                "State_Abbr": "SC",
                "geo_level": "state",
                "geo_id": "SC",
                "county_fips_2022": None,
                "return_channel_scope": "all_mail_absentee_county_agg",
                "outcome_metric": "rej_total_mail_rate",
                "race_group": str(rec["race_canon"]),
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": den,
                "numerator_n": float(int(rec["numerator_n"])),
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": f"sc_absentee_race_{yr}g",
            }
        )
    return pd.DataFrame(raw_rows)


def apply_2d_k11_disparity_suppression(
    raw_df: pd.DataFrame,
    *,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    """Compute rates, CIs, disparities vs white_nh, and enforce 3D opaque k>=11 suppression.

    Guarantees:
    1. Primary suppression: any cell with:
       - ``1 <= denominator_n < k_min``, OR
       - ``1 <= numerator_n < k_min``, OR
       - ``1 <= (denominator_n - numerator_n) < k_min`` (binary complement guard), OR
       - ``denominator_n > 0 and numerator_n >= denominator_n`` (100% attribute disclosure guard)
       is suppressed.
    2. Iterative 3D complementary suppression (to fixed point):
       - Dim 1 (Within geography x metric across ``race_group``): if ``len >= 2`` and
         ``n_suppressed == 1``, complementarily suppress the smallest remaining cell.
       - Dim 2 (Across ``county`` rows within each ``(Year, election_type, State_Abbr,
         outcome_metric, race_group, estimator_method)`` regardless of whether the state total is
         published or suppressed): if ``len >= 2`` and ``n_suppressed == 1``, complementarily
         suppress the smallest remaining county.
       - Dim 3 (Across shared-denominator rejection metrics
         ``{rej_postal_late_rate, rej_signature_mismatch_rate, rej_objective_envelope_rate}``
         within each geography x ``race_group``): if ``len >= 2`` and ``n_suppressed == 1``,
         complementarily suppress a second rejection metric.
    3. Opaque public token: ALL small-cell and complementary suppressions emit strictly
       ``suppression_reason = "k11_suppressed"`` so primary vs complementary cells cannot be
       distinguished on disk.
    4. White-reference guard: whenever ``white_nh`` is suppressed (or absent) in a stratum,
       ``disparity_vs_white_pp`` and its 95% CI are strictly NULL for all race rows in that
       stratum.
    """
    if raw_df.empty:
        return apply_arrow_schema(
            pd.DataFrame(columns=MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA.names),
            MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA,
        )

    out = raw_df.copy().reset_index(drop=True)
    n_rows = len(out)
    denoms_f = pd.to_numeric(out["denominator_n"], errors="coerce").to_numpy(dtype=float)
    nums = pd.to_numeric(out["numerator_n"], errors="coerce").to_numpy(dtype=float)

    # Step 1: Primary k < 11 check on denom, num, binary complement (denom - num), & 100% attr
    suppressed = np.zeros(n_rows, dtype=bool)
    for i in range(n_rows):
        d_f = float(denoms_f[i])
        n_i = float(nums[i])
        if not np.isfinite(d_f) or not np.isfinite(n_i):
            continue
        d_i = int(d_f)
        comp_i = float(d_i) - n_i
        if (
            (0 < d_i < k_min)
            or (0.0 < n_i < float(k_min))
            or (0.0 < comp_i < float(k_min))
            or (d_i > 0 and n_i >= float(d_i))
        ):
            suppressed[i] = True

    # Pre-compute 3D grouping index lists for fast fixed-point convergence
    within_cols = [
        "Year",
        "election_type",
        "State_Abbr",
        "geo_level",
        "geo_id",
        "outcome_metric",
        "estimator_method",
    ]
    within_groups = [
        list(idxs) for idxs in out.groupby(within_cols, sort=False, dropna=False).indices.values()
    ]

    is_county_arr = (out["geo_level"].astype(str) == "county").to_numpy()
    county_slice = out[is_county_arr]
    county_orig_idx = county_slice.index.to_numpy()
    cross_county_cols = [
        "Year",
        "election_type",
        "State_Abbr",
        "outcome_metric",
        "race_group",
        "estimator_method",
    ]
    cross_county_groups: list[list[int]] = [
        [int(county_orig_idx[pos]) for pos in idxs]
        for idxs in county_slice.groupby(
            cross_county_cols, sort=False, dropna=False
        ).indices.values()
    ]

    is_rej_metric = (
        out["outcome_metric"].astype(str).isin(SHARED_REJECTION_BREAKDOWN_METRICS).to_numpy()
    )
    rej_slice = out[is_rej_metric]
    rej_orig_idx = rej_slice.index.to_numpy()
    cross_metric_cols = [
        "Year",
        "election_type",
        "State_Abbr",
        "geo_level",
        "geo_id",
        "race_group",
        "estimator_method",
    ]
    cross_metric_groups: list[list[int]] = [
        [int(rej_orig_idx[pos]) for pos in idxs]
        for idxs in rej_slice.groupby(cross_metric_cols, sort=False, dropna=False).indices.values()
    ]

    def _pick_complementary_partner(candidates: list[int]) -> int:
        finite_cands = [i for i in candidates if np.isfinite(nums[i]) and np.isfinite(denoms_f[i])]
        pos_num = [i for i in finite_cands if nums[i] > 0.0]
        pool = pos_num if pos_num else (finite_cands if finite_cands else candidates)
        pool.sort(
            key=lambda idx: (
                float(nums[idx]) if np.isfinite(nums[idx]) else float("inf"),
                float(denoms_f[idx]) if np.isfinite(denoms_f[idx]) else float("inf"),
                str(out.at[idx, "geo_id"]),
                str(out.at[idx, "race_group"]),
                str(out.at[idx, "outcome_metric"]),
            )
        )
        return pool[0]

    # Step 2: Fixed-point 3D complementary suppression loop
    for _ in range(50):
        changed = False
        for group_set in (within_groups, cross_county_groups, cross_metric_groups):
            for idxs in group_set:
                if len(idxs) < 2:
                    continue
                sup_in = [i for i in idxs if suppressed[i]]
                if len(sup_in) == 1:
                    unsup_in = [i for i in idxs if not suppressed[i]]
                    if unsup_in:
                        partner = _pick_complementary_partner(unsup_in)
                        suppressed[partner] = True
                        changed = True
        if not changed:
            break

    # Step 3: Compute rates, SEs, Wilson 95% CIs, and Newcombe disparity CIs on unsuppressed rows
    rate_est = np.full(n_rows, np.nan, dtype=float)
    rate_se = np.full(n_rows, np.nan, dtype=float)
    rate_lo = np.full(n_rows, np.nan, dtype=float)
    rate_hi = np.full(n_rows, np.nan, dtype=float)
    disp_pp = np.full(n_rows, np.nan, dtype=float)
    disp_lo = np.full(n_rows, np.nan, dtype=float)
    disp_hi = np.full(n_rows, np.nan, dtype=float)

    for i in range(n_rows):
        if (
            suppressed[i]
            or not np.isfinite(denoms_f[i])
            or denoms_f[i] <= 0.0
            or not np.isfinite(nums[i])
        ):
            continue
        d_i = int(denoms_f[i])
        p = min(max(nums[i] / float(d_i), 0.0), 1.0)
        se = math.sqrt(p * (1.0 - p) / float(d_i))
        lo, hi = wilson_ci95(nums[i], d_i)
        rate_est[i] = round(p, 6)
        rate_se[i] = round(se, 6)
        rate_lo[i] = round(lo, 6)
        rate_hi[i] = round(hi, 6)

    # Disparity vs white_nh strictly when BOTH self and white_nh are unsuppressed
    for idxs in within_groups:
        white_idx: int | None = None
        for i in idxs:
            if str(out.at[i, "race_group"]) == "white_nh":
                white_idx = i
                break
        if white_idx is None or suppressed[white_idx] or not np.isfinite(rate_est[white_idx]):
            continue
        p0 = float(rate_est[white_idx])
        l0 = float(rate_lo[white_idx])
        u0 = float(rate_hi[white_idx])
        for i in idxs:
            if i == white_idx or suppressed[i] or not np.isfinite(rate_est[i]):
                continue
            d_pp, d_lo, d_hi = newcombe_diff_ci95_pp(
                float(rate_est[i]), float(rate_lo[i]), float(rate_hi[i]), p0, l0, u0
            )
            disp_pp[i] = round(d_pp, 4)
            disp_lo[i] = round(d_lo, 4)
            disp_hi[i] = round(d_hi, 4)

    # Step 4: Mask all numeric fields on suppressed rows and emit strictly opaque reason token
    out["denominator_n"] = pd.Series(
        [
            pd.NA if (suppressed[i] or not np.isfinite(denoms_f[i])) else int(denoms_f[i])
            for i in range(n_rows)
        ],
        dtype="Int64",
    )
    out["numerator_n"] = np.where(suppressed, np.nan, nums)
    out["rate_est"] = rate_est
    out["rate_se_dual_bootstrap"] = rate_se
    out["rate_ci95_lo"] = rate_lo
    out["rate_ci95_hi"] = rate_hi
    out["disparity_vs_white_pp"] = disp_pp
    out["disparity_ci95_lo_pp"] = disp_lo
    out["disparity_ci95_hi_pp"] = disp_hi
    out["is_k11_suppressed"] = suppressed
    out["suppression_reason"] = np.where(suppressed, "k11_suppressed", "none")

    out = out.sort_values(
        [
            "State_Abbr",
            "Year",
            "election_type",
            "geo_level",
            "geo_id",
            "outcome_metric",
            "race_group",
        ],
        kind="mergesort",
    ).reset_index(drop=True)
    return apply_arrow_schema(out, MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA)


def build_mail_disparities_table(
    *,
    nc_panel_df: pd.DataFrame | None = None,
    fl_agg_df: pd.DataFrame | None = None,
    sc_race_df: pd.DataFrame | None = None,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build, 3D k>=11 suppress, and validate the multi-state self-reported race disparity table."""
    frames: list[pd.DataFrame] = []
    if nc_panel_df is not None and not nc_panel_df.empty:
        frames.append(build_nc_self_reported_disparity_counts(nc_panel_df))
    if fl_agg_df is not None and not fl_agg_df.empty:
        frames.append(build_fl_self_reported_disparity_counts(fl_agg_df))
    if sc_race_df is not None and not sc_race_df.empty:
        frames.append(build_sc_self_reported_disparity_counts(sc_race_df))

    non_empty = [f for f in frames if not f.empty]
    if not non_empty:
        empty_df = apply_arrow_schema(
            pd.DataFrame(columns=MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA.names),
            MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA,
        )
        return empty_df, audit_k11_disparities_suppression(empty_df, k_min=k_min)

    raw = pd.concat(non_empty, ignore_index=True)
    suppressed_df = apply_2d_k11_disparity_suppression(raw, k_min=k_min)
    validated = validate_birdie_disparities_frame(suppressed_df, k_min=k_min)
    audit = audit_k11_disparities_suppression(validated, k_min=k_min)
    return validated, audit


def run_build_birdie_mail_disparities(
    *,
    corpora_dir: Path,
    private_panel_dir: Path,
    out_dir: Path,
) -> tuple[Path, dict[str, Any]]:
    """Run full self-reported race mail disparity build and write verified Parquet + ODCS."""
    nc_path = private_panel_dir / "nc_absentee_panel.parquet"
    fl_path = (
        corpora_dir
        / "w5_expansion"
        / "5b_policy_surveys_dv"
        / "healthy_elections_2020_fl_aggregate.parquet"
    )
    sc_path = (
        corpora_dir
        / "w3_race"
        / "external"
        / "companions"
        / "state_admin"
        / "race_sc"
        / "sc_absentee_race.parquet"
    )

    if not nc_path.is_file():
        raise FileNotFoundError(f"Missing NC absentee panel: {nc_path}")

    raw_shas: dict[str, str] = {"nc_absentee_panel.parquet": file_sha256(nc_path)}
    nc_df = pd.read_parquet(
        nc_path,
        columns=[
            "election_year",
            "county_fips_2022",
            "race",
            "ethnicity",
            "voting_method",
            "ballot_status",
            "ballot_send_dt",
            "ballot_rtn_dt",
            "uocava_flag",
        ],
    )
    fl_df: pd.DataFrame | None = None
    if fl_path.is_file():
        raw_shas["healthy_elections_2020_fl_aggregate.parquet"] = file_sha256(fl_path)
        fl_df = pd.read_parquet(fl_path)
    sc_df: pd.DataFrame | None = None
    if sc_path.is_file():
        raw_shas["sc_absentee_race.parquet"] = file_sha256(sc_path)
        sc_df = pd.read_parquet(sc_path)

    disp_df, audit = build_mail_disparities_table(
        nc_panel_df=nc_df,
        fl_agg_df=fl_df,
        sc_race_df=sc_df,
        k_min=K_SUPPRESSION_THRESHOLD,
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    out_pq = out_dir / BIRDIE_DISPARITIES_PARQUET_NAME
    target_pq, _ = write_parquet_with_receipt(
        disp_df,
        out_pq,
        source_urls=[
            "https://s3.amazonaws.com/dl.ncsbe.gov/ENRS/",
            "https://github.com/MEDSL/healthy_elections",
            "https://scvotes.gov/",
        ],
        entity_grain=ENTITY_GRAIN,
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={
            "states_covered": sorted(disp_df["State_Abbr"].unique().tolist()),
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
            "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
            "lost_votes_understatement_flag": True,
            "k11_audit": audit,
            "ga_excluded_reason": (
                "healthy_elections_2020_ga_county_stats.parquet omits integer race-by-mail "
                "denominators needed for k>=11 auditability"
            ),
        },
    )
    verify_parquet_receipt(target_pq)

    odcs_contract = build_odcs_contract_from_parquet(
        target_pq, DATASET_SPECS["mail_lifecycle_birdie_disparities_k11"]
    )
    assert_odcs_arrow_parity(target_pq, odcs_contract)
    write_odcs_contract(odcs_contract, out_dir / "mail_lifecycle_birdie_disparities_k11.odcs.json")

    states_list = sorted(disp_df["State_Abbr"].unique().tolist())
    logger.success(
        f"Wrote {BIRDIE_DISPARITIES_PARQUET_NAME}: {len(disp_df):,} rows across {states_list}, "
        f"published={audit['published_rows']:,}, suppressed={audit['suppressed_rows']:,}, "
        "zero_leaks_verified=True"
    )
    return target_pq, audit


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build k>=11 suppressed self-reported race mail disparity Parquet + ODCS."
    )
    corpora_root = Path.home() / "Work" / "corpora"
    parser.add_argument(
        "--corpora-dir",
        type=Path,
        default=Path(os.environ.get("EAVS_HARVESTS_DIR", str(corpora_root / "eavs_big_harvests"))),
    )
    parser.add_argument(
        "--private-panel-dir",
        type=Path,
        default=Path(
            os.environ.get("EAVS_PRIVATE_PANEL_DIR", str(corpora_root / "private_voter_panel"))
        ),
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=corpora_root / "eavs_big_harvests" / "w6_dreams" / "d4_mail_lifecycle",
    )
    args = parser.parse_args(argv)
    run_build_birdie_mail_disparities(
        corpora_dir=args.corpora_dir,
        private_panel_dir=args.private_panel_dir,
        out_dir=args.out_dir,
    )


if __name__ == "__main__":
    main()
