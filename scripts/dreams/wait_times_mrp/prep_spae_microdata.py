"""Individual-level MIT SPAE 2024 microdata extractor & county polling shock-feature builder.

Produces two immutable, receipt-backed Parquet outputs for Dream #5 Wave 2 MRP calibration:
1. ``county_polling_shock_features.parquet`` (``entity_grain="voter_aggregate"``):
   County-level (2022-vintage ``county_fips_2022``) polling-place operational shocks and covariates:
   - ``consolidation_load_spike_gt100pct`` (Abramson & Thrower 2025: >100% load spike across
     EAVS 2020-2024 after entry-error plausibility filtering, or PublicI 2012-2020 site-count
     consolidation and >=80%-coverage precincts-per-site ratios).
   - ``distance_jump_gt025mi`` (Cantoni 2020: >0.25 mi implied catchment-radius expansion from
     CDC SVI ``area_sqmi`` or PublicI cross-ZIP precinct consolidation moves).
   - ``density_calibrated_site_load`` (Abbasi et al. 2022: pairwise-complete in-person Election
     Day voter load calibrated by population density and LODES8 commuter inflow, propagating NaN
     when density or commuting inflow is unobserved).
   - NOAA 2024 Election Day and Early Voting weather (rain flags masked to <NA> when precipitation
     is missing), Verified Voting paperless DRE flags (preserving all-NA counties as <NA>),
     polling registry counts, and 2024 CES county benchmarks with Connecticut legacy counties
     (09001-09015) bridged cleanly to 2022 Planning Regions (09110-09190) via ``eavs_geo_bridge``.
2. ``spae_2024_mrp_design_matrix.parquet`` (``entity_grain="voter_aggregate"``):
   De-identified individual-level SPAE 2024 MRP design matrix extracted strictly in-memory from
   ``dataverse_files.zip`` (``mitu0051_output.tab`` with ``csv.QUOTE_NONE``), bridged to
   ``county_fips_2022`` via HUD USPS ``2026 Q3`` residential ratios (``res_ratio > 0``), preserving
   SPAE's 5-bin ordinal wait categories (``q12`` codes 1..5) strictly separate from continuous
   live wait-time telemetry, dropping all respondent identifiers (``caseid``, ``inputzip``,
   ``birthyr``, free-text responses), and joining county-level shock predictors.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
import json
from pathlib import Path
import re
from typing import Any
import zipfile

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.benchmarks.survey_spae_hud import (
    SPAE_2024_URL,
    SPAE_PREFERRED_TAB_MEMBER,
    _normalize_zip5_series,
    _resolve_state_abbr_series,
    _to_numeric_clean,
    normalize_hud_zip_county_crosswalk,
    resolve_spae_zip_member,
)
from companions.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.shocks_polls.wait_times_ingest import (
    COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME,
    normalize_county_polling_shock_features,
)
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, write_text_atomic

SPAE_MRP_PARQUET_NAME: str = "spae_2024_mrp_design_matrix.parquet"
PREP_SUMMARY_NAME: str = "wait_times_mrp_prep_summary.json"
TARGET_YEAR: int = 2024

_PUBLICI_MIN_PRECINCT_COVERAGE: float = 0.80
_EAVS_MIN_ACTIVE_VOTERS_PER_SITE: float = 20.0
_EAVS_MAX_SITES_PER_PRECINCT: float = 5.0
_EAVS_MODE_SUM_TOLERANCE: float = 1.05

_SPAE_MRP_RAW_COLS: frozenset[str] = frozenset(
    {
        "weight_stacked",
        "weight_final",
        "inputstate",
        "inputzip",
        "q1",
        "q4",
        "q5",
        "q12",
        "q16",
        "q17",
        "birthyr",
        "gender",
        "race",
        "hispanic",
        "educ",
        "faminc_new",
        "pid3",
    }
)

# MN1: Preserve SPAE 5-bin ordinal wait categories strictly separate from continuous telemetry.
SPAE_WAIT_BIN_LABELS: dict[int, str] = {
    1: "not_at_all",
    2: "under_10m",
    3: "10_to_30m",
    4: "31_to_60m",
    5: "over_60m",
}

_VOTING_MODE_LABELS: dict[int, str] = {
    1: "in_person_election_day",
    2: "in_person_early",
    3: "mail_or_absentee",
}

_GENDER_LABELS: dict[int, str] = {
    1: "male",
    2: "female",
}

_PID3_LABELS: dict[int, str] = {
    1: "democrat",
    2: "republican",
    3: "independent",
    4: "other",
    5: "not_sure",
}

SPAE_MRP_DESIGN_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("survey_obs_idx", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("hud_res_ratio", pa.float64()),
        ("is_primary_hud_county", pa.bool_()),
        ("weight_stacked", pa.float64()),
        ("weight_final", pa.float64()),
        ("mrp_weight_stacked", pa.float64()),
        ("mrp_weight_final", pa.float64()),
        ("state_unmatched_zip_share", pa.float64()),
        ("q1_voted_flag", pa.bool_()),
        ("voting_mode_label", pa.string()),
        ("is_in_person_voter", pa.bool_()),
        ("spae_wait_bin_valid", pa.bool_()),
        ("spae_wait_bin_code", pa.int64()),
        ("spae_wait_bin_label", pa.string()),
        ("spae_wait_over_30m_flag", pa.bool_()),
        ("spae_wait_over_60m_flag", pa.bool_()),
        ("q5_difficult_finding_flag", pa.bool_()),
        ("q16_equip_problem_flag", pa.bool_()),
        ("q17_pollworker_fair_poor_flag", pa.bool_()),
        ("age_band", pa.string()),
        ("gender_label", pa.string()),
        ("race_eth_omb1997", pa.string()),
        ("race_taxonomy_vintage", pa.string()),
        ("educ_band", pa.string()),
        ("income_band", pa.string()),
        ("pid3_label", pa.string()),
        ("county_consolidation_load_spike_gt100pct", pa.bool_()),
        ("county_distance_jump_gt025mi", pa.bool_()),
        ("county_density_calibrated_site_load", pa.float64()),
        ("county_pop_density_sqmi", pa.float64()),
        ("county_vote_center_indicator", pa.bool_()),
        ("county_inperson_ed_share_2024", pa.float64()),
        ("county_lodes_jobs_to_res_ratio", pa.float64()),
        ("county_noaa_ed_rain_any_flag", pa.bool_()),
        ("county_noaa_ed_heavy_rain_flag", pa.bool_()),
        ("county_ces_vv_turnout_rate", pa.float64()),
        ("county_ces_geo_bridged_ct_flag", pa.bool_()),
        ("county_has_paperless_dre_2024", pa.bool_()),
    ]
)

SPAE_MRP_DESIGN_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in SPAE_MRP_DESIGN_SCHEMA)

_COUNTY_CLEAN_RE = re.compile(r"\b(county|parish|borough|municipality|city and borough)\b", re.I)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


def _norm_county_name(raw: Any) -> str | None:
    if raw is None or pd.isna(raw):
        return None
    text = str(raw).strip().lower()
    if not text:
        return None
    text = _COUNTY_CLEAN_RE.sub(" ", text)
    text = _NON_ALNUM_RE.sub(" ", text).strip()
    return text or None


def read_spae_mrp_microdata_from_zip(
    zip_path: Path,
    *,
    member_name: str = SPAE_PREFERRED_TAB_MEMBER,
) -> pd.DataFrame:
    """Read individual-level SPAE 2024 MRP columns strictly in-memory with `csv.QUOTE_NONE`."""
    target = Path(zip_path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing SPAE ZIP archive: {target}")
    with zipfile.ZipFile(target, "r") as zf:
        resolved = resolve_spae_zip_member(zf, preferred=member_name)
        logger.info(f"Reading SPAE MRP microdata {resolved!r} in-memory from {target.name}")
        with zf.open(resolved, "r") as header_fh:
            raw_header = header_fh.readline().decode("utf-8-sig", errors="replace").rstrip("\r\n")
        headers = [col.strip().strip('"').strip("'") for col in raw_header.split("\t")]
        wanted = {c.lower() for c in _SPAE_MRP_RAW_COLS}
        selected_indices = [idx for idx, col in enumerate(headers) if col.lower() in wanted]
        with zf.open(resolved, "r") as data_fh:
            df = pd.read_csv(
                data_fh,
                sep="\t",
                encoding="utf-8-sig",
                quoting=csv.QUOTE_NONE,
                usecols=selected_indices,
                low_memory=False,
            )
    df.columns = [str(c).strip().strip('"').strip("'").lower() for c in df.columns]
    return df


def _apply_eavs_pollplace_plausibility_guard(frame: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Null implausible `pollplace_ed_tot` entry errors (M3) before county rollups or ratios."""
    out = frame.copy()
    sites = out["pollplace_ed_tot"].to_numpy(dtype=float)
    actv = out["regist_actv"].to_numpy(dtype=float)
    prec = out["precinct_tot"].to_numpy(dtype=float)

    too_few_voters = (
        np.isfinite(sites)
        & (sites > 0.0)
        & np.isfinite(actv)
        & (actv > 0.0)
        & ((actv / np.where(sites > 0.0, sites, 1.0)) < _EAVS_MIN_ACTIVE_VOTERS_PER_SITE)
    )
    too_many_vs_precinct = (
        np.isfinite(sites)
        & (sites > 0.0)
        & np.isfinite(prec)
        & (prec > 0.0)
        & (sites > (_EAVS_MAX_SITES_PER_PRECINCT * prec))
    )
    bad = too_few_voters | too_many_vs_precinct
    masked_count = int(bad.sum())
    if masked_count > 0:
        out.loc[bad, "pollplace_ed_tot"] = np.nan
    return out, masked_count


def _build_eavs_county_ops(
    eavs_bridge_path: Path,
    eavs_timeseries_path: Path,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Aggregate EAVS 2020 and 2024 operations to `county_fips_2022` with M3 & m3 guards."""
    bridge = pd.read_parquet(
        eavs_bridge_path,
        columns=[
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "Jurisdiction_Name",
            "county_fips_2020",
            "county_fips_2022",
        ],
    )
    ts_cols = [
        "eavs_row_id",
        "Year",
        "State_Abbr",
        "regist_tot",
        "regist_actv",
        "turnout_tot",
        "turnout_ed",
        "turnout_ev",
        "turnout_mail",
        "turnout_allmail",
        "precinct_tot",
        "pollplace_ed_tot",
        "pollplace_ev_tot",
        "pworker_tot",
    ]
    ts = pd.read_parquet(eavs_timeseries_path, columns=ts_cols)
    merged = bridge.loc[bridge["Year"].isin([2020, 2024])].merge(
        ts.loc[ts["Year"].isin([2020, 2024])],
        on=["eavs_row_id", "Year", "State_Abbr"],
        how="inner",
    )
    merged["county_fips_2022"] = normalize_county_fips(merged["county_fips_2022"])
    merged["county_fips_2020"] = normalize_county_fips(merged["county_fips_2020"])

    valid_2022 = merged.loc[merged["county_fips_2022"].notna()].copy()
    num_cols = [
        "regist_tot",
        "regist_actv",
        "turnout_tot",
        "turnout_ed",
        "turnout_ev",
        "turnout_mail",
        "turnout_allmail",
        "precinct_tot",
        "pollplace_ed_tot",
        "pollplace_ev_tot",
        "pworker_tot",
    ]
    for col in num_cols:
        s = pd.to_numeric(valid_2022[col], errors="coerce").astype("float64")
        valid_2022[col] = s.mask(s < 0.0, np.nan)

    # M3: Mask implausible EAVS pollplace_ed_tot entry errors at jurisdiction level first.
    valid_2022, juris_pollplace_masked = _apply_eavs_pollplace_plausibility_guard(valid_2022)

    # M3: Combine F1d (turnout_mail) and F1g (turnout_allmail) without double counting.
    # Where both are positive, use max() if summing would push modes > 1.05 * turnout_tot;
    # otherwise sum disjoint F1d + F1g partitions (e.g. MN/ID/NE/NM/OH mail-only precincts).
    t_ed = valid_2022["turnout_ed"].fillna(0.0)
    t_ev = valid_2022["turnout_ev"].fillna(0.0)
    t_m = valid_2022["turnout_mail"]
    t_am = valid_2022["turnout_allmail"]
    t_tot = valid_2022["turnout_tot"]
    both_mail_na = t_m.isna() & t_am.isna()
    both_mail_pos = (t_m.fillna(0.0) > 0.0) & (t_am.fillna(0.0) > 0.0)
    mail_sum = t_m.fillna(0.0) + t_am.fillna(0.0)
    mail_max = np.fmax(t_m.fillna(0.0), t_am.fillna(0.0))
    sum_exceeds = (
        t_tot.notna()
        & (t_tot > 0.0)
        & ((t_ed + t_ev + mail_sum) > (_EAVS_MODE_SUM_TOLERANCE * t_tot))
    )
    valid_2022["turnout_mail_combined"] = np.where(
        both_mail_na,
        np.nan,
        np.where(both_mail_pos & sum_exceeds, mail_max, mail_sum),
    )

    def _agg_year(year: int) -> pd.DataFrame:
        sub = valid_2022.loc[valid_2022["Year"] == year].copy()
        if sub.empty:
            return pd.DataFrame(columns=["county_fips_2022"])
        agg_cols = [
            "regist_tot",
            "regist_actv",
            "turnout_tot",
            "turnout_ed",
            "turnout_ev",
            "turnout_mail_combined",
            "precinct_tot",
            "pollplace_ed_tot",
            "pollplace_ev_tot",
            "pworker_tot",
        ]
        grouped = sub.groupby("county_fips_2022", as_index=False)[agg_cols].sum(min_count=1)

        # m3: Pairwise-complete town-level masking before summing for per-site load ratios
        # (prevents partial-county denominator mismatch in ME and other town-reporting states).
        pair_ed = (
            sub["turnout_ed"].notna()
            & sub["pollplace_ed_tot"].notna()
            & (sub["pollplace_ed_tot"] > 0.0)
        )
        sub["_pair_ed_num"] = np.where(pair_ed, sub["turnout_ed"], np.nan)
        sub["_pair_ed_den"] = np.where(pair_ed, sub["pollplace_ed_tot"], np.nan)

        pair_actv = (
            sub["regist_actv"].notna()
            & sub["pollplace_ed_tot"].notna()
            & (sub["pollplace_ed_tot"] > 0.0)
        )
        sub["_pair_actv_num"] = np.where(pair_actv, sub["regist_actv"], np.nan)
        sub["_pair_actv_den"] = np.where(pair_actv, sub["pollplace_ed_tot"], np.nan)

        pair_grp = sub.groupby("county_fips_2022", as_index=False)[
            ["_pair_ed_num", "_pair_ed_den", "_pair_actv_num", "_pair_actv_den"]
        ].sum(min_count=1)
        grouped = grouped.merge(pair_grp, on="county_fips_2022", how="left")
        return grouped

    y24 = _agg_year(2024)
    # Re-apply M3 plausibility check at county level as well.
    y24, county_pollplace_masked_24 = _apply_eavs_pollplace_plausibility_guard(y24)
    y24.loc[y24["pollplace_ed_tot"].isna(), ["_pair_ed_den", "_pair_actv_den"]] = np.nan

    y24 = y24.rename(
        columns={
            "regist_actv": "eavs_active_voters_2024",
            "turnout_tot": "eavs_turnout_tot_2024",
            "turnout_ed": "eavs_turnout_ed_2024",
            "turnout_ev": "eavs_turnout_ev_2024",
            "turnout_mail_combined": "eavs_turnout_mail_2024",
            "pollplace_ed_tot": "eavs_pollplace_ed_2024",
            "pollplace_ev_tot": "eavs_pollplace_ev_2024",
            "precinct_tot": "eavs_precinct_tot_2024",
            "pworker_tot": "eavs_pworker_tot_2024",
            "_pair_ed_num": "_pair_ed_num_24",
            "_pair_ed_den": "_pair_ed_den_24",
            "_pair_actv_num": "_pair_actv_num_24",
            "_pair_actv_den": "_pair_actv_den_24",
        }
    ).drop(columns=["regist_tot"])

    y20 = _agg_year(2020)
    y20, county_pollplace_masked_20 = _apply_eavs_pollplace_plausibility_guard(y20)
    y20.loc[y20["pollplace_ed_tot"].isna(), ["_pair_actv_den"]] = np.nan
    y20 = y20[
        [
            "county_fips_2022",
            "regist_actv",
            "pollplace_ed_tot",
            "_pair_actv_num",
            "_pair_actv_den",
        ]
    ].rename(
        columns={
            "regist_actv": "eavs_active_voters_2020",
            "pollplace_ed_tot": "eavs_pollplace_ed_2020",
            "_pair_actv_num": "_pair_actv_num_20",
            "_pair_actv_den": "_pair_actv_den_20",
        }
    )

    ops = y24.merge(y20, on="county_fips_2022", how="outer")

    # M3: Compute voting-mode shares and mask ALL three shares to NaN whenever
    # inperson_ed + early_ev + mail > 1.05 * turnout_tot (fixes 95+ IN/AR/IL/CT rows).
    tot = ops["eavs_turnout_tot_2024"]
    pos_tot = tot.notna() & (tot > 0.0)
    mode_sum = (
        ops["eavs_turnout_ed_2024"].fillna(0.0)
        + ops["eavs_turnout_ev_2024"].fillna(0.0)
        + ops["eavs_turnout_mail_2024"].fillna(0.0)
    )
    mode_implausible = pos_tot & (mode_sum > (_EAVS_MODE_SUM_TOLERANCE * tot))
    mode_shares_masked = int(mode_implausible.sum())

    ops["eavs_inperson_ed_share_2024"] = np.where(
        pos_tot & (~mode_implausible) & ops["eavs_turnout_ed_2024"].notna(),
        np.clip(ops["eavs_turnout_ed_2024"] / tot, 0.0, 1.0),
        np.nan,
    )
    ops["eavs_early_ev_share_2024"] = np.where(
        pos_tot & (~mode_implausible) & ops["eavs_turnout_ev_2024"].notna(),
        np.clip(ops["eavs_turnout_ev_2024"] / tot, 0.0, 1.0),
        np.nan,
    )
    ops["eavs_mail_share_2024"] = np.where(
        pos_tot & (~mode_implausible) & ops["eavs_turnout_mail_2024"].notna(),
        np.clip(ops["eavs_turnout_mail_2024"] / tot, 0.0, 1.0),
        np.nan,
    )

    ed_sites_24 = ops["eavs_pollplace_ed_2024"]
    prec_24 = ops["eavs_precinct_tot_2024"]
    ops["precincts_per_ed_site_2024"] = np.where(
        ed_sites_24.notna() & (ed_sites_24 > 0.0) & prec_24.notna(),
        prec_24 / ed_sites_24,
        np.nan,
    )
    valid_vc = (
        ed_sites_24.notna() & (ed_sites_24 > 0.0) & prec_24.notna() & (prec_24 > 0.0)
    ).fillna(False)
    ops["vote_center_indicator"] = pd.Series(
        (ed_sites_24 < (0.5 * prec_24)).fillna(False),
        index=ops.index,
        dtype="boolean",
    ).where(valid_vc)

    # m3: Pairwise-complete inperson_ed_voters_per_site (no dead fallback_num).
    ed_den_24 = ops["_pair_ed_den_24"].to_numpy(dtype=float)
    ed_num_24 = ops["_pair_ed_num_24"].to_numpy(dtype=float)
    ops["inperson_ed_voters_per_site"] = np.where(
        np.isfinite(ed_den_24) & (ed_den_24 > 0.0) & np.isfinite(ed_num_24),
        ed_num_24 / np.where(ed_den_24 > 0.0, ed_den_24, 1.0),
        np.nan,
    )

    actv_num_24 = ops["_pair_actv_num_24"].to_numpy(dtype=float)
    actv_den_24 = ops["_pair_actv_den_24"].to_numpy(dtype=float)
    actv_num_20 = ops["_pair_actv_num_20"].to_numpy(dtype=float)
    actv_den_20 = ops["_pair_actv_den_20"].to_numpy(dtype=float)
    load_24 = np.where(
        np.isfinite(actv_den_24) & (actv_den_24 > 0.0) & np.isfinite(actv_num_24),
        actv_num_24 / np.where(actv_den_24 > 0.0, actv_den_24, 1.0),
        np.nan,
    )
    load_20 = np.where(
        np.isfinite(actv_den_20) & (actv_den_20 > 0.0) & np.isfinite(actv_num_20),
        actv_num_20 / np.where(actv_den_20 > 0.0, actv_den_20, 1.0),
        np.nan,
    )
    ops["eavs_site_load_pct_change_2020_2024"] = np.where(
        np.isfinite(load_24) & np.isfinite(load_20) & (load_20 > 0.0),
        100.0 * (load_24 - load_20) / np.where(load_20 > 0.0, load_20, 1.0),
        np.nan,
    )

    ops = ops.drop(
        columns=[
            "_pair_ed_num_24",
            "_pair_ed_den_24",
            "_pair_actv_num_24",
            "_pair_actv_den_24",
            "_pair_actv_num_20",
            "_pair_actv_den_20",
        ]
    )

    bridge_2024 = valid_2022.loc[
        (valid_2022["Year"] == 2024) & valid_2022["county_fips_2020"].notna(),
        ["State_Abbr", "Jurisdiction_Name", "county_fips_2020", "county_fips_2022", "regist_tot"],
    ].copy()
    eavs_guard_stats = {
        "eavs_juris_pollplace_masked": juris_pollplace_masked,
        "eavs_county_pollplace_masked_2024": county_pollplace_masked_24,
        "eavs_county_pollplace_masked_2020": county_pollplace_masked_20,
        "eavs_mode_shares_masked_gt105pct": mode_shares_masked,
    }
    return ops, bridge_2024, eavs_guard_stats


def _build_publici_county_shocks(
    publici_sites_path: Path,
    hud_xwalk: pd.DataFrame,
    bridge_2024: pd.DataFrame,
    area_by_fips: Mapping[str, float],
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Compute PublicI 2012-2020 site consolidation, precinct relocation, and catchment jumps.

    Applies M6 (unambiguous `(State_Abbr, county_name)` bridge match FIRST, falling back to
    `facility_zip -> HUD primary county` ONLY when county_name is missing or ambiguous) and B1
    (excluding blank `precinct_id` from `distinct_precincts`, requiring >=80% non-empty
    `precinct_id` coverage in BOTH consecutive cycles before computing `precincts_per_site`
    spikes, and computing clean site-count load spikes `100 * (prev_s / curr_s - 1)` when
    `prev_s >= 2` and `curr_s >= 1`).
    """
    pub = pd.read_parquet(
        publici_sites_path,
        columns=[
            "Year",
            "State_Abbr",
            "county_name",
            "jurisdiction_name",
            "precinct_id",
            "facility_name",
            "facility_street_address",
            "facility_zip",
        ],
    )
    if pub.empty:
        return pd.DataFrame(columns=["county_fips_2022"]), {}

    pub = pub.copy()
    pub["State_Abbr"] = normalize_state_abbr(pub["State_Abbr"])
    pub["_zip5"] = _normalize_zip5_series(pub["facility_zip"])

    # M6: Priority 1 -- match unambiguous (State_Abbr, county_name) via eavs_geo_bridge FIRST.
    pub["county_fips_2022"] = pd.Series(None, index=pub.index, dtype="object")
    matched_by_name_count = 0
    if not bridge_2024.empty:
        b_names = (
            bridge_2024[["State_Abbr", "Jurisdiction_Name", "county_fips_2022"]].dropna().copy()
        )
        b_names["_norm"] = b_names["Jurisdiction_Name"].map(_norm_county_name)
        b_names = b_names.dropna(subset=["_norm"])
        counts = b_names.groupby(["State_Abbr", "_norm"])["county_fips_2022"].nunique()
        unambig = counts[counts == 1].index
        name_lookup = (
            b_names.drop_duplicates(["State_Abbr", "_norm"])
            .set_index(["State_Abbr", "_norm"])["county_fips_2022"]
            .reindex(unambig)
            .to_dict()
        )
        # Prefer explicit county_name; only fall back to jurisdiction_name if county_name is NA.
        candidate_names = pub["county_name"].fillna(pub["jurisdiction_name"])
        name_keys = list(
            zip(
                pub["State_Abbr"].tolist(),
                candidate_names.map(_norm_county_name).tolist(),
                strict=False,
            )
        )
        pub["county_fips_2022"] = [name_lookup.get(k) for k in name_keys]
        matched_by_name_count = int(pub["county_fips_2022"].notna().sum())

    # M6: Priority 2 -- fall back to facility_zip -> HUD primary county ONLY when name unmatched.
    hud_primary = (
        hud_xwalk.sort_values(
            ["zip", "res_ratio", "county_fips_2022"], ascending=[True, False, True]
        )
        .drop_duplicates("zip")
        .copy()
    )
    hud_primary["_hud_state"] = (
        hud_primary["county_fips_2022"].str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
    )
    zip_to_fips = dict(zip(hud_primary["zip"], hud_primary["county_fips_2022"], strict=False))
    zip_to_state = dict(zip(hud_primary["zip"], hud_primary["_hud_state"], strict=False))

    missing_mask = pub["county_fips_2022"].isna()
    matched_by_zip_fallback_count = 0
    if missing_mask.any():
        mapped_fips = pub.loc[missing_mask, "_zip5"].map(zip_to_fips)
        mapped_st = pub.loc[missing_mask, "_zip5"].map(zip_to_state)
        state_match = (mapped_st == pub.loc[missing_mask, "State_Abbr"].astype("object")).fillna(
            False
        )
        fallback_vals = mapped_fips.where(state_match, other=None)
        pub.loc[missing_mask, "county_fips_2022"] = fallback_vals
        matched_by_zip_fallback_count = int(fallback_vals.notna().sum())

    pub = pub.loc[pub["county_fips_2022"].notna() & pub["Year"].notna()].copy()
    if pub.empty:
        return pd.DataFrame(columns=["county_fips_2022"]), {
            "publici_rows_matched_by_county_name": matched_by_name_count,
            "publici_rows_matched_by_zip_fallback": matched_by_zip_fallback_count,
        }
    pub["county_fips_2022"] = normalize_county_fips(pub["county_fips_2022"])
    pub["Year"] = pd.to_numeric(pub["Year"], errors="coerce").astype("int64")

    # Canonical physical facility signature & strictly non-blank precinct key (B1).
    fn = pub["facility_name"].fillna("").astype(str).str.strip().str.lower()
    fa = pub["facility_street_address"].fillna("").astype(str).str.strip().str.lower()
    fz = pub["_zip5"].fillna("").astype(str)
    pub["_site_key"] = fn + "|" + fa + "|" + fz
    pub["_addr_key"] = np.where(fa != "", fa + "|" + fz, fn + "|" + fz)
    pub["_prec_key"] = pub["precinct_id"].fillna("").astype(str).str.strip().str.lower()
    pub["_has_prec"] = pub["_prec_key"] != ""
    pub["_prec_nonblank"] = pub["_prec_key"].where(pub["_has_prec"], other=None)

    cy = (
        pub.groupby(["county_fips_2022", "Year"], as_index=False)
        .agg(
            distinct_sites=("_site_key", "nunique"),
            distinct_precincts=("_prec_nonblank", "nunique"),
            precinct_id_coverage=("_has_prec", "mean"),
            rows=("_site_key", "size"),
        )
        .sort_values(["county_fips_2022", "Year"])
    )
    cy["precincts_per_site"] = np.where(
        (cy["distinct_sites"] > 0)
        & (cy["distinct_precincts"] > 0)
        & (cy["precinct_id_coverage"] >= _PUBLICI_MIN_PRECINCT_COVERAGE),
        cy["distinct_precincts"] / cy["distinct_sites"],
        np.nan,
    )

    prec_valid = pub.loc[
        pub["_has_prec"],
        ["county_fips_2022", "Year", "_prec_key", "_addr_key", "_zip5"],
    ]
    prec_dedup = prec_valid.drop_duplicates(["county_fips_2022", "Year", "_prec_key"])

    out_rows: list[dict[str, Any]] = []
    prec_by_county = {fips: grp for fips, grp in prec_dedup.groupby("county_fips_2022", sort=False)}

    for fips, grp in cy.groupby("county_fips_2022", sort=True):
        grp = grp.sort_values("Year")
        years = grp["Year"].tolist()
        sites = grp["distinct_sites"].to_numpy(dtype=float)
        pps = grp["precincts_per_site"].to_numpy(dtype=float)
        cov = grp["precinct_id_coverage"].to_numpy(dtype=float)
        area = area_by_fips.get(str(fips), np.nan)

        max_drop_pct = np.nan
        max_pps_spike_pct = np.nan
        max_site_load_spike_pct = np.nan
        max_radius_jump = np.nan

        if len(years) >= 2:
            drops: list[float] = []
            pps_spikes: list[float] = []
            site_load_spikes: list[float] = []
            jumps: list[float] = []
            for i in range(1, len(years)):
                prev_s, curr_s = sites[i - 1], sites[i]
                prev_p, curr_p = pps[i - 1], pps[i]
                prev_c, curr_c = cov[i - 1], cov[i]
                if prev_s >= 2.0 and curr_s >= 1.0:
                    drop_pct = max(0.0, 100.0 * (prev_s - curr_s) / prev_s)
                    drops.append(drop_pct)
                    # B1: Clean PublicI site-count consolidation load spike 100*(prev_s/curr_s - 1).
                    site_load_spikes.append(100.0 * (prev_s / curr_s - 1.0))
                    if np.isfinite(area) and area > 0.0 and curr_s < prev_s:
                        r_prev = float(np.sqrt(area / (np.pi * prev_s)))
                        r_curr = float(np.sqrt(area / (np.pi * curr_s)))
                        jumps.append(max(0.0, r_curr - r_prev))
                # B1: Only compute precincts_per_site spikes when BOTH cycles have >=80% coverage.
                if (
                    prev_c >= _PUBLICI_MIN_PRECINCT_COVERAGE
                    and curr_c >= _PUBLICI_MIN_PRECINCT_COVERAGE
                    and np.isfinite(prev_p)
                    and np.isfinite(curr_p)
                    and prev_p > 0.0
                ):
                    pps_spikes.append(100.0 * (curr_p - prev_p) / prev_p)
            if drops:
                max_drop_pct = float(np.max(drops))
            if pps_spikes:
                max_pps_spike_pct = float(np.max(pps_spikes))
            if site_load_spikes:
                max_site_load_spike_pct = float(np.max(site_load_spikes))
            if jumps:
                max_radius_jump = float(np.max(jumps))

        reloc_share = np.nan
        zip_change_share = np.nan
        pgrp = prec_by_county.get(fips)
        if pgrp is not None and len(years) >= 2:
            reloc_vals: list[float] = []
            zip_vals: list[float] = []
            by_yr = {yr: ydf for yr, ydf in pgrp.groupby("Year", sort=False)}
            for i in range(1, len(years)):
                df_prev = by_yr.get(years[i - 1])
                df_curr = by_yr.get(years[i])
                if df_prev is None or df_curr is None:
                    continue
                joined = df_prev.merge(
                    df_curr, on="_prec_key", how="inner", suffixes=("_prev", "_curr")
                )
                if len(joined) < 3:
                    continue
                reloc_vals.append(
                    float((joined["_addr_key_prev"] != joined["_addr_key_curr"]).mean())
                )
                both_zip = joined["_zip5_prev"].notna() & joined["_zip5_curr"].notna()
                if int(both_zip.sum()) >= 3:
                    zsub = joined.loc[both_zip]
                    zip_vals.append(float((zsub["_zip5_prev"] != zsub["_zip5_curr"]).mean()))
            if reloc_vals:
                reloc_share = float(np.max(reloc_vals))
            if zip_vals:
                zip_change_share = float(np.max(zip_vals))

        out_rows.append(
            {
                "county_fips_2022": str(fips),
                "publici_cycles_observed": int(len(years)),
                "publici_latest_site_count": int(sites[-1]),
                "publici_max_site_drop_pct": max_drop_pct,
                "publici_max_precincts_per_site_spike_pct": max_pps_spike_pct,
                "publici_precinct_relocation_share": reloc_share,
                "publici_precinct_zip_change_share": zip_change_share,
                "_publici_site_load_spike_pct": max_site_load_spike_pct,
                "_publici_catchment_radius_jump_miles": max_radius_jump,
            }
        )
    return pd.DataFrame(out_rows), {
        "publici_rows_matched_by_county_name": matched_by_name_count,
        "publici_rows_matched_by_zip_fallback": matched_by_zip_fallback_count,
    }


def _bridge_ces_county_2024(
    ces_path: Path,
    bridge_2024: pd.DataFrame,
    valid_2022_spine: set[str],
) -> pd.DataFrame:
    """Load CES 2024 county benchmarks (M5: excluding 100%-NA mode cols) and bridge CT legacy."""
    ces = pd.read_parquet(ces_path)
    ces24 = ces.loc[ces["Year"] == TARGET_YEAR].copy()
    if ces24.empty:
        return pd.DataFrame(columns=["county_fips_2022"])

    ces24["county_fips_raw"] = normalize_county_fips(ces24["county_fips_2022"])
    rate_cols = [
        ("vv_turnout_rate", "ces_vv_turnout_rate"),
        ("educ_ba_plus_share", "ces_educ_ba_plus_share"),
    ]

    # Direct matches already in the 2022 county spine (excluding CT legacy 09001-09015)
    is_ct_legacy = ces24["county_fips_raw"].str.startswith("090")
    is_direct = (~is_ct_legacy) & ces24["county_fips_raw"].isin(valid_2022_spine)

    direct_df = ces24.loc[is_direct].copy()
    direct_out = pd.DataFrame(
        {
            "county_fips_2022": direct_df["county_fips_raw"],
            "ces_effective_n": pd.to_numeric(direct_df["effective_n"], errors="coerce"),
            "ces_geo_bridged_ct_flag": pd.Series(False, index=direct_df.index, dtype="boolean"),
        }
    )
    for src, dst in rate_cols:
        direct_out[dst] = pd.to_numeric(direct_df[src], errors="coerce")

    # Legacy codes (CT 09001-09015 -> Planning Regions 09110-09190) bridged via eavs_geo_bridge
    legacy_df = ces24.loc[~is_direct].copy()
    bridged_rows: list[dict[str, Any]] = []
    if not legacy_df.empty and not bridge_2024.empty:
        bweights = bridge_2024.groupby(
            ["county_fips_2020", "county_fips_2022"], as_index=False
        ).agg(reg_weight=("regist_tot", "sum"), town_count=("county_fips_2022", "size"))
        bweights["alloc_w"] = np.where(
            bweights["reg_weight"].notna() & (bweights["reg_weight"] > 0),
            bweights["reg_weight"].astype("float64"),
            bweights["town_count"].astype("float64"),
        )
        src_totals = bweights.groupby("county_fips_2020")["alloc_w"].transform("sum")
        bweights["from_legacy_share"] = bweights["alloc_w"] / src_totals

        joined = legacy_df.merge(
            bweights,
            left_on="county_fips_raw",
            right_on="county_fips_2020",
            how="inner",
        )
        for target_fips, grp in joined.groupby("county_fips_2022_y", sort=True):
            w_arr = grp["alloc_w"].to_numpy(dtype=float)
            eff_n_apportioned = float(
                (
                    pd.to_numeric(grp["effective_n"], errors="coerce").fillna(0.0)
                    * grp["from_legacy_share"]
                ).sum()
            )
            row: dict[str, Any] = {
                "county_fips_2022": str(target_fips),
                "ces_effective_n": eff_n_apportioned if eff_n_apportioned > 0 else np.nan,
                "ces_geo_bridged_ct_flag": str(target_fips).startswith("091"),
            }
            for src, dst in rate_cols:
                vals = pd.to_numeric(grp[src], errors="coerce").to_numpy(dtype=float)
                ok = np.isfinite(vals) & np.isfinite(w_arr) & (w_arr > 0)
                row[dst] = (
                    float(np.sum(vals[ok] * w_arr[ok]) / np.sum(w_arr[ok])) if ok.any() else np.nan
                )
            bridged_rows.append(row)

    bridged_out = (
        pd.DataFrame(bridged_rows) if bridged_rows else pd.DataFrame(columns=direct_out.columns)
    )
    combined = pd.concat([direct_out, bridged_out], ignore_index=True)
    combined = combined.drop_duplicates(subset=["county_fips_2022"], keep="first")
    return combined


def build_county_polling_shock_features(
    *,
    eavs_bridge_path: Path,
    eavs_timeseries_path: Path,
    publici_sites_path: Path,
    hud_crosswalk_path: Path,
    lodes_county_path: Path,
    noaa_county_path: Path,
    cdc_svi_path: Path,
    ces_county_path: Path,
    verified_voting_path: Path,
    polling_registry_path: Path,
    spae_county_hud_path: Path | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build 2024 county-level polling shock and MRP covariate table at `county_fips_2022` grain."""
    hud_xwalk = normalize_hud_zip_county_crosswalk(pd.read_parquet(hud_crosswalk_path))
    eavs_ops, bridge_2024, eavs_guard_stats = _build_eavs_county_ops(
        eavs_bridge_path, eavs_timeseries_path
    )

    svi = pd.read_parquet(
        cdc_svi_path,
        columns=["county_fips_2022", "area_sqmi", "e_totpop"],
    ).copy()
    svi["county_fips_2022"] = normalize_county_fips(svi["county_fips_2022"])
    svi["area_sqmi"] = pd.to_numeric(svi["area_sqmi"], errors="coerce").astype("float64")
    svi["pop_total_2022"] = pd.to_numeric(svi["e_totpop"], errors="coerce").astype("float64")
    svi = svi.drop(columns=["e_totpop"]).drop_duplicates("county_fips_2022")
    svi["pop_density_sqmi"] = np.where(
        svi["area_sqmi"].notna() & (svi["area_sqmi"] > 0.0) & svi["pop_total_2022"].notna(),
        svi["pop_total_2022"] / svi["area_sqmi"],
        np.nan,
    )
    area_by_fips = dict(zip(svi["county_fips_2022"], svi["area_sqmi"], strict=False))

    lodes = pd.read_parquet(
        lodes_county_path,
        columns=[
            "county_fips_2022",
            "rac_total_jobs",
            "wac_total_jobs",
            "jobs_to_resident_workers_ratio",
            "od_res_cross_county_commute_share",
            "od_work_cross_county_inflow_share",
        ],
    ).copy()
    lodes["county_fips_2022"] = normalize_county_fips(lodes["county_fips_2022"])
    lodes = lodes.rename(
        columns={
            "rac_total_jobs": "lodes_rac_total_jobs",
            "wac_total_jobs": "lodes_wac_total_jobs",
            "jobs_to_resident_workers_ratio": "lodes_jobs_to_res_ratio",
            "od_res_cross_county_commute_share": "lodes_commute_outflow_share",
            "od_work_cross_county_inflow_share": "lodes_commute_inflow_share",
        }
    ).drop_duplicates("county_fips_2022")

    spine_fips = sorted(
        set(eavs_ops["county_fips_2022"].dropna().tolist())
        | set(svi["county_fips_2022"].dropna().tolist())
        | set(lodes["county_fips_2022"].dropna().tolist())
    )
    spine_set = set(spine_fips)
    base = pd.DataFrame({"county_fips_2022": spine_fips})
    base["Year"] = TARGET_YEAR
    base["State_Abbr"] = base["county_fips_2022"].str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
    base = base.loc[base["State_Abbr"].notna()].copy()

    publici_shocks, publici_match_stats = _build_publici_county_shocks(
        publici_sites_path,
        hud_xwalk,
        bridge_2024,
        area_by_fips,
    )

    noaa = pd.read_parquet(
        noaa_county_path,
        columns=[
            "Year",
            "county_fips_2022",
            "ed_prcp_mean_mm",
            "ed_rain_any_flag",
            "ed_heavy_rain_flag",
            "ed_snow_mean_mm",
            "ed_freeze_flag",
            "ev_rainy_day_share",
        ],
    )
    noaa24 = noaa.loc[noaa["Year"] == TARGET_YEAR].drop(columns=["Year"]).copy()
    noaa24["county_fips_2022"] = normalize_county_fips(noaa24["county_fips_2022"])
    noaa24 = noaa24.rename(
        columns={
            "ed_prcp_mean_mm": "noaa_ed_prcp_mean_mm",
            "ed_rain_any_flag": "noaa_ed_rain_any_flag",
            "ed_heavy_rain_flag": "noaa_ed_heavy_rain_flag",
            "ed_snow_mean_mm": "noaa_ed_snow_mean_mm",
            "ed_freeze_flag": "noaa_ed_freeze_flag",
            "ev_rainy_day_share": "noaa_ev_rainy_day_share",
        }
    ).drop_duplicates("county_fips_2022")
    # m3: Mask NOAA rain flags to <NA> whenever precipitation measurement is missing.
    prcp_present = noaa24["noaa_ed_prcp_mean_mm"].notna()
    noaa24["noaa_ed_rain_any_flag"] = (
        noaa24["noaa_ed_rain_any_flag"].astype("boolean").where(prcp_present)
    )
    noaa24["noaa_ed_heavy_rain_flag"] = (
        noaa24["noaa_ed_heavy_rain_flag"].astype("boolean").where(prcp_present)
    )

    ces24 = _bridge_ces_county_2024(ces_county_path, bridge_2024, spine_set)

    # m3: Verified Voting 2024 paperless DRE aggregated preserving all-NA counties as <NA>.
    vv = pd.read_parquet(
        verified_voting_path,
        columns=["eavs_row_id", "verifier_has_paperless_dre"],
    )
    b24_map = pd.read_parquet(
        eavs_bridge_path,
        columns=["eavs_row_id", "Year", "county_fips_2022"],
    )
    b24_map = b24_map.loc[b24_map["Year"] == TARGET_YEAR, ["eavs_row_id", "county_fips_2022"]]
    vv_joined = vv.merge(b24_map, on="eavs_row_id", how="inner").dropna(subset=["county_fips_2022"])
    vv_joined["county_fips_2022"] = normalize_county_fips(vv_joined["county_fips_2022"])
    vv_rows: list[dict[str, Any]] = []
    for fips, grp in vv_joined.groupby("county_fips_2022", sort=True):
        non_null = grp["verifier_has_paperless_dre"].dropna()
        val: Any = bool(non_null.astype(bool).any()) if not non_null.empty else pd.NA
        vv_rows.append({"county_fips_2022": str(fips), "has_paperless_dre_2024": val})
    vv_county = pd.DataFrame(vv_rows)
    if not vv_county.empty:
        vv_county["has_paperless_dre_2024"] = vv_county["has_paperless_dre_2024"].astype("boolean")

    reg = pd.read_parquet(polling_registry_path, columns=["county_fips_2022"])
    reg["county_fips_2022"] = normalize_county_fips(reg["county_fips_2022"])
    reg_cnt = (
        reg.dropna(subset=["county_fips_2022"])
        .groupby("county_fips_2022", as_index=False)
        .size()
        .rename(columns={"size": "registry_live_site_count"})
    )

    df = (
        base.merge(eavs_ops, on="county_fips_2022", how="left")
        .merge(publici_shocks, on="county_fips_2022", how="left")
        .merge(svi, on="county_fips_2022", how="left")
        .merge(lodes, on="county_fips_2022", how="left")
        .merge(noaa24, on="county_fips_2022", how="left")
        .merge(ces24, on="county_fips_2022", how="left")
        .merge(vv_county, on="county_fips_2022", how="left")
        .merge(reg_cnt, on="county_fips_2022", how="left")
    )

    if spae_county_hud_path is not None and Path(spae_county_hud_path).is_file():
        spae_c = pd.read_parquet(
            spae_county_hud_path,
            columns=["county_fips_2022", "wait_valid_n", "effective_n", "wait_over_30m_share"],
        ).copy()
        spae_c["county_fips_2022"] = normalize_county_fips(spae_c["county_fips_2022"])
        spae_c = spae_c.rename(
            columns={
                "wait_valid_n": "spae_wait_valid_n",
                "effective_n": "spae_effective_n",
                "wait_over_30m_share": "spae_wait_over_30m_share",
            }
        ).drop_duplicates("county_fips_2022")
        df = df.merge(spae_c, on="county_fips_2022", how="left")
    else:
        df["spae_wait_valid_n"] = pd.NA
        df["spae_effective_n"] = np.nan
        df["spae_wait_over_30m_share"] = np.nan

    # EAVS 2020->2024 implied catchment radius jump (miles)
    area_arr = df["area_sqmi"].to_numpy(dtype=float)
    s20_arr = df["eavs_pollplace_ed_2020"].to_numpy(dtype=float)
    s24_arr = df["eavs_pollplace_ed_2024"].to_numpy(dtype=float)
    valid_eavs_jump = (
        np.isfinite(area_arr)
        & (area_arr > 0.0)
        & np.isfinite(s20_arr)
        & (s20_arr >= 2.0)
        & np.isfinite(s24_arr)
        & (s24_arr >= 1.0)
    )
    eavs_radius_jump = np.where(
        valid_eavs_jump,
        np.maximum(
            0.0,
            np.sqrt(area_arr / (np.pi * np.where(valid_eavs_jump, s24_arr, 1.0)))
            - np.sqrt(area_arr / (np.pi * np.where(valid_eavs_jump, s20_arr, 1.0))),
        ),
        np.nan,
    )
    pub_radius_jump = (
        df["_publici_catchment_radius_jump_miles"].to_numpy(dtype=float)
        if "_publici_catchment_radius_jump_miles" in df.columns
        else np.full(len(df), np.nan)
    )
    with np.errstate(all="ignore"):
        df["catchment_radius_jump_miles"] = np.fmax(eavs_radius_jump, pub_radius_jump)

    # B1 + M1: Consolidation >100% load spike flag (Abramson & Thrower 2025)
    eavs_spike = df["eavs_site_load_pct_change_2020_2024"].to_numpy(dtype=float)
    pub_pps_spike = df["publici_max_precincts_per_site_spike_pct"].to_numpy(dtype=float)
    pub_site_spike = (
        df["_publici_site_load_spike_pct"].to_numpy(dtype=float)
        if "_publici_site_load_spike_pct" in df.columns
        else np.full(len(df), np.nan)
    )
    with np.errstate(all="ignore"):
        pub_combined_spike = np.fmax(pub_pps_spike, pub_site_spike)
        df["site_load_spike_pct"] = np.fmax(eavs_spike, pub_combined_spike)

    eavs_gt100 = np.isfinite(eavs_spike) & (eavs_spike > 100.0)
    pub_gt100 = np.isfinite(pub_combined_spike) & (pub_combined_spike > 100.0)
    any_spike_obs = np.isfinite(eavs_spike) | np.isfinite(pub_combined_spike)
    df["consolidation_load_spike_gt100pct"] = pd.Series(
        eavs_gt100 | pub_gt100,
        index=df.index,
        dtype="boolean",
    ).where(any_spike_obs)

    # M1: Emit 'no_spike' for observed non-shock counties and None (<NA>) for unobserved counties.
    shock_sources: list[str | None] = []
    for e_flag, p_flag, obs in zip(eavs_gt100, pub_gt100, any_spike_obs, strict=False):
        if not obs:
            shock_sources.append(None)
        elif e_flag and p_flag:
            shock_sources.append("both")
        elif e_flag:
            shock_sources.append("eavs_2020_2024")
        elif p_flag:
            shock_sources.append("publici_2012_2020")
        else:
            shock_sources.append("no_spike")
    df["consolidation_shock_source"] = pd.Series(shock_sources, index=df.index, dtype="string")

    # Distance jump >0.25 mi flag (Cantoni 2020)
    rad_jump = df["catchment_radius_jump_miles"].to_numpy(dtype=float)
    pub_drop = df["publici_max_site_drop_pct"].to_numpy(dtype=float)
    pub_zchg = df["publici_precinct_zip_change_share"].to_numpy(dtype=float)
    rad_gt025 = np.isfinite(rad_jump) & (rad_jump > 0.25)
    zip_reloc_shock = (
        np.isfinite(pub_drop) & (pub_drop > 0.0) & np.isfinite(pub_zchg) & (pub_zchg >= 0.10)
    )
    any_dist_obs = np.isfinite(rad_jump) | (np.isfinite(pub_drop) & np.isfinite(pub_zchg))
    df["distance_jump_gt025mi"] = pd.Series(
        rad_gt025 | zip_reloc_shock,
        index=df.index,
        dtype="boolean",
    ).where(any_dist_obs)

    # m3: Density-calibrated site load propagates NaN when density or commuting inflow is missing.
    base_load = df["inperson_ed_voters_per_site"].to_numpy(dtype=float)
    dens = df["pop_density_sqmi"].to_numpy(dtype=float)
    inflow = df["lodes_commute_inflow_share"].to_numpy(dtype=float)
    all_load_inputs_ok = (
        np.isfinite(base_load)
        & (base_load >= 0.0)
        & np.isfinite(dens)
        & (dens >= 0.0)
        & np.isfinite(inflow)
        & (inflow >= 0.0)
    )
    safe_dens = np.where(all_load_inputs_ok, dens, 0.0)
    safe_inflow = np.where(all_load_inputs_ok, inflow, 0.0)
    df["density_calibrated_site_load"] = np.where(
        all_load_inputs_ok,
        base_load * (1.0 + 0.25 * np.log1p(safe_dens / 100.0)) * (1.0 + safe_inflow),
        np.nan,
    )

    df = df.drop(
        columns=["_publici_catchment_radius_jump_miles", "_publici_site_load_spike_pct"],
        errors="ignore",
    )
    normalized = normalize_county_polling_shock_features(df)

    ct_bridged_count = int(normalized["ces_geo_bridged_ct_flag"].fillna(False).sum())
    shock_source_counts = {
        str(k): int(v)
        for k, v in normalized["consolidation_shock_source"].value_counts(dropna=False).items()
    }
    diagnostics = {
        "county_rows": int(len(normalized)),
        "distinct_states": int(normalized["State_Abbr"].nunique()),
        "consolidation_spike_gt100pct_counties": int(
            normalized["consolidation_load_spike_gt100pct"].fillna(False).sum()
        ),
        "consolidation_shock_source_counts": shock_source_counts,
        "distance_jump_gt025mi_counties": int(
            normalized["distance_jump_gt025mi"].fillna(False).sum()
        ),
        "density_calibrated_site_load_non_null": int(
            normalized["density_calibrated_site_load"].notna().sum()
        ),
        "publici_matched_counties": int(normalized["publici_cycles_observed"].notna().sum()),
        "ces_matched_counties": int(normalized["ces_vv_turnout_rate"].notna().sum()),
        "ces_ct_planning_regions_bridged": ct_bridged_count,
        "noaa_2024_matched_counties": int(normalized["noaa_ed_prcp_mean_mm"].notna().sum()),
        **eavs_guard_stats,
        **publici_match_stats,
    }
    return normalized, diagnostics


def _encode_age_band(birthyr_series: pd.Series) -> pd.Series:
    byr = _to_numeric_clean(birthyr_series)
    age = float(TARGET_YEAR) - byr
    labels: list[str | None] = []
    for val in age.tolist():
        if val is None or np.isnan(val) or val < 18 or val > 110:
            labels.append(None)
        elif val < 30:
            labels.append("18-29")
        elif val < 45:
            labels.append("30-44")
        elif val < 65:
            labels.append("45-64")
        else:
            labels.append("65+")
    return pd.Series(labels, index=birthyr_series.index, dtype="string")


def _encode_race_eth_omb1997(race_series: pd.Series, hisp_series: pd.Series) -> pd.Series:
    race = _to_numeric_clean(race_series)
    hisp = _to_numeric_clean(hisp_series)
    out: list[str | None] = []
    for r, h in zip(race.tolist(), hisp.tolist(), strict=False):
        if h == 1.0 or r == 3.0:
            out.append("hispanic")
        elif r == 1.0:
            out.append("white")
        elif r == 2.0:
            out.append("black")
        elif r == 4.0:
            out.append("asian")
        elif r is not None and not np.isnan(r):
            out.append("other")
        else:
            out.append(None)
    return pd.Series(out, index=race_series.index, dtype="string")


def _encode_educ_band(educ_series: pd.Series) -> pd.Series:
    ed = _to_numeric_clean(educ_series)
    out: list[str | None] = []
    for v in ed.tolist():
        if v in (1.0, 2.0):
            out.append("hs_or_less")
        elif v in (3.0, 4.0):
            out.append("some_college_2yr")
        elif v == 5.0:
            out.append("bachelors")
        elif v == 6.0:
            out.append("postgrad")
        else:
            out.append(None)
    return pd.Series(out, index=educ_series.index, dtype="string")


def _encode_income_band(inc_series: pd.Series) -> pd.Series:
    """Encode SPAE `faminc_new` cleanly: 97 -> 'prefer_not_to_say', missing/NaN -> None (m3)."""
    inc = _to_numeric_clean(inc_series)
    out: list[str | None] = []
    for v in inc.tolist():
        if v is None or np.isnan(v):
            out.append(None)
        elif v == 97.0:
            out.append("prefer_not_to_say")
        elif 1.0 <= v <= 4.0:
            out.append("under_40k")
        elif 5.0 <= v <= 8.0:
            out.append("40k_to_80k")
        elif 9.0 <= v <= 11.0:
            out.append("80k_to_150k")
        elif 12.0 <= v <= 16.0:
            out.append("150k_plus")
        else:
            out.append(None)
    return pd.Series(out, index=inc_series.index, dtype="string")


def build_spae_mrp_design_matrix(
    *,
    spae_zip_path: Path,
    hud_crosswalk_path: Path,
    county_features_df: pd.DataFrame,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Extract individual-level SPAE 2024 MRP design matrix bridged to `county_fips_2022`."""
    raw = read_spae_mrp_microdata_from_zip(spae_zip_path)
    hud = normalize_hud_zip_county_crosswalk(pd.read_parquet(hud_crosswalk_path))

    work = raw.copy()
    work["survey_obs_idx"] = np.arange(len(work), dtype="int64")
    work["_resp_state"] = _resolve_state_abbr_series(work)
    work["_zip5"] = _normalize_zip5_series(work["inputzip"])
    work["weight_stacked"] = _to_numeric_clean(work["weight_stacked"])
    work["weight_final"] = _to_numeric_clean(work["weight_final"])

    # Drop raw inputzip immediately after extracting _zip5
    work = work.drop(columns=["inputzip"], errors="ignore")

    valid_w = (
        work["weight_stacked"].notna()
        & np.isfinite(work["weight_stacked"])
        & (work["weight_stacked"] > 0.0)
    )
    work = work.loc[valid_w].copy()

    matched_zips = set(hud["zip"].dropna().tolist())
    is_matched = work["_zip5"].isin(matched_zips)
    total_w = float(work["weight_stacked"].sum())
    unmatched_w = float(work.loc[~is_matched, "weight_stacked"].sum())
    overall_unmatched_share = (unmatched_w / total_w) if total_w > 0.0 else 0.0
    unweighted_unmatched_share = float((~is_matched).mean()) if len(work) > 0 else 0.0

    st_tot = work.groupby("_resp_state")["weight_stacked"].sum()
    st_unm = work.loc[~is_matched].groupby("_resp_state")["weight_stacked"].sum()
    st_unm_map = (st_unm.reindex(st_tot.index, fill_value=0.0) / st_tot).to_dict()

    # Encode individual survey responses (MN1: strictly 5-bin ordinal wait categories!)
    q1 = _to_numeric_clean(work["q1"])
    q4 = _to_numeric_clean(work["q4"])
    q5 = _to_numeric_clean(work["q5"])
    q12 = _to_numeric_clean(work["q12"])
    q16 = _to_numeric_clean(work["q16"])
    q17 = _to_numeric_clean(work["q17"])
    gender_num = _to_numeric_clean(work["gender"])
    pid3_num = _to_numeric_clean(work["pid3"])

    wait_valid_mask = q12.isin([1.0, 2.0, 3.0, 4.0, 5.0])
    wait_code = (
        pd.Series(np.where(wait_valid_mask, q12, np.nan), index=work.index, dtype="float64")
        .round()
        .astype("Int64")
    )
    wait_label = wait_code.map(lambda v: SPAE_WAIT_BIN_LABELS.get(int(v)) if pd.notna(v) else None)

    work["q1_voted_flag"] = pd.Series(
        q1 == 6.0,
        index=work.index,
        dtype="boolean",
    ).where(q1.isin([1.0, 2.0, 3.0, 4.0, 5.0, 6.0]))
    work["voting_mode_label"] = q4.map(
        lambda v: (
            _VOTING_MODE_LABELS.get(int(v))
            if pd.notna(v) and int(v) in _VOTING_MODE_LABELS
            else None
        )
    )
    work["is_in_person_voter"] = q4.isin([1.0, 2.0]).astype("boolean")
    work["spae_wait_bin_valid"] = wait_valid_mask.astype("boolean")
    work["spae_wait_bin_code"] = wait_code
    work["spae_wait_bin_label"] = clean_opt_str(wait_label)
    work["spae_wait_over_30m_flag"] = pd.Series(
        q12.isin([4.0, 5.0]),
        index=work.index,
        dtype="boolean",
    ).where(wait_valid_mask)
    work["spae_wait_over_60m_flag"] = pd.Series(
        q12 == 5.0,
        index=work.index,
        dtype="boolean",
    ).where(wait_valid_mask)
    work["q5_difficult_finding_flag"] = pd.Series(
        q5.isin([1.0, 2.0]),
        index=work.index,
        dtype="boolean",
    ).where(q5.isin([1.0, 2.0, 3.0, 4.0]))
    work["q16_equip_problem_flag"] = pd.Series(
        q16 == 1.0,
        index=work.index,
        dtype="boolean",
    ).where(q16.isin([1.0, 2.0]))
    work["q17_pollworker_fair_poor_flag"] = pd.Series(
        q17.isin([3.0, 4.0]),
        index=work.index,
        dtype="boolean",
    ).where(q17.isin([1.0, 2.0, 3.0, 4.0]))
    work["age_band"] = _encode_age_band(work["birthyr"])
    work["gender_label"] = gender_num.map(
        lambda v: _GENDER_LABELS.get(int(v)) if pd.notna(v) and int(v) in _GENDER_LABELS else None
    )
    work["race_eth_omb1997"] = _encode_race_eth_omb1997(work["race"], work["hispanic"])
    work["race_taxonomy_vintage"] = "omb_1997"
    work["educ_band"] = _encode_educ_band(work["educ"])
    work["income_band"] = _encode_income_band(work["faminc_new"])
    work["pid3_label"] = pid3_num.map(
        lambda v: _PID3_LABELS.get(int(v)) if pd.notna(v) and int(v) in _PID3_LABELS else None
    )
    work["state_unmatched_zip_share"] = work["_resp_state"].map(st_unm_map).astype("float64")

    keep_pre_join = [
        "survey_obs_idx",
        "_zip5",
        "weight_stacked",
        "weight_final",
        "state_unmatched_zip_share",
        "q1_voted_flag",
        "voting_mode_label",
        "is_in_person_voter",
        "spae_wait_bin_valid",
        "spae_wait_bin_code",
        "spae_wait_bin_label",
        "spae_wait_over_30m_flag",
        "spae_wait_over_60m_flag",
        "q5_difficult_finding_flag",
        "q16_equip_problem_flag",
        "q17_pollworker_fair_poor_flag",
        "age_band",
        "gender_label",
        "race_eth_omb1997",
        "race_taxonomy_vintage",
        "educ_band",
        "income_band",
        "pid3_label",
    ]
    bridged = work.loc[is_matched, keep_pre_join].merge(
        hud,
        left_on="_zip5",
        right_on="zip",
        how="inner",
        copy=False,
    )
    bridged = bridged.drop(columns=["_zip5", "zip"], errors="ignore")
    bridged["Year"] = TARGET_YEAR
    bridged["county_fips_2022"] = normalize_county_fips(bridged["county_fips_2022"])
    bridged["State_Abbr"] = normalize_state_abbr(
        bridged["county_fips_2022"].str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
    )
    bridged = bridged.rename(columns={"res_ratio": "hud_res_ratio"})
    bridged["mrp_weight_stacked"] = bridged["weight_stacked"].astype("float64") * bridged[
        "hud_res_ratio"
    ].astype("float64")
    bridged["mrp_weight_final"] = bridged["weight_final"].astype("float64") * bridged[
        "hud_res_ratio"
    ].astype("float64")

    bridged = bridged.sort_values(
        ["survey_obs_idx", "hud_res_ratio", "county_fips_2022"],
        ascending=[True, False, True],
        kind="mergesort",
    )
    bridged["is_primary_hud_county"] = ~bridged.duplicated(subset=["survey_obs_idx"], keep="first")

    county_covars = county_features_df[
        [
            "county_fips_2022",
            "consolidation_load_spike_gt100pct",
            "distance_jump_gt025mi",
            "density_calibrated_site_load",
            "pop_density_sqmi",
            "vote_center_indicator",
            "eavs_inperson_ed_share_2024",
            "lodes_jobs_to_res_ratio",
            "noaa_ed_rain_any_flag",
            "noaa_ed_heavy_rain_flag",
            "ces_vv_turnout_rate",
            "ces_geo_bridged_ct_flag",
            "has_paperless_dre_2024",
        ]
    ].rename(
        columns={
            "consolidation_load_spike_gt100pct": "county_consolidation_load_spike_gt100pct",
            "distance_jump_gt025mi": "county_distance_jump_gt025mi",
            "density_calibrated_site_load": "county_density_calibrated_site_load",
            "pop_density_sqmi": "county_pop_density_sqmi",
            "vote_center_indicator": "county_vote_center_indicator",
            "eavs_inperson_ed_share_2024": "county_inperson_ed_share_2024",
            "lodes_jobs_to_res_ratio": "county_lodes_jobs_to_res_ratio",
            "noaa_ed_rain_any_flag": "county_noaa_ed_rain_any_flag",
            "noaa_ed_heavy_rain_flag": "county_noaa_ed_heavy_rain_flag",
            "ces_vv_turnout_rate": "county_ces_vv_turnout_rate",
            "ces_geo_bridged_ct_flag": "county_ces_geo_bridged_ct_flag",
            "has_paperless_dre_2024": "county_has_paperless_dre_2024",
        }
    )
    bridged = bridged.merge(county_covars, on="county_fips_2022", how="left")

    projected = project_allowlist_columns(bridged, SPAE_MRP_DESIGN_ALLOWLIST, strict=True)
    typed = apply_arrow_schema(projected, SPAE_MRP_DESIGN_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context=SPAE_MRP_PARQUET_NAME,
    )

    wait_valid_resp = int(
        typed.loc[typed["is_primary_hud_county"] & typed["spae_wait_bin_valid"]].shape[0]
    )
    county_wait_counts = (
        typed.loc[typed["spae_wait_bin_valid"]]
        .groupby("county_fips_2022")["survey_obs_idx"]
        .nunique()
    )
    diagnostics = {
        "total_spae_respondents": int(len(work)),
        "hud_matched_respondents": int(is_matched.sum()),
        "hud_unmatched_respondents": int((~is_matched).sum()),
        "hud_unmatched_zip_share_weighted": round(overall_unmatched_share, 6),
        "hud_unmatched_zip_share_unweighted": round(unweighted_unmatched_share, 6),
        "design_matrix_fractional_rows": int(len(typed)),
        "distinct_counties_in_design_matrix": int(typed["county_fips_2022"].nunique()),
        "distinct_states_in_design_matrix": int(typed["State_Abbr"].nunique()),
        "wait_valid_matched_respondents": wait_valid_resp,
        "counties_wait_valid_n_ge_10": int((county_wait_counts >= 10).sum()),
        "counties_wait_valid_n_ge_30": int((county_wait_counts >= 30).sum()),
        "spae_wait_bin_counts_primary": (
            typed.loc[
                typed["is_primary_hud_county"] & typed["spae_wait_bin_valid"],
                "spae_wait_bin_label",
            ]
            .value_counts()
            .to_dict()
        ),
    }
    return typed, diagnostics


def run_prep(
    *,
    output_dir: Path,
    spae_zip_path: Path,
    hud_crosswalk_path: Path,
    eavs_bridge_path: Path,
    eavs_timeseries_path: Path,
    publici_sites_path: Path,
    lodes_county_path: Path,
    noaa_county_path: Path,
    cdc_svi_path: Path,
    ces_county_path: Path,
    verified_voting_path: Path,
    polling_registry_path: Path,
    spae_county_hud_path: Path | None = None,
) -> dict[str, Any]:
    """Run full Dream #5 SPAE microdata & county shock-feature prep with verified receipts."""
    out_dir = Path(output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=MIN_FREE_DISK_GIB)

    county_df, county_diag = build_county_polling_shock_features(
        eavs_bridge_path=eavs_bridge_path,
        eavs_timeseries_path=eavs_timeseries_path,
        publici_sites_path=publici_sites_path,
        hud_crosswalk_path=hud_crosswalk_path,
        lodes_county_path=lodes_county_path,
        noaa_county_path=noaa_county_path,
        cdc_svi_path=cdc_svi_path,
        ces_county_path=ces_county_path,
        verified_voting_path=verified_voting_path,
        polling_registry_path=polling_registry_path,
        spae_county_hud_path=spae_county_hud_path,
    )

    spae_df, spae_diag = build_spae_mrp_design_matrix(
        spae_zip_path=spae_zip_path,
        hud_crosswalk_path=hud_crosswalk_path,
        county_features_df=county_df,
    )

    raw_hashes = {
        "spae_zip_sha256": file_sha256(spae_zip_path),
        "hud_crosswalk_sha256": file_sha256(hud_crosswalk_path),
        "eavs_geo_bridge_sha256": file_sha256(eavs_bridge_path),
        "publici_sites_sha256": file_sha256(publici_sites_path),
    }

    county_out = out_dir / COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME
    county_pq, county_rec = write_parquet_with_receipt(
        county_df,
        county_out,
        source_urls=[
            SPAE_2024_URL,
            "https://github.com/PublicI/us-polling-places",
            "https://lehd.ces.census.gov/data/lodes/LODES8/",
            "https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily",
            "https://www.huduser.gov/hudapi/public/usps",
        ],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_hashes,
        extra_meta=county_diag,
    )
    county_verified = verify_parquet_receipt(county_pq)

    spae_out = out_dir / SPAE_MRP_PARQUET_NAME
    spae_pq, spae_rec = write_parquet_with_receipt(
        spae_df,
        spae_out,
        source_urls=[
            SPAE_2024_URL,
            "https://www.huduser.gov/hudapi/public/usps",
        ],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256={
            "spae_zip_sha256": raw_hashes["spae_zip_sha256"],
            "hud_crosswalk_sha256": raw_hashes["hud_crosswalk_sha256"],
            "county_polling_shock_features_sha256": county_verified["parquet_sha256"],
        },
        extra_meta=spae_diag,
    )
    spae_verified = verify_parquet_receipt(spae_pq)

    summary = {
        "county_polling_shock_features": {
            "parquet_name": county_pq.name,
            "receipt_name": county_rec.name,
            "parquet_sha256": county_verified["parquet_sha256"],
            "diagnostics": county_diag,
        },
        "spae_2024_mrp_design_matrix": {
            "parquet_name": spae_pq.name,
            "receipt_name": spae_rec.name,
            "parquet_sha256": spae_verified["parquet_sha256"],
            "diagnostics": spae_diag,
        },
    }
    write_text_atomic(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        out_dir / PREP_SUMMARY_NAME,
    )
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build SPAE 2024 MRP design matrix and county polling shock features."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--spae-zip", type=Path, required=True)
    parser.add_argument("--hud-crosswalk", type=Path, required=True)
    parser.add_argument("--eavs-geo-bridge", type=Path, required=True)
    parser.add_argument("--eavs-timeseries", type=Path, required=True)
    parser.add_argument("--publici-sites", type=Path, required=True)
    parser.add_argument("--lodes-county", type=Path, required=True)
    parser.add_argument("--noaa-county", type=Path, required=True)
    parser.add_argument("--cdc-svi", type=Path, required=True)
    parser.add_argument("--ces-county", type=Path, required=True)
    parser.add_argument("--verified-voting", type=Path, required=True)
    parser.add_argument("--polling-registry", type=Path, required=True)
    parser.add_argument("--spae-county-hud", type=Path, default=None)
    args = parser.parse_args(argv)

    summary = run_prep(
        output_dir=args.output_dir,
        spae_zip_path=args.spae_zip,
        hud_crosswalk_path=args.hud_crosswalk,
        eavs_bridge_path=args.eavs_geo_bridge,
        eavs_timeseries_path=args.eavs_timeseries,
        publici_sites_path=args.publici_sites,
        lodes_county_path=args.lodes_county,
        noaa_county_path=args.noaa_county,
        cdc_svi_path=args.cdc_svi,
        ces_county_path=args.ces_county,
        verified_voting_path=args.verified_voting,
        polling_registry_path=args.polling_registry,
        spae_county_hud_path=args.spae_county_hud,
    )
    county_n = summary["county_polling_shock_features"]["diagnostics"]["county_rows"]
    spae_n = summary["spae_2024_mrp_design_matrix"]["diagnostics"]["design_matrix_fractional_rows"]
    logger.info(
        f"Prepared county shock features ({county_n} counties) and SPAE MRP design matrix "
        f"({spae_n} rows)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
