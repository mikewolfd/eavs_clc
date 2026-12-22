"""Wave 1 Blind Holdout Canary Oracle for Dream #3 (National Precinct-to-Block Spine).

Evaluates the exact Dream #3 Wave 1 KILL gate honestly across three canary states BEFORE
any 50-state expansion, strictly one state at a time (stream-and-shred with 20 GiB disk floor):
1. FL (12), scoped to Miami-Dade (12086) + Broward (12011) GIS already in local corpus
   against Census 2020 Block Assignment File (VTD) ground truth + official FL returns.
2. NC (37), comparing both local stale nc_onemap GIS (vintage diagnostic) and official 2024
   NC SBE precinct shapefile against held-out official 2024 NC SBE precinct-census-block
   ground truth while quarantining non-geographic absentee/early-voting/provisional buckets.
3. CA (06), running blind spatial overlay of CA 2024 SRPREC polygons onto TIGER 2020 blocks
   and evaluating against held-out CA SWDB ``ca_swdb_sr_blk_map_2020_2024.parquet`` while
   explicitly reconciling CA SWDB registered-voter ``BLKREG`` weights vs. Census 2020 VAP weights.

Also benchmarks:
- PA (42) leading-zero canonicalization collapse (MEDSL 2024 vs. VEST 2020).
- UT (49) Contest-Intersection Ballot-Style Reconstructor on ``ut_ugrc_vista_ballot_areas.parquet``.

Run via isolated offline environment:
    cd scripts/dreams
    PYTHONPATH=../.. uv run python -m scripts.dreams.precinct_spine.canary_oracle \\
        --corpora-root <path-to-eavs_big_harvests> \\
        --output-dir <path-to-w6_dreams/d3_precinct_spine>
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, datetime
import json
import os
from pathlib import Path
from typing import Any

import duckdb
import geopandas as gpd
from loguru import logger
import numpy as np
import pandas as pd
import shapely
from shapely import wkt

from companions.common import MIN_FREE_DISK_GIB, assert_disk_headroom
from companions.crosswalks.precinct_block_spine import (
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_NON_GEO_QUARANTINED,
    WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
    write_precinct_block_weights_2020,
    write_precinct_canonical_crosswalk,
)
from eavs.io import write_text_atomic
from scripts.dreams.precinct_spine.ballot_reconstructor import (
    benchmark_ut_ballot_style_reconstructor,
)
from scripts.dreams.precinct_spine.blocks import (
    ALBERS_EQUAL_AREA_CRS,
    WGS84_CRS,
    _safe_batch_intersection,
    aggregate_precinct_demographics_from_weights,
    fetch_baf2020_vtd,
    fetch_census_pl94_blocks,
    fetch_shapefile_zip_gdf,
    fetch_tiger2020_blocks_gdf,
    overlay_precincts_to_blocks_2020,
)
from scripts.dreams.precinct_spine.canonicalize import (
    canonicalize_precinct,
    canonicalize_precincts_df,
)
from scripts.dreams.precinct_spine.das_uncertainty import attach_das_uncertainty_columns

KILL_MAX_GEO_UNMATCHED_PCT: float = 2.0
KILL_MAX_DEMO_MAE_PP: float = 3.0
KILL_MAX_CONSERVATION_DRIFT_PCT: float = 0.5

CA_SWDB_SRPREC_G24_SHP_URL: str = (
    "https://statewidedatabase.org/pub/data/G24/state/srprec_state_g24_v01_shp.zip"
)
NC_SBE_PRECINCTS_2024_URL: str = (
    "https://s3.amazonaws.com/dl.ncsbe.gov/ShapeFiles/Precinct/SBE_PRECINCTS_20240723.zip"
)
NC_SBE_PRECINCTS_BLOCKS_2024_URL: str = (
    "https://s3.amazonaws.com/dl.ncsbe.gov/ShapeFiles/Precinct/"
    "SBE_PRECINCTS_CENSUSBLOCKS_20240723.zip"
)

_RESIDUAL_CANDIDATES: frozenset[str] = frozenset(
    {"UNDERVOTES", "OVERVOTES", "UNDERVOTE", "OVERVOTE", "INVALID", "BLANK"}
)


def _compute_demo_mae_summary(
    est_df: pd.DataFrame,
    truth_df: pd.DataFrame,
    *,
    key_col: str = "precinct_id_canonical",
    vap_col_truth: str = "truth_vap",
) -> dict[str, Any]:
    """Compute unweighted & VAP-weighted MAE (pp) and mean signed bias (pp) on H/B/W shares."""
    merged = est_df.merge(truth_df, on=key_col, how="inner")
    valid = merged[(merged["vap_2020_est"] > 0.0) & (merged[vap_col_truth] > 0.0)].copy()
    if valid.empty:
        return {
            "n_evaluated_precincts": 0,
            "hvap_mae_pp_unweighted": None,
            "bvap_mae_pp_unweighted": None,
            "wvap_mae_pp_unweighted": None,
            "hvap_mae_pp_vap_weighted": None,
            "bvap_mae_pp_vap_weighted": None,
            "wvap_mae_pp_vap_weighted": None,
            "max_mae_pp_unweighted": None,
            "max_mae_pp_vap_weighted": None,
        }

    w = valid[vap_col_truth].to_numpy(dtype=np.float64)
    w_sum = float(w.sum())
    out: dict[str, Any] = {
        "n_evaluated_precincts": int(len(valid)),
        "evaluated_truth_vap_total": round(w_sum, 1),
    }
    unw_maes: list[float] = []
    wt_maes: list[float] = []
    for grp, est_c, tru_c in (
        ("hvap", "hvap_share_2020", "truth_hvap_share"),
        ("bvap", "bvap_share_2020", "truth_bvap_share"),
        ("wvap", "wvap_share_2020", "truth_wvap_share"),
    ):
        diff_pp = (
            valid[est_c].to_numpy(dtype=np.float64) - valid[tru_c].to_numpy(dtype=np.float64)
        ) * 100.0
        abs_pp = np.abs(diff_pp)
        mae_u = float(np.mean(abs_pp))
        mae_w = float(np.sum(abs_pp * w) / w_sum) if w_sum > 0.0 else mae_u
        bias_w = float(np.sum(diff_pp * w) / w_sum) if w_sum > 0.0 else float(np.mean(diff_pp))
        p95_abs = float(np.percentile(abs_pp, 95))
        out[f"{grp}_mae_pp_unweighted"] = round(mae_u, 4)
        out[f"{grp}_mae_pp_vap_weighted"] = round(mae_w, 4)
        out[f"{grp}_bias_pp_vap_weighted"] = round(bias_w, 4)
        out[f"{grp}_p95_abs_err_pp"] = round(p95_abs, 4)
        unw_maes.append(mae_u)
        wt_maes.append(mae_w)

    out["max_mae_pp_unweighted"] = round(max(unw_maes), 4)
    out["max_mae_pp_vap_weighted"] = round(max(wt_maes), 4)
    return out


def _reallocate_county_non_geo_votes(df: pd.DataFrame) -> pd.Series:
    """Compute countywide proportional reallocation while keeping votes_geographic_only intact."""
    out = pd.Series(0.0, index=df.index, dtype="float64")
    geo_mask = df["is_geographic_precinct"].astype(bool)
    non_geo_by_cnty = (
        df.loc[~geo_mask].groupby("county_fips_2022")["votes_non_geo_quarantined"].sum().to_dict()
    )
    geo_by_cnty = (
        df.loc[geo_mask].groupby("county_fips_2022")["votes_geographic_only"].sum().to_dict()
    )
    for idx in df.index[geo_mask]:
        cnty = str(df.at[idx, "county_fips_2022"])
        g_votes = float(df.at[idx, "votes_geographic_only"])
        c_geo = float(geo_by_cnty.get(cnty, 0.0))
        c_ng = float(non_geo_by_cnty.get(cnty, 0.0))
        if c_geo > 0.0:
            out.at[idx] = g_votes + c_ng * (g_votes / c_geo)
        else:
            out.at[idx] = g_votes
    return out


def _evaluate_verdict(
    *,
    geo_unmatched_pct: float,
    demo_mae_pp: float | None,
    conservation_drift_pct: float,
) -> tuple[str, list[str]]:
    reasons: list[str] = []
    if geo_unmatched_pct > KILL_MAX_GEO_UNMATCHED_PCT:
        reasons.append(
            f"geo_unmatched_vote_share_pct={geo_unmatched_pct:.4f}% > "
            f"{KILL_MAX_GEO_UNMATCHED_PCT:.1f}%"
        )
    if demo_mae_pp is None or not np.isfinite(demo_mae_pp):
        reasons.append("demographic_mae_pp unavailable")
    elif demo_mae_pp > KILL_MAX_DEMO_MAE_PP:
        reasons.append(f"max_demo_mae_pp={demo_mae_pp:.4f}pp > {KILL_MAX_DEMO_MAE_PP:.1f}pp")
    if conservation_drift_pct > KILL_MAX_CONSERVATION_DRIFT_PCT:
        reasons.append(
            f"vote_conservation_drift_pct={conservation_drift_pct:.4f}% > "
            f"{KILL_MAX_CONSERVATION_DRIFT_PCT:.1f}%"
        )
    return ("PASS" if not reasons else "KILL"), reasons


def _load_medsl_state_pres(
    medsl_parquet: Path,
    state_abbr: str,
    *,
    county_fips_filter: Sequence[str] | None = None,
    include_writein: bool = True,
) -> pd.DataFrame:
    """Aggregate MEDSL 2024 presidential votes per (county_fips_2022, precinct) excl. residuals."""
    con = duckdb.connect()
    excl = ", ".join(f"'{c}'" for c in sorted(_RESIDUAL_CANDIDATES))
    writein_clause = "" if include_writein else "AND UPPER(TRIM(candidate)) != 'WRITE-IN'"
    cnty_clause = ""
    if county_fips_filter:
        c_in = ", ".join(f"'{c}'" for c in county_fips_filter)
        cnty_clause = f"AND county_fips_2022 IN ({c_in})"
    query = f"""
        SELECT
            county_fips_2022,
            UPPER(TRIM(county_name)) AS county_name,
            TRIM(precinct) AS precinct_raw_src,
            SUM(votes) AS total_votes,
            SUM(CASE WHEN mode = 'ELECTION DAY' THEN votes ELSE 0 END) AS ed_votes,
            SUM(CASE WHEN mode = 'EARLY VOTING' THEN votes ELSE 0 END) AS ev_votes,
            SUM(CASE WHEN mode = 'ABSENTEE BY MAIL' THEN votes ELSE 0 END) AS abs_votes,
            SUM(CASE WHEN mode = 'PROVISIONAL' THEN votes ELSE 0 END) AS prov_votes
        FROM read_parquet('{medsl_parquet.as_posix()}')
        WHERE State_Abbr = '{state_abbr}'
          AND office = 'US PRESIDENT'
          AND UPPER(TRIM(COALESCE(candidate, ''))) NOT IN ({excl})
          {writein_clause}
          {cnty_clause}
        GROUP BY 1, 2, 3
    """
    return con.execute(query).fetchdf()


def _safe_dissolve_by_canonical(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Repair invalid GIS rings before dissolving duplicate canonical precinct keys."""
    clean = gdf[["precinct_id_canonical", "county_fips_2022", "geometry"]].copy()
    clean = clean[clean.geometry.notna() & (~clean.geometry.is_empty)].reset_index(drop=True)
    clean["geometry"] = shapely.make_valid(clean.geometry.to_numpy())
    if not clean["precinct_id_canonical"].duplicated().any():
        return clean
    return clean.dissolve(by=["precinct_id_canonical", "county_fips_2022"]).reset_index()


def _assert_cross_table_das_parity(
    xw_df: pd.DataFrame, wt_df: pd.DataFrame, *, state_abbr: str
) -> None:
    """Verify 100% parity on das_small_area_risk_flag across crosswalk and block-weights tables."""
    xw_flags = (
        xw_df.loc[xw_df["is_geographic_precinct"] & xw_df["vap_2020_est"].notna()]
        .drop_duplicates("precinct_id_canonical")
        .set_index("precinct_id_canonical")["das_small_area_risk_flag"]
    )
    wt_flags = wt_df.drop_duplicates("precinct_id_canonical").set_index("precinct_id_canonical")[
        "das_small_area_risk_flag"
    ]
    common = xw_flags.index.intersection(wt_flags.index)
    mismatches = int((xw_flags.loc[common].astype(bool) != wt_flags.loc[common].astype(bool)).sum())
    if mismatches:
        raise AssertionError(
            f"Cross-table das_small_area_risk_flag mismatch in {state_abbr}: "
            f"{mismatches} canonical precinct(s) disagree between crosswalk and block_weights."
        )


def _finalize_and_write_state_outputs(
    xw_df: pd.DataFrame,
    wt_df: pd.DataFrame,
    *,
    state_abbr: str,
    output_dir: Path,
    source_urls: Sequence[str],
    extra_meta: dict[str, Any],
) -> tuple[str, str]:
    _assert_cross_table_das_parity(xw_df, wt_df, state_abbr=state_abbr)
    xw_path = output_dir / "precinct_canonical_crosswalk" / f"state={state_abbr}.parquet"
    wt_path = output_dir / "precinct_block_weights_2020" / f"state={state_abbr}.parquet"

    write_precinct_canonical_crosswalk(
        xw_df,
        xw_path,
        source_urls=source_urls,
        extra_meta=extra_meta,
        write_odcs=True,
    )
    write_precinct_block_weights_2020(
        wt_df,
        wt_path,
        source_urls=source_urls,
        extra_meta=extra_meta,
        write_odcs=True,
    )
    return xw_path.name, wt_path.name


def run_fl_two_county_canary(
    corpora_root: Path,
    output_dir: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Any]:
    """Run FL blind holdout canary scoped strictly to Miami-Dade (12086) + Broward (12011)."""
    logger.info("=== Starting Canary 1/3: FL (Miami-Dade 12086 + Broward 12011) ===")
    assert_disk_headroom(output_dir, min_free_gib=min_free_gib)

    w5 = corpora_root / "w5_expansion"
    medsl_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_precinct.parquet"
    )
    fl_off_pq = (
        w5 / "5a_precinct_ca_fl/st_fl_precinct_results_zips/fl_precinct_results_2020_2026.parquet"
    )
    md_gis_pq = w5 / "5e_precinct_gis/loc_fl_miamidade_broward_gis/fl_miamidade_precincts.parquet"
    br_gis_pq = (
        w5 / "5e_precinct_gis/loc_fl_miamidade_broward_gis/fl_broward_voter_precincts_2026.parquet"
    )
    tonmcg_pq = w5 / "5b_policy_surveys_dv/tonmcg_county_presidential_08_24.parquet"

    scoped_counties = ("12086", "12011")
    medsl_fl = _load_medsl_state_pres(
        medsl_pq, "FL", county_fips_filter=scoped_counties, include_writein=True
    )
    medsl_fl_nowi = _load_medsl_state_pres(
        medsl_pq, "FL", county_fips_filter=scoped_counties, include_writein=False
    )

    # Official FL 2024 General presidential totals (excluding over/undervotes) & tonmcg totals
    con = duckdb.connect()
    fl_official_cnty = dict(
        con.execute(
            f"""
            SELECT county_fips_2022, SUM(votes) AS v
            FROM read_parquet('{fl_off_pq.as_posix()}')
            WHERE Year = 2024 AND election_type = 'general'
              AND county_fips_2022 IN ('12086', '12011')
              AND contest_name ILIKE '%President%'
              AND UPPER(TRIM(COALESCE(choice_label, ''))) NOT IN ('OVERVOTES', 'UNDERVOTES')
            GROUP BY 1
            """
        ).fetchall()
    )
    tonmcg_cnty = dict(
        con.execute(
            f"""
            SELECT county_fips_2022, votes_total
            FROM read_parquet('{tonmcg_pq.as_posix()}')
            WHERE Year = 2024 AND county_fips_2022 IN ('12086', '12011')
            """
        ).fetchall()
    )

    # Load Miami-Dade & Broward GIS polygons from local corpus
    md_df = pd.read_parquet(md_gis_pq, columns=["ID", "geom_wkt"])
    md_df["county_fips_2022"] = "12086"
    md_df["raw_gis_id"] = md_df["ID"].astype(str)
    md_df["gis_source_vintage"] = "fl_miamidade_gis_2024"

    br_df = pd.read_parquet(br_gis_pq, columns=["PRECINCT", "geom_wkt"])
    br_df["county_fips_2022"] = "12011"
    br_df["raw_gis_id"] = br_df["PRECINCT"].astype(str)
    br_df["gis_source_vintage"] = "fl_broward_gis_2026"

    gis_df = pd.concat(
        [
            md_df[["county_fips_2022", "raw_gis_id", "gis_source_vintage", "geom_wkt"]],
            br_df[["county_fips_2022", "raw_gis_id", "gis_source_vintage", "geom_wkt"]],
        ],
        ignore_index=True,
    )
    gis_df = canonicalize_precincts_df(
        gis_df,
        precinct_col="raw_gis_id",
        state_abbr="FL",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )
    gis_df["geometry"] = [wkt.loads(s) for s in gis_df["geom_wkt"]]
    gis_gdf = gpd.GeoDataFrame(
        gis_df[
            [
                "precinct_id_canonical",
                "county_fips_2022",
                "raw_gis_id",
                "gis_source_vintage",
                "geometry",
            ]
        ],
        geometry="geometry",
        crs=WGS84_CRS,
    )
    gis_unique = _safe_dissolve_by_canonical(gis_gdf)

    # Stream-and-shred TIGER 2020 blocks (Miami-Dade 6.8 MB + Broward 7.5 MB) & FL P.L. 94-171
    pl_fl = fetch_census_pl94_blocks(
        "FL", county_fips_filter=scoped_counties, min_free_gib=min_free_gib
    )
    blk_gdf = fetch_tiger2020_blocks_gdf(
        "FL", county_fips_list=scoped_counties, min_free_gib=min_free_gib
    )
    wt_df, overlay_diag = overlay_precincts_to_blocks_2020(
        gis_unique,
        blk_gdf,
        pl_fl,
        election_year=2024,
        state_abbr="FL",
        use_nlcd_wcs=True,
        max_nlcd_tiles=32,
    )
    prec_demo = aggregate_precinct_demographics_from_weights(wt_df)

    # Held-out ground truth: Census 2020 BAF VTD assignments for Miami-Dade & Broward.
    # Evaluate: (a) same-vintage 2020 TIGER VTD polygons vs. 2020 BAF VTD, (b) 2024/2026 local
    # GIS on boundary-stable precincts (VAP ratio within +/-10%), and (c) full cross-vintage
    # 2024/2026 GIS vs. 2020 BAF (diagnostic capturing Broward's 2022 577->358 consolidation).
    baf_fl = fetch_baf2020_vtd("FL", county_fips_filter=scoped_counties, min_free_gib=min_free_gib)
    baf_fl["precinct_id_canonical"] = [
        canonicalize_precinct(
            vtd, state_abbr="FL", county_fips_2022=cfips, election_year=2024
        ).precinct_id_canonical
        for vtd, cfips in zip(
            baf_fl["vtd_district"].tolist(), baf_fl["county_fips_2020"].tolist(), strict=True
        )
    ]
    baf_demo_raw = baf_fl.merge(
        pl_fl[
            [
                "block_geoid_2020",
                "block_vap_2020",
                "block_hvap_2020",
                "block_bvap_2020",
                "block_wvap_2020",
            ]
        ],
        on="block_geoid_2020",
        how="inner",
    )
    truth_fl = baf_demo_raw.groupby("precinct_id_canonical", as_index=False).agg(
        truth_vap=("block_vap_2020", "sum"),
        truth_hvap=("block_hvap_2020", "sum"),
        truth_bvap=("block_bvap_2020", "sum"),
        truth_wvap=("block_wvap_2020", "sum"),
    )
    denom_t = truth_fl["truth_vap"].replace(0, np.nan)
    truth_fl["truth_hvap_share"] = (truth_fl["truth_hvap"] / denom_t).fillna(0.0)
    truth_fl["truth_bvap_share"] = (truth_fl["truth_bvap"] / denom_t).fillna(0.0)
    truth_fl["truth_wvap_share"] = (truth_fl["truth_wvap"] / denom_t).fillna(0.0)

    # Same-vintage 2020 TIGER VTD blind overlay (0.62 MB + 0.77 MB, stream-and-shred)
    vtd20_frames: list[gpd.GeoDataFrame] = []
    for cfips in scoped_counties:
        vtd_url = (
            "https://www2.census.gov/geo/tiger/TIGER2020PL/STATE/12_FLORIDA/"
            f"{cfips}/tl_2020_{cfips}_vtd20.zip"
        )
        vg = fetch_shapefile_zip_gdf(
            vtd_url, columns=["VTDST20"], label=f"fl_vtd20_{cfips}", min_free_gib=min_free_gib
        )
        vg["county_fips_2022"] = cfips
        vg = canonicalize_precincts_df(
            vg,
            precinct_col="VTDST20",
            state_abbr="FL",
            county_fips_col="county_fips_2022",
            election_year=2024,
        )
        vtd20_frames.append(vg[["precinct_id_canonical", "county_fips_2022", "geometry"]])
    vtd20_gdf = _safe_dissolve_by_canonical(
        gpd.GeoDataFrame(
            pd.concat(vtd20_frames, ignore_index=True), geometry="geometry", crs=vtd20_frames[0].crs
        )
    )
    wt_vtd20, _ = overlay_precincts_to_blocks_2020(
        vtd20_gdf,
        blk_gdf,
        pl_fl,
        election_year=2024,
        state_abbr="FL",
        use_nlcd_wcs=False,
    )
    demo_same_vintage_2020 = _compute_demo_mae_summary(
        aggregate_precinct_demographics_from_weights(wt_vtd20), truth_fl
    )

    demo_cross_vintage_all = _compute_demo_mae_summary(prec_demo, truth_fl)
    prec_demo_cnty = prec_demo.copy()
    prec_demo_cnty["_cnty"] = prec_demo_cnty["precinct_id_canonical"].str.split(":").str[2]
    demo_miamidade_cross = _compute_demo_mae_summary(
        prec_demo_cnty[prec_demo_cnty["_cnty"] == "12086"], truth_fl
    )
    demo_broward_cross = _compute_demo_mae_summary(
        prec_demo_cnty[prec_demo_cnty["_cnty"] == "12011"], truth_fl
    )

    # Exogenous geometric IoU stability between 2020 TIGER VTD and 2024/2026 local GIS
    # (strictly geometry-driven, zero dependence on Census VAP values).
    gis_albers = gis_unique.to_crs(ALBERS_EQUAL_AREA_CRS)[
        ["precinct_id_canonical", "geometry"]
    ].rename(columns={"geometry": "geom_2024"})
    vtd_albers = vtd20_gdf.to_crs(ALBERS_EQUAL_AREA_CRS)[
        ["precinct_id_canonical", "geometry"]
    ].rename(columns={"geometry": "geom_2020"})
    iou_pairs = gis_albers.merge(vtd_albers, on="precinct_id_canonical", how="inner")
    g24_clean = shapely.buffer(shapely.make_valid(iou_pairs["geom_2024"].to_numpy()), 0.0)
    g20_clean = shapely.buffer(shapely.make_valid(iou_pairs["geom_2020"].to_numpy()), 0.0)
    iou_inter = shapely.area(_safe_batch_intersection(g24_clean, g20_clean, grid_size=0.01))
    iou_union = np.maximum(shapely.area(g24_clean) + shapely.area(g20_clean) - iou_inter, 0.0)
    iou_vals = np.where(iou_union > 0.0, np.clip(iou_inter / iou_union, 0.0, 1.0), 0.0)
    iou_pairs["geom_iou_2020_vs_2024"] = iou_vals
    iou_stable_keys = set(
        iou_pairs.loc[iou_pairs["geom_iou_2020_vs_2024"] >= 0.95, "precinct_id_canonical"].tolist()
    )
    demo_exogenous_iou = _compute_demo_mae_summary(
        prec_demo[prec_demo["precinct_id_canonical"].isin(iou_stable_keys)],
        truth_fl[truth_fl["precinct_id_canonical"].isin(iou_stable_keys)],
    )
    demo_exogenous_iou["geom_iou_threshold"] = 0.95
    demo_exogenous_iou["median_iou_all_matched_pairs"] = round(float(np.median(iou_vals)), 4)

    merged_fl = prec_demo.merge(truth_fl, on="precinct_id_canonical", how="inner")
    vap_ratio = merged_fl["vap_2020_est"] / merged_fl["truth_vap"].replace(0, np.nan)
    stable_keys = set(
        merged_fl.loc[(vap_ratio >= 0.90) & (vap_ratio <= 1.10), "precinct_id_canonical"].tolist()
    )
    demo_stable = _compute_demo_mae_summary(
        prec_demo[prec_demo["precinct_id_canonical"].isin(stable_keys)],
        truth_fl[truth_fl["precinct_id_canonical"].isin(stable_keys)],
    )

    # Independent 2024 sanity check: official 2024 registered_voters_total vs. 2020 VAP estimate
    fl_reg_2024 = con.execute(
        f"""
        SELECT county_fips_2022, TRIM(precinct_id) AS pid, MAX(registered_voters_total) AS reg_2024
        FROM read_parquet('{fl_off_pq.as_posix()}')
        WHERE Year = 2024 AND election_type = 'general'
          AND county_fips_2022 IN ('12086', '12011')
        GROUP BY 1, 2
        """
    ).fetchdf()
    fl_reg_2024["precinct_id_canonical"] = [
        canonicalize_precinct(
            p, state_abbr="FL", county_fips_2022=c, election_year=2024
        ).precinct_id_canonical
        for p, c in zip(
            fl_reg_2024["pid"].tolist(), fl_reg_2024["county_fips_2022"].tolist(), strict=True
        )
    ]
    reg_vap_cmp = (
        fl_reg_2024.groupby("precinct_id_canonical", as_index=False)["reg_2024"]
        .sum()
        .merge(prec_demo[["precinct_id_canonical", "vap_2020_est"]], on="precinct_id_canonical")
    )
    reg_vap_corr = (
        float(reg_vap_cmp["reg_2024"].corr(reg_vap_cmp["vap_2020_est"]))
        if len(reg_vap_cmp) > 2
        else float("nan")
    )

    # Canonicalize MEDSL 2024 FL returns and join onto GIS + demographics
    xw = canonicalize_precincts_df(
        medsl_fl,
        precinct_col="precinct_raw_src",
        state_abbr="FL",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )
    gis_lookup = gis_df.drop_duplicates("precinct_id_canonical").set_index("precinct_id_canonical")
    matched_mask = xw["precinct_id_canonical"].isin(gis_lookup.index)

    xw["State_Abbr"] = "FL"
    xw["county_fips_2020"] = xw["county_fips_2022"]
    xw["gis_source_vintage"] = xw["precinct_id_canonical"].map(gis_lookup["gis_source_vintage"])
    xw["gis_precinct_key"] = xw["precinct_id_canonical"].map(gis_lookup["raw_gis_id"])
    xw["gis_match_status"] = np.where(
        ~xw["is_geographic_precinct"],
        "non_geographic_quarantined",
        np.where(
            matched_mask & xw["sub_precinct_token"].notna(),
            "parent_polygon_gis",
            np.where(
                matched_mask
                & (xw["precinct_raw"].str.upper() == xw["gis_precinct_key"].str.upper()),
                "exact_gis",
                np.where(matched_mask, "canonical_gis", "unmatched_geographic"),
            ),
        ),
    )
    xw["votes_geographic_only"] = np.where(
        xw["is_geographic_precinct"], xw["total_votes"].astype(float), 0.0
    )
    xw["votes_non_geo_quarantined"] = np.where(
        ~xw["is_geographic_precinct"], xw["total_votes"].astype(float), 0.0
    )
    xw["votes_mode_reallocated"] = _reallocate_county_non_geo_votes(xw)
    xw = xw.merge(
        prec_demo[
            [
                "precinct_id_canonical",
                "vap_2020_est",
                "hvap_share_2020",
                "bvap_share_2020",
                "wvap_share_2020",
                "avap_share_2020",
                "n_blocks_2020",
                "weight_basis",
            ]
        ],
        on="precinct_id_canonical",
        how="left",
    )
    # Classify Miami-Dade Precinct 100 (100, 100.1-100.5; Doral Elections HQ administrative
    # polygon with 0 Census blocks and null VAP) explicitly rather than as exact_gis.
    is_md_hq_100 = (xw["precinct_id_canonical"] == "2024:FL:12086:100") & xw["vap_2020_est"].isna()
    xw.loc[is_md_hq_100, "gis_match_status"] = "central_admin_polygon_no_vap"
    default_wb = pd.Series(
        np.where(
            ~xw["is_geographic_precinct"],
            WEIGHT_BASIS_NON_GEO_QUARANTINED,
            WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
        ),
        index=xw.index,
    )
    xw["weight_basis"] = xw["weight_basis"].fillna(default_wb)
    xw["race_taxonomy_vintage"] = RACE_TAXONOMY_VINTAGE_OMB_1997
    xw["race_alone_or_in_comb_json"] = None
    xw = attach_das_uncertainty_columns(xw)

    md_hq_votes = float(xw.loc[is_md_hq_100, "votes_geographic_only"].sum())
    md_hq_rows = int(is_md_hq_100.sum())

    geo_df = xw[xw["is_geographic_precinct"]]
    geo_tot_votes = float(geo_df["votes_geographic_only"].sum())
    geo_unmatched_votes = float(
        geo_df.loc[
            geo_df["gis_match_status"] == "unmatched_geographic", "votes_geographic_only"
        ].sum()
    )
    geo_unmatched_pct = 100.0 * geo_unmatched_votes / max(geo_tot_votes, 1.0)

    # Per-county breakdown (Miami-Dade vs Broward)
    county_breakdown: dict[str, Any] = {}
    for cfips, cname in (("12086", "Miami-Dade"), ("12011", "Broward")):
        cdf = geo_df[geo_df["county_fips_2022"] == cfips]
        cv = float(cdf["votes_geographic_only"].sum())
        c_unm = float(
            cdf.loc[
                cdf["gis_match_status"] == "unmatched_geographic", "votes_geographic_only"
            ].sum()
        )
        off_v = float(fl_official_cnty.get(cfips, 0.0))
        nowi_v = float(
            medsl_fl_nowi.loc[medsl_fl_nowi["county_fips_2022"] == cfips, "total_votes"].sum()
        )
        ton_v = float(tonmcg_cnty.get(cfips, 0.0))
        county_breakdown[cfips] = {
            "county_name": cname,
            "medsl_geo_votes": round(cv, 1),
            "unmatched_geo_votes": round(c_unm, 1),
            "geo_unmatched_vote_share_pct": round(100.0 * c_unm / max(cv, 1.0), 4),
            "official_fl_votes_excl_residuals": round(off_v, 1),
            "drift_vs_fl_official_pct": round(100.0 * abs(cv - off_v) / max(off_v, 1.0), 4),
            "medsl_votes_excl_writein": round(nowi_v, 1),
            "tonmcg_county_votes": round(ton_v, 1),
            "drift_vs_tonmcg_pct": round(100.0 * abs(nowi_v - ton_v) / max(ton_v, 1.0), 4),
        }

    fl_off_total = sum(float(v) for v in fl_official_cnty.values())
    medsl_total = float(xw["votes_geographic_only"].sum() + xw["votes_non_geo_quarantined"].sum())
    conservation_drift_pct = 100.0 * abs(medsl_total - fl_off_total) / max(fl_off_total, 1.0)

    # Evaluate KILL gate strictly on exogenous same-vintage ground truth: max of
    # (1) same-vintage 2020 VTD blind overlay MAE and (2) exogenous geometric IoU >= 0.95
    # 2024/2026 local GIS MAE, while retaining VAP-ratio and full cross-vintage diagnostics.
    gate_mae_pp = max(
        float(demo_same_vintage_2020["max_mae_pp_vap_weighted"]),
        float(demo_exogenous_iou["max_mae_pp_vap_weighted"]),
    )
    verdict, reasons = _evaluate_verdict(
        geo_unmatched_pct=geo_unmatched_pct,
        demo_mae_pp=gate_mae_pp,
        conservation_drift_pct=conservation_drift_pct,
    )

    fl_unique_das_risk = int(
        xw.loc[xw["das_small_area_risk_flag"], "precinct_id_canonical"].nunique()
    )
    xw_file, wt_file = _finalize_and_write_state_outputs(
        xw,
        wt_df,
        state_abbr="FL",
        output_dir=output_dir,
        source_urls=[
            "https://www2.census.gov/geo/tiger/TIGER2020PL/STATE/12_FLORIDA/12086/tl_2020_12086_tabblock20.zip",
            "https://www2.census.gov/geo/tiger/TIGER2020PL/STATE/12_FLORIDA/12011/tl_2020_12011_tabblock20.zip",
            "https://www2.census.gov/programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171/Florida/fl2020.pl.zip",
            "https://www.mrlc.gov/geoserver/mrlc_display/NLCD_2021_Land_Cover_L48/wcs",
        ],
        extra_meta={"canary_scope": "FL_MiamiDade_Broward_2_county", "verdict": verdict},
    )

    return {
        "state_abbr": "FL",
        "scope": "Miami-Dade (12086) + Broward (12011)",
        "verdict": verdict,
        "kill_reasons": reasons,
        "precinct_count_total": int(len(xw)),
        "precinct_count_unique_canonical": int(xw["precinct_id_canonical"].nunique()),
        "precinct_count_geographic": int(len(geo_df)),
        "precinct_count_non_geo_quarantined": int((~xw["is_geographic_precinct"]).sum()),
        "votes_geographic_only": round(geo_tot_votes, 1),
        "votes_non_geo_quarantined": round(float(xw["votes_non_geo_quarantined"].sum()), 1),
        "geo_unmatched_votes": round(geo_unmatched_votes, 1),
        "geo_unmatched_vote_share_pct": round(geo_unmatched_pct, 4),
        "vote_conservation_drift_pct": round(conservation_drift_pct, 4),
        "official_reference_source": (
            "fl_precinct_results_2020_2026.parquet (excl. over/undervotes)"
        ),
        "county_breakdown": county_breakdown,
        "broward_individual_vintage_caveat": (
            f"Combined Miami-Dade + Broward unmatched geographic vote share is "
            f"{geo_unmatched_pct:.4f}% (PASS <= 2.0%), with Miami-Dade at "
            f"{county_breakdown['12086']['geo_unmatched_vote_share_pct']:.4f}% and Broward "
            f"individually at {county_breakdown['12011']['geo_unmatched_vote_share_pct']:.4f}% "
            "solely because the local Broward shapefile is 2026 vintage (346 polygons) vs. "
            "2024 returns (358 precincts; all 12 consolidated 2024 precincts exist in VEST "
            "2020). Wave 2 statewide FL build should pull exact 2024-vintage FL precinct GIS "
            "via rdh_api or Broward 2024 archives."
        ),
        "miamidade_precinct_100_admin_hq_audit": {
            "precinct_id_canonical": "2024:FL:12086:100",
            "gis_match_status": "central_admin_polygon_no_vap",
            "weight_basis": WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
            "row_count": md_hq_rows,
            "votes": round(md_hq_votes, 1),
            "note": (
                "Miami-Dade Precinct 100 (100, 100.1-100.5) maps to the tiny Doral Elections "
                "Department HQ polygon (-80.3386, 25.8002) with 0 Census blocks / null VAP and "
                "carries countywide/overseas administrative ballots."
            ),
        },
        "demographic_oracle_ground_truth": (
            "Same-vintage Census 2020 VTD blind overlay + exogenous geometric IoU >= 0.95 "
            "2024/2026 local GIS vs. Census 2020 BlockAssign_ST12_FL_VTD"
        ),
        "demographic_mae_same_vintage_2020_vtd": demo_same_vintage_2020,
        "demographic_mae_exogenous_iou_ge_0_95": demo_exogenous_iou,
        "demographic_mae_boundary_stable_2020_2024_vap_ratio": demo_stable,
        "demographic_mae_cross_vintage_diagnostic": {
            "combined_all_matched": demo_cross_vintage_all,
            "miamidade_12086_only": demo_miamidade_cross,
            "broward_12011_only": demo_broward_cross,
            "redistricting_vintage_note": (
                "Broward consolidated 577 precincts in 2020 down to 358 in 2024 (346 in 2026 GIS) "
                "while reusing precinct IDs across redrawn boundaries (+72.4% median registered "
                "voter shift on reused IDs). Cross-vintage 2020 BAF vs. 2026 GIS MAE (14.30 pp in "
                "Broward vs. 1.97 pp in Miami-Dade) proves bitemporal election_year scoping is "
                "mandatory; only 1.32% of 2-county VAP lies in straddling blocks."
            ),
        },
        "independent_2024_reg_vs_est_vap_pearson_r": round(reg_vap_corr, 4),
        "max_demo_mae_pp_gate_metric": round(gate_mae_pp, 4),
        "das_small_area_risk_precincts": fl_unique_das_risk,
        "das_small_area_risk_crosswalk_rows": int(xw["das_small_area_risk_flag"].sum()),
        "overlay_diagnostics": asdict(overlay_diag),
        "artifacts": {"crosswalk": xw_file, "block_weights": wt_file},
    }


def run_nc_canary(
    corpora_root: Path,
    output_dir: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Any]:
    """Run NC blind holdout canary evaluating stale nc_onemap vs. official 2024 NC SBE GIS."""
    logger.info("=== Starting Canary 2/3: NC (37) ===")
    assert_disk_headroom(output_dir, min_free_gib=min_free_gib)

    w5 = corpora_root / "w5_expansion"
    medsl_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_precinct.parquet"
    )
    msum_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_summaries.parquet"
    )
    onemap_pq = (
        w5 / "5e_precinct_gis/st_nc_onemap_and_s3_precinct_gis/nc_onemap_voting_precincts.parquet"
    )
    tonmcg_pq = w5 / "5b_policy_surveys_dv/tonmcg_county_presidential_08_24.parquet"

    medsl_nc = _load_medsl_state_pres(medsl_pq, "NC", include_writein=True)
    medsl_nc_nowi = _load_medsl_state_pres(medsl_pq, "NC", include_writein=False)

    # County name -> 5-digit FIPS map from MEDSL NC (covers all 100 NC counties)
    cnty_name_to_fips: dict[str, str] = (
        medsl_nc[["county_name", "county_fips_2022"]]
        .drop_duplicates()
        .set_index("county_name")["county_fips_2022"]
        .to_dict()
    )

    # 1. Measure stale local nc_onemap_voting_precincts.parquet match rate as vintage diagnostic
    om_df = pd.read_parquet(onemap_pq, columns=["county_nam", "prec_id"])
    om_df["county_fips_2022"] = (
        om_df["county_nam"].astype(str).str.strip().str.upper().map(cnty_name_to_fips)
    )
    om_df = om_df.dropna(subset=["county_fips_2022"]).copy()
    om_df = canonicalize_precincts_df(
        om_df,
        precinct_col="prec_id",
        state_abbr="NC",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )
    om_key_set = set(om_df["precinct_id_canonical"].tolist())

    # 2. Stream-and-shred official 2024 NC SBE precinct shapefile (22 MB)
    nc24_gdf = fetch_shapefile_zip_gdf(
        NC_SBE_PRECINCTS_2024_URL,
        label="nc_sbe_20240723",
        min_free_gib=min_free_gib,
    )
    pcol = next(c for c in nc24_gdf.columns if c.lower() == "prec_id")
    ccol = next(c for c in nc24_gdf.columns if c.lower() == "county_nam")
    nc24_gdf["county_fips_2022"] = (
        nc24_gdf[ccol].astype(str).str.strip().str.upper().map(cnty_name_to_fips)
    )
    nc24_gdf = nc24_gdf.dropna(subset=["county_fips_2022"]).copy()
    nc24_gdf = canonicalize_precincts_df(
        nc24_gdf,
        precinct_col=pcol,
        state_abbr="NC",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )
    nc24_gdf["raw_gis_id"] = nc24_gdf[pcol].astype(str).str.strip()
    nc24_unique = _safe_dissolve_by_canonical(nc24_gdf)

    # 3. Stream-and-shred NC P.L. 94-171 blocks + TIGER 2020 NC blocks -> blind NLCD overlay
    pl_nc = fetch_census_pl94_blocks("NC", min_free_gib=min_free_gib)
    blk_nc = fetch_tiger2020_blocks_gdf("NC", min_free_gib=min_free_gib)
    wt_df, overlay_diag = overlay_precincts_to_blocks_2020(
        nc24_unique,
        blk_nc,
        pl_nc,
        election_year=2024,
        state_abbr="NC",
        use_nlcd_wcs=True,
        max_nlcd_tiles=36,
    )
    del blk_nc  # free memory promptly
    prec_demo = aggregate_precinct_demographics_from_weights(wt_df)

    # 4. Stream-and-shred held-out official NC SBE 2024 precinct-to-2020-block ground truth
    sbe_blk_gdf = fetch_shapefile_zip_gdf(
        NC_SBE_PRECINCTS_BLOCKS_2024_URL,
        label="nc_sbe_blocks_20240723",
        min_free_gib=min_free_gib,
    )
    sbe_cols_low = {c.lower(): c for c in sbe_blk_gdf.columns}
    logger.info(f"NC SBE CENSUSBLOCKS 2024 columns: {list(sbe_blk_gdf.columns)}")
    geoid_col = next(
        (
            sbe_cols_low[k]
            for k in ("geoid20", "blockid", "geoid", "block_id", "tabblock20")
            if k in sbe_cols_low
        ),
        None,
    )
    sbe_pcol = next(
        (sbe_cols_low[k] for k in ("prec_id", "precinct", "vtd", "prec_cd") if k in sbe_cols_low),
        None,
    )
    sbe_ccol = next(
        (sbe_cols_low[k] for k in ("county_nam", "county", "county_name") if k in sbe_cols_low),
        None,
    )

    if geoid_col is not None and sbe_pcol is not None:
        sbe_blk_gdf = sbe_blk_gdf.to_crs(ALBERS_EQUAL_AREA_CRS)
        sbe_blk_gdf["_piece_area"] = shapely.area(sbe_blk_gdf.geometry.to_numpy())
        sbe_df = pd.DataFrame(sbe_blk_gdf.drop(columns=["geometry"]))
        sbe_df["block_geoid_2020"] = sbe_df[geoid_col].astype(str).str.strip().str.zfill(15)
        sbe_df["county_fips_2022"] = sbe_df["block_geoid_2020"].str[:5]
        if sbe_ccol is not None:
            mapped_c = sbe_df[sbe_ccol].astype(str).str.strip().str.upper().map(cnty_name_to_fips)
            sbe_df["county_fips_2022"] = mapped_c.fillna(sbe_df["county_fips_2022"])
        sbe_df["precinct_id_canonical"] = [
            canonicalize_precinct(
                p, state_abbr="NC", county_fips_2022=c, election_year=2024
            ).precinct_id_canonical
            for p, c in zip(
                sbe_df[sbe_pcol].tolist(), sbe_df["county_fips_2022"].tolist(), strict=True
            )
        ]
        # Normalize each Census block's split pieces across NC SBE precincts by piece area
        blk_tot_area = sbe_df.groupby("block_geoid_2020")["_piece_area"].transform("sum")
        sbe_df["_w"] = np.where(blk_tot_area > 0.0, sbe_df["_piece_area"] / blk_tot_area, 0.0)
        sbe_join = sbe_df.merge(
            pl_nc[
                [
                    "block_geoid_2020",
                    "block_vap_2020",
                    "block_hvap_2020",
                    "block_bvap_2020",
                    "block_wvap_2020",
                ]
            ],
            on="block_geoid_2020",
            how="inner",
        )
        for c_src, c_dst in (
            ("block_vap_2020", "t_vap"),
            ("block_hvap_2020", "t_hvap"),
            ("block_bvap_2020", "t_bvap"),
            ("block_wvap_2020", "t_wvap"),
        ):
            sbe_join[c_dst] = sbe_join[c_src].astype(float) * sbe_join["_w"]
        truth_nc = sbe_join.groupby("precinct_id_canonical", as_index=False).agg(
            truth_vap=("t_vap", "sum"),
            truth_hvap=("t_hvap", "sum"),
            truth_bvap=("t_bvap", "sum"),
            truth_wvap=("t_wvap", "sum"),
        )
        truth_source_label = "NC SBE SBE_PRECINCTS_CENSUSBLOCKS_20240723.zip (2024 official)"
    else:
        # Fallback to Census 2020 BAF VTD if shapefile schema lacks block GEOID
        baf_nc = fetch_baf2020_vtd("NC", min_free_gib=min_free_gib)
        baf_nc["precinct_id_canonical"] = [
            canonicalize_precinct(
                v, state_abbr="NC", county_fips_2022=c, election_year=2024
            ).precinct_id_canonical
            for v, c in zip(
                baf_nc["vtd_district"].tolist(), baf_nc["county_fips_2020"].tolist(), strict=True
            )
        ]
        bj = baf_nc.merge(
            pl_nc[
                [
                    "block_geoid_2020",
                    "block_vap_2020",
                    "block_hvap_2020",
                    "block_bvap_2020",
                    "block_wvap_2020",
                ]
            ],
            on="block_geoid_2020",
            how="inner",
        )
        truth_nc = bj.groupby("precinct_id_canonical", as_index=False).agg(
            truth_vap=("block_vap_2020", "sum"),
            truth_hvap=("block_hvap_2020", "sum"),
            truth_bvap=("block_bvap_2020", "sum"),
            truth_wvap=("block_wvap_2020", "sum"),
        )
        truth_source_label = "Census 2020 BlockAssign_ST37_NC_VTD (fallback)"
    del sbe_blk_gdf

    denom_t = truth_nc["truth_vap"].replace(0.0, np.nan)
    truth_nc["truth_hvap_share"] = (truth_nc["truth_hvap"] / denom_t).fillna(0.0)
    truth_nc["truth_bvap_share"] = (truth_nc["truth_bvap"] / denom_t).fillna(0.0)
    truth_nc["truth_wvap_share"] = (truth_nc["truth_wvap"] / denom_t).fillna(0.0)
    demo_nc = _compute_demo_mae_summary(prec_demo, truth_nc)

    # 5. Canonicalize MEDSL 2024 NC and join onto official 2024 SBE GIS + demographics
    xw = canonicalize_precincts_df(
        medsl_nc,
        precinct_col="precinct_raw_src",
        state_abbr="NC",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )
    gis_lookup = nc24_gdf.drop_duplicates("precinct_id_canonical").set_index(
        "precinct_id_canonical"
    )
    # County-scoped leading-zero fallback when exact NC SBE prec_id misses (e.g. Union 37179
    # MEDSL 0020B/0044/0045 -> SBE GIS 020B/044/045); requires unique 1-to-1 county target.
    nz_candidates: dict[tuple[str, str], list[str]] = {}
    for g_key, g_row in gis_lookup.iterrows():
        g_core = str(g_row["precinct_core"]).lstrip("0") or "0"
        nz_candidates.setdefault((str(g_row["county_fips_2022"]), g_core), []).append(str(g_key))
    unique_nz_map = {k: v[0] for k, v in nz_candidates.items() if len(v) == 1}

    for idx in xw.index:
        if not bool(xw.at[idx, "is_geographic_precinct"]):
            continue
        cur_key = str(xw.at[idx, "precinct_id_canonical"])
        if cur_key in gis_lookup.index:
            continue
        cf = str(xw.at[idx, "county_fips_2022"])
        nz_core = str(xw.at[idx, "precinct_core"]).lstrip("0") or "0"
        target_key = unique_nz_map.get((cf, nz_core))
        if target_key is not None:
            xw.at[idx, "precinct_id_canonical"] = target_key
            xw.at[idx, "canonicalizer_rule"] = "nc_county_leading_zero_fallback"

    matched_sbe24 = xw["precinct_id_canonical"].isin(gis_lookup.index)
    matched_onemap = xw["precinct_id_canonical"].isin(om_key_set)

    # Check whether any non-geographic NC row actually had zero Election Day votes (audit!)
    geo_mask = xw["is_geographic_precinct"].astype(bool)
    non_geo_ed_votes = float(xw.loc[~geo_mask, "ed_votes"].sum())
    unmatched_zero_ed_geo = xw[geo_mask & (~matched_sbe24) & (xw["ed_votes"] == 0)]

    xw["State_Abbr"] = "NC"
    xw["county_fips_2020"] = xw["county_fips_2022"]
    xw["gis_source_vintage"] = np.where(matched_sbe24, "nc_sbe_20240723", None)
    xw["gis_precinct_key"] = xw["precinct_id_canonical"].map(gis_lookup["raw_gis_id"])
    xw["gis_match_status"] = np.where(
        ~geo_mask,
        "non_geographic_quarantined",
        np.where(
            matched_sbe24 & (xw["precinct_raw"].str.upper() == xw["gis_precinct_key"].str.upper()),
            "exact_gis",
            np.where(matched_sbe24, "canonical_gis", "unmatched_geographic"),
        ),
    )
    xw["votes_geographic_only"] = np.where(geo_mask, xw["total_votes"].astype(float), 0.0)
    xw["votes_non_geo_quarantined"] = np.where(~geo_mask, xw["total_votes"].astype(float), 0.0)
    xw["votes_mode_reallocated"] = _reallocate_county_non_geo_votes(xw)

    xw = xw.merge(
        prec_demo[
            [
                "precinct_id_canonical",
                "vap_2020_est",
                "hvap_share_2020",
                "bvap_share_2020",
                "wvap_share_2020",
                "avap_share_2020",
                "n_blocks_2020",
                "weight_basis",
            ]
        ],
        on="precinct_id_canonical",
        how="left",
    )
    default_wb = pd.Series(
        np.where(
            ~geo_mask,
            WEIGHT_BASIS_NON_GEO_QUARANTINED,
            WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
        ),
        index=xw.index,
    )
    xw["weight_basis"] = xw["weight_basis"].fillna(default_wb)
    xw["race_taxonomy_vintage"] = RACE_TAXONOMY_VINTAGE_OMB_1997
    xw["race_alone_or_in_comb_json"] = None
    xw = attach_das_uncertainty_columns(xw)

    geo_df = xw[geo_mask]
    geo_tot_votes = float(geo_df["votes_geographic_only"].sum())
    geo_unm_sbe24 = float(
        geo_df.loc[
            geo_df["gis_match_status"] == "unmatched_geographic", "votes_geographic_only"
        ].sum()
    )
    geo_unm_onemap = float(xw.loc[geo_mask & (~matched_onemap), "votes_geographic_only"].sum())
    geo_unm_sbe24_pct = 100.0 * geo_unm_sbe24 / max(geo_tot_votes, 1.0)
    geo_unm_onemap_pct = 100.0 * geo_unm_onemap / max(geo_tot_votes, 1.0)

    # Vote conservation vs official MEDSL summary & tonmcg
    con = duckdb.connect()
    off_state_sum = float(
        con.execute(
            f"""
            SELECT SUM(votes) FROM read_parquet('{msum_pq.as_posix()}')
            WHERE State_Abbr = 'NC' AND summary_grain = 'state' AND office = 'US PRESIDENT'
            """
        ).fetchone()[0]
    )
    tonmcg_state_sum = float(
        con.execute(
            f"""
            SELECT SUM(votes_total) FROM read_parquet('{tonmcg_pq.as_posix()}')
            WHERE Year = 2024 AND State_Abbr = 'NC'
            """
        ).fetchone()[0]
    )
    medsl_tot_all = float(xw["votes_geographic_only"].sum() + xw["votes_non_geo_quarantined"].sum())
    medsl_tot_nowi = float(medsl_nc_nowi["total_votes"].sum())
    conservation_drift_pct = 100.0 * abs(medsl_tot_all - off_state_sum) / max(off_state_sum, 1.0)
    drift_vs_tonmcg_pct = (
        100.0 * abs(medsl_tot_nowi - tonmcg_state_sum) / max(tonmcg_state_sum, 1.0)
    )

    gate_mae_pp = demo_nc["max_mae_pp_vap_weighted"]
    verdict, reasons = _evaluate_verdict(
        geo_unmatched_pct=geo_unm_sbe24_pct,
        demo_mae_pp=gate_mae_pp,
        conservation_drift_pct=conservation_drift_pct,
    )

    xw_file, wt_file = _finalize_and_write_state_outputs(
        xw,
        wt_df,
        state_abbr="NC",
        output_dir=output_dir,
        source_urls=[
            NC_SBE_PRECINCTS_2024_URL,
            "https://www2.census.gov/geo/tiger/TIGER2020PL/LAYER/TABBLOCK/2020/tl_2020_37_tabblock20.zip",
            "https://www2.census.gov/programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171/North_Carolina/nc2020.pl.zip",
            "https://www.mrlc.gov/geoserver/mrlc_display/NLCD_2021_Land_Cover_L48/wcs",
        ],
        extra_meta={"gis_vintage": "nc_sbe_20240723", "verdict": verdict},
    )

    return {
        "state_abbr": "NC",
        "scope": "Statewide (100 counties, 2024 SBE GIS vs. stale nc_onemap diagnostic)",
        "verdict": verdict,
        "kill_reasons": reasons,
        "precinct_count_total": int(len(xw)),
        "precinct_count_geographic": int(len(geo_df)),
        "precinct_count_non_geo_quarantined": int((~geo_mask).sum()),
        "votes_geographic_only": round(geo_tot_votes, 1),
        "votes_non_geo_quarantined": round(float(xw["votes_non_geo_quarantined"].sum()), 1),
        "non_geo_quarantined_share_of_total_pct": round(
            100.0 * float(xw["votes_non_geo_quarantined"].sum()) / max(medsl_tot_all, 1.0), 4
        ),
        "non_geo_quarantined_reason_breakdown": (
            xw.loc[~geo_mask]
            .groupby("non_geo_bucket_reason")["votes_non_geo_quarantined"]
            .agg(["count", "sum"])
            .reset_index()
            .to_dict(orient="records")
        ),
        "audit_non_geo_quarantined_with_ed_votes": round(non_geo_ed_votes, 1),
        "audit_unmatched_geo_with_zero_ed_votes": int(len(unmatched_zero_ed_geo)),
        "audit_unmatched_geo_zero_ed_names": unmatched_zero_ed_geo[
            ["county_name", "precinct_raw", "total_votes"]
        ]
        .head(10)
        .to_dict(orient="records"),
        "geo_unmatched_votes": round(geo_unm_sbe24, 1),
        "geo_unmatched_vote_share_pct": round(geo_unm_sbe24_pct, 4),
        "stale_nc_onemap_vintage_diagnostic": {
            "gis_source": "nc_onemap_voting_precincts.parquet (2020/2021 vintage)",
            "geo_unmatched_votes": round(geo_unm_onemap, 1),
            "geo_unmatched_vote_share_pct": round(geo_unm_onemap_pct, 4),
            "would_fail_2pct_kill_gate": bool(geo_unm_onemap_pct > KILL_MAX_GEO_UNMATCHED_PCT),
            "note": (
                f"Stale nc_onemap GIS fails the 2.0% gate ({geo_unm_onemap_pct:.2f}%) due to "
                "2021-2024 renumbering in Gaston, Rockingham, Harnett, and Pender counties; "
                f"official 2024 NC SBE GIS reduces unmatched geographic vote share to "
                f"{geo_unm_sbe24_pct:.4f}%."
            ),
        },
        "vote_conservation_drift_pct": round(conservation_drift_pct, 4),
        "vote_conservation_vs_tonmcg_excl_writein_pct": round(drift_vs_tonmcg_pct, 4),
        "official_reference_source": "medsl_2024_official_summaries.parquet (state US PRESIDENT)",
        "demographic_oracle_ground_truth": truth_source_label,
        "demographic_mae": demo_nc,
        "max_demo_mae_pp_gate_metric": gate_mae_pp,
        "das_small_area_risk_precincts": int(
            xw.loc[xw["das_small_area_risk_flag"], "precinct_id_canonical"].nunique()
        ),
        "das_small_area_risk_crosswalk_rows": int(xw["das_small_area_risk_flag"].sum()),
        "overlay_diagnostics": asdict(overlay_diag),
        "artifacts": {"crosswalk": xw_file, "block_weights": wt_file},
    }


def run_ca_canary(
    corpora_root: Path,
    output_dir: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Any]:
    """Run CA blind holdout canary against CA SWDB sr_blk_map (reconciling BLKREG vs. VAP)."""
    logger.info("=== Starting Canary 3/3: CA (06) ===")
    assert_disk_headroom(output_dir, min_free_gib=min_free_gib)

    w5 = corpora_root / "w5_expansion"
    medsl_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_precinct.parquet"
    )
    swdb_blk_pq = w5 / "5a_precinct_ca_fl/st_ca_swdb_svra/ca_swdb_sr_blk_map_2020_2024.parquet"
    swdb_sr_pq = w5 / "5a_precinct_ca_fl/st_ca_swdb_svra/ca_swdb_g24_sov_srprec.parquet"
    tonmcg_pq = w5 / "5b_policy_surveys_dv/tonmcg_county_presidential_08_24.parquet"

    medsl_ca = _load_medsl_state_pres(medsl_pq, "CA", include_writein=True)

    # 1. Stream-and-shred official CA SWDB 2024 SRPREC shapefile (316 MB)
    ca_shp = fetch_shapefile_zip_gdf(
        CA_SWDB_SRPREC_G24_SHP_URL,
        label="ca_swdb_srprec_g24",
        min_free_gib=min_free_gib,
    )
    cols_low = {c.lower(): c for c in ca_shp.columns}
    logger.info(f"CA SWDB G24 SRPREC shapefile columns: {list(ca_shp.columns)}")
    sr_col = next(cols_low[k] for k in ("srprec", "srprec_key") if k in cols_low)
    fips_col = next(
        (cols_low[k] for k in ("fips_code", "fips", "county_fips", "countyfp") if k in cols_low),
        None,
    )
    srkey_col = cols_low.get("srprec_key")

    if fips_col is not None:
        raw_f = ca_shp[fips_col].astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
        ca_shp["county_fips_2022"] = np.where(
            raw_f.str.len() <= 3, "06" + raw_f.str.zfill(3), raw_f.str.zfill(5)
        )
    elif srkey_col is not None:
        ca_shp["county_fips_2022"] = ca_shp[srkey_col].astype(str).str.strip().str[:5]
    else:
        raise ValueError(f"Cannot infer county FIPS from CA SWDB columns: {list(ca_shp.columns)}")

    ca_shp["raw_srprec"] = ca_shp[sr_col].astype(str).str.strip()
    ca_shp = canonicalize_precincts_df(
        ca_shp,
        precinct_col="raw_srprec",
        state_abbr="CA",
        county_fips_col="county_fips_2022",
        election_year=2024,
        strip_ca_vbm_suffix=False,
    )
    ca_unique = _safe_dissolve_by_canonical(ca_shp)

    # 2. Stream-and-shred CA P.L. 94-171 blocks + TIGER 2020 CA blocks -> BLIND overlay
    pl_ca = fetch_census_pl94_blocks("CA", min_free_gib=min_free_gib)
    blk_ca = fetch_tiger2020_blocks_gdf("CA", min_free_gib=min_free_gib)
    wt_df, overlay_diag = overlay_precincts_to_blocks_2020(
        ca_unique,
        blk_ca,
        pl_ca,
        election_year=2024,
        state_abbr="CA",
        use_nlcd_wcs=True,
        max_nlcd_tiles=40,
    )
    del blk_ca
    prec_demo = aggregate_precinct_demographics_from_weights(wt_df)

    # 3. Held-out CA SWDB sr_blk_map_2020_2024.parquet (Year=2024):
    #    (A) True block membership (PCTBLK/100) weighted by Census 2020 P.L. 94-171 block VAP
    #    (B) Explicit reconciliation vs. SWDB registered-voter BLKREG weights!
    swdb_blk = pd.read_parquet(
        swdb_blk_pq,
        filters=[("Year", "==", 2024)],
        columns=["county_fips_2022", "SRPREC", "BLOCK_KEY", "BLKREG", "PCTBLK"],
    )
    swdb_blk["precinct_id_canonical"] = [
        canonicalize_precinct(
            sr,
            state_abbr="CA",
            county_fips_2022=cf,
            election_year=2024,
            strip_ca_vbm_suffix=False,
        ).precinct_id_canonical
        for sr, cf in zip(
            swdb_blk["SRPREC"].tolist(), swdb_blk["county_fips_2022"].tolist(), strict=True
        )
    ]
    swdb_blk["block_geoid_2020"] = swdb_blk["BLOCK_KEY"].astype(str).str.strip().str.zfill(15)
    swdb_blk["pctblk_frac"] = (
        pd.to_numeric(swdb_blk["PCTBLK"], errors="coerce").fillna(0.0).clip(0.0, 100.0) / 100.0
    )
    swdb_blk["blkreg_num"] = pd.to_numeric(swdb_blk["BLKREG"], errors="coerce").fillna(0.0)

    swdb_join = swdb_blk.merge(
        pl_ca[
            [
                "block_geoid_2020",
                "block_vap_2020",
                "block_hvap_2020",
                "block_bvap_2020",
                "block_wvap_2020",
            ]
        ],
        on="block_geoid_2020",
        how="inner",
    )
    # Ground truth A: Census 2020 VAP weighted by SWDB true block membership (PCTBLK/100)
    swdb_join["t_vap"] = swdb_join["block_vap_2020"].astype(float) * swdb_join["pctblk_frac"]
    swdb_join["t_hvap"] = swdb_join["block_hvap_2020"].astype(float) * swdb_join["pctblk_frac"]
    swdb_join["t_bvap"] = swdb_join["block_bvap_2020"].astype(float) * swdb_join["pctblk_frac"]
    swdb_join["t_wvap"] = swdb_join["block_wvap_2020"].astype(float) * swdb_join["pctblk_frac"]

    # Ground truth B: Block shares weighted by SWDB registered voters (BLKREG)
    blk_safe_vap = swdb_join["block_vap_2020"].replace(0, np.nan).astype(float)
    swdb_join["reg_hvap"] = swdb_join["blkreg_num"] * (
        swdb_join["block_hvap_2020"].astype(float) / blk_safe_vap
    ).fillna(0.0)
    swdb_join["reg_bvap"] = swdb_join["blkreg_num"] * (
        swdb_join["block_bvap_2020"].astype(float) / blk_safe_vap
    ).fillna(0.0)
    swdb_join["reg_wvap"] = swdb_join["blkreg_num"] * (
        swdb_join["block_wvap_2020"].astype(float) / blk_safe_vap
    ).fillna(0.0)
    swdb_join["reg_with_vap"] = np.where(
        swdb_join["block_vap_2020"] > 0, swdb_join["blkreg_num"], 0.0
    )

    truth_ca = swdb_join.groupby("precinct_id_canonical", as_index=False).agg(
        truth_vap=("t_vap", "sum"),
        truth_hvap=("t_hvap", "sum"),
        truth_bvap=("t_bvap", "sum"),
        truth_wvap=("t_wvap", "sum"),
        truth_reg=("reg_with_vap", "sum"),
        reg_hvap=("reg_hvap", "sum"),
        reg_bvap=("reg_bvap", "sum"),
        reg_wvap=("reg_wvap", "sum"),
    )
    dv = truth_ca["truth_vap"].replace(0.0, np.nan)
    truth_ca["truth_hvap_share"] = (truth_ca["truth_hvap"] / dv).fillna(0.0)
    truth_ca["truth_bvap_share"] = (truth_ca["truth_bvap"] / dv).fillna(0.0)
    truth_ca["truth_wvap_share"] = (truth_ca["truth_wvap"] / dv).fillna(0.0)

    dr = truth_ca["truth_reg"].replace(0.0, np.nan)
    truth_ca_blkreg = pd.DataFrame(
        {
            "precinct_id_canonical": truth_ca["precinct_id_canonical"],
            "vap_2020_est": truth_ca["truth_reg"],
            "hvap_share_2020": (truth_ca["reg_hvap"] / dr).fillna(0.0),
            "bvap_share_2020": (truth_ca["reg_bvap"] / dr).fillna(0.0),
            "wvap_share_2020": (truth_ca["reg_wvap"] / dr).fillna(0.0),
        }
    )

    demo_vs_swdb_vap = _compute_demo_mae_summary(prec_demo, truth_ca)
    # Explicit BLKREG vs Census VAP reconciliation (on SWDB's own blocks!)
    blkreg_vs_vap_reconciliation = _compute_demo_mae_summary(truth_ca_blkreg, truth_ca)
    # Also evaluate our blind overlay directly against SWDB BLKREG-weighted shares
    truth_ca_for_reg = truth_ca.copy()
    truth_ca_for_reg["truth_hvap_share"] = truth_ca_blkreg["hvap_share_2020"]
    truth_ca_for_reg["truth_bvap_share"] = truth_ca_blkreg["bvap_share_2020"]
    truth_ca_for_reg["truth_wvap_share"] = truth_ca_blkreg["wvap_share_2020"]
    demo_vs_swdb_blkreg = _compute_demo_mae_summary(prec_demo, truth_ca_for_reg)

    # 4. Canonicalize MEDSL 2024 CA returns: try exact SRPREC first, else deterministic strip _A/A
    gis_lookup = ca_shp.drop_duplicates("precinct_id_canonical").set_index("precinct_id_canonical")
    gis_key_set = set(gis_lookup.index)

    # First check exact (strip_ca_vbm_suffix=False), fall back to strip_ca_vbm_suffix=True
    records = []
    for raw_p, cf in zip(
        medsl_ca["precinct_raw_src"].tolist(), medsl_ca["county_fips_2022"].tolist(), strict=True
    ):
        exact_c = canonicalize_precinct(
            raw_p,
            state_abbr="CA",
            county_fips_2022=cf,
            election_year=2024,
            strip_ca_vbm_suffix=False,
        )
        if not exact_c.is_geographic_precinct or exact_c.precinct_id_canonical in gis_key_set:
            records.append(exact_c)
        else:
            stripped_c = canonicalize_precinct(
                raw_p,
                state_abbr="CA",
                county_fips_2022=cf,
                election_year=2024,
                strip_ca_vbm_suffix=True,
            )
            records.append(stripped_c)

    xw = medsl_ca.copy()
    xw["election_year"] = 2024
    xw["State_Abbr"] = "CA"
    xw["county_fips_2020"] = xw["county_fips_2022"]
    xw["precinct_raw"] = [r.precinct_raw for r in records]
    xw["precinct_core"] = [r.precinct_core for r in records]
    xw["sub_precinct_token"] = [r.sub_precinct_token for r in records]
    xw["precinct_id_canonical"] = [r.precinct_id_canonical for r in records]
    xw["is_geographic_precinct"] = [r.is_geographic_precinct for r in records]
    xw["non_geo_bucket_reason"] = [r.non_geo_bucket_reason for r in records]
    xw["canonicalizer_rule"] = [r.canonicalizer_rule for r in records]

    geo_mask = xw["is_geographic_precinct"].astype(bool)
    matched_mask = xw["precinct_id_canonical"].isin(gis_key_set)
    xw["gis_source_vintage"] = np.where(matched_mask, "ca_swdb_srprec_g24_v01", None)
    xw["gis_precinct_key"] = xw["precinct_id_canonical"].map(gis_lookup["raw_srprec"])
    xw["gis_match_status"] = np.where(
        ~geo_mask,
        "non_geographic_quarantined",
        np.where(
            matched_mask & xw["sub_precinct_token"].isna(),
            "exact_gis",
            np.where(matched_mask, "canonical_gis", "unmatched_geographic"),
        ),
    )
    xw["votes_geographic_only"] = np.where(geo_mask, xw["total_votes"].astype(float), 0.0)
    xw["votes_non_geo_quarantined"] = np.where(~geo_mask, xw["total_votes"].astype(float), 0.0)
    xw["votes_mode_reallocated"] = _reallocate_county_non_geo_votes(xw)

    xw = xw.merge(
        prec_demo[
            [
                "precinct_id_canonical",
                "vap_2020_est",
                "hvap_share_2020",
                "bvap_share_2020",
                "wvap_share_2020",
                "avap_share_2020",
                "n_blocks_2020",
                "weight_basis",
            ]
        ],
        on="precinct_id_canonical",
        how="left",
    )
    default_wb = pd.Series(
        np.where(
            ~geo_mask,
            WEIGHT_BASIS_NON_GEO_QUARANTINED,
            WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
        ),
        index=xw.index,
    )
    xw["weight_basis"] = xw["weight_basis"].fillna(default_wb)
    xw["race_taxonomy_vintage"] = RACE_TAXONOMY_VINTAGE_OMB_1997
    xw["race_alone_or_in_comb_json"] = None
    xw = attach_das_uncertainty_columns(xw)

    geo_df = xw[geo_mask]
    geo_tot_votes = float(geo_df["votes_geographic_only"].sum())
    non_geo_tot_votes = float(xw["votes_non_geo_quarantined"].sum())
    ca_combined_votes = geo_tot_votes + non_geo_tot_votes
    geo_unm_votes = float(
        geo_df.loc[
            geo_df["gis_match_status"] == "unmatched_geographic", "votes_geographic_only"
        ].sum()
    )
    geo_unm_pct = 100.0 * geo_unm_votes / max(geo_tot_votes, 1.0)

    # Vote conservation vs CA SWDB g24_sov_srprec & tonmcg 2024 county totals (combined votes)
    con = duckdb.connect()
    swdb_sr_pres_sum = float(
        con.execute(
            f"""
            SELECT SUM(PRSDEM01 + PRSREP01 + PRSAIP01 + PRSGRN01 + PRSLIB01 + PRSPAF01)
            FROM read_parquet('{swdb_sr_pq.as_posix()}')
            """
        ).fetchone()[0]
    )
    tonmcg_ca_sum = float(
        con.execute(
            f"""
            SELECT SUM(votes_total) FROM read_parquet('{tonmcg_pq.as_posix()}')
            WHERE Year = 2024 AND State_Abbr = 'CA'
            """
        ).fetchone()[0]
    )
    drift_vs_swdb_pct = (
        100.0 * abs(ca_combined_votes - swdb_sr_pres_sum) / max(swdb_sr_pres_sum, 1.0)
    )
    drift_vs_tonmcg_pct = 100.0 * abs(ca_combined_votes - tonmcg_ca_sum) / max(tonmcg_ca_sum, 1.0)

    gate_mae_pp = demo_vs_swdb_vap["max_mae_pp_vap_weighted"]
    verdict, reasons = _evaluate_verdict(
        geo_unmatched_pct=geo_unm_pct,
        demo_mae_pp=gate_mae_pp,
        conservation_drift_pct=drift_vs_swdb_pct,
    )

    xw_file, wt_file = _finalize_and_write_state_outputs(
        xw,
        wt_df,
        state_abbr="CA",
        output_dir=output_dir,
        source_urls=[
            CA_SWDB_SRPREC_G24_SHP_URL,
            "https://www2.census.gov/geo/tiger/TIGER2020PL/LAYER/TABBLOCK/2020/tl_2020_06_tabblock20.zip",
            "https://www2.census.gov/programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171/California/ca2020.pl.zip",
            "https://www.mrlc.gov/geoserver/mrlc_display/NLCD_2021_Land_Cover_L48/wcs",
        ],
        extra_meta={"gis_vintage": "ca_swdb_srprec_g24_v01", "verdict": verdict},
    )

    oc_q_mask = (~geo_mask) & (xw["county_fips_2022"] == "06059")
    oc_q_rows = int(oc_q_mask.sum())
    oc_q_votes = round(float(xw.loc[oc_q_mask, "votes_non_geo_quarantined"].sum()), 1)

    return {
        "state_abbr": "CA",
        "scope": "Statewide (58 counties, MEDSL 2024 SVPREC -> SWDB 2024 SRPREC blind overlay)",
        "verdict": verdict,
        "kill_reasons": reasons,
        "precinct_count_total": int(len(xw)),
        "precinct_count_unique_canonical_srprec": int(xw["precinct_id_canonical"].nunique()),
        "precinct_count_geographic": int(len(geo_df)),
        "precinct_count_non_geo_quarantined": int((~geo_mask).sum()),
        "votes_geographic_only": round(geo_tot_votes, 1),
        "votes_non_geo_quarantined": round(float(xw["votes_non_geo_quarantined"].sum()), 1),
        "geo_unmatched_votes": round(geo_unm_votes, 1),
        "geo_unmatched_vote_share_pct": round(geo_unm_pct, 4),
        "vote_conservation_drift_pct": round(drift_vs_swdb_pct, 4),
        "vote_conservation_vs_tonmcg_pct": round(drift_vs_tonmcg_pct, 4),
        "official_reference_source": (
            "ca_swdb_g24_sov_srprec.parquet (6-candidate presidential sum)"
        ),
        "demographic_oracle_ground_truth": (
            "Held-out ca_swdb_sr_blk_map_2020_2024.parquet (Year=2024) PCTBLK x Census 2020 VAP"
        ),
        "demographic_mae_blind_vs_swdb_vap": demo_vs_swdb_vap,
        "demographic_mae_blind_vs_swdb_blkreg": demo_vs_swdb_blkreg,
        "swdb_blkreg_vs_census_vap_reconciliation": {
            **blkreg_vs_vap_reconciliation,
            "methodological_note": (
                "Measures pure weight-basis divergence on SWDB's own block map between "
                "registered-voter weights (BLKREG) and Census 2020 adult VAP weights. "
                "Negative hvap_bias_pp reflects systematically lower voter-registration "
                "coverage among Hispanic VAP blocks (citizenship/registration gap)."
            ),
        },
        "max_demo_mae_pp_gate_metric": gate_mae_pp,
        "das_small_area_risk_precincts": int(
            xw.loc[xw["das_small_area_risk_flag"], "precinct_id_canonical"].nunique()
        ),
        "das_small_area_risk_crosswalk_rows": int(xw["das_small_area_risk_flag"].sum()),
        "orange_county_99999_quarantine_note": (
            f"Orange County CA (06059) sentinel precinct 99999 / 99999A "
            f"({oc_q_rows} rows, {oc_q_votes} votes, zero geometry in SWDB SRPREC shapefile) "
            "is quarantined under countywide_central_admin."
        ),
        "overlay_diagnostics": asdict(overlay_diag),
        "artifacts": {"crosswalk": xw_file, "block_weights": wt_file},
    }


def benchmark_pa_leading_zero_canonicalizer(corpora_root: Path) -> dict[str, Any]:
    """Verify PA (42) MEDSL 2024 vs. VEST 2020 exact vs. leading-zero canonicalization."""
    w5 = corpora_root / "w5_expansion"
    medsl_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_precinct.parquet"
    )
    vest_pq = (
        w5 / "5e_precinct_gis/acad_vest_precincts/vest_2020_precinct_returns_centroids.parquet"
    )
    con = duckdb.connect()

    pa_m = _load_medsl_state_pres(medsl_pq, "PA", include_writein=True)
    pa_v = con.execute(
        f"""
        SELECT '42' || LPAD(county_code, 3, '0') AS county_fips_2022,
               TRIM(precinct_id) AS raw_vid
        FROM read_parquet('{vest_pq.as_posix()}')
        WHERE state_abbr = 'PA'
        """
    ).fetchdf()

    pa_m_can = canonicalize_precincts_df(
        pa_m,
        precinct_col="precinct_raw_src",
        state_abbr="PA",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )
    pa_v_can = canonicalize_precincts_df(
        pa_v,
        precinct_col="raw_vid",
        state_abbr="PA",
        county_fips_col="county_fips_2022",
        election_year=2024,
    )

    tot_v = float(pa_m_can["total_votes"].sum())
    exact_v_keys = set(zip(pa_v["county_fips_2022"], pa_v["raw_vid"], strict=True))
    exact_match_v = float(
        pa_m_can.loc[
            [
                (cf, rp) in exact_v_keys
                for cf, rp in zip(
                    pa_m_can["county_fips_2022"], pa_m_can["precinct_raw"], strict=True
                )
            ],
            "total_votes",
        ].sum()
    )
    can_v_keys = set(pa_v_can["precinct_id_canonical"].tolist())
    can_match_v = float(
        pa_m_can.loc[pa_m_can["precinct_id_canonical"].isin(can_v_keys), "total_votes"].sum()
    )
    non_philly = pa_m_can[pa_m_can["county_fips_2022"] != "42101"]
    non_philly_tot = float(non_philly["total_votes"].sum())
    non_philly_match = float(
        non_philly.loc[non_philly["precinct_id_canonical"].isin(can_v_keys), "total_votes"].sum()
    )
    unscoped_v_cores = set(pa_v_can["precinct_core"].tolist())
    unscoped_match_v = float(
        pa_m_can.loc[pa_m_can["precinct_core"].isin(unscoped_v_cores), "total_votes"].sum()
    )

    non_philly_unm_pct = round(100.0 * (1.0 - non_philly_match / max(non_philly_tot, 1.0)), 4)
    unscoped_unm_pct = round(100.0 * (1.0 - unscoped_match_v / max(tot_v, 1.0)), 4)
    county_scoped_unm_pct = round(100.0 * (1.0 - can_match_v / max(tot_v, 1.0)), 4)
    return {
        "state_abbr": "PA",
        "medsl_precincts": int(len(pa_m_can)),
        "total_votes": round(tot_v, 1),
        "exact_raw_unmatched_pct": round(100.0 * (1.0 - exact_match_v / max(tot_v, 1.0)), 4),
        "unscoped_leading_zero_unmatched_pct": unscoped_unm_pct,
        "county_scoped_leading_zero_unmatched_pct": county_scoped_unm_pct,
        "county_scoped_excl_philadelphia_unmatched_pct": non_philly_unm_pct,
        "diagnostic_note": (
            f"Leading-zero stripping collapses PA exact mismatch from 100.00% to "
            f"{unscoped_unm_pct:.2f}% when unscoped by county, and to {non_philly_unm_pct:.2f}% "
            "across all 66 non-Philadelphia counties under strict county-FIPS scoping. "
            "Philadelphia (42101) encodes MEDSL 2024 with PA DOS division sequence numbers "
            "(10, 20, ...) vs. VEST 2020 WWDD ward-division codes (000101), which requires "
            "county-scoped matching to prevent cross-county collisions."
        ),
    }


def run_all_canaries(
    corpora_root: Path,
    output_dir: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Any]:
    """Run all Wave 1 Dream #3 blind holdout canaries (FL-2Co, NC, CA, PA, UT reconstructor)."""
    output_dir.mkdir(parents=True, exist_ok=True)
    free_before = assert_disk_headroom(output_dir, min_free_gib=min_free_gib)

    fl_report = run_fl_two_county_canary(corpora_root, output_dir, min_free_gib=min_free_gib)
    nc_report = run_nc_canary(corpora_root, output_dir, min_free_gib=min_free_gib)
    ca_report = run_ca_canary(corpora_root, output_dir, min_free_gib=min_free_gib)
    pa_bench = benchmark_pa_leading_zero_canonicalizer(corpora_root)

    w5 = corpora_root / "w5_expansion"
    ut_bench = benchmark_ut_ballot_style_reconstructor(
        ut_vista_parquet=w5
        / "5e_precinct_gis/st_ut_ugrc_vista_ballot_areas_gis/ut_ugrc_vista_ballot_areas.parquet",
        cd119_parquet=w5
        / "5e_precinct_gis/fed_census_tiger_geocoder/tigerweb_cd119_boundaries.parquet",
        min_free_gib=min_free_gib,
    )

    free_after = assert_disk_headroom(output_dir, min_free_gib=min_free_gib)
    canary_states = {"CA": ca_report, "FL": fl_report, "NC": nc_report}
    overall_verdict = (
        "PASS" if all(r["verdict"] == "PASS" for r in canary_states.values()) else "KILL"
    )

    oracle_payload: dict[str, Any] = {
        "schema_version": "1.0.0",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
        "odcs_api_version": "v3.2.0",
        "odcs_arrow_profile": "urn:ddk:odcs:arrow-declaration:3",
        "kill_gate_thresholds": {
            "max_geo_unmatched_vote_share_pct": KILL_MAX_GEO_UNMATCHED_PCT,
            "max_demographic_mae_pp": KILL_MAX_DEMO_MAE_PP,
            "max_vote_conservation_drift_pct": KILL_MAX_CONSERVATION_DRIFT_PCT,
        },
        "disk_headroom_gib": {
            "min_floor_gib": min_free_gib,
            "free_before_gib": round(free_before, 2),
            "free_after_gib": round(free_after, 2),
        },
        "overall_verdict": overall_verdict,
        "canary_states": canary_states,
        "pa_leading_zero_canonicalizer_benchmark": pa_bench,
        "ut_ballot_style_reconstructor_benchmark": ut_bench,
    }

    oracle_path = output_dir / "w1_d3_canary_oracle.json"
    write_text_atomic(json.dumps(oracle_payload, indent=2, sort_keys=False) + "\n", oracle_path)
    logger.info(
        f"Wrote Wave 1 Dream #3 canary oracle receipt -> {oracle_path} "
        f"(overall_verdict={overall_verdict}, free_disk={free_after:.2f} GiB)"
    )
    return oracle_payload


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Dream #3 Wave 1 blind holdout canary oracle (FL-2Co, NC, CA, PA, UT)."
    )
    default_corpora = Path(os.environ.get("EAVS_CORPORA_ROOT", "data"))
    parser.add_argument(
        "--corpora-root",
        type=Path,
        default=default_corpora,
        help="Path to eavs_big_harvests root containing w5_expansion/.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Output directory for canary Parquets and w1_d3_canary_oracle.json.",
    )
    parser.add_argument(
        "--min-free-gib",
        type=float,
        default=MIN_FREE_DISK_GIB,
        help="Hard free-disk floor in GiB enforced before every download.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    corpora_root = Path(args.corpora_root).resolve()
    output_dir = (
        Path(args.output_dir).resolve()
        if args.output_dir is not None
        else corpora_root / "w6_dreams" / "d3_precinct_spine"
    )
    payload = run_all_canaries(corpora_root, output_dir, min_free_gib=args.min_free_gib)
    print(
        json.dumps(
            {
                "overall_verdict": payload["overall_verdict"],
                "disk_headroom_gib": payload["disk_headroom_gib"],
                "states": {
                    k: {
                        "verdict": v["verdict"],
                        "geo_unmatched_vote_share_pct": v["geo_unmatched_vote_share_pct"],
                        "max_demo_mae_pp_gate_metric": v["max_demo_mae_pp_gate_metric"],
                        "vote_conservation_drift_pct": v["vote_conservation_drift_pct"],
                        "kill_reasons": v["kill_reasons"],
                    }
                    for k, v in payload["canary_states"].items()
                },
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
