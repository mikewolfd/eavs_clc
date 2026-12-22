"""Contest-Intersection Ballot-Style Sub-Polygon Reconstructor & UT VISTA Holdout Benchmark.

Where county GIS publishes only parent precincts (or stale precinct boundaries), ballot-style
sub-precincts exist because voters inside one parent precinct receive distinct combinations of
jurisdictional contests: ``(CD119, SLDU, SLDL, Municipal Place, Unified School District)``.

This module prototypes and benchmarks blind sub-polygon reconstruction on Utah's held-out
``ut_ugrc_vista_ballot_areas.parquet`` (3,341 ground-truth ballot areas across 2,783 parent
precincts, including 306 split parent precincts containing 864 sub-precincts):
1. Dissolve ``ut_ugrc_vista_ballot_areas`` to parent ``(CountyID, PrecinctID)``, hiding all
   sub-precinct boundaries.
2. Intersect parent precincts with official district layers (``CD119`` from local TIGERweb +
   stream-and-shred TIGER 2024 UT ``SLDU``, ``SLDL``, ``PLACE``, ``UNSD``).
3. Match candidate sub-polygons against each sub-precinct's exact district signature and
   evaluate geometric recovery rate, median/area-weighted IoU, and Census 2020 block-VAP
   demographic composition MAE (pp) against the held-out true sub-polygons.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import geopandas as gpd
from loguru import logger
import numpy as np
import pandas as pd
import shapely
from shapely import wkt
from shapely.strtree import STRtree

from companions.common import MIN_FREE_DISK_GIB
from scripts.dreams.precinct_spine.blocks import (
    ALBERS_EQUAL_AREA_CRS,
    WGS84_CRS,
    fetch_census_pl94_blocks,
    fetch_shapefile_zip_gdf,
)

UT_TIGER2024_LAYERS: dict[str, tuple[str, str]] = {
    "sldu": ("SLDUST", "https://www2.census.gov/geo/tiger/TIGER2024/SLDU/tl_2024_49_sldu.zip"),
    "sldl": ("SLDLST", "https://www2.census.gov/geo/tiger/TIGER2024/SLDL/tl_2024_49_sldl.zip"),
    "place": ("PLACEFP", "https://www2.census.gov/geo/tiger/TIGER2024/PLACE/tl_2024_49_place.zip"),
    "unsd": ("UNSDLEA", "https://www2.census.gov/geo/tiger/TIGER2024/UNSD/tl_2024_49_unsd.zip"),
}


def _assign_dominant_layer_code(
    geoms_albers: np.ndarray,
    layer_gdf: gpd.GeoDataFrame,
    code_col: str,
) -> list[str]:
    """Assign each geometry the code of the district polygon with largest overlap area."""
    layer_geoms = shapely.make_valid(layer_gdf.geometry.to_numpy())
    layer_codes = layer_gdf[code_col].astype(str).to_numpy()
    tree = STRtree(layer_geoms)
    g_idx, l_idx = tree.query(geoms_albers, predicate="intersects")
    inter_areas = shapely.area(shapely.intersection(geoms_albers[g_idx], layer_geoms[l_idx]))

    best_code: dict[int, tuple[float, str]] = {}
    for gi, li, area in zip(g_idx.tolist(), l_idx.tolist(), inter_areas.tolist(), strict=True):
        prev = best_code.get(gi)
        if prev is None or area > prev[0]:
            best_code[gi] = (area, str(layer_codes[li]))
    return [best_code.get(i, (0.0, "NONE"))[1] for i in range(len(geoms_albers))]


def benchmark_ut_ballot_style_reconstructor(
    ut_vista_parquet: Path,
    cd119_parquet: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Any]:
    """Run blind Contest-Intersection Ballot-Style Reconstruction benchmark on UT VISTA."""
    raw_ut = pd.read_parquet(
        ut_vista_parquet,
        columns=["CountyID", "VistaID", "PrecinctID", "SubPrecinctID", "geom_wkt"],
    )
    raw_ut["geometry"] = [wkt.loads(s) if isinstance(s, str) else None for s in raw_ut["geom_wkt"]]
    ut_gdf = gpd.GeoDataFrame(raw_ut.drop(columns=["geom_wkt"]), geometry="geometry", crs=WGS84_CRS)
    ut_gdf = ut_gdf[ut_gdf.geometry.notna() & (~ut_gdf.geometry.is_empty)].to_crs(
        ALBERS_EQUAL_AREA_CRS
    )
    ut_gdf["geometry"] = shapely.make_valid(ut_gdf.geometry.to_numpy())
    ut_gdf["parent_key"] = (
        ut_gdf["CountyID"].astype(str).str.zfill(2)
        + ":"
        + ut_gdf["PrecinctID"].astype(str).str.strip().str.upper()
    )
    ut_gdf["sub_key"] = ut_gdf["VistaID"].astype(str).str.strip().str.upper()

    # Identify all split parent precincts (>1 held-out ballot area)
    counts = ut_gdf.groupby("parent_key")["sub_key"].transform("count")
    split_true = ut_gdf[counts > 1].copy().reset_index(drop=True)
    n_split_parents = int(split_true["parent_key"].nunique())
    n_split_subs = int(len(split_true))
    logger.info(
        f"UT VISTA benchmark: {len(ut_gdf):,} ballot areas, {n_split_parents} split parent "
        f"precincts ({n_split_subs} held-out sub-precincts)"
    )

    # Load UT CD119 from local corpus + stream-and-shred TIGER 2024 UT SLDU/SLDL/PLACE/UNSD
    cd_df = pd.read_parquet(cd119_parquet, columns=["STATE", "CD119", "geom_wkt"])
    cd_ut = cd_df[cd_df["STATE"].astype(str).str.zfill(2) == "49"].copy()
    cd_ut["geometry"] = [wkt.loads(s) for s in cd_ut["geom_wkt"]]
    layers: dict[str, tuple[str, gpd.GeoDataFrame]] = {
        "cd119": (
            "CD119",
            gpd.GeoDataFrame(
                cd_ut[["CD119", "geometry"]], geometry="geometry", crs=WGS84_CRS
            ).to_crs(ALBERS_EQUAL_AREA_CRS),
        )
    }
    for lname, (code_col, url) in UT_TIGER2024_LAYERS.items():
        lgdf = fetch_shapefile_zip_gdf(
            url, columns=[code_col], label=f"ut_{lname}", min_free_gib=min_free_gib
        ).to_crs(ALBERS_EQUAL_AREA_CRS)
        lgdf["geometry"] = shapely.make_valid(lgdf.geometry.to_numpy())
        layers[lname] = (code_col, lgdf)

    # Compute exact contest signature for each held-out true sub-precinct
    true_geoms = split_true.geometry.to_numpy()
    for lname, (code_col, lgdf) in layers.items():
        split_true[f"sig_{lname}"] = _assign_dominant_layer_code(true_geoms, lgdf, code_col)
    split_true["contest_sig_leg"] = (
        split_true["sig_cd119"] + "|" + split_true["sig_sldu"] + "|" + split_true["sig_sldl"]
    )
    split_true["contest_sig_full"] = (
        split_true["contest_sig_leg"] + "|" + split_true["sig_place"] + "|" + split_true["sig_unsd"]
    )

    # Measure how many split sub-precincts have unique signatures within their parent precinct
    sig_leg_counts = split_true.groupby(["parent_key", "contest_sig_leg"])["sub_key"].transform(
        "count"
    )
    sig_full_counts = split_true.groupby(["parent_key", "contest_sig_full"])["sub_key"].transform(
        "count"
    )
    uniquely_identified_leg = int((sig_leg_counts == 1).sum())
    uniquely_identified_full = int((sig_full_counts == 1).sum())

    # Blindly dissolve held-out split sub-precincts to parent precincts (hiding true sub boundaries)
    parents = split_true[["parent_key", "geometry"]].dissolve(by="parent_key").reset_index()
    parents["geometry"] = shapely.make_valid(parents.geometry.to_numpy())

    # Intersect dissolved parent precincts with (CD119 x SLDU x SLDL x PLACE x UNSD)
    # Using progressive clipping with unincorporated "NONE" remainder for PLACE/UNSD
    cur = parents.copy()
    for lname, (code_col, lgdf) in layers.items():
        clean_layer = lgdf[[code_col, "geometry"]].copy()
        clean_layer = clean_layer.rename(columns={code_col: f"rec_{lname}"})
        inter = gpd.overlay(cur, clean_layer, how="intersection", keep_geom_type=False)
        if lname in {"place", "unsd"}:
            # Preserve unincorporated areas outside municipal/unified-school boundaries as "NONE"
            diff = gpd.overlay(
                cur, clean_layer[["geometry"]], how="difference", keep_geom_type=False
            )
            if not diff.empty:
                diff[f"rec_{lname}"] = "NONE"
                cur = gpd.GeoDataFrame(
                    pd.concat([inter, diff], ignore_index=True),
                    geometry="geometry",
                    crs=ALBERS_EQUAL_AREA_CRS,
                )
            else:
                cur = inter
        else:
            cur = inter
        cur = cur[cur.geometry.notna() & (~cur.geometry.is_empty)].copy()
        cur = cur[cur.geometry.area > 500.0].copy()  # drop tiny boundary slivers (< 500 sq m)

    cur["contest_sig_full"] = (
        cur["rec_cd119"].astype(str)
        + "|"
        + cur["rec_sldu"].astype(str)
        + "|"
        + cur["rec_sldl"].astype(str)
        + "|"
        + cur["rec_place"].astype(str)
        + "|"
        + cur["rec_unsd"].astype(str)
    )
    rec_dissolved = (
        cur[["parent_key", "contest_sig_full", "geometry"]]
        .dissolve(by=["parent_key", "contest_sig_full"])
        .reset_index()
    )
    rec_dissolved["geometry"] = shapely.make_valid(rec_dissolved.geometry.to_numpy())

    # Evaluate geometric IoU on all uniquely-identified ballot-style sub-precincts
    uniq_true = split_true[sig_full_counts == 1].merge(
        rec_dissolved.rename(columns={"geometry": "rec_geometry"}),
        on=["parent_key", "contest_sig_full"],
        how="inner",
    )
    ious: list[float] = []
    true_areas: list[float] = []
    for tg, rg in zip(
        uniq_true["geometry"].tolist(), uniq_true["rec_geometry"].tolist(), strict=True
    ):
        inter_a = float(shapely.area(shapely.intersection(tg, rg)))
        union_a = float(shapely.area(shapely.union(tg, rg)))
        ious.append(inter_a / union_a if union_a > 0.0 else 0.0)
        true_areas.append(float(shapely.area(tg)))

    iou_arr = np.array(ious, dtype=np.float64)
    area_arr = np.array(true_areas, dtype=np.float64)

    # Evaluate Census 2020 P.L. 94-171 block-point VAP MAE on reconstructed sub-precincts
    pl_ut = fetch_census_pl94_blocks("UT", min_free_gib=min_free_gib)
    pts_gdf = gpd.GeoDataFrame(
        pl_ut[
            [
                "block_geoid_2020",
                "block_vap_2020",
                "block_hvap_2020",
                "block_bvap_2020",
                "block_wvap_2020",
            ]
        ],
        geometry=gpd.points_from_xy(pl_ut["intptlon"], pl_ut["intptlat"]),
        crs=WGS84_CRS,
    ).to_crs(ALBERS_EQUAL_AREA_CRS)
    pts_arr = pts_gdf.geometry.to_numpy()
    pts_tree = STRtree(pts_arr)
    vap_arr = pts_gdf["block_vap_2020"].to_numpy(dtype=np.float64)
    hvap_arr = pts_gdf["block_hvap_2020"].to_numpy(dtype=np.float64)
    bvap_arr = pts_gdf["block_bvap_2020"].to_numpy(dtype=np.float64)
    wvap_arr = pts_gdf["block_wvap_2020"].to_numpy(dtype=np.float64)

    def _demo_shares(
        geoms: list[shapely.Geometry],
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        g_idx, p_idx = pts_tree.query(geoms, predicate="contains")
        n_g = len(geoms)
        tv = np.bincount(g_idx, weights=vap_arr[p_idx], minlength=n_g)
        hv = np.bincount(g_idx, weights=hvap_arr[p_idx], minlength=n_g)
        bv = np.bincount(g_idx, weights=bvap_arr[p_idx], minlength=n_g)
        wv = np.bincount(g_idx, weights=wvap_arr[p_idx], minlength=n_g)
        safe = np.where(tv > 0.0, tv, np.nan)
        return tv, hv / safe, bv / safe, wv / safe

    t_tv, t_h, t_b, t_w = _demo_shares(uniq_true["geometry"].tolist())
    r_tv, r_h, r_b, r_w = _demo_shares(uniq_true["rec_geometry"].tolist())
    valid = (t_tv > 0.0) & (r_tv > 0.0)

    def _mae_pp(a: np.ndarray, b: np.ndarray, w: np.ndarray | None = None) -> float:
        if not valid.any():
            return float("nan")
        diff = np.abs(a[valid] - b[valid]) * 100.0
        if w is None:
            return float(np.mean(diff))
        wv = w[valid]
        return float(np.sum(diff * wv) / np.sum(wv)) if np.sum(wv) > 0 else float("nan")

    result = {
        "benchmark_state": "UT",
        "source_ground_truth": "ut_ugrc_vista_ballot_areas.parquet",
        "total_ballot_areas": int(len(ut_gdf)),
        "total_parent_precincts": int(ut_gdf["parent_key"].nunique()),
        "split_parent_precincts": n_split_parents,
        "split_sub_precincts_total": n_split_subs,
        "uniquely_separated_by_cd_sldu_sldl_count": uniquely_identified_leg,
        "uniquely_separated_by_cd_sldu_sldl_pct": round(
            100.0 * uniquely_identified_leg / max(1, n_split_subs), 2
        ),
        "uniquely_separated_by_cd_sldu_sldl_place_unsd_count": uniquely_identified_full,
        "uniquely_separated_by_cd_sldu_sldl_place_unsd_pct": round(
            100.0 * uniquely_identified_full / max(1, n_split_subs), 2
        ),
        "reconstructed_sub_polygons_matched_count": int(len(uniq_true)),
        "median_iou": round(float(np.median(iou_arr)), 4) if len(iou_arr) else None,
        "area_weighted_mean_iou": (
            round(float(np.sum(iou_arr * area_arr) / np.sum(area_arr)), 4)
            if len(iou_arr) and float(np.sum(area_arr)) > 0
            else None
        ),
        "share_iou_ge_0_90_pct": (
            round(float(np.mean(iou_arr >= 0.90) * 100.0), 2) if len(iou_arr) else None
        ),
        "evaluated_positive_vap_sub_precincts": int(valid.sum()),
        "reconstructed_hvap_mae_pp_unweighted": round(_mae_pp(t_h, r_h), 4),
        "reconstructed_bvap_mae_pp_unweighted": round(_mae_pp(t_b, r_b), 4),
        "reconstructed_wvap_mae_pp_unweighted": round(_mae_pp(t_w, r_w), 4),
        "reconstructed_hvap_mae_pp_vap_weighted": round(_mae_pp(t_h, r_h, t_tv), 4),
        "reconstructed_bvap_mae_pp_vap_weighted": round(_mae_pp(t_b, r_b, t_tv), 4),
        "reconstructed_wvap_mae_pp_vap_weighted": round(_mae_pp(t_w, r_w, t_tv), 4),
        "residual_unseparated_note": (
            "Sub-precinct splits sharing identical (CD119, SLDU, SLDL, PLACE, UNSD) signatures "
            "reflect finer local special-service, county-commission, or city-council wards not "
            "published in federal TIGER layers."
        ),
    }
    logger.info(
        f"UT ballot reconstructor: separated {uniquely_identified_full}/{n_split_subs} "
        f"({result['uniquely_separated_by_cd_sldu_sldl_place_unsd_pct']}%), "
        f"median IoU={result['median_iou']}, "
        f"VAP-weighted MAE (H/B/W pp)={result['reconstructed_hvap_mae_pp_vap_weighted']}/"
        f"{result['reconstructed_bvap_mae_pp_vap_weighted']}/"
        f"{result['reconstructed_wvap_mae_pp_vap_weighted']}"
    )
    return result
