"""Generalized 1-state-at-a-time stream-and-shred precinct-to-block spine builder (50 states + DC).

Strictly enforces Wave 2 Stream W2-D3 operational, statistical, and disk-hygiene invariants:
1. Checks ``assert_disk_headroom(output_dir, min_free_gib=20.0)`` BEFORE and AFTER every state.
2. Stages all ephemeral downloads/extracts strictly inside ``/private/tmp/d3_w2_stage_<ST>``
   and immediately ``shutil.rmtree``s that directory in a ``finally:`` block before starting
   the next state (zero persistent TIGER shapefiles or uncompressed rasters).
3. Preserves verified Wave 1 partitions (CA, NC, and FL 2-county Miami-Dade + Broward) unless
   an explicit full-state replacement passes every quantitative gate fail-closed.
4. Enforces the Connecticut (CT) Planning Region rule: maps 2020 blocks onto 2022 Planning
   Regions (09110-09190) via Census 2022 county-equivalent boundaries and sets
   ``county_fips_2020 = NULL`` (never stamping legacy CT 09001-09015 onto 09110-09190).
5. Reuses W1-D3's verified ``overlay_precincts_to_blocks_2020`` (uniform m^2 NLCD raster scoring,
   ``~shapely.touches`` boundary guard, 3-failure NLCD WCS circuit breaker with accurate
   ``weight_basis`` labeling), Ashmead et al. (2025) TopDown DAS uncertainty curves, and
   cross-table ``das_small_area_risk_flag`` parity verification.
6. Emits a 51-jurisdiction ``w2_d3_national_spine_manifest.json`` with zero host paths and
   zero em/en dashes.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
import gzip
import io
import json
import os
from pathlib import Path
import re
import shutil
import time
from typing import Any
import zipfile

import duckdb
import geopandas as gpd
import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import shapely
from shapely import wkt
from shapely.strtree import STRtree

from companions.common import MIN_FREE_DISK_GIB, assert_disk_headroom, receipt_path_for
from companions.crosswalks.precinct_block_spine import (
    CT_PLANNING_REGION_FIPS,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_NON_GEO_QUARANTINED,
    WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
    assert_weights_canonical_ids_in_crosswalk,
    load_canary_oracle_receipt,
    load_precinct_block_weights_2020,
    load_precinct_canonical_crosswalk,
    validate_state_spine_invariants,
    write_precinct_block_weights_2020,
    write_precinct_canonical_crosswalk,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import write_text_atomic
from scripts.dreams.precinct_spine.blocks import (
    ALBERS_EQUAL_AREA_CRS,
    CENSUS_PL_BASE_URL,
    MRLC_WCS_NLCD_2021_URL,
    TIGER2020_STATE_BLOCK_URL,
    WGS84_CRS,
    aggregate_precinct_demographics_from_weights,
    overlay_precincts_to_blocks_2020,
)
from scripts.dreams.precinct_spine.canary_oracle import (
    _assert_cross_table_das_parity,
    _reallocate_county_non_geo_votes,
    _safe_dissolve_by_canonical,
)
from scripts.dreams.precinct_spine.canonicalize import canonicalize_precinct
from scripts.dreams.precinct_spine.das_uncertainty import attach_das_uncertainty_columns

GATE_MAX_UNMATCHED_SHARE: float = 0.020
GATE_MAX_COUNTY_DRIFT_PCT: float = 0.50
GATE_MAX_DEMO_MAE_PP: float = 3.0
GATE_WEIGHT_SUM_TOL: float = 1e-6
MEDSL_COMPLETE_STATE_GAP_PCT: float = 0.30
COUNTY_VAP_TO_CVAP_WARNING_THRESHOLD: float = 0.75
COUNTY_VOTES_EXCEEDING_VAP_WARNING_THRESHOLD: float = 0.05

# Jurisdictions whose NYT 2024 reporting units are municipalities/towns rather than precincts
MUNICIPALITY_TOWN_GRAIN_STATES: frozenset[str] = frozenset({"CT", "ME", "NH", "RI", "VT"})


def _geographic_grain_for(state_abbr: str) -> str:
    return (
        "municipality_town"
        if str(state_abbr).strip().upper() in MUNICIPALITY_TOWN_GRAIN_STATES
        else "precinct"
    )


NYT_2024_GEOJSON_URL_TMPL: str = (
    "https://int.nyt.com/newsgraphics/elections/map-data/2024/national/"
    "{state_abbr}-precincts-with-results.geojson.gz"
)
TIGER2020_STATE_VTD_URL: str = (
    "https://www2.census.gov/geo/tiger/TIGER2020PL/LAYER/VTD/2020/tl_2020_{state_fips}_vtd20.zip"
)

# All 50 U.S. states + District of Columbia: (state_fips, pl94_folder_slug, tiger_upper_name)
STATE_META_51: dict[str, tuple[str, str, str]] = {
    "AL": ("01", "Alabama", "ALABAMA"),
    "AK": ("02", "Alaska", "ALASKA"),
    "AZ": ("04", "Arizona", "ARIZONA"),
    "AR": ("05", "Arkansas", "ARKANSAS"),
    "CA": ("06", "California", "CALIFORNIA"),
    "CO": ("08", "Colorado", "COLORADO"),
    "CT": ("09", "Connecticut", "CONNECTICUT"),
    "DE": ("10", "Delaware", "DELAWARE"),
    "DC": ("11", "District_of_Columbia", "DISTRICT_OF_COLUMBIA"),
    "FL": ("12", "Florida", "FLORIDA"),
    "GA": ("13", "Georgia", "GEORGIA"),
    "HI": ("15", "Hawaii", "HAWAII"),
    "ID": ("16", "Idaho", "IDAHO"),
    "IL": ("17", "Illinois", "ILLINOIS"),
    "IN": ("18", "Indiana", "INDIANA"),
    "IA": ("19", "Iowa", "IOWA"),
    "KS": ("20", "Kansas", "KANSAS"),
    "KY": ("21", "Kentucky", "KENTUCKY"),
    "LA": ("22", "Louisiana", "LOUISIANA"),
    "ME": ("23", "Maine", "MAINE"),
    "MD": ("24", "Maryland", "MARYLAND"),
    "MA": ("25", "Massachusetts", "MASSACHUSETTS"),
    "MI": ("26", "Michigan", "MICHIGAN"),
    "MN": ("27", "Minnesota", "MINNESOTA"),
    "MS": ("28", "Mississippi", "MISSISSIPPI"),
    "MO": ("29", "Missouri", "MISSOURI"),
    "MT": ("30", "Montana", "MONTANA"),
    "NE": ("31", "Nebraska", "NEBRASKA"),
    "NV": ("32", "Nevada", "NEVADA"),
    "NH": ("33", "New_Hampshire", "NEW_HAMPSHIRE"),
    "NJ": ("34", "New_Jersey", "NEW_JERSEY"),
    "NM": ("35", "New_Mexico", "NEW_MEXICO"),
    "NY": ("36", "New_York", "NEW_YORK"),
    "NC": ("37", "North_Carolina", "NORTH_CAROLINA"),
    "ND": ("38", "North_Dakota", "NORTH_DAKOTA"),
    "OH": ("39", "Ohio", "OHIO"),
    "OK": ("40", "Oklahoma", "OKLAHOMA"),
    "OR": ("41", "Oregon", "OREGON"),
    "PA": ("42", "Pennsylvania", "PENNSYLVANIA"),
    "RI": ("44", "Rhode_Island", "RHODE_ISLAND"),
    "SC": ("45", "South_Carolina", "SOUTH_CAROLINA"),
    "SD": ("46", "South_Dakota", "SOUTH_DAKOTA"),
    "TN": ("47", "Tennessee", "TENNESSEE"),
    "TX": ("48", "Texas", "TEXAS"),
    "UT": ("49", "Utah", "UTAH"),
    "VT": ("50", "Vermont", "VERMONT"),
    "VA": ("51", "Virginia", "VIRGINIA"),
    "WA": ("53", "Washington", "WASHINGTON"),
    "WV": ("54", "West_Virginia", "WEST_VIRGINIA"),
    "WI": ("55", "Wisconsin", "WISCONSIN"),
    "WY": ("56", "Wyoming", "WYOMING"),
}

# States outside CONUS L48 NLCD coverage
_NON_CONUS_NLCD_STATES: frozenset[str] = frozenset({"AK", "HI"})

_FIPS5_PREFIX_RE = re.compile(r"^(\d{5})")
_SLUG_RE = re.compile(r"[^A-Z0-9]+")


@dataclass(frozen=True)
class SpineKillGateResult:
    """Per-state quantitative kill-gate verdict for Wave 2 precinct-to-block spine expansion."""

    state_abbr: str
    geographic_unmatched_vote_share: float
    demo_vap_mae_pp_max: float | None
    max_county_vote_drift_pct: float
    disk_free_gib_after: float
    kill_gate_passed: bool
    max_block_weight_sum_err: float = 0.0
    max_precinct_weight_sum_err: float = 0.0
    das_flag_disagreements: int = 0
    invalid_county_fips_count: int = 0
    status: str = "passed_verified"
    fail_reasons: tuple[str, ...] = ()
    official_reference_source: str = ""
    benchmark_source: str = ""
    geographic_grain: str = "precinct"
    geometry_source: str = ""
    precinct_count_total: int = 0
    precinct_count_geographic: int = 0
    block_weight_rows: int = 0
    cd119_districts: int | None = None
    cd120_districts: int | None = None
    cd120_changed_from_cd119: bool | None = None
    nlcd_straddling_blocks: int = 0
    areal_straddling_blocks: int = 0
    unassigned_vap_total: float | None = None
    min_county_spine_vap_to_cvap_ratio: float | None = None
    county_coverage_warnings: tuple[dict[str, Any], ...] = ()
    ct_planning_region_rule_applied: bool = False


def _free_disk_gib(path: Path) -> float:
    target = path if path.exists() else path.parent
    while not target.exists() and target != target.parent:
        target = target.parent
    usage = shutil.disk_usage(target)
    return round(usage.free / (1024.0**3), 2)


def _stage_dir_for(state_abbr: str) -> Path:
    return Path("/private/tmp") / f"d3_w2_stage_{state_abbr.strip().upper()}"


def _stream_download_staged(
    url: str,
    dest: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    timeout: float = 180.0,
) -> Path:
    assert_disk_headroom(disk_check_dir, min_free_gib=min_free_gib)
    dest.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": DEFAULT_USER_AGENT}
    logger.info(f"Streaming {url} -> {dest.name}")
    with httpx.Client(headers=headers, timeout=timeout, follow_redirects=True) as client:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with dest.open("wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=1 << 20):
                    fh.write(chunk)
    assert_disk_headroom(disk_check_dir, min_free_gib=min_free_gib)
    return dest


def fetch_census_pl94_blocks_51(
    state_abbr: str,
    stage_dir: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> pd.DataFrame:
    """Stream-and-shred Census 2020 P.L. 94-171 block VAP + HU100 for any of the 51 states/DC."""
    st = str(state_abbr).strip().upper()
    if st not in STATE_META_51:
        raise ValueError(f"Unsupported state_abbr for P.L. 94-171 fetch: {st!r}")
    _st_fips, st_slug, _st_upper = STATE_META_51[st]
    st_low = st.lower()
    url = f"{CENSUS_PL_BASE_URL}/{st_slug}/{st_low}2020.pl.zip"
    zip_path = _stream_download_staged(
        url,
        stage_dir / f"{st_low}2020.pl.zip",
        disk_check_dir=disk_check_dir,
        min_free_gib=min_free_gib,
    )
    geo_rows: dict[str, tuple[str, str, str, int, int, int, float, float]] = {}
    records: list[tuple[Any, ...]] = []
    try:
        with zipfile.ZipFile(zip_path) as zf:
            geo_name = f"{st_low}geo2020.pl"
            seg2_name = f"{st_low}000022020.pl"
            with zf.open(geo_name) as gfh:
                for raw_line in io.TextIOWrapper(gfh, encoding="latin1"):
                    parts = raw_line.rstrip("\r\n").split("|")
                    if len(parts) < 94 or parts[2] != "750":
                        continue
                    county_fips = parts[12] + parts[14]
                    geo_rows[parts[7]] = (
                        parts[9],  # block_geoid_2020
                        county_fips,
                        parts[77].strip(),
                        int(parts[84] or 0),
                        int(parts[90] or 0),
                        int(parts[91] or 0),
                        float(parts[92]),
                        float(parts[93]),
                    )
            with zf.open(seg2_name) as sfh:
                for raw_line in io.TextIOWrapper(sfh, encoding="latin1"):
                    parts = raw_line.rstrip("\r\n").split("|")
                    if len(parts) < 150:
                        continue
                    g = geo_rows.get(parts[4])
                    if g is None:
                        continue
                    records.append(
                        (
                            g[0],
                            g[1],
                            g[2],
                            g[3],
                            g[4],
                            int(parts[149]),
                            g[6],
                            g[7],
                            int(parts[76]),
                            int(parts[77]),
                            int(parts[80]),
                            int(parts[81]),
                            int(parts[83]),
                            int(parts[82]),
                            int(parts[84]),
                            int(parts[85]),
                            int(parts[86]),
                        )
                    )
    finally:
        zip_path.unlink(missing_ok=True)

    df = pd.DataFrame(
        records,
        columns=[
            "block_geoid_2020",
            "county_fips_2020",
            "vtd20",
            "arealand",
            "pop100",
            "block_hu_2020",
            "intptlat",
            "intptlon",
            "block_vap_2020",
            "block_hvap_2020",
            "block_wvap_2020",
            "block_bvap_2020",
            "block_avap_2020",
            "block_aianvap_2020",
            "block_nhpivap_2020",
            "block_othvap_2020",
            "block_multivap_2020",
        ],
    )
    logger.info(
        f"Loaded {len(df):,} Census 2020 P.L. 94-171 blocks for {st} "
        f"(VAP={int(df['block_vap_2020'].sum()):,}; shredded ZIP)"
    )
    return df


def fetch_tiger2020_blocks_51(
    state_abbr: str,
    stage_dir: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> gpd.GeoDataFrame:
    """Stream-and-shred statewide TIGER 2020 block polygons for any of the 51 states/DC."""
    st = str(state_abbr).strip().upper()
    st_fips, _slug, _upper = STATE_META_51[st]
    url = TIGER2020_STATE_BLOCK_URL.format(state_fips=st_fips)
    zip_path = _stream_download_staged(
        url,
        stage_dir / f"tl_2020_{st_fips}_tabblock20.zip",
        disk_check_dir=disk_check_dir,
        min_free_gib=min_free_gib,
    )
    sub_dir = stage_dir / f"tabblock20_{st_fips}"
    try:
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(sub_dir)
        zip_path.unlink(missing_ok=True)
        shps = sorted(sub_dir.rglob("*.shp"))
        if not shps:
            raise FileNotFoundError(f"No .shp found inside {url}")
        gdf = gpd.read_file(
            shps[0],
            columns=["GEOID20", "COUNTYFP20", "STATEFP20", "ALAND20"],
            engine="pyogrio",
        )
        gdf = gdf.rename(columns={"GEOID20": "block_geoid_2020", "ALAND20": "aland20"})
        gdf["county_fips_2020"] = gdf["STATEFP20"].astype(str).str.zfill(2) + gdf[
            "COUNTYFP20"
        ].astype(str).str.zfill(3)
        out = gdf[["block_geoid_2020", "county_fips_2020", "aland20", "geometry"]].copy()
    finally:
        zip_path.unlink(missing_ok=True)
        shutil.rmtree(sub_dir, ignore_errors=True)
    logger.info(f"Loaded {len(out):,} TIGER 2020 blocks for {st} (shredded raw shapefile)")
    return out


def fetch_tiger2020_vtd_51(
    state_abbr: str,
    stage_dir: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> gpd.GeoDataFrame:
    """Stream-and-shred statewide TIGER 2020 VTD polygons (fallback for states without 2024 GIS)."""
    st = str(state_abbr).strip().upper()
    st_fips, _slug, _upper = STATE_META_51[st]
    url = TIGER2020_STATE_VTD_URL.format(state_fips=st_fips)
    zip_path = _stream_download_staged(
        url,
        stage_dir / f"tl_2020_{st_fips}_vtd20.zip",
        disk_check_dir=disk_check_dir,
        min_free_gib=min_free_gib,
    )
    sub_dir = stage_dir / f"vtd20_{st_fips}"
    try:
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(sub_dir)
        zip_path.unlink(missing_ok=True)
        shps = sorted(sub_dir.rglob("*.shp"))
        if not shps:
            raise FileNotFoundError(f"No .shp found inside {url}")
        gdf = gpd.read_file(
            shps[0],
            columns=["STATEFP20", "COUNTYFP20", "VTDST20", "NAME20"],
            engine="pyogrio",
        )
        gdf["county_fips_2022"] = gdf["STATEFP20"].astype(str).str.zfill(2) + gdf[
            "COUNTYFP20"
        ].astype(str).str.zfill(3)
        out = gdf[["county_fips_2022", "VTDST20", "NAME20", "geometry"]].copy()
    finally:
        zip_path.unlink(missing_ok=True)
        shutil.rmtree(sub_dir, ignore_errors=True)
    return out


def assign_ct_blocks_to_planning_regions(
    blocks_gdf: gpd.GeoDataFrame,
    ct_regions_gdf: gpd.GeoDataFrame,
) -> gpd.GeoDataFrame:
    """Map 2020 CT Census blocks to 2022 Planning Regions (09110-09190) cleanly.

    Uses spatial containment of each block's interior surface point against Census 2022 CT
    Planning Region polygons, with nearest-region fallback for coastal/water blocks.
    Returns a copy of ``blocks_gdf`` carrying ``county_fips_2022`` in ``09110-09190`` and
    setting ``county_fips_2020`` equal to ``county_fips_2022`` strictly for same-region overlay
    matching (callers MUST null ``county_fips_2020`` on emitted CT tables afterward).
    """
    reg = ct_regions_gdf[["county_fips_2022", "geometry"]].copy()
    reg = reg[reg["county_fips_2022"].isin(CT_PLANNING_REGION_FIPS)].reset_index(drop=True)
    if reg.empty:
        raise ValueError("No valid CT Planning Regions (09110-09190) found in boundary layer.")
    if reg.crs is None:
        reg = reg.set_crs(WGS84_CRS)
    reg_a = reg.to_crs(ALBERS_EQUAL_AREA_CRS)
    reg_geoms = shapely.buffer(shapely.make_valid(reg_a.geometry.to_numpy()), 0.0)
    reg_fips = reg_a["county_fips_2022"].astype(str).to_numpy()
    shapely.prepare(reg_geoms)
    tree = STRtree(reg_geoms)

    blk = blocks_gdf.copy().reset_index(drop=True)
    if blk.crs is None:
        blk = blk.set_crs(WGS84_CRS)
    blk_a = blk.to_crs(ALBERS_EQUAL_AREA_CRS)
    pts = shapely.point_on_surface(
        shapely.buffer(shapely.make_valid(blk_a.geometry.to_numpy()), 0.0)
    )

    assigned = np.full(len(blk), "", dtype=object)
    b_idx, r_idx = tree.query(pts, predicate="within")
    for bi, ri in zip(b_idx.tolist(), r_idx.tolist(), strict=True):
        if assigned[bi] == "":
            assigned[bi] = str(reg_fips[ri])

    missing = np.flatnonzero(assigned == "")
    if len(missing) > 0:
        for bi in missing.tolist():
            nearest_ri = int(tree.nearest(pts[bi]))
            assigned[bi] = str(reg_fips[nearest_ri])

    blk["county_fips_2022"] = pd.Series(assigned, dtype="string")
    # Temporary matching key for overlay_precincts_to_blocks_2020 same-county filter;
    # caller nulls county_fips_2020 on CT outputs immediately after overlay.
    blk["county_fips_2020"] = blk["county_fips_2022"].astype(str)
    return blk


def _load_ct_planning_regions_gdf(corpora_root: Path) -> gpd.GeoDataFrame:
    tc_pq = (
        corpora_root
        / "w5_expansion"
        / "5e_precinct_gis"
        / "fed_census_tiger_geocoder"
        / "tigerweb_counties_boundaries.parquet"
    )
    if not tc_pq.is_file():
        raise FileNotFoundError(
            f"Missing Census 2022 county boundaries required for CT Planning Regions: {tc_pq.name}"
        )
    tc = pd.read_parquet(tc_pq, columns=["GEOID", "geom_wkt"])
    ct = tc[tc["GEOID"].astype(str).isin(CT_PLANNING_REGION_FIPS)].copy()
    ct["county_fips_2022"] = ct["GEOID"].astype(str)
    ct["geometry"] = [wkt.loads(s) for s in ct["geom_wkt"]]
    return gpd.GeoDataFrame(
        ct[["county_fips_2022", "geometry"]], geometry="geometry", crs=WGS84_CRS
    )


def _compute_cd_coverage_diagnostic(
    precincts_gdf: gpd.GeoDataFrame,
    state_abbr: str,
    corpora_root: Path,
) -> dict[str, Any]:
    """Check precinct assignment coverage against local Census CD119 and CD120 boundaries.

    Explicitly filters Census ``ZZ`` undefined/water-sliver polygons and zero-land polygons
    (``AREALAND <= 0`` when ``AREALAND`` is present) before counting congressional districts
    or building spatial indexes (e.g., excluding ``09ZZ`` so CT reports exactly 5 districts).
    """
    st_fips = STATE_META_51[state_abbr][0]
    base_dir = corpora_root / "w5_expansion/5e_precinct_gis/fed_census_tiger_geocoder"
    cd119_pq = base_dir / "tigerweb_cd119_boundaries.parquet"
    cd120_pq = base_dir / "tigerweb_cd120_boundaries.parquet"
    result: dict[str, Any] = {
        "cd119_districts": None,
        "cd120_districts": None,
        "cd120_changed_from_cd119": None,
    }
    if precincts_gdf.empty or not cd119_pq.is_file():
        return result

    pts = shapely.point_on_surface(
        shapely.buffer(
            shapely.make_valid(precincts_gdf.to_crs(ALBERS_EQUAL_AREA_CRS).geometry.to_numpy()),
            0.0,
        )
    )

    def _assign_cd(pq_path: Path) -> tuple[list[str], int]:
        avail_cols = set(pq.read_schema(pq_path).names)
        read_cols = ["GEOID", "geom_wkt"] + (["AREALAND"] if "AREALAND" in avail_cols else [])
        cdf = pd.read_parquet(pq_path, columns=read_cols)
        geoid_s = cdf["GEOID"].astype(str).str.strip().str.upper()
        mask = geoid_s.str.startswith(st_fips) & (~geoid_s.str.endswith("ZZ"))
        if "AREALAND" in cdf.columns:
            mask = mask & (pd.to_numeric(cdf["AREALAND"], errors="coerce").fillna(0.0) > 0.0)
        cdf = cdf.loc[mask].copy()
        if cdf.empty:
            return [""] * len(pts), 0
        cgdf = gpd.GeoDataFrame(
            cdf[["GEOID"]],
            geometry=[wkt.loads(s) for s in cdf["geom_wkt"]],
            crs=WGS84_CRS,
        ).to_crs(ALBERS_EQUAL_AREA_CRS)
        cgeoms = shapely.buffer(shapely.make_valid(cgdf.geometry.to_numpy()), 0.0)
        cids = cgdf["GEOID"].astype(str).to_numpy()
        shapely.prepare(cgeoms)
        tree = STRtree(cgeoms)
        out = [""] * len(pts)
        p_i, c_i = tree.query(pts, predicate="within")
        for pi, ci in zip(p_i.tolist(), c_i.tolist(), strict=True):
            if not out[pi]:
                out[pi] = str(cids[ci])
        for pi in range(len(pts)):
            if not out[pi]:
                out[pi] = str(cids[int(tree.nearest(pts[pi]))])
        return out, int(len(cdf))

    cd119_assn, n119 = _assign_cd(cd119_pq)
    result["cd119_districts"] = n119
    if cd120_pq.is_file():
        cd120_assn, n120 = _assign_cd(cd120_pq)
        result["cd120_districts"] = n120
        changed = sum(1 for a, b in zip(cd119_assn, cd120_assn, strict=True) if a and b and a != b)
        result["cd120_changed_from_cd119"] = bool(changed > 0)
    return result


def _load_valid_dim_county_2022(data_dir: Path | None) -> set[str] | None:
    if data_dir is None:
        return None
    cand = Path(data_dir) / "enriched/companions/dimensions/dim_county_2022.parquet"
    if not cand.is_file():
        return None
    df = pd.read_parquet(cand, columns=["county_fips_2022"])
    return set(df["county_fips_2022"].dropna().astype(str).str.zfill(5).tolist())


def _extract_county_fips_from_geoid(geoid: Any, fallback_fips: Any = None) -> str | None:
    """Extract a 5-digit county FIPS cleanly, returning ``None`` (fail-closed) when unparsable."""
    if fallback_fips is not None and not pd.isna(fallback_fips):
        fb = str(fallback_fips).strip()
        if len(fb) == 5 and fb.isdigit() and fb != "00000":
            return fb
    m = _FIPS5_PREFIX_RE.match(str(geoid or "").strip())
    if m and m.group(1) != "00000":
        return m.group(1)
    return None


def _strip_geoid_county_prefix(geoid: str, cfips: str) -> str:
    s = str(geoid or "").strip()
    if s.startswith(f"{cfips}-") or s.startswith(f"{cfips}_"):
        return s[6:].strip()
    if s.startswith(cfips) and len(s) > 5:
        return s[5:].strip()
    return s


def _load_official_county_references(
    corpora_root: Path,
    state_abbr: str,
) -> tuple[dict[str, float], dict[str, float], float | None]:
    """Load official 2024 county reference totals from MEDSL, tonmcg, and MEDSL summaries."""
    w5 = corpora_root / "w5_expansion"
    medsl_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_precinct.parquet"
    )
    msum_pq = (
        w5
        / "5a_precinct_ca_fl/acad_medsl_2024_2026_official_gh/medsl_2024_official_summaries.parquet"
    )
    tonmcg_pq = w5 / "5b_policy_surveys_dv/tonmcg_county_presidential_08_24.parquet"
    con = duckdb.connect()

    medsl_cnty: dict[str, float] = {}
    if medsl_pq.is_file():
        rows = con.execute(
            f"""
            SELECT county_fips_2022, SUM(COALESCE(votes, 0)) AS v
            FROM read_parquet('{medsl_pq.as_posix()}')
            WHERE State_Abbr = '{state_abbr}'
              AND office = 'US PRESIDENT'
              AND COALESCE(is_mode_total_duplicate, FALSE) = FALSE
              AND COALESCE(is_residual_or_non_candidate, FALSE) = FALSE
              AND county_fips_2022 IS NOT NULL
            GROUP BY 1
            """
        ).fetchall()
        medsl_cnty = {str(r[0]).zfill(5): float(r[1]) for r in rows}

    ton_cnty: dict[str, float] = {}
    if tonmcg_pq.is_file():
        # Collapse DC Ward synthetic FIPS 11001..11008 onto canonical 11001 (dim_county_2022).
        rows = con.execute(
            f"""
            SELECT CASE WHEN State_Abbr = 'DC' THEN '11001' ELSE county_fips_2022 END AS cfips,
                   SUM(COALESCE(votes_total, 0)) AS v
            FROM read_parquet('{tonmcg_pq.as_posix()}')
            WHERE Year = 2024 AND State_Abbr = '{state_abbr}'
              AND county_fips_2022 IS NOT NULL
            GROUP BY 1
            """
        ).fetchall()
        ton_cnty = {str(r[0]).zfill(5): float(r[1]) for r in rows}

    msum_total: float | None = None
    if msum_pq.is_file():
        val = con.execute(
            f"""
            SELECT SUM(COALESCE(votes, 0))
            FROM read_parquet('{msum_pq.as_posix()}')
            WHERE state_po = '{state_abbr}' AND office = 'US PRESIDENT'
              AND UPPER(TRIM(COALESCE(candidate, ''))) NOT IN (
                  'UNDERVOTES', 'OVERVOTES', 'UNDERVOTE', 'OVERVOTE', 'INVALID', 'BLANK', 'TOTAL'
              )
            """
        ).fetchone()
        if val and val[0] is not None:
            msum_total = float(val[0])

    return medsl_cnty, ton_cnty, msum_total


def _compute_max_county_drift(
    obs_by_county: dict[str, float],
    ref_by_county: dict[str, float],
) -> float:
    if not obs_by_county or not ref_by_county:
        return 100.0
    all_cntys = set(obs_by_county) | set(ref_by_county)
    drifts: list[float] = []
    for cf in all_cntys:
        obs_v = float(obs_by_county.get(cf, 0.0))
        ref_v = float(ref_by_county.get(cf, 0.0))
        if ref_v <= 0.0:
            if obs_v > 0.0:
                drifts.append(100.0)
            continue
        drifts.append(abs(obs_v - ref_v) / ref_v * 100.0)
    return max(drifts) if drifts else 100.0


def _select_official_county_reference(
    obs_by_county: dict[str, float],
    medsl_cnty: dict[str, float],
    ton_cnty: dict[str, float],
    msum_total: float | None,
) -> dict[str, Any]:
    """Select the independent county benchmark strictly preferring certified MEDSL precinct totals.

    Eliminates cherry-picking ``min(drift)`` against NYT-identical ``tonmcg`` totals:
    1. Whenever ``medsl_2024_official_precinct.parquet`` is available AND its statewide total
       agrees with certified ``medsl_2024_official_summaries.parquet`` within
       ``MEDSL_COMPLETE_STATE_GAP_PCT`` (0.30%, strictly tighter than the 0.50% county drift gate),
       enforce strictly ``medsl_2024_official_precinct.parquet`` with ZERO fallback to ``tonmcg``.
    2. Only when MEDSL precinct is missing or internally incomplete/inconsistent relative to
       certified state summaries (``medsl_state_gap_pct > 0.30%``, e.g., AZ, LA, ME, MO, NM) may
       ``tonmcg`` be used as a fallback, and ONLY when BOTH the observed state total and ``tonmcg``
       state total independently match certified ``medsl_2024_official_summaries.parquet`` within
       ``<= 0.50%`` (explicitly flagged via ``benchmark_source``).
    3. Otherwise fail closed.
    """
    obs_sum = float(sum(obs_by_county.values()))
    med_sum = float(sum(medsl_cnty.values())) if medsl_cnty else 0.0
    ton_sum = float(sum(ton_cnty.values())) if ton_cnty else 0.0
    has_msum = msum_total is not None and float(msum_total) > 0.0
    msum_val = float(msum_total) if has_msum else None

    med_gap_pct = (
        abs(med_sum - msum_val) / msum_val * 100.0
        if (has_msum and medsl_cnty and msum_val is not None)
        else None
    )
    obs_gap_pct = (
        abs(obs_sum - msum_val) / msum_val * 100.0 if (has_msum and msum_val is not None) else None
    )
    ton_gap_pct = (
        abs(ton_sum - msum_val) / msum_val * 100.0
        if (has_msum and ton_cnty and msum_val is not None)
        else None
    )

    if medsl_cnty and (med_gap_pct is None or med_gap_pct <= MEDSL_COMPLETE_STATE_GAP_PCT):
        drift = _compute_max_county_drift(obs_by_county, medsl_cnty)
        return {
            "max_county_vote_drift_pct": drift,
            "benchmark_source": "medsl_2024_official_precinct_certified",
            "official_reference_source": "medsl_2024_official_precinct.parquet",
            "medsl_precinct_state_gap_pct": (
                round(med_gap_pct, 4) if med_gap_pct is not None else None
            ),
            "obs_vs_medsl_summary_gap_pct": (
                round(obs_gap_pct, 4) if obs_gap_pct is not None else None
            ),
            "reference_verified": True,
        }

    if (
        ton_cnty
        and has_msum
        and obs_gap_pct is not None
        and ton_gap_pct is not None
        and obs_gap_pct <= GATE_MAX_COUNTY_DRIFT_PCT
        and ton_gap_pct <= GATE_MAX_COUNTY_DRIFT_PCT
    ):
        drift = _compute_max_county_drift(obs_by_county, ton_cnty)
        return {
            "max_county_vote_drift_pct": drift,
            "benchmark_source": "tonmcg_fallback_medsl_summary_verified",
            "official_reference_source": (
                "tonmcg_county_presidential_08_24.parquet "
                "(fallback: medsl_precinct incomplete vs certified medsl_summaries; "
                "shares NYT county totals)"
            ),
            "medsl_precinct_state_gap_pct": (
                round(med_gap_pct, 4) if med_gap_pct is not None else None
            ),
            "obs_vs_medsl_summary_gap_pct": round(obs_gap_pct, 4),
            "reference_verified": True,
        }

    fallback_ref = medsl_cnty or ton_cnty
    raw_drift = _compute_max_county_drift(obs_by_county, fallback_ref) if fallback_ref else 100.0
    effective_drift = max(raw_drift, obs_gap_pct or 100.0)
    return {
        "max_county_vote_drift_pct": effective_drift,
        "benchmark_source": "unverified_reference_mismatch",
        "official_reference_source": (
            "medsl_2024_official_precinct.parquet (incomplete/unverified vs certified summaries)"
            if medsl_cnty
            else "unavailable"
        ),
        "medsl_precinct_state_gap_pct": (
            round(med_gap_pct, 4) if med_gap_pct is not None else None
        ),
        "obs_vs_medsl_summary_gap_pct": (
            round(obs_gap_pct, 4) if obs_gap_pct is not None else None
        ),
        "reference_verified": False,
    }


def _load_county_cvap_maps(
    corpora_root: Path,
) -> tuple[dict[str, float], dict[str, float]]:
    """Load Census ACS county 18+ CVAP and adult population maps keyed by ``county_fips_2022``."""
    cvap_pq = (
        corpora_root
        / "w2_equity_public"
        / "external"
        / "companions_local"
        / "equity_public"
        / "tribal_aiannh"
        / "cvap_2020_2024_county.parquet"
    )
    if not cvap_pq.is_file():
        return {}, {}
    df = pd.read_parquet(cvap_pq, columns=["county_fips_2022", "lnnumber", "adu_est", "cvap_est"])
    df = df[df["lnnumber"] == 1].copy()
    fips = df["county_fips_2022"].astype(str).str.zfill(5).tolist()
    cvap_vals = pd.to_numeric(df["cvap_est"], errors="coerce").fillna(0.0).tolist()
    adu_vals = pd.to_numeric(df["adu_est"], errors="coerce").fillna(0.0).tolist()
    return (
        {k: float(v) for k, v in zip(fips, cvap_vals, strict=True) if v > 0.0},
        {k: float(v) for k, v in zip(fips, adu_vals, strict=True) if v > 0.0},
    )


def _compute_county_coverage_diagnostics(
    xw_df: pd.DataFrame,
    *,
    cvap_map: dict[str, float],
    adu_map: dict[str, float],
) -> tuple[float | None, list[dict[str, Any]]]:
    """Measure per-county spine VAP/CVAP coverage and ``votes > vap`` clipping warnings."""
    if xw_df.empty:
        return None, []
    geo = xw_df[xw_df["is_geographic_precinct"].astype(bool)].copy()
    if geo.empty:
        return None, []

    geo["cfips"] = geo["county_fips_2022"].astype(str).str.zfill(5)
    geo["vap_num"] = pd.to_numeric(geo["vap_2020_est"], errors="coerce").fillna(0.0)
    geo["votes_num"] = pd.to_numeric(geo["votes_geographic_only"], errors="coerce").fillna(0.0)

    # Deduplicate split sub-precincts per precinct_id_canonical when summing county VAP
    agg_prec = geo.groupby(["cfips", "precinct_id_canonical"], as_index=False).agg(
        vap_2020_est=("vap_num", "first"),
        votes_geographic_only=("votes_num", "sum"),
    )

    ratios: list[float] = []
    warnings_list: list[dict[str, Any]] = []
    for cfips, grp in agg_prec.groupby("cfips", sort=True):
        cf_str = str(cfips)
        spine_vap = float(grp["vap_2020_est"].sum())
        cvap_est = float(cvap_map.get(cf_str, 0.0))
        adu_est = float(adu_map.get(cf_str, 0.0))
        ratio_cvap = (spine_vap / cvap_est) if cvap_est > 0.0 else None
        ratio_adu = (spine_vap / adu_est) if adu_est > 0.0 else None
        if ratio_cvap is not None:
            ratios.append(ratio_cvap)

        pos_mask = grp["vap_2020_est"] > 0.0
        pos_votes = float(grp.loc[pos_mask, "votes_geographic_only"].sum())
        excess = np.maximum(
            grp.loc[pos_mask, "votes_geographic_only"].to_numpy(dtype=float)
            - grp.loc[pos_mask, "vap_2020_est"].to_numpy(dtype=float),
            0.0,
        )
        n_exceed = int(np.sum(excess > 0.0))
        clipped_share = float(np.sum(excess) / pos_votes) if pos_votes > 0.0 else 0.0

        reasons: list[str] = []
        if ratio_cvap is not None and ratio_cvap < COUNTY_VAP_TO_CVAP_WARNING_THRESHOLD:
            reasons.append(
                f"spine_vap_to_cvap_ratio={ratio_cvap:.3f} < "
                f"{COUNTY_VAP_TO_CVAP_WARNING_THRESHOLD:.2f}"
            )
        if clipped_share > COUNTY_VOTES_EXCEEDING_VAP_WARNING_THRESHOLD:
            reasons.append(
                f"votes_clipped_exceeding_vap_share={clipped_share:.4f} > "
                f"{COUNTY_VOTES_EXCEEDING_VAP_WARNING_THRESHOLD:.2f}"
            )
        if reasons:
            warnings_list.append(
                {
                    "county_fips_2022": cf_str,
                    "spine_vap_2020": round(spine_vap, 1),
                    "acs_cvap_est": round(cvap_est, 1) if cvap_est > 0.0 else None,
                    "acs_adu_est": round(adu_est, 1) if adu_est > 0.0 else None,
                    "spine_vap_to_cvap_ratio": (
                        round(ratio_cvap, 4) if ratio_cvap is not None else None
                    ),
                    "spine_vap_to_adu_ratio": (
                        round(ratio_adu, 4) if ratio_adu is not None else None
                    ),
                    "votes_clipped_exceeding_vap_share": round(clipped_share, 6),
                    "n_precincts_votes_exceeding_vap": n_exceed,
                    "warning_reasons": reasons,
                }
            )

    min_ratio = round(min(ratios), 4) if ratios else None
    return min_ratio, warnings_list


def evaluate_state_pre_gate_from_local_returns(
    state_abbr: str,
    corpora_root: Path,
) -> dict[str, Any]:
    """Fast local-only pre-gate measuring official boundary share and county vote drift."""
    st = str(state_abbr).strip().upper()
    nyt_pq = (
        corpora_root
        / "w5_expansion"
        / "5a_precinct_ca_fl"
        / "media_nyt_precinct_2024_cdn"
        / "nyt_2024_pres_precincts.parquet"
    )
    medsl_cnty, ton_cnty, msum_total = _load_official_county_references(corpora_root, st)

    if not nyt_pq.is_file():
        return {
            "state_abbr": st,
            "has_nyt_2024": False,
            "geographic_unmatched_vote_share": 1.0,
            "max_county_vote_drift_pct": 100.0,
            "benchmark_source": "unavailable",
            "official_reference_source": "unavailable",
            "geographic_grain": _geographic_grain_for(st),
            "pre_gate_passed": False,
            "reason": "nyt_2024_pres_precincts.parquet not found",
        }

    con = duckdb.connect()
    nyt_df = con.execute(
        f"""
        SELECT county_fips_2022, GEOID,
               COALESCE(votes_total, 0) AS votes_total,
               COALESCE(official_boundary, FALSE) AS official_boundary
        FROM read_parquet('{nyt_pq.as_posix()}')
        WHERE State_Abbr = '{st}'
        """
    ).fetchdf()
    if nyt_df.empty:
        return {
            "state_abbr": st,
            "has_nyt_2024": False,
            "geographic_unmatched_vote_share": 1.0,
            "max_county_vote_drift_pct": 100.0,
            "benchmark_source": "missing_in_nyt_2024",
            "official_reference_source": "missing_in_nyt_2024",
            "geographic_grain": _geographic_grain_for(st),
            "pre_gate_passed": False,
            "reason": f"{st} has 0 rows in nyt_2024_pres_precincts.parquet",
        }

    extracted_cfips = [
        _extract_county_fips_from_geoid(g, c)
        for g, c in zip(nyt_df["GEOID"].tolist(), nyt_df["county_fips_2022"].tolist(), strict=True)
    ]
    missing_fips_count = sum(1 for x in extracted_cfips if x is None)
    if missing_fips_count > 0:
        return {
            "state_abbr": st,
            "has_nyt_2024": True,
            "geographic_unmatched_vote_share": 1.0,
            "max_county_vote_drift_pct": 100.0,
            "benchmark_source": "unparsable_county_fips",
            "official_reference_source": "unparsable_county_fips",
            "geographic_grain": _geographic_grain_for(st),
            "pre_gate_passed": False,
            "fail_reasons": [f"{missing_fips_count} rows in {st} lack a valid 5-digit county FIPS"],
        }
    nyt_df["cfips"] = extracted_cfips
    tot_votes = float(nyt_df["votes_total"].sum())
    off_votes = float(nyt_df.loc[nyt_df["official_boundary"].astype(bool), "votes_total"].sum())
    unmatched_share = 1.0 - (off_votes / tot_votes) if tot_votes > 0.0 else 1.0

    obs_by_cnty = nyt_df.groupby("cfips")["votes_total"].sum().to_dict()
    obs_by_cnty = {str(k): float(v) for k, v in obs_by_cnty.items()}

    ref_eval = _select_official_county_reference(obs_by_cnty, medsl_cnty, ton_cnty, msum_total)
    best_drift = float(ref_eval["max_county_vote_drift_pct"])
    best_ref = str(ref_eval["official_reference_source"])
    bench_src = str(ref_eval["benchmark_source"])
    ref_ok = bool(ref_eval["reference_verified"])

    pre_ok = (
        ref_ok
        and (unmatched_share <= GATE_MAX_UNMATCHED_SHARE)
        and (best_drift <= GATE_MAX_COUNTY_DRIFT_PCT)
    )
    reasons: list[str] = []
    if not ref_ok:
        reasons.append(f"benchmark_source={bench_src} failed certified summary completeness check")
    if unmatched_share > GATE_MAX_UNMATCHED_SHARE:
        reasons.append(
            f"official_boundary_unmatched_share={unmatched_share * 100.0:.3f}% > "
            f"{GATE_MAX_UNMATCHED_SHARE * 100.0:.1f}%"
        )
    if best_drift > GATE_MAX_COUNTY_DRIFT_PCT:
        reasons.append(
            f"max_county_vote_drift_pct={best_drift:.4f}% > {GATE_MAX_COUNTY_DRIFT_PCT:.2f}% "
            f"(benchmark={bench_src})"
        )
    return {
        "state_abbr": st,
        "has_nyt_2024": True,
        "nyt_precinct_count": int(len(nyt_df)),
        "nyt_votes_total": round(tot_votes, 1),
        "official_boundary_vote_share": round(1.0 - unmatched_share, 6),
        "geographic_unmatched_vote_share": round(unmatched_share, 6),
        "max_county_vote_drift_pct": round(best_drift, 4),
        "benchmark_source": bench_src,
        "official_reference_source": best_ref,
        "medsl_precinct_state_gap_pct": ref_eval["medsl_precinct_state_gap_pct"],
        "obs_vs_medsl_summary_gap_pct": ref_eval["obs_vs_medsl_summary_gap_pct"],
        "geographic_grain": _geographic_grain_for(st),
        "pre_gate_passed": pre_ok,
        "fail_reasons": reasons,
    }


def _fetch_nyt_2024_geojson_gdf(
    state_abbr: str,
    stage_dir: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> tuple[gpd.GeoDataFrame, str]:
    """Stream NYT 2024 state precinct GeoJSON.gz into ephemeral stage_dir, parse, and unlink."""
    st = str(state_abbr).strip().upper()
    url = NYT_2024_GEOJSON_URL_TMPL.format(state_abbr=st)
    gz_path = _stream_download_staged(
        url,
        stage_dir / f"{st}_nyt_2024.geojson.gz",
        disk_check_dir=disk_check_dir,
        min_free_gib=min_free_gib,
    )
    json_path = stage_dir / f"{st}_nyt_2024.geojson"
    try:
        with gzip.open(gz_path, "rb") as src, json_path.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        gz_path.unlink(missing_ok=True)
        gdf = gpd.read_file(json_path, engine="pyogrio")
    finally:
        gz_path.unlink(missing_ok=True)
        json_path.unlink(missing_ok=True)
    if gdf.crs is None:
        gdf = gdf.set_crs(WGS84_CRS)
    logger.info(f"Loaded {len(gdf):,} NYT 2024 precinct polygons for {st} (shredded raw GeoJSON)")
    return gdf, url


def _canonicalize_nyt_official_geoid(
    geoid: str,
    *,
    state_abbr: str,
    county_fips_2022: str,
    election_year: int,
    has_official_polygon: bool,
) -> tuple[str, str | None, bool, str | None, str]:
    """Canonicalize NYT GEOID while never false-quarantining verified geographic polygons."""
    raw_tok = _strip_geoid_county_prefix(geoid, county_fips_2022)
    res = canonicalize_precinct(
        raw_tok,
        state_abbr=state_abbr,
        county_fips_2022=county_fips_2022,
        election_year=election_year,
        strip_ca_vbm_suffix=False,
    )
    if has_official_polygon and not res.is_geographic_precinct:
        slug = _SLUG_RE.sub("_", raw_tok.upper()).strip("_") or "EMPTY"
        return (
            f"{election_year}:{state_abbr}:{county_fips_2022}:GEO_{slug}",
            None,
            True,
            None,
            "nyt_official_geo_preserve",
        )
    return (
        res.precinct_id_canonical,
        res.sub_precinct_token,
        res.is_geographic_precinct,
        res.non_geo_bucket_reason,
        res.canonicalizer_rule,
    )


def build_and_verify_state_precinct_spine(
    state_abbr: str,
    election_year: int = 2024,
    *,
    data_dir: Path | None = None,
    corpora_root: Path | None = None,
    output_dir: Path | None = None,
    nlcd_cog_url: str = MRLC_WCS_NLCD_2021_URL,
    das_mc_curves_path: Path | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    shred_tiger_raw: bool = True,
    use_nlcd_wcs: bool = True,
    max_nlcd_tiles: int = 12,
    write_outputs: bool = True,
) -> tuple[Path | None, Path | None, SpineKillGateResult]:
    """Process one state end-to-end under strict 1-state-at-a-time stream-and-shred guardrails.

    1. Calls ``assert_disk_headroom(out_dir, min_free_gib=min_free_gib)`` before starting.
    2. Evaluates local pre-gate (official 2024 boundary coverage & county vote conservation).
       States failing pre-gate return ``kill_gate_passed=False`` cleanly without writing
       unverified partitions or downloading heavy TIGER archives.
    3. Streams NYT 2024 official precinct polygons (strictly ``official_boundary == True``) +
       single-state TIGER 2020 ``tabblock20`` + Census 2020 P.L. 94-171 into
       ``/private/tmp/d3_w2_stage_<ST>``, applies CT Planning Region mapping when ``ST == 'CT'``
       (with ``county_fips_2020 = NULL``), runs ``overlay_precincts_to_blocks_2020`` + Ashmead
       et al. (2025) DAS uncertainty, and verifies all quantitative invariants.
    4. Writes ``precinct_canonical_crosswalk/state={ST}.parquet`` and
       ``precinct_block_weights_2020/state={ST}.parquet`` with sibling ``.sha256.json`` and
       ``.odcs.json`` ONLY when every gate passes.
    5. Immediately shreds ``/private/tmp/d3_w2_stage_<ST>`` in ``finally:`` and verifies
       ``disk_free_gib_after >= min_free_gib``.
    """
    _ = (nlcd_cog_url, das_mc_curves_path)
    st = str(state_abbr).strip().upper()
    if st not in STATE_META_51:
        raise ValueError(f"Unsupported jurisdiction {st!r}; expected one of 50 states + DC.")

    corp = Path(corpora_root) if corpora_root is not None else _resolve_default_corpora_root()
    out_dir = Path(output_dir) if output_dir is not None else _resolve_default_output_dir(corp)
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=min_free_gib)

    t0 = time.monotonic()
    logger.info(f"=== W2-D3 State Spine Runner: {st} (year={election_year}) ===")

    pre = evaluate_state_pre_gate_from_local_returns(st, corp)
    if not pre["pre_gate_passed"]:
        free_after = _free_disk_gib(out_dir)
        assert_disk_headroom(out_dir, min_free_gib=min_free_gib)
        res = SpineKillGateResult(
            state_abbr=st,
            geographic_unmatched_vote_share=float(pre["geographic_unmatched_vote_share"]),
            demo_vap_mae_pp_max=None,
            max_county_vote_drift_pct=float(pre["max_county_vote_drift_pct"]),
            disk_free_gib_after=free_after,
            kill_gate_passed=False,
            status="gated_needs_2024_official_gis",
            fail_reasons=tuple(pre.get("fail_reasons") or [pre.get("reason", "pre_gate_failed")]),
            official_reference_source=str(pre.get("official_reference_source", "")),
            benchmark_source=str(pre.get("benchmark_source", "")),
            geographic_grain=_geographic_grain_for(st),
            geometry_source="nyt_2024_official_boundary_precheck",
            precinct_count_total=int(pre.get("nyt_precinct_count", 0)),
        )
        logger.warning(
            f"GATED {st}: unmatched={res.geographic_unmatched_vote_share * 100.0:.3f}%, "
            f"max_county_drift={res.max_county_vote_drift_pct:.4f}% ({res.fail_reasons})"
        )
        return None, None, res

    stage_dir = _stage_dir_for(st)
    if stage_dir.exists():
        shutil.rmtree(stage_dir, ignore_errors=True)
    stage_dir.mkdir(parents=True, exist_ok=True)

    try:
        nyt_gdf, nyt_url = _fetch_nyt_2024_geojson_gdf(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )
        nyt_gdf["GEOID"] = nyt_gdf["GEOID"].astype(str).str.strip()
        extracted_fips = [_extract_county_fips_from_geoid(g) for g in nyt_gdf["GEOID"].tolist()]
        if any(f is None for f in extracted_fips):
            bad_examples = [
                g
                for g, f in zip(nyt_gdf["GEOID"].tolist(), extracted_fips, strict=True)
                if f is None
            ][:5]
            raise ValueError(
                f"Failed to extract valid 5-digit county_fips_2022 in {st} for GEOIDs: "
                f"{bad_examples}"
            )
        nyt_gdf["county_fips_2022"] = extracted_fips
        nyt_gdf["votes_total"] = pd.to_numeric(nyt_gdf["votes_total"], errors="coerce").fillna(0.0)
        nyt_gdf["official_boundary"] = nyt_gdf["official_boundary"].fillna(False).astype(bool)

        # Deduplicate any multipart GEOID rows cleanly before canonicalization
        if nyt_gdf["GEOID"].duplicated().any():
            nyt_gdf["geometry"] = shapely.make_valid(nyt_gdf.geometry.to_numpy())
            nyt_gdf = nyt_gdf.dissolve(
                by=["GEOID", "county_fips_2022"],
                aggfunc={"votes_total": "sum", "official_boundary": "all"},
            ).reset_index()

        # Canonicalize precinct identifiers
        canon_ids: list[str] = []
        sub_tokens: list[str | None] = []
        is_geos: list[bool] = []
        ng_reasons: list[str | None] = []
        rules: list[str] = []
        for geoid, cfips, is_off, geom in zip(
            nyt_gdf["GEOID"].tolist(),
            nyt_gdf["county_fips_2022"].tolist(),
            nyt_gdf["official_boundary"].tolist(),
            nyt_gdf.geometry.tolist(),
            strict=True,
        ):
            has_poly = bool(is_off) and geom is not None and (not geom.is_empty)
            cid, sub, is_g, ngr, rule = _canonicalize_nyt_official_geoid(
                geoid,
                state_abbr=st,
                county_fips_2022=cfips,
                election_year=election_year,
                has_official_polygon=has_poly,
            )
            canon_ids.append(cid)
            sub_tokens.append(sub)
            is_geos.append(is_g)
            ng_reasons.append(ngr)
            rules.append(rule)

        nyt_gdf["precinct_raw"] = nyt_gdf["GEOID"]
        nyt_gdf["precinct_id_canonical"] = canon_ids
        nyt_gdf["sub_precinct_token"] = sub_tokens
        nyt_gdf["is_geographic_precinct"] = is_geos
        nyt_gdf["non_geo_bucket_reason"] = ng_reasons
        nyt_gdf["canonicalizer_rule"] = rules

        # Strictly overlay ONLY official_boundary == True geographic polygons (never L2 Voronoi!)
        off_mask = (
            nyt_gdf["official_boundary"]
            & nyt_gdf["is_geographic_precinct"]
            & nyt_gdf.geometry.notna()
            & (~nyt_gdf.geometry.is_empty)
        )
        gis_off = nyt_gdf.loc[
            off_mask, ["precinct_id_canonical", "county_fips_2022", "geometry"]
        ].copy()
        gis_unique = _safe_dissolve_by_canonical(gis_off)

        # Compute CD119 / CD120 assignment diagnostic from local Census boundaries
        cd_diag = _compute_cd_coverage_diagnostic(gis_unique, st, corp)

        # Stream-and-shred Census 2020 P.L. 94-171 + TIGER 2020 blocks for this single state
        pl_df = fetch_census_pl94_blocks_51(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )
        blk_gdf = fetch_tiger2020_blocks_51(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )

        # CT Planning Region rule: map 2020 blocks to 09110-09190 and null county_fips_2020!
        ct_applied = False
        if st == "CT":
            ct_reg_gdf = _load_ct_planning_regions_gdf(corp)
            blk_gdf = assign_ct_blocks_to_planning_regions(blk_gdf, ct_reg_gdf)
            ct_applied = True

        run_nlcd = bool(use_nlcd_wcs) and (st not in _NON_CONUS_NLCD_STATES)
        wt_df, overlay_diag = overlay_precincts_to_blocks_2020(
            gis_unique,
            blk_gdf,
            pl_df,
            election_year=election_year,
            state_abbr=st,
            use_nlcd_wcs=run_nlcd,
            max_nlcd_tiles=max_nlcd_tiles,
        )
        if ct_applied:
            wt_df["county_fips_2020"] = None

        prec_demo = aggregate_precinct_demographics_from_weights(wt_df)

        # Build canonical crosswalk frame conforming 100% to W1-D3 30-col schema
        xw = pd.DataFrame(
            {
                "election_year": int(election_year),
                "State_Abbr": st,
                "county_fips_2020": None if ct_applied else nyt_gdf["county_fips_2022"],
                "county_fips_2022": nyt_gdf["county_fips_2022"],
                "precinct_raw": nyt_gdf["precinct_raw"],
                "precinct_id_canonical": nyt_gdf["precinct_id_canonical"],
                "sub_precinct_token": nyt_gdf["sub_precinct_token"],
                "is_geographic_precinct": nyt_gdf["is_geographic_precinct"].astype(bool),
                "non_geo_bucket_reason": nyt_gdf["non_geo_bucket_reason"],
                "canonicalizer_rule": nyt_gdf["canonicalizer_rule"],
                "gis_source_vintage": np.where(off_mask, "nyt_2024_official_boundary", None),
                "gis_precinct_key": np.where(off_mask, nyt_gdf["GEOID"], None),
                "votes_geographic_only": np.where(
                    nyt_gdf["is_geographic_precinct"], nyt_gdf["votes_total"].astype(float), 0.0
                ),
                "votes_non_geo_quarantined": np.where(
                    ~nyt_gdf["is_geographic_precinct"], nyt_gdf["votes_total"].astype(float), 0.0
                ),
            }
        )
        xw["gis_match_status"] = np.where(
            ~xw["is_geographic_precinct"],
            "non_geographic_quarantined",
            np.where(off_mask, "exact_gis", "unmatched_geographic"),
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
        # Official polygons containing 0 Census blocks (tiny water/park/admin HQ polygons)
        no_vap_geo = (
            xw["is_geographic_precinct"]
            & (xw["gis_match_status"] == "exact_gis")
            & xw["vap_2020_est"].isna()
        )
        xw.loc[no_vap_geo, "gis_match_status"] = "central_admin_polygon_no_vap"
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
        xw = xw.drop(columns=["n_blocks_2020"], errors="ignore")

        # Measure exact post-overlay gate metrics directly on the built xw DataFrame
        geo_df = xw[xw["is_geographic_precinct"]]
        geo_tot_votes = float(geo_df["votes_geographic_only"].sum())
        geo_unm_votes = float(
            geo_df.loc[
                geo_df["gis_match_status"] == "unmatched_geographic", "votes_geographic_only"
            ].sum()
        )
        unmatched_share = geo_unm_votes / max(geo_tot_votes, 1.0)

        # Recompute county vote drift directly on the built xw table (never copy pre-gate blindly!)
        medsl_cnty, ton_cnty, msum_total = _load_official_county_references(corp, st)
        xw_total_votes = pd.to_numeric(xw["votes_geographic_only"], errors="coerce").fillna(
            0.0
        ) + pd.to_numeric(xw["votes_non_geo_quarantined"], errors="coerce").fillna(0.0)
        obs_out_by_cnty = {
            str(k).zfill(5): float(v)
            for k, v in xw_total_votes.groupby(xw["county_fips_2022"].astype(str).str.zfill(5))
            .sum()
            .items()
        }
        post_ref = _select_official_county_reference(
            obs_out_by_cnty, medsl_cnty, ton_cnty, msum_total
        )
        actual_max_drift = float(post_ref["max_county_vote_drift_pct"])
        actual_bench_src = str(post_ref["benchmark_source"])
        actual_ref_src = str(post_ref["official_reference_source"])

        # County VAP coverage & votes-exceeding-VAP diagnostics
        cvap_map, adu_map = _load_county_cvap_maps(corp)
        min_vap_cvap_ratio, cnty_cov_warnings = _compute_county_coverage_diagnostics(
            xw, cvap_map=cvap_map, adu_map=adu_map
        )

        # Validate pure-8-dep invariants + cross-table DAS parity + dim_county_2022 FK
        valid_fips = _load_valid_dim_county_2022(data_dir)
        inv = validate_state_spine_invariants(
            xw, wt_df, valid_county_fips_2022=valid_fips, weight_tol=GATE_WEIGHT_SUM_TOL
        )
        _assert_cross_table_das_parity(xw, wt_df, state_abbr=st)
        assert_weights_canonical_ids_in_crosswalk(xw, wt_df, state_abbr=st)

        fail_reasons: list[str] = []
        if not bool(post_ref["reference_verified"]):
            fail_reasons.append(
                f"benchmark_source={actual_bench_src} failed certified summary completeness check"
            )
        if unmatched_share > GATE_MAX_UNMATCHED_SHARE:
            fail_reasons.append(
                f"geographic_unmatched_vote_share={unmatched_share:.5f} "
                f"> {GATE_MAX_UNMATCHED_SHARE}"
            )
        if actual_max_drift > GATE_MAX_COUNTY_DRIFT_PCT:
            fail_reasons.append(
                f"max_county_vote_drift_pct={actual_max_drift:.4f}% > "
                f"{GATE_MAX_COUNTY_DRIFT_PCT:.2f}% (benchmark={actual_bench_src})"
            )
        if not inv["ok"]:
            fail_reasons.extend(inv["errors"])

        passed = len(fail_reasons) == 0
        xw_out_path: Path | None = None
        wt_out_path: Path | None = None

        if passed and write_outputs:
            st_fips, st_slug, _ = STATE_META_51[st]
            src_urls = [
                nyt_url,
                TIGER2020_STATE_BLOCK_URL.format(state_fips=st_fips),
                f"{CENSUS_PL_BASE_URL}/{st_slug}/{st.lower()}2020.pl.zip",
            ]
            if run_nlcd:
                src_urls.append(MRLC_WCS_NLCD_2021_URL)
            extra_meta = {
                "builder": "w2_d3_build_state_spine",
                "election_year": int(election_year),
                "geographic_grain": _geographic_grain_for(st),
                "geometry_source": "nyt_2024_official_boundary",
                "benchmark_source": actual_bench_src,
                "official_reference_source": actual_ref_src,
                "geographic_unmatched_vote_share": round(unmatched_share, 6),
                "max_county_vote_drift_pct": round(actual_max_drift, 4),
                "ct_planning_region_rule_applied": ct_applied,
                "cd119_districts": cd_diag["cd119_districts"],
                "cd120_districts": cd_diag["cd120_districts"],
                "cd120_changed_from_cd119": cd_diag["cd120_changed_from_cd119"],
                "unassigned_vap_total": round(float(overlay_diag.unassigned_vap_total), 1),
                "min_county_spine_vap_to_cvap_ratio": min_vap_cvap_ratio,
                "county_coverage_warnings": cnty_cov_warnings,
                "overlay_diagnostics": asdict(overlay_diag),
            }
            xw_path = out_dir / "precinct_canonical_crosswalk" / f"state={st}.parquet"
            wt_path = out_dir / "precinct_block_weights_2020" / f"state={st}.parquet"
            xw_out_path, _, _ = write_precinct_canonical_crosswalk(
                xw, xw_path, source_urls=src_urls, extra_meta=extra_meta, write_odcs=True
            )
            wt_out_path, _, _ = write_precinct_block_weights_2020(
                wt_df,
                wt_path,
                source_urls=src_urls,
                extra_meta=extra_meta,
                write_odcs=True,
                crosswalk_df=xw,
            )
    finally:
        if shred_tiger_raw:
            shutil.rmtree(stage_dir, ignore_errors=True)

    free_after = _free_disk_gib(out_dir)
    assert_disk_headroom(out_dir, min_free_gib=min_free_gib)
    if free_after < min_free_gib:
        passed = False
        fail_reasons.append(f"disk_free_gib_after={free_after:.2f} < {min_free_gib:.1f}")

    elapsed = time.monotonic() - t0
    result = SpineKillGateResult(
        state_abbr=st,
        geographic_unmatched_vote_share=round(unmatched_share, 6),
        demo_vap_mae_pp_max=None,
        max_county_vote_drift_pct=round(actual_max_drift, 4),
        disk_free_gib_after=free_after,
        kill_gate_passed=passed,
        max_block_weight_sum_err=float(inv["max_block_weight_sum_err"]),
        max_precinct_weight_sum_err=float(inv["max_precinct_weight_sum_err"]),
        das_flag_disagreements=int(inv["das_flag_disagreements"]),
        invalid_county_fips_count=int(inv["invalid_county_fips_count"]),
        status="passed_verified" if passed else "gated_needs_2024_official_gis",
        fail_reasons=tuple(fail_reasons),
        official_reference_source=actual_ref_src,
        benchmark_source=actual_bench_src,
        geographic_grain=_geographic_grain_for(st),
        geometry_source="nyt_2024_official_boundary",
        precinct_count_total=int(len(xw)),
        precinct_count_geographic=int(len(geo_df)),
        block_weight_rows=int(len(wt_df)),
        cd119_districts=cd_diag["cd119_districts"],
        cd120_districts=cd_diag["cd120_districts"],
        cd120_changed_from_cd119=cd_diag["cd120_changed_from_cd119"],
        nlcd_straddling_blocks=int(overlay_diag.straddling_blocks_nlcd),
        areal_straddling_blocks=int(overlay_diag.straddling_blocks_areal_fallback),
        unassigned_vap_total=round(float(overlay_diag.unassigned_vap_total), 1),
        min_county_spine_vap_to_cvap_ratio=min_vap_cvap_ratio,
        county_coverage_warnings=tuple(cnty_cov_warnings),
        ct_planning_region_rule_applied=ct_applied,
    )
    logger.info(
        f"Finished {st} in {elapsed:.1f}s -> {result.status} "
        f"(unmatched={result.geographic_unmatched_vote_share * 100.0:.4f}%, "
        f"drift={result.max_county_vote_drift_pct:.4f}%, "
        f"precincts={result.precinct_count_total:,}, blocks={result.block_weight_rows:,}, "
        f"free_disk={free_after:.2f} GiB)"
    )
    return xw_out_path, wt_out_path, result


def _resolve_default_corpora_root() -> Path:
    env = os.environ.get("EAVS_CORPORA_ROOT")
    if env:
        return Path(env)
    raise ValueError("Pass --corpora-root or set EAVS_CORPORA_ROOT environment variable.")


def _resolve_default_output_dir(corpora_root: Path) -> Path:
    env = os.environ.get("EAVS_D3_SPINE_DIR")
    if env:
        return Path(env)
    return corpora_root / "w6_dreams/d3_precinct_spine"


def _resolve_default_data_dir() -> Path | None:
    env = os.environ.get("EAVS_DATA_DIR")
    return Path(env) if env else None


def build_national_spine_manifest(
    output_dir: Path,
    *,
    corpora_root: Path,
    data_dir: Path | None = None,
    election_year: int = 2024,
    run_results: dict[str, SpineKillGateResult] | None = None,
    evaluate_all_pre_gates: bool = True,
) -> Path:
    """Compile and write the 51-jurisdiction ``w2_d3_national_spine_manifest.json``."""
    out_dir = Path(output_dir)
    valid_fips = _load_valid_dim_county_2022(data_dir)
    cvap_map, adu_map = _load_county_cvap_maps(corpora_root)
    w1_oracle_path = out_dir / "w1_d3_canary_oracle.json"
    w1_oracle: dict[str, Any] = {}
    if w1_oracle_path.is_file():
        w1_oracle = load_canary_oracle_receipt(w1_oracle_path)
    w1_states = w1_oracle.get("canary_states", {}) if isinstance(w1_oracle, dict) else {}

    run_map = dict(run_results or {})
    states_manifest: dict[str, dict[str, Any]] = {}

    for st in sorted(STATE_META_51):
        xw_file = out_dir / "precinct_canonical_crosswalk" / f"state={st}.parquet"
        wt_file = out_dir / "precinct_block_weights_2020" / f"state={st}.parquet"

        if st in run_map:
            r = run_map[st]
            entry: dict[str, Any] = {
                "state_abbr": st,
                "state_fips": STATE_META_51[st][0],
                "geographic_grain": r.geographic_grain or _geographic_grain_for(st),
                "status": r.status,
                "wave": "W2-D3",
                "kill_gate_passed": bool(r.kill_gate_passed),
                "geographic_unmatched_vote_share": round(r.geographic_unmatched_vote_share, 6),
                "max_county_vote_drift_pct": round(r.max_county_vote_drift_pct, 4),
                "max_block_weight_sum_err": round(r.max_block_weight_sum_err, 9),
                "max_precinct_weight_sum_err": round(r.max_precinct_weight_sum_err, 9),
                "das_flag_disagreements": int(r.das_flag_disagreements),
                "invalid_county_fips_count": int(r.invalid_county_fips_count),
                "disk_free_gib_after": float(r.disk_free_gib_after),
                "benchmark_source": r.benchmark_source,
                "official_reference_source": r.official_reference_source,
                "geometry_source": r.geometry_source,
                "precinct_count_total": int(r.precinct_count_total),
                "precinct_count_geographic": int(r.precinct_count_geographic),
                "block_weight_rows": int(r.block_weight_rows),
                "cd119_districts": r.cd119_districts,
                "cd120_districts": r.cd120_districts,
                "cd120_changed_from_cd119": r.cd120_changed_from_cd119,
                "nlcd_straddling_blocks": int(r.nlcd_straddling_blocks),
                "areal_straddling_blocks": int(r.areal_straddling_blocks),
                "unassigned_vap_total": r.unassigned_vap_total,
                "min_county_spine_vap_to_cvap_ratio": r.min_county_spine_vap_to_cvap_ratio,
                "county_coverage_warnings": list(r.county_coverage_warnings),
                "ct_planning_region_rule_applied": bool(r.ct_planning_region_rule_applied),
                "fail_reasons": list(r.fail_reasons),
            }
            if r.kill_gate_passed and xw_file.is_file() and wt_file.is_file():
                entry["artifacts"] = {
                    "crosswalk": f"precinct_canonical_crosswalk/state={st}.parquet",
                    "block_weights": f"precinct_block_weights_2020/state={st}.parquet",
                }
            states_manifest[st] = entry
            continue

        # Existing verified partition on disk (W1-D3 CA, NC, FL 2-county, or prior run)
        if xw_file.is_file() and wt_file.is_file():
            xw_df = load_precinct_canonical_crosswalk(
                xw_file, verify_receipt=True, verify_odcs=True
            )
            wt_df = load_precinct_block_weights_2020(wt_file, verify_receipt=True, verify_odcs=True)
            inv = validate_state_spine_invariants(
                xw_df, wt_df, valid_county_fips_2022=valid_fips, weight_tol=GATE_WEIGHT_SUM_TOL
            )

            rec_meta: dict[str, Any] = {}
            rec_file = receipt_path_for(xw_file)
            if rec_file.is_file():
                rec_doc = json.loads(rec_file.read_text(encoding="utf-8"))
                rec_meta = rec_doc.get("extra_meta") or {}
            ov_diag = rec_meta.get("overlay_diagnostics") or {}

            w1_info = w1_states.get(st, {})
            if w1_info:
                unm_share = float(w1_info.get("geo_unmatched_vote_share_pct", 0.0)) / 100.0
                drift_pct = float(w1_info.get("vote_conservation_drift_pct", 0.0))
                demo_mae = w1_info.get("max_demo_mae_pp_gate_metric")
                scope_note = str(w1_info.get("scope", "W1-D3 verified"))
                wave_tag = "W1-D3"
                bench_src = "w1_d3_official_state_canvass_oracle"
                ref_src = str(
                    rec_meta.get("official_reference_source")
                    or w1_info.get("official_reference_source")
                    or "official_state_canvass_w1_d3"
                )
            else:
                geo_df = xw_df[xw_df["is_geographic_precinct"].astype(bool)]
                geo_v = float(geo_df["votes_geographic_only"].sum())
                unm_v = float(
                    geo_df.loc[
                        geo_df["gis_match_status"] == "unmatched_geographic",
                        "votes_geographic_only",
                    ].sum()
                )
                unm_share = unm_v / max(geo_v, 1.0)
                # Recompute certified-first county vote drift directly on the persisted xw_df
                medsl_c, ton_c, msum_t = _load_official_county_references(corpora_root, st)
                xw_tot_v = pd.to_numeric(xw_df["votes_geographic_only"], errors="coerce").fillna(
                    0.0
                ) + pd.to_numeric(xw_df["votes_non_geo_quarantined"], errors="coerce").fillna(0.0)
                obs_by_c = {
                    str(k).zfill(5): float(v)
                    for k, v in xw_tot_v.groupby(xw_df["county_fips_2022"].astype(str).str.zfill(5))
                    .sum()
                    .items()
                }
                ref_eval = _select_official_county_reference(obs_by_c, medsl_c, ton_c, msum_t)
                drift_pct = float(ref_eval["max_county_vote_drift_pct"])
                bench_src = str(ref_eval["benchmark_source"])
                ref_src = str(ref_eval["official_reference_source"])
                demo_mae = None
                scope_note = "W2-D3 verified existing partition"
                wave_tag = "W2-D3"

            nlcd_blk = int(
                ov_diag.get(
                    "straddling_blocks_nlcd",
                    wt_df.loc[
                        wt_df["allocation_method"] == "nlcd_dasymetric", "block_geoid_2020"
                    ].nunique(),
                )
            )
            areal_blk = int(
                ov_diag.get(
                    "straddling_blocks_areal_fallback",
                    wt_df.loc[
                        wt_df["allocation_method"] == "areal_subsplit", "block_geoid_2020"
                    ].nunique(),
                )
            )
            unassigned_vap_raw = ov_diag.get(
                "unassigned_vap_total", rec_meta.get("unassigned_vap_total")
            )
            unassigned_vap = (
                round(float(unassigned_vap_raw), 1) if unassigned_vap_raw is not None else None
            )
            min_vap_cvap_ratio, cnty_cov_warnings = _compute_county_coverage_diagnostics(
                xw_df, cvap_map=cvap_map, adu_map=adu_map
            )

            cd119_raw = rec_meta.get("cd119_districts")
            cd120_raw = rec_meta.get("cd120_districts")
            cd120_chg_raw = rec_meta.get("cd120_changed_from_cd119")
            # Emit None (null) rather than bogus 0 when CD diagnostics were not run (e.g., W1-D3)
            cd119_val = int(cd119_raw) if cd119_raw is not None and int(cd119_raw) > 0 else None
            cd120_val = int(cd120_raw) if cd120_raw is not None and int(cd120_raw) > 0 else None
            cd120_chg_val = (
                bool(cd120_chg_raw) if (cd119_val is not None and cd120_val is not None) else None
            )

            states_manifest[st] = {
                "state_abbr": st,
                "state_fips": STATE_META_51[st][0],
                "geographic_grain": str(
                    rec_meta.get("geographic_grain") or _geographic_grain_for(st)
                ),
                "status": "passed_verified",
                "wave": wave_tag,
                "scope": scope_note,
                "kill_gate_passed": bool(inv["ok"]),
                "geographic_unmatched_vote_share": round(unm_share, 6),
                "demo_vap_mae_pp_max": demo_mae,
                "max_county_vote_drift_pct": round(drift_pct, 4),
                "max_block_weight_sum_err": round(float(inv["max_block_weight_sum_err"]), 9),
                "max_precinct_weight_sum_err": round(float(inv["max_precinct_weight_sum_err"]), 9),
                "das_flag_disagreements": int(inv["das_flag_disagreements"]),
                "invalid_county_fips_count": int(inv["invalid_county_fips_count"]),
                "benchmark_source": bench_src,
                "official_reference_source": ref_src,
                "geometry_source": str(rec_meta.get("geometry_source", wave_tag.lower())),
                "precinct_count_total": int(len(xw_df)),
                "precinct_count_geographic": int(
                    xw_df["is_geographic_precinct"].astype(bool).sum()
                ),
                "block_weight_rows": int(len(wt_df)),
                "cd119_districts": cd119_val,
                "cd120_districts": cd120_val,
                "cd120_changed_from_cd119": cd120_chg_val,
                "nlcd_straddling_blocks": nlcd_blk,
                "areal_straddling_blocks": areal_blk,
                "unassigned_vap_total": unassigned_vap,
                "min_county_spine_vap_to_cvap_ratio": min_vap_cvap_ratio,
                "county_coverage_warnings": cnty_cov_warnings,
                "ct_planning_region_rule_applied": bool(st == "CT"),
                "artifacts": {
                    "crosswalk": f"precinct_canonical_crosswalk/state={st}.parquet",
                    "block_weights": f"precinct_block_weights_2020/state={st}.parquet",
                },
            }
            if st == "FL":
                fl_pre = evaluate_state_pre_gate_from_local_returns("FL", corpora_root)
                states_manifest[st]["statewide_67_county_upgrade_note"] = (
                    f"Preserved W1-D3 PASS 2-county partition (Miami-Dade + Broward); statewide "
                    f"NYT 2024 has {fl_pre['geographic_unmatched_vote_share'] * 100.0:.2f}% "
                    "non-official L2-approximated vote share (> 2.0% gate), so 65 remaining FL "
                    "counties require official 2024 county GIS before statewide upgrade."
                )
            continue

        # Not yet built: classify honestly via local pre-gate as gated vs queued_resumable_runner
        if evaluate_all_pre_gates:
            pre_s = evaluate_state_pre_gate_from_local_returns(st, corpora_root)
            if not pre_s["pre_gate_passed"]:
                states_manifest[st] = {
                    "state_abbr": st,
                    "state_fips": STATE_META_51[st][0],
                    "geographic_grain": _geographic_grain_for(st),
                    "status": "gated_needs_2024_official_gis",
                    "wave": "W2-D3",
                    "kill_gate_passed": False,
                    "geographic_unmatched_vote_share": float(
                        pre_s["geographic_unmatched_vote_share"]
                    ),
                    "max_county_vote_drift_pct": float(pre_s["max_county_vote_drift_pct"]),
                    "benchmark_source": str(pre_s.get("benchmark_source", "")),
                    "official_reference_source": str(pre_s.get("official_reference_source", "")),
                    "fail_reasons": list(pre_s.get("fail_reasons") or [pre_s.get("reason", "")]),
                }
            else:
                states_manifest[st] = {
                    "state_abbr": st,
                    "state_fips": STATE_META_51[st][0],
                    "geographic_grain": _geographic_grain_for(st),
                    "status": "queued_resumable_runner",
                    "wave": "W2-D3",
                    "kill_gate_passed": None,
                    "pre_gate_unmatched_vote_share": float(
                        pre_s["geographic_unmatched_vote_share"]
                    ),
                    "pre_gate_max_county_vote_drift_pct": float(pre_s["max_county_vote_drift_pct"]),
                    "benchmark_source": str(pre_s.get("benchmark_source", "")),
                    "official_reference_source": str(pre_s.get("official_reference_source", "")),
                    "precinct_count_expected": int(pre_s.get("nyt_precinct_count", 0)),
                }
        else:
            states_manifest[st] = {
                "state_abbr": st,
                "state_fips": STATE_META_51[st][0],
                "geographic_grain": _geographic_grain_for(st),
                "status": "queued_resumable_runner",
                "wave": "W2-D3",
                "kill_gate_passed": None,
            }

    counts = {
        "passed_verified": sum(
            1 for v in states_manifest.values() if v["status"] == "passed_verified"
        ),
        "gated_needs_2024_official_gis": sum(
            1 for v in states_manifest.values() if v["status"] == "gated_needs_2024_official_gis"
        ),
        "queued_resumable_runner": sum(
            1 for v in states_manifest.values() if v["status"] == "queued_resumable_runner"
        ),
    }

    manifest_payload: dict[str, Any] = {
        "schema_version": "2.0.0",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "election_year": int(election_year),
        "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
        "odcs_api_version": "v3.2.0",
        "odcs_arrow_profile": "urn:ddk:odcs:arrow-declaration:3",
        "gate_thresholds": {
            "max_geographic_unmatched_vote_share": GATE_MAX_UNMATCHED_SHARE,
            "max_county_vote_drift_pct": GATE_MAX_COUNTY_DRIFT_PCT,
            "max_demo_vap_mae_pp": GATE_MAX_DEMO_MAE_PP,
            "weight_sum_tolerance": GATE_WEIGHT_SUM_TOL,
            "das_flag_disagreements_max": 0,
            "min_free_disk_gib": MIN_FREE_DISK_GIB,
        },
        "jurisdiction_count": len(states_manifest),
        "status_counts": counts,
        "disk_free_gib": _free_disk_gib(out_dir),
        "verified_states": sorted(
            k for k, v in states_manifest.items() if v["status"] == "passed_verified"
        ),
        "gated_states": sorted(
            k for k, v in states_manifest.items() if v["status"] == "gated_needs_2024_official_gis"
        ),
        "queued_states": sorted(
            k for k, v in states_manifest.items() if v["status"] == "queued_resumable_runner"
        ),
        "states": states_manifest,
    }
    manifest_path = out_dir / "w2_d3_national_spine_manifest.json"
    write_text_atomic(json.dumps(manifest_payload, indent=2, sort_keys=False) + "\n", manifest_path)
    logger.info(
        f"Wrote 51-jurisdiction manifest {manifest_path.name}: "
        f"passed={counts['passed_verified']}, gated={counts['gated_needs_2024_official_gis']}, "
        f"queued={counts['queued_resumable_runner']}"
    )
    return manifest_path


def run_resumable_backfill(
    states: Sequence[str],
    *,
    corpora_root: Path,
    output_dir: Path,
    data_dir: Path | None = None,
    election_year: int = 2024,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    preserve_existing_verified: bool = True,
    use_nlcd_wcs: bool = True,
    max_nlcd_tiles: int = 12,
    time_budget_seconds: float | None = None,
) -> tuple[dict[str, SpineKillGateResult], Path]:
    """Run 1-state-at-a-time stream-and-shred backfill over requested states with resumability."""
    start_ts = time.monotonic()
    results: dict[str, SpineKillGateResult] = {}
    protected_w1 = {"CA", "NC", "FL"}

    for raw_st in states:
        st = str(raw_st).strip().upper()
        if time_budget_seconds is not None and (time.monotonic() - start_ts) >= time_budget_seconds:
            logger.info(
                f"Reached time budget ({time_budget_seconds:.0f}s) before {st}; stopping cleanly."
            )
            break

        xw_existing = output_dir / "precinct_canonical_crosswalk" / f"state={st}.parquet"
        wt_existing = output_dir / "precinct_block_weights_2020" / f"state={st}.parquet"
        if preserve_existing_verified and xw_existing.is_file() and wt_existing.is_file():
            if st in protected_w1:
                logger.info(f"Preserving verified W1-D3 partition for {st} untouched.")
            else:
                logger.info(f"Skipping already-built verified partition for {st} (resumable).")
            continue

        try:
            _xw_p, _wt_p, res = build_and_verify_state_precinct_spine(
                st,
                election_year=election_year,
                data_dir=data_dir,
                corpora_root=corpora_root,
                output_dir=output_dir,
                min_free_gib=min_free_gib,
                shred_tiger_raw=True,
                use_nlcd_wcs=use_nlcd_wcs,
                max_nlcd_tiles=max_nlcd_tiles,
                write_outputs=True,
            )
            results[st] = res
        except Exception as exc:
            logger.error(
                f"State {st} failed unexpectedly ({exc}); shredding stage dir and continuing."
            )
            shutil.rmtree(_stage_dir_for(st), ignore_errors=True)
            results[st] = SpineKillGateResult(
                state_abbr=st,
                geographic_unmatched_vote_share=1.0,
                demo_vap_mae_pp_max=None,
                max_county_vote_drift_pct=100.0,
                disk_free_gib_after=_free_disk_gib(output_dir),
                kill_gate_passed=False,
                status="gated_needs_2024_official_gis",
                fail_reasons=(f"runtime_error: {type(exc).__name__}: {exc}",),
            )

    manifest_path = build_national_spine_manifest(
        output_dir,
        corpora_root=corpora_root,
        data_dir=data_dir,
        election_year=election_year,
        run_results=results,
        evaluate_all_pre_gates=True,
    )
    return results, manifest_path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Resumable 1-state-at-a-time stream-and-shred precinct spine builder."
    )
    parser.add_argument(
        "--states",
        nargs="+",
        required=True,
        help="State abbreviations to process (or 'ALL' for all 51 jurisdictions).",
    )
    parser.add_argument("--election-year", type=int, default=2024)
    parser.add_argument("--corpora-root", type=Path, default=None)
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--min-free-gib", type=float, default=MIN_FREE_DISK_GIB)
    parser.add_argument("--no-nlcd", action="store_true", default=False)
    parser.add_argument("--max-nlcd-tiles", type=int, default=12)
    parser.add_argument("--time-budget-seconds", type=float, default=None)
    parser.add_argument("--overwrite-verified", action="store_true", default=False)
    args = parser.parse_args(list(argv) if argv is not None else None)

    corpora_root = args.corpora_root or _resolve_default_corpora_root()
    output_dir = args.output_dir or _resolve_default_output_dir(corpora_root)
    data_dir = args.data_dir or _resolve_default_data_dir()

    target_states = (
        sorted(STATE_META_51)
        if len(args.states) == 1 and args.states[0].upper() == "ALL"
        else [s.upper() for s in args.states]
    )
    results, manifest_path = run_resumable_backfill(
        target_states,
        corpora_root=corpora_root,
        output_dir=output_dir,
        data_dir=data_dir,
        election_year=args.election_year,
        min_free_gib=args.min_free_gib,
        preserve_existing_verified=not args.overwrite_verified,
        use_nlcd_wcs=not args.no_nlcd,
        max_nlcd_tiles=args.max_nlcd_tiles,
        time_budget_seconds=args.time_budget_seconds,
    )
    summary = {
        "processed_count": len(results),
        "passed": sorted(k for k, r in results.items() if r.kill_gate_passed),
        "gated": sorted(k for k, r in results.items() if not r.kill_gate_passed),
        "manifest_file": manifest_path.name,
        "disk_free_gib": _free_disk_gib(output_dir),
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
