"""Disk-safe 1-state-at-a-time Census 2020 P.L. 94-171 block & NLCD dasymetric overlay engine.

Strict operational guardrails:
1. Checks ``assert_disk_headroom(min_free_gib=20.0)`` before every remote download.
2. Streams and parses Census 2020 P.L. 94-171 legacy summary ZIPs and TIGER/Line 2020 block
   shapefiles strictly one state (or scoped county subset) at a time inside an ephemeral scratch
   directory and immediately unlinks all raw archives/shapefiles in ``finally:`` blocks.
3. Fetches 30-meter NLCD 2021 Land Cover windows strictly via remote MRLC WCS 1.0.0 GeoTIFF
   bounding-box requests into ``rasterio.io.MemoryFile`` (zero 20 GB local raster unpack!),
   applying Amos, McDonald & Watkins (2017) residential land-cover weights on straddling blocks
   with documented AREALAND fallback when developed pixel mass is zero.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
import io
import math
from pathlib import Path
import shutil
import tempfile
import time
from typing import Any
import zipfile

import geopandas as gpd
import httpx
from loguru import logger
import numpy as np
import pandas as pd
import rasterio
from rasterio.features import geometry_mask
import shapely
from shapely.strtree import STRtree

from companions.common import MIN_FREE_DISK_GIB, assert_disk_headroom
from eavs.download import DEFAULT_USER_AGENT
from scripts.dreams.precinct_spine.das_uncertainty import (
    DAS_HIGH_ENTROPY_THRESHOLD,
    DAS_MIXED_SMALL_AREA_VAP_THRESHOLD,
    DAS_SMALL_AREA_VAP_THRESHOLD,
    shannon_racial_entropy,
)

ALBERS_EQUAL_AREA_CRS: str = "EPSG:5070"
WGS84_CRS: str = "EPSG:4326"
WEB_MERCATOR_CRS: str = "EPSG:3857"

CENSUS_PL_BASE_URL: str = (
    "https://www2.census.gov/programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171"
)
TIGER2020_STATE_BLOCK_URL: str = (
    "https://www2.census.gov/geo/tiger/TIGER2020PL/LAYER/TABBLOCK/2020/"
    "tl_2020_{state_fips}_tabblock20.zip"
)
TIGER2020_COUNTY_BLOCK_URL: str = (
    "https://www2.census.gov/geo/tiger/TIGER2020PL/STATE/{state_fips}_{state_upper}/"
    "{county_fips}/tl_2020_{county_fips}_tabblock20.zip"
)
BAF2020_URL: str = (
    "https://www2.census.gov/geo/docs/maps-data/data/baf2020/"
    "BlockAssign_ST{state_fips}_{state_abbr}.zip"
)
MRLC_WCS_NLCD_2021_URL: str = (
    "https://www.mrlc.gov/geoserver/mrlc_display/NLCD_2021_Land_Cover_L48/wcs"
)

STATE_META: dict[str, tuple[str, str, str]] = {
    "CA": ("06", "California", "CALIFORNIA"),
    "FL": ("12", "Florida", "FLORIDA"),
    "NC": ("37", "North_Carolina", "NORTH_CAROLINA"),
    "PA": ("42", "Pennsylvania", "PENNSYLVANIA"),
    "UT": ("49", "Utah", "UTAH"),
}

# Amos, McDonald & Watkins (2017) residential land-cover weights for NLCD 2021 classes.
# Developed classes (21-24) carry dominant residential density weight; water (11) and
# wetlands (90, 95) receive 0.0; rural/agricultural/forest classes carry a small non-zero
# floor so isolated farmsteads in un-developed straddling blocks still resolve gracefully.
NLCD_RESIDENTIAL_WEIGHTS: dict[int, float] = {
    11: 0.00,  # Open Water
    12: 0.00,  # Perennial Ice/Snow
    21: 0.15,  # Developed, Open Space
    22: 0.45,  # Developed, Low Intensity
    23: 0.75,  # Developed, Medium Intensity
    24: 1.00,  # Developed, High Intensity
    31: 0.01,  # Barren Land
    41: 0.02,  # Deciduous Forest
    42: 0.02,  # Evergreen Forest
    43: 0.02,  # Mixed Forest
    52: 0.02,  # Shrub/Scrub
    71: 0.02,  # Grassland/Herbaceous
    81: 0.03,  # Pasture/Hay
    82: 0.02,  # Cultivated Crops
    90: 0.00,  # Woody Wetlands
    95: 0.00,  # Emergent Herbaceous Wetlands
}

_NLCD_WEIGHT_LUT = np.zeros(256, dtype=np.float32)
for _code, _w in NLCD_RESIDENTIAL_WEIGHTS.items():
    _NLCD_WEIGHT_LUT[_code] = float(_w)

_SLIVER_AREA_SHARE_MIN: float = 0.01
_SINGLE_OWNER_AREA_SHARE_MIN: float = 0.95


@dataclass(frozen=True)
class OverlayDiagnostics:
    """Audit counts for blind polygon-to-2020-block spatial allocation."""

    total_blocks_input: int
    total_blocks_assigned: int
    exact_containment_blocks: int
    straddling_blocks_total: int
    straddling_blocks_nlcd: int
    straddling_blocks_areal_fallback: int
    centroid_fallback_blocks: int
    unassigned_zero_vap_blocks: int
    unassigned_positive_vap_blocks: int
    unassigned_vap_total: int
    nlcd_tiles_fetched: int
    nlcd_tiles_failed: int


def _stream_download_to_path(
    url: str,
    dest: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    timeout: float = 120.0,
) -> Path:
    assert_disk_headroom(dest.parent, min_free_gib=min_free_gib)
    dest.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": DEFAULT_USER_AGENT}
    logger.info(f"Streaming download {url} -> {dest.name}")
    with httpx.Client(headers=headers, timeout=timeout, follow_redirects=True) as client:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with dest.open("wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=1 << 20):
                    fh.write(chunk)
    assert_disk_headroom(dest.parent, min_free_gib=min_free_gib)
    return dest


def fetch_census_pl94_blocks(
    state_abbr: str,
    *,
    county_fips_filter: Iterable[str] | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> pd.DataFrame:
    """Stream-and-shred Census 2020 P.L. 94-171 block VAP + HU100 + VTD directly from Census.

    Verified Segment 2 (`{st}000022020.pl`) and GeoHeader (`{st}geo2020.pl`) indices:
    - GeoHeader SUMLEV=750: LOGRECNO=[7], GEOCODE=[9], STATE=[12], COUNTY=[14], VTD=[77],
      AREALAND=[84], POP100=[90], HU100=[91], INTPTLAT=[92], INTPTLON=[93].
    - Segment 2: LOGRECNO=[4], P4_001N(VAP)=[76], P4_002N(HVAP)=[77], P4_005N(WVAP)=[80],
      P4_006N(BVAP)=[81], P4_007N(AIANVAP)=[82], P4_008N(AVAP)=[83], P4_009N(NHPIVAP)=[84],
      P4_010N(OTHVAP)=[85], P4_011N(MULTIVAP)=[86], H1_001N(HU100)=[149].
    """
    st = str(state_abbr).strip().upper()
    if st not in STATE_META:
        raise ValueError(f"Unsupported state_abbr for P.L. 94-171 fetch: {st!r}")
    _st_fips, st_slug, _st_upper = STATE_META[st]
    st_low = st.lower()
    url = f"{CENSUS_PL_BASE_URL}/{st_slug}/{st_low}2020.pl.zip"
    county_set = (
        {str(c).strip().zfill(5) for c in county_fips_filter}
        if county_fips_filter is not None
        else None
    )

    tmp_dir = Path(tempfile.mkdtemp(prefix=f"d3_pl94_{st_low}_", dir="/private/tmp"))
    try:
        zip_path = _stream_download_to_path(
            url, tmp_dir / f"{st_low}2020.pl.zip", min_free_gib=min_free_gib
        )
        geo_rows: dict[str, tuple[str, str, str, int, int, int, float, float]] = {}
        with zipfile.ZipFile(zip_path) as zf:
            geo_name = f"{st_low}geo2020.pl"
            seg2_name = f"{st_low}000022020.pl"
            with zf.open(geo_name) as gfh:
                for raw_line in io.TextIOWrapper(gfh, encoding="latin1"):
                    parts = raw_line.rstrip("\r\n").split("|")
                    if len(parts) < 94 or parts[2] != "750":
                        continue
                    county_fips = parts[12] + parts[14]
                    if county_set is not None and county_fips not in county_set:
                        continue
                    logrecno = parts[7]
                    geo_rows[logrecno] = (
                        parts[9],  # block_geoid_2020
                        county_fips,
                        parts[77].strip(),  # vtd20
                        int(parts[84] or 0),  # arealand
                        int(parts[90] or 0),  # pop100
                        int(parts[91] or 0),  # hu100
                        float(parts[92]),  # intptlat
                        float(parts[93]),  # intptlon
                    )

            records: list[tuple[Any, ...]] = []
            with zf.open(seg2_name) as sfh:
                for raw_line in io.TextIOWrapper(sfh, encoding="latin1"):
                    parts = raw_line.rstrip("\r\n").split("|")
                    if len(parts) < 150:
                        continue
                    logrecno = parts[4]
                    g = geo_rows.get(logrecno)
                    if g is None:
                        continue
                    vap = int(parts[76])
                    hvap = int(parts[77])
                    wvap = int(parts[80])
                    bvap = int(parts[81])
                    aianvap = int(parts[82])
                    avap = int(parts[83])
                    nhpivap = int(parts[84])
                    othvap = int(parts[85])
                    multivap = int(parts[86])
                    hu100 = int(parts[149])
                    records.append(
                        (
                            g[0],  # block_geoid_2020
                            g[1],  # county_fips_2020
                            g[2],  # vtd20
                            g[3],  # arealand
                            g[4],  # pop100
                            hu100,
                            g[6],  # intptlat
                            g[7],  # intptlon
                            vap,
                            hvap,
                            wvap,
                            bvap,
                            avap,
                            aianvap,
                            nhpivap,
                            othvap,
                            multivap,
                        )
                    )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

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
        f"(VAP={int(df['block_vap_2020'].sum()):,}, shredded raw ZIP)"
    )
    return df


def fetch_baf2020_vtd(
    state_abbr: str,
    *,
    county_fips_filter: Iterable[str] | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> pd.DataFrame:
    """Stream-and-shred Census 2020 Block Assignment File (VTD table) for holdout validation."""
    st = str(state_abbr).strip().upper()
    st_fips, _slug, _upper = STATE_META[st]
    url = BAF2020_URL.format(state_fips=st_fips, state_abbr=st)
    county_set = (
        {str(c).strip().zfill(5) for c in county_fips_filter}
        if county_fips_filter is not None
        else None
    )
    tmp_dir = Path(tempfile.mkdtemp(prefix=f"d3_baf_{st.lower()}_", dir="/private/tmp"))
    try:
        zip_path = _stream_download_to_path(
            url, tmp_dir / f"baf_{st}.zip", min_free_gib=min_free_gib
        )
        rows: list[tuple[str, str, str]] = []
        with zipfile.ZipFile(zip_path) as zf:
            vtd_members = [m for m in zf.namelist() if m.upper().endswith("_VTD.TXT")]
            if not vtd_members:
                raise FileNotFoundError(f"No VTD table in {url}: {zf.namelist()}")
            with zf.open(vtd_members[0]) as fh:
                reader = io.TextIOWrapper(fh, encoding="utf-8", errors="replace")
                next(reader, None)  # skip header BLOCKID|COUNTYFP|DISTRICT
                for line in reader:
                    parts = line.rstrip("\r\n").split("|")
                    if len(parts) < 3:
                        continue
                    geoid = parts[0].strip()
                    cfips = geoid[:5]
                    if county_set is not None and cfips not in county_set:
                        continue
                    rows.append((geoid, cfips, parts[2].strip()))
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return pd.DataFrame(rows, columns=["block_geoid_2020", "county_fips_2020", "vtd_district"])


def fetch_tiger2020_blocks_gdf(
    state_abbr: str,
    *,
    county_fips_list: Sequence[str] | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> gpd.GeoDataFrame:
    """Stream-and-shred TIGER 2020 block polygons (county-level when scoped, else statewide)."""
    st = str(state_abbr).strip().upper()
    st_fips, _slug, st_upper = STATE_META[st]
    tmp_dir = Path(tempfile.mkdtemp(prefix=f"d3_tiger_{st.lower()}_", dir="/private/tmp"))
    frames: list[gpd.GeoDataFrame] = []
    try:
        if county_fips_list:
            urls = [
                (
                    f"tl_2020_{c}_tabblock20.zip",
                    TIGER2020_COUNTY_BLOCK_URL.format(
                        state_fips=st_fips, state_upper=st_upper, county_fips=c
                    ),
                )
                for c in county_fips_list
            ]
        else:
            urls = [
                (
                    f"tl_2020_{st_fips}_tabblock20.zip",
                    TIGER2020_STATE_BLOCK_URL.format(state_fips=st_fips),
                )
            ]

        for fname, url in urls:
            zip_path = _stream_download_to_path(url, tmp_dir / fname, min_free_gib=min_free_gib)
            sub_dir = tmp_dir / fname.replace(".zip", "")
            with zipfile.ZipFile(zip_path) as zf:
                zf.extractall(sub_dir)
            zip_path.unlink(missing_ok=True)
            shps = sorted(sub_dir.rglob("*.shp"))
            if not shps:
                raise FileNotFoundError(f"No .shp found in {fname}")
            gdf = gpd.read_file(
                shps[0],
                columns=["GEOID20", "COUNTYFP20", "STATEFP20", "ALAND20"],
                engine="pyogrio",
            )
            gdf = gdf.rename(columns={"GEOID20": "block_geoid_2020", "ALAND20": "aland20"})
            gdf["county_fips_2020"] = gdf["STATEFP20"].astype(str).str.zfill(2) + gdf[
                "COUNTYFP20"
            ].astype(str).str.zfill(3)
            frames.append(gdf[["block_geoid_2020", "county_fips_2020", "aland20", "geometry"]])
            shutil.rmtree(sub_dir, ignore_errors=True)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    combined = gpd.GeoDataFrame(
        pd.concat(frames, ignore_index=True), geometry="geometry", crs=frames[0].crs
    )
    logger.info(
        f"Loaded {len(combined):,} TIGER 2020 block polygons for {st} "
        "(all raw TIGER shapefiles shredded)"
    )
    return combined


def fetch_shapefile_zip_gdf(
    url: str,
    *,
    columns: Sequence[str] | None = None,
    label: str = "shapefile",
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> gpd.GeoDataFrame:
    """Stream-and-shred any remote zipped shapefile into memory and unlink raw files."""
    tmp_dir = Path(tempfile.mkdtemp(prefix=f"d3_shp_{label}_", dir="/private/tmp"))
    try:
        zip_path = _stream_download_to_path(
            url, tmp_dir / f"{label}.zip", min_free_gib=min_free_gib
        )
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(tmp_dir / "unzipped")
        zip_path.unlink(missing_ok=True)
        shps = sorted((tmp_dir / "unzipped").rglob("*.shp"))
        if not shps:
            raise FileNotFoundError(f"No .shp found inside {url}")
        kwargs: dict[str, Any] = {"engine": "pyogrio"}
        if columns is not None:
            kwargs["columns"] = list(columns)
        gdf = gpd.read_file(shps[0], **kwargs)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    logger.info(f"Loaded {len(gdf):,} polygons from {label} (raw shapefile shredded)")
    return gdf


def score_nlcd_raster_window(
    geom: shapely.Geometry,
    sub_w: np.ndarray,
    sub_transform: rasterio.Affine,
    pixel_area_m2: float,
) -> float:
    """Score one EPSG:3857 sub-polygon in uniform weighted square meters (`weight * m^2`).

    Both the small-window fallback (<= 4 pixels or unmasked sliver) and the rasterized mask
    branch emit values in identical EPSG:3857 square-meter units so sibling pieces of a split
    Census block never suffer a pixel-count vs. square-meter scale mismatch.
    """
    if geom is None or geom.is_empty or sub_w.size == 0:
        return 0.0
    geom_area = max(float(geom.area), 0.0)
    if sub_w.size <= 4:
        return float(sub_w.mean()) * geom_area
    inside = ~geometry_mask(
        [geom],
        out_shape=sub_w.shape,
        transform=sub_transform,
        all_touched=True,
    )
    if not inside.any():
        return float(sub_w.mean()) * geom_area
    return float(sub_w[inside].sum()) * float(pixel_area_m2)


def _score_subgeoms_with_nlcd_wcs(
    sub_geoms_albers: Sequence[shapely.Geometry],
    *,
    tile_size_m: float = 24_000.0,
    max_tiles: int = 48,
    timeout: float = 20.0,
) -> tuple[np.ndarray, int, int]:
    """Compute NLCD 2021 residential land-cover mass for straddling block sub-polygons via WCS.

    Returns ``(weights_array, tiles_fetched, tiles_failed)`` where ``weights_array[i]`` is
    the summed Amos et al. (2017) residential land-cover weight over 30m NLCD pixels intersecting
    ``sub_geoms_albers[i]`` (``NaN`` if its tile was skipped/unavailable so callers fall back
    cleanly to ``AREALAND``).
    """
    n = len(sub_geoms_albers)
    weights = np.full(n, np.nan, dtype=np.float64)
    if n == 0:
        return weights, 0, 0

    gs_3857 = gpd.GeoSeries(list(sub_geoms_albers), crs=ALBERS_EQUAL_AREA_CRS).to_crs(
        WEB_MERCATOR_CRS
    )
    geoms_3857 = gs_3857.to_numpy()
    bounds = gs_3857.bounds.to_numpy(dtype=np.float64)  # minx, miny, maxx, maxy
    cx = 0.5 * (bounds[:, 0] + bounds[:, 2])
    cy = 0.5 * (bounds[:, 1] + bounds[:, 3])

    tx_idx = np.floor(cx / tile_size_m).astype(np.int64)
    ty_idx = np.floor(cy / tile_size_m).astype(np.int64)

    tile_groups: dict[tuple[int, int], list[int]] = {}
    for idx, (gx, gy) in enumerate(zip(tx_idx.tolist(), ty_idx.tolist(), strict=True)):
        tile_groups.setdefault((gx, gy), []).append(idx)

    # Prioritize densest straddling-block tiles up to `max_tiles` to keep runtime bounded.
    ordered_tiles = sorted(tile_groups.items(), key=lambda kv: -len(kv[1]))[:max_tiles]
    tiles_fetched = 0
    tiles_failed = 0
    consecutive_failures = 0
    headers = {"User-Agent": DEFAULT_USER_AGENT}

    with httpx.Client(headers=headers, timeout=timeout, follow_redirects=True) as client:
        for _tile_key, indices in ordered_tiles:
            if consecutive_failures >= 3:
                logger.warning(
                    "NLCD WCS circuit breaker tripped after 3 consecutive upstream failures; "
                    "falling back to AREALAND for remaining straddling blocks."
                )
                break
            tb = bounds[indices]
            pad = 120.0  # 4 NLCD 30m pixels padding
            minx = float(np.min(tb[:, 0]) - pad)
            miny = float(np.min(tb[:, 1]) - pad)
            maxx = float(np.max(tb[:, 2]) + pad)
            maxy = float(np.max(tb[:, 3]) + pad)
            width = max(4, min(1024, int(math.ceil((maxx - minx) / 30.0))))
            height = max(4, min(1024, int(math.ceil((maxy - miny) / 30.0))))
            wcs_url = (
                f"{MRLC_WCS_NLCD_2021_URL}"
                "?service=WCS&version=1.0.0&request=GetCoverage"
                "&coverage=mrlc_display:NLCD_2021_Land_Cover_L48"
                f"&bbox={minx:.1f},{miny:.1f},{maxx:.1f},{maxy:.1f}"
                f"&crs=EPSG:3857&response_crs=EPSG:3857"
                f"&width={width}&height={height}&format=GeoTIFF"
            )
            try:
                resp: httpx.Response | None = None
                for attempt in range(3):
                    resp = client.get(wcs_url)
                    if resp.status_code == 200 and resp.content[:2] in (b"II", b"MM"):
                        break
                    if attempt < 2 and resp.status_code in {429, 500, 502, 503, 504}:
                        time.sleep(0.8 * (attempt + 1))
                if (
                    resp is None
                    or resp.status_code != 200
                    or resp.content[:2] not in (b"II", b"MM")
                ):
                    code = resp.status_code if resp is not None else -1
                    logger.warning(
                        f"NLCD WCS tile returned non-TIFF status={code}; retrying/fallback."
                    )
                    tiles_failed += 1
                    consecutive_failures += 1
                    continue
                consecutive_failures = 0
                with rasterio.io.MemoryFile(resp.content) as mem:
                    with mem.open() as ds:
                        arr = ds.read(1)
                        lut_arr = _NLCD_WEIGHT_LUT[arr]
                        transform = ds.transform
                        pixel_area_m2 = abs(float(transform.a * transform.e))
                        inv_t = ~transform
                        h_img, w_img = arr.shape
                        for idx in indices:
                            geom = geoms_3857[idx]
                            if geom is None or geom.is_empty:
                                weights[idx] = 0.0
                                continue
                            g_minx, g_miny, g_maxx, g_maxy = bounds[idx]
                            c0_f, r1_f = inv_t * (g_minx, g_miny)
                            c1_f, r0_f = inv_t * (g_maxx, g_maxy)
                            c0 = max(0, int(math.floor(min(c0_f, c1_f))))
                            c1 = min(w_img, int(math.ceil(max(c0_f, c1_f))) + 1)
                            r0 = max(0, int(math.floor(min(r0_f, r1_f))))
                            r1 = min(h_img, int(math.ceil(max(r0_f, r1_f))) + 1)
                            if c1 <= c0 or r1 <= r0:
                                weights[idx] = 0.0
                                continue
                            sub_w = lut_arr[r0:r1, c0:c1]
                            sub_transform = transform @ rasterio.Affine.translation(c0, r0)
                            weights[idx] = score_nlcd_raster_window(
                                geom, sub_w, sub_transform, pixel_area_m2
                            )
                tiles_fetched += 1
            except Exception as exc:
                logger.warning(f"NLCD WCS tile fetch failed ({exc}); falling back to AREALAND.")
                tiles_failed += 1
                consecutive_failures += 1

    return weights, tiles_fetched, tiles_failed


def _safe_batch_intersection(
    geoms_a: np.ndarray,
    geoms_b: np.ndarray,
    *,
    grid_size: float = 0.01,
    chunk_size: int = 25_000,
) -> np.ndarray:
    """Vectorized chunked intersection with per-pair GEOS repair fallback on dirty polygons."""
    n = len(geoms_a)
    out = np.empty(n, dtype=object)
    repaired_pairs = 0
    for start in range(0, n, chunk_size):
        end = min(n, start + chunk_size)
        a_chunk = geoms_a[start:end]
        b_chunk = geoms_b[start:end]
        try:
            out[start:end] = shapely.intersection(a_chunk, b_chunk, grid_size=grid_size)
        except shapely.errors.GEOSException:
            for offset in range(end - start):
                ga = a_chunk[offset]
                gb = b_chunk[offset]
                res = None
                for gs in (grid_size, 0.1, 1.0, None):
                    try:
                        ca = shapely.buffer(shapely.make_valid(ga), 0.0)
                        cb = shapely.buffer(shapely.make_valid(gb), 0.0)
                        res = (
                            shapely.intersection(ca, cb)
                            if gs is None
                            else shapely.intersection(ca, cb, grid_size=gs)
                        )
                        break
                    except shapely.errors.GEOSException:
                        continue
                if res is None:
                    repaired_pairs += 1
                    res = shapely.Polygon()
                out[start + offset] = res
    if repaired_pairs:
        logger.warning(f"Skipped {repaired_pairs} unrecoverable GEOS polygon intersection pair(s).")
    return out


def overlay_precincts_to_blocks_2020(
    precincts_gdf: gpd.GeoDataFrame,
    blocks_gdf: gpd.GeoDataFrame,
    pl94_df: pd.DataFrame,
    *,
    election_year: int,
    state_abbr: str,
    precinct_key_col: str = "precinct_id_canonical",
    county_fips_col: str = "county_fips_2022",
    use_nlcd_wcs: bool = True,
    max_nlcd_tiles: int = 48,
) -> tuple[pd.DataFrame, OverlayDiagnostics]:
    """Blind spatial overlay of precinct polygons onto 2020 Census blocks with NLCD splits.

    Inputs:
    - ``precincts_gdf``: unique geographic precinct polygons keyed by ``precinct_key_col`` +
      ``county_fips_col``.
    - ``blocks_gdf``: TIGER 2020 block geometries with ``block_geoid_2020`` and
      ``county_fips_2020``.
    - ``pl94_df``: Census 2020 P.L. 94-171 block counts from :func:`fetch_census_pl94_blocks`.

    Returns ``(weights_df, diagnostics)`` ready for :func:`write_precinct_block_weights_2020`.
    """
    st = str(state_abbr).strip().upper()
    prec = precincts_gdf[[precinct_key_col, county_fips_col, "geometry"]].copy()
    prec = prec[prec.geometry.notna() & (~prec.geometry.is_empty)].reset_index(drop=True)
    if prec.crs is None:
        prec = prec.set_crs(WGS84_CRS)
    prec = prec.to_crs(ALBERS_EQUAL_AREA_CRS)
    prec["geometry"] = shapely.buffer(shapely.make_valid(prec.geometry.to_numpy()), 0.0)

    blk = blocks_gdf[["block_geoid_2020", "county_fips_2020", "geometry"]].merge(
        pl94_df[
            [
                "block_geoid_2020",
                "block_vap_2020",
                "block_hvap_2020",
                "block_wvap_2020",
                "block_bvap_2020",
                "block_avap_2020",
                "block_hu_2020",
            ]
        ],
        on="block_geoid_2020",
        how="inner",
    )
    if blk.crs is None:
        blk = blk.set_crs(WGS84_CRS)
    blk = blk.to_crs(ALBERS_EQUAL_AREA_CRS).reset_index(drop=True)
    blk_geoms = shapely.buffer(shapely.make_valid(blk.geometry.to_numpy()), 0.0)
    prec_geoms = prec.geometry.to_numpy()
    prec_keys = prec[precinct_key_col].astype(str).to_numpy()
    prec_counties = prec[county_fips_col].astype(str).to_numpy()
    blk_geoids = blk["block_geoid_2020"].astype(str).to_numpy()
    blk_counties = blk["county_fips_2020"].astype(str).to_numpy()
    blk_vaps = blk["block_vap_2020"].to_numpy(dtype=np.int64)
    blk_areas = shapely.area(blk_geoms)

    shapely.prepare(prec_geoms)
    tree = STRtree(prec_geoms)

    # Fast-path 1A: blocks strictly covered_by a single precinct polygon in the same county.
    b_idx_cov, p_idx_cov = tree.query(blk_geoms, predicate="covered_by")
    same_cnty_cov = blk_counties[b_idx_cov] == prec_counties[p_idx_cov]
    b_idx_cov = b_idx_cov[same_cnty_cov]
    p_idx_cov = p_idx_cov[same_cnty_cov]

    cov_counts = np.bincount(b_idx_cov, minlength=len(blk))
    unique_cov_mask = cov_counts[b_idx_cov] == 1
    b_exact = b_idx_cov[unique_cov_mask]
    p_exact = p_idx_cov[unique_cov_mask]

    assigned_blocks = np.zeros(len(blk), dtype=bool)
    assigned_blocks[b_exact] = True

    out_b_idx: list[int] = b_exact.tolist()
    out_p_idx: list[int] = p_exact.tolist()
    out_weights: list[float] = [1.0] * len(b_exact)
    out_straddle: list[bool] = [False] * len(b_exact)
    out_method: list[str] = ["exact_containment"] * len(b_exact)
    exact_count = int(len(b_exact))

    # Stage 2: intersect remaining blocks, skipping shapely.intersection for single-owner
    # blocks and dropping zero-area boundary-touching pairs first (major speedup on large states).
    rem_block_indices = np.flatnonzero(~assigned_blocks)
    straddle_records: list[tuple[int, int, float, shapely.Geometry]] = []
    straddle_block_set: set[int] = set()
    logger.info(
        f"Overlay {st} Stage 1A covered_by={exact_count:,}/{len(blk):,}; "
        f"evaluating {len(rem_block_indices):,} remaining blocks"
    )

    if len(rem_block_indices) > 0:
        rem_geoms = blk_geoms[rem_block_indices]
        r_loc_idx, p_cand_idx = tree.query(rem_geoms, predicate="intersects")
        b_cand_idx = rem_block_indices[r_loc_idx]
        same_cnty = blk_counties[b_cand_idx] == prec_counties[p_cand_idx]
        b_cand_idx = b_cand_idx[same_cnty]
        p_cand_idx = p_cand_idx[same_cnty]

        # Fast-path 1B: drop pure zero-area boundary-touching pairs BEFORE single-candidate
        # assignment so a block that merely touches a neighbor precinct edge never gets weight 1.0.
        if len(b_cand_idx) > 0:
            not_touch = ~shapely.touches(blk_geoms[b_cand_idx], prec_geoms[p_cand_idx])
            b_cand_idx = b_cand_idx[not_touch]
            p_cand_idx = p_cand_idx[not_touch]
            if len(b_cand_idx) > 0:
                nt_counts = np.bincount(b_cand_idx, minlength=len(blk))
                nt_single = nt_counts[b_cand_idx] == 1
                if nt_single.any():
                    b_s2 = b_cand_idx[nt_single]
                    p_s2 = p_cand_idx[nt_single]
                    out_b_idx.extend(b_s2.tolist())
                    out_p_idx.extend(p_s2.tolist())
                    out_weights.extend([1.0] * len(b_s2))
                    out_straddle.extend([False] * len(b_s2))
                    out_method.extend(["exact_containment"] * len(b_s2))
                    assigned_blocks[b_s2] = True
                    exact_count += int(len(b_s2))
                    b_cand_idx = b_cand_idx[~nt_single]
                    p_cand_idx = p_cand_idx[~nt_single]

        logger.info(
            f"Overlay {st} Stage 2 true multi-precinct pairs={len(b_cand_idx):,} "
            f"(exact_so_far={exact_count:,})"
        )

        if len(b_cand_idx) > 0:
            # Clip giant high-vertex precincts (>500 coords) to the block's bbox before exact
            # intersection so coastal/mountain rural precincts compute in microseconds.
            prec_ncoords = shapely.get_num_coordinates(prec_geoms)
            target_precs = prec_geoms[p_cand_idx].copy()
            heavy_mask = prec_ncoords[p_cand_idx] > 500
            if heavy_mask.any():
                heavy_pos = np.flatnonzero(heavy_mask)
                b_bounds = shapely.bounds(blk_geoms[b_cand_idx[heavy_pos]])
                for pos, pi, (x0, y0, x1, y1) in zip(
                    heavy_pos.tolist(),
                    p_cand_idx[heavy_pos].tolist(),
                    b_bounds.tolist(),
                    strict=True,
                ):
                    try:
                        clipped = shapely.clip_by_rect(
                            prec_geoms[pi], x0 - 1.0, y0 - 1.0, x1 + 1.0, y1 + 1.0
                        )
                        target_precs[pos] = shapely.buffer(shapely.make_valid(clipped), 0.0)
                    except Exception:
                        pass
            inter_geoms = _safe_batch_intersection(
                blk_geoms[b_cand_idx], target_precs, grid_size=0.01
            )
            inter_areas = shapely.area(inter_geoms)

            # Group candidate intersections by block index
            order = np.argsort(b_cand_idx, kind="mergesort")
            b_sorted = b_cand_idx[order]
            p_sorted = p_cand_idx[order]
            a_sorted = inter_areas[order]
            g_sorted = inter_geoms[order]
            splits = np.flatnonzero(np.diff(b_sorted)) + 1
            starts = np.concatenate(([0], splits))
            ends = np.concatenate((splits, [len(b_sorted)]))

            for s, e in zip(starts.tolist(), ends.tolist(), strict=True):
                bi = int(b_sorted[s])
                ba = float(blk_areas[bi])
                if ba <= 0.0:
                    continue
                sub_areas = a_sorted[s:e]
                tot_inter = float(sub_areas.sum())
                if tot_inter <= 0.0:
                    continue
                shares = sub_areas / tot_inter
                keep = shares >= _SLIVER_AREA_SHARE_MIN
                if not keep.any():
                    best = int(np.argmax(sub_areas))
                    out_b_idx.append(bi)
                    out_p_idx.append(int(p_sorted[s + best]))
                    out_weights.append(1.0)
                    out_straddle.append(False)
                    out_method.append("exact_containment")
                    assigned_blocks[bi] = True
                    exact_count += 1
                    continue

                kept_offsets = np.flatnonzero(keep)
                if (
                    len(kept_offsets) == 1
                    or float(shares[kept_offsets].max()) >= _SINGLE_OWNER_AREA_SHARE_MIN
                ):
                    best = int(kept_offsets[int(np.argmax(sub_areas[kept_offsets]))])
                    out_b_idx.append(bi)
                    out_p_idx.append(int(p_sorted[s + best]))
                    out_weights.append(1.0)
                    out_straddle.append(False)
                    out_method.append("exact_containment")
                    assigned_blocks[bi] = True
                    exact_count += 1
                else:
                    straddle_block_set.add(bi)
                    assigned_blocks[bi] = True
                    for off in kept_offsets.tolist():
                        straddle_records.append(
                            (bi, int(p_sorted[s + off]), float(sub_areas[off]), g_sorted[s + off])
                        )

    # Stage 3: NLCD 2021 dasymetric weighting for straddling blocks with VAP > 0
    nlcd_tiles_fetched = 0
    nlcd_tiles_failed = 0
    straddle_nlcd_blocks = 0
    straddle_areal_blocks = 0

    if straddle_records:
        pop_mask = np.array([blk_vaps[r[0]] > 0 for r in straddle_records], dtype=bool)
        nlcd_scores = np.full(len(straddle_records), np.nan, dtype=np.float64)
        if use_nlcd_wcs and pop_mask.any():
            pop_idx = np.flatnonzero(pop_mask)
            pop_geoms = [straddle_records[i][3] for i in pop_idx.tolist()]
            pop_scores, nlcd_tiles_fetched, nlcd_tiles_failed = _score_subgeoms_with_nlcd_wcs(
                pop_geoms, max_tiles=max_nlcd_tiles
            )
            nlcd_scores[pop_idx] = pop_scores

        # Group straddle_records by block index and normalize weights cleanly to sum to 1.0
        by_blk: dict[int, list[int]] = {}
        for rec_i, rec in enumerate(straddle_records):
            by_blk.setdefault(rec[0], []).append(rec_i)

        for bi, rec_indices in by_blk.items():
            sub_nlcd = nlcd_scores[rec_indices]
            sub_areas = np.array([straddle_records[i][2] for i in rec_indices], dtype=np.float64)
            use_nlcd_here = bool(np.all(np.isfinite(sub_nlcd))) and float(np.sum(sub_nlcd)) > 0.0
            if use_nlcd_here:
                raw_w = sub_nlcd
                method = "nlcd_dasymetric"
                straddle_nlcd_blocks += 1
            else:
                raw_w = sub_areas
                method = "areal_subsplit"
                straddle_areal_blocks += 1

            w_sum = float(raw_w.sum())
            norm_w = (
                raw_w / w_sum if w_sum > 0.0 else np.full(len(rec_indices), 1.0 / len(rec_indices))
            )
            for idx_pos, rec_i in enumerate(rec_indices):
                out_b_idx.append(bi)
                out_p_idx.append(straddle_records[rec_i][1])
                out_weights.append(float(norm_w[idx_pos]))
                out_straddle.append(True)
                out_method.append(method)

    # Stage 4: nearest same-county precinct centroid fallback (<= 500m) for slight boundary gaps
    centroid_fallback_count = 0
    still_unassigned = np.flatnonzero((~assigned_blocks) & (blk_vaps > 0))
    if len(still_unassigned) > 0:
        pts = shapely.point_on_surface(blk_geoms[still_unassigned])
        for bi, pt in zip(still_unassigned.tolist(), pts.tolist(), strict=True):
            nearest_pi = int(tree.nearest(pt))
            if (
                prec_counties[nearest_pi] == blk_counties[bi]
                and float(shapely.distance(pt, prec_geoms[nearest_pi])) <= 500.0
            ):
                out_b_idx.append(bi)
                out_p_idx.append(nearest_pi)
                out_weights.append(1.0)
                out_straddle.append(False)
                out_method.append("centroid_fallback")
                assigned_blocks[bi] = True
                centroid_fallback_count += 1

    unassigned_mask = ~assigned_blocks
    unassigned_pos = unassigned_mask & (blk_vaps > 0)
    unassigned_zero = unassigned_mask & (blk_vaps == 0)

    b_arr = np.array(out_b_idx, dtype=np.int64)
    p_arr = np.array(out_p_idx, dtype=np.int64)
    w_arr = np.array(out_weights, dtype=np.float64)

    eff_vap = blk_vaps[b_arr].astype(np.float64) * w_arr
    wt_df = pd.DataFrame(
        {
            "election_year": int(election_year),
            "State_Abbr": st,
            "county_fips_2020": blk_counties[b_arr],
            "county_fips_2022": prec_counties[p_arr],
            "precinct_id_canonical": prec_keys[p_arr],
            "block_geoid_2020": blk_geoids[b_arr],
            "block_to_precinct_weight": w_arr,
            "is_straddling_block": out_straddle,
            "allocation_method": out_method,
            "block_vap_2020": blk_vaps[b_arr],
            "block_hvap_2020": blk["block_hvap_2020"].to_numpy(dtype=np.int64)[b_arr],
            "block_bvap_2020": blk["block_bvap_2020"].to_numpy(dtype=np.int64)[b_arr],
            "block_wvap_2020": blk["block_wvap_2020"].to_numpy(dtype=np.int64)[b_arr],
            "block_avap_2020": blk["block_avap_2020"].to_numpy(dtype=np.int64)[b_arr],
            "block_hu_2020": blk["block_hu_2020"].to_numpy(dtype=np.int64)[b_arr],
            "_eff_vap": eff_vap,
        }
    )

    prec_vap_totals = wt_df.groupby("precinct_id_canonical")["_eff_vap"].transform("sum")
    wt_df["precinct_vap_2020_total"] = prec_vap_totals.astype(np.float64)
    wt_df["precinct_to_block_vap_weight"] = np.where(
        wt_df["precinct_vap_2020_total"] > 0.0,
        wt_df["_eff_vap"] / wt_df["precinct_vap_2020_total"],
        0.0,
    )

    # Propagate exact precinct-level DAS risk semantics (VAP < 250 OR VAP < 500 with
    # Shannon racial entropy >= 1.0) so crosswalk and block-weights tables agree 100%.
    prec_agg = (
        pd.DataFrame(
            {
                "precinct_id_canonical": wt_df["precinct_id_canonical"],
                "vap": wt_df["_eff_vap"],
                "hvap": wt_df["block_hvap_2020"].to_numpy(dtype=np.float64) * w_arr,
                "bvap": wt_df["block_bvap_2020"].to_numpy(dtype=np.float64) * w_arr,
                "wvap": wt_df["block_wvap_2020"].to_numpy(dtype=np.float64) * w_arr,
                "avap": wt_df["block_avap_2020"].to_numpy(dtype=np.float64) * w_arr,
            }
        )
        .groupby("precinct_id_canonical", as_index=False)
        .sum()
    )
    risk_by_prec: dict[str, bool] = {}
    for pk, pv, hv, bv, wv, av in zip(
        prec_agg["precinct_id_canonical"].tolist(),
        prec_agg["vap"].tolist(),
        prec_agg["hvap"].tolist(),
        prec_agg["bvap"].tolist(),
        prec_agg["wvap"].tolist(),
        prec_agg["avap"].tolist(),
        strict=True,
    ):
        if pv <= 0.0:
            risk_by_prec[str(pk)] = True
        else:
            ent = shannon_racial_entropy(hv / pv, bv / pv, wv / pv, av / pv)
            risk_by_prec[str(pk)] = bool(
                (pv < DAS_SMALL_AREA_VAP_THRESHOLD)
                or (pv < DAS_MIXED_SMALL_AREA_VAP_THRESHOLD and ent >= DAS_HIGH_ENTROPY_THRESHOLD)
            )
    wt_df["das_small_area_risk_flag"] = (
        wt_df["precinct_id_canonical"].map(risk_by_prec).fillna(True).astype(bool)
    )
    wt_df["race_taxonomy_vintage"] = "omb_1997"
    wt_df["race_alone_or_in_comb_json"] = None
    wt_df["weight_basis"] = np.select(
        [
            wt_df["allocation_method"] == "nlcd_dasymetric",
            wt_df["allocation_method"] == "areal_subsplit",
            wt_df["allocation_method"] == "centroid_fallback",
        ],
        [
            "block_vap_2020_nlcd_dasymetric",
            "block_vap_2020_areal_subsplit",
            "block_vap_2020_centroid_fallback",
        ],
        default="block_vap_2020_exact_contain",
    )
    wt_df = wt_df.drop(columns=["_eff_vap"])

    diag = OverlayDiagnostics(
        total_blocks_input=int(len(blk)),
        total_blocks_assigned=int(assigned_blocks.sum()),
        exact_containment_blocks=exact_count,
        straddling_blocks_total=int(len(straddle_block_set)),
        straddling_blocks_nlcd=straddle_nlcd_blocks,
        straddling_blocks_areal_fallback=straddle_areal_blocks,
        centroid_fallback_blocks=centroid_fallback_count,
        unassigned_zero_vap_blocks=int(unassigned_zero.sum()),
        unassigned_positive_vap_blocks=int(unassigned_pos.sum()),
        unassigned_vap_total=int(blk_vaps[unassigned_pos].sum()),
        nlcd_tiles_fetched=nlcd_tiles_fetched,
        nlcd_tiles_failed=nlcd_tiles_failed,
    )
    logger.info(
        f"Overlay {st}: assigned {diag.total_blocks_assigned:,}/{diag.total_blocks_input:,} blocks "
        f"(exact={diag.exact_containment_blocks:,}, nlcd_straddle={diag.straddling_blocks_nlcd:,}, "
        f"areal_straddle={diag.straddling_blocks_areal_fallback:,}, "
        f"unassigned_vap={diag.unassigned_vap_total:,})"
    )
    return wt_df, diag


def aggregate_precinct_demographics_from_weights(weights_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate block-level VAP weights to precinct-level OMB 1997 demographic shares."""
    w = weights_df["block_to_precinct_weight"].to_numpy(dtype=np.float64)
    methods = weights_df["allocation_method"].astype(str)
    tmp = pd.DataFrame(
        {
            "precinct_id_canonical": weights_df["precinct_id_canonical"].astype(str),
            "vap": weights_df["block_vap_2020"].to_numpy(dtype=np.float64) * w,
            "hvap": weights_df["block_hvap_2020"].to_numpy(dtype=np.float64) * w,
            "bvap": weights_df["block_bvap_2020"].to_numpy(dtype=np.float64) * w,
            "wvap": weights_df["block_wvap_2020"].to_numpy(dtype=np.float64) * w,
            "avap": weights_df["block_avap_2020"].to_numpy(dtype=np.float64) * w,
            "has_nlcd": (methods == "nlcd_dasymetric").to_numpy(dtype=bool),
            "has_areal": (methods == "areal_subsplit").to_numpy(dtype=bool),
            "has_centroid": (methods == "centroid_fallback").to_numpy(dtype=bool),
            "n_blocks_2020": 1,
        }
    )
    agg = tmp.groupby("precinct_id_canonical", as_index=False).agg(
        vap_2020_est=("vap", "sum"),
        hvap_est=("hvap", "sum"),
        bvap_est=("bvap", "sum"),
        wvap_est=("wvap", "sum"),
        avap_est=("avap", "sum"),
        n_blocks_2020=("n_blocks_2020", "sum"),
        any_nlcd=("has_nlcd", "any"),
        any_areal=("has_areal", "any"),
        any_centroid=("has_centroid", "any"),
    )
    denom = agg["vap_2020_est"].replace(0.0, np.nan)
    agg["hvap_share_2020"] = (agg["hvap_est"] / denom).fillna(0.0)
    agg["bvap_share_2020"] = (agg["bvap_est"] / denom).fillna(0.0)
    agg["wvap_share_2020"] = (agg["wvap_est"] / denom).fillna(0.0)
    agg["avap_share_2020"] = (agg["avap_est"] / denom).fillna(0.0)
    agg["weight_basis"] = np.select(
        [agg["any_nlcd"], agg["any_areal"], agg["any_centroid"]],
        [
            "block_vap_2020_nlcd_dasymetric",
            "block_vap_2020_areal_subsplit",
            "block_vap_2020_centroid_fallback",
        ],
        default="block_vap_2020_exact_contain",
    )
    return agg
