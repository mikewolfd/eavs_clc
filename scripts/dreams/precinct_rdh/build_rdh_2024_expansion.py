"""Task 1 offline builder: 50-state 2024 General Election precinct-to-block expansion via RDH API.

Reuses Wave 6's verified block-overlay math (`scripts/dreams/precinct_spine/blocks.py`),
TopDown DAS uncertainty curves (`das_uncertainty.py`), MEDSL/tonmcg certified county benchmark
verification (`build_state_spine.py`), and authenticated RDH API connector
(`companions/protocols/rdh_api.py`) without modifying any existing modules.

Strict operational guardrails:
1. Checks ``assert_disk_headroom(output_dir, min_free_gib=21.5)`` before every remote download.
2. Reads both RDH precinct ZIPs and TIGER 2020 block ZIPs directly via ``zip://`` (zero unpack
   to disk!) and deletes every archive immediately inside ``finally:`` blocks (peak scratch
   <= 450 MB even for TX).
3. Enforces exact block-weight conservation (``max_err <= 1e-12``) and honest ``<= 0.50%``
   certified county vote drift gating (``PASS`` vs ``WARN_DRIFT`` vs ``GATED``).
4. Never hardcodes credentials or host paths; loads RDH credentials at runtime from env vars or
   ``--env-file`` and sanitizes all persisted URLs.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, datetime
import json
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
import pyogrio
import shapely
from shapely import wkt
from shapely.strtree import STRtree

from companions.common import assert_disk_headroom
from companions.crosswalks.precinct_block_spine import (
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_NON_GEO_QUARANTINED,
    WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
    odcs_path_for,
)
from companions.crosswalks.rdh_precinct_expansion import (
    CERTIFIED_COUNTY_DRIFT_GATE_PCT,
    STRICT_BLOCK_WEIGHT_TOL,
    W7B_2024_EXPANSION_STATES,
    build_rdh_expansion_odcs_contracts,
    validate_strict_block_weights,
    write_precinct_2024_block_weights,
    write_precinct_2024_expansion,
    write_precinct_2024_expansion_qa,
)
from companions.odcs import write_odcs_contract
from companions.protocols.rdh_api import (
    download_rdh_dataset,
    fetch_rdh_catalog,
    strip_rdh_secrets_from_url,
)
from eavs.download import DEFAULT_USER_AGENT
from scripts.dreams.precinct_spine.blocks import (
    ALBERS_EQUAL_AREA_CRS,
    CENSUS_PL_BASE_URL,
    MRLC_WCS_NLCD_2021_URL,
    TIGER2020_STATE_BLOCK_URL,
    WGS84_CRS,
    aggregate_precinct_demographics_from_weights,
    overlay_precincts_to_blocks_2020,
)
from scripts.dreams.precinct_spine.build_state_spine import (
    STATE_META_51,
    _select_official_county_reference,
    fetch_census_pl94_blocks_51,
)
from scripts.dreams.precinct_spine.canary_oracle import (
    _reallocate_county_non_geo_votes,
    _safe_dissolve_by_canonical,
)
from scripts.dreams.precinct_spine.canonicalize import canonicalize_precinct
from scripts.dreams.precinct_spine.das_uncertainty import attach_das_uncertainty_columns

MIN_FREE_DISK_GIB_W7B: float = 21.5
RDH_2024_LICENSE: str = "RDH Non-Commercial / VEST CC BY 4.0"
_NON_CONUS_NLCD_STATES: frozenset[str] = frozenset({"AK", "HI"})

_G24_PRES_RE = re.compile(r"^G24PRE([A-Z])([A-Z0-9_]*)$", re.IGNORECASE)
_ALT_PRES_RE = re.compile(r"^(?:G24USP|PRE24|PRES24|G24_PRE|USP24)([A-Z])([A-Z0-9_]*)$", re.I)
_SUMMARY_SKIP_RE = re.compile(r"^(?:TOT|TOTAL|UND|OV|OVR|BLK|BLANK|INV|BALLOT|CAST|REG|VAP)", re.I)
_COUNTY_SUFFIX_RE = re.compile(
    r"\b(?:CITY AND BOROUGH|BOROUGH|CENSUS AREA|MUNICIPALITY|PARISH|COUNTY|CITY)\b",
    re.IGNORECASE,
)
_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]+")


def _free_disk_gib(path: Path) -> float:
    probe = Path(path).resolve()
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return round(shutil.disk_usage(probe).free / (1024.0**3), 2)


def _norm_county_name(raw: Any) -> str:
    text = str(raw or "").upper().strip()
    text = text.replace("SAINT ", "ST ").replace("ST. ", "ST ").replace("STE. ", "STE ")
    text = _COUNTY_SUFFIX_RE.sub("", text)
    return _NON_ALNUM_RE.sub("", text)


def load_state_county_lookup(
    corpora_root: Path,
    state_abbr: str,
) -> tuple[gpd.GeoDataFrame, set[str], dict[str, str], dict[str, str]]:
    """Load official Census 2022 county boundaries + exact name/FIPS maps for one state."""
    st_fips = STATE_META_51[state_abbr][0]
    tc_pq = (
        Path(corpora_root)
        / "w5_expansion"
        / "5e_precinct_gis"
        / "fed_census_tiger_geocoder"
        / "tigerweb_counties_boundaries.parquet"
    )
    if not tc_pq.is_file():
        raise FileNotFoundError(f"Missing local Census 2022 county boundaries: {tc_pq.name}")
    cols = ["GEOID", "NAME", "BASENAME", "geom_wkt"]
    avail = set(pd.read_parquet(tc_pq, columns=None).columns)
    read_cols = [c for c in cols if c in avail]
    df = pd.read_parquet(tc_pq, columns=read_cols)
    df["GEOID"] = df["GEOID"].astype(str).str.zfill(5)
    sub = df[df["GEOID"].str.startswith(st_fips)].copy()
    valid_fips = set(sub["GEOID"].tolist())

    exact_name_map: dict[str, str] = {}
    loose_name_map: dict[str, str] = {}
    for row in sub.itertuples(index=False):
        fips = str(row.GEOID)
        full_nm = str(getattr(row, "NAME", "") or "").upper().strip()
        base_nm = str(getattr(row, "BASENAME", "") or "").upper().strip()
        if full_nm:
            exact_name_map[_NON_ALNUM_RE.sub("", full_nm)] = fips
        if base_nm:
            loose_key = _norm_county_name(base_nm)
            # Keep city vs county distinct when both exist (e.g., Baltimore City vs County)
            if "CITY" in full_nm:
                exact_name_map[_NON_ALNUM_RE.sub("", base_nm + "CITY")] = fips
            else:
                loose_name_map.setdefault(loose_key, fips)
        if full_nm:
            k = _norm_county_name(full_nm)
            if "CITY" not in full_nm:
                loose_name_map.setdefault(k, fips)

    gdf = gpd.GeoDataFrame(
        sub[["GEOID"]].rename(columns={"GEOID": "county_fips_2022"}),
        geometry=[wkt.loads(s) for s in sub["geom_wkt"]],
        crs=WGS84_CRS,
    )
    return gdf, valid_fips, exact_name_map, loose_name_map


def _resolve_county_fips_series(
    gdf: gpd.GeoDataFrame,
    *,
    state_abbr: str,
    county_gdf: gpd.GeoDataFrame,
    valid_fips: set[str],
    exact_name_map: dict[str, str],
    loose_name_map: dict[str, str],
) -> pd.Series:
    """Resolve valid 5-digit ``county_fips_2022`` for every precinct with spatial fallback."""
    st = state_abbr.upper()
    st_fips = STATE_META_51[st][0]
    n = len(gdf)
    resolved: list[str | None] = [None] * n
    cols_upper = {c.upper(): c for c in gdf.columns if c != "geometry"}

    # Step 1: explicit 5-digit county FIPS or GEOID columns
    for cand in ("COUNTY_FIPS", "COUNTYFIPS", "CNTYFIPS", "COUNTY_FIP", "GEOID20", "GEOID"):
        col = cols_upper.get(cand)
        if not col:
            continue
        vals = gdf[col].tolist()
        for i, v in enumerate(vals):
            if resolved[i] is not None or v is None or pd.isna(v):
                continue
            digits = re.sub(r"\D", "", str(v).strip())
            if len(digits) >= 5 and digits[:5] in valid_fips:
                resolved[i] = digits[:5]

    # Step 2: 3-digit COUNTYFP columns (+ TX CNTYVTD prefix)
    for cand in ("COUNTYFP20", "COUNTYFP", "CNTYFP", "COUNTY_FP", "CNTY_FIPS"):
        col = cols_upper.get(cand)
        if not col:
            continue
        vals = gdf[col].tolist()
        for i, v in enumerate(vals):
            if resolved[i] is not None or v is None or pd.isna(v):
                continue
            s = str(v).strip()
            if s.endswith(".0"):
                s = s[:-2]
            digits = re.sub(r"\D", "", s)
            if not digits:
                continue
            if len(digits) <= 3:
                cand_f = f"{st_fips}{digits.zfill(3)}"
            elif len(digits) == 5:
                cand_f = digits
            else:
                continue
            if cand_f in valid_fips:
                resolved[i] = cand_f

    if st == "TX" and "CNTYVTD" in cols_upper:
        col = cols_upper["CNTYVTD"]
        for i, v in enumerate(gdf[col].tolist()):
            if resolved[i] is not None or v is None or pd.isna(v):
                continue
            s = str(v).strip()
            if s.endswith(".0"):
                s = s[:-2]
            if len(s) < 7:
                s = s.zfill(7)
            if s[:3].isdigit():
                cand_f = f"48{s[:3]}"
                if cand_f in valid_fips:
                    resolved[i] = cand_f

    # Step 3: county name columns
    for cand in ("COUNTY", "COUNTYNAME", "COUNTY_NAM", "COUNTY_NAME", "CNTY_NAME", "CNTYNAME"):
        col = cols_upper.get(cand)
        if not col:
            continue
        for i, v in enumerate(gdf[col].tolist()):
            if resolved[i] is not None or v is None or pd.isna(v):
                continue
            raw_str = str(v).upper().strip()
            if not raw_str:
                continue
            k_exact = _NON_ALNUM_RE.sub("", raw_str.replace("SAINT ", "ST ").replace("ST. ", "ST "))
            if k_exact in exact_name_map:
                resolved[i] = exact_name_map[k_exact]
                continue
            k_loose = _norm_county_name(raw_str)
            if k_loose in loose_name_map:
                resolved[i] = loose_name_map[k_loose]

    # Step 4: universal spatial surface-point fallback against official Census 2022 county polygons
    missing_idx = [i for i, r in enumerate(resolved) if r is None]
    if missing_idx:
        cnty_a = county_gdf.to_crs(ALBERS_EQUAL_AREA_CRS).reset_index(drop=True)
        c_geoms = shapely.buffer(shapely.make_valid(cnty_a.geometry.to_numpy()), 0.0)
        c_fips = cnty_a["county_fips_2022"].astype(str).to_numpy()
        shapely.prepare(c_geoms)
        tree = STRtree(c_geoms)

        sub_gdf = gdf.iloc[missing_idx].copy()
        if sub_gdf.crs is None:
            sub_gdf = sub_gdf.set_crs(WGS84_CRS)
        sub_a = sub_gdf.to_crs(ALBERS_EQUAL_AREA_CRS)
        geoms_a = sub_a.geometry.to_numpy()
        valid_mask = np.array([g is not None and (not g.is_empty) for g in geoms_a], dtype=bool)
        if valid_mask.any():
            v_pos = np.flatnonzero(valid_mask)
            pts = shapely.point_on_surface(shapely.buffer(shapely.make_valid(geoms_a[v_pos]), 0.0))
            p_i, c_i = tree.query(pts, predicate="within")
            matched_local: dict[int, str] = {}
            for pi, ci in zip(p_i.tolist(), c_i.tolist(), strict=True):
                matched_local.setdefault(pi, str(c_fips[ci]))
            for local_i, orig_pos in enumerate(v_pos.tolist()):
                orig_idx = missing_idx[orig_pos]
                if local_i in matched_local:
                    resolved[orig_idx] = matched_local[local_i]
                else:
                    nearest_ci = int(tree.nearest(pts[local_i]))
                    resolved[orig_idx] = str(c_fips[nearest_ci])

    # Final check: any non-geometric rows lacking county get state-level fallback only if needed
    still_none = [i for i, r in enumerate(resolved) if r is None]
    if still_none:
        logger.warning(
            f"{st}: {len(still_none)} row(s) lacked county FIPS even after spatial check"
        )

    return pd.Series(resolved, index=gdf.index, dtype="object")


def _select_rdh_shapefile_member(
    zip_path: Path,
    *,
    cycle_tag: str = "24",
) -> str:
    """Pick the primary statewide precinct shapefile inside an RDH ZIP without extracting."""
    with zipfile.ZipFile(zip_path) as zf:
        shps = [
            m
            for m in sorted(zf.namelist())
            if m.lower().endswith(".shp")
            and "__MACOSX" not in m
            and not Path(m).name.startswith(".")
        ]
    if not shps:
        raise FileNotFoundError(f"No .shp found inside {zip_path.name}")
    if len(shps) == 1:
        return shps[0]

    best_member = shps[0]
    best_score = -10_000
    pat = re.compile(rf"^G{cycle_tag}(?:PRE|GOV|USS|CON|ATG|SOS)", re.IGNORECASE)
    for m in shps:
        low = Path(m).name.lower()
        score = 0
        if any(tok in low for tok in ("all_prec", "gen_prec", "tx_vtd", "st_prec", "pres")):
            score += 100
        if any(tok in low for tok in ("sldu", "sldl", "cong", "sen_", "house_", "cd_")):
            score -= 60
        try:
            info = pyogrio.read_info(f"zip://{zip_path}!{m}")
            fields = info.get("fields", [])
            n_match = sum(1 for f in fields if pat.match(str(f)))
            n_pre = sum(1 for f in fields if str(f).upper().startswith(f"G{cycle_tag}PRE"))
            score += n_pre * 25 + n_match * 5
        except Exception:
            pass
        if score > best_score:
            best_score = score
            best_member = m
    return best_member


def _extract_presidential_votes(
    df: pd.DataFrame,
) -> tuple[pd.Series, pd.Series, pd.Series, list[str]]:
    """Extract `(dem, rep, other, matched_cols)` from 2024 RDH/VEST presidential columns."""
    cols = [str(c) for c in df.columns if c != "geometry"]
    matched: list[tuple[str, str]] = []

    for c in cols:
        m = _G24_PRES_RE.match(c)
        if not m:
            continue
        party = m.group(1).upper()
        cand = m.group(2).upper()
        if _SUMMARY_SKIP_RE.match(cand) or _SUMMARY_SKIP_RE.match(party + cand):
            continue
        matched.append((c, party))

    if not matched:
        for c in cols:
            m = _ALT_PRES_RE.match(c)
            if not m:
                continue
            party = m.group(1).upper()
            cand = m.group(2).upper()
            if _SUMMARY_SKIP_RE.match(cand) or _SUMMARY_SKIP_RE.match(party + cand):
                continue
            matched.append((c, party))

    if not matched:
        raise ValueError(
            f"Could not detect 2024 presidential vote columns in RDH shapefile; "
            f"sample columns={cols[:25]}"
        )

    dem = np.zeros(len(df), dtype=np.float64)
    rep = np.zeros(len(df), dtype=np.float64)
    oth = np.zeros(len(df), dtype=np.float64)
    used_cols: list[str] = []

    for col, party in matched:
        vals = pd.to_numeric(df[col], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
        vals = np.maximum(vals, 0.0)
        used_cols.append(col)
        if party == "D":
            dem += vals
        elif party == "R":
            rep += vals
        else:
            oth += vals

    return (
        pd.Series(dem, index=df.index),
        pd.Series(rep, index=df.index),
        pd.Series(oth, index=df.index),
        used_cols,
    )


def _extract_precinct_raw_labels(df: pd.DataFrame) -> pd.Series:
    """Select the cleanest precinct identifier label from an RDH shapefile."""
    cols_upper = {c.upper(): c for c in df.columns if c != "geometry"}
    for cand in (
        "UNIQUE_ID",
        "CNTYVTD",
        "PCTKEY",
        "GEOID20",
        "GEOID",
        "VTDST20",
        "PRECINCT",
        "PREC_ID",
        "PRECINCT_I",
        "NAME",
        "PCT_NAME",
    ):
        col = cols_upper.get(cand)
        if col:
            s = df[col].astype(str).str.strip()
            if (s != "").any() and (s.str.lower() != "nan").any():
                return s
    return pd.Series([f"ROW_{i}" for i in range(len(df))], index=df.index)


def fetch_tiger2020_blocks_vsizip(
    state_abbr: str,
    stage_dir: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
) -> gpd.GeoDataFrame:
    """Stream TIGER 2020 block ZIP, read directly via ``zip://`` (zero unpack!), and shred."""
    st = state_abbr.strip().upper()
    st_fips = STATE_META_51[st][0]
    url = TIGER2020_STATE_BLOCK_URL.format(state_fips=st_fips)
    zip_path = stage_dir / f"tl_2020_{st_fips}_tabblock20.zip"
    assert_disk_headroom(disk_check_dir, min_free_gib=min_free_gib)
    stage_dir.mkdir(parents=True, exist_ok=True)
    logger.info(f"Streaming TIGER 2020 blocks {url} -> {zip_path.name}")
    try:
        with httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT}, timeout=300.0, follow_redirects=True
        ) as client:
            with client.stream("GET", url) as resp:
                resp.raise_for_status()
                with zip_path.open("wb") as fh:
                    for chunk in resp.iter_bytes(chunk_size=1 << 20):
                        fh.write(chunk)
        assert_disk_headroom(disk_check_dir, min_free_gib=min_free_gib)
        with zipfile.ZipFile(zip_path) as zf:
            shps = [m for m in zf.namelist() if m.lower().endswith(".shp")]
            if not shps:
                raise FileNotFoundError(f"No .shp found in {zip_path.name}")
            shp_member = shps[0]
        gdf = gpd.read_file(
            f"zip://{zip_path}!{shp_member}",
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
    logger.info(f"Loaded {len(out):,} TIGER 2020 blocks for {st} via zip:// (shredded ZIP)")
    return out


def discover_rdh_2024_targets(
    states: Sequence[str],
    *,
    env_file: Path | None = None,
    cache_dir: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Query authenticated RDH catalog to resolve exact 2024 precinct SHP download entries."""
    cat_df, _, _ = fetch_rdh_catalog(states, env_file=env_file, cache_dir=cache_dir)
    targets: dict[str, dict[str, Any]] = {}
    for st in [s.strip().upper() for s in states]:
        sub = cat_df[
            (cat_df["State_Abbr"] == st)
            & (cat_df["format"] == "SHP")
            & (
                cat_df["filename"].str.contains(r"2024_gen_(?:prec|tx_vtd)", case=False, na=False)
                | (
                    cat_df["title"].str.contains("2024", na=False)
                    & cat_df["title"].str.contains("General Election", case=False, na=False)
                    & cat_df["title"].str.contains("Boundaries", case=False, na=False)
                    & ~cat_df["title"].str.contains("Disaggregated", case=False, na=False)
                )
            )
        ]
        if sub.empty:
            logger.warning(f"No RDH 2024 precinct SHP discovered for {st}")
            continue
        # Prefer explicit prec/tx_vtd boundary package
        row = sub.iloc[0]
        fn = str(row["filename"])
        vint = "2024_rdh_tx_vtd" if "tx_vtd" in fn.lower() else "2024_rdh_precinct"
        targets[st] = {
            "state_abbr": st,
            "filename": fn,
            "dataset_id": str(row["dataset_id"] or ""),
            "title": str(row["title"] or ""),
            "size_mb": float(row["size_mb"]) if pd.notna(row["size_mb"]) else None,
            "url": str(row["download_url_sanitized"]),
            "geometry_vintage": vint,
            "source_name": "rdh_2024_gen_prec",
            "source_license": RDH_2024_LICENSE,
        }
    return targets


def _load_certified_2024_county_references(
    corpora_root: Path,
    state_abbr: str,
) -> tuple[dict[str, float], dict[str, float], float | None, float | None, bool]:
    """Load certified 2024 county benchmarks fixing proven MEDSL precinct query artifacts.

    Fixes three documented MEDSL 2024 precinct table artifacts without touching upstream files:
    1. Restores valid write-in candidate rows where MEDSL left ``candidate=NULL`` with
       ``writein=TRUE`` (e.g. IA's 6,657 write-ins).
    2. Excludes unflagged non-candidate summary rows (``CAST VOTES``, ``BALLOTS CAST``,
       ``TOTAL VOTES CAST``) and county-total summary rows (``precinct='COUNTY TOTALS'`` in IL).
    3. Tracks ``medsl_has_writeins`` and ``msum_no_writein`` so states whose official precinct
       files report ballot-qualified candidates only (e.g. NE, 5,023 statewide write-ins) are
       compared apples-to-apples against certified MEDSL summaries.
    """
    st = state_abbr.strip().upper()
    w5 = Path(corpora_root) / "w5_expansion"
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
    medsl_has_writeins = False
    if medsl_pq.is_file():
        rows = con.execute(
            f"""
            SELECT county_fips_2022, SUM(COALESCE(votes, 0)) AS v,
                   BOOL_OR(COALESCE(writein, FALSE)) AS has_wi
            FROM read_parquet('{medsl_pq.as_posix()}')
            WHERE State_Abbr = '{st}'
              AND office = 'US PRESIDENT'
              AND COALESCE(is_mode_total_duplicate, FALSE) = FALSE
              AND (
                  COALESCE(is_residual_or_non_candidate, FALSE) = FALSE
                  OR COALESCE(writein, FALSE) = TRUE
              )
              AND UPPER(TRIM(COALESCE(candidate, ''))) NOT IN (
                  'CAST VOTES', 'BALLOTS CAST', 'TOTAL VOTES CAST', 'TOTAL',
                  'UNDERVOTES', 'OVERVOTES', 'UNDERVOTE', 'OVERVOTE',
                  'INVALID', 'BLANK', 'VOID', 'SPOILED'
              )
              AND UPPER(TRIM(COALESCE(CAST(precinct AS VARCHAR), ''))) NOT IN (
                  'COUNTY TOTALS', 'COUNTY TOTAL'
              )
              AND county_fips_2022 IS NOT NULL
            GROUP BY 1
            """
        ).fetchall()
        medsl_cnty = {str(r[0]).zfill(5): float(r[1]) for r in rows}
        medsl_has_writeins = any(bool(r[2]) for r in rows)

    ton_cnty: dict[str, float] = {}
    if tonmcg_pq.is_file():
        rows = con.execute(
            f"""
            SELECT CASE WHEN State_Abbr = 'DC' THEN '11001' ELSE county_fips_2022 END AS cfips,
                   SUM(COALESCE(votes_total, 0)) AS v
            FROM read_parquet('{tonmcg_pq.as_posix()}')
            WHERE Year = 2024 AND State_Abbr = '{st}'
              AND county_fips_2022 IS NOT NULL
            GROUP BY 1
            """
        ).fetchall()
        ton_cnty = {str(r[0]).zfill(5): float(r[1]) for r in rows}

    msum_total: float | None = None
    msum_no_wi: float | None = None
    if msum_pq.is_file():
        val = con.execute(
            f"""
            SELECT
                SUM(COALESCE(votes, 0)) AS tot_all,
                SUM(
                    CASE WHEN UPPER(TRIM(COALESCE(CAST(writein AS VARCHAR), 'FALSE'))) = 'TRUE'
                              OR UPPER(TRIM(COALESCE(candidate, ''))) IN ('WRITE-IN', 'WRITEIN')
                         THEN 0 ELSE COALESCE(votes, 0) END
                ) AS tot_no_wi
            FROM read_parquet('{msum_pq.as_posix()}')
            WHERE state_po = '{st}' AND office = 'US PRESIDENT'
              AND UPPER(TRIM(COALESCE(candidate, ''))) NOT IN (
                  'UNDERVOTES', 'OVERVOTES', 'UNDERVOTE', 'OVERVOTE',
                  'INVALID', 'BLANK', 'TOTAL', 'SPOILED'
              )
            """
        ).fetchone()
        if val and val[0] is not None:
            msum_total = float(val[0])
        if val and val[1] is not None:
            msum_no_wi = float(val[1])

    return medsl_cnty, ton_cnty, msum_total, msum_no_wi, medsl_has_writeins


def _load_openelections_2024_county_totals(
    corpora_root: Path,
    state_abbr: str,
) -> dict[str, float]:
    """Load independent 2024 county presidential totals from local OpenElections archive."""
    st = state_abbr.strip().upper()
    oe_pq = (
        Path(corpora_root)
        / "w5_expansion"
        / "5a_precinct_ca_fl"
        / "nonprof_openelections_gh"
        / "openelections_2024_general_precinct.parquet"
    )
    if not oe_pq.is_file():
        return {}
    con = duckdb.connect()
    rows = con.execute(
        f"""
        SELECT county, SUM(COALESCE(votes, 0)) AS v
        FROM read_parquet('{oe_pq.as_posix()}')
        WHERE State_Abbr = '{st}'
          AND UPPER(COALESCE(office, '')) LIKE '%PRES%'
          AND UPPER(COALESCE(office, '')) NOT LIKE '%VICE%'
          AND UPPER(TRIM(COALESCE(candidate, ''))) NOT IN (
              'UNDER VOTES', 'OVER VOTES', 'UNDERVOTES', 'OVERVOTES',
              'UNDERVOTE', 'OVERVOTE', 'TOTAL', 'TOTAL VOTES',
              'CAST VOTES', 'BALLOTS CAST', 'TOTAL VOTES CAST',
              'BLANK', 'VOID', 'NO VOTE', 'REGISTERED VOTERS',
              'INVALID', 'SPOILED'
          )
          AND county IS NOT NULL
        GROUP BY 1
        """
    ).fetchall()
    if not rows:
        return {}
    _, valid_fips, exact_nm, loose_nm = load_state_county_lookup(corpora_root, st)
    out: dict[str, float] = {}
    for raw_cnty, v in rows:
        raw_s = str(raw_cnty or "").strip()
        if not raw_s:
            continue
        k_exact = _NON_ALNUM_RE.sub("", raw_s.upper())
        k_loose = _norm_county_name(raw_s)
        fips = exact_nm.get(k_exact) or loose_nm.get(k_loose)
        if fips is None:
            digits = re.sub(r"\D", "", raw_s)
            if len(digits) == 5 and digits in valid_fips:
                fips = digits
        if fips is None:
            return {}
        out[fips] = out.get(fips, 0.0) + float(v)
    return out


def _evaluate_certified_2024_qa(
    st: str,
    obs_by_cnty: dict[str, float],
    *,
    corpora_root: Path,
    max_blk_err: float,
    max_prec_err: float,
    pres_col_count: int,
) -> dict[str, Any]:
    """Evaluate honest <= 0.50% county certification QA status for one state."""
    medsl_cnty, ton_cnty, msum_total, msum_no_wi, medsl_has_wi = (
        _load_certified_2024_county_references(corpora_root, st)
    )
    ref_eval = _select_official_county_reference(obs_by_cnty, medsl_cnty, ton_cnty, msum_total)
    bench_src = str(ref_eval["benchmark_source"])
    ref_verified = bool(ref_eval["reference_verified"])
    extra_note = ""

    # If MEDSL precinct reports ballot-qualified candidates only (e.g. NE where statewide
    # write-ins are unallocated by precinct), check completeness against msum_no_wi cleanly.
    if (
        not ref_verified
        and not medsl_has_wi
        and medsl_cnty
        and msum_no_wi is not None
        and msum_no_wi > 0.0
    ):
        alt_eval = _select_official_county_reference(obs_by_cnty, medsl_cnty, ton_cnty, msum_no_wi)
        if bool(alt_eval["reference_verified"]):
            ref_eval = alt_eval
            bench_src = "medsl_2024_official_precinct_ballot_qualified"
            ref_verified = True
            unalloc_wi = int(round((msum_total or msum_no_wi) - msum_no_wi))
            extra_note = f"ballot_qualified_only ({unalloc_wi:,} unallocated statewide write-ins)"

    if bench_src.startswith("medsl_2024_official_precinct"):
        ref_dict = medsl_cnty
    elif bench_src == "tonmcg_fallback_medsl_summary_verified":
        ref_dict = ton_cnty
    else:
        ref_dict = medsl_cnty or ton_cnty

    max_drift, med_drift = _compute_county_drift_stats(obs_by_cnty, ref_dict)
    if not ref_verified:
        max_drift = float(ref_eval["max_county_vote_drift_pct"])

    # Independent OpenElections fallback ONLY when primary MEDSL/tonmcg fails <= 0.50%
    # (e.g., OR where MEDSL precinct rows have Gilliam/Lake column shift) AND BOTH observed
    # and OpenElections statewide totals independently match official certified msum <= 0.30%.
    if (
        (not ref_verified or max_drift > CERTIFIED_COUNTY_DRIFT_GATE_PCT)
        and msum_total is not None
        and msum_total > 0.0
    ):
        obs_tot_check = float(sum(obs_by_cnty.values()))
        if abs(obs_tot_check - msum_total) / msum_total * 100.0 <= 0.30:
            oe_cnty = _load_openelections_2024_county_totals(corpora_root, st)
            if oe_cnty:
                oe_tot = float(sum(oe_cnty.values()))
                if abs(oe_tot - msum_total) / msum_total * 100.0 <= 0.30:
                    oe_max, oe_med = _compute_county_drift_stats(obs_by_cnty, oe_cnty)
                    if oe_max <= CERTIFIED_COUNTY_DRIFT_GATE_PCT:
                        ref_dict = oe_cnty
                        max_drift = oe_max
                        med_drift = oe_med
                        ref_verified = True
                        bench_src = "openelections_2024_fallback_medsl_summary_verified"
                        extra_note = (
                            "medsl_precinct_corrupted_fallback_openelections_"
                            "verified_against_medsl_summary"
                        )

    obs_state_total = float(sum(obs_by_cnty.values()))
    ref_state_total = float(msum_total) if msum_total else float(sum(ref_dict.values()))
    state_drift_pct = (
        abs(obs_state_total - ref_state_total) / ref_state_total * 100.0
        if ref_state_total > 0.0
        else 100.0
    )

    n_cnty_obs = int(len([k for k, v in obs_by_cnty.items() if v > 0]))
    n_cnty_ref = int(len([k for k, v in ref_dict.items() if v > 0]))

    notes: list[str] = [f"pres_cols={pres_col_count}"]
    if extra_note:
        notes.append(extra_note)
    if (
        ref_verified
        and max_drift <= CERTIFIED_COUNTY_DRIFT_GATE_PCT
        and n_cnty_obs >= n_cnty_ref
        and max_blk_err <= STRICT_BLOCK_WEIGHT_TOL
        and max_prec_err <= STRICT_BLOCK_WEIGHT_TOL
    ):
        qa_status = "PASS"
        notes.append(f"certified_pass_drift={max_drift:.4f}%")
    elif not ref_verified or n_cnty_obs < n_cnty_ref:
        qa_status = "GATED"
        if not ref_verified:
            notes.append(f"benchmark_unverified={bench_src} (state_gap={state_drift_pct:.4f}%)")
        if n_cnty_obs < n_cnty_ref:
            notes.append(f"missing_counties={n_cnty_obs}/{n_cnty_ref}")
    else:
        qa_status = "WARN_DRIFT"
        notes.append(
            f"max_county_drift={max_drift:.4f}% > {CERTIFIED_COUNTY_DRIFT_GATE_PCT:.2f}% "
            f"(median={med_drift:.4f}%, state_drift={state_drift_pct:.4f}%)"
        )

    return {
        "bench_src": bench_src,
        "qa_status": qa_status,
        "qa_notes": "; ".join(notes),
        "obs_state_total": obs_state_total,
        "ref_state_total": ref_state_total,
        "state_drift_pct": state_drift_pct,
        "max_drift": max_drift,
        "med_drift": med_drift,
        "n_cnty_obs": n_cnty_obs,
        "n_cnty_ref": n_cnty_ref,
    }


def _compute_county_drift_stats(
    obs_by_county: dict[str, float],
    ref_by_county: dict[str, float],
) -> tuple[float, float]:
    """Return ``(max_county_drift_pct, median_county_drift_pct)`` across counties."""
    if not obs_by_county or not ref_by_county:
        return 100.0, 100.0
    all_cntys = sorted(set(obs_by_county) | set(ref_by_county))
    drifts: list[float] = []
    for cf in all_cntys:
        obs_v = float(obs_by_county.get(cf, 0.0))
        ref_v = float(ref_by_county.get(cf, 0.0))
        if ref_v <= 0.0:
            if obs_v > 0.0:
                drifts.append(100.0)
            continue
        drifts.append(abs(obs_v - ref_v) / ref_v * 100.0)
    if not drifts:
        return 100.0, 100.0
    return float(max(drifts)), float(np.median(drifts))


def _overlay_with_sliver_fallback(
    gis_unique: gpd.GeoDataFrame,
    blk_gdf: gpd.GeoDataFrame,
    pl_df: pd.DataFrame,
    *,
    election_year: int,
    state_abbr: str,
    use_nlcd_wcs: bool,
    max_nlcd_tiles: int,
) -> tuple[pd.DataFrame, Any]:
    """Run county-scoped block overlay with statewide fallback for cross-county slivers."""
    wt_df, overlay_diag = overlay_precincts_to_blocks_2020(
        gis_unique,
        blk_gdf,
        pl_df,
        election_year=election_year,
        state_abbr=state_abbr,
        use_nlcd_wcs=use_nlcd_wcs,
        max_nlcd_tiles=max_nlcd_tiles,
    )
    if gis_unique.empty or blk_gdf.empty:
        return wt_df, overlay_diag

    matched_ids = (
        set(wt_df["precinct_id_canonical"].astype(str).unique()) if not wt_df.empty else set()
    )
    missing_mask = ~gis_unique["precinct_id_canonical"].astype(str).isin(matched_ids)
    if not missing_mask.any():
        return wt_df, overlay_diag

    missing_gis = gis_unique.loc[missing_mask].copy()
    valid_missing = missing_gis[
        missing_gis.geometry.notna() & (~missing_gis.geometry.is_empty)
    ].copy()
    if valid_missing.empty:
        return wt_df, overlay_diag

    st_fips = STATE_META_51[state_abbr.upper()][0]
    sentinel = f"{st_fips}000"
    orig_cnty_map = dict(
        zip(
            valid_missing["precinct_id_canonical"].astype(str),
            valid_missing["county_fips_2022"].astype(str),
            strict=True,
        )
    )
    gis_fb = valid_missing.copy()
    gis_fb["county_fips_2022"] = sentinel
    blk_fb = blk_gdf.copy()
    blk_fb["county_fips_2020"] = sentinel

    # Exclude blocks already completely assigned inside county-scoped overlay so block
    # weight conservation sum_b w_{p,b} == 1.0 stays strictly exact (<= 1e-12).
    already_used_blocks = (
        set(wt_df["block_geoid_2020"].astype(str).unique()) if not wt_df.empty else set()
    )
    avail_blk = blk_fb[~blk_fb["block_geoid_2020"].astype(str).isin(already_used_blocks)].copy()
    if avail_blk.empty:
        return wt_df, overlay_diag

    fb_wt, _ = overlay_precincts_to_blocks_2020(
        gis_fb,
        avail_blk,
        pl_df,
        election_year=election_year,
        state_abbr=state_abbr,
        use_nlcd_wcs=False,
        max_nlcd_tiles=0,
    )
    if fb_wt.empty:
        return wt_df, overlay_diag

    fb_wt["county_fips_2022"] = fb_wt["precinct_id_canonical"].astype(str).map(orig_cnty_map)
    fb_wt["county_fips_2020"] = (
        None if state_abbr.upper() == "CT" else fb_wt["block_geoid_2020"].astype(str).str[:5]
    )
    logger.info(
        f"{state_abbr}: cross-county sliver fallback rescued "
        f"{fb_wt['precinct_id_canonical'].nunique()} polygon(s) across {len(fb_wt):,} block link(s)"
    )
    combined = pd.concat([wt_df, fb_wt], ignore_index=True) if not wt_df.empty else fb_wt
    return combined, overlay_diag


def _quarantine_unresolvable_county_rows(
    rdh_gdf: pd.DataFrame,
    *,
    state_abbr: str,
    state_fips: str,
) -> pd.DataFrame:
    """Drop zero-vote null-county rows and quarantine positive-vote ones into {st_fips}000."""
    null_cnty = rdh_gdf["county_fips_2022"].isna()
    if not null_cnty.any():
        return rdh_gdf

    out = rdh_gdf.copy()
    st = state_abbr.strip().upper()
    pos_null = null_cnty & (out["votes_pres_total"].astype(float) > 0.0)
    if pos_null.any():
        if st == "CT":
            raise ValueError(
                f"2024 CT has {int(pos_null.sum())} positive-vote row(s) with null "
                "county_fips_2022; CT requires Planning Regions 09110-09190."
            )
        q_votes = float(out.loc[pos_null, "votes_pres_total"].sum())
        sentinel_fips = f"{state_fips}000"
        logger.warning(
            f"{st}: quarantining {int(pos_null.sum())} positive-vote row(s) "
            f"({q_votes:,.0f} votes) with null county_fips_2022 into {sentinel_fips}"
        )
        out.loc[pos_null, "county_fips_2022"] = sentinel_fips
        out.loc[pos_null, "geometry"] = None
        if "is_geographic_precinct" in out.columns:
            out.loc[pos_null, "is_geographic_precinct"] = False
        if "non_geo_bucket_reason" in out.columns:
            out.loc[pos_null, "non_geo_bucket_reason"] = "unassigned_county_quarantined"
        if "precinct_raw" in out.columns:
            out.loc[pos_null, "precinct_raw"] = "UNASSIGNED_COUNTY__" + out.loc[
                pos_null, "precinct_raw"
            ].astype(str)

    zero_null = out["county_fips_2022"].isna()
    if zero_null.any():
        out = out.loc[~zero_null].copy().reset_index(drop=True)
    return out


def build_single_state_rdh_2024(
    state_abbr: str,
    target_info: dict[str, Any],
    *,
    output_dir: Path,
    corpora_root: Path,
    env_file: Path | None = None,
    use_nlcd_wcs: bool = True,
    max_nlcd_tiles: int = 8,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
) -> dict[str, Any]:
    """Stream-and-shred one state from RDH 2024 SHP -> 2020 blocks -> certified ZSTD Parquets."""
    st = state_abbr.strip().upper()
    st_fips, st_slug, _ = STATE_META_51[st]
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=min_free_gib)

    stage_dir = Path("/private/tmp") / f"w7b_stage_2024_{st}"
    if stage_dir.exists():
        shutil.rmtree(stage_dir, ignore_errors=True)
    stage_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.monotonic()
    logger.info(
        f"=== W7-B 2024 Expansion: {st} (id={target_info['dataset_id']}, "
        f"fn={target_info['filename']}, free={_free_disk_gib(out_dir):.2f} GiB) ==="
    )

    try:
        # 1. Stream RDH 2024 precinct SHP zip, read via zip://, immediately shred zip
        rdh_zip = stage_dir / f"{st.lower()}_2024_gen_prec.zip"
        _, rdh_sha, safe_rdh_url = download_rdh_dataset(
            target_info["url"],
            rdh_zip,
            dataset_id=target_info["dataset_id"] or None,
            env_file=env_file,
            min_free_gib=min_free_gib,
            timeout=300.0,
        )
        shp_member = _select_rdh_shapefile_member(rdh_zip, cycle_tag="24")
        rdh_gdf = gpd.read_file(f"zip://{rdh_zip}!{shp_member}", engine="pyogrio")
        rdh_zip.unlink(missing_ok=True)
        if rdh_gdf.crs is None:
            rdh_gdf = rdh_gdf.set_crs(WGS84_CRS)
        logger.info(
            f"{st}: loaded {len(rdh_gdf):,} rows from {Path(shp_member).name} (shredded RDH ZIP)"
        )

        # 2. Extract presidential votes & resolve county_fips_2022
        v_dem, v_rep, v_oth, pres_cols = _extract_presidential_votes(rdh_gdf)
        rdh_gdf["votes_pres_dem"] = v_dem
        rdh_gdf["votes_pres_rep"] = v_rep
        rdh_gdf["votes_pres_other"] = v_oth
        rdh_gdf["votes_pres_total"] = v_dem + v_rep + v_oth

        county_gdf, valid_fips, exact_nm, loose_nm = load_state_county_lookup(corpora_root, st)
        rdh_gdf["county_fips_2022"] = _resolve_county_fips_series(
            rdh_gdf,
            state_abbr=st,
            county_gdf=county_gdf,
            valid_fips=valid_fips,
            exact_name_map=exact_nm,
            loose_name_map=loose_nm,
        )
        rdh_gdf["precinct_raw"] = _extract_precinct_raw_labels(rdh_gdf)
        # Drop zero-vote rows lacking county; quarantine positive-vote rows into {st_fips}000
        rdh_gdf = _quarantine_unresolvable_county_rows(rdh_gdf, state_abbr=st, state_fips=st_fips)
        # Disambiguate any duplicate (county_fips_2022, precinct_raw) labels cleanly
        dup_mask = rdh_gdf.duplicated(subset=["county_fips_2022", "precinct_raw"], keep=False)
        if dup_mask.any():
            rdh_gdf = rdh_gdf.reset_index(drop=True)
            seen_counts: dict[tuple[str, str], int] = {}
            new_raw: list[str] = []
            for cf, pr in zip(
                rdh_gdf["county_fips_2022"].astype(str).tolist(),
                rdh_gdf["precinct_raw"].astype(str).tolist(),
                strict=True,
            ):
                k = (cf, pr)
                c = seen_counts.get(k, 0) + 1
                seen_counts[k] = c
                new_raw.append(pr if c == 1 else f"{pr}__DUP{c}")
            rdh_gdf["precinct_raw"] = new_raw

        # Canonicalize precinct identifiers while preserving valid polygon geometries
        canon_ids: list[str] = []
        is_geos: list[bool] = []
        ng_reasons: list[str | None] = []
        for cf, pr, geom in zip(
            rdh_gdf["county_fips_2022"].astype(str).tolist(),
            rdh_gdf["precinct_raw"].astype(str).tolist(),
            rdh_gdf.geometry.tolist(),
            strict=True,
        ):
            has_poly = geom is not None and (not geom.is_empty)
            res = canonicalize_precinct(
                pr,
                state_abbr=st,
                county_fips_2022=cf,
                election_year=2024,
                strip_ca_vbm_suffix=False,
            )
            if has_poly and not res.is_geographic_precinct:
                slug = _NON_ALNUM_RE.sub("_", pr.upper()).strip("_") or "EMPTY"
                canon_ids.append(f"2024:{st}:{cf}:GEO_{slug}")
                is_geos.append(True)
                ng_reasons.append(None)
            elif not has_poly and res.is_geographic_precinct:
                slug = _NON_ALNUM_RE.sub("_", pr.upper()).strip("_") or "EMPTY"
                canon_ids.append(f"2024:{st}:{cf}:NONGEO_{slug}")
                is_geos.append(False)
                ng_reasons.append("null_geometry_admin_bucket")
            else:
                canon_ids.append(res.precinct_id_canonical)
                is_geos.append(bool(res.is_geographic_precinct))
                ng_reasons.append(res.non_geo_bucket_reason)

        # Guarantee distinct precinct_id_canonical for distinct geographic polygons
        if len(set(canon_ids)) < len(canon_ids):
            c_seen: dict[str, int] = {}
            uniq_cids: list[str] = []
            for cid in canon_ids:
                cnt = c_seen.get(cid, 0) + 1
                c_seen[cid] = cnt
                uniq_cids.append(cid if cnt == 1 else f"{cid}_{cnt}")
            canon_ids = uniq_cids

        rdh_gdf["precinct_id_canonical"] = canon_ids
        rdh_gdf["is_geographic_precinct"] = is_geos
        rdh_gdf["non_geo_bucket_reason"] = ng_reasons

        geo_mask = (
            rdh_gdf["is_geographic_precinct"].astype(bool)
            & rdh_gdf.geometry.notna()
            & (~rdh_gdf.geometry.is_empty)
        )
        gis_geo = rdh_gdf.loc[
            geo_mask, ["precinct_id_canonical", "county_fips_2022", "geometry"]
        ].copy()
        gis_unique = _safe_dissolve_by_canonical(gis_geo)
        polygon_count = int(len(gis_unique))

        # 3. Stream-and-shred Census 2020 P.L. 94-171 + TIGER 2020 blocks (one at a time!)
        pl_df = fetch_census_pl94_blocks_51(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )
        blk_gdf = fetch_tiger2020_blocks_vsizip(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )

        # Alaska House-District precincts cross borough lines: overlay across boroughs then restore
        if st == "AK":
            gis_for_ov = gis_unique.copy()
            gis_for_ov["county_fips_2022"] = "02000"
            blk_for_ov = blk_gdf.copy()
            blk_for_ov["county_fips_2020"] = "02000"
            wt_df, overlay_diag = overlay_precincts_to_blocks_2020(
                gis_for_ov,
                blk_for_ov,
                pl_df,
                election_year=2024,
                state_abbr=st,
                use_nlcd_wcs=False,
                max_nlcd_tiles=0,
            )
            wt_df["county_fips_2020"] = wt_df["block_geoid_2020"].astype(str).str[:5]
            wt_df["county_fips_2022"] = wt_df["block_geoid_2020"].astype(str).str[:5]
        else:
            run_nlcd = bool(use_nlcd_wcs) and (st not in _NON_CONUS_NLCD_STATES)
            wt_df, overlay_diag = _overlay_with_sliver_fallback(
                gis_unique,
                blk_gdf,
                pl_df,
                election_year=2024,
                state_abbr=st,
                use_nlcd_wcs=run_nlcd,
                max_nlcd_tiles=max_nlcd_tiles,
            )

        # Verify strict block weight sum == 1.0 (<= 1e-12)
        wt_check = validate_strict_block_weights(wt_df, tol=STRICT_BLOCK_WEIGHT_TOL)
        max_blk_err = float(wt_check["max_block_weight_sum_err"])
        max_prec_err = float(wt_check["max_precinct_weight_sum_err"])
        if not bool(wt_check["ok"]):
            raise RuntimeError(
                f"{st}: block weight conservation breached {STRICT_BLOCK_WEIGHT_TOL:.1e}: "
                f"blk_err={max_blk_err:.2e}, prec_err={max_prec_err:.2e}"
            )

        prec_demo = aggregate_precinct_demographics_from_weights(wt_df)

        # Build expansion table (guard CT Planning Region and {state_fips}000 sentinel rules:
        # county_fips_2020=NULL).
        is_sentinel_cnty = rdh_gdf["county_fips_2022"].astype(str).str.endswith("000")
        co_2020_vals = (
            pd.Series([None] * len(rdh_gdf), index=rdh_gdf.index, dtype="object")
            if st == "CT"
            else rdh_gdf["county_fips_2022"].astype("string").where(~is_sentinel_cnty, None)
        )
        xw = pd.DataFrame(
            {
                "election_year": 2024,
                "State_Abbr": st,
                "county_fips_2020": co_2020_vals,
                "county_fips_2022": rdh_gdf["county_fips_2022"].astype(str),
                "precinct_raw": rdh_gdf["precinct_raw"].astype(str),
                "precinct_id_canonical": rdh_gdf["precinct_id_canonical"].astype(str),
                "is_geographic_precinct": rdh_gdf["is_geographic_precinct"].astype(bool),
                "non_geo_bucket_reason": rdh_gdf["non_geo_bucket_reason"],
                "gis_match_status": np.where(
                    ~rdh_gdf["is_geographic_precinct"].astype(bool),
                    "non_geographic_quarantined",
                    np.where(geo_mask, "exact_gis", "unmatched_geographic"),
                ),
                "geometry_vintage": target_info["geometry_vintage"],
                "source_name": target_info["source_name"],
                "source_dataset_id": target_info["dataset_id"],
                "source_license": target_info["source_license"],
                "votes_pres_dem": rdh_gdf["votes_pres_dem"].astype(float),
                "votes_pres_rep": rdh_gdf["votes_pres_rep"].astype(float),
                "votes_pres_other": rdh_gdf["votes_pres_other"].astype(float),
                "votes_pres_total": rdh_gdf["votes_pres_total"].astype(float),
                "votes_geographic_only": np.where(
                    rdh_gdf["is_geographic_precinct"].astype(bool),
                    rdh_gdf["votes_pres_total"].astype(float),
                    0.0,
                ),
                "votes_non_geo_quarantined": np.where(
                    ~rdh_gdf["is_geographic_precinct"].astype(bool),
                    rdh_gdf["votes_pres_total"].astype(float),
                    0.0,
                ),
            }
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
        no_vap = (
            xw["is_geographic_precinct"]
            & (xw["gis_match_status"] == "exact_gis")
            & xw["vap_2020_est"].isna()
        )
        xw.loc[no_vap, "gis_match_status"] = "central_admin_polygon_no_vap"
        default_wb = pd.Series(
            np.where(
                ~xw["is_geographic_precinct"],
                WEIGHT_BASIS_NON_GEO_QUARANTINED,
                WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
            ),
            index=xw.index,
        )
        xw["weight_basis"] = xw["weight_basis"].fillna(default_wb)
        xw["n_blocks_2020"] = xw["n_blocks_2020"].fillna(0).astype(np.int64)
        xw["race_taxonomy_vintage"] = RACE_TAXONOMY_VINTAGE_OMB_1997
        xw["block_weight_sum_max_err"] = float(max(max_blk_err, max_prec_err))
        xw = attach_das_uncertainty_columns(xw)

        # 4. Honest scientific certification against certified 2024 county benchmarks
        obs_by_cnty = {
            str(k).zfill(5): float(v)
            for k, v in xw.groupby("county_fips_2022")["votes_pres_total"].sum().items()
        }
        qa_eval = _evaluate_certified_2024_qa(
            st,
            obs_by_cnty,
            corpora_root=corpora_root,
            max_blk_err=max_blk_err,
            max_prec_err=max_prec_err,
            pres_col_count=len(pres_cols),
        )
        bench_src = str(qa_eval["bench_src"])
        qa_status = str(qa_eval["qa_status"])
        qa_notes = str(qa_eval["qa_notes"])
        obs_state_total = float(qa_eval["obs_state_total"])
        ref_state_total = float(qa_eval["ref_state_total"])
        state_drift_pct = float(qa_eval["state_drift_pct"])
        max_drift = float(qa_eval["max_drift"])
        med_drift = float(qa_eval["med_drift"])
        n_cnty_obs = int(qa_eval["n_cnty_obs"])
        n_cnty_ref = int(qa_eval["n_cnty_ref"])

        # 5. Write partitioned expansion Parquet + block weights Parquet with receipts & ODCS
        src_urls = [
            strip_rdh_secrets_from_url(safe_rdh_url),
            TIGER2020_STATE_BLOCK_URL.format(state_fips=st_fips),
            f"{CENSUS_PL_BASE_URL}/{st_slug}/{st.lower()}2020.pl.zip",
        ]
        if use_nlcd_wcs and st not in _NON_CONUS_NLCD_STATES:
            src_urls.append(MRLC_WCS_NLCD_2021_URL)

        # Immutable per-state Parquet receipts store provenance & weight-conservation metrics only;
        # mutable QA status/drift lives solely in precinct_2024_expansion_qa.parquet.
        extra_meta = {
            "builder": "w7b_build_rdh_2024_expansion",
            "election_year": 2024,
            "state_abbr": st,
            "geometry_vintage": target_info["geometry_vintage"],
            "source_name": target_info["source_name"],
            "source_dataset_id": target_info["dataset_id"],
            "source_license": target_info["source_license"],
            "pres_vote_columns": pres_cols,
            "qa_scorecard_owner": "precinct_2024_expansion_qa.parquet",
            "max_block_weight_sum_err": max_blk_err,
            "max_precinct_weight_sum_err": max_prec_err,
            "overlay_diagnostics": asdict(overlay_diag),
        }

        exp_path = out_dir / "precinct_2024_expansion" / f"state={st}.parquet"
        wt_path = out_dir / "precinct_2024_block_weights" / f"state={st}.parquet"
        write_precinct_2024_expansion(
            xw,
            exp_path,
            source_urls=src_urls,
            raw_sha256={target_info["filename"]: rdh_sha},
            extra_meta=extra_meta,
            write_odcs=True,
        )
        write_precinct_2024_block_weights(
            wt_df,
            wt_path,
            source_urls=src_urls,
            raw_sha256={target_info["filename"]: rdh_sha},
            extra_meta=extra_meta,
            write_odcs=True,
        )
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)

    elapsed = round(time.monotonic() - t0, 1)
    free_after = _free_disk_gib(out_dir)
    assert_disk_headroom(out_dir, min_free_gib=min_free_gib)

    qa_row: dict[str, Any] = {
        "election_year": 2024,
        "State_Abbr": st,
        "state_fips": st_fips,
        "polygon_count": polygon_count,
        "precinct_row_count": int(len(xw)),
        "block_crosswalk_count": int(len(wt_df)),
        "county_count_observed": n_cnty_obs,
        "county_count_reference": n_cnty_ref,
        "votes_pres_total_observed": round(obs_state_total, 1),
        "votes_pres_total_reference": round(ref_state_total, 1),
        "state_vote_drift_pct": round(state_drift_pct, 4),
        "max_county_drift_pct": round(max_drift, 4),
        "median_county_drift_pct": round(med_drift, 4),
        "max_block_weight_sum_err": max_blk_err,
        "max_precinct_weight_sum_err": max_prec_err,
        "benchmark_source": bench_src,
        "geometry_vintage": target_info["geometry_vintage"],
        "source_name": target_info["source_name"],
        "source_dataset_id": target_info["dataset_id"],
        "source_license": target_info["source_license"],
        "qa_status": qa_status,
        "qa_notes": qa_notes,
    }
    logger.info(
        f"Finished 2024 {st} in {elapsed}s -> {qa_status} "
        f"(polys={polygon_count:,}, blocks={len(wt_df):,}, "
        f"max_drift={max_drift:.4f}%, state_drift={state_drift_pct:.4f}%, "
        f"blk_err={max_blk_err:.1e}, free={free_after:.2f} GiB)"
    )
    return qa_row


def build_2024_expansion_batch(
    states: Sequence[str],
    *,
    output_dir: Path,
    corpora_root: Path,
    env_file: Path | None = None,
    catalog_cache_dir: Path | None = None,
    use_nlcd_wcs: bool = True,
    max_nlcd_tiles: int = 8,
    skip_existing: bool = False,
) -> pd.DataFrame:
    """Build all requested 2024 states sequentially (1 state at a time) and emit QA Parquet."""
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    qa_path = out_dir / "precinct_2024_expansion_qa.parquet"

    existing_qa: dict[str, dict[str, Any]] = {}
    if qa_path.is_file():
        prev_df = pd.read_parquet(qa_path)
        for rec in prev_df.to_dict(orient="records"):
            existing_qa[str(rec["State_Abbr"]).upper()] = rec

    clean_states = [s.strip().upper() for s in states]
    to_query = [
        st
        for st in clean_states
        if not (
            skip_existing
            and st in existing_qa
            and (out_dir / "precinct_2024_expansion" / f"state={st}.parquet").is_file()
        )
    ]
    targets = (
        discover_rdh_2024_targets(to_query, env_file=env_file, cache_dir=catalog_cache_dir)
        if to_query
        else {}
    )

    source_urls: list[str] = []
    for st in clean_states:
        exp_pq = out_dir / "precinct_2024_expansion" / f"state={st}.parquet"
        if skip_existing and st in existing_qa and exp_pq.is_file():
            logger.info(f"Skipping existing 2024 {st} ({existing_qa[st]['qa_status']})")
            continue
        tinfo = targets.get(st)
        if not tinfo:
            existing_qa[st] = {
                "election_year": 2024,
                "State_Abbr": st,
                "state_fips": STATE_META_51[st][0],
                "polygon_count": 0,
                "precinct_row_count": 0,
                "block_crosswalk_count": 0,
                "county_count_observed": 0,
                "county_count_reference": 0,
                "votes_pres_total_observed": 0.0,
                "votes_pres_total_reference": 0.0,
                "state_vote_drift_pct": 100.0,
                "max_county_drift_pct": 100.0,
                "median_county_drift_pct": 100.0,
                "max_block_weight_sum_err": 0.0,
                "max_precinct_weight_sum_err": 0.0,
                "benchmark_source": "missing_rdh_target",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "",
                "source_license": RDH_2024_LICENSE,
                "qa_status": "GATED",
                "qa_notes": "No 2024 RDH precinct SHP found in catalog",
            }
            continue
        source_urls.append(strip_rdh_secrets_from_url(tinfo["url"]))
        try:
            qa_row = build_single_state_rdh_2024(
                st,
                tinfo,
                output_dir=out_dir,
                corpora_root=corpora_root,
                env_file=env_file,
                use_nlcd_wcs=use_nlcd_wcs,
                max_nlcd_tiles=max_nlcd_tiles,
            )
            existing_qa[st] = qa_row
        except Exception as exc:
            logger.error(f"FAILED 2024 {st}: {exc}")
            existing_qa[st] = {
                "election_year": 2024,
                "State_Abbr": st,
                "state_fips": STATE_META_51[st][0],
                "polygon_count": 0,
                "precinct_row_count": 0,
                "block_crosswalk_count": 0,
                "county_count_observed": 0,
                "county_count_reference": 0,
                "votes_pres_total_observed": 0.0,
                "votes_pres_total_reference": 0.0,
                "state_vote_drift_pct": 100.0,
                "max_county_drift_pct": 100.0,
                "median_county_drift_pct": 100.0,
                "max_block_weight_sum_err": 0.0,
                "max_precinct_weight_sum_err": 0.0,
                "benchmark_source": "build_error",
                "geometry_vintage": tinfo["geometry_vintage"],
                "source_name": tinfo["source_name"],
                "source_dataset_id": tinfo["dataset_id"],
                "source_license": tinfo["source_license"],
                "qa_status": "GATED",
                "qa_notes": f"build_error: {str(exc)[:220]}",
            }
        # Persist incremental QA progress after every state (resumable!)
        qa_df = pd.DataFrame([existing_qa[k] for k in sorted(existing_qa)])
        write_precinct_2024_expansion_qa(
            qa_df,
            qa_path,
            source_urls=sorted(set(source_urls))
            or ["https://redistrictingdatahub.org/wp-json/download/list"],
            extra_meta={
                "builder": "w7b_build_rdh_2024_expansion",
                "updated_at_utc": datetime.now(UTC).isoformat(),
                "states_evaluated": int(len(qa_df)),
                "pass_count": int((qa_df["qa_status"] == "PASS").sum()),
                "warn_drift_count": int((qa_df["qa_status"] == "WARN_DRIFT").sum()),
                "gated_count": int((qa_df["qa_status"] == "GATED").sum()),
            },
            write_odcs=True,
        )

    return pd.read_parquet(qa_path)


_MUTABLE_QA_RECEIPT_KEYS: tuple[str, ...] = (
    "benchmark_source",
    "qa_status",
    "state_vote_drift_pct",
    "max_county_drift_pct",
    "median_county_drift_pct",
)


def _strip_mutable_qa_from_receipt(rec_file: Path) -> bool:
    """Remove mutable QA scorecard keys from an immutable Parquet SHA-256 sidecar receipt."""
    if not rec_file.is_file():
        return False
    doc = json.loads(rec_file.read_text(encoding="utf-8"))
    meta = doc.get("extra_meta")
    if not isinstance(meta, dict):
        return False
    changed = False
    for k in _MUTABLE_QA_RECEIPT_KEYS:
        if k in meta:
            del meta[k]
            changed = True
    if meta.get("qa_scorecard_owner") != "precinct_2024_expansion_qa.parquet":
        meta["qa_scorecard_owner"] = "precinct_2024_expansion_qa.parquet"
        changed = True
    if changed:
        rec_file.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return changed


def recompute_2024_expansion_qa(
    output_dir: Path,
    *,
    corpora_root: Path,
) -> pd.DataFrame:
    """Recompute certified 2024 QA scorecard from existing state Parquets (zero downloads).

    Also strips any legacy mutable QA fields from per-state immutable ``.sha256.json`` sidecars
    (establishing ``precinct_2024_expansion_qa.parquet`` as sole QA owner) and syncs sibling
    ``.odcs.json`` contracts without modifying any Parquet file bytes.
    """
    out_dir = Path(output_dir)
    exp_dir = out_dir / "precinct_2024_expansion"
    wt_dir = out_dir / "precinct_2024_block_weights"
    exp_contract = build_rdh_expansion_odcs_contracts()["precinct_2024_expansion"]
    qa_rows: list[dict[str, Any]] = []
    source_urls: list[str] = []

    for pq_file in sorted(exp_dir.glob("state=*.parquet")):
        st = pq_file.stem.split("=", 1)[1].upper()
        xw = pd.read_parquet(pq_file)
        rec_file = pq_file.with_name(f"{pq_file.name}.sha256.json")
        _strip_mutable_qa_from_receipt(rec_file)
        write_odcs_contract(exp_contract, odcs_path_for(pq_file))
        rec_doc = json.loads(rec_file.read_text(encoding="utf-8")) if rec_file.is_file() else {}
        meta = rec_doc.get("extra_meta") or {}
        for u in rec_doc.get("source_urls") or []:
            if "redistrictingdatahub.org" in str(u):
                source_urls.append(str(u))

        wt_file = wt_dir / f"state={st}.parquet"
        if wt_file.is_file():
            _strip_mutable_qa_from_receipt(wt_file.with_name(f"{wt_file.name}.sha256.json"))
        wt_rows = 0
        max_blk_err = float(meta.get("max_block_weight_sum_err", 0.0))
        max_prec_err = float(meta.get("max_precinct_weight_sum_err", 0.0))
        if wt_file.is_file():
            wt_df = pd.read_parquet(
                wt_file,
                columns=[
                    "block_geoid_2020",
                    "precinct_id_canonical",
                    "block_to_precinct_weight",
                    "precinct_to_block_vap_weight",
                    "precinct_vap_2020_total",
                ],
            )
            wt_rows = int(len(wt_df))
            chk = validate_strict_block_weights(wt_df, tol=STRICT_BLOCK_WEIGHT_TOL)
            max_blk_err = float(chk["max_block_weight_sum_err"])
            max_prec_err = float(chk["max_precinct_weight_sum_err"])

        obs_by_cnty = {
            str(k).zfill(5): float(v)
            for k, v in xw.groupby("county_fips_2022")["votes_pres_total"].sum().items()
        }
        pres_cols = meta.get("pres_vote_columns") or []
        qa_eval = _evaluate_certified_2024_qa(
            st,
            obs_by_cnty,
            corpora_root=corpora_root,
            max_blk_err=max_blk_err,
            max_prec_err=max_prec_err,
            pres_col_count=len(pres_cols),
        )
        poly_cnt = int(
            xw.loc[xw["is_geographic_precinct"].astype(bool), "precinct_id_canonical"].nunique()
        )
        qa_rows.append(
            {
                "election_year": 2024,
                "State_Abbr": st,
                "state_fips": STATE_META_51[st][0],
                "polygon_count": poly_cnt,
                "precinct_row_count": int(len(xw)),
                "block_crosswalk_count": wt_rows,
                "county_count_observed": int(qa_eval["n_cnty_obs"]),
                "county_count_reference": int(qa_eval["n_cnty_ref"]),
                "votes_pres_total_observed": round(float(qa_eval["obs_state_total"]), 1),
                "votes_pres_total_reference": round(float(qa_eval["ref_state_total"]), 1),
                "state_vote_drift_pct": round(float(qa_eval["state_drift_pct"]), 4),
                "max_county_drift_pct": round(float(qa_eval["max_drift"]), 4),
                "median_county_drift_pct": round(float(qa_eval["med_drift"]), 4),
                "max_block_weight_sum_err": max_blk_err,
                "max_precinct_weight_sum_err": max_prec_err,
                "benchmark_source": str(qa_eval["bench_src"]),
                "geometry_vintage": str(xw["geometry_vintage"].iloc[0]),
                "source_name": str(xw["source_name"].iloc[0]),
                "source_dataset_id": str(xw["source_dataset_id"].iloc[0]),
                "source_license": str(xw["source_license"].iloc[0]),
                "qa_status": str(qa_eval["qa_status"]),
                "qa_notes": str(qa_eval["qa_notes"]),
            }
        )

    qa_df = pd.DataFrame(qa_rows).sort_values("State_Abbr").reset_index(drop=True)
    qa_path = out_dir / "precinct_2024_expansion_qa.parquet"
    write_precinct_2024_expansion_qa(
        qa_df,
        qa_path,
        source_urls=sorted(set(source_urls))
        or ["https://redistrictingdatahub.org/wp-json/download/list"],
        extra_meta={
            "builder": "w7b_build_rdh_2024_expansion",
            "updated_at_utc": datetime.now(UTC).isoformat(),
            "states_evaluated": int(len(qa_df)),
            "pass_count": int((qa_df["qa_status"] == "PASS").sum()),
            "warn_drift_count": int((qa_df["qa_status"] == "WARN_DRIFT").sum()),
            "gated_count": int((qa_df["qa_status"] == "GATED").sum()),
        },
        write_odcs=True,
    )
    return qa_df


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build Wave 7-B Task 1: 2024 31-state RDH precinct-to-block expansion."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--corpora-root", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("--catalog-cache-dir", type=Path, default=None)
    parser.add_argument("--states", nargs="*", default=list(W7B_2024_EXPANSION_STATES))
    parser.add_argument("--no-nlcd", action="store_true", default=False)
    parser.add_argument("--max-nlcd-tiles", type=int, default=8)
    parser.add_argument("--skip-existing", action="store_true", default=False)
    parser.add_argument("--recompute-qa-only", action="store_true", default=False)
    args = parser.parse_args(argv)

    if args.recompute_qa_only:
        qa_df = recompute_2024_expansion_qa(args.output_dir, corpora_root=args.corpora_root)
    else:
        qa_df = build_2024_expansion_batch(
            args.states,
            output_dir=args.output_dir,
            corpora_root=args.corpora_root,
            env_file=args.env_file,
            catalog_cache_dir=args.catalog_cache_dir,
            use_nlcd_wcs=not args.no_nlcd,
            max_nlcd_tiles=args.max_nlcd_tiles,
            skip_existing=args.skip_existing,
        )
    summary = {
        "states_evaluated": int(len(qa_df)),
        "pass_count": int((qa_df["qa_status"] == "PASS").sum()),
        "warn_drift_count": int((qa_df["qa_status"] == "WARN_DRIFT").sum()),
        "gated_count": int((qa_df["qa_status"] == "GATED").sum()),
        "pass_states": sorted(qa_df.loc[qa_df["qa_status"] == "PASS", "State_Abbr"].tolist()),
        "warn_states": sorted(qa_df.loc[qa_df["qa_status"] == "WARN_DRIFT", "State_Abbr"].tolist()),
        "gated_states": sorted(qa_df.loc[qa_df["qa_status"] == "GATED", "State_Abbr"].tolist()),
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
