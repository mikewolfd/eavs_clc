"""Task 2 offline builder: 2026 General Election precinct expansion (RDH 6-state + MEDSL 2026).

Pulls live RDH 2026 General Election Precinct-Level Results & Boundaries (`SHP`) for:
``FL`` (all 67 counties), ``MD``, ``VT``, ``SC``, ``MS``, ``NE``; overlays onto Census 2020
P.L. 94-171 blocks (1 state at a time stream-and-shred with ``>= 21.5 GiB`` disk floor);
cross-checks ``SC`` and ``VT`` against MEDSL 2026 (`doi:10.7910/DVN/MZDYO0`); and normalizes
MEDSL 2026 tabular precinct returns for ``ID`` and ``OK`` under ``cycle=2026``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
import re
import shutil
import time
from typing import Any

import duckdb
import geopandas as gpd
from loguru import logger
import numpy as np
import pandas as pd

from companions.common import assert_disk_headroom
from companions.crosswalks.precinct_block_spine import (
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
)
from companions.crosswalks.rdh_precinct_expansion import (
    G26_CONTEST_COL_RE,
    STRICT_BLOCK_WEIGHT_TOL,
    W7B_2026_MEDSL_STATES,
    W7B_2026_RDH_STATES,
    parse_g26_contest_column,
    validate_strict_block_weights,
    write_precinct_2026_rdh,
    write_precinct_2026_rdh_qa,
)
from companions.protocols.rdh_api import (
    download_rdh_dataset,
    fetch_rdh_catalog,
    strip_rdh_secrets_from_url,
)
from scripts.dreams.precinct_rdh.build_rdh_2024_expansion import (
    MIN_FREE_DISK_GIB_W7B,
    _extract_precinct_raw_labels,
    _free_disk_gib,
    _overlay_with_sliver_fallback,
    _resolve_county_fips_series,
    _select_rdh_shapefile_member,
    fetch_tiger2020_blocks_vsizip,
    load_state_county_lookup,
)
from scripts.dreams.precinct_spine.blocks import (
    CENSUS_PL_BASE_URL,
    TIGER2020_STATE_BLOCK_URL,
    WGS84_CRS,
    aggregate_precinct_demographics_from_weights,
)
from scripts.dreams.precinct_spine.build_state_spine import (
    STATE_META_51,
    fetch_census_pl94_blocks_51,
)
from scripts.dreams.precinct_spine.canary_oracle import _safe_dissolve_by_canonical
from scripts.dreams.precinct_spine.das_uncertainty import attach_das_uncertainty_columns

RDH_2026_LICENSE: str = "RDH Non-Commercial / VEST CC BY 4.0"
MEDSL_2026_DOI: str = "doi:10.7910/DVN/MZDYO0"
MEDSL_2026_LICENSE: str = "CC0-1.0 (MIT Election Data and Science Lab)"

_G26_COL_RE = G26_CONTEST_COL_RE
_G26_OFFICE_PRIORITY: tuple[str, ...] = (
    "GOV",
    "USS",
    "ATG",
    "SOS",
    "TRE",
    "AUD",
    "LTG",
    "AGR",
    "INS",
    "SUP",
    "CON",
    "SEN",
)
_SUMMARY_SKIP_RE = re.compile(r"^(?:TOT|TOTAL|UND|OV|OVR|BLK|BLANK|INV)", re.I)
_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]+")

_OFFICE_TO_MEDSL: dict[str, tuple[str, ...]] = {
    "GOV": ("GOVERNOR",),
    "USS": ("US SENATE", "UNITED STATES SENATOR"),
    "CON": ("US HOUSE", "US REPRESENTATIVE", "UNITED STATES REPRESENTATIVE"),
    "ATG": ("ATTORNEY GENERAL",),
    "SOS": ("SECRETARY OF STATE",),
}


def _select_top_2026_contest(
    df: pd.DataFrame,
) -> tuple[str, pd.Series, pd.Series, pd.Series, int, list[str]]:
    """Select highest-turnout 2026 contest -> `(office, dem, rep, oth, n_contests, cols)`."""
    by_office: dict[str, list[tuple[str, str]]] = {}
    for raw_c in df.columns:
        c = str(raw_c)
        if c == "geometry":
            continue
        parsed = parse_g26_contest_column(c)
        if parsed is None:
            continue
        office, party, cand = parsed
        if _SUMMARY_SKIP_RE.match(cand):
            continue
        # Collapse districted US House columns (CON1, CON2, ...) into CON
        if re.match(r"^CON\d+$", office):
            office = "CON"
        by_office.setdefault(office, []).append((c, party))

    if not by_office:
        raise ValueError(f"No G26* election columns found; sample={list(df.columns)[:25]}")

    # Prefer statewide top-of-ticket offices (GOV, USS, ATG, SOS, CON), breaking ties by total votes
    office_totals: dict[str, float] = {}
    for off, col_list in by_office.items():
        tot = 0.0
        for col, _ in col_list:
            tot += float(pd.to_numeric(df[col], errors="coerce").fillna(0.0).clip(lower=0.0).sum())
        office_totals[off] = tot

    chosen: str | None = None
    for pref in _G26_OFFICE_PRIORITY:
        if pref in office_totals and office_totals[pref] > 0.0:
            # Prefer GOV/USS over minor offices; pick max turnout among GOV and USS if both present
            if pref in {"GOV", "USS"}:
                top_pair = [o for o in ("GOV", "USS") if office_totals.get(o, 0.0) > 0.0]
                chosen = max(top_pair, key=lambda o: office_totals[o])
            else:
                chosen = pref
            break
    if chosen is None:
        chosen = max(office_totals, key=lambda o: office_totals[o])

    dem = np.zeros(len(df), dtype=np.float64)
    rep = np.zeros(len(df), dtype=np.float64)
    oth = np.zeros(len(df), dtype=np.float64)
    used_cols: list[str] = []
    for col, party in by_office[chosen]:
        vals = (
            pd.to_numeric(df[col], errors="coerce")
            .fillna(0.0)
            .clip(lower=0.0)
            .to_numpy(dtype=np.float64)
        )
        used_cols.append(col)
        if party == "D":
            dem += vals
        elif party == "R":
            rep += vals
        else:
            oth += vals

    return (
        chosen,
        pd.Series(dem, index=df.index),
        pd.Series(rep, index=df.index),
        pd.Series(oth, index=df.index),
        int(len(by_office)),
        used_cols,
    )


def _lookup_medsl_2026_total(corpora_root: Path, state_abbr: str, office_code: str) -> float | None:
    medsl26_pq = (
        Path(corpora_root)
        / "w5_expansion"
        / "5a_precinct_ca_fl"
        / "acad_medsl_2024_2026_official_gh"
        / "medsl_2026_official_precinct.parquet"
    )
    if not medsl26_pq.is_file():
        return None
    office_names = _OFFICE_TO_MEDSL.get(office_code.upper())
    if not office_names:
        return None
    con = duckdb.connect()
    in_clause = ", ".join(f"'{x}'" for x in office_names)
    row = con.execute(
        f"""
        SELECT SUM(COALESCE(votes, 0))
        FROM read_parquet('{medsl26_pq.as_posix()}')
        WHERE State_Abbr = '{state_abbr.upper()}'
          AND UPPER(TRIM(office)) IN ({in_clause})
          AND COALESCE(is_mode_total_duplicate, FALSE) = FALSE
          AND COALESCE(is_residual_or_non_candidate, FALSE) = FALSE
        """
    ).fetchone()
    if row and row[0] is not None and float(row[0]) > 0.0:
        return float(row[0])
    return None


def discover_rdh_2026_targets(
    states: Sequence[str],
    *,
    env_file: Path | None = None,
    cache_dir: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Query authenticated RDH catalog to resolve exact 2026 precinct SHP download entries."""
    cat_df, _, _ = fetch_rdh_catalog(states, env_file=env_file, cache_dir=cache_dir)
    targets: dict[str, dict[str, Any]] = {}
    for st in [s.strip().upper() for s in states]:
        sub = cat_df[
            (cat_df["State_Abbr"] == st)
            & (cat_df["format"] == "SHP")
            & (
                cat_df["filename"].str.contains(r"2026_gen_prec", case=False, na=False)
                | (
                    cat_df["title"].str.contains("2026", na=False)
                    & cat_df["title"].str.contains("General Election", case=False, na=False)
                    & cat_df["title"].str.contains("Boundaries", case=False, na=False)
                    & ~cat_df["title"].str.contains("Disaggregated", case=False, na=False)
                )
            )
        ]
        if sub.empty:
            logger.warning(f"No RDH 2026 precinct SHP discovered for {st}")
            continue
        row = sub.iloc[0]
        targets[st] = {
            "state_abbr": st,
            "filename": str(row["filename"]),
            "dataset_id": str(row["dataset_id"] or ""),
            "title": str(row["title"] or ""),
            "url": str(row["download_url_sanitized"]),
        }
    return targets


def build_single_state_rdh_2026(
    state_abbr: str,
    target_info: dict[str, Any],
    *,
    output_dir: Path,
    corpora_root: Path,
    env_file: Path | None = None,
    use_nlcd_wcs: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
) -> dict[str, Any]:
    """Stream-and-shred one live 2026 RDH state SHP + 2020 Census block VAP overlay."""
    st = state_abbr.strip().upper()
    st_fips, st_slug, _ = STATE_META_51[st]
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=min_free_gib)

    stage_dir = Path("/private/tmp") / f"w7b_stage_2026_{st}"
    if stage_dir.exists():
        shutil.rmtree(stage_dir, ignore_errors=True)
    stage_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()

    try:
        rdh_zip = stage_dir / f"{st.lower()}_2026_gen_prec.zip"
        _, rdh_sha, safe_url = download_rdh_dataset(
            target_info["url"],
            rdh_zip,
            dataset_id=target_info["dataset_id"] or None,
            env_file=env_file,
            min_free_gib=min_free_gib,
            timeout=300.0,
        )
        shp_member = _select_rdh_shapefile_member(rdh_zip, cycle_tag="26")
        gdf = gpd.read_file(f"zip://{rdh_zip}!{shp_member}", engine="pyogrio")
        rdh_zip.unlink(missing_ok=True)
        if gdf.crs is None:
            gdf = gdf.set_crs(WGS84_CRS)
        logger.info(f"2026 {st}: loaded {len(gdf):,} rows from {Path(shp_member).name}")

        office, v_dem, v_rep, v_oth, n_contests, used_cols = _select_top_2026_contest(gdf)
        county_gdf, valid_fips, exact_nm, loose_nm = load_state_county_lookup(corpora_root, st)
        gdf["county_fips_2022"] = _resolve_county_fips_series(
            gdf,
            state_abbr=st,
            county_gdf=county_gdf,
            valid_fips=valid_fips,
            exact_name_map=exact_nm,
            loose_name_map=loose_nm,
        )
        gdf["votes_top_dem"] = v_dem
        gdf["votes_top_rep"] = v_rep
        gdf["votes_top_other"] = v_oth
        gdf["votes_top_total"] = v_dem + v_rep + v_oth
        gdf["precinct_raw"] = _extract_precinct_raw_labels(gdf)

        # Quarantine positive-vote rows lacking county_fips_2022 instead of silently dropping them
        null_cnty = gdf["county_fips_2022"].isna()
        if null_cnty.any():
            pos_null = null_cnty & (gdf["votes_top_total"].astype(float) > 0.0)
            if pos_null.any():
                if st == "CT":
                    raise ValueError(
                        f"2026 CT has {int(pos_null.sum())} positive-vote row(s) with null "
                        "county_fips_2022; CT requires Planning Regions 09110-09190."
                    )
                q_votes = float(gdf.loc[pos_null, "votes_top_total"].sum())
                logger.warning(
                    f"2026 {st}: quarantining {int(pos_null.sum())} positive-vote row(s) "
                    f"({q_votes:,.0f} votes) with null county_fips_2022 into {st_fips}000"
                )
                gdf.loc[pos_null, "county_fips_2022"] = f"{st_fips}000"
                gdf.loc[pos_null, "geometry"] = None
                gdf.loc[pos_null, "precinct_raw"] = "UNASSIGNED_COUNTY__" + gdf.loc[
                    pos_null, "precinct_raw"
                ].astype(str)
            zero_null = gdf["county_fips_2022"].isna()
            if zero_null.any():
                gdf = gdf.loc[~zero_null].copy().reset_index(drop=True)

        seen: dict[tuple[str, str], int] = {}
        uniq_raw: list[str] = []
        for cf, pr in zip(
            gdf["county_fips_2022"].astype(str).tolist(),
            gdf["precinct_raw"].astype(str).tolist(),
            strict=True,
        ):
            c = seen.get((cf, pr), 0) + 1
            seen[(cf, pr)] = c
            uniq_raw.append(pr if c == 1 else f"{pr}__DUP{c}")
        gdf["precinct_raw"] = uniq_raw

        cids: list[str] = []
        is_geos: list[bool] = []
        for cf, pr, geom in zip(
            gdf["county_fips_2022"].astype(str).tolist(),
            gdf["precinct_raw"].astype(str).tolist(),
            gdf.geometry.tolist(),
            strict=True,
        ):
            slug = _NON_ALNUM_RE.sub("_", pr.upper()).strip("_") or "EMPTY"
            has_poly = geom is not None and (not geom.is_empty)
            cids.append(f"2026:{st}:{cf}:{slug}")
            is_geos.append(bool(has_poly))

        # Guarantee distinct precinct_id_canonical for distinct rows
        if len(set(cids)) < len(cids):
            c_seen: dict[str, int] = {}
            uniq_cids: list[str] = []
            for cid in cids:
                cnt = c_seen.get(cid, 0) + 1
                c_seen[cid] = cnt
                uniq_cids.append(cid if cnt == 1 else f"{cid}_{cnt}")
            cids = uniq_cids

        gdf["precinct_id_canonical"] = cids
        gdf["is_geographic_precinct"] = is_geos

        geo_mask = gdf["is_geographic_precinct"].astype(bool)
        gis_unique = _safe_dissolve_by_canonical(
            gdf.loc[geo_mask, ["precinct_id_canonical", "county_fips_2022", "geometry"]].copy()
        )
        polygon_count = int(len(gis_unique))

        pl_df = fetch_census_pl94_blocks_51(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )
        blk_gdf = fetch_tiger2020_blocks_vsizip(
            st, stage_dir, disk_check_dir=out_dir, min_free_gib=min_free_gib
        )
        wt_df, _ = _overlay_with_sliver_fallback(
            gis_unique,
            blk_gdf,
            pl_df,
            election_year=2026,
            state_abbr=st,
            use_nlcd_wcs=use_nlcd_wcs,
            max_nlcd_tiles=4 if use_nlcd_wcs else 0,
        )
        wt_check = validate_strict_block_weights(wt_df, tol=STRICT_BLOCK_WEIGHT_TOL)
        max_blk_err = float(
            max(wt_check["max_block_weight_sum_err"], wt_check["max_precinct_weight_sum_err"])
        )
        prec_demo = aggregate_precinct_demographics_from_weights(wt_df)

        out_df = pd.DataFrame(
            {
                "cycle": 2026,
                "election_year": 2026,
                "State_Abbr": st,
                "county_fips_2020": None if st == "CT" else gdf["county_fips_2022"].astype(str),
                "county_fips_2022": gdf["county_fips_2022"].astype(str),
                "precinct_raw": gdf["precinct_raw"].astype(str),
                "precinct_id_canonical": gdf["precinct_id_canonical"].astype(str),
                "is_geographic_precinct": gdf["is_geographic_precinct"].astype(bool),
                "geometry_vintage": "2026_rdh_precinct",
                "source_name": "rdh_2026_gen_prec",
                "source_dataset_id": target_info["dataset_id"],
                "source_license": RDH_2026_LICENSE,
                "top_contest_office": office,
                "votes_top_dem": gdf["votes_top_dem"].astype(float),
                "votes_top_rep": gdf["votes_top_rep"].astype(float),
                "votes_top_other": gdf["votes_top_other"].astype(float),
                "votes_top_total": gdf["votes_top_total"].astype(float),
                "contest_count": n_contests,
            }
        )
        out_df = out_df.merge(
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
        out_df["weight_basis"] = out_df["weight_basis"].fillna(WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY)
        out_df["n_blocks_2020"] = out_df["n_blocks_2020"].fillna(0).astype(np.int64)
        out_df["race_taxonomy_vintage"] = RACE_TAXONOMY_VINTAGE_OMB_1997
        out_df = attach_das_uncertainty_columns(out_df)

        obs_tot = float(out_df["votes_top_total"].sum())
        n_cnty = int(out_df["county_fips_2022"].nunique())
        medsl_ref = _lookup_medsl_2026_total(corpora_root, st, office)
        medsl_drift = (
            abs(obs_tot - medsl_ref) / medsl_ref * 100.0
            if (medsl_ref is not None and medsl_ref > 0.0)
            else None
        )

        qa_status = "PASS"
        notes = [f"top_office={office}", f"cols={len(used_cols)}", f"counties={n_cnty}"]
        if medsl_drift is not None:
            notes.append(f"medsl26_drift={medsl_drift:.4f}%")
            if medsl_drift > 0.50:
                qa_status = "WARN_DRIFT"
        if not bool(wt_check["ok"]):
            qa_status = "GATED"
            notes.append(f"weight_err={max_blk_err:.2e}")

        src_urls = [
            strip_rdh_secrets_from_url(safe_url),
            TIGER2020_STATE_BLOCK_URL.format(state_fips=st_fips),
            f"{CENSUS_PL_BASE_URL}/{st_slug}/{st.lower()}2020.pl.zip",
        ]
        pq_path = out_dir / "precinct_2026_rdh" / f"state={st}.parquet"
        write_precinct_2026_rdh(
            out_df,
            pq_path,
            source_urls=src_urls,
            raw_sha256={target_info["filename"]: rdh_sha},
            extra_meta={
                "builder": "w7b_build_rdh_2026_expansion",
                "cycle": 2026,
                "top_contest_office": office,
                "top_contest_columns": used_cols,
                "county_count": n_cnty,
                "medsl_2026_reference_total": medsl_ref,
                "medsl_2026_drift_pct": round(medsl_drift, 4) if medsl_drift is not None else None,
                "max_block_weight_sum_err": max_blk_err,
            },
            write_odcs=True,
        )
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)

    elapsed = round(time.monotonic() - t0, 1)
    logger.info(
        f"Finished 2026 RDH {st} in {elapsed}s -> {qa_status} "
        f"(polys={polygon_count:,}, counties={n_cnty}, office={office}, "
        f"votes={obs_tot:,.0f}, free={_free_disk_gib(out_dir):.2f} GiB)"
    )
    return {
        "cycle": 2026,
        "State_Abbr": st,
        "state_fips": st_fips,
        "polygon_count": polygon_count,
        "precinct_row_count": int(len(out_df)),
        "block_crosswalk_count": int(len(wt_df)),
        "county_count_observed": n_cnty,
        "top_contest_office": office,
        "votes_top_total": round(obs_tot, 1),
        "medsl_2026_reference_total": round(medsl_ref, 1) if medsl_ref is not None else np.nan,
        "medsl_2026_drift_pct": round(medsl_drift, 4) if medsl_drift is not None else np.nan,
        "max_block_weight_sum_err": max_blk_err,
        "geometry_vintage": "2026_rdh_precinct",
        "source_name": "rdh_2026_gen_prec",
        "source_dataset_id": target_info["dataset_id"],
        "source_license": RDH_2026_LICENSE,
        "qa_status": qa_status,
        "qa_notes": "; ".join(notes),
    }


def build_medsl_2026_tabular_state(
    state_abbr: str,
    *,
    output_dir: Path,
    corpora_root: Path,
) -> dict[str, Any] | None:
    """Normalize local MEDSL 2026 (DVN/MZDYO0) tabular precinct returns for non-RDH 2026 states."""
    st = state_abbr.strip().upper()
    st_fips = STATE_META_51[st][0]
    medsl26_pq = (
        Path(corpora_root)
        / "w5_expansion"
        / "5a_precinct_ca_fl"
        / "acad_medsl_2024_2026_official_gh"
        / "medsl_2026_official_precinct.parquet"
    )
    if not medsl26_pq.is_file():
        return None
    con = duckdb.connect()
    off_rows = con.execute(
        f"""
        SELECT UPPER(TRIM(office)) AS off_name, SUM(COALESCE(votes, 0)) AS tot
        FROM read_parquet('{medsl26_pq.as_posix()}')
        WHERE State_Abbr = '{st}'
          AND UPPER(TRIM(office)) IN ('GOVERNOR', 'US SENATE', 'US HOUSE', 'ATTORNEY GENERAL')
          AND COALESCE(is_mode_total_duplicate, FALSE) = FALSE
          AND COALESCE(is_residual_or_non_candidate, FALSE) = FALSE
        GROUP BY 1 ORDER BY 2 DESC
        """
    ).fetchall()
    if not off_rows:
        return None
    top_off_full = str(off_rows[0][0])
    office_code = {
        "GOVERNOR": "GOV",
        "US SENATE": "USS",
        "US HOUSE": "CON",
        "ATTORNEY GENERAL": "ATG",
    }.get(top_off_full, top_off_full[:6])

    df = con.execute(
        f"""
        SELECT county_fips_2022,
               COALESCE(NULLIF(TRIM(CAST(precinct AS VARCHAR)), ''), 'COUNTY_WIDE') AS precinct_raw,
               SUM(
                   CASE WHEN UPPER(COALESCE(party_simplified, '')) = 'DEMOCRAT'
                        THEN COALESCE(votes, 0) ELSE 0 END
               ) AS votes_top_dem,
               SUM(
                   CASE WHEN UPPER(COALESCE(party_simplified, '')) = 'REPUBLICAN'
                        THEN COALESCE(votes, 0) ELSE 0 END
               ) AS votes_top_rep,
               SUM(
                   CASE WHEN UPPER(COALESCE(party_simplified, '')) NOT IN ('DEMOCRAT', 'REPUBLICAN')
                        THEN COALESCE(votes, 0) ELSE 0 END
               ) AS votes_top_other,
               SUM(COALESCE(votes, 0)) AS votes_top_total
        FROM read_parquet('{medsl26_pq.as_posix()}')
        WHERE State_Abbr = '{st}'
          AND UPPER(TRIM(office)) = '{top_off_full}'
          AND COALESCE(is_mode_total_duplicate, FALSE) = FALSE
          AND COALESCE(is_residual_or_non_candidate, FALSE) = FALSE
          AND county_fips_2022 IS NOT NULL
        GROUP BY 1, 2
        """
    ).fetchdf()
    if df.empty:
        return None

    df["county_fips_2022"] = df["county_fips_2022"].astype(str).str.zfill(5)
    cids = [
        f"2026:{st}:{cf}:{_NON_ALNUM_RE.sub('_', pr.upper()).strip('_') or 'EMPTY'}"
        for cf, pr in zip(df["county_fips_2022"].tolist(), df["precinct_raw"].tolist(), strict=True)
    ]
    if len(set(cids)) < len(cids):
        c_seen: dict[str, int] = {}
        uniq_cids: list[str] = []
        for cid in cids:
            cnt = c_seen.get(cid, 0) + 1
            c_seen[cid] = cnt
            uniq_cids.append(cid if cnt == 1 else f"{cid}_{cnt}")
        cids = uniq_cids
    out_df = pd.DataFrame(
        {
            "cycle": 2026,
            "election_year": 2026,
            "State_Abbr": st,
            "county_fips_2020": None if st == "CT" else df["county_fips_2022"],
            "county_fips_2022": df["county_fips_2022"],
            "precinct_raw": df["precinct_raw"].astype(str),
            "precinct_id_canonical": cids,
            "is_geographic_precinct": False,
            "geometry_vintage": "2026_medsl_tabular",
            "source_name": "medsl_2026_dv_mzdyo0",
            "source_dataset_id": MEDSL_2026_DOI,
            "source_license": MEDSL_2026_LICENSE,
            "top_contest_office": office_code,
            "votes_top_dem": df["votes_top_dem"].astype(float),
            "votes_top_rep": df["votes_top_rep"].astype(float),
            "votes_top_other": df["votes_top_other"].astype(float),
            "votes_top_total": df["votes_top_total"].astype(float),
            "contest_count": int(len(off_rows)),
            "vap_2020_est": np.nan,
            "hvap_share_2020": np.nan,
            "bvap_share_2020": np.nan,
            "wvap_share_2020": np.nan,
            "avap_share_2020": np.nan,
            "das_small_area_risk_flag": False,
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
            "weight_basis": WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
            "n_blocks_2020": np.zeros(len(df), dtype=np.int64),
        }
    )
    pq_path = Path(output_dir) / "precinct_2026_rdh" / f"state={st}.parquet"
    write_precinct_2026_rdh(
        out_df,
        pq_path,
        source_urls=[
            "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/MZDYO0"
        ],
        extra_meta={
            "builder": "w7b_build_rdh_2026_expansion",
            "source_doi": MEDSL_2026_DOI,
            "top_contest_office": office_code,
        },
        write_odcs=True,
    )
    tot = float(out_df["votes_top_total"].sum())
    n_cnty = int(out_df["county_fips_2022"].nunique())
    return {
        "cycle": 2026,
        "State_Abbr": st,
        "state_fips": st_fips,
        "polygon_count": 0,
        "precinct_row_count": int(len(out_df)),
        "block_crosswalk_count": 0,
        "county_count_observed": n_cnty,
        "top_contest_office": office_code,
        "votes_top_total": round(tot, 1),
        "medsl_2026_reference_total": round(tot, 1),
        "medsl_2026_drift_pct": 0.0,
        "max_block_weight_sum_err": 0.0,
        "geometry_vintage": "2026_medsl_tabular",
        "source_name": "medsl_2026_dv_mzdyo0",
        "source_dataset_id": MEDSL_2026_DOI,
        "source_license": MEDSL_2026_LICENSE,
        "qa_status": "PASS",
        "qa_notes": f"tabular_only_medsl26; top_office={office_code}; counties={n_cnty}",
    }


def build_2026_expansion_all(
    *,
    output_dir: Path,
    corpora_root: Path,
    env_file: Path | None = None,
    catalog_cache_dir: Path | None = None,
    rdh_states: Sequence[str] = W7B_2026_RDH_STATES,
    medsl_extra_states: Sequence[str] = ("ID", "OK"),
    skip_existing: bool = False,
) -> pd.DataFrame:
    """Build 6 live RDH 2026 boundary states + MEDSL 2026 tabular states and write QA Parquet."""
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    qa_path = out_dir / "precinct_2026_rdh_qa.parquet"

    existing_qa: dict[str, dict[str, Any]] = {}
    if qa_path.is_file():
        for rec in pd.read_parquet(qa_path).to_dict(orient="records"):
            existing_qa[str(rec["State_Abbr"]).upper()] = rec

    clean_rdh = [s.strip().upper() for s in rdh_states]
    to_query = [
        st
        for st in clean_rdh
        if not (
            skip_existing
            and st in existing_qa
            and (out_dir / "precinct_2026_rdh" / f"state={st}.parquet").is_file()
        )
    ]
    targets = (
        discover_rdh_2026_targets(to_query, env_file=env_file, cache_dir=catalog_cache_dir)
        if to_query
        else {}
    )

    source_urls: list[str] = ["https://redistrictingdatahub.org/wp-json/download/list"]
    for st in clean_rdh:
        pq_st = out_dir / "precinct_2026_rdh" / f"state={st}.parquet"
        if skip_existing and st in existing_qa and pq_st.is_file():
            logger.info(f"Skipping existing 2026 {st}")
            continue
        tinfo = targets.get(st)
        if not tinfo:
            continue
        source_urls.append(strip_rdh_secrets_from_url(tinfo["url"]))
        existing_qa[st] = build_single_state_rdh_2026(
            st,
            tinfo,
            output_dir=out_dir,
            corpora_root=corpora_root,
            env_file=env_file,
            use_nlcd_wcs=False,
        )

    for st in [s.strip().upper() for s in medsl_extra_states]:
        pq_st = out_dir / "precinct_2026_rdh" / f"state={st}.parquet"
        if skip_existing and st in existing_qa and pq_st.is_file():
            continue
        if st in existing_qa and existing_qa[st].get("geometry_vintage") == "2026_rdh_precinct":
            continue
        rec = build_medsl_2026_tabular_state(st, output_dir=out_dir, corpora_root=corpora_root)
        if rec is not None:
            existing_qa[st] = rec
            source_urls.append(
                "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/MZDYO0"
            )

    qa_df = (
        pd.DataFrame([existing_qa[k] for k in sorted(existing_qa)])
        .sort_values("State_Abbr")
        .reset_index(drop=True)
    )
    write_precinct_2026_rdh_qa(
        qa_df,
        qa_path,
        source_urls=sorted(set(source_urls)),
        extra_meta={
            "builder": "w7b_build_rdh_2026_expansion",
            "updated_at_utc": datetime.now(UTC).isoformat(),
            "rdh_boundary_states": sorted(
                qa_df.loc[qa_df["geometry_vintage"] == "2026_rdh_precinct", "State_Abbr"].tolist()
            ),
            "medsl_tabular_states": sorted(
                qa_df.loc[qa_df["geometry_vintage"] == "2026_medsl_tabular", "State_Abbr"].tolist()
            ),
            "medsl_2026_checked_states": list(W7B_2026_MEDSL_STATES),
        },
        write_odcs=True,
    )
    return qa_df


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build Wave 7-B Task 2: 2026 6-state RDH boundary + MEDSL 2026 expansion."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--corpora-root", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("--catalog-cache-dir", type=Path, default=None)
    parser.add_argument("--rdh-states", nargs="*", default=list(W7B_2026_RDH_STATES))
    parser.add_argument("--medsl-states", nargs="*", default=["ID", "OK"])
    parser.add_argument("--skip-existing", action="store_true", default=False)
    args = parser.parse_args(argv)

    qa_df = build_2026_expansion_all(
        output_dir=args.output_dir,
        corpora_root=args.corpora_root,
        env_file=args.env_file,
        catalog_cache_dir=args.catalog_cache_dir,
        rdh_states=args.rdh_states,
        medsl_extra_states=args.medsl_states,
        skip_existing=args.skip_existing,
    )
    print(
        qa_df[
            [
                "State_Abbr",
                "polygon_count",
                "county_count_observed",
                "top_contest_office",
                "votes_top_total",
                "medsl_2026_drift_pct",
                "qa_status",
            ]
        ].to_string(index=False)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
