"""Task 3 offline builder: Census RDO 2027 BEFs, Google BlueDown 2020, and AWS PPMF DAS canary.

Strict disk-hygiene guardrails:
- Checks ``assert_disk_headroom(output_dir, min_free_gib=21.5)`` before every remote download.
- Streams and shreds ``cd120.zip``, ``sldl26.zip``, ``sldu26.zip``, and BlueDown ZIP
  one archive at a time inside ``try/finally`` (peak transient disk <= 250 MB).
- Streams Census AWS ``PPMF20_1_PER.csv.gz .. PPMF20_K_PER.csv.gz`` directly through memory/pipes
  filtering strictly for the single canary state (``DE`` FIPS ``10`` or ``WY`` FIPS ``56``) with
  ZERO persistent raw microdata bytes written to disk.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from datetime import UTC, datetime
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time
from typing import Any
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import assert_disk_headroom
from companions.crosswalks.das_bluedown_crosswalk import (
    BLUEDOWN_ARCHIVE_URL,
    BLUEDOWN_BLOCKS_SCHEMA,
    BLUEDOWN_DATAVERSE_DOI,
    CENSUS_AWS_PPMF_BASE_URL,
    CENSUS_RDO_2027_CD120_URL,
    CENSUS_RDO_2027_SLDL26_URL,
    CENSUS_RDO_2027_SLDU26_URL,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    build_das_bluedown_odcs_contracts,
    write_bluedown_diagnostics,
    write_census_rdo_2027_bef,
    write_das_ppmf_replicate_canary,
)
from companions.crosswalks.precinct_block_spine import odcs_path_for
from companions.odcs import assert_odcs_arrow_parity, write_odcs_contract
from eavs.download import DEFAULT_USER_AGENT
from eavs.fips import STATE_ABBR_TO_FIPS
from eavs.io import file_sha256
from scripts.dreams.precinct_spine.blocks import CENSUS_PL_BASE_URL
from scripts.dreams.precinct_spine.build_state_spine import STATE_META_51
from scripts.dreams.precinct_spine.das_uncertainty import (
    DAS_HIGH_ENTROPY_THRESHOLD,
    DAS_MIXED_SMALL_AREA_VAP_THRESHOLD,
    DAS_SMALL_AREA_VAP_THRESHOLD,
    estimate_das_uncertainty,
    shannon_racial_entropy,
)

MIN_FREE_DISK_GIB_W7B: float = 21.5
FIPS_TO_STATE_ABBR: dict[str, str] = {v: k for k, v in STATE_ABBR_TO_FIPS.items()}
_DIGIT15_RE = re.compile(r"^\d{15}$")
_Z90: float = 1.6448536269514722


def _free_disk_gib(path: Path) -> float:
    probe = Path(path).resolve()
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return round(shutil.disk_usage(probe).free / (1024.0**3), 2)


def _stream_download(
    url: str,
    dest: Path,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
    timeout: float = 240.0,
) -> tuple[Path, str]:
    assert_disk_headroom(disk_check_dir, min_free_gib=min_free_gib)
    dest.parent.mkdir(parents=True, exist_ok=True)
    logger.info(f"Streaming {url} -> {dest.name}")
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        timeout=timeout,
        follow_redirects=True,
    ) as client:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with dest.open("wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=1 << 20):
                    fh.write(chunk)
    assert_disk_headroom(disk_check_dir, min_free_gib=min_free_gib)
    return dest, file_sha256(dest)


def _parse_bef_zip(zip_path: Path, *, district_width: int) -> dict[str, str]:
    """Parse all text/csv members of a Census RDO BEF ZIP into `{block_geoid_2020: geoid}`."""
    mapping: dict[str, str] = {}
    with zipfile.ZipFile(zip_path) as zf:
        members = [
            m
            for m in sorted(zf.namelist())
            if not m.endswith("/")
            and not Path(m).name.startswith(".")
            and "__MACOSX" not in m
            and m.lower().endswith((".txt", ".csv"))
        ]
        if not members:
            raise FileNotFoundError(f"No .txt/.csv BEF files found in {zip_path.name}")

        for member in members:
            with zf.open(member) as raw_fh:
                text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace")
                first_line = text_fh.readline()
                if not first_line:
                    continue
                delim = "|" if "|" in first_line else ("," if "," in first_line else "\t")
                header = [
                    h.strip().upper() for h in next(csv.reader([first_line], delimiter=delim))
                ]
                # Detect if first line is header or data
                if len(header) >= 2 and _DIGIT15_RE.match(header[0]):
                    blk_col, dst_col = 0, 1
                    row_iter = [header]
                else:
                    blk_col = 0
                    dst_col = 1
                    for idx, name in enumerate(header):
                        if name in {"GEOID", "GEOID20", "BLOCKID", "BLOCK_GEOID", "TABBLOCK"}:
                            blk_col = idx
                        elif name in {"CDFP", "SLDLST", "SLDUST", "DISTRICT", "DIST"} or any(
                            k in name for k in ("CDFP", "SLDL", "SLDU", "DIST")
                        ):
                            dst_col = idx
                    row_iter = []

                def _ingest_row(parts: list[str]) -> None:
                    if len(parts) <= max(blk_col, dst_col):
                        return
                    blk = parts[blk_col].strip()
                    if not _DIGIT15_RE.match(blk):
                        return
                    st_fips = blk[:2]
                    if st_fips not in FIPS_TO_STATE_ABBR:
                        return
                    raw_d = parts[dst_col].strip().upper()
                    if not raw_d or raw_d in {"ZZ", "ZZZ", "NONE", "NULL"}:
                        return
                    if raw_d.startswith(st_fips) and len(raw_d) == 2 + district_width:
                        full_d = raw_d
                    else:
                        full_d = f"{st_fips}{raw_d.zfill(district_width)}"
                    mapping[blk] = full_d

                for r in row_iter:
                    _ingest_row(r)
                for parts in csv.reader(text_fh, delimiter=delim):
                    _ingest_row(parts)
    return mapping


def build_census_rdo_2027_bef(
    output_dir: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
) -> dict[str, Any]:
    """Stream-and-shred Census RDO 2027 cd120, sldl26, sldu26 BEFs into one compact Parquet."""
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix="w7b_bef_", dir="/private/tmp"))
    raw_shas: dict[str, str] = {}
    t0 = time.monotonic()

    try:
        cd_zip, raw_shas["cd120.zip"] = _stream_download(
            CENSUS_RDO_2027_CD120_URL,
            tmp_dir / "cd120.zip",
            disk_check_dir=out_dir,
            min_free_gib=min_free_gib,
        )
        cd120_map = _parse_bef_zip(cd_zip, district_width=2)
        cd_zip.unlink(missing_ok=True)
        logger.info(f"Parsed cd120.zip: {len(cd120_map):,} blocks (shredded zip)")

        sldl_zip, raw_shas["sldl26.zip"] = _stream_download(
            CENSUS_RDO_2027_SLDL26_URL,
            tmp_dir / "sldl26.zip",
            disk_check_dir=out_dir,
            min_free_gib=min_free_gib,
        )
        sldl26_map = _parse_bef_zip(sldl_zip, district_width=3)
        sldl_zip.unlink(missing_ok=True)
        logger.info(f"Parsed sldl26.zip: {len(sldl26_map):,} blocks (shredded zip)")

        sldu_zip, raw_shas["sldu26.zip"] = _stream_download(
            CENSUS_RDO_2027_SLDU26_URL,
            tmp_dir / "sldu26.zip",
            disk_check_dir=out_dir,
            min_free_gib=min_free_gib,
        )
        sldu26_map = _parse_bef_zip(sldu_zip, district_width=3)
        sldu_zip.unlink(missing_ok=True)
        logger.info(f"Parsed sldu26.zip: {len(sldu26_map):,} blocks (shredded zip)")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    all_blocks = sorted(set(cd120_map) | set(sldl26_map) | set(sldu26_map))
    logger.info(f"Assembling unified 2027 BEF table across {len(all_blocks):,} blocks")

    st_fips_list = [b[:2] for b in all_blocks]
    st_abbr_list = [FIPS_TO_STATE_ABBR[sf] for sf in st_fips_list]
    cnty_list = [b[:5] for b in all_blocks]
    cd_list = [cd120_map.get(b) for b in all_blocks]
    sldl_list = [sldl26_map.get(b) for b in all_blocks]
    sldu_list = [sldu26_map.get(b) for b in all_blocks]

    df = pd.DataFrame(
        {
            "block_geoid_2020": pd.Series(all_blocks, dtype=pd.ArrowDtype(pa.string())),
            "state_fips": pd.Series(st_fips_list, dtype=pd.ArrowDtype(pa.string())),
            "State_Abbr": pd.Series(st_abbr_list, dtype=pd.ArrowDtype(pa.string())),
            "county_fips_2020": pd.Series(cnty_list, dtype=pd.ArrowDtype(pa.string())),
            "cd120_geoid": pd.Series(cd_list, dtype=pd.ArrowDtype(pa.string())),
            "sldl26_geoid": pd.Series(sldl_list, dtype=pd.ArrowDtype(pa.string())),
            "sldu26_geoid": pd.Series(sldu_list, dtype=pd.ArrowDtype(pa.string())),
            "bef_release_year": np.full(len(all_blocks), 2027, dtype=np.int64),
        }
    )

    out_path = out_dir / "census_rdo_2027_bef_cd120_sld26.parquet"
    source_urls = [
        CENSUS_RDO_2027_CD120_URL,
        CENSUS_RDO_2027_SLDL26_URL,
        CENSUS_RDO_2027_SLDU26_URL,
    ]
    n_states = int(df["State_Abbr"].nunique())
    n_cd120 = int(df["cd120_geoid"].dropna().nunique())
    n_sldl26 = int(df["sldl26_geoid"].dropna().nunique())
    n_sldu26 = int(df["sldu26_geoid"].dropna().nunique())
    extra_meta = {
        "builder": "w7b_build_das_bluedown_bef",
        "bef_release_year": 2027,
        "state_count": n_states,
        "cd120_district_count": n_cd120,
        "sldl26_district_count": n_sldl26,
        "sldu26_district_count": n_sldu26,
    }
    pq_path, _, _ = write_census_rdo_2027_bef(
        df,
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_shas,
        extra_meta=extra_meta,
        write_odcs=True,
    )
    elapsed = round(time.monotonic() - t0, 1)
    size_mb = round(pq_path.stat().st_size / (1024.0**2), 2)
    logger.info(
        f"Wrote {pq_path.name}: {len(df):,} blocks, {n_states} states, "
        f"cd120={n_cd120}, sldl26={n_sldl26}, sldu26={n_sldu26}, {size_mb} MB in {elapsed}s"
    )
    return {
        "artifact": pq_path.name,
        "row_count": int(len(df)),
        "size_mb": size_mb,
        "state_count": n_states,
        "cd120_district_count": n_cd120,
        "sldl26_district_count": n_sldl26,
        "sldu26_district_count": n_sldu26,
        "elapsed_sec": elapsed,
        "disk_free_gib_after": _free_disk_gib(out_dir),
    }


def _decode_bluedown_vectors(
    values_col: pd.Series,
    *,
    vap_axis_idx: int = 1,
    hisp_axis_idx: int = 1,
) -> dict[str, np.ndarray]:
    """Decode BlueDown `(8, 2, 2, 63)` detailed P.L. 94-171 histograms cleanly."""
    mat = np.vstack(values_col.to_numpy()).astype(np.int64, copy=False)
    if mat.shape[1] != 2016:
        raise ValueError(f"Expected 2016-element BlueDown histogram, got {mat.shape[1]}")
    arr = mat.reshape((-1, 8, 2, 2, 63))
    pop_total = arr.sum(axis=(1, 2, 3, 4))
    vap_hr = arr[:, :, vap_axis_idx, :, :].sum(axis=1)  # (N, 2, 63)
    vap_total = vap_hr.sum(axis=(1, 2))
    hvap = vap_hr[:, hisp_axis_idx, :].sum(axis=1)
    nh = vap_hr[:, 1 - hisp_axis_idx, :]  # (N, 63)
    wvap_nh = nh[:, 0]
    bvap_nh = nh[:, 1]
    aianvap_nh = nh[:, 2]
    avap_nh = nh[:, 3]
    nhpivap_nh = nh[:, 4]
    oth_multi_nh = nh[:, 5:].sum(axis=1)
    return {
        "pop_total": pop_total,
        "vap_total": vap_total,
        "hvap": hvap,
        "wvap_nh": wvap_nh,
        "bvap_nh": bvap_nh,
        "aianvap_nh": aianvap_nh,
        "avap_nh": avap_nh,
        "nhpivap_nh": nhpivap_nh,
        "oth_multi_vap_nh": oth_multi_nh,
    }


def _detect_bluedown_axes(us_df: pd.DataFrame) -> tuple[int, int, int]:
    """Verify exact `(vap_axis_idx, hisp_axis_idx)` against 2020 US resident totals (~331.4M)."""
    mat = np.vstack(us_df["value"].to_numpy()).astype(np.int64, copy=False)
    arr = mat.reshape((-1, 8, 2, 2, 63)).sum(axis=0)  # (8, 2, 2, 63)
    us_pop = int(arr.sum())
    age_sums = arr.sum(axis=(0, 2, 3))  # len 2: adult 18+ (~258M) > under 18 (~73M)
    vap_idx = int(np.argmax(age_sums))
    hisp_sums = arr[:, vap_idx, :, :].sum(axis=(0, 2))  # len 2: Hispanic (~44M) < non-Hisp (~214M)
    hisp_idx = int(np.argmin(hisp_sums))
    nh_race = arr[:, vap_idx, 1 - hisp_idx, :].sum(axis=0)
    logger.info(
        f"Verified BlueDown US axes: pop={us_pop:,}, vap_idx={vap_idx} "
        f"(VAP={int(age_sums[vap_idx]):,}), hisp_idx={hisp_idx} "
        f"(HVAP={int(hisp_sums[hisp_idx]):,}), WVAP_NH={int(nh_race[0]):,}, "
        f"BVAP_NH={int(nh_race[1]):,}, AVAP_NH={int(nh_race[3]):,}"
    )
    if not (320_000_000 <= us_pop <= 340_000_000):
        raise ValueError(f"Unexpected BlueDown US total pop {us_pop:,}")
    if not (240_000_000 <= int(age_sums[vap_idx]) <= 270_000_000):
        raise ValueError(f"Unexpected BlueDown US VAP {int(age_sums[vap_idx]):,}")
    return vap_idx, hisp_idx, us_pop


def _extract_bluedown_std_geoid(raw_geocode: str, *, level: str, state_fips: str) -> str:
    """Convert BlueDown NMF geocode into standard 2020 Census state(2)/county(5)/tract(11) FIPS."""
    text = str(raw_geocode).strip()
    if level == "State":
        return state_fips
    if level == "County":
        # Last 5 digits encode state(2)+county(3) on the Census NMF geocode hierarchy
        cand = text[-5:]
        if len(cand) == 5 and cand.startswith(state_fips):
            return cand
        # Fallback: locate state_fips prefix after optional AIAN flag
        idx = text.find(state_fips)
        if idx != -1 and len(text) >= idx + 5:
            return text[idx : idx + 5]
        raise ValueError(f"Unparsable BlueDown County geocode {raw_geocode!r} for {state_fips}")
    if level == "Tract":
        cand = text[-11:]
        if len(cand) == 11 and cand.startswith(state_fips):
            return cand
        idx = text.find(state_fips)
        if idx != -1 and len(text) >= idx + 11:
            return text[idx : idx + 11]
        raise ValueError(f"Unparsable BlueDown Tract geocode {raw_geocode!r} for {state_fips}")
    if level == "Block":
        # Last 16 chars = state(2)+county(3)+tract(6)+bg(1)+block(4); block_geoid_2020 omits bg(1)
        g16 = text[-16:]
        if len(g16) == 16 and g16.startswith(state_fips):
            return g16[:11] + g16[12:16]
        raise ValueError(f"Unparsable BlueDown Block geocode {raw_geocode!r} for {state_fips}")
    raise ValueError(f"Unsupported BlueDown level {level!r}")


def _add_agg_vals(
    agg_rows: dict[tuple[str, str], list[int]],
    agg_aian: dict[tuple[str, str], bool],
    key: tuple[str, str],
    vals: list[int],
    is_aian: bool,
) -> None:
    if key in agg_rows:
        cur = agg_rows[key]
        for j in range(len(vals)):
            cur[j] += vals[j]
        agg_aian[key] = agg_aian[key] or is_aian
    else:
        agg_rows[key] = list(vals)
        agg_aian[key] = is_aian


# Exact 5-block Census 2020 water-block patch documented in Census DHC NMF README para 27
# and google-research/census-bluedown ground_truth.py::handle_water_block_patch.
_PL94_WATER_BLOCK_PATCH: dict[str, str] = {
    "450299708003004": "450299901000001",
    "450539503024009": "450539901000002",
    "530610401004007": "530619900020017",
    "481677239003135": "481679901000039",
    "060750179031031": "060759902000001",
}


def _is_das_aian_code(aiannhce: str) -> bool:
    """Match Census Bureau DAS 2020 define_spines.py AIANNHCE ranges exactly."""
    code_s = aiannhce.strip()
    if not code_s or not code_s.isdigit():
        return False
    code = int(code_s)
    return (1 <= code <= 4989) or (5000 <= code <= 7999) or (9000 <= code <= 9499)


def _fetch_pl94_nonempty_tracts_by_aian(
    state_abbr: str,
    *,
    disk_check_dir: Path,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
) -> tuple[
    str,
    dict[str, list[str]],
    dict[str, list[str]],
    dict[str, list[str]],
    dict[str, list[str]],
    dict[str, int],
    dict[str, int],
]:
    """Stream-and-shred official Census 2020 P.L. 94-171 GeoHeader for exact spine13 bijection.

    Returns ``(state_fips, nonaian_ne, aian_ne, nonaian_all, aian_all, nonaian_pop, aian_pop)``
    matching ``uscensusbureau/DAS_2020_Redistricting_Production_Code``.
    """
    st = state_abbr.strip().upper()
    st_fips, st_slug, _ = STATE_META_51[st]
    url = f"{CENSUS_PL_BASE_URL}/{st_slug}/{st.lower()}2020.pl.zip"
    tmp_dir = Path(tempfile.mkdtemp(prefix=f"w7b_plgeo_{st.lower()}_", dir="/private/tmp"))
    nonaian_ne: dict[str, set[str]] = defaultdict(set)
    aian_ne: dict[str, set[str]] = defaultdict(set)
    nonaian_all: dict[str, set[str]] = defaultdict(set)
    aian_all: dict[str, set[str]] = defaultdict(set)
    nonaian_pop: dict[str, int] = defaultdict(int)
    aian_pop: dict[str, int] = defaultdict(int)
    try:
        zpath, _ = _stream_download(
            url,
            tmp_dir / f"{st.lower()}2020.pl.zip",
            disk_check_dir=disk_check_dir,
            min_free_gib=min_free_gib,
            timeout=180.0,
        )
        with zipfile.ZipFile(zpath) as pl_zf:
            geo_name = f"{st.lower()}geo2020.pl"
            with pl_zf.open(geo_name) as fh:
                for raw_line in io.TextIOWrapper(fh, encoding="latin1"):
                    parts = raw_line.rstrip("\r\n").split("|")
                    if len(parts) < 92 or parts[2] != "750":
                        continue
                    pop = int(parts[90] or 0)
                    hu = int(parts[91] or 0)
                    blk15 = _PL94_WATER_BLOCK_PATCH.get(parts[9], parts[9])
                    c5 = blk15[:5]
                    t11 = blk15[:11]
                    if _is_das_aian_code(parts[35]):
                        aian_all[c5].add(t11)
                        aian_pop[t11] += pop
                        if pop > 0 or hu > 0:
                            aian_ne[c5].add(t11)
                    else:
                        nonaian_all[c5].add(t11)
                        nonaian_pop[t11] += pop
                        if pop > 0 or hu > 0:
                            nonaian_ne[c5].add(t11)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return (
        st_fips,
        {k: sorted(v) for k, v in nonaian_ne.items()},
        {k: sorted(v) for k, v in aian_ne.items()},
        {k: sorted(v) for k, v in nonaian_all.items()},
        {k: sorted(v) for k, v in aian_all.items()},
        dict(nonaian_pop),
        dict(aian_pop),
    )


def _resolve_spine13_to_tract11_exact(
    folder_id: str,
    st_fips: str,
    tr_geos: list[str],
    tr_bd_pop: dict[str, int],
    known_s13: dict[str, str],
    pl_ne_by_c5: dict[str, list[str]],
    pl_all_by_c5: dict[str, list[str]],
    pl_branch_pop: dict[str, int],
    tier_counts: dict[str, int],
) -> dict[str, str]:
    """Map every 13-char DAS spine tract geocode in ``folder_id`` to canonical 11-digit FIPS."""
    resolved = dict(known_s13)
    by_s9: dict[str, list[str]] = defaultdict(list)
    for g13 in sorted(set(tr_geos)):
        by_s9[g13[:9]].append(g13)

    for s9, g13s in by_s9.items():
        if all(g in resolved for g in g13s):
            continue
        c5 = f"{st_fips}{s9[5:8]}"
        ne_list = pl_ne_by_c5.get(c5, [])
        all_list = pl_all_by_c5.get(c5, [])

        # Tier 1: exact 1:1 bijection against non-empty (POP>0 | HU>0) PL94 tracts in branch
        if len(g13s) == len(ne_list) and all(
            resolved[g] == ne_list[i] for i, g in enumerate(g13s) if g in resolved
        ):
            for i, g in enumerate(g13s):
                if g not in resolved:
                    resolved[g] = ne_list[i]
                    tier_counts["tier1_pl94_nonempty_bijection"] += 1
            continue

        # Tier 2: exact 1:1 bijection against ALL PL94 tracts in branch (maritime GQ water tracts)
        if len(g13s) == len(all_list) and all(
            resolved[g] == all_list[i] for i, g in enumerate(g13s) if g in resolved
        ):
            for i, g in enumerate(g13s):
                if g not in resolved:
                    resolved[g] = all_list[i]
                    tier_counts["tier2_pl94_all_bijection"] += 1
            continue

        # Tier 3: strict monotonic bracketing in ne_list then all_list, breaking ties via
        # exact same-branch PL94 POP100 when a zero-pop water/GQ tract enters the bracket.
        used = {resolved[g] for g in g13s if g in resolved}
        unused_ne = [t for t in ne_list if t not in used]
        unused_all = [t for t in all_list if t not in used]
        for idx, g in enumerate(g13s):
            if g in resolved:
                continue
            prev_t = next(
                (resolved[g13s[j]] for j in range(idx - 1, -1, -1) if g13s[j] in resolved), None
            )
            next_t = next(
                (resolved[g13s[j]] for j in range(idx + 1, len(g13s)) if g13s[j] in resolved), None
            )
            cands_ne = [
                t
                for t in unused_ne
                if (prev_t is None or t > prev_t) and (next_t is None or t < next_t)
            ]
            cands_all = [
                t
                for t in unused_all
                if (prev_t is None or t > prev_t) and (next_t is None or t < next_t)
            ]
            cands = cands_ne if cands_ne else cands_all
            if len(cands) == 1:
                chosen = cands[0]
                tier_counts["tier3_monotonic_unique"] += 1
            elif len(cands) > 1:
                bd_p = tr_bd_pop.get(g, 0)
                chosen = min(cands, key=lambda t: abs(bd_p - pl_branch_pop.get(t, 0)))
                tier_counts["tier3_monotonic_pl94_pop_match"] += 1
            else:
                raise ValueError(
                    f"Unresolvable BlueDown tract spine13={g} (folder={folder_id}, c5={c5}): "
                    f"n_g13={len(g13s)}, n_ne={len(ne_list)}, n_all={len(all_list)}"
                )
            resolved[g] = chosen
            if chosen in unused_ne:
                unused_ne.remove(chosen)
            if chosen in unused_all:
                unused_all.remove(chosen)
    return resolved


def build_bluedown_2020(
    output_dir: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
    write_blocks_if_under_mb: float = 150.0,
    local_bluedown_zip: Path | None = None,
) -> dict[str, Any]:
    """Stream-and-shred Google Research BlueDown (DVN/JCZBBV, CC0-1.0) into compact Parquets.

    Reconstructs exact sparse-tree leaf totals across all 51 jurisdictions (folding single-child
    Block_Group, Tract, and County leaves into BOTH county and tract levels using the verified
    Census 2020 P.L. 94-171 non-empty AIAN/non-AIAN tract bijection) and sums AIAN (``1XX``) +
    non-AIAN (``0XX``) subtrees onto standard 2020 Census State (2-digit), County (5-digit),
    and Tract (11-digit) FIPS codes.
    """
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix="w7b_bluedown_", dir="/private/tmp"))
    t0 = time.monotonic()

    agg_rows: dict[tuple[str, str], list[int]] = {}
    agg_aian: dict[tuple[str, str], bool] = {}
    block_count_total = 0
    block_vap_total = 0
    block_pop_total = 0
    singleton_leaf_pop_total = 0
    state_only_aian_leaf_pop = 0
    state_only_aian_leaf_folders: list[str] = []
    block_pq_path: Path | None = None
    block_size_mb: float | None = None

    try:
        if local_bluedown_zip is not None and Path(local_bluedown_zip).is_file():
            zip_path = Path(local_bluedown_zip)
            raw_sha = file_sha256(zip_path)
            logger.info(f"Reusing local BlueDown archive {zip_path.name} (sha={raw_sha[:12]})")
        else:
            zip_path, raw_sha = _stream_download(
                BLUEDOWN_ARCHIVE_URL,
                tmp_dir / "bluedown-on-2020-census.zip",
                disk_check_dir=out_dir,
                min_free_gib=min_free_gib,
            )
        with zipfile.ZipFile(zip_path) as zf:
            us_df = pd.read_parquet(
                io.BytesIO(zf.read("bluedown-on-2020-census/US/bluedown_estimate.parquet"))
            )
            vap_idx, hisp_idx, us_pop = _detect_bluedown_axes(us_df)

            members_set = {
                m
                for m in zf.namelist()
                if not m.startswith("__MACOSX")
                and m.startswith("bluedown-on-2020-census/State=")
                and m.endswith("/bluedown_estimate.parquet")
            }
            folder_ids = sorted({m.split("/")[1].split("=", 1)[1] for m in members_set})

            # Pre-scan which states have any sparse-tree Tract/Block_Group/County leaves lacking
            # a Block/ child so we fetch official Census 2020 P.L. 94-171 GeoHeaders only for them.
            states_needing_pl94: set[str] = set()
            for fid in folder_ids:
                st_f = fid[1:3]
                if st_f not in FIPS_TO_STATE_ABBR:
                    continue
                bm = f"bluedown-on-2020-census/State={fid}/Block/bluedown_estimate.parquet"
                bgm = f"bluedown-on-2020-census/State={fid}/Block_Group/bluedown_estimate.parquet"
                tm = f"bluedown-on-2020-census/State={fid}/Tract/bluedown_estimate.parquet"
                cm = f"bluedown-on-2020-census/State={fid}/County/bluedown_estimate.parquet"
                b_tr = (
                    set(
                        pd.read_parquet(io.BytesIO(zf.read(bm)), columns=["geocode"])["geocode"]
                        .astype(str)
                        .str[:13]
                    )
                    if bm in members_set
                    else set()
                )
                bg_tr = (
                    set(
                        pd.read_parquet(io.BytesIO(zf.read(bgm)), columns=["geocode"])["geocode"]
                        .astype(str)
                        .str[:13]
                    )
                    if bgm in members_set
                    else set()
                )
                t_tr = (
                    set(
                        pd.read_parquet(io.BytesIO(zf.read(tm)), columns=["geocode"])[
                            "geocode"
                        ].astype(str)
                    )
                    if tm in members_set
                    else set()
                )
                c_c = (
                    set(
                        pd.read_parquet(io.BytesIO(zf.read(cm)), columns=["geocode"])[
                            "geocode"
                        ].astype(str)
                    )
                    if cm in members_set
                    else set()
                )
                cov_c = {g[:9] for g in (b_tr | bg_tr | t_tr)}
                if (bg_tr - b_tr) or (t_tr - b_tr) or (c_c - cov_c):
                    states_needing_pl94.add(FIPS_TO_STATE_ABBR[st_f])

            pl94_nonaian_ne: dict[str, dict[str, list[str]]] = {}
            pl94_aian_ne: dict[str, dict[str, list[str]]] = {}
            pl94_nonaian_all: dict[str, dict[str, list[str]]] = {}
            pl94_aian_all: dict[str, dict[str, list[str]]] = {}
            pl94_nonaian_pop: dict[str, dict[str, int]] = {}
            pl94_aian_pop: dict[str, dict[str, int]] = {}
            tier_counts: dict[str, int] = defaultdict(int)
            if states_needing_pl94:
                logger.info(
                    f"Streaming official 2020 P.L. 94-171 GeoHeaders for "
                    f"{len(states_needing_pl94)} states to resolve sparse-tree tract leaves exactly"
                )
                with ThreadPoolExecutor(max_workers=6) as pool:
                    futs = {
                        pool.submit(
                            _fetch_pl94_nonempty_tracts_by_aian,
                            st_ab,
                            disk_check_dir=out_dir,
                            min_free_gib=min_free_gib,
                        ): st_ab
                        for st_ab in sorted(states_needing_pl94)
                    }
                    for fut in as_completed(futs):
                        sf, na_ne, ai_ne, na_all, ai_all, na_pop, ai_pop = fut.result()
                        pl94_nonaian_ne[sf] = na_ne
                        pl94_aian_ne[sf] = ai_ne
                        pl94_nonaian_all[sf] = na_all
                        pl94_aian_all[sf] = ai_all
                        pl94_nonaian_pop[sf] = na_pop
                        pl94_aian_pop[sf] = ai_pop

            blk_tmp = tmp_dir / "bluedown_2020_blocks.parquet"
            blk_schema = BLUEDOWN_BLOCKS_SCHEMA
            writer = pq.ParquetWriter(blk_tmp, blk_schema, compression="zstd", compression_level=6)
            try:
                for folder_id in folder_ids:
                    is_aian = folder_id.startswith("1")
                    st_fips = folder_id[1:3]
                    if st_fips not in FIPS_TO_STATE_ABBR:
                        continue

                    def _read_lvl(lvl_name: str, fid: str = folder_id) -> pd.DataFrame | None:
                        m = (
                            f"bluedown-on-2020-census/State={fid}/{lvl_name}/"
                            "bluedown_estimate.parquet"
                        )
                        if m not in members_set:
                            return None
                        df_l = pd.read_parquet(io.BytesIO(zf.read(m)))
                        return None if df_l.empty else df_l

                    # 1. Exact State totals from State/ directory (guarantees US root parity)
                    st_df = _read_lvl("State")
                    st_folder_pop = 0
                    if st_df is not None:
                        dec_st = _decode_bluedown_vectors(
                            st_df["value"], vap_axis_idx=vap_idx, hisp_axis_idx=hisp_idx
                        )
                        for idx in range(len(st_df)):
                            vals = [
                                int(dec_st["pop_total"][idx]),
                                int(dec_st["vap_total"][idx]),
                                int(dec_st["hvap"][idx]),
                                int(dec_st["wvap_nh"][idx]),
                                int(dec_st["bvap_nh"][idx]),
                                int(dec_st["aianvap_nh"][idx]),
                                int(dec_st["avap_nh"][idx]),
                                int(dec_st["nhpivap_nh"][idx]),
                                int(dec_st["oth_multi_vap_nh"][idx]),
                            ]
                            st_folder_pop += vals[0]
                            _add_agg_vals(agg_rows, agg_aian, ("state", st_fips), vals, is_aian)

                    # 2. Read Block/ rows -> write compact ZSTD block parquet & collect spine maps
                    blk_df = _read_lvl("Block")
                    bg_df = _read_lvl("Block_Group")
                    tr_df = _read_lvl("Tract")
                    cty_df = _read_lvl("County")

                    if blk_df is None and bg_df is None and tr_df is None and cty_df is None:
                        # Single-child State-only AIAN spine leaf (e.g. State=118 Indiana, pop=19)
                        state_only_aian_leaf_pop += st_folder_pop
                        state_only_aian_leaf_folders.append(folder_id)
                        continue

                    bg_covered: set[str] = set()
                    tr_covered: set[str] = set()
                    cty_covered: set[str] = set()
                    spine13_to_tract11: dict[str, str] = {}
                    spine9_to_cnty5: dict[str, str] = {}

                    if blk_df is not None:
                        dec_b = _decode_bluedown_vectors(
                            blk_df["value"], vap_axis_idx=vap_idx, hisp_axis_idx=hisp_idx
                        )
                        raw_geos = blk_df["geocode"].astype(str).tolist()
                        geoids_15: list[str] = []
                        for idx, raw_g in enumerate(raw_geos):
                            g16 = raw_g[-16:]
                            std_blk = g16[:11] + g16[12:16]
                            std_tr = g16[:11]
                            std_cty = g16[:5]
                            geoids_15.append(std_blk)

                            p15 = raw_g[:15]
                            p13 = raw_g[:13]
                            p9 = raw_g[:9]
                            bg_covered.add(p15)
                            tr_covered.add(p13)
                            cty_covered.add(p9)
                            spine13_to_tract11.setdefault(p13, std_tr)
                            spine9_to_cnty5.setdefault(p9, std_cty)

                            vals = [
                                int(dec_b["pop_total"][idx]),
                                int(dec_b["vap_total"][idx]),
                                int(dec_b["hvap"][idx]),
                                int(dec_b["wvap_nh"][idx]),
                                int(dec_b["bvap_nh"][idx]),
                                int(dec_b["aianvap_nh"][idx]),
                                int(dec_b["avap_nh"][idx]),
                                int(dec_b["nhpivap_nh"][idx]),
                                int(dec_b["oth_multi_vap_nh"][idx]),
                            ]
                            _add_agg_vals(agg_rows, agg_aian, ("county", std_cty), vals, is_aian)
                            _add_agg_vals(agg_rows, agg_aian, ("tract", std_tr), vals, is_aian)

                        block_count_total += len(geoids_15)
                        block_pop_total += int(dec_b["pop_total"].sum())
                        block_vap_total += int(dec_b["vap_total"].sum())
                        batch_tbl = pa.table(
                            {
                                "block_geoid_2020": pa.array(geoids_15, type=pa.string()),
                                "state_fips": pa.array(
                                    [st_fips] * len(geoids_15), type=pa.string()
                                ),
                                "bluedown_pop_total": pa.array(
                                    dec_b["pop_total"].astype(np.int32), type=pa.int32()
                                ),
                                "bluedown_vap_total": pa.array(
                                    dec_b["vap_total"].astype(np.int32), type=pa.int32()
                                ),
                                "bluedown_hvap": pa.array(
                                    dec_b["hvap"].astype(np.int32), type=pa.int32()
                                ),
                                "bluedown_wvap_nh": pa.array(
                                    dec_b["wvap_nh"].astype(np.int32), type=pa.int32()
                                ),
                                "bluedown_bvap_nh": pa.array(
                                    dec_b["bvap_nh"].astype(np.int32), type=pa.int32()
                                ),
                                "bluedown_avap_nh": pa.array(
                                    dec_b["avap_nh"].astype(np.int32), type=pa.int32()
                                ),
                            },
                            schema=blk_schema,
                        )
                        writer.write_table(batch_tbl)

                    # Resolve ALL spine13 tract geocodes in this folder via exact PL94 bijection
                    all_tr_geos: list[str] = []
                    tr_bd_pop: dict[str, int] = {}
                    if tr_df is not None:
                        t_gs = tr_df["geocode"].astype(str).tolist()
                        all_tr_geos.extend(t_gs)
                        if any(g not in spine13_to_tract11 for g in t_gs):
                            for g, val in zip(t_gs, tr_df["value"].tolist(), strict=True):
                                if g not in spine13_to_tract11:
                                    tr_bd_pop[g] = int(np.asarray(val).sum())
                    if bg_df is not None:
                        all_tr_geos.extend(bg_df["geocode"].astype(str).str[:13].tolist())
                    pl_ne_branch = (pl94_aian_ne if is_aian else pl94_nonaian_ne).get(st_fips, {})
                    pl_all_branch = (pl94_aian_all if is_aian else pl94_nonaian_all).get(
                        st_fips, {}
                    )
                    pl_pop_branch = (pl94_aian_pop if is_aian else pl94_nonaian_pop).get(
                        st_fips, {}
                    )
                    if all_tr_geos and any(g not in spine13_to_tract11 for g in all_tr_geos):
                        spine13_to_tract11 = _resolve_spine13_to_tract11_exact(
                            folder_id,
                            st_fips,
                            all_tr_geos,
                            tr_bd_pop,
                            spine13_to_tract11,
                            pl_ne_branch,
                            pl_all_branch,
                            pl_pop_branch,
                            tier_counts,
                        )

                    # 3. Fold childless sparse-tree leaves from Block_Group, Tract, County into
                    # BOTH ("county", cty5) AND ("tract", tr11) cleanly!
                    if bg_df is not None:
                        bg_geos = bg_df["geocode"].astype(str).tolist()
                        missing_bg = [i for i, g in enumerate(bg_geos) if g not in bg_covered]
                        for g in bg_geos:
                            tr_covered.add(g[:13])
                            cty_covered.add(g[:9])
                        if missing_bg:
                            sub_bg = bg_df.iloc[missing_bg]
                            dec_bg = _decode_bluedown_vectors(
                                sub_bg["value"], vap_axis_idx=vap_idx, hisp_axis_idx=hisp_idx
                            )
                            for loc_i, orig_i in enumerate(missing_bg):
                                g = bg_geos[orig_i]
                                vals = [
                                    int(dec_bg["pop_total"][loc_i]),
                                    int(dec_bg["vap_total"][loc_i]),
                                    int(dec_bg["hvap"][loc_i]),
                                    int(dec_bg["wvap_nh"][loc_i]),
                                    int(dec_bg["bvap_nh"][loc_i]),
                                    int(dec_bg["aianvap_nh"][loc_i]),
                                    int(dec_bg["avap_nh"][loc_i]),
                                    int(dec_bg["nhpivap_nh"][loc_i]),
                                    int(dec_bg["oth_multi_vap_nh"][loc_i]),
                                ]
                                singleton_leaf_pop_total += vals[0]
                                cty5 = spine9_to_cnty5.get(g[:9], f"{st_fips}{g[5:8]}")
                                tr11 = spine13_to_tract11[g[:13]]
                                _add_agg_vals(agg_rows, agg_aian, ("county", cty5), vals, is_aian)
                                _add_agg_vals(agg_rows, agg_aian, ("tract", tr11), vals, is_aian)

                    if tr_df is not None:
                        tr_geos = tr_df["geocode"].astype(str).tolist()
                        missing_tr = [i for i, g in enumerate(tr_geos) if g not in tr_covered]
                        for g in tr_geos:
                            cty_covered.add(g[:9])
                        if missing_tr:
                            sub_tr = tr_df.iloc[missing_tr]
                            dec_tr = _decode_bluedown_vectors(
                                sub_tr["value"], vap_axis_idx=vap_idx, hisp_axis_idx=hisp_idx
                            )
                            for loc_i, orig_i in enumerate(missing_tr):
                                g = tr_geos[orig_i]
                                vals = [
                                    int(dec_tr["pop_total"][loc_i]),
                                    int(dec_tr["vap_total"][loc_i]),
                                    int(dec_tr["hvap"][loc_i]),
                                    int(dec_tr["wvap_nh"][loc_i]),
                                    int(dec_tr["bvap_nh"][loc_i]),
                                    int(dec_tr["aianvap_nh"][loc_i]),
                                    int(dec_tr["avap_nh"][loc_i]),
                                    int(dec_tr["nhpivap_nh"][loc_i]),
                                    int(dec_tr["oth_multi_vap_nh"][loc_i]),
                                ]
                                singleton_leaf_pop_total += vals[0]
                                cty5 = spine9_to_cnty5.get(g[:9], f"{st_fips}{g[5:8]}")
                                tr11 = spine13_to_tract11[g]
                                _add_agg_vals(agg_rows, agg_aian, ("county", cty5), vals, is_aian)
                                _add_agg_vals(agg_rows, agg_aian, ("tract", tr11), vals, is_aian)

                    if cty_df is not None:
                        cty_geos = cty_df["geocode"].astype(str).tolist()
                        missing_cty = [i for i, g in enumerate(cty_geos) if g not in cty_covered]
                        if missing_cty:
                            sub_cty = cty_df.iloc[missing_cty]
                            dec_c = _decode_bluedown_vectors(
                                sub_cty["value"], vap_axis_idx=vap_idx, hisp_axis_idx=hisp_idx
                            )
                            for loc_i, orig_i in enumerate(missing_cty):
                                g = cty_geos[orig_i]
                                vals = [
                                    int(dec_c["pop_total"][loc_i]),
                                    int(dec_c["vap_total"][loc_i]),
                                    int(dec_c["hvap"][loc_i]),
                                    int(dec_c["wvap_nh"][loc_i]),
                                    int(dec_c["bvap_nh"][loc_i]),
                                    int(dec_c["aianvap_nh"][loc_i]),
                                    int(dec_c["avap_nh"][loc_i]),
                                    int(dec_c["nhpivap_nh"][loc_i]),
                                    int(dec_c["oth_multi_vap_nh"][loc_i]),
                                ]
                                singleton_leaf_pop_total += vals[0]
                                cty5 = spine9_to_cnty5.get(g[:9], f"{st_fips}{g[5:8]}")
                                _add_agg_vals(agg_rows, agg_aian, ("county", cty5), vals, is_aian)
                                cty_tracts = pl_ne_branch.get(cty5) or pl_all_branch.get(cty5, [])
                                if len(cty_tracts) == 1:
                                    chosen_cty_tr = cty_tracts[0]
                                    tier_counts["county_leaf_single_tract_exact"] += 1
                                elif len(cty_tracts) > 1:
                                    chosen_cty_tr = min(
                                        cty_tracts,
                                        key=lambda t: abs(vals[0] - pl_pop_branch.get(t, 0)),
                                    )
                                    tier_counts["county_leaf_pl94_pop_match"] += 1
                                else:
                                    raise ValueError(
                                        f"No PL94 tracts found for county leaf folder={folder_id}"
                                        f" cty5={cty5}"
                                    )
                                _add_agg_vals(
                                    agg_rows, agg_aian, ("tract", chosen_cty_tr), vals, is_aian
                                )
            finally:
                writer.close()

            cand_mb = blk_tmp.stat().st_size / (1024.0**2)
            logger.info(
                f"BlueDown blocks encoded: {block_count_total:,} multi-child blocks "
                f"(pop={block_pop_total:,} + singleton_leaves={singleton_leaf_pop_total:,} + "
                f"state_only_aian={state_only_aian_leaf_pop:,} = "
                f"{block_pop_total + singleton_leaf_pop_total + state_only_aian_leaf_pop:,}), "
                f"size={cand_mb:.2f} MB"
            )
            if cand_mb <= write_blocks_if_under_mb:
                assert_disk_headroom(out_dir, min_free_gib=min_free_gib)
                dst_blk = out_dir / "bluedown_2020_blocks.parquet"
                shutil.move(str(blk_tmp), str(dst_blk))
                meta = pq.read_metadata(dst_blk)
                blk_contract = build_das_bluedown_odcs_contracts()["bluedown_2020_blocks"]
                assert_odcs_arrow_parity(dst_blk, blk_contract)
                write_odcs_contract(blk_contract, odcs_path_for(dst_blk))
                rec = {
                    "artifact": dst_blk.name,
                    "col_count": int(meta.num_columns),
                    "entity_grain": "voter_aggregate",
                    "generated_at_utc": datetime.now(UTC).isoformat(),
                    "parquet_sha256": file_sha256(dst_blk),
                    "raw_sha256": {"bluedown-on-2020-census.zip": raw_sha},
                    "row_count": int(meta.num_rows),
                    "size_bytes": int(dst_blk.stat().st_size),
                    "source_urls": [BLUEDOWN_ARCHIVE_URL],
                    "tier": "C",
                    "extra_meta": {
                        "source_doi": BLUEDOWN_DATAVERSE_DOI,
                        "source_license": "CC0-1.0",
                        "block_pop_total": block_pop_total,
                        "singleton_leaf_pop_total": singleton_leaf_pop_total,
                        "state_only_aian_leaf_pop": state_only_aian_leaf_pop,
                        "block_vap_total": block_vap_total,
                    },
                }
                (out_dir / f"{dst_blk.name}.sha256.json").write_text(
                    json.dumps(rec, indent=2, sort_keys=True) + "\n", encoding="utf-8"
                )
                block_pq_path = dst_blk
                block_size_mb = round(cand_mb, 2)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    # Assemble county/tract/state diagnostic DataFrame (NULL shares when vap_total == 0!)
    records: list[dict[str, Any]] = []
    for (lvl, gid), vals in sorted(agg_rows.items()):
        st_fips = gid[:2]
        st_abbr = FIPS_TO_STATE_ABBR[st_fips]
        cnty = None if lvl == "state" else gid[:5]
        pop_t, vap_t, hv, wv, bv, aianv, av, nhpiv, omv = vals
        denom = float(vap_t) if vap_t > 0 else np.nan
        records.append(
            {
                "geo_level": lvl,
                "geo_id_2020": gid,
                "state_fips": st_fips,
                "State_Abbr": st_abbr,
                "county_fips_2020": cnty,
                "has_aian_subtree": bool(agg_aian[(lvl, gid)]),
                "bluedown_pop_total": pop_t,
                "bluedown_vap_total": vap_t,
                "bluedown_hvap": hv,
                "bluedown_wvap_nh": wv,
                "bluedown_bvap_nh": bv,
                "bluedown_aianvap_nh": aianv,
                "bluedown_avap_nh": av,
                "bluedown_nhpivap_nh": nhpiv,
                "bluedown_oth_multi_vap_nh": omv,
                "bluedown_hvap_share": float(hv / denom) if vap_t > 0 else np.nan,
                "bluedown_bvap_share": float(bv / denom) if vap_t > 0 else np.nan,
                "bluedown_wvap_share": float(wv / denom) if vap_t > 0 else np.nan,
                "bluedown_avap_share": float(av / denom) if vap_t > 0 else np.nan,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "source_doi": BLUEDOWN_DATAVERSE_DOI,
                "source_license": "CC0-1.0",
            }
        )

    diag_df = pd.DataFrame(records)
    st_pop_sum = int(diag_df.loc[diag_df["geo_level"] == "state", "bluedown_pop_total"].sum())
    cnty_pop_sum = int(diag_df.loc[diag_df["geo_level"] == "county", "bluedown_pop_total"].sum())
    tract_pop_sum = int(diag_df.loc[diag_df["geo_level"] == "tract", "bluedown_pop_total"].sum())
    n_states = int((diag_df["geo_level"] == "state").sum())
    n_counties = int((diag_df["geo_level"] == "county").sum())
    n_tracts = int((diag_df["geo_level"] == "tract").sum())

    if cnty_pop_sum != tract_pop_sum:
        raise ValueError(
            f"BlueDown tract/county hierarchy mismatch: county_pop_sum={cnty_pop_sum:,} != "
            f"tract_pop_sum={tract_pop_sum:,}"
        )
    if st_pop_sum - cnty_pop_sum != state_only_aian_leaf_pop:
        raise ValueError(
            f"BlueDown state/county gap {st_pop_sum - cnty_pop_sum} != accounted "
            f"state_only_aian_leaf_pop={state_only_aian_leaf_pop}"
        )

    out_path = out_dir / "bluedown_2020_county_tract_diagnostics.parquet"
    extra_meta = {
        "builder": "w7b_build_das_bluedown_bef",
        "source_doi": BLUEDOWN_DATAVERSE_DOI,
        "source_license": "CC0-1.0",
        "us_pop_root": us_pop,
        "state_pop_sum": st_pop_sum,
        "county_pop_sum": cnty_pop_sum,
        "tract_pop_sum": tract_pop_sum,
        "state_only_aian_leaf_pop": state_only_aian_leaf_pop,
        "state_only_aian_leaf_folders": state_only_aian_leaf_folders,
        "sparse_leaf_tract_resolution_tiers": dict(tier_counts),
        "block_pop_sum": block_pop_total,
        "block_count_total": block_count_total,
        "state_count": n_states,
        "county_count": n_counties,
        "tract_count": n_tracts,
        "block_parquet_emitted": block_pq_path.name if block_pq_path else None,
    }
    pq_path, _, _ = write_bluedown_diagnostics(
        diag_df,
        out_path,
        source_urls=[BLUEDOWN_ARCHIVE_URL],
        raw_sha256={"bluedown-on-2020-census.zip": raw_sha},
        extra_meta=extra_meta,
        write_odcs=True,
    )
    elapsed = round(time.monotonic() - t0, 1)
    size_mb = round(pq_path.stat().st_size / (1024.0**2), 2)
    logger.info(
        f"Wrote {pq_path.name}: {len(diag_df):,} rows (states={n_states}, counties={n_counties}, "
        f"tracts={n_tracts}, county==tract={cnty_pop_sum == tract_pop_sum}, "
        f"state_only_aian={state_only_aian_leaf_pop}) in {elapsed}s"
    )
    return {
        "artifact": pq_path.name,
        "row_count": int(len(diag_df)),
        "size_mb": size_mb,
        "state_count": n_states,
        "county_count": n_counties,
        "tract_count": n_tracts,
        "block_count_total": block_count_total,
        "us_pop_root": us_pop,
        "state_pop_sum": st_pop_sum,
        "county_pop_sum": cnty_pop_sum,
        "tract_pop_sum": tract_pop_sum,
        "state_only_aian_leaf_pop": state_only_aian_leaf_pop,
        "state_only_aian_leaf_folders": state_only_aian_leaf_folders,
        "sparse_leaf_tract_resolution_tiers": dict(tier_counts),
        "block_pop_sum": block_pop_total,
        "sparse_tree_leaf_pop_sum": (
            block_pop_total + singleton_leaf_pop_total + state_only_aian_leaf_pop
        ),
        "hierarchy_exact_parity": bool(
            us_pop
            == st_pop_sum
            == (cnty_pop_sum + state_only_aian_leaf_pop)
            == (tract_pop_sum + state_only_aian_leaf_pop)
            == (block_pop_total + singleton_leaf_pop_total + state_only_aian_leaf_pop)
        ),
        "block_parquet": block_pq_path.name if block_pq_path else None,
        "block_parquet_size_mb": block_size_mb,
        "elapsed_sec": elapsed,
        "disk_free_gib_after": _free_disk_gib(out_dir),
    }


def _stream_single_ppmf_replicate_for_state(
    rep_idx: int,
    *,
    state_fips: str,
    timeout: float = 2400.0,
    max_attempts: int = 2,
) -> tuple[int, dict[str, list[int]]]:
    """Stream one S3 PPMF replicate gzip through RAM pipes filtering strictly `state_fips` (0 disk).

    Aggregates 18+ person records per 15-digit Census block into:
    `[vap, hvap, wvap_nh, bvap_nh, avap_nh]`.
    Uses `pigz -dc` and `rg -N -F ",{state_fips},"` pre-filtering when available (keeping exact
    `$2=="{state_fips}"` verification in `awk`) so CPU overhead stays negligible.
    """
    url = f"{CENSUS_AWS_PPMF_BASE_URL}/PPMF20_{rep_idx}_PER.csv.gz"
    decompress = "pigz -dc" if shutil.which("pigz") else "gzip -dc"
    prefilter = f'| rg -N -F ",{state_fips}," ' if shutil.which("rg") else ""
    # Columns in PPMF20_k_PER.csv (1-based awk):
    # $2=TABBLKST, $3=TABBLKCOU, $4=TABTRACTCE, $6=TABBLK, $11=QAGE, $12=CENHISP, $13=CENRACE
    # Census 2020 PPMF coding: CENHISP 2=Hispanic, 1=Not Hispanic;
    # CENRACE 01=White alone, 02=Black alone, 04=Asian alone.
    awk_prog = (
        f'$2=="{state_fips}" && ($11+0)>=18 {{'
        "b=$2 $3 $4 $6; "
        "v[b]++; "
        'if($12=="2"){h[b]++} '
        'else {if($13=="01"||$13=="1"){w[b]++} else if($13=="02"||$13=="2"){bl[b]++} '
        'else if($13=="04"||$13=="4"){a[b]++}}'
        "} "
        'END{for(b in v){printf "%s,%d,%d,%d,%d,%d\\n", b, v[b], h[b]+0, w[b]+0, bl[b]+0, a[b]+0}}'
    )
    cmd = (
        f"set -o pipefail; "
        f"curl -fsS --retry 3 --retry-delay 2 --speed-time 60 --speed-limit 10240 "
        f'-A "{DEFAULT_USER_AGENT}" "{url}" '
        f"| {decompress} {prefilter}| LC_ALL=C awk -F, '{awk_prog}'"
    )
    last_err = ""
    for attempt in range(1, max_attempts + 1):
        t0 = time.monotonic()
        proc = subprocess.Popen(
            ["bash", "-c", cmd],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
            last_err = f"timeout after {timeout:.0f}s (attempt {attempt}/{max_attempts})"
            logger.warning(f"PPMF replicate {rep_idx} {last_err}")
            continue

        if proc.returncode == 0:
            blk_counts: dict[str, list[int]] = {}
            tot_vap = 0
            for line in stdout.splitlines():
                parts = line.split(",")
                if len(parts) != 6:
                    continue
                vals = [
                    int(parts[1]),
                    int(parts[2]),
                    int(parts[3]),
                    int(parts[4]),
                    int(parts[5]),
                ]
                blk_counts[parts[0]] = vals
                tot_vap += vals[0]
            logger.info(
                f"Streamed PPMF20_{rep_idx}_PER.csv.gz (state={state_fips}): "
                f"{len(blk_counts):,} blocks, VAP={tot_vap:,} in "
                f"{time.monotonic() - t0:.1f}s (0 MB disk)"
            )
            return rep_idx, blk_counts

        last_err = f"rc={proc.returncode}: {stderr.strip()[:300]}"
        logger.warning(
            f"PPMF replicate {rep_idx} attempt {attempt}/{max_attempts} failed: {last_err}"
        )

    raise RuntimeError(
        f"PPMF replicate {rep_idx} stream failed after {max_attempts} attempts: {last_err}"
    )


def build_ppmf_das_replicate_canary(
    output_dir: Path,
    *,
    corpora_root: Path,
    state_abbr: str = "DE",
    replicate_ids: list[int] | None = None,
    max_workers: int = 8,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7B,
) -> dict[str, Any]:
    """Run 1-state live Census AWS PPMF DAS replicate uncertainty canary (zero disk footprint)."""
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=min_free_gib)

    st = str(state_abbr).strip().upper()
    st_fips = STATE_ABBR_TO_FIPS[st]
    reps = list(replicate_ids) if replicate_ids else list(range(1, 11))
    if len(reps) < 2:
        raise ValueError("Need at least 2 PPMF replicates to estimate DAS variance.")

    wt_path = (
        Path(corpora_root)
        / "w6_dreams"
        / "d3_precinct_spine"
        / "precinct_block_weights_2020"
        / f"state={st}.parquet"
    )
    if not wt_path.is_file():
        raise FileNotFoundError(
            f"Missing existing W6 certified block weights for canary state {st}: {wt_path.name}"
        )
    wt_df = pd.read_parquet(
        wt_path,
        columns=[
            "county_fips_2022",
            "precinct_id_canonical",
            "block_geoid_2020",
            "block_to_precinct_weight",
            "block_vap_2020",
            "block_hvap_2020",
            "block_wvap_2020",
            "block_bvap_2020",
            "block_avap_2020",
        ],
    )

    t0 = time.monotonic()
    logger.info(
        f"Streaming {len(reps)} Census AWS PPMF replicates for canary state {st} ({st_fips}) "
        f"with {max_workers} parallel zero-disk workers"
    )
    rep_results: dict[int, dict[str, list[int]]] = {}
    with ThreadPoolExecutor(max_workers=min(max_workers, len(reps))) as pool:
        futs = {
            pool.submit(_stream_single_ppmf_replicate_for_state, r, state_fips=st_fips): r
            for r in reps
        }
        for fut in as_completed(futs):
            r_id, counts = fut.result()
            rep_results[r_id] = counts

    ordered_reps = sorted(rep_results)
    n_rep = len(ordered_reps)

    # Pre-index block -> (county_fips_2022, list of (precinct_id, weight))
    blk_to_prec: dict[str, list[tuple[str, float]]] = defaultdict(list)
    blk_to_cnty22: dict[str, str] = {}
    prec_to_cnty: dict[str, str] = {}
    prec_n_blocks: dict[str, int] = defaultdict(int)
    pl94_prec: dict[str, np.ndarray] = defaultdict(lambda: np.zeros(5, dtype=np.float64))
    pl94_cnty: dict[str, np.ndarray] = defaultdict(lambda: np.zeros(5, dtype=np.float64))
    pl94_state = np.zeros(5, dtype=np.float64)

    seen_blk_pl94: set[str] = set()
    for row in wt_df.itertuples(index=False):
        b = str(row.block_geoid_2020)
        p = str(row.precinct_id_canonical)
        c = str(row.county_fips_2022).zfill(5)
        w = float(row.block_to_precinct_weight)
        blk_to_prec[b].append((p, w))
        blk_to_cnty22.setdefault(b, c)
        prec_to_cnty[p] = c
        prec_n_blocks[p] += 1
        vec = np.array(
            [
                float(row.block_vap_2020),
                float(row.block_hvap_2020),
                float(row.block_wvap_2020),
                float(row.block_bvap_2020),
                float(row.block_avap_2020),
            ],
            dtype=np.float64,
        )
        pl94_prec[p] += vec * w
        if b not in seen_blk_pl94:
            seen_blk_pl94.add(b)
            pl94_cnty[c] += vec
            pl94_state += vec

    all_counties = sorted(pl94_cnty)
    all_precincts = sorted(pl94_prec)

    # Accumulate (n_rep, 5) arrays per geography (using county_fips_2022 for CT safety)
    rep_state = np.zeros((n_rep, 5), dtype=np.float64)
    rep_cnty = {c: np.zeros((n_rep, 5), dtype=np.float64) for c in all_counties}
    rep_prec = {p: np.zeros((n_rep, 5), dtype=np.float64) for p in all_precincts}

    for ri, r_id in enumerate(ordered_reps):
        bmap = rep_results[r_id]
        for b, vals in bmap.items():
            arr_v = np.array(vals, dtype=np.float64)
            rep_state[ri] += arr_v
            cf = blk_to_cnty22.get(b, b[:5])
            if cf in rep_cnty:
                rep_cnty[cf][ri] += arr_v
            for p, w in blk_to_prec.get(b, ()):
                rep_prec[p][ri] += arr_v * w

    # Verify CENHISP direction on statewide replicate mean vs official P.L. 94-171 HVAP
    mean_st_hvap = float(rep_state[:, 1].mean())
    off_st_hvap = float(pl94_state[1])
    if off_st_hvap > 0 and abs(mean_st_hvap - off_st_hvap) / off_st_hvap > 0.25:
        raise ValueError(
            f"PPMF HVAP mismatch for {st}: replicate mean {mean_st_hvap:,.1f} vs "
            f"official P.L. 94-171 {off_st_hvap:,.1f}; verify CENHISP coding."
        )

    def _summarize_geo(
        geo_level: str,
        geo_id: str,
        county_fips_2022: str | None,
        pl94_vec: np.ndarray,
        rep_mat: np.ndarray,
        n_blocks: int,
    ) -> dict[str, Any]:
        off_vap = float(pl94_vec[0])
        v_reps = rep_mat[:, 0]
        v_mean = float(v_reps.mean())
        v_bias = v_mean - off_vap
        v_se = float(v_reps.std(ddof=1))
        v_rmse = float(np.sqrt(np.mean((v_reps - off_vap) ** 2)))
        # Ashmead et al. (2025) AMC 90% CI around official PPMF0/P.L. 94-171 count
        half_w = _Z90 * v_rmse
        ci_lo = max(0.0, off_vap - half_w)
        ci_hi = off_vap + half_w
        ci_w = ci_hi - ci_lo
        rel_w = (ci_w / off_vap * 100.0) if off_vap > 0.0 else 0.0

        denom_reps = np.where(v_reps > 0.0, v_reps, np.nan)
        share_stats: dict[str, tuple[float, float, float]] = {}
        for idx, key in ((1, "hvap"), (3, "bvap"), (2, "wvap"), (4, "avap")):
            s_reps = np.nan_to_num(rep_mat[:, idx] / denom_reps, nan=0.0)
            s_off = float(pl94_vec[idx] / off_vap) if off_vap > 0.0 else 0.0
            s_mean = float(s_reps.mean())
            s_se = float(s_reps.std(ddof=1))
            s_rmse = float(np.sqrt(np.mean((s_reps - s_off) ** 2)))
            s_ci90_pp = float(2.0 * _Z90 * s_rmse * 100.0)
            share_stats[key] = (s_mean, s_se, s_ci90_pp)

        hs = float(pl94_vec[1] / off_vap) if off_vap > 0.0 else 0.0
        ws = float(pl94_vec[2] / off_vap) if off_vap > 0.0 else 0.0
        bs = float(pl94_vec[3] / off_vap) if off_vap > 0.0 else 0.0
        as_ = float(pl94_vec[4] / off_vap) if off_vap > 0.0 else 0.0
        ent = shannon_racial_entropy(hs, bs, ws, as_)
        param_est = estimate_das_uncertainty(off_vap, hs, bs, ws, as_, n_blocks=max(1, n_blocks))
        risk = bool(
            (off_vap < DAS_SMALL_AREA_VAP_THRESHOLD)
            or (off_vap < DAS_MIXED_SMALL_AREA_VAP_THRESHOLD and ent >= DAS_HIGH_ENTROPY_THRESHOLD)
        )
        return {
            "State_Abbr": st,
            "state_fips": st_fips,
            "geo_level": geo_level,
            "geo_id": geo_id,
            "county_fips_2022": county_fips_2022,
            "n_replicates": n_rep,
            "pl94_vap_official": round(off_vap, 2),
            "ppmf_vap_mean": round(v_mean, 2),
            "ppmf_vap_bias": round(v_bias, 2),
            "ppmf_vap_se": round(v_se, 3),
            "ppmf_vap_rmse": round(v_rmse, 3),
            "ppmf_vap_ci90_low": round(ci_lo, 2),
            "ppmf_vap_ci90_high": round(ci_hi, 2),
            "ppmf_vap_ci90_width": round(ci_w, 2),
            "ppmf_vap_ci90_rel_width_pct": round(rel_w, 4),
            "ppmf_hvap_share_mean": round(share_stats["hvap"][0], 6),
            "ppmf_hvap_share_se": round(share_stats["hvap"][1], 6),
            "ppmf_hvap_share_ci90_width_pp": round(share_stats["hvap"][2], 4),
            "ppmf_bvap_share_mean": round(share_stats["bvap"][0], 6),
            "ppmf_bvap_share_se": round(share_stats["bvap"][1], 6),
            "ppmf_bvap_share_ci90_width_pp": round(share_stats["bvap"][2], 4),
            "ppmf_wvap_share_mean": round(share_stats["wvap"][0], 6),
            "ppmf_wvap_share_se": round(share_stats["wvap"][1], 6),
            "ppmf_wvap_share_ci90_width_pp": round(share_stats["wvap"][2], 4),
            "ppmf_avap_share_mean": round(share_stats["avap"][0], 6),
            "ppmf_avap_share_se": round(share_stats["avap"][1], 6),
            "ppmf_avap_share_ci90_width_pp": round(share_stats["avap"][2], 4),
            "parametric_das_vap_se": round(param_est.das_vap_se, 3),
            "das_small_area_risk_flag": risk,
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
        }

    rows: list[dict[str, Any]] = []
    rows.append(_summarize_geo("state", st, None, pl94_state, rep_state, len(seen_blk_pl94)))
    for c in all_counties:
        n_cb = int(wt_df.loc[wt_df["county_fips_2022"] == c, "block_geoid_2020"].nunique())
        rows.append(_summarize_geo("county", c, c, pl94_cnty[c], rep_cnty[c], n_cb))
    for p in all_precincts:
        rows.append(
            _summarize_geo(
                "precinct", p, prec_to_cnty[p], pl94_prec[p], rep_prec[p], prec_n_blocks[p]
            )
        )

    canary_df = pd.DataFrame(rows)
    out_path = out_dir / "das_ppmf_replicate_canary.parquet"
    source_urls = [f"{CENSUS_AWS_PPMF_BASE_URL}/PPMF20_{r}_PER.csv.gz" for r in ordered_reps]
    prec_rows = canary_df[canary_df["geo_level"] == "precinct"]
    cnty_rows = canary_df[canary_df["geo_level"] == "county"]
    extra_meta = {
        "builder": "w7b_build_das_bluedown_bef",
        "canary_state": st,
        "replicate_ids": ordered_reps,
        "zero_disk_raw_streaming": True,
        "county_median_vap_ci90_width": round(float(cnty_rows["ppmf_vap_ci90_width"].median()), 2),
        "precinct_median_vap_ci90_width": round(
            float(prec_rows["ppmf_vap_ci90_width"].median()), 2
        ),
        "precinct_p90_vap_ci90_width": round(
            float(prec_rows["ppmf_vap_ci90_width"].quantile(0.90)), 2
        ),
        "precinct_median_vap_ci90_rel_width_pct": round(
            float(prec_rows["ppmf_vap_ci90_rel_width_pct"].median()), 4
        ),
    }
    pq_path, _, _ = write_das_ppmf_replicate_canary(
        canary_df,
        out_path,
        source_urls=source_urls,
        extra_meta=extra_meta,
        write_odcs=True,
    )
    elapsed = round(time.monotonic() - t0, 1)
    logger.info(
        f"Wrote {pq_path.name}: {len(canary_df):,} rows ({st} state+counties+precincts), "
        f"precinct median 90% CI width={extra_meta['precinct_median_vap_ci90_width']} VAP "
        f"({extra_meta['precinct_median_vap_ci90_rel_width_pct']}%) in {elapsed}s"
    )
    return {
        "artifact": pq_path.name,
        "canary_state": st,
        "n_replicates": n_rep,
        "replicate_ids": ordered_reps,
        "row_count": int(len(canary_df)),
        "county_count": int(len(cnty_rows)),
        "precinct_count": int(len(prec_rows)),
        "county_median_vap_ci90_width": extra_meta["county_median_vap_ci90_width"],
        "precinct_median_vap_ci90_width": extra_meta["precinct_median_vap_ci90_width"],
        "precinct_p90_vap_ci90_width": extra_meta["precinct_p90_vap_ci90_width"],
        "precinct_median_vap_ci90_rel_width_pct": extra_meta[
            "precinct_median_vap_ci90_rel_width_pct"
        ],
        "elapsed_sec": elapsed,
        "disk_free_gib_after": _free_disk_gib(out_dir),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build Wave 7-B Task 3: Census RDO 2027 BEFs, BlueDown, and AWS PPMF canary."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--corpora-root", type=Path, required=True)
    parser.add_argument(
        "--only",
        choices=("all", "bef", "bluedown", "ppmf"),
        default="all",
    )
    parser.add_argument("--ppmf-state", default="DE")
    parser.add_argument("--ppmf-replicates", type=int, default=10)
    parser.add_argument("--ppmf-workers", type=int, default=8)
    parser.add_argument("--local-bluedown-zip", type=Path, default=None)
    args = parser.parse_args(argv)

    summary: dict[str, Any] = {}
    if args.only in ("all", "bef"):
        summary["bef_2027"] = build_census_rdo_2027_bef(args.output_dir)
    if args.only in ("all", "bluedown"):
        summary["bluedown_2020"] = build_bluedown_2020(
            args.output_dir, local_bluedown_zip=args.local_bluedown_zip
        )
    if args.only in ("all", "ppmf"):
        summary["ppmf_canary"] = build_ppmf_das_replicate_canary(
            args.output_dir,
            corpora_root=args.corpora_root,
            state_abbr=args.ppmf_state,
            replicate_ids=list(range(1, args.ppmf_replicates + 1)),
            max_workers=args.ppmf_workers,
        )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
