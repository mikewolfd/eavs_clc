"""Pure 8-dep streaming PyArrow unifier for the 51-state 2024 precinct spine.

Combines the 20 non-FL Wave-6 certified jurisdictions (``precinct_canonical_crosswalk`` +
``precinct_block_weights_2020``) with all 31 Wave-7B expansion jurisdictions
(``precinct_2024_expansion`` + ``precinct_2024_block_weights`` + ``precinct_2024_expansion_qa``,
including full 67-county PASS FL which replaces the 2-county Wave-6 FL canary) into:

- ``precinct_crosswalk_2024/state={ST}.parquet`` (51 single-row-group ZSTD-3 files)
- ``precinct_block_weights_2024/state={ST}.parquet`` (51 single-row-group ZSTD-3 files)
- ``precinct_crosswalk_2024_qa.parquet`` (51-row unified internal certification scorecard)
- ``unification_audit_receipt.json`` (deterministic conservation & orphan-quarantine audit)

Zero shapefile re-downloads, zero network calls, read-only input handling, and strict 8-dep
runtime allowlist compliance.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
import json
import math
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    assert_entity_grain_pii_clean,
    file_sha256,
    receipt_path_for,
    verify_parquet_receipt,
)
from companions.crosswalks.precinct_block_spine import (
    CONNECTOR_TIER,
    CT_PLANNING_REGION_FIPS,
    DAS_SMALL_AREA_VAP_THRESHOLD,
    ENTITY_GRAIN,
    NON_GEO_REASON_UNASSIGNED_GIS_POLYGON,
    PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    PRECINCT_CROSSWALK_2024_COLUMNS,
    PRECINCT_CROSSWALK_2024_QA_COLUMNS,
    PRECINCT_CROSSWALK_2024_SCHEMA,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    SPINE_WAVE_W6_CERTIFIED,
    SPINE_WAVE_W7B_EXPANSION,
    STRICT_BLOCK_WEIGHT_TOL,
    UNIFIED_2024_ALL_STATES,
    UNIFIED_2024_W6_STATES,
    UNIFIED_2024_W7B_STATES,
    VALID_ALLOCATION_METHODS,
    VALID_QA_STATUSES,
    VALID_RACE_TAXONOMY_VINTAGES,
    WEIGHT_BASIS_BLOCK_VAP_AREAL,
    WEIGHT_BASIS_BLOCK_VAP_CENTROID,
    WEIGHT_BASIS_BLOCK_VAP_EXACT,
    WEIGHT_BASIS_BLOCK_VAP_NLCD,
    assert_weights_canonical_ids_in_crosswalk,
    odcs_path_for,
    write_precinct_crosswalk_2024,
    write_precinct_crosswalk_2024_qa,
)
from companions.crosswalks.precinct_block_spine import (
    DATASET_SPECS as _SPINE_DATASET_SPECS,
)
from companions.odcs import (
    assert_odcs_arrow_parity,
    build_odcs_contract,
    write_odcs_contract,
)
from eavs.io import apply_arrow_schema

# Standard 51-jurisdiction (50 states + DC) 2-digit Census state FIPS lookup
STATE_ABBR_TO_FIPS: dict[str, str] = {
    "AK": "02",
    "AL": "01",
    "AR": "05",
    "AZ": "04",
    "CA": "06",
    "CO": "08",
    "CT": "09",
    "DC": "11",
    "DE": "10",
    "FL": "12",
    "GA": "13",
    "HI": "15",
    "IA": "19",
    "ID": "16",
    "IL": "17",
    "IN": "18",
    "KS": "20",
    "KY": "21",
    "LA": "22",
    "MA": "25",
    "MD": "24",
    "ME": "23",
    "MI": "26",
    "MN": "27",
    "MO": "29",
    "MS": "28",
    "MT": "30",
    "NC": "37",
    "ND": "38",
    "NE": "31",
    "NH": "33",
    "NJ": "34",
    "NM": "35",
    "NV": "32",
    "NY": "36",
    "OH": "39",
    "OK": "40",
    "OR": "41",
    "PA": "42",
    "RI": "44",
    "SC": "45",
    "SD": "46",
    "TN": "47",
    "TX": "48",
    "UT": "49",
    "VA": "51",
    "VT": "50",
    "WA": "53",
    "WI": "55",
    "WV": "54",
    "WY": "56",
}

# Ashmead et al. (2025) TopDown production P.L. 94-171 approximate Monte Carlo SE curve
# (mirrors scripts/dreams/precinct_spine/das_uncertainty.py verbatim inside pure 8-dep runtime)
_DAS_MIXED_SMALL_AREA_VAP_THRESHOLD: int = 500
_DAS_HIGH_ENTROPY_THRESHOLD: float = 1.0
_TOPDOWN_SE_TABLE: tuple[tuple[float, float, float, float], ...] = (
    (50.0, 9.5, 13.0, 1.35),
    (100.0, 12.0, 16.5, 1.25),
    (250.0, 15.0, 20.0, 1.15),
    (500.0, 16.5, 22.0, 1.05),
    (1000.0, 17.5, 23.0, 1.00),
    (2500.0, 18.5, 24.0, 0.95),
    (5000.0, 19.5, 25.0, 0.90),
    (float("inf"), 21.0, 26.5, 0.85),
)


def _shannon_racial_entropy(
    hvap_share: float,
    bvap_share: float,
    wvap_share: float,
    avap_share: float,
) -> float:
    shares = [
        max(0.0, float(hvap_share)),
        max(0.0, float(bvap_share)),
        max(0.0, float(wvap_share)),
        max(0.0, float(avap_share)),
    ]
    shares.append(max(0.0, 1.0 - sum(shares)))
    total = sum(shares)
    if total <= 0.0:
        return 0.0
    entropy = 0.0
    for s in shares:
        p = s / total
        if p > 1e-12:
            entropy -= p * math.log(p)
    return float(entropy)


def _estimate_das_uncertainty(
    vap_2020: float,
    hvap_share: float,
    bvap_share: float,
    wvap_share: float,
    avap_share: float,
    *,
    n_blocks: int = 1,
) -> tuple[float, float, float, float, float, bool]:
    """Return ``(entropy, vap_se, hisp_se, black_se, white_se, small_area_risk_flag)``."""
    vap = max(0.0, float(vap_2020))
    entropy = _shannon_racial_entropy(hvap_share, bvap_share, wvap_share, avap_share)
    high_entropy = entropy >= _DAS_HIGH_ENTROPY_THRESHOLD

    base_vap_se = 21.0
    share_mult = 0.90
    for upper, low_se, high_se, mult in _TOPDOWN_SE_TABLE:
        if vap < upper:
            base_vap_se = high_se if high_entropy else low_se
            share_mult = mult
            break

    block_factor = max(1.0, float(max(1, n_blocks)) ** 0.20)
    vap_se = float(base_vap_se * min(block_factor, 2.5))

    def _share_se(p: float) -> float:
        if vap < 1.0:
            return 0.5
        p_clamped = min(max(float(p), 0.0), 1.0)
        group_se = max(4.0, 0.55 * vap_se * math.sqrt(max(p_clamped, 0.04)))
        var_p = ((1.0 - p_clamped) ** 2 * group_se**2 + p_clamped**2 * (0.55 * vap_se) ** 2) / (
            vap**2
        )
        return float(min(0.5, share_mult * math.sqrt(max(var_p, 0.0))))

    risk_flag = bool(
        (vap < DAS_SMALL_AREA_VAP_THRESHOLD)
        or (vap < _DAS_MIXED_SMALL_AREA_VAP_THRESHOLD and high_entropy)
    )
    return (
        entropy,
        vap_se,
        _share_se(hvap_share),
        _share_se(bvap_share),
        _share_se(wvap_share),
        risk_flag,
    )


def _w6_source_provenance(state_abbr: str, geometry_vintage: str) -> tuple[str, str, str]:
    """Return authoritative ``(source_name, source_dataset_id, source_license)`` for Wave-6."""
    st = str(state_abbr).upper()
    vint = str(geometry_vintage).strip()
    if vint == "ca_swdb_srprec_g24_v01" or st == "CA":
        return (
            "ca_swdb_g24_srprec",
            "srprec_state_g24_v01",
            "Public Domain / UC Berkeley Statewide Database",
        )
    if vint == "nc_sbe_20240723" or st == "NC":
        return (
            "nc_sbe_2024_precincts",
            "SBE_PRECINCTS_20240723",
            "Public Domain (NC State Board of Elections)",
        )
    return (
        "nyt_2024_official_boundary",
        f"{st}-precincts-with-results",
        "NYT 2024 Precinct Map Data / Official State Returns",
    )


def _read_receipt_meta(pq_path: Path) -> tuple[list[str], dict[str, Any], str | None]:
    rec_path = receipt_path_for(pq_path)
    if not rec_path.is_file():
        return [], {}, None
    payload = json.loads(rec_path.read_text(encoding="utf-8"))
    urls = [str(u) for u in payload.get("source_urls") or ()]
    extra = payload.get("extra_meta")
    extra_dict = dict(extra) if isinstance(extra, Mapping) else {}
    pq_sha = payload.get("parquet_sha256")
    return urls, extra_dict, str(pq_sha) if pq_sha else None


def load_census_rdo_bef_blocks(census_rdo_bef_parquet: Path | str) -> frozenset[str]:
    """Read unique non-null 2020 Census block GEOIDs present in a Census RDO BEF Parquet."""
    bef_path = Path(census_rdo_bef_parquet)
    if not bef_path.is_file():
        raise FileNotFoundError(f"Missing Census RDO BEF Parquet at {bef_path}.")
    tbl = pq.read_table(bef_path, columns=["block_geoid_2020"])
    blocks = frozenset(v for v in tbl.column("block_geoid_2020").to_pylist() if v is not None)
    if not blocks:
        raise ValueError(f"Census RDO BEF Parquet {bef_path} contains zero block_geoid_2020 rows.")
    return blocks


def _prune_uninhabited_bef_unassigned_blocks(
    wt_table: pa.Table,
    valid_bef_blocks: frozenset[str] | None,
    *,
    state_abbr: str,
) -> tuple[pa.Table, int, frozenset[str]]:
    """Exclude uninhabited BEF-unassigned water blocks, returning pruned canonical precinct IDs.

    Requires ``block_vap_2020 == 0``, ``block_hu_2020 == 0``, zero race VAP
    (``block_hvap_2020``, ``block_bvap_2020``, ``block_wvap_2020``, ``block_avap_2020`` when
    present), and ``abs(precinct_to_block_vap_weight) <= STRICT_BLOCK_WEIGHT_TOL`` before
    pruning any non-BEF block, failing closed with ValueError otherwise.
    """
    if valid_bef_blocks is None or wt_table.num_rows == 0:
        return wt_table, 0, frozenset()

    geoids = wt_table.column("block_geoid_2020").to_pylist()
    keep_mask = [g in valid_bef_blocks for g in geoids]
    n_keep = sum(keep_mask)
    if n_keep == wt_table.num_rows:
        return wt_table, 0, frozenset()

    dropped = wt_table.filter(pa.array([not k for k in keep_mask]))
    vaps = [0 if v is None else int(v) for v in dropped.column("block_vap_2020").to_pylist()]
    hus = [0 if h is None else int(h) for h in dropped.column("block_hu_2020").to_pylist()]
    p2b_weights = [
        0.0 if w is None else float(w)
        for w in dropped.column("precinct_to_block_vap_weight").to_pylist()
    ]
    race_vap_cols = tuple(
        c
        for c in ("block_hvap_2020", "block_bvap_2020", "block_wvap_2020", "block_avap_2020")
        if c in dropped.schema.names
    )
    race_vap_lists = [
        [0 if v is None else int(v) for v in dropped.column(c).to_pylist()] for c in race_vap_cols
    ]
    bad_idx = [
        i
        for i, (vap, hu, w) in enumerate(zip(vaps, hus, p2b_weights, strict=True))
        if vap != 0
        or hu != 0
        or abs(w) > STRICT_BLOCK_WEIGHT_TOL
        or any(vals[i] != 0 for vals in race_vap_lists)
    ]
    if bad_idx:
        sample = [dropped.column("block_geoid_2020")[i].as_py() for i in bad_idx[:5]]
        raise ValueError(
            f"precinct_block_weights_2024[{state_abbr}]: {len(bad_idx)} non-BEF block row(s) "
            f"have nonzero VAP/HU/weight or race VAP and cannot be pruned safely: {sample}"
        )

    kept = wt_table.filter(pa.array(keep_mask))
    dropped_precs = frozenset(
        str(p) for p in dropped.column("precinct_id_canonical").to_pylist() if p is not None
    )
    kept_precs = {str(p) for p in kept.column("precinct_id_canonical").to_pylist() if p is not None}
    orphaned_precs = sorted(dropped_precs - kept_precs)
    if orphaned_precs:
        raise ValueError(
            f"precinct_block_weights_2024[{state_abbr}]: pruning unassigned blocks would drop "
            f"all blocks for precinct(s) {orphaned_precs[:5]}."
        )
    return kept, int(wt_table.num_rows - n_keep), dropped_precs


def _filter_uninhabited_bef_unassigned_blocks(
    wt_table: pa.Table,
    valid_bef_blocks: frozenset[str] | None,
    *,
    state_abbr: str,
) -> tuple[pa.Table, int]:
    """Exclude uninhabited BEF-unassigned water blocks (VAP == 0, HU == 0), failing closed else.

    Census 2027 Block Equivalency Files omit unassigned ZZ/ZZZ offshore and coastal water
    blocks that have zero population, zero housing units, and zero VAP weight. Removing only
    those verified uninhabited water rows keeps 100% FK integrity against
    census_rdo_2027_bef_cd120_sld26 without altering votes, VAP, or precinct weight sums.
    """
    kept, n_dropped, _ = _prune_uninhabited_bef_unassigned_blocks(
        wt_table, valid_bef_blocks, state_abbr=state_abbr
    )
    return kept, n_dropped


_DAS_FLOAT_COLS: tuple[str, ...] = (
    "racial_entropy_2020",
    "das_vap_se",
    "das_hisp_share_se",
    "das_black_share_se",
    "das_white_share_se",
)


def _weighted_block_sum(grp: pd.DataFrame, col: str, weights: np.ndarray) -> float:
    vals = pd.to_numeric(grp[col], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
    return float((vals * weights).sum())


def _compute_precinct_block_das_summary(
    grp: pd.DataFrame,
) -> tuple[float, float, float, float, float, float, float, bool]:
    """Aggregate weighted VAP/HU and compute DAS uncertainty from a precinct's block rows."""
    w = (
        pd.to_numeric(grp["block_to_precinct_weight"], errors="coerce")
        .fillna(0.0)
        .to_numpy(dtype=np.float64)
    )
    w_vap = _weighted_block_sum(grp, "block_vap_2020", w)
    w_hu = _weighted_block_sum(grp, "block_hu_2020", w)
    if w_vap > 0.0:
        hv_sh, bv_sh, wv_sh, av_sh = (
            _weighted_block_sum(grp, col, w) / w_vap
            for col in (
                "block_hvap_2020",
                "block_bvap_2020",
                "block_wvap_2020",
                "block_avap_2020",
            )
        )
    else:
        hv_sh = bv_sh = wv_sh = av_sh = 0.0
    entropy, vap_se, h_se, b_se, w_se, risk_flag = _estimate_das_uncertainty(
        w_vap, hv_sh, bv_sh, wv_sh, av_sh, n_blocks=int(len(grp))
    )
    return w_vap, w_hu, entropy, vap_se, h_se, b_se, w_se, risk_flag


def _sync_pruned_das_uncertainty(
    wt_table: pa.Table,
    wt_df: pd.DataFrame,
    xw: pd.DataFrame,
    pruned_precincts: frozenset[str],
) -> tuple[pa.Table, pd.DataFrame, pd.DataFrame, dict[str, bool]]:
    """Recompute DAS uncertainty via remaining blocks and sync onto weights and crosswalk."""
    if not pruned_precincts or wt_df.empty:
        return wt_table, wt_df, xw, {}

    sub = wt_df.loc[wt_df["precinct_id_canonical"].astype(str).isin(pruned_precincts)]
    if sub.empty:
        return wt_table, wt_df, xw, {}

    col_maps: dict[str, dict[str, float | bool]] = {
        col: {} for col in (*_DAS_FLOAT_COLS, "das_small_area_risk_flag")
    }
    updated_flags: dict[str, bool] = {}

    for cid, grp in sub.groupby("precinct_id_canonical", sort=False):
        cid_str = str(cid)
        _, _, entropy, vap_se, h_se, b_se, w_se, risk_flag = _compute_precinct_block_das_summary(
            grp
        )
        col_maps["racial_entropy_2020"][cid_str] = entropy
        col_maps["das_vap_se"][cid_str] = vap_se
        col_maps["das_hisp_share_se"][cid_str] = h_se
        col_maps["das_black_share_se"][cid_str] = b_se
        col_maps["das_white_share_se"][cid_str] = w_se
        col_maps["das_small_area_risk_flag"][cid_str] = risk_flag
        updated_flags[cid_str] = risk_flag

    def _apply_to_df(df: pd.DataFrame) -> pd.DataFrame:
        out = df.copy()
        if out.empty:
            return out
        cids = out["precinct_id_canonical"].astype(str)
        mask = cids.isin(updated_flags)
        if not mask.any():
            return out
        target_cids = cids.loc[mask]
        for col, mapping in col_maps.items():
            if col not in out.columns:
                continue
            np_dtype = "bool" if col == "das_small_area_risk_flag" else "float64"
            out.loc[mask, col] = target_cids.map(mapping).to_numpy(dtype=np_dtype)
        return out

    wt_df_out = _apply_to_df(wt_df)
    xw_out = _apply_to_df(xw)

    wt_table_out = wt_table
    for col in (*_DAS_FLOAT_COLS, "das_small_area_risk_flag"):
        if col in wt_table_out.schema.names and col in wt_df_out.columns:
            idx = wt_table_out.schema.get_field_index(col)
            field = wt_table_out.schema.field(idx)
            arr = pa.array(wt_df_out[col].tolist(), type=field.type)
            wt_table_out = wt_table_out.set_column(idx, field, arr)

    return wt_table_out, wt_df_out, xw_out, updated_flags


def _assert_cross_table_das_flag_parity(
    xw: pd.DataFrame,
    *,
    wt_ids: set[str],
    das_flag_map: Mapping[str, bool],
    state_abbr: str,
) -> None:
    """Fail closed if precinct_crosswalk_2024 disagrees on das_small_area_risk_flag."""
    xw_das = (
        xw.loc[xw["precinct_id_canonical"].isin(wt_ids)]
        .drop_duplicates("precinct_id_canonical")
        .set_index("precinct_id_canonical")["das_small_area_risk_flag"]
    )
    das_disagreements = sum(
        1
        for cid, flag in xw_das.items()
        if str(cid) in das_flag_map and bool(flag) != das_flag_map[str(cid)]
    )
    if das_disagreements > 0:
        raise ValueError(
            f"precinct_crosswalk_2024[{state_abbr}]: {das_disagreements} cross-table "
            "das_small_area_risk_flag disagreement(s) against precinct_block_weights_2024."
        )


def _write_arrow_table_single_rg_zstd(
    table: pa.Table,
    out_path: Path,
    *,
    spec_key: str,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None,
    extra_meta: Mapping[str, Any] | None,
    write_odcs: bool,
) -> tuple[Path, Path, Path | None]:
    """Write a PyArrow table atomically as 1-row-group ZSTD-3 Parquet + receipt + ODCS."""
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    # PII guard inspects column names (zero-copy header check)
    header_df = pd.DataFrame(columns=list(table.column_names))
    assert_entity_grain_pii_clean(header_df, entity_grain=ENTITY_GRAIN, context=str(target))

    # Strip arbitrary pandas metadata and enforce exact Arrow schema
    expected_schema = PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA
    clean_table = table.select(expected_schema.names).cast(expected_schema)

    tmp_path = target.with_name(f".{target.name}.tmp")
    pq.write_table(
        clean_table,
        tmp_path,
        compression="zstd",
        compression_level=3,
        row_group_size=max(1, clean_table.num_rows),
    )
    tmp_path.chmod(0o644)
    tmp_path.replace(target)

    meta = pq.read_metadata(target)
    if meta.num_row_groups != 1 and meta.num_rows > 0:
        raise RuntimeError(
            f"{target}: expected 1 row group, wrote {meta.num_row_groups} row groups."
        )
    rec_path = receipt_path_for(target)
    receipt: dict[str, Any] = {
        "artifact": target.name,
        "col_count": int(meta.num_columns),
        "entity_grain": ENTITY_GRAIN,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "parquet_sha256": file_sha256(target),
        "raw_sha256": raw_sha256,
        "row_count": int(meta.num_rows),
        "size_bytes": int(target.stat().st_size),
        "source_urls": [str(u) for u in source_urls],
        "tier": CONNECTOR_TIER,
    }
    if extra_meta:
        receipt["extra_meta"] = dict(extra_meta)
    tmp_rec = rec_path.with_name(f".{rec_path.name}.tmp")
    tmp_rec.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp_rec.chmod(0o644)
    tmp_rec.replace(rec_path)

    spec = _SPINE_DATASET_SPECS[spec_key]
    contract = build_odcs_contract(expected_schema, spec, enforce_concept_types=True)
    assert_odcs_arrow_parity(target, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(target))
    return target, rec_path, odcs_out


def _validate_and_summarize_state_block_weights(
    wt_table: pa.Table,
    *,
    state_abbr: str,
    valid_county_fips_2022: frozenset[str] | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Validate one state's 21-col block-weight table and compute exact per-precinct summaries."""
    wt_df = wt_table.to_pandas(types_mapper=pd.ArrowDtype)
    ctx = f"precinct_block_weights_2024[{state_abbr}]"
    if wt_df.empty:
        return wt_df, {
            "max_block_weight_sum_err": 0.0,
            "max_precinct_weight_sum_err": 0.0,
            "n_blocks_by_precinct": {},
            "das_flag_by_precinct": {},
            "total_weighted_vap": 0.0,
            "total_weighted_hu": 0.0,
            "unique_precinct_ids": set(),
        }

    for req_col in (
        "election_year",
        "State_Abbr",
        "county_fips_2022",
        "precinct_id_canonical",
        "block_geoid_2020",
        "block_to_precinct_weight",
        "precinct_to_block_vap_weight",
        "is_straddling_block",
        "allocation_method",
        "weight_basis",
        "das_small_area_risk_flag",
        "race_taxonomy_vintage",
    ):
        if wt_df[req_col].isna().any():
            raise ValueError(f"{ctx}: null values in required column {req_col!r}.")

    bad_methods = sorted(
        set(wt_df["allocation_method"].astype(str).unique().tolist()) - VALID_ALLOCATION_METHODS
    )
    if bad_methods:
        raise ValueError(f"{ctx}: unsupported allocation_method value(s) {bad_methods}.")
    bad_race = sorted(
        set(wt_df["race_taxonomy_vintage"].astype(str).unique().tolist())
        - VALID_RACE_TAXONOMY_VINTAGES
    )
    if bad_race:
        raise ValueError(f"{ctx}: invalid race_taxonomy_vintage value(s) {bad_race}.")

    if state_abbr == "CT":
        obs_ct = set(wt_df["county_fips_2022"].dropna().astype(str).unique().tolist())
        bad_ct = sorted(obs_ct - CT_PLANNING_REGION_FIPS)
        if bad_ct:
            raise ValueError(f"{ctx}: CT carries non-Planning-Region FIPS {bad_ct}.")
        if wt_df["county_fips_2020"].notna().any():
            raise ValueError(f"{ctx}: CT must set county_fips_2020=NULL.")

    if valid_county_fips_2022 is not None:
        obs_fips = set(wt_df["county_fips_2022"].dropna().astype(str).unique().tolist())
        bad_fips = sorted(obs_fips - valid_county_fips_2022)
        if bad_fips:
            raise ValueError(
                f"{ctx}: county_fips_2022 absent from dim_county_2022: {bad_fips[:10]}."
            )

    b2p = wt_df["block_to_precinct_weight"].to_numpy(dtype=np.float64)
    p2b = wt_df["precinct_to_block_vap_weight"].to_numpy(dtype=np.float64)
    if (
        not np.isfinite(b2p).all()
        or not np.isfinite(p2b).all()
        or (b2p < -STRICT_BLOCK_WEIGHT_TOL).any()
        or (b2p > 1.0 + STRICT_BLOCK_WEIGHT_TOL).any()
        or (p2b < -STRICT_BLOCK_WEIGHT_TOL).any()
        or (p2b > 1.0 + STRICT_BLOCK_WEIGHT_TOL).any()
    ):
        raise ValueError(f"{ctx}: block or precinct weights out of finite [0, 1] bounds.")

    blk_sums = wt_df.groupby("block_geoid_2020", sort=False)["block_to_precinct_weight"].sum()
    max_blk_err = float((blk_sums.astype(float) - 1.0).abs().max()) if len(blk_sums) else 0.0
    if max_blk_err > STRICT_BLOCK_WEIGHT_TOL:
        raise ValueError(
            f"{ctx}: max block_to_precinct_weight sum error {max_blk_err:.2e} > "
            f"{STRICT_BLOCK_WEIGHT_TOL:.1e}."
        )

    pos_mask = wt_df["precinct_vap_2020_total"].astype(float) > 0.0
    if pos_mask.any():
        prec_sums = (
            wt_df.loc[pos_mask]
            .groupby("precinct_id_canonical", sort=False)["precinct_to_block_vap_weight"]
            .sum()
        )
        max_prec_err = float((prec_sums.astype(float) - 1.0).abs().max()) if len(prec_sums) else 0.0
    else:
        max_prec_err = 0.0
    if max_prec_err > STRICT_BLOCK_WEIGHT_TOL:
        raise ValueError(
            f"{ctx}: max precinct_to_block_vap_weight sum error {max_prec_err:.2e} > "
            f"{STRICT_BLOCK_WEIGHT_TOL:.1e}."
        )

    n_blocks_series = wt_df.groupby("precinct_id_canonical", sort=False)["block_geoid_2020"].count()
    n_blocks_by_precinct = {str(k): int(v) for k, v in n_blocks_series.items()}
    das_series = (
        wt_df[["precinct_id_canonical", "das_small_area_risk_flag"]]
        .drop_duplicates("precinct_id_canonical")
        .set_index("precinct_id_canonical")["das_small_area_risk_flag"]
    )
    das_flag_by_precinct = {str(k): bool(v) for k, v in das_series.items()}

    total_weighted_vap = float((wt_df["block_vap_2020"].to_numpy(dtype=np.float64) * b2p).sum())
    total_weighted_hu = float((wt_df["block_hu_2020"].to_numpy(dtype=np.float64) * b2p).sum())
    return wt_df, {
        "max_block_weight_sum_err": max_blk_err,
        "max_precinct_weight_sum_err": max_prec_err,
        "n_blocks_by_precinct": n_blocks_by_precinct,
        "das_flag_by_precinct": das_flag_by_precinct,
        "total_weighted_vap": total_weighted_vap,
        "total_weighted_hu": total_weighted_hu,
        "unique_precinct_ids": set(n_blocks_by_precinct.keys()),
    }


def _build_quarantined_orphan_rows(
    wt_df: pd.DataFrame,
    orphan_ids: Sequence[str],
    *,
    state_abbr: str,
    spine_wave: str,
    qa_status: str,
    geometry_vintage: str,
    source_name: str,
    source_dataset_id: str,
    source_license: str,
    state_weight_err: float,
    existing_pks: set[tuple[int, str, str, str]],
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Synthesize explicit quarantined `unassigned_gis_polygon` rows for GIS-only block orphans.

    Preserves 100% of block-weight rows and 100% of block VAP/HU with zero silent deletion while
    guaranteeing zero orphan ``precinct_id_canonical`` FKs against ``precinct_crosswalk_2024``.
    """
    if not orphan_ids:
        return pd.DataFrame(columns=list(PRECINCT_CROSSWALK_2024_COLUMNS)), []

    sub = wt_df.loc[wt_df["precinct_id_canonical"].isin(set(orphan_ids))].copy()
    rows: list[dict[str, Any]] = []
    audit_entries: list[dict[str, Any]] = []

    for cid in sorted(orphan_ids):
        grp = sub.loc[sub["precinct_id_canonical"] == cid]
        if grp.empty:
            continue
        w = (
            pd.to_numeric(grp["block_to_precinct_weight"], errors="coerce")
            .fillna(0.0)
            .to_numpy(dtype=np.float64)
        )
        raw_vap = int(grp["block_vap_2020"].astype("int64").sum())
        raw_hu = int(grp["block_hu_2020"].astype("int64").sum())
        w_vap, w_hu, entropy, vap_se, h_se, b_se, w_se, computed_risk = (
            _compute_precinct_block_das_summary(grp)
        )
        if w_vap > 0.0:
            hv_sh, bv_sh, wv_sh, av_sh = (
                _weighted_block_sum(grp, col, w) / w_vap
                for col in (
                    "block_hvap_2020",
                    "block_bvap_2020",
                    "block_wvap_2020",
                    "block_avap_2020",
                )
            )
        else:
            hv_sh = bv_sh = wv_sh = av_sh = 0.0

        n_blocks = int(len(grp))
        n_straddling = int(grp["is_straddling_block"].astype(bool).sum())
        # Preserve exact parity with the block-weight partition's das_small_area_risk_flag
        wt_risk = bool(grp["das_small_area_risk_flag"].iloc[0])
        if wt_risk != computed_risk:
            logger.warning(
                f"{state_abbr} orphan {cid}: computed DAS flag {computed_risk} != "
                f"block-weight flag {wt_risk}; preserving block-weight flag for cross-table parity."
            )
            computed_risk = wt_risk

        methods = set(grp["allocation_method"].astype(str).unique().tolist())
        if "nlcd_dasymetric" in methods:
            wb = WEIGHT_BASIS_BLOCK_VAP_NLCD
        elif "areal_subsplit" in methods:
            wb = WEIGHT_BASIS_BLOCK_VAP_AREAL
        elif "centroid_fallback" in methods:
            wb = WEIGHT_BASIS_BLOCK_VAP_CENTROID
        else:
            wb = WEIGHT_BASIS_BLOCK_VAP_EXACT

        parts = str(cid).split(":")
        suffix = parts[-1] if parts else str(cid)
        county_from_cid = parts[2] if len(parts) >= 4 else str(grp["county_fips_2022"].iloc[0])
        # Verify county alignment with constituent blocks
        obs_counties = sorted(grp["county_fips_2022"].astype(str).unique().tolist())
        county_f22 = county_from_cid if county_from_cid in obs_counties else obs_counties[0]
        county_f20 = None if state_abbr == "CT" else county_f22
        yr = int(grp["election_year"].iloc[0])

        precinct_raw = f"UNASSIGNED_GIS_POLYGON:{suffix}"
        pk = (yr, state_abbr, county_f22, precinct_raw)
        if pk in existing_pks:
            precinct_raw = f"UNASSIGNED_GIS_POLYGON:{cid}"
            pk = (yr, state_abbr, county_f22, precinct_raw)
            if pk in existing_pks:
                raise ValueError(
                    f"{state_abbr}: synthetic orphan PK collision on {pk!r} for {cid!r}."
                )
        existing_pks.add(pk)

        rows.append(
            {
                "election_year": yr,
                "State_Abbr": state_abbr,
                "county_fips_2020": county_f20,
                "county_fips_2022": county_f22,
                "precinct_raw": precinct_raw,
                "precinct_id_canonical": str(cid),
                "sub_precinct_token": None,
                "is_geographic_precinct": False,
                "non_geo_bucket_reason": NON_GEO_REASON_UNASSIGNED_GIS_POLYGON,
                "canonicalizer_rule": "unassigned_gis_polygon_quarantine",
                "gis_match_status": NON_GEO_REASON_UNASSIGNED_GIS_POLYGON,
                "geometry_vintage": geometry_vintage,
                "gis_precinct_key": suffix,
                "spine_wave": spine_wave,
                "qa_status": qa_status,
                "source_name": source_name,
                "source_dataset_id": source_dataset_id,
                "source_license": source_license,
                "votes_pres_dem": None,
                "votes_pres_rep": None,
                "votes_pres_other": None,
                "votes_pres_total": None,
                "votes_geographic_only": 0.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 0.0,
                "vap_2020_est": w_vap,
                "hvap_share_2020": hv_sh,
                "bvap_share_2020": bv_sh,
                "wvap_share_2020": wv_sh,
                "avap_share_2020": av_sh,
                "racial_entropy_2020": entropy,
                "das_vap_se": vap_se,
                "das_hisp_share_se": h_se,
                "das_black_share_se": b_se,
                "das_white_share_se": w_se,
                "das_small_area_risk_flag": computed_risk,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": wb,
                "n_blocks_2020": n_blocks,
                "block_weight_sum_max_err": float(state_weight_err),
            }
        )
        audit_entries.append(
            {
                "State_Abbr": state_abbr,
                "county_fips_2022": county_f22,
                "precinct_id_canonical": str(cid),
                "precinct_raw_assigned": precinct_raw,
                "block_rows": n_blocks,
                "straddling_block_rows": n_straddling,
                "exclusive_block_rows": n_blocks - n_straddling,
                "raw_block_vap_2020": raw_vap,
                "raw_block_hu_2020": raw_hu,
                "weighted_vap_2020": round(w_vap, 6),
                "weighted_hu_2020": round(w_hu, 6),
                "das_small_area_risk_flag": computed_risk,
                "resolution": "quarantined_unassigned_gis_polygon",
            }
        )

    return pd.DataFrame(rows), audit_entries


def unify_precinct_2024_spine(
    *,
    w6_dir: Path,
    w7b_dir: Path,
    out_dir: Path,
    dim_county_parquet: Path | None = None,
    census_rdo_bef_parquet: Path | None = None,
    states: Sequence[str] | None = None,
    verify_inputs: bool = True,
    write_odcs: bool = True,
) -> dict[str, Any]:
    """Stream-unify Wave-6 (20 non-FL) + Wave-7B (31 incl. 67-county FL) into 51-state Parquets.

    Parameters
    ----------
    w6_dir:
        Read-only Wave-6 ``precinct_block_spine`` directory containing
        ``precinct_canonical_crosswalk/`` and ``precinct_block_weights_2020/``.
    w7b_dir:
        Read-only Wave-7B ``rdh_precinct_expansion`` directory containing
        ``precinct_2024_expansion/``, ``precinct_2024_block_weights/``, and
        ``precinct_2024_expansion_qa.parquet``.
    out_dir:
        Target output root where ``precinct_crosswalk_2024/``,
        ``precinct_block_weights_2024/``, ``precinct_crosswalk_2024_qa.parquet``, and
        ``unification_audit_receipt.json`` are written atomically.
    dim_county_parquet:
        Optional read-only ``dim_county_2022.parquet`` for strict county FK validation and
        Wave-6 reference county counts.
    states:
        Optional subset of state abbreviations (for unit tests); defaults to all 51
        jurisdictions (:data:`UNIFIED_2024_ALL_STATES`).
    verify_inputs:
        When ``True``, verify sibling ``.sha256.json`` receipts on every read input Parquet.
    write_odcs:
        When ``True``, emit verified sibling ``.odcs.json`` contracts for every output Parquet.
    """
    w6_root = Path(w6_dir)
    w7b_root = Path(w7b_dir)
    out_root = Path(out_dir)

    w6_pcw_dir = w6_root / "precinct_canonical_crosswalk"
    w6_pbw_dir = w6_root / "precinct_block_weights_2020"
    w7_pcw_dir = w7b_root / "precinct_2024_expansion"
    w7_pbw_dir = w7b_root / "precinct_2024_block_weights"
    w7_qa_path = w7b_root / "precinct_2024_expansion_qa.parquet"

    if not w7_qa_path.is_file():
        raise FileNotFoundError(
            f"Missing Wave-7B QA certification ledger {w7_qa_path}; refusing uncertified merge."
        )
    if verify_inputs:
        verify_parquet_receipt(w7_qa_path)
    w7_qa_df = pd.read_parquet(w7_qa_path)
    w7_qa_by_st: dict[str, dict[str, Any]] = {
        str(row["State_Abbr"]).strip().upper(): dict(row)
        for row in w7_qa_df.to_dict(orient="records")
    }

    valid_county_fips: frozenset[str] | None = None
    ref_county_counts: dict[str, int] = {}
    if dim_county_parquet is not None:
        dim_path = Path(dim_county_parquet)
        if not dim_path.is_file():
            raise FileNotFoundError(f"Missing dim_county_2022.parquet at {dim_path}.")
        dim_df = pd.read_parquet(dim_path, columns=["State_Abbr", "county_fips_2022"])
        valid_county_fips = frozenset(dim_df["county_fips_2022"].dropna().astype(str).tolist())
        ref_county_counts = {
            str(k).upper(): int(v)
            for k, v in dim_df.groupby("State_Abbr")["county_fips_2022"].nunique().items()
        }

    valid_bef_blocks: frozenset[str] | None = None
    if census_rdo_bef_parquet is not None:
        valid_bef_blocks = load_census_rdo_bef_blocks(census_rdo_bef_parquet)

    target_states = (
        tuple(sorted({str(s).strip().upper() for s in states}))
        if states is not None
        else UNIFIED_2024_ALL_STATES
    )
    w6_set = frozenset(UNIFIED_2024_W6_STATES)
    w7_set = frozenset(UNIFIED_2024_W7B_STATES)

    out_pcw_dir = out_root / "precinct_crosswalk_2024"
    out_pbw_dir = out_root / "precinct_block_weights_2024"
    out_pcw_dir.mkdir(parents=True, exist_ok=True)
    out_pbw_dir.mkdir(parents=True, exist_ok=True)

    qa_rows: list[dict[str, Any]] = []
    quarantined_orphans: list[dict[str, Any]] = []
    total_pcw_rows = 0
    total_pbw_rows = 0
    total_weighted_vap = 0.0
    total_weighted_hu = 0.0
    total_nonbef_pruned = 0
    pruned_nonbef_by_state: dict[str, int] = {}
    all_qa_source_urls: set[str] = set()
    qa_input_shas: dict[str, str] = {"precinct_2024_expansion_qa": file_sha256(w7_qa_path)}

    for st in target_states:
        if st in w7_set:
            spine_wave = SPINE_WAVE_W7B_EXPANSION
            src_pcw = w7_pcw_dir / f"state={st}.parquet"
            src_pbw = w7_pbw_dir / f"state={st}.parquet"
            if st not in w7_qa_by_st:
                raise ValueError(f"{st}: Wave-7B state missing from {w7_qa_path}; failing closed.")
            w7_qa_row = w7_qa_by_st[st]
            qa_status = str(w7_qa_row["qa_status"]).strip().upper()
            if qa_status not in VALID_QA_STATUSES:
                raise ValueError(f"{st}: invalid qa_status {qa_status!r} in Wave-7B QA ledger.")
        elif st in w6_set:
            spine_wave = SPINE_WAVE_W6_CERTIFIED
            src_pcw = w6_pcw_dir / f"state={st}.parquet"
            src_pbw = w6_pbw_dir / f"state={st}.parquet"
            w7_qa_row = None
            qa_status = "PASS"
        else:
            raise ValueError(f"Unsupported jurisdiction {st!r} outside 51-state 2024 spine.")

        if not src_pcw.is_file():
            raise FileNotFoundError(f"Missing crosswalk input for {st}: {src_pcw}")
        if not src_pbw.is_file():
            raise FileNotFoundError(f"Missing block-weights input for {st}: {src_pbw}")
        if verify_inputs:
            verify_parquet_receipt(src_pcw)
            verify_parquet_receipt(src_pbw)

        pcw_urls, pcw_meta, pcw_sha = _read_receipt_meta(src_pcw)
        pbw_urls, pbw_meta, pbw_sha = _read_receipt_meta(src_pbw)
        st_urls = sorted(set(pcw_urls) | set(pbw_urls)) or [f"file://{src_pcw.name}"]
        all_qa_source_urls.update(st_urls)
        st_raw_shas = {
            f"source_crosswalk_{st}": pcw_sha or file_sha256(src_pcw),
            f"source_block_weights_{st}": pbw_sha or file_sha256(src_pbw),
        }
        qa_input_shas[f"{st}_crosswalk"] = st_raw_shas[f"source_crosswalk_{st}"]

        # 1. Stream & validate 21-col block weights for this state (strip 2020-only flags)
        wt_table = pq.read_table(src_pbw)
        if "has_canonical_precinct" in wt_table.schema.names:
            wt_table = wt_table.drop(["has_canonical_precinct"])
        wt_table, n_bef_dropped, pruned_precs = _prune_uninhabited_bef_unassigned_blocks(
            wt_table, valid_bef_blocks, state_abbr=st
        )
        if n_bef_dropped > 0:
            total_nonbef_pruned += n_bef_dropped
            pruned_nonbef_by_state[st] = n_bef_dropped
        wt_df, wt_stats = _validate_and_summarize_state_block_weights(
            wt_table, state_abbr=st, valid_county_fips_2022=valid_county_fips
        )
        max_blk_err = float(wt_stats["max_block_weight_sum_err"])
        max_prec_err = float(wt_stats["max_precinct_weight_sum_err"])
        state_wt_err = max(max_blk_err, max_prec_err)
        n_blocks_map: dict[str, int] = wt_stats["n_blocks_by_precinct"]
        das_flag_map: dict[str, bool] = dict(wt_stats["das_flag_by_precinct"])
        wt_ids: set[str] = wt_stats["unique_precinct_ids"]

        # 2. Align state crosswalk to unified 41-column PRECINCT_CROSSWALK_2024_SCHEMA
        raw_xw = pq.read_table(src_pcw).to_pandas(types_mapper=pd.ArrowDtype)
        if spine_wave == SPINE_WAVE_W7B_EXPANSION:
            xw = raw_xw.copy()
            xw["sub_precinct_token"] = pd.Series(pd.NA, index=xw.index, dtype="string[pyarrow]")
            xw["canonicalizer_rule"] = pd.Series(pd.NA, index=xw.index, dtype="string[pyarrow]")
            xw["gis_precinct_key"] = pd.Series(pd.NA, index=xw.index, dtype="string[pyarrow]")
            xw["race_alone_or_in_comb_json"] = pd.Series(
                pd.NA, index=xw.index, dtype="string[pyarrow]"
            )
            xw["spine_wave"] = SPINE_WAVE_W7B_EXPANSION
            xw["qa_status"] = qa_status

            non_null_vints = xw["geometry_vintage"].dropna().astype(str).unique().tolist()
            st_geom_vint = (
                str(w7_qa_row["geometry_vintage"])
                if w7_qa_row is not None and pd.notna(w7_qa_row.get("geometry_vintage"))
                else (non_null_vints[0] if non_null_vints else "2024_rdh_precinct")
            )
            st_src_name = str(w7_qa_row["source_name"]) if w7_qa_row is not None else "rdh_2024"
            st_src_id = (
                str(w7_qa_row["source_dataset_id"])
                if w7_qa_row is not None and pd.notna(w7_qa_row.get("source_dataset_id"))
                else ""
            )
            st_src_lic = str(w7_qa_row["source_license"]) if w7_qa_row is not None else ""
            if n_bef_dropped > 0:
                xw["n_blocks_2020"] = (
                    xw["precinct_id_canonical"]
                    .astype(str)
                    .map(n_blocks_map)
                    .fillna(0)
                    .astype("int64")
                )
                xw["block_weight_sum_max_err"] = float(state_wt_err)
        else:
            xw = raw_xw.rename(columns={"gis_source_vintage": "geometry_vintage"}).copy()
            non_null_vints = xw["geometry_vintage"].dropna().astype(str).unique().tolist()
            st_geom_vint = (
                non_null_vints[0]
                if non_null_vints
                else str(
                    pcw_meta.get("geometry_source")
                    or pcw_meta.get("gis_vintage")
                    or "nyt_2024_official_boundary"
                )
            )
            st_src_name, st_src_id, st_src_lic = _w6_source_provenance(st, st_geom_vint)
            xw["spine_wave"] = SPINE_WAVE_W6_CERTIFIED
            xw["qa_status"] = qa_status
            xw["source_name"] = st_src_name
            xw["source_dataset_id"] = st_src_id
            xw["source_license"] = st_src_lic
            # Preserve explicit NULL semantics for votes_pres_* on the 20 Wave-6 states
            for vcol in (
                "votes_pres_dem",
                "votes_pres_rep",
                "votes_pres_other",
                "votes_pres_total",
            ):
                xw[vcol] = np.nan
            xw["n_blocks_2020"] = (
                xw["precinct_id_canonical"].astype(str).map(n_blocks_map).fillna(0).astype("int64")
            )
            xw["block_weight_sum_max_err"] = float(state_wt_err)

        if n_bef_dropped > 0:
            wt_table, wt_df, xw, updated_flags = _sync_pruned_das_uncertainty(
                wt_table, wt_df, xw, pruned_precs
            )
            das_flag_map.update(updated_flags)

        # 3. Fail-closed orphan reconciliation (CA 18 :NONE + NC 1 37063:48 -> zero FK orphans)
        xw_ids = set(xw["precinct_id_canonical"].dropna().astype(str).tolist())
        orphan_ids = sorted(wt_ids - xw_ids)
        st_orphan_audit: list[dict[str, Any]] = []
        if orphan_ids:
            existing_pks = {
                (int(y), str(s), str(c), str(p))
                for y, s, c, p in zip(
                    xw["election_year"].tolist(),
                    xw["State_Abbr"].tolist(),
                    xw["county_fips_2022"].tolist(),
                    xw["precinct_raw"].tolist(),
                    strict=True,
                )
            }
            orphan_df, st_orphan_audit = _build_quarantined_orphan_rows(
                wt_df,
                orphan_ids,
                state_abbr=st,
                spine_wave=spine_wave,
                qa_status=qa_status,
                geometry_vintage=st_geom_vint,
                source_name=st_src_name,
                source_dataset_id=st_src_id,
                source_license=st_src_lic,
                state_weight_err=state_wt_err,
                existing_pks=existing_pks,
            )
            quarantined_orphans.extend(st_orphan_audit)
            xw_base = apply_arrow_schema(
                xw[list(PRECINCT_CROSSWALK_2024_COLUMNS)], PRECINCT_CROSSWALK_2024_SCHEMA
            )
            orphan_typed = apply_arrow_schema(orphan_df, PRECINCT_CROSSWALK_2024_SCHEMA)
            xw = pd.concat([xw_base, orphan_typed], ignore_index=True)
        else:
            xw = xw[list(PRECINCT_CROSSWALK_2024_COLUMNS)].copy()

        # 4. Strict cross-table assertions before writing
        assert_weights_canonical_ids_in_crosswalk(
            xw,
            wt_df,
            state_abbr=st,
            weights_label="precinct_block_weights_2024",
            crosswalk_label="precinct_crosswalk_2024",
        )
        if valid_county_fips is not None:
            st_sentinel = f"{STATE_ABBR_TO_FIPS[st]}000"
            co_22 = xw["county_fips_2022"].dropna().astype(str)
            bad_xw_fips = sorted(set(co_22.tolist()) - valid_county_fips - {st_sentinel})
            if bad_xw_fips:
                raise ValueError(
                    f"precinct_crosswalk_2024[{st}]: county_fips_2022 absent from "
                    f"dim_county_2022: {bad_xw_fips[:10]}."
                )
            sent_rows = xw.loc[xw["county_fips_2022"].astype(str) == st_sentinel]
            if not sent_rows.empty:
                bad_geo = sent_rows["is_geographic_precinct"].astype(bool).any()
                bad_c20 = (
                    sent_rows["county_fips_2020"].notna().any()
                    if "county_fips_2020" in sent_rows.columns
                    else False
                )
                if bad_geo or bad_c20:
                    raise ValueError(
                        f"precinct_crosswalk_2024[{st}]: sentinel {st_sentinel} requires "
                        "is_geographic_precinct=False and county_fips_2020=NULL."
                    )
            wt_bad_fips = sorted(
                set(wt_df["county_fips_2022"].dropna().astype(str).tolist()) - valid_county_fips
            )
            if wt_bad_fips:
                raise ValueError(
                    f"precinct_block_weights_2024[{st}]: county_fips_2022 absent from "
                    f"dim_county_2022: {wt_bad_fips[:10]}."
                )

        # Cross-table DAS small-area risk flag parity (every polygon present in block weights)
        _assert_cross_table_das_flag_parity(
            xw, wt_ids=wt_ids, das_flag_map=das_flag_map, state_abbr=st
        )

        # Write unified block weights & state crosswalk partitions (1 row group ZSTD-3 + ODCS)
        _write_arrow_table_single_rg_zstd(
            wt_table,
            out_pbw_dir / f"state={st}.parquet",
            spec_key="precinct_block_weights_2024",
            source_urls=st_urls,
            raw_sha256=st_raw_shas,
            extra_meta={
                "state_abbr": st,
                "spine_wave": spine_wave,
                "qa_status": qa_status,
                "max_block_weight_sum_err": max_blk_err,
                "max_precinct_weight_sum_err": max_prec_err,
                "weighted_vap_2020_total": round(float(wt_stats["total_weighted_vap"]), 6),
                "weighted_hu_2020_total": round(float(wt_stats["total_weighted_hu"]), 6),
            },
            write_odcs=write_odcs,
        )
        write_precinct_crosswalk_2024(
            xw,
            out_pcw_dir / f"state={st}.parquet",
            source_urls=st_urls,
            raw_sha256=st_raw_shas,
            extra_meta={
                "state_abbr": st,
                "spine_wave": spine_wave,
                "qa_status": qa_status,
                "unassigned_gis_polygon_count": len(st_orphan_audit),
                "max_block_weight_sum_err": max_blk_err,
                "max_precinct_weight_sum_err": max_prec_err,
            },
            write_odcs=write_odcs,
        )

        # 5. Build unified 51-state internal QA scorecard row
        county_obs = int(xw["county_fips_2022"].dropna().astype(str).nunique())
        if spine_wave == SPINE_WAVE_W7B_EXPANSION and w7_qa_row is not None:
            qa_rows.append(
                {
                    "election_year": int(w7_qa_row["election_year"]),
                    "State_Abbr": st,
                    "state_fips": str(w7_qa_row["state_fips"]).zfill(2),
                    "spine_wave": spine_wave,
                    "polygon_count": int(w7_qa_row["polygon_count"]),
                    "precinct_row_count": int(len(xw)),
                    "block_crosswalk_count": int(len(wt_df)),
                    "unassigned_gis_polygon_count": len(st_orphan_audit),
                    "county_count_observed": county_obs,
                    "county_count_reference": int(w7_qa_row["county_count_reference"]),
                    "votes_pres_total_observed": (
                        float(w7_qa_row["votes_pres_total_observed"])
                        if pd.notna(w7_qa_row["votes_pres_total_observed"])
                        else None
                    ),
                    "votes_pres_total_reference": (
                        float(w7_qa_row["votes_pres_total_reference"])
                        if pd.notna(w7_qa_row["votes_pres_total_reference"])
                        else None
                    ),
                    "state_vote_drift_pct": (
                        float(w7_qa_row["state_vote_drift_pct"])
                        if pd.notna(w7_qa_row["state_vote_drift_pct"])
                        else None
                    ),
                    "max_county_drift_pct": (
                        float(w7_qa_row["max_county_drift_pct"])
                        if pd.notna(w7_qa_row["max_county_drift_pct"])
                        else None
                    ),
                    "median_county_drift_pct": (
                        float(w7_qa_row["median_county_drift_pct"])
                        if pd.notna(w7_qa_row["median_county_drift_pct"])
                        else None
                    ),
                    "max_block_weight_sum_err": max_blk_err,
                    "max_precinct_weight_sum_err": max_prec_err,
                    "benchmark_source": (
                        str(w7_qa_row["benchmark_source"])
                        if pd.notna(w7_qa_row["benchmark_source"])
                        else None
                    ),
                    "geometry_vintage": st_geom_vint,
                    "source_name": st_src_name,
                    "source_dataset_id": st_src_id or None,
                    "source_license": st_src_lic,
                    "qa_status": qa_status,
                    "qa_notes": (
                        str(w7_qa_row["qa_notes"]) if pd.notna(w7_qa_row["qa_notes"]) else None
                    ),
                }
            )
        else:
            votes_obs = float(
                pd.to_numeric(xw["votes_geographic_only"], errors="coerce").fillna(0.0).sum()
                + pd.to_numeric(xw["votes_non_geo_quarantined"], errors="coerce").fillna(0.0).sum()
            )
            drift_val = pcw_meta.get("max_county_vote_drift_pct")
            bench_src = pcw_meta.get("benchmark_source")
            if not bench_src:
                bench_src = (
                    "ca_swdb_official_sov"
                    if st == "CA"
                    else ("nc_sbe_official_returns" if st == "NC" else "wave6_certified_benchmark")
                )
            note_parts = [f"wave6_certified; counties={county_obs}"]
            if st == "HI" and ref_county_counts.get("HI") == 5 and county_obs == 4:
                note_parts.append("kalawao_15005_administered_by_maui")
            if st_orphan_audit:
                orph_vap = sum(e["weighted_vap_2020"] for e in st_orphan_audit)
                orph_raw_vap = sum(e["raw_block_vap_2020"] for e in st_orphan_audit)
                note_parts.append(
                    f"quarantined_unassigned_gis_polygons={len(st_orphan_audit)} "
                    f"(raw_block_vap={orph_raw_vap}, weighted_vap={orph_vap:.2f})"
                )
            qa_rows.append(
                {
                    "election_year": 2024,
                    "State_Abbr": st,
                    "state_fips": STATE_ABBR_TO_FIPS[st],
                    "spine_wave": spine_wave,
                    "polygon_count": int(len(wt_ids)),
                    "precinct_row_count": int(len(xw)),
                    "block_crosswalk_count": int(len(wt_df)),
                    "unassigned_gis_polygon_count": len(st_orphan_audit),
                    "county_count_observed": county_obs,
                    "county_count_reference": int(ref_county_counts.get(st, county_obs)),
                    "votes_pres_total_observed": round(votes_obs, 4),
                    "votes_pres_total_reference": None,
                    "state_vote_drift_pct": None,
                    "max_county_drift_pct": (float(drift_val) if drift_val is not None else None),
                    "median_county_drift_pct": None,
                    "max_block_weight_sum_err": max_blk_err,
                    "max_precinct_weight_sum_err": max_prec_err,
                    "benchmark_source": str(bench_src),
                    "geometry_vintage": st_geom_vint,
                    "source_name": st_src_name,
                    "source_dataset_id": st_src_id or None,
                    "source_license": st_src_lic,
                    "qa_status": qa_status,
                    "qa_notes": "; ".join(note_parts),
                }
            )

        total_pcw_rows += int(len(xw))
        total_pbw_rows += int(len(wt_df))
        total_weighted_vap += float(wt_stats["total_weighted_vap"])
        total_weighted_hu += float(wt_stats["total_weighted_hu"])

    qa_df = pd.DataFrame(qa_rows, columns=list(PRECINCT_CROSSWALK_2024_QA_COLUMNS))
    qa_df = qa_df.sort_values(["election_year", "State_Abbr"], kind="mergesort").reset_index(
        drop=True
    )
    qa_pq, qa_rec, qa_odcs = write_precinct_crosswalk_2024_qa(
        qa_df,
        out_root / "precinct_crosswalk_2024_qa.parquet",
        source_urls=sorted(all_qa_source_urls),
        raw_sha256=qa_input_shas,
        extra_meta={
            "states_total": int(len(qa_df)),
            "qa_status_counts": {
                str(k): int(v) for k, v in qa_df["qa_status"].value_counts().items()
            },
            "spine_wave_counts": {
                str(k): int(v) for k, v in qa_df["spine_wave"].value_counts().items()
            },
            "unassigned_gis_polygons_quarantined": len(quarantined_orphans),
        },
        write_odcs=write_odcs,
    )

    audit_receipt: dict[str, Any] = {
        "schema_version": "1.0.0",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "states_unified": len(target_states),
        "spine_wave_counts": {
            str(k): int(v) for k, v in qa_df["spine_wave"].value_counts().items()
        },
        "qa_status_counts": {str(k): int(v) for k, v in qa_df["qa_status"].value_counts().items()},
        "warn_drift_states": sorted(
            qa_df.loc[qa_df["qa_status"] == "WARN_DRIFT", "State_Abbr"].astype(str).tolist()
        ),
        "gated_states": sorted(
            qa_df.loc[qa_df["qa_status"] == "GATED", "State_Abbr"].astype(str).tolist()
        ),
        "wave6_fl_dropped": "FL" in target_states,
        "total_precinct_crosswalk_rows": total_pcw_rows,
        "total_block_weight_rows": total_pbw_rows,
        "total_weighted_vap_2020": round(total_weighted_vap, 4),
        "total_weighted_hu_2020": round(total_weighted_hu, 4),
        "uninhabited_nonbef_water_blocks_pruned": total_nonbef_pruned,
        "uninhabited_nonbef_water_blocks_pruned_by_state": pruned_nonbef_by_state,
        "orphan_precinct_id_canonical_count_post_unify": 0,
        "quarantined_unassigned_gis_polygon_count": len(quarantined_orphans),
        "quarantined_unassigned_gis_polygons": quarantined_orphans,
        "outputs": {
            "precinct_crosswalk_2024_dir": str(out_pcw_dir),
            "precinct_block_weights_2024_dir": str(out_pbw_dir),
            "precinct_crosswalk_2024_qa": str(qa_pq),
            "precinct_crosswalk_2024_qa_receipt": str(qa_rec),
            "precinct_crosswalk_2024_qa_odcs": str(qa_odcs) if qa_odcs else None,
        },
    }
    audit_path = out_root / "unification_audit_receipt.json"
    audit_path.write_text(json.dumps(audit_receipt, indent=2, sort_keys=True) + "\n", "utf-8")
    logger.success(
        f"Unified {len(target_states)} states into {out_root}: "
        f"crosswalk_rows={total_pcw_rows:,}, block_weight_rows={total_pbw_rows:,}, "
        f"quarantined_orphans={len(quarantined_orphans)}, post_unify_orphans=0"
    )
    return audit_receipt


def _merge_pruned_state_counts(
    existing: Any,
    pruned_by_state: Mapping[str, int],
) -> tuple[dict[str, int], int]:
    merged = {str(k): int(v) for k, v in existing.items()} if isinstance(existing, Mapping) else {}
    for st, cnt in pruned_by_state.items():
        merged[st] = merged.get(st, 0) + int(cnt)
    ordered = dict(sorted(merged.items()))
    return ordered, sum(ordered.values())


def _reconcile_staged_spine_qa_and_audit(
    spine_root: Path,
    *,
    pruned_by_state: Mapping[str, int],
    updated_state_metrics: Mapping[str, Mapping[str, Any]],
    write_odcs: bool,
) -> None:
    """Sync staged QA Parquet and JSON audit receipt counts after block pruning."""
    qa_path = spine_root / "precinct_crosswalk_2024_qa.parquet"
    qa_rec_out: Path | None = None
    qa_odcs_out: Path | None = None
    if qa_path.is_file():
        qa_urls, qa_meta, qa_sha = _read_receipt_meta(qa_path)
        prior_qa_sha = qa_sha or file_sha256(qa_path)
        qa_df = pq.read_table(qa_path).to_pandas(types_mapper=pd.ArrowDtype)
        state_series = qa_df["State_Abbr"].astype(str)
        for st, metrics in updated_state_metrics.items():
            mask = state_series == st
            if mask.any():
                qa_df.loc[mask, "precinct_row_count"] = int(metrics["precinct_row_count"])
                qa_df.loc[mask, "block_crosswalk_count"] = int(metrics["block_crosswalk_count"])
                qa_df.loc[mask, "max_block_weight_sum_err"] = float(
                    metrics["max_block_weight_sum_err"]
                )
                qa_df.loc[mask, "max_precinct_weight_sum_err"] = float(
                    metrics["max_precinct_weight_sum_err"]
                )
        for target in (qa_path, receipt_path_for(qa_path), odcs_path_for(qa_path)):
            if target.is_symlink():
                target.unlink()
        qa_by_state, qa_total_pruned = _merge_pruned_state_counts(
            qa_meta.get("uninhabited_nonbef_water_blocks_pruned_by_state"),
            pruned_by_state,
        )
        qa_extra = dict(qa_meta)
        qa_extra["uninhabited_nonbef_water_blocks_pruned_by_state"] = qa_by_state
        qa_extra["uninhabited_nonbef_water_blocks_pruned"] = qa_total_pruned
        _, qa_rec_out, qa_odcs_out = write_precinct_crosswalk_2024_qa(
            qa_df,
            qa_path,
            source_urls=qa_urls or [f"file://{qa_path.name}"],
            raw_sha256={"prior_staged_qa": prior_qa_sha},
            extra_meta=qa_extra,
            write_odcs=write_odcs,
        )

    audit_path = spine_root / "unification_audit_receipt.json"
    if audit_path.is_file():
        audit = json.loads(audit_path.read_text(encoding="utf-8"))
        if audit_path.is_symlink():
            audit_path.unlink()
        audit_by_state, audit_total_pruned = _merge_pruned_state_counts(
            audit.get("uninhabited_nonbef_water_blocks_pruned_by_state"),
            pruned_by_state,
        )
        audit["uninhabited_nonbef_water_blocks_pruned_by_state"] = audit_by_state
        audit["uninhabited_nonbef_water_blocks_pruned"] = audit_total_pruned
        if audit.get("total_block_weight_rows") is not None:
            newly_dropped = sum(int(v) for v in pruned_by_state.values())
            audit["total_block_weight_rows"] = max(
                0, int(audit["total_block_weight_rows"]) - newly_dropped
            )
        if qa_rec_out is not None and isinstance(audit.get("outputs"), dict):
            audit["outputs"]["precinct_crosswalk_2024_qa"] = str(qa_path)
            audit["outputs"]["precinct_crosswalk_2024_qa_receipt"] = str(qa_rec_out)
            audit["outputs"]["precinct_crosswalk_2024_qa_odcs"] = (
                str(qa_odcs_out) if qa_odcs_out else None
            )
        audit_path.write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def prune_uninhabited_bef_unassigned_from_staged_spine(
    spine_dir: Path | str,
    census_rdo_bef_parquet: Path | str,
    *,
    dim_county_parquet: Path | str | None = None,
    states: Sequence[str] | None = None,
    write_odcs: bool = False,
) -> dict[str, int]:
    """Prune uninhabited BEF-unassigned water blocks in existing unified 2024 spine files.

    Leaves states with zero unassigned blocks untouched (preserving symlinks or existing files)
    and rewrites affected state partitions, QA scorecard, and audit receipt atomically.
    """
    spine_root = Path(spine_dir)
    pbw_dir = spine_root / "precinct_block_weights_2024"
    pcw_dir = spine_root / "precinct_crosswalk_2024"
    valid_bef_blocks = load_census_rdo_bef_blocks(census_rdo_bef_parquet)

    valid_county_fips: frozenset[str] | None = None
    if dim_county_parquet is not None:
        dim_path = Path(dim_county_parquet)
        if not dim_path.is_file():
            raise FileNotFoundError(f"Missing dim_county_2022.parquet at {dim_path}.")
        dim_df = pd.read_parquet(dim_path, columns=["county_fips_2022"])
        valid_county_fips = frozenset(dim_df["county_fips_2022"].dropna().astype(str).tolist())

    target_states = (
        tuple(sorted({str(s).strip().upper() for s in states}))
        if states is not None
        else UNIFIED_2024_ALL_STATES
    )
    pruned_by_state: dict[str, int] = {}
    updated_state_metrics: dict[str, dict[str, Any]] = {}
    for st in target_states:
        pbw_path = pbw_dir / f"state={st}.parquet"
        pcw_path = pcw_dir / f"state={st}.parquet"
        if not pbw_path.is_file():
            continue
        wt_raw = pq.read_table(pbw_path)
        wt_filtered, n_dropped, pruned_precs = _prune_uninhabited_bef_unassigned_blocks(
            wt_raw, valid_bef_blocks, state_abbr=st
        )
        if n_dropped == 0:
            continue
        if not pcw_path.is_file():
            raise FileNotFoundError(f"Missing paired precinct_crosswalk_2024 partition: {pcw_path}")

        wt_df, wt_stats = _validate_and_summarize_state_block_weights(
            wt_filtered, state_abbr=st, valid_county_fips_2022=valid_county_fips
        )
        xw = pq.read_table(pcw_path).to_pandas(types_mapper=pd.ArrowDtype)
        n_blocks_map: dict[str, int] = wt_stats["n_blocks_by_precinct"]
        state_wt_err = max(
            float(wt_stats["max_block_weight_sum_err"]),
            float(wt_stats["max_precinct_weight_sum_err"]),
        )
        xw["n_blocks_2020"] = (
            xw["precinct_id_canonical"].astype(str).map(n_blocks_map).fillna(0).astype("int64")
        )
        xw["block_weight_sum_max_err"] = float(state_wt_err)
        wt_filtered, wt_df, xw, updated_flags = _sync_pruned_das_uncertainty(
            wt_filtered, wt_df, xw, pruned_precs
        )
        das_flag_map = dict(wt_stats["das_flag_by_precinct"])
        das_flag_map.update(updated_flags)
        assert_weights_canonical_ids_in_crosswalk(
            xw,
            wt_df,
            state_abbr=st,
            weights_label="precinct_block_weights_2024",
            crosswalk_label="precinct_crosswalk_2024",
        )
        _assert_cross_table_das_flag_parity(
            xw,
            wt_ids=wt_stats["unique_precinct_ids"],
            das_flag_map=das_flag_map,
            state_abbr=st,
        )

        pbw_urls, pbw_meta, pbw_sha = _read_receipt_meta(pbw_path)
        pcw_urls, pcw_meta, pcw_sha = _read_receipt_meta(pcw_path)
        prior_pbw_sha = pbw_sha or file_sha256(pbw_path)
        prior_pcw_sha = pcw_sha or file_sha256(pcw_path)

        for target in (
            pbw_path,
            pcw_path,
            receipt_path_for(pbw_path),
            receipt_path_for(pcw_path),
            odcs_path_for(pbw_path),
            odcs_path_for(pcw_path),
        ):
            if target.is_symlink():
                target.unlink()

        _write_arrow_table_single_rg_zstd(
            wt_filtered,
            pbw_path,
            spec_key="precinct_block_weights_2024",
            source_urls=pbw_urls or [f"file://{pbw_path.name}"],
            raw_sha256={"prior_staged_partition": prior_pbw_sha},
            extra_meta={
                **pbw_meta,
                "state_abbr": st,
                "uninhabited_nonbef_water_blocks_pruned": n_dropped,
                "max_block_weight_sum_err": float(wt_stats["max_block_weight_sum_err"]),
                "max_precinct_weight_sum_err": float(wt_stats["max_precinct_weight_sum_err"]),
            },
            write_odcs=write_odcs,
        )
        write_precinct_crosswalk_2024(
            xw,
            pcw_path,
            source_urls=pcw_urls or [f"file://{pcw_path.name}"],
            raw_sha256={"prior_staged_partition": prior_pcw_sha},
            extra_meta={
                **pcw_meta,
                "state_abbr": st,
                "uninhabited_nonbef_water_blocks_pruned": n_dropped,
                "max_block_weight_sum_err": float(wt_stats["max_block_weight_sum_err"]),
                "max_precinct_weight_sum_err": float(wt_stats["max_precinct_weight_sum_err"]),
            },
            write_odcs=write_odcs,
        )
        pruned_by_state[st] = n_dropped
        updated_state_metrics[st] = {
            "precinct_row_count": int(len(xw)),
            "block_crosswalk_count": int(len(wt_df)),
            "max_block_weight_sum_err": float(wt_stats["max_block_weight_sum_err"]),
            "max_precinct_weight_sum_err": float(wt_stats["max_precinct_weight_sum_err"]),
        }

    if pruned_by_state:
        _reconcile_staged_spine_qa_and_audit(
            spine_root,
            pruned_by_state=pruned_by_state,
            updated_state_metrics=updated_state_metrics,
            write_odcs=write_odcs,
        )
    return pruned_by_state


__all__ = [
    "STATE_ABBR_TO_FIPS",
    "load_census_rdo_bef_blocks",
    "prune_uninhabited_bef_unassigned_from_staged_spine",
    "unify_precinct_2024_spine",
]
