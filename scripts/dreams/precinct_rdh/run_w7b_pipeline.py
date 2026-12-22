"""Compile Wave 7-B build receipt (`w7b_precinct_rdh_receipt.json`) cleanly with zero host paths."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil
from typing import Any

import pandas as pd

from companions.crosswalks.das_bluedown_crosswalk import (
    load_bluedown_blocks,
    load_bluedown_diagnostics,
    load_census_rdo_2027_bef,
    load_das_ppmf_replicate_canary,
)
from companions.crosswalks.rdh_precinct_expansion import (
    W6_PRIOR_CERTIFIED_STATES,
    load_precinct_2024_expansion_qa,
    load_precinct_2026_rdh_qa,
)
from eavs.io import write_text_atomic


def _free_disk_gib(path: Path) -> float:
    probe = Path(path).resolve()
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    return round(shutil.disk_usage(probe).free / (1024.0**3), 2)


def compile_w7b_receipt(output_dir: Path) -> Path:
    """Verify every Wave 7-B Parquet + receipt + ODCS contract and emit build receipt JSON."""
    out_dir = Path(output_dir)
    qa24 = load_precinct_2024_expansion_qa(out_dir / "precinct_2024_expansion_qa.parquet")
    qa26 = load_precinct_2026_rdh_qa(out_dir / "precinct_2026_rdh_qa.parquet")
    bef_df = load_census_rdo_2027_bef(out_dir / "census_rdo_2027_bef_cd120_sld26.parquet")
    bd_df = load_bluedown_diagnostics(out_dir / "bluedown_2020_county_tract_diagnostics.parquet")
    ppmf_df = load_das_ppmf_replicate_canary(out_dir / "das_ppmf_replicate_canary.parquet")

    w7b_pass = sorted(qa24.loc[qa24["qa_status"] == "PASS", "State_Abbr"].astype(str).tolist())
    w7b_warn = sorted(
        qa24.loc[qa24["qa_status"] == "WARN_DRIFT", "State_Abbr"].astype(str).tolist()
    )
    w7b_gated = sorted(qa24.loc[qa24["qa_status"] == "GATED", "State_Abbr"].astype(str).tolist())
    combined_certified = sorted(set(W6_PRIOR_CERTIFIED_STATES) | set(w7b_pass))

    # Check FL statewide 67-county upgrade
    fl_row = qa24.loc[qa24["State_Abbr"] == "FL"]
    fl_counties = int(fl_row["county_count_observed"].iloc[0]) if not fl_row.empty else 0
    fl_status = str(fl_row["qa_status"].iloc[0]) if not fl_row.empty else "MISSING"

    # BlueDown hierarchy parity & explicit State=118 (IN AIAN, pop=19) accounting
    st_pop = int(bd_df.loc[bd_df["geo_level"] == "state", "bluedown_pop_total"].sum())
    cnty_pop = int(bd_df.loc[bd_df["geo_level"] == "county", "bluedown_pop_total"].sum())
    tract_pop = int(bd_df.loc[bd_df["geo_level"] == "tract", "bluedown_pop_total"].sum())
    bd_blk_pq = out_dir / "bluedown_2020_blocks.parquet"
    bd_blk_rows: int | None = None
    bd_blk_pop: int | None = None
    if bd_blk_pq.is_file():
        bd_blk_df = load_bluedown_blocks(bd_blk_pq)
        bd_blk_rows = int(len(bd_blk_df))
        bd_blk_pop = int(bd_blk_df["bluedown_pop_total"].sum())

    # PPMF canary summary
    ppmf_prec = ppmf_df[ppmf_df["geo_level"] == "precinct"]
    ppmf_cnty = ppmf_df[ppmf_df["geo_level"] == "county"]
    ppmf_st = str(ppmf_df["State_Abbr"].iloc[0]) if not ppmf_df.empty else ""

    state_by_state_2024: dict[str, dict[str, Any]] = {}
    for rec in qa24.to_dict(orient="records"):
        st = str(rec["State_Abbr"])
        state_by_state_2024[st] = {
            "qa_status": str(rec["qa_status"]),
            "polygon_count": int(rec["polygon_count"]),
            "precinct_row_count": int(rec["precinct_row_count"]),
            "block_crosswalk_count": int(rec["block_crosswalk_count"]),
            "county_count_observed": int(rec["county_count_observed"]),
            "county_count_reference": int(rec["county_count_reference"]),
            "state_vote_drift_pct": float(rec["state_vote_drift_pct"]),
            "max_county_drift_pct": float(rec["max_county_drift_pct"]),
            "median_county_drift_pct": float(rec["median_county_drift_pct"]),
            "max_block_weight_sum_err": float(rec["max_block_weight_sum_err"]),
            "max_precinct_weight_sum_err": float(rec["max_precinct_weight_sum_err"]),
            "benchmark_source": str(rec["benchmark_source"]),
            "geometry_vintage": str(rec["geometry_vintage"]),
            "source_dataset_id": str(rec["source_dataset_id"]),
            "qa_notes": str(rec["qa_notes"]),
        }

    state_by_state_2026: dict[str, dict[str, Any]] = {}
    for rec in qa26.to_dict(orient="records"):
        st = str(rec["State_Abbr"])
        state_by_state_2026[st] = {
            "qa_status": str(rec["qa_status"]),
            "polygon_count": int(rec["polygon_count"]),
            "precinct_row_count": int(rec["precinct_row_count"]),
            "block_crosswalk_count": int(rec["block_crosswalk_count"]),
            "county_count_observed": int(rec["county_count_observed"]),
            "top_contest_office": str(rec["top_contest_office"]),
            "votes_top_total": float(rec["votes_top_total"]),
            "medsl_2026_drift_pct": (
                None if pd.isna(rec["medsl_2026_drift_pct"]) else float(rec["medsl_2026_drift_pct"])
            ),
            "geometry_vintage": str(rec["geometry_vintage"]),
            "source_dataset_id": str(rec["source_dataset_id"]),
        }

    receipt: dict[str, Any] = {
        "schema_version": "1.0.0",
        "wave": "W7-B",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "disk_free_gib_remaining": _free_disk_gib(out_dir),
        "task_1_precinct_2024_expansion": {
            "prior_w6_certified_count": len(W6_PRIOR_CERTIFIED_STATES),
            "w7b_states_evaluated": int(len(qa24)),
            "w7b_pass_count": len(w7b_pass),
            "w7b_warn_drift_count": len(w7b_warn),
            "w7b_gated_count": len(w7b_gated),
            "combined_national_certified_count": len(combined_certified),
            "combined_national_certified_states": combined_certified,
            "w7b_pass_states": w7b_pass,
            "w7b_warn_drift_states": w7b_warn,
            "w7b_gated_states": w7b_gated,
            "fl_statewide_67_county_upgrade": {
                "counties_observed": fl_counties,
                "qa_status": fl_status,
            },
            "max_block_weight_sum_err_all_states": float(
                qa24["max_block_weight_sum_err"].max() if not qa24.empty else 0.0
            ),
            "total_polygons_built": int(qa24["polygon_count"].sum()),
            "total_block_weight_rows_built": int(qa24["block_crosswalk_count"].sum()),
            "states": state_by_state_2024,
        },
        "task_2_precinct_2026_expansion": {
            "rdh_boundary_state_count": int(
                (qa26["geometry_vintage"] == "2026_rdh_precinct").sum()
            ),
            "medsl_tabular_state_count": int(
                (qa26["geometry_vintage"] == "2026_medsl_tabular").sum()
            ),
            "total_2026_states": int(len(qa26)),
            "states": state_by_state_2026,
        },
        "task_3_bef_bluedown_ppmf": {
            "census_rdo_2027_bef": {
                "artifact": "census_rdo_2027_bef_cd120_sld26.parquet",
                "block_count": int(len(bef_df)),
                "state_count": int(bef_df["State_Abbr"].nunique()),
                "cd120_district_count": int(bef_df["cd120_geoid"].dropna().nunique()),
                "sldl26_district_count": int(bef_df["sldl26_geoid"].dropna().nunique()),
                "sldu26_district_count": int(bef_df["sldu26_geoid"].dropna().nunique()),
            },
            "bluedown_2020": {
                "artifact": "bluedown_2020_county_tract_diagnostics.parquet",
                "row_count": int(len(bd_df)),
                "state_count": int((bd_df["geo_level"] == "state").sum()),
                "county_count": int((bd_df["geo_level"] == "county").sum()),
                "tract_count": int((bd_df["geo_level"] == "tract").sum()),
                "state_pop_sum": st_pop,
                "county_pop_sum": cnty_pop,
                "tract_pop_sum": tract_pop,
                "county_tract_exact_parity": bool(cnty_pop == tract_pop),
                "state_only_aian_leaf_pop": int(st_pop - cnty_pop),
                "state_only_aian_leaf_note": (
                    "Indiana AIAN subtree State=118 (Pokagon Band trust land in St. Joseph County "
                    "18141, pop=19) is a single-child State-only spine leaf in BlueDown with no "
                    "County/Tract subdirectory; state_pop_sum - county_pop_sum == 19."
                ),
                "county_vs_state_parity_pct": (
                    round(cnty_pop / st_pop * 100.0, 6) if st_pop > 0 else 0.0
                ),
                "tract_vs_state_parity_pct": (
                    round(tract_pop / st_pop * 100.0, 6) if st_pop > 0 else 0.0
                ),
                "hierarchy_exact_parity": bool(cnty_pop == tract_pop and (st_pop - cnty_pop) == 19),
                "block_parquet_emitted": bd_blk_pq.name if bd_blk_pq.is_file() else None,
                "block_parquet_row_count": bd_blk_rows,
                "block_parquet_pop_sum": bd_blk_pop,
                "block_parquet_coverage_pct": (
                    round(bd_blk_pop / st_pop * 100.0, 2)
                    if (bd_blk_pop is not None and st_pop > 0)
                    else None
                ),
                "block_parquet_size_mb": (
                    round(bd_blk_pq.stat().st_size / (1024.0**2), 2)
                    if bd_blk_pq.is_file()
                    else None
                ),
            },
            "ppmf_das_canary": {
                "artifact": "das_ppmf_replicate_canary.parquet",
                "canary_state": ppmf_st,
                "n_replicates": int(ppmf_df["n_replicates"].iloc[0]) if not ppmf_df.empty else 0,
                "county_count": int(len(ppmf_cnty)),
                "precinct_count": int(len(ppmf_prec)),
                "county_median_vap_ci90_width": round(
                    float(ppmf_cnty["ppmf_vap_ci90_width"].median()), 2
                ),
                "precinct_median_vap_ci90_width": round(
                    float(ppmf_prec["ppmf_vap_ci90_width"].median()), 2
                ),
                "precinct_p90_vap_ci90_width": round(
                    float(ppmf_prec["ppmf_vap_ci90_width"].quantile(0.90)), 2
                ),
                "precinct_median_vap_ci90_rel_width_pct": round(
                    float(ppmf_prec["ppmf_vap_ci90_rel_width_pct"].median()), 4
                ),
            },
        },
    }

    rec_path = out_dir / "w7b_precinct_rdh_receipt.json"
    serialized = json.dumps(receipt, indent=2, sort_keys=True) + "\n"
    host_prefixes = ("/" + "Users/", "/" + "home/")
    if any(pfx in serialized for pfx in host_prefixes):
        raise ValueError("Host home path leaked into w7b_precinct_rdh_receipt.json")
    if "\u2014" in serialized or "\u2013" in serialized:
        raise ValueError("Em-dash or en-dash detected in w7b_precinct_rdh_receipt.json")
    write_text_atomic(serialized, rec_path)
    return rec_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compile Wave 7-B build receipt JSON.")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    rec = compile_w7b_receipt(args.output_dir)
    print(rec.read_text(encoding="utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
