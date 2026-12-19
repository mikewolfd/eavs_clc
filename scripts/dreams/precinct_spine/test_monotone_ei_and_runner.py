"""Offline GIS/scipy unit tests for W2-D3 Monotone EI, CT Planning Regions, and spine runner.

Run inside the isolated GIS/scipy environment (never imported by the 8-dep root wheel):
    cd scripts/dreams
    PYTHONPATH=../.. .venv/bin/python -m unittest discover -s precinct_spine -p "test_*.py"
"""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest
from unittest import mock

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely

from companions.crosswalks.precinct_block_spine import (
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_BLOCK_VAP_EXACT,
    WEIGHT_BASIS_NON_GEO_QUARANTINED,
    load_precinct_monotone_ei_diagnostics,
    write_precinct_canonical_crosswalk,
)
from scripts.dreams.precinct_spine.blocks import (
    ALBERS_EQUAL_AREA_CRS,
    overlay_precincts_to_blocks_2020,
)
from scripts.dreams.precinct_spine.build_state_spine import (
    STATE_META_51,
    assign_ct_blocks_to_planning_regions,
    build_and_verify_state_precinct_spine,
)
from scripts.dreams.precinct_spine.monotone_ei import (
    compute_exact_duncan_davis_bounds,
    propagate_das_uncertainty_on_dd_bounds,
    run_seine_monotone_ei_diagnostics,
    solve_monotone_ei_bounds,
)


class TestMonotoneEiAndRunner(unittest.TestCase):
    def test_state_meta_covers_all_51_jurisdictions(self) -> None:
        self.assertEqual(len(STATE_META_51), 51)
        self.assertIn("DC", STATE_META_51)
        self.assertIn("CT", STATE_META_51)
        self.assertIn("CA", STATE_META_51)
        self.assertIn("NC", STATE_META_51)
        self.assertIn("FL", STATE_META_51)

    def test_exact_duncan_davis_homogeneous_and_heterogeneous_bounds(self) -> None:
        # Homogeneous precincts (X in {0, 1}) are exact point-identified: dd_lower == dd_upper
        vap = np.array([1000.0, 1000.0, 1000.0, 1000.0])
        x_hom = np.array([1.0, 1.0, 0.0, 0.0])
        votes = np.array([800.0, 600.0, 400.0, 300.0])
        lo, hi = compute_exact_duncan_davis_bounds(votes, vap, x_hom)
        self.assertAlmostEqual(lo, 0.70, places=6)
        self.assertAlmostEqual(hi, 0.70, places=6)

        # Mixed 50/50 precinct with 60% turnout has exact DD bounds [0.20, 1.00]
        lo_m, hi_m = compute_exact_duncan_davis_bounds(
            np.array([600.0]), np.array([1000.0]), np.array([0.50])
        )
        self.assertAlmostEqual(lo_m, 0.20, places=6)
        self.assertAlmostEqual(hi_m, 1.00, places=6)

    def test_monotone_ei_tightens_bounds_and_contains_truth(self) -> None:
        # Synthetic monotone county: true group rate increases smoothly with group share X
        rng = np.random.default_rng(42)
        p = 60
        x = np.linspace(0.05, 0.95, p)
        vap = np.full(p, 1000.0)
        beta_g_true = 0.45 + 0.35 * x  # non-decreasing from 0.4675 to 0.7825
        beta_ng_true = 0.35 + 0.15 * x  # non-decreasing from 0.3575 to 0.4925
        votes = vap * (x * beta_g_true + (1.0 - x) * beta_ng_true)
        # Small jitter preserving monotonicity across bins
        votes = np.clip(votes + rng.normal(0.0, 2.0, size=p), 0.0, vap)
        true_agg_rate = float(np.sum(vap * x * beta_g_true) / np.sum(vap * x))

        res = solve_monotone_ei_bounds(votes, vap, x)
        self.assertEqual(res.monotone_direction, "non_decreasing")
        self.assertGreater(res.width_reduction_pp, 5.0)
        self.assertLessEqual(res.dd_lower, res.mei_lower + 1e-6)
        self.assertLessEqual(res.mei_lower, res.mei_upper + 1e-6)
        self.assertLessEqual(res.mei_upper, res.dd_upper + 1e-6)
        self.assertLessEqual(res.mei_lower - 0.01, true_agg_rate)
        self.assertGreaterEqual(res.mei_upper + 0.01, true_agg_rate)
        if res.mei_point_est is not None:
            self.assertGreaterEqual(res.mei_point_est, res.mei_lower - 1e-6)
            self.assertLessEqual(res.mei_point_est, res.mei_upper + 1e-6)

    def test_monotone_ei_empirical_refutation_falls_back_cleanly(self) -> None:
        # Construct strongly non-monotone U-shaped data where neither increasing nor decreasing
        # monotone rates can satisfy bin Duncan-Davis boxes simultaneously:
        # Bin 1 (X=0.90): T=0.95 -> L1 = (0.95-0.10)/0.90 = 0.944
        # Bin 2 (X=0.95): T=0.05 -> U2 = 0.05/0.95 = 0.0526
        # Bin 3 (X=0.99): T=0.98 -> L3 = (0.98-0.01)/0.99 = 0.9798
        vap = np.array([1000.0, 1000.0, 1000.0])
        x = np.array([0.90, 0.95, 0.99])
        votes = np.array([950.0, 50.0, 980.0])
        res = solve_monotone_ei_bounds(votes, vap, x)
        self.assertEqual(res.monotone_direction, "refuted_dd_fallback")
        self.assertAlmostEqual(res.mei_lower, res.dd_lower, places=6)
        self.assertAlmostEqual(res.mei_upper, res.dd_upper, places=6)
        self.assertAlmostEqual(res.width_reduction_pp, 0.0, places=6)
        self.assertIsNone(res.mei_point_est)

    def test_das_uncertainty_propagation_scales_with_noise_and_is_seeded(self) -> None:
        vap = np.array([500.0, 800.0, 1200.0, 400.0])
        x = np.array([0.20, 0.45, 0.70, 0.85])
        votes = np.array([250.0, 480.0, 840.0, 320.0])
        se_low = propagate_das_uncertainty_on_dd_bounds(
            votes, vap, x, np.full(4, 5.0), np.full(4, 0.005), n_replicates=120, seed=12345
        )
        se_low_repeat = propagate_das_uncertainty_on_dd_bounds(
            votes, vap, x, np.full(4, 5.0), np.full(4, 0.005), n_replicates=120, seed=12345
        )
        se_high = propagate_das_uncertainty_on_dd_bounds(
            votes, vap, x, np.full(4, 45.0), np.full(4, 0.05), n_replicates=120, seed=12345
        )
        self.assertEqual(se_low, se_low_repeat)
        self.assertGreater(se_high, se_low)

    def test_monotone_ei_deduplicates_m1_subprecincts_and_isolates_mode_reallocation(self) -> None:
        # Two canonical geographic precincts where P1 has two M:1 rows (CA SVPREC in-person + VBM)
        # plus one countywide quarantined absentee bucket causing non-zero mode_reallocation shift.
        rows = []
        # P1 split across two sub-rows (VAP=1000 must NOT be double-counted to 2000!)
        for raw_p, sub_t, v_geo, v_reall in (
            ("P1", None, 400.0, 500.0),
            ("P1A", "A", 300.0, 375.0),
        ):
            rows.append(
                {
                    "election_year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "county_fips_2022": "06001",
                    "precinct_raw": raw_p,
                    "precinct_id_canonical": "2024:CA:06001:P1",
                    "sub_precinct_token": sub_t,
                    "is_geographic_precinct": True,
                    "non_geo_bucket_reason": None,
                    "canonicalizer_rule": "ca_svprec_strip_vbm_suffix",
                    "gis_match_status": "exact_gis",
                    "gis_source_vintage": "ca_swdb_2024",
                    "gis_precinct_key": "P1",
                    "votes_geographic_only": v_geo,
                    "votes_non_geo_quarantined": 0.0,
                    "votes_mode_reallocated": v_reall,
                    "vap_2020_est": 1000.0,
                    "hvap_share_2020": 0.20,
                    "bvap_share_2020": 0.10,
                    "wvap_share_2020": 0.60,
                    "avap_share_2020": 0.10,
                    "racial_entropy_2020": 1.1,
                    "das_vap_se": 17.5,
                    "das_hisp_share_se": 0.01,
                    "das_black_share_se": 0.01,
                    "das_white_share_se": 0.01,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                    "race_alone_or_in_comb_json": None,
                    "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                }
            )
        rows.append(
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06001",
                "county_fips_2022": "06001",
                "precinct_raw": "P2",
                "precinct_id_canonical": "2024:CA:06001:P2",
                "sub_precinct_token": None,
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "canonicalizer_rule": "ca_srprec_preserve",
                "gis_match_status": "exact_gis",
                "gis_source_vintage": "ca_swdb_2024",
                "gis_precinct_key": "P2",
                "votes_geographic_only": 500.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 625.0,
                "vap_2020_est": 1000.0,
                "hvap_share_2020": 0.50,
                "bvap_share_2020": 0.15,
                "wvap_share_2020": 0.25,
                "avap_share_2020": 0.10,
                "racial_entropy_2020": 1.2,
                "das_vap_se": 17.5,
                "das_hisp_share_se": 0.01,
                "das_black_share_se": 0.01,
                "das_white_share_se": 0.01,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
            }
        )
        rows.append(
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06001",
                "county_fips_2022": "06001",
                "precinct_raw": "ABSENTEE",
                "precinct_id_canonical": "2024:CA:06001:NONGEO:ABSENTEE",
                "sub_precinct_token": None,
                "is_geographic_precinct": False,
                "non_geo_bucket_reason": "absentee_mail",
                "canonicalizer_rule": "nongeo_absentee_mail",
                "gis_match_status": "non_geographic_quarantined",
                "gis_source_vintage": None,
                "gis_precinct_key": None,
                "votes_geographic_only": 0.0,
                "votes_non_geo_quarantined": 300.0,
                "votes_mode_reallocated": 0.0,
                "vap_2020_est": None,
                "hvap_share_2020": None,
                "bvap_share_2020": None,
                "wvap_share_2020": None,
                "avap_share_2020": None,
                "racial_entropy_2020": None,
                "das_vap_se": None,
                "das_hisp_share_se": None,
                "das_black_share_se": None,
                "das_white_share_se": None,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_NON_GEO_QUARANTINED,
            }
        )

        with tempfile.TemporaryDirectory(prefix="d3_test_ei_", dir="/private/tmp") as td:
            tdir = Path(td)
            xw_pq = tdir / "precinct_canonical_crosswalk" / "state=CA.parquet"
            write_precinct_canonical_crosswalk(
                pd.DataFrame(rows), xw_pq, source_urls=["https://example.org/ca"]
            )
            out_pq = tdir / "precinct_monotone_ei_diagnostics.parquet"
            ei_df = run_seine_monotone_ei_diagnostics(
                xw_pq.parent,
                include_dem_share=False,
                mc_replicates=40,
                seed=99,
                output_path=out_pq,
            )
            self.assertTrue(out_pq.is_file())
            loaded = load_precinct_monotone_ei_diagnostics(out_pq)
            self.assertEqual(len(loaded), len(ei_df))
            # Check VAP deduplication: total_vap_2020 must be 2000 (not 3000!)
            cnty_w = loaded[
                (loaded["geo_level"] == "county") & (loaded["race_group"] == "white_nh")
            ].iloc[0]
            self.assertAlmostEqual(float(cnty_w["total_vap_2020"]), 2000.0, places=2)
            self.assertEqual(int(cnty_w["n_precincts_evaluated"]), 2)
            self.assertAlmostEqual(float(cnty_w["votes_geographic_only_total"]), 1200.0, places=2)
            self.assertAlmostEqual(float(cnty_w["votes_mode_reallocated_total"]), 1500.0, places=2)
            self.assertGreater(float(cnty_w["mode_reallocation_dd_shift_pp"]), 1.0)
            self.assertAlmostEqual(
                float(cnty_w["non_geo_quarantined_vote_share"]), 300.0 / 1500.0, places=4
            )

    def test_ct_planning_region_block_mapping_and_overlay(self) -> None:
        # Two synthetic CT Planning Regions (09120, 09170) and two legacy 2020 blocks (09001, 09009)
        reg_gdf = gpd.GeoDataFrame(
            {
                "county_fips_2022": ["09120", "09170"],
                "geometry": [
                    shapely.box(0.0, 0.0, 2000.0, 2000.0),
                    shapely.box(2000.0, 0.0, 4000.0, 2000.0),
                ],
            },
            crs=ALBERS_EQUAL_AREA_CRS,
        )
        blk_gdf = gpd.GeoDataFrame(
            {
                "block_geoid_2020": ["090010001001001", "090090002001001"],
                "county_fips_2020": ["09001", "09009"],
                "geometry": [
                    shapely.box(200.0, 200.0, 800.0, 800.0),
                    shapely.box(2200.0, 200.0, 2800.0, 800.0),
                ],
            },
            crs=ALBERS_EQUAL_AREA_CRS,
        )
        mapped = assign_ct_blocks_to_planning_regions(blk_gdf, reg_gdf)
        self.assertEqual(mapped["county_fips_2022"].tolist(), ["09120", "09170"])

        prec_gdf = gpd.GeoDataFrame(
            {
                "precinct_id_canonical": ["2024:CT:09120:TOWN_A", "2024:CT:09170:TOWN_B"],
                "county_fips_2022": ["09120", "09170"],
                "geometry": [
                    shapely.box(0.0, 0.0, 2000.0, 2000.0),
                    shapely.box(2000.0, 0.0, 4000.0, 2000.0),
                ],
            },
            crs=ALBERS_EQUAL_AREA_CRS,
        )
        pl94 = pd.DataFrame(
            [
                {
                    "block_geoid_2020": "090010001001001",
                    "block_vap_2020": 500,
                    "block_hvap_2020": 50,
                    "block_bvap_2020": 50,
                    "block_wvap_2020": 350,
                    "block_avap_2020": 50,
                    "block_hu_2020": 220,
                },
                {
                    "block_geoid_2020": "090090002001001",
                    "block_vap_2020": 600,
                    "block_hvap_2020": 60,
                    "block_bvap_2020": 60,
                    "block_wvap_2020": 420,
                    "block_avap_2020": 60,
                    "block_hu_2020": 260,
                },
            ]
        )
        wt_df, _ = overlay_precincts_to_blocks_2020(
            prec_gdf, mapped, pl94, election_year=2024, state_abbr="CT", use_nlcd_wcs=False
        )
        wt_df["county_fips_2020"] = None
        self.assertEqual(sorted(wt_df["county_fips_2022"].tolist()), ["09120", "09170"])
        self.assertTrue(wt_df["county_fips_2020"].isna().all())

    def test_runner_pre_gate_fail_closed_writes_zero_parquets(self) -> None:
        with tempfile.TemporaryDirectory(prefix="d3_test_gate_", dir="/private/tmp") as td:
            tdir = Path(td)
            out_dir = tdir / "out"
            fake_pre = {
                "state_abbr": "GA",
                "has_nyt_2024": True,
                "nyt_precinct_count": 2684,
                "geographic_unmatched_vote_share": 0.5818,
                "max_county_vote_drift_pct": 0.0971,
                "official_reference_source": "tonmcg",
                "pre_gate_passed": False,
                "fail_reasons": ["official_boundary_unmatched_share=58.180% > 2.0%"],
            }
            with mock.patch(
                "scripts.dreams.precinct_spine.build_state_spine.evaluate_state_pre_gate_from_local_returns",
                return_value=fake_pre,
            ):
                xw_p, wt_p, res = build_and_verify_state_precinct_spine(
                    "GA", corpora_root=tdir, output_dir=out_dir, min_free_gib=1.0
                )
            self.assertIsNone(xw_p)
            self.assertIsNone(wt_p)
            self.assertFalse(res.kill_gate_passed)
            self.assertEqual(res.status, "gated_needs_2024_official_gis")
            self.assertEqual(list(out_dir.rglob("*.parquet")), [])


if __name__ == "__main__":
    unittest.main()
