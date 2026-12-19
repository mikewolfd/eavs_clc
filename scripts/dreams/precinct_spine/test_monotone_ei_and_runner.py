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
    _compute_cd_coverage_diagnostic,
    _extract_county_fips_from_geoid,
    _select_official_county_reference,
    assign_ct_blocks_to_planning_regions,
    build_and_verify_state_precinct_spine,
)
from scripts.dreams.precinct_spine.monotone_ei import (
    assert_cross_contest_ei_ordering,
    compute_exact_duncan_davis_bounds,
    compute_interior_point_estimate,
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

    def test_monotone_ei_tightens_directional_bounds_and_contains_truth(self) -> None:
        # Synthetic monotone county: true group rate increases smoothly with group share X
        rng = np.random.default_rng(42)
        p = 60
        x = np.linspace(0.05, 0.95, p)
        vap = np.full(p, 1000.0)
        beta_g_true = 0.45 + 0.35 * x  # non-decreasing from 0.4675 to 0.7825
        beta_ng_true = 0.35 + 0.15 * x
        votes = vap * (x * beta_g_true + (1.0 - x) * beta_ng_true)
        votes = np.clip(votes + rng.normal(0.0, 2.0, size=p), 0.0, vap)
        true_agg_rate = float(np.sum(vap * x * beta_g_true) / np.sum(vap * x))

        res = solve_monotone_ei_bounds(votes, vap, x)
        self.assertIn(
            res.monotone_direction,
            {"non_decreasing", "monotone_union_both_directions"},
        )
        self.assertIsNotNone(res.mei_nondec_lower)
        self.assertIsNotNone(res.mei_nondec_upper)
        assert res.mei_nondec_lower is not None and res.mei_nondec_upper is not None
        nondec_reduction_pp = (
            (res.dd_upper - res.dd_lower) - (res.mei_nondec_upper - res.mei_nondec_lower)
        ) * 100.0
        self.assertGreater(nondec_reduction_pp, 5.0)
        self.assertLessEqual(res.dd_lower, res.mei_lower + 1e-6)
        self.assertLessEqual(res.mei_lower, res.mei_upper + 1e-6)
        self.assertLessEqual(res.mei_upper, res.dd_upper + 1e-6)
        self.assertLessEqual(res.mei_nondec_lower, true_agg_rate + 1e-6)
        self.assertGreaterEqual(res.mei_nondec_upper, true_agg_rate - 1e-6)
        self.assertLessEqual(res.mei_lower, true_agg_rate + 1e-6)
        self.assertGreaterEqual(res.mei_upper, true_agg_rate - 1e-6)
        if res.mei_point_est is not None:
            self.assertAlmostEqual(
                res.mei_point_est, 0.5 * (res.mei_lower + res.mei_upper), places=6
            )

    def test_monotone_ei_monte_carlo_coverage_goodman_mobilization_and_racial_threat(self) -> None:
        # BLOCKER-1 regression: prove >= 95% finite-sample coverage across 200 trials on:
        #   (a) constant Goodman (sigma=0.02 and sigma=0.05),
        #   (b) Black mobilization with opposite-sign complement rate,
        #   (c) V.O. Key racial threat (both groups).
        scenarios = [
            ("goodman_s02", 0.02, lambda x: np.full_like(x, 0.70), lambda x: np.full_like(x, 0.45)),
            ("goodman_s05", 0.05, lambda x: np.full_like(x, 0.70), lambda x: np.full_like(x, 0.45)),
            (
                "black_mobilization_opposite_sign",
                0.02,
                lambda x: 0.45 + 0.25 * x,
                lambda x: 0.72 - 0.05 * x,
            ),
            (
                "vo_key_threat_black",
                0.02,
                lambda x: np.full_like(x, 0.85),
                lambda x: 0.48 - 0.30 * x,
            ),
            (
                "vo_key_threat_white",
                0.02,
                lambda x: 0.48 - 0.30 * x,
                lambda x: np.full_like(x, 0.85),
            ),
        ]
        n_trials = 200
        for name, sigma, fg, fng in scenarios:
            rng = np.random.default_rng(202604 + hash(name) % 10000)
            covered_union = 0
            for _ in range(n_trials):
                p = 40
                x = rng.uniform(0.05, 0.90, size=p)
                vap = rng.uniform(500.0, 2500.0, size=p)
                bg = np.clip(fg(x) + rng.normal(0.0, sigma, size=p), 0.0, 1.0)
                bng = np.clip(fng(x) + rng.normal(0.0, sigma, size=p), 0.0, 1.0)
                votes = np.clip(vap * (x * bg + (1.0 - x) * bng), 0.0, vap)
                truth = float(np.sum(vap * x * bg) / np.sum(vap * x))
                res = solve_monotone_ei_bounds(votes, vap, x)
                if (res.mei_lower - 1e-6) <= truth <= (res.mei_upper + 1e-6):
                    covered_union += 1
            coverage = covered_union / n_trials
            self.assertGreaterEqual(
                coverage,
                0.95,
                msg=(
                    f"Scenario {name} union coverage {coverage:.3f} < 0.95 "
                    f"({covered_union}/{n_trials})"
                ),
            )

    def test_cross_contest_ordering_theorem_and_fail_closed_guard(self) -> None:
        # Physical subset invariant: votes_dem <= votes_total implies dem MIV bounds <= turnout MIV
        rng = np.random.default_rng(77)
        for _ in range(25):
            p = 36
            x = rng.uniform(0.05, 0.92, size=p)
            vap = rng.uniform(400.0, 2000.0, size=p)
            v_tot = np.clip(vap * (0.55 + 0.15 * x + rng.normal(0.0, 0.06, size=p)), 0.0, vap)
            v_dem = np.clip(v_tot * rng.uniform(0.25, 0.85, size=p), 0.0, v_tot)
            r_trn = solve_monotone_ei_bounds(v_tot, vap, x)
            r_dem = solve_monotone_ei_bounds(v_dem, vap, x)
            self.assertLessEqual(r_dem.dd_lower, r_trn.dd_lower + 1e-6)
            self.assertLessEqual(r_dem.dd_upper, r_trn.dd_upper + 1e-6)
            self.assertLessEqual(r_dem.mei_lower, r_trn.mei_upper + 1e-6)
            if r_dem.mei_nondec_lower is not None and r_trn.mei_nondec_upper is not None:
                self.assertLessEqual(r_dem.mei_nondec_lower, r_trn.mei_nondec_upper + 1e-6)

        # Fail-closed guard raises ValueError if a fabricated table violates dem <= turnout
        bad_df = pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "geo_level": "county",
                    "geo_id": "08023",
                    "race_group": "hisp",
                    "contest_basis": "presidential_turnout_vap",
                    "dd_lower": 0.40,
                    "dd_upper": 0.80,
                    "mei_lower": 0.50,
                    "mei_upper": 0.60,
                    "mei_point_est": 0.55,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "geo_level": "county",
                    "geo_id": "08023",
                    "race_group": "hisp",
                    "contest_basis": "presidential_dem_share_vap",
                    "dd_lower": 0.20,
                    "dd_upper": 0.70,
                    "mei_lower": 0.65,
                    "mei_upper": 0.68,
                    "mei_point_est": 0.665,
                },
            ]
        )
        with self.assertRaises(AssertionError):
            assert_cross_contest_ei_ordering(bad_df)

    def test_interior_point_estimate_suppression_rules(self) -> None:
        # MAJOR-4: midpoint only when width <= 0.20, non_geo <= 0.20, unm <= 0.05, clipped <= 0.05
        pt_ok = compute_interior_point_estimate(
            0.55,
            0.70,
            non_geo_quarantined_vote_share=0.05,
            unmatched_geo_vote_share=0.01,
            votes_clipped_exceeding_vap_share=0.01,
        )
        self.assertAlmostEqual(pt_ok or 0.0, 0.625, places=6)
        # Wake County NC high non-geo quarantine (78.6%) -> NULL
        self.assertIsNone(
            compute_interior_point_estimate(
                0.55,
                0.65,
                non_geo_quarantined_vote_share=0.786,
                unmatched_geo_vote_share=0.0,
                votes_clipped_exceeding_vap_share=0.0,
            )
        )
        # WA 53047 / MO 29031 high votes > vap clipping (10.5%) -> NULL
        self.assertIsNone(
            compute_interior_point_estimate(
                0.55,
                0.65,
                non_geo_quarantined_vote_share=0.0,
                unmatched_geo_vote_share=0.0,
                votes_clipped_exceeding_vap_share=0.105,
            )
        )
        # Wide interval (> 20 pp) -> NULL
        self.assertIsNone(
            compute_interior_point_estimate(
                0.40,
                0.70,
                non_geo_quarantined_vote_share=0.0,
                unmatched_geo_vote_share=0.0,
                votes_clipped_exceeding_vap_share=0.0,
            )
        )

    def test_partial_state_fl_withholds_state_level_ei_rollup(self) -> None:
        # MAJOR-1: FL 2-county partition (< 80% statewide CVAP) must emit 0 geo_level='state' rows
        rows = []
        for idx, (cfips, w_sh, b_sh, h_sh, a_sh) in enumerate(
            [
                ("12086", 0.20, 0.18, 0.58, 0.02),
                ("12086", 0.25, 0.15, 0.55, 0.03),
                ("12011", 0.38, 0.28, 0.28, 0.04),
                ("12011", 0.42, 0.25, 0.26, 0.04),
            ]
        ):
            rows.append(
                {
                    "election_year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2020": cfips,
                    "county_fips_2022": cfips,
                    "precinct_raw": f"P{idx}",
                    "precinct_id_canonical": f"2024:FL:{cfips}:P{idx}",
                    "sub_precinct_token": None,
                    "is_geographic_precinct": True,
                    "non_geo_bucket_reason": None,
                    "canonicalizer_rule": "fl_normalize",
                    "gis_match_status": "exact_gis",
                    "gis_source_vintage": "fl_official_2024",
                    "gis_precinct_key": f"P{idx}",
                    "votes_geographic_only": 650.0,
                    "votes_non_geo_quarantined": 0.0,
                    "votes_mode_reallocated": 650.0,
                    "vap_2020_est": 1000.0,
                    "hvap_share_2020": h_sh,
                    "bvap_share_2020": b_sh,
                    "wvap_share_2020": w_sh,
                    "avap_share_2020": a_sh,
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
        with tempfile.TemporaryDirectory(prefix="d3_test_fl_part_", dir="/private/tmp") as td:
            tdir = Path(td)
            xw_pq = tdir / "precinct_canonical_crosswalk" / "state=FL.parquet"
            write_precinct_canonical_crosswalk(
                pd.DataFrame(rows), xw_pq, source_urls=["https://example.org/fl"]
            )
            # Synthetic CVAP table where 12086 + 12011 represent only 20% of FL statewide CVAP
            cvap_pq = tdir / "cvap_2020_2024_county.parquet"
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "12086",
                        "State_Abbr": "FL",
                        "lnnumber": 1,
                        "cvap_est": 100.0,
                    },
                    {
                        "county_fips_2022": "12011",
                        "State_Abbr": "FL",
                        "lnnumber": 1,
                        "cvap_est": 100.0,
                    },
                    {
                        "county_fips_2022": "12057",
                        "State_Abbr": "FL",
                        "lnnumber": 1,
                        "cvap_est": 800.0,
                    },
                ]
            ).to_parquet(cvap_pq, index=False)

            out_pq = tdir / "precinct_monotone_ei_diagnostics.parquet"
            ei_df = run_seine_monotone_ei_diagnostics(
                xw_pq.parent,
                include_dem_share=False,
                cvap_parquet=cvap_pq,
                mc_replicates=20,
                seed=7,
                output_path=out_pq,
            )
            self.assertEqual(int((ei_df["geo_level"] == "state").sum()), 0)
            self.assertEqual(sorted(ei_df["geo_id"].unique().tolist()), ["12011", "12086"])
            self.assertTrue(ei_df["is_partial_state_scope"].all())
            self.assertAlmostEqual(
                float(ei_df["state_county_coverage_share"].iloc[0]), 1.0, places=4
            )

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

    def test_official_reference_strictly_prefers_complete_certified_medsl_over_tonmcg(self) -> None:
        # BLOCKER-2: NH/RI style case where MEDSL precinct is complete vs certified state summary
        # (<= 0.30%) so tonmcg (0.0% drift) MUST NOT rescue a > 0.50% county drift against MEDSL.
        obs = {"44001": 28117.0, "44003": 100000.0}
        medsl = {"44001": 28335.0, "44003": 100000.0}
        tonmcg = {"44001": 28117.0, "44003": 100000.0}
        msum = 128335.0
        ev = _select_official_county_reference(obs, medsl, tonmcg, msum)
        self.assertEqual(ev["benchmark_source"], "medsl_2024_official_precinct_certified")
        self.assertGreater(ev["max_county_vote_drift_pct"], 0.75)

        # When MEDSL precinct is internally incomplete (> 0.30% vs certified summary) AND obs/tonmcg
        # independently match certified summary <= 0.50%, explicit fallback is flagged clearly.
        medsl_broken = {"22001": 50000.0}
        obs_la = {"22001": 100000.0}
        ton_la = {"22001": 100000.0}
        ev_fb = _select_official_county_reference(obs_la, medsl_broken, ton_la, 100000.0)
        self.assertEqual(ev_fb["benchmark_source"], "tonmcg_fallback_medsl_summary_verified")
        self.assertAlmostEqual(ev_fb["max_county_vote_drift_pct"], 0.0, places=6)

    def test_cd_coverage_filters_zz_water_slivers_and_zero_land(self) -> None:
        # MAJOR-2: CT 09ZZ water sliver must be excluded so CT reports exactly 5 districts
        with tempfile.TemporaryDirectory(prefix="d3_test_cd_zz_", dir="/private/tmp") as td:
            corp = Path(td)
            cd_dir = corp / "w5_expansion/5e_precinct_gis/fed_census_tiger_geocoder"
            cd_dir.mkdir(parents=True, exist_ok=True)
            cd_rows = [
                {
                    "GEOID": f"090{i}",
                    "AREALAND": 1000000,
                    "geom_wkt": shapely.box(-73.5 + i * 0.2, 41.2, -73.3 + i * 0.2, 42.0).wkt,
                }
                for i in range(1, 6)
            ] + [
                {
                    "GEOID": "09ZZ",
                    "AREALAND": 0,
                    "geom_wkt": shapely.box(-73.7, 41.0, -71.8, 41.2).wkt,
                }
            ]
            pd.DataFrame(cd_rows).to_parquet(
                cd_dir / "tigerweb_cd119_boundaries.parquet", index=False
            )
            pd.DataFrame(cd_rows).to_parquet(
                cd_dir / "tigerweb_cd120_boundaries.parquet", index=False
            )
            prec_gdf = gpd.GeoDataFrame(
                {"precinct_id_canonical": ["2024:CT:09110:T1"]},
                geometry=[shapely.box(-73.28, 41.3, -73.20, 41.4)],
                crs="EPSG:4326",
            )
            diag = _compute_cd_coverage_diagnostic(prec_gdf, "CT", corp)
            self.assertEqual(diag["cd119_districts"], 5)
            self.assertEqual(diag["cd120_districts"], 5)
            self.assertFalse(diag["cd120_changed_from_cd119"])

    def test_extract_county_fips_returns_none_instead_of_00000(self) -> None:
        # MINOR-4: fail-closed None instead of silent "00000" poison
        self.assertEqual(_extract_county_fips_from_geoid("09110-110-Andover"), "09110")
        self.assertIsNone(_extract_county_fips_from_geoid("BAD-GEOID-WITHOUT-FIPS"))
        self.assertIsNone(_extract_county_fips_from_geoid("00000-ZERO"))
        self.assertIsNone(_extract_county_fips_from_geoid("", fallback_fips="00000"))


if __name__ == "__main__":
    unittest.main()
