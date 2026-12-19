"""Fast offline unit tests for GIS/raster block overlay invariants (B2, M2, m3).

Run inside the isolated GIS environment (never imported by the 8-dep root wheel):
    cd scripts/dreams
    PYTHONPATH=../.. .venv/bin/python -m unittest scripts.dreams.precinct_spine.test_blocks_nlcd
"""

from __future__ import annotations

import unittest

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
import shapely

from scripts.dreams.precinct_spine.blocks import (
    ALBERS_EQUAL_AREA_CRS,
    aggregate_precinct_demographics_from_weights,
    overlay_precincts_to_blocks_2020,
    score_nlcd_raster_window,
)
from scripts.dreams.precinct_spine.das_uncertainty import attach_das_uncertainty_columns


class TestBlocksNlcdAndOverlay(unittest.TestCase):
    def test_b2_nlcd_uniform_area_units_across_small_and_large_pieces(self) -> None:
        """B2: Split block with one piece <=4 pixels and sibling >4 pixels stays area-consistent."""
        pixel_size = 30.0
        pixel_area_m2 = pixel_size * pixel_size  # 900.0 m^2
        # Raster grid origin (0, 180) with 30m x 30m pixels covering x in [0, 180], y in [0, 180]
        full_transform = rasterio.Affine(pixel_size, 0.0, 0.0, 0.0, -pixel_size, 180.0)
        uniform_weight = 0.75

        # Piece A: tiny 15m x 15m (225 m^2) sliver inside a 1x1 window (sub_w.size == 1 <= 4)
        piece_a = shapely.box(5.0, 155.0, 20.0, 170.0)
        sub_w_a = np.full((1, 1), uniform_weight, dtype=np.float64)
        score_a = score_nlcd_raster_window(piece_a, sub_w_a, full_transform, pixel_area_m2)

        # Piece B: large 90m x 90m (8,100 m^2) sibling aligned to 3x3 pixels inside a 4x4 window
        # (sub_w.size == 16 > 4, exercising the geometry_mask branch).
        # Shrink inward by 0.1m so all_touched=True selects strictly the 3x3 = 9 interior pixels.
        piece_b = shapely.box(30.1, 60.1, 119.9, 149.9)
        sub_w_b = np.full((4, 4), uniform_weight, dtype=np.float64)
        sub_transform_b = full_transform @ rasterio.Affine.translation(1, 1)
        score_b = score_nlcd_raster_window(piece_b, sub_w_b, sub_transform_b, pixel_area_m2)

        self.assertAlmostEqual(score_a, uniform_weight * 225.0, places=4)
        self.assertAlmostEqual(score_b, uniform_weight * 9.0 * pixel_area_m2, places=4)

        w_a = score_a / (score_a + score_b)
        true_area_share_a = piece_a.area / (piece_a.area + piece_b.area)
        # Before B2 fix, score_b lacked * pixel_area_m2 (~900x smaller), causing w_a > 0.96!
        self.assertLess(abs(w_a - true_area_share_a), 0.005)
        self.assertLess(w_a, 0.05)

    def test_b2_nlcd_heterogeneous_water_vs_residential(self) -> None:
        """Residential pixels (1.0) capture 100% weight when sibling half is open water (0.0)."""
        pixel_area_m2 = 900.0
        transform = rasterio.Affine(30.0, 0.0, 0.0, 0.0, -30.0, 180.0)
        geom = shapely.box(0.1, 90.1, 89.9, 179.9)  # 3x3 pixels

        res_grid = np.ones((4, 4), dtype=np.float64)
        water_grid = np.zeros((4, 4), dtype=np.float64)
        s_res = score_nlcd_raster_window(geom, res_grid, transform, pixel_area_m2)
        s_water = score_nlcd_raster_window(geom, water_grid, transform, pixel_area_m2)
        self.assertGreater(s_res, 8000.0)
        self.assertEqual(s_water, 0.0)

    def test_m3_touches_neighbor_and_m2_cross_table_das_parity(self) -> None:
        """m3: Touching-only block skips exact_containment; M2: DAS risk & weight_basis sync."""
        # Two adjacent 2km x 2km precincts in EPSG:5070
        p1_poly = shapely.box(0.0, 0.0, 2000.0, 2000.0)
        p2_poly = shapely.box(2000.0, 0.0, 4000.0, 2000.0)
        prec_gdf = gpd.GeoDataFrame(
            {
                "precinct_id_canonical": ["2024:NC:37183:P1", "2024:NC:37183:P2"],
                "county_fips_2022": ["37183", "37183"],
                "geometry": [p1_poly, p2_poly],
            },
            crs=ALBERS_EQUAL_AREA_CRS,
        )

        # Block 1: inside P1 and shares right edge with P2 (touches P2 -> exact_containment in P1)
        b1_poly = shapely.box(1500.0, 500.0, 2000.0, 1500.0)
        # Block 2: OUTSIDE both precincts (x in [-2000, 0]) merely touching P1's left edge
        # (centroid is 1000m outside P1 > 500m fallback radius, so it must stay unassigned)
        b2_poly = shapely.box(-2000.0, 500.0, 0.0, 1500.0)
        # Block 3: straddles P1 and P2 evenly (50/50 areal_subsplit since use_nlcd_wcs=False)
        b3_poly = shapely.box(1900.0, 100.0, 2100.0, 300.0)

        blk_gdf = gpd.GeoDataFrame(
            {
                "block_geoid_2020": ["371830001001001", "371830001001002", "371830001001003"],
                "county_fips_2020": ["37183", "37183", "37183"],
                "geometry": [b1_poly, b2_poly, b3_poly],
            },
            crs=ALBERS_EQUAL_AREA_CRS,
        )
        # Give P1 VAP ~360 (between 250 and 500) with high racial entropy >= 1.0 so DAS risk=True
        pl94_df = pd.DataFrame(
            [
                {
                    "block_geoid_2020": "371830001001001",
                    "block_vap_2020": 300,
                    "block_hvap_2020": 90,
                    "block_bvap_2020": 90,
                    "block_wvap_2020": 90,
                    "block_avap_2020": 30,
                    "block_hu_2020": 140,
                },
                {
                    "block_geoid_2020": "371830001001002",
                    "block_vap_2020": 100,
                    "block_hvap_2020": 20,
                    "block_bvap_2020": 20,
                    "block_wvap_2020": 50,
                    "block_avap_2020": 10,
                    "block_hu_2020": 45,
                },
                {
                    "block_geoid_2020": "371830001001003",
                    "block_vap_2020": 120,
                    "block_hvap_2020": 36,
                    "block_bvap_2020": 36,
                    "block_wvap_2020": 36,
                    "block_avap_2020": 12,
                    "block_hu_2020": 60,
                },
            ]
        )

        wt_df, diag = overlay_precincts_to_blocks_2020(
            prec_gdf,
            blk_gdf,
            pl94_df,
            election_year=2024,
            state_abbr="NC",
            use_nlcd_wcs=False,
        )

        # m3: Block 2 merely touched P1 and must NOT be assigned exact_containment
        self.assertNotIn("371830001001002", set(wt_df["block_geoid_2020"].tolist()))
        self.assertEqual(diag.unassigned_positive_vap_blocks, 1)

        # Block 1 assigned solely to P1 with weight 1.0 (exact_containment)
        b1_rows = wt_df[wt_df["block_geoid_2020"] == "371830001001001"]
        self.assertEqual(len(b1_rows), 1)
        self.assertEqual(b1_rows.iloc[0]["precinct_id_canonical"], "2024:NC:37183:P1")
        self.assertEqual(b1_rows.iloc[0]["allocation_method"], "exact_containment")
        self.assertAlmostEqual(float(b1_rows.iloc[0]["block_to_precinct_weight"]), 1.0)

        # Block 3 straddles P1/P2 evenly -> areal_subsplit + areal_subsplit weight_basis
        b3_rows = wt_df[wt_df["block_geoid_2020"] == "371830001001003"]
        self.assertEqual(len(b3_rows), 2)
        self.assertTrue((b3_rows["allocation_method"] == "areal_subsplit").all())
        self.assertTrue((b3_rows["weight_basis"] == "block_vap_2020_areal_subsplit").all())

        # M2: P1 has VAP = 360 (between 250 and 500) and high entropy -> both tables flag True!
        agg = aggregate_precinct_demographics_from_weights(wt_df)
        agg["is_geographic_precinct"] = True
        agg = attach_das_uncertainty_columns(agg)
        self.assertTrue((agg["weight_basis"] == "block_vap_2020_areal_subsplit").all())

        p1_wt_flag = bool(
            wt_df.loc[
                wt_df["precinct_id_canonical"] == "2024:NC:37183:P1", "das_small_area_risk_flag"
            ].iloc[0]
        )
        p1_xw_flag = bool(
            agg.loc[
                agg["precinct_id_canonical"] == "2024:NC:37183:P1", "das_small_area_risk_flag"
            ].iloc[0]
        )
        self.assertTrue(p1_wt_flag)
        self.assertEqual(p1_wt_flag, p1_xw_flag)


if __name__ == "__main__":
    unittest.main()
