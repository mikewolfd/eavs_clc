-- Every survey row with its county in the 2020 and 2022 county versions.
SELECT t.*, b.canonical_geo_id, b.geo_resolution, b.regist_tot_jump_flag,
       CASE WHEN b.eavs_row_id IS NULL THEN t.county_fips ELSE b.county_fips_2022 END AS county_fips_2022,
       CASE WHEN b.eavs_row_id IS NULL THEN t.county_fips ELSE b.county_fips_2020 END AS county_fips_2020
FROM timeseries t
LEFT JOIN eavs_geo_bridge b ON b.eavs_row_id = t.eavs_row_id
