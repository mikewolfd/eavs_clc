-- Voting-age people in each part of a precinct that lies in one set of districts, from 2020 blocks.
WITH blocks AS (
  SELECT w.*, w."State_Abbr" IN ('CT', 'MA', 'ME', 'NH', 'RI', 'WI') AS has_same_districts,
         coalesce(w.block_vap20_allocated, w.block_vap_2020 * w.block_to_precinct_weight) AS adults,
         district_code(coalesce(w.cd_geoid_120, d.cd120_geoid)) AS cd_120
  FROM precinct_block_weights_2024 w
  JOIN precinct_quality q ON q."State_Abbr" = w."State_Abbr" AND q.status = 'PASS'
  LEFT JOIN (
    SELECT block_geoid_2020, min(cd120_geoid) AS cd120_geoid FROM census_block_districts_2027 GROUP BY block_geoid_2020
  ) d ON d.block_geoid_2020 = w.block_geoid_2020
)
SELECT "Year", "State_Abbr", coalesce(county_fips_2022, '') AS county_fips_2022, coalesce(precinct, '') AS precinct,
       coalesce(precinct_raw, '') AS precinct_raw, has_same_districts,
       district_code(cd_geoid_118) AS cd_118, district_code(cd_geoid_119) AS cd_119, cd_120, district_code(cd_geoid) AS cd,
       sum(adults) AS adults, bool_or(das_small_area_risk_flag AND adults > 0) IS TRUE AS is_small,
       min(race_taxonomy_vintage) AS race_vintage
FROM blocks
GROUP BY "Year", "State_Abbr", county_fips_2022, precinct, precinct_raw, has_same_districts, cd_geoid_118, cd_geoid_119, cd_120, cd_geoid
