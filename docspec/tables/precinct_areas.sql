-- Voting-age people in each part of a precinct that lies in one district of the 120th Congress,
-- from 2020 blocks.
SELECT w."Year", w."State_Abbr", coalesce(w.county_fips_2022, '') AS county_fips_2022, coalesce(w.precinct, '') AS precinct,
       district_code(d.cd120_geoid) AS cd_geoid,
       sum(w.block_vap_2020 * w.block_to_precinct_weight) AS adults,
       bool_or(w.das_small_area_risk_flag AND w.block_vap_2020 * w.block_to_precinct_weight > 0) IS TRUE AS is_small,
       min(w.race_taxonomy_vintage) AS race_vintage
-- The left side of a join has to fit in memory, so the short lists come first.
FROM (SELECT CAST(block_geoid_2020 AS BIGINT) AS block, cd120_geoid FROM census_block_districts_2027) d
RIGHT JOIN (
  SELECT b.* FROM precinct_quality q JOIN precinct_blocks b ON b."State_Abbr" = q."State_Abbr" WHERE q.status = 'PASS'
) w ON d.block = CAST(w.block_geoid_2020 AS BIGINT)
GROUP BY w."Year", w."State_Abbr", w.county_fips_2022, w.precinct, d.cd120_geoid
