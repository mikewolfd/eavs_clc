-- How each county divides among congressional districts, from the best list for each Congress:
-- voting-age people, then all people, then land area.
WITH lists AS (
  SELECT 1 AS list, 'block_vap_2020' AS weight_basis, 'county' AS unit_kind, congress, "State_Abbr", county_fips_2022 AS county, county_name, district, cd_code, share, weight, is_split_county, is_zero_pop_sliver
  FROM county_to_cd_vap_weights WHERE congress IN (118, 119)
  UNION ALL SELECT 2, 'pop_2020_geocorr', 'county', congress, "State_Abbr", county_fips_2022, county_name, district, cd_code, share, weight, is_split_county, is_zero_pop_sliver
  FROM mcdc_geocorr2022_county_to_cd WHERE congress IN (118, 119, 120)
  UNION ALL SELECT 3, 'arealand_2020_fallback', 'county', 119, "State_Abbr", county_fips_2022, county_name, district, cd_code, share, weight, is_split_county, false
  FROM rel2020_cd119_county_2022
  UNION ALL SELECT 4, 'arealand_2020_fallback', 'county_2020', 119, "State_Abbr", county_fips_2020, county_name, district, cd_code, share, weight, is_split_county, false
  FROM rel2020_cd119_county_2020
  UNION ALL SELECT 5, 'arealand_2020_fallback', 'county_2020', 118, "State_Abbr", county_fips_2020, county_name, district, cd_code, share, weight, is_split_county, false
  FROM rel2020_cd118_county_2020
), best AS (
  SELECT *, list = min(list) OVER (PARTITION BY congress) AS is_best, district_code(district) AS cd_geoid FROM lists
), parts AS (
  SELECT *, sum(share) OVER (PARTITION BY congress, county) AS county_share, sum(weight) OVER (PARTITION BY congress, county) AS county_weight,
         count(*) OVER (PARTITION BY congress, county) = count(CASE WHEN weight > 0 THEN 1 END) OVER (PARTITION BY congress, county) AS has_weights,
         max(weight) OVER (PARTITION BY congress) > 0 AS list_has_weights
  FROM best
  WHERE is_best AND cd_geoid IS NOT NULL AND upper(coalesce(cd_code, '')) <> 'ZZ' AND NOT is_zero_pop_sliver AND share > 0
), shares AS (
  -- The population list rounds its shares, so they are worked out again to add up to exactly one.
  SELECT congress, cd_geoid, coalesce("State_Abbr", s_abbr) AS "State_Abbr", unit_kind, county, county_name, weight_basis, is_split_county,
         least(CASE WHEN weight_basis <> 'pop_2020_geocorr' OR abs(county_share - 1) > 0.001 OR county_share = 1 THEN share
                    WHEN has_weights THEN weight / county_weight ELSE share / county_share END, 1.0) AS share,
         CASE WHEN list_has_weights THEN greatest(coalesce(weight, 0.0), 0.0) END AS weight
  FROM parts
  LEFT JOIN (SELECT state_fips, "State_Abbr" AS s_abbr FROM dim_state) s ON s.state_fips = left(cd_geoid, 2)
)
SELECT congress, cd_geoid, "State_Abbr", unit_kind, county, county_name, weight_basis, share, coalesce(weight, share) AS weight,
       coalesce(is_split_county, count(*) OVER (PARTITION BY congress, county) > 1) OR share < 1 - 1e-9 AS is_split,
       min(cd_geoid) OVER (PARTITION BY congress, "State_Abbr") = max(cd_geoid) OVER (PARTITION BY congress, "State_Abbr") AS is_whole_state
FROM shares
