-- Precinct counts and votes by district: summed from precincts where the precinct data covers the
-- whole district, and otherwise from its counties. County sums hold only for districts made of
-- whole counties, all of them covered (`is_covered`).
WITH results AS (
  SELECT *, CASE WHEN is_geographic_precinct IS NOT FALSE THEN coalesce(votes_geographic_only, 0.0) ELSE 0.0 END AS votes,
         coalesce(votes_non_geo_quarantined, 0.0) AS other_votes
  FROM precinct_crosswalk_2024 r
  JOIN (SELECT "State_Abbr" AS passed FROM precinct_quality WHERE status = 'PASS') q ON q.passed = r."State_Abbr"
), precinct_votes AS (
  SELECT "Year", precinct, sum(votes) AS votes, sum(other_votes) AS other_votes FROM results WHERE precinct IS NOT NULL GROUP BY "Year", precinct
), parts AS (
  SELECT d."Year", d.congress, d.cd_geoid, d.precinct, sum(d.adults) AS adults, bool_or(d.is_small) AS is_small, min(d.race_vintage) AS race_vintage
  FROM precinct_districts d
  JOIN (SELECT DISTINCT "Year", congress, cd_geoid FROM precinct_county_districts WHERE is_complete) c
    ON c."Year" = d."Year" AND c.congress = d.congress AND c.cd_geoid = d.cd_geoid
  GROUP BY d."Year", d.congress, d.cd_geoid, d.precinct
), shared AS (
  SELECT p.*, p.adults / t.adults AS share
  FROM parts p
  JOIN (SELECT "Year", congress, precinct, sum(adults) AS adults FROM precinct_districts GROUP BY "Year", congress, precinct) t
    ON t."Year" = p."Year" AND t.congress = p.congress AND t.precinct = p.precinct
), direct AS (
  SELECT s."Year", s.congress, s.cd_geoid, true AS is_covered, 'block_to_cd_direct' AS join_level, 'precinct_block_vap_nlcd_2020' AS weight_basis,
         CAST(count(nullif(s.precinct, '')) AS DOUBLE) AS precincts, sum(s.share * v.votes) AS votes, sum(s.share * v.other_votes) AS other_votes, sum(s.adults) AS adults,
         CAST(count(CASE WHEN s.is_small AND s.precinct <> '' THEN 1 END) AS DOUBLE) AS small_precincts, min(s.race_vintage) AS race_vintage
  FROM shared s
  LEFT JOIN precinct_votes v ON v."Year" = s."Year" AND v.precinct = s.precinct
  GROUP BY s."Year", s.congress, s.cd_geoid
), county_votes AS (
  SELECT "Year", county_fips_2022 AS county, sum(votes) AS votes, sum(other_votes) AS other_votes, CAST(count(DISTINCT precinct) AS DOUBLE) AS precincts,
         CAST(count(DISTINCT CASE WHEN das_small_area_risk_flag THEN precinct END) AS DOUBLE) AS small_precincts, min(race_taxonomy_vintage) AS race_vintage
  FROM results WHERE county_fips_2022 IS NOT NULL GROUP BY "Year", county_fips_2022
), county_adults AS (
  SELECT "Year", county_fips_2022 AS county, sum(adults) AS adults, min(race_vintage) AS race_vintage
  FROM precinct_areas WHERE county_fips_2022 <> '' GROUP BY "Year", county_fips_2022
), counties AS (
  SELECT coalesce(v."Year", a."Year") AS "Year", coalesce(v.county, a.county) AS county, v.votes, v.other_votes, v.precincts, v.small_precincts, a.adults,
         coalesce(v.race_vintage, a.race_vintage) AS race_vintage
  FROM county_votes v
  FULL JOIN county_adults a ON a."Year" = v."Year" AND a.county = v.county
), summed AS (
  SELECT c."Year", d.congress, d.cd_geoid, count(*) = min(t.counties) AS is_covered, 'county_exact_cd_only' AS join_level, min(d.weight_basis) AS weight_basis,
         sum(c.precincts) AS precincts, sum(c.votes) AS votes, sum(c.other_votes) AS other_votes, sum(c.adults) AS adults,
         sum(c.small_precincts) AS small_precincts, min(c.race_vintage) AS race_vintage
  FROM county_districts d
  JOIN counties c ON c.county = d.county
  JOIN (SELECT congress, cd_geoid, count(*) AS counties FROM county_districts GROUP BY congress, cd_geoid) t
    ON t.congress = d.congress AND t.cd_geoid = d.cd_geoid
  WHERE d.unit_kind = 'county'
  GROUP BY c."Year", d.congress, d.cd_geoid
)
SELECT * FROM direct
UNION ALL
SELECT s.* FROM summed s
LEFT ANTI JOIN direct d ON d."Year" = s."Year" AND d.congress = s.congress AND d.cd_geoid = s.cd_geoid
