-- How each county divides among districts, counted from its precincts. A district is `is_complete`
-- when the precinct data covers every county it touches.
WITH parts AS (
  SELECT "Year", congress, cd_geoid, county_fips_2022 AS county, sum(adults) AS weight
  FROM precinct_districts
  WHERE county_fips_2022 <> ''
  GROUP BY "Year", congress, cd_geoid, county_fips_2022
), missed AS (
  SELECT DISTINCT y."Year", c.congress, c.cd_geoid
  FROM county_districts c
  JOIN (SELECT DISTINCT "Year", congress FROM parts) y ON y.congress = c.congress
  LEFT JOIN parts p ON p."Year" = y."Year" AND p.congress = c.congress AND p.cd_geoid = c.cd_geoid AND p.county = c.county
  WHERE p.county IS NULL
)
SELECT p.*, p.weight / sum(p.weight) OVER (PARTITION BY p."Year", p.congress, p.county) AS share,
       count(*) OVER (PARTITION BY p."Year", p.congress, p.county) > 1 AS is_split,
       m.cd_geoid IS NULL AND k.congress IS NOT NULL AS is_complete
FROM parts p
LEFT JOIN missed m ON m."Year" = p."Year" AND m.congress = p.congress AND m.cd_geoid = p.cd_geoid
LEFT JOIN (SELECT DISTINCT congress FROM county_districts WHERE unit_kind = 'county') k ON k.congress = p.congress
