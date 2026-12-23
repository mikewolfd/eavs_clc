-- Wisconsin cities that cross a county line, and the share of their adults in each county. Two
-- cities with language help have known shares for when there is no precinct data.
WITH counted AS (
  SELECT right(t.canonical_geo_id, 5) AS town, a.county_fips_2022, sum(a.adults) AS adults
  FROM precinct_areas a
  JOIN precinct_towns t
    ON t."Year" = a."Year" AND t."State_Abbr" = a."State_Abbr" AND t.county_fips_2022 = a.county_fips_2022
   AND t.precinct = a.precinct AND t.precinct_raw = a.precinct_raw
  JOIN dim_vcu_jurisdiction d ON d.canonical_geo_id = t.canonical_geo_id AND d.is_multi_county_vcu
  WHERE a."State_Abbr" = 'WI' AND a.adults > 0 AND a.county_fips_2022 <> ''
  GROUP BY t.canonical_geo_id, a.county_fips_2022
), known AS (
  SELECT column1 AS town, column2 AS county_fips_2022, column3 AS share
  FROM (VALUES ('53000', '55079', 1.0), ('00100', '55019', 1215.0 / 1665.0), ('00100', '55073', 450.0 / 1665.0)) v
)
SELECT town, county_fips_2022, adults / sum(adults) OVER (PARTITION BY town) AS share FROM counted
UNION ALL
SELECT k.town, k.county_fips_2022, k.share FROM known k LEFT ANTI JOIN counted c ON c.town = k.town
