-- Precinct parts by congressional district for each Congress. New England and Wisconsin kept the
-- same districts from the 118th to the 120th Congress, so there one list can stand in for another.
WITH states AS (
  SELECT "Year", "State_Abbr", count(cd_118) > 0 AS has_118, count(cd_119) > 0 AS has_119, count(cd_120) > 0 AS has_120, count(cd) > 0 AS has_cd
  FROM precinct_areas
  GROUP BY "Year", "State_Abbr"
)
SELECT *
FROM (
  SELECT a."Year", a."State_Abbr", a.county_fips_2022, a.precinct, a.precinct_raw, a.adults, a.is_small, a.race_vintage, c.congress,
         CASE c.congress
           WHEN 118 THEN CASE WHEN s.has_118 THEN a.cd_118 WHEN s.has_cd THEN a.cd WHEN NOT a.has_same_districts THEN NULL
                              WHEN s.has_119 THEN a.cd_119 ELSE a.cd_120 END
           WHEN 119 THEN CASE WHEN s.has_119 THEN a.cd_119 WHEN s.has_118 THEN a.cd_118 WHEN s.has_cd THEN a.cd
                              WHEN a.has_same_districts THEN a.cd_120 END
           ELSE CASE WHEN s.has_120 THEN a.cd_120 WHEN a."Year" < 2026 THEN NULL WHEN s.has_119 THEN a.cd_119 ELSE a.cd END
         END AS cd_geoid
  FROM precinct_areas a
  JOIN states s ON s."Year" = a."Year" AND s."State_Abbr" = a."State_Abbr"
  CROSS JOIN (VALUES (118), (119), (120)) c (congress)
  WHERE a.adults > 0
) p
WHERE cd_geoid IS NOT NULL
