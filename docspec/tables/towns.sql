-- The election office for each town or city as written in `town_reports`. A code decides it. If
-- there is none, the name does: first with the same kind of place, then with the same county.
-- A name that fits two offices equally well gets neither, and a bare name such as RIVER FALLS
-- could be the city there that spans counties.
WITH asked AS (
  SELECT DISTINCT "Year", "State_Abbr", county_fips_2022, code, town, kind, county FROM town_reports
), offices AS (
  SELECT "Year", "State_Abbr", canonical_geo_id, county_fips_2022, geo_resolution = 'multi_county' AS is_multi_county, town_code(canonical_geo_id) AS code,
         town_key("Jurisdiction_Name") AS town, town_kind("Jurisdiction_Name") AS kind,
         town_key(regexp_match("Jurisdiction_Name", ' - (.+) COUNTY$', 'i')[1]) AS county
  FROM town_offices
), candidates AS (
  SELECT a.*, o.canonical_geo_id, 0 AS distance
  FROM asked a
  JOIN offices o ON o."Year" = a."Year" AND o."State_Abbr" = a."State_Abbr" AND o.code = a.code
  UNION ALL
  SELECT "Year", "State_Abbr", county_fips_2022, code, town, kind, county, canonical_geo_id,
         1 + CASE WHEN is_same_kind THEN 0 WHEN same_kind IS NULL THEN 3 ELSE 6 END
           + CASE WHEN same_county THEN 0 WHEN same_county IS NULL THEN 1 ELSE 2 END
  FROM (
    SELECT a.*, o.canonical_geo_id, a.kind = o.kind AS same_kind, a.kind IS NOT DISTINCT FROM o.kind AS is_same_kind,
           (o.is_multi_county AND a.kind IS NULL) OR coalesce(a.county_fips_2022 = o.county_fips_2022, a.county = o.county) AS same_county,
           'TOWNSHIP' IN (a.kind, o.kind) AND a."State_Abbr" <> 'WI' AS is_township
    FROM asked a
    JOIN offices o ON o."Year" = a."Year" AND o."State_Abbr" = a."State_Abbr" AND o.town = a.town
  ) n
  -- A village can have been a town when the source was written. Outside Wisconsin, a township is another place.
  WHERE same_kind IS NOT FALSE OR (same_county IS NOT FALSE AND is_township IS NOT TRUE)
), nearest AS (
  SELECT *, min(distance) OVER (PARTITION BY "Year", "State_Abbr", county_fips_2022, code, town, kind, county) AS best
  FROM candidates
)
SELECT "Year", "State_Abbr", county_fips_2022, code, town, kind, county, min(canonical_geo_id) AS canonical_geo_id
FROM nearest
WHERE distance = best
GROUP BY "Year", "State_Abbr", county_fips_2022, code, town, kind, county
HAVING count(DISTINCT canonical_geo_id) = 1
