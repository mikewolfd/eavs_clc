-- Voting-age people in each town by congressional district, from the precincts found in the town.
-- Maine's precincts have state codes in place of town codes. There, each town in a county with one
-- district shares the county's people equally, and Kennebec County's towns follow Maine law.
WITH matched AS (
  SELECT d.*, t.canonical_geo_id
  FROM precinct_districts d
  JOIN precinct_towns t
    ON t."Year" = d."Year" AND t."State_Abbr" = d."State_Abbr" AND t.county_fips_2022 = d.county_fips_2022
   AND t.precinct = d.precinct AND t.precinct_raw = d.precinct_raw
), maine AS (
  SELECT "Year", congress FROM matched WHERE "State_Abbr" = 'ME' GROUP BY "Year", congress
  HAVING coalesce(sum(adults) FILTER (WHERE canonical_geo_id IS NOT NULL), 0.0) < 0.5 * sum(adults)
), counties AS (
  SELECT m."Year", m.congress, m.county_fips_2022, m.cd_geoid, sum(m.adults) AS adults,
         count(*) OVER (PARTITION BY m."Year", m.congress, m.county_fips_2022) AS districts
  FROM matched m
  JOIN maine f ON f."Year" = m."Year" AND f.congress = m.congress
  WHERE m."State_Abbr" = 'ME'
  GROUP BY m."Year", m.congress, m.county_fips_2022, m.cd_geoid
), split_precincts AS (
  SELECT DISTINCT "Year", congress FROM (
    SELECT "Year", congress FROM matched WHERE county_fips_2022 = '23011'
    GROUP BY "Year", congress, precinct HAVING count(DISTINCT cd_geoid) > 1
  ) s
), kennebec AS (
  SELECT column1 AS town, column2 AS cd_geoid FROM (VALUES
    ('2301100590', '2301'), ('2301102100', '2302'), ('2301104020', '2302'), ('2301104475', '2301'), ('2301112350', '2302'),
    ('2301112735', '2301'), ('2301113470', '2301'), ('2301124670', '2302'), ('2301124950', '2302'), ('2301127085', '2302'),
    ('2301130550', '2302'), ('2301140175', '2301'), ('2301143080', '2302'), ('2301146405', '2302'), ('2301147770', '2302'),
    ('2301154560', '2302'), ('2301159110', '2301'), ('2301161700', '2302'), ('2301162190', '2302'), ('2301163835', '2302'),
    ('2301168385', '2302'), ('2301178745', '2301'), ('2301179025', '2302'), ('2301180740', '2301'), ('2301180880', '2302'),
    ('2301182945', '2301'), ('2301186165', '2301'), ('2301186515', '2301'), ('2301186970', '2302')
  ) v
), areas AS (
  SELECT "Year", congress, canonical_geo_id, cd_geoid, sum(adults) AS adults, bool_or(is_small) AS is_small
  FROM (
    SELECT m."Year", m.congress, m.canonical_geo_id, m.cd_geoid, m.adults, m.is_small
    FROM matched m
    LEFT JOIN maine f ON m."State_Abbr" = 'ME' AND f."Year" = m."Year" AND f.congress = m.congress
    WHERE m.canonical_geo_id IS NOT NULL AND f."Year" IS NULL
    UNION ALL
    SELECT c."Year", c.congress, t.canonical_geo_id, c.cd_geoid,
           c.adults / count(*) OVER (PARTITION BY c."Year", c.congress, c.county_fips_2022, c.cd_geoid), false
    FROM counties c
    JOIN dim_vcu_jurisdiction t ON t."State_Abbr" = 'ME' AND t.is_sub_county_vcu AND t.county_fips_2022 = c.county_fips_2022
    LEFT JOIN kennebec k ON k.town = t.canonical_geo_id
    LEFT JOIN split_precincts s ON s."Year" = c."Year" AND s.congress = c.congress
    WHERE c.districts = 1 OR (c.county_fips_2022 = '23011' AND c.districts = 2 AND k.cd_geoid = c.cd_geoid AND s."Year" IS NULL)
  ) a
  GROUP BY "Year", congress, canonical_geo_id, cd_geoid
), totals AS (
  SELECT *, sum(adults) OVER (PARTITION BY "Year", congress, canonical_geo_id) AS town_adults,
         count(*) OVER (PARTITION BY "Year", congress, canonical_geo_id) > 1 AS is_split
  FROM areas
)
SELECT "Year", congress, canonical_geo_id, cd_geoid, adults, adults / town_adults AS share, is_split, is_small OR town_adults < 500 AS is_small
FROM totals
