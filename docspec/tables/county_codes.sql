-- Every county code and name in the 2020 and 2022 county versions. The first list that has a name
-- for a county decides it.
WITH renamed AS (
  SELECT DISTINCT county_fips_2020 AS code FROM historical_places
  WHERE county_fips_2020 <> county_fips_2022 AND length(county_fips_2020) = 5 AND length(county_fips_2022) = 5
), connecticut AS (
  SELECT column1 AS code, column2 AS name, column1 < '09110' AS is_2020
  FROM (VALUES
    ('09001', 'Fairfield County'), ('09003', 'Hartford County'), ('09005', 'Litchfield County'),
    ('09007', 'Middlesex County'), ('09009', 'New Haven County'), ('09011', 'New London County'),
    ('09013', 'Tolland County'), ('09015', 'Windham County'),
    ('09110', 'Capitol Planning Region'), ('09120', 'Greater Bridgeport Planning Region'),
    ('09130', 'Lower Connecticut River Valley Planning Region'), ('09140', 'Naugatuck Valley Planning Region'),
    ('09150', 'Northeastern Connecticut Planning Region'), ('09160', 'Northwest Hills Planning Region'),
    ('09170', 'South Central Connecticut Planning Region'), ('09180', 'Southeastern Connecticut Planning Region'),
    ('09190', 'Western Connecticut Planning Region')
  ) v
), listed AS (
  SELECT county_fips_2022 AS code, CAST(NULL AS VARCHAR) AS name, false AS is_2020, 9 AS list FROM county_cvap
  UNION ALL SELECT county_fips_2022, name, false, 2 FROM usda_rucc
  UNION ALL SELECT county_fips_2022, name, false, 3 FROM usda_uic
  UNION ALL SELECT county_fips_2022, trim(replace(county_name, ' (part)', '')), false, 4 FROM county_to_cd_vap_weights
  UNION ALL SELECT county_fips_2020, NULL, true, 9 FROM openfema_disasters WHERE county_fips_2020 IS NOT NULL
  UNION ALL SELECT county_fips_2020, trim(replace(county_name, ' (part)', '')), true, 5 FROM rel2020_cd119_county_2020
  UNION ALL SELECT county_fips_2020, trim(replace(county_name, ' (part)', '')), true, 5 FROM rel2020_cd118_county_2020
), codes AS (
  SELECT code, name, is_2020 AS in_2020, NOT is_2020 AS in_2022, 0 AS list FROM connecticut
  UNION ALL SELECT county_fips_2020, CASE WHEN geo_resolution = 'county' THEN initcap(jurisdiction_name) END, true, false, 1 FROM historical_places
  UNION ALL SELECT county_fips_2022, NULL, false, true, 9 FROM historical_places
  UNION ALL SELECT county_fips_2020, NULL, true, false, 9 FROM eavs_geo_bridge
  UNION ALL SELECT county_fips_2022, NULL, false, true, 9 FROM eavs_geo_bridge
  UNION ALL
  SELECT l.code, l.name, l.is_2020 OR left(l.code, 2) <> '09',
         NOT l.is_2020 OR (left(l.code, 2) <> '09' AND r.code IS NULL), l.list
  FROM listed l
  LEFT JOIN renamed r ON r.code = l.code
)
SELECT c.code, v.version, first_value(s.state_fips) AS state_fips, first_value(s."State_Abbr") AS "State_Abbr",
       first_value(c.name ORDER BY c.list, c.name) FILTER (WHERE c.name IS NOT NULL) AS county_name,
       bool_or(r.code IS NOT NULL) AS is_renamed
FROM codes c
JOIN (VALUES (2020), (2022)) v (version) ON CASE v.version WHEN 2020 THEN c.in_2020 ELSE c.in_2022 END
JOIN dim_state s ON s.state_fips = left(c.code, 2)
LEFT JOIN renamed r ON r.code = c.code
WHERE length(c.code) = 5
GROUP BY c.code, v.version
