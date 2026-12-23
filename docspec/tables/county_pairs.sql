-- Every pairing of a county's 2020 code with its 2022 code.
WITH named AS (
  SELECT county_fips_2020, county_fips_2022 FROM historical_places
  UNION SELECT county_fips_2020, county_fips_2022 FROM eavs_geo_bridge
  UNION SELECT left(legacy_cousub_fips, 5), planning_region_fips FROM ct_towns
), listed AS (
  SELECT county_fips_2022 AS code, false AS is_2020 FROM county_cvap
  UNION SELECT county_fips_2022, false FROM usda_rucc
  UNION SELECT county_fips_2022, false FROM usda_uic
  UNION SELECT county_fips_2022, false FROM county_to_cd_vap_weights
  UNION SELECT county_fips_2020, true FROM openfema_disasters
  UNION SELECT county_fips_2020, true FROM rel2020_cd119_county_2020
  UNION SELECT county_fips_2020, true FROM rel2020_cd118_county_2020
), renamed AS (
  SELECT DISTINCT county_fips_2020 AS code FROM historical_places WHERE county_fips_2020 <> county_fips_2022
)
SELECT county_fips_2020, county_fips_2022 FROM named
WHERE length(county_fips_2020) = 5 AND length(county_fips_2022) = 5
UNION
SELECT l.code AS county_fips_2020, l.code AS county_fips_2022
FROM listed l
LEFT JOIN renamed r ON r.code = l.code
WHERE left(l.code, 2) <> '09' AND NOT (l.is_2020 AND r.code IS NOT NULL)
