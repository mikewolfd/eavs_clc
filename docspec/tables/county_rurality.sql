-- The Agriculture Department's rural codes, from 2020 on.
WITH codes AS (
  SELECT county_fips_2022 AS code, max(rucc) AS rucc, max(uic) AS uic
  FROM (
    SELECT county_fips_2022, code AS rucc, CAST(NULL AS DOUBLE) AS uic FROM usda_rucc
    UNION ALL SELECT county_fips_2022, NULL, code FROM usda_uic
  ) u
  GROUP BY county_fips_2022
), matched AS (
  SELECT c."Year", c.county_fips_2022, coalesce(n.rucc, o.rucc) AS rucc, coalesce(n.uic, o.uic) AS uic
  FROM (SELECT DISTINCT "Year", county_fips_2022, county_fips_2020 FROM county_totals WHERE "Year" >= 2020) c
  LEFT JOIN codes n ON n.code = c.county_fips_2022
  LEFT JOIN codes o ON o.code = c.county_fips_2020
)
SELECT "Year", county_fips_2022,
       CASE WHEN rucc BETWEEN 1 AND 9 THEN rucc END AS ers_rucc_2023,
       CASE WHEN rucc BETWEEN 1 AND 9 THEN rucc >= 4 END AS ers_rural_flag,
       CASE WHEN uic BETWEEN 1 AND 12 THEN uic END AS ers_uic_2024
FROM matched
