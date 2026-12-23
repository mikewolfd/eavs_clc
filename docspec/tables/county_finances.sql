-- What local governments spent, from the Census finance survey: the county government where there
-- is one, otherwise all local governments together.
WITH units AS (
  SELECT *, has_county_gov IS TRUE AS is_county,
         -- A county government that the full count found but this year's sample skipped.
         has_county_gov IS NOT TRUE AND alfin_survey_kind IS DISTINCT FROM 'census_5yr'
           AND bool_or(has_county_gov IS TRUE AND alfin_survey_kind = 'census_5yr') OVER (PARTITION BY county_fips_2022) IS TRUE AS is_skipped,
         row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY alfin_survey_kind) AS choice
  FROM alfin_county_units
), spending AS (
  SELECT *, CASE WHEN is_county THEN county_gov_code_89_total_usd WHEN NOT is_skipped THEN code_89_total_usd END AS general,
         CASE WHEN is_county THEN county_gov_general_expenditure_usd WHEN NOT is_skipped THEN total_general_expenditure_usd END AS total
  FROM units
  WHERE choice = 1
)
SELECT "Year", county_fips_2022,
       CASE WHEN general > 0 THEN general END AS alfin_code89_general_gov_usd,
       CASE WHEN total > 0 THEN total END AS alfin_total_direct_exp_usd,
       alfin_survey_kind, CASE WHEN NOT is_skipped THEN has_county_gov END AS alfin_has_county_gov,
       CASE WHEN is_county THEN 'county_gov_only' ELSE 'all_local_units_combined' END AS alfin_unit_scope
FROM spending
WHERE general > 0 OR total > 0
