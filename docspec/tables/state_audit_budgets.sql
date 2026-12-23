-- What Michigan, Washington and Virginia's own audits say each county spent on elections. Michigan
-- has two rows: the county clerk alone, and the clerk with every city and township. Washington's
-- cities pay their share back to the county, so only the county's row counts there.
WITH counties AS (
  SELECT "Year", "State_Abbr", county_fips_2022, max(county_fips_2020) AS county_fips_2020, max(fiscal_year) AS fiscal_year,
         count(*) FILTER (WHERE jurisdiction_type = 'county') > 0 AS has_county,
         count(*) FILTER (WHERE jurisdiction_type <> 'county') > 0 AS has_towns,
         sum(reported_amount_usd) AS everyone,
         sum(reported_amount_usd) FILTER (WHERE jurisdiction_type = 'county') AS clerk,
         sum(election_spend_operating_usd) FILTER (WHERE jurisdiction_type = 'county') AS operating,
         sum(election_spend_capital_usd) FILTER (WHERE jurisdiction_type = 'county') AS capital,
         bool_or(is_non_filer) AS is_missing, bool_or(filing_status = 'boe_unreported_or_bundled') IS TRUE AS is_bundled
  FROM mi_wa_va_actuals
  WHERE county_fips_2022 IS NOT NULL
  GROUP BY "Year", "State_Abbr", county_fips_2022
)
SELECT "Year", "Year" AS fiscal_year, "State_Abbr", county_fips_2022, county_fips_2022 AS county_fips_2020, 'mi_treasury_f65' AS source_system,
       'county_clerk_partial_authority' AS coa_scope_grade, 'county_gov_only' AS tier, 'county_general' AS revenue_source,
       clerk AS total, CAST(NULL AS DOUBLE) AS operating, CAST(NULL AS DOUBLE) AS capital, true AS adds_up,
       'mi_county_clerk_partial_authority_excludes_munis' AS flag
FROM counties WHERE "State_Abbr" = 'MI' AND has_county
UNION ALL
SELECT "Year", "Year" AS fiscal_year, "State_Abbr", county_fips_2022, county_fips_2022 AS county_fips_2020, 'mi_treasury_f65', 'election_only', 'county_plus_muni_twp_total', 'unsplit',
       everyone, NULL, NULL, true, CASE WHEN NOT (has_county AND has_towns) THEN 'mi_partial_unit_panel' END
FROM counties WHERE "State_Abbr" = 'MI'
UNION ALL
-- Washington writes 0 for equipment that it books somewhere else.
SELECT "Year", "Year" AS fiscal_year, "State_Abbr", county_fips_2022, county_fips_2022 AS county_fips_2020, 'wa_sao_fit', 'election_only', 'county_gov_full_authority', 'county_general',
       clerk, operating, CASE WHEN capital > 0 THEN capital END,
       (abs(coalesce(operating, 0.0) + coalesce(capital, 0.0) - clerk) <= greatest(0.05, 0.000001 * abs(clerk))) IS TRUE,
       CASE WHEN NOT has_county THEN 'non_filer_audit_missing' WHEN clerk > 0 THEN NULL ELSE 'zero_reported_election_spend' END
FROM counties WHERE "State_Abbr" = 'WA'
UNION ALL
SELECT "Year", fiscal_year, "State_Abbr", county_fips_2022, county_fips_2020, 'va_apa_exhibit_c1', 'election_only',
       'county_or_independent_city_full_authority', 'county_general',
       CASE WHEN NOT is_missing AND NOT is_bundled THEN everyone END, NULL, NULL, NOT is_missing AND NOT is_bundled AND everyone IS NOT NULL,
       CASE WHEN is_missing THEN 'non_filer_audit_missing' WHEN is_bundled THEN 'boe_unreported_or_bundled' END
FROM counties WHERE "State_Abbr" = 'VA'
