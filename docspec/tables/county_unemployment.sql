-- Unemployment by county and year: the yearly average, or else October.
SELECT "Year", county_fips_2022,
       first_value(unemployment_rate ORDER BY CASE upper(period) WHEN 'M13' THEN 0 WHEN 'M10' THEN 1 ELSE 2 END, period)
         FILTER (WHERE unemployment_rate IS NOT NULL) AS bls_unemployment_rate,
       first_value(labor_force_count ORDER BY CASE upper(period) WHEN 'M13' THEN 0 WHEN 'M10' THEN 1 ELSE 2 END, period)
         FILTER (WHERE labor_force_count IS NOT NULL) AS bls_labor_force_count
FROM bls_laus
GROUP BY "Year", county_fips_2022
