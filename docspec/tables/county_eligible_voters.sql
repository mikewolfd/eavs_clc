-- Census estimates of voting-age citizens, matched to the closest survey year within two years,
-- and why a county's voting rates can't be worked out from them.
WITH estimates AS (
  SELECT *, coalesce(CAST(acs_end_year AS BIGINT), CAST(regexp_match(cvap_5yr_vintage, '^\d{4}-(\d{4})$')[1] AS BIGINT)) AS end_year,
         CASE WHEN cvap_5yr_moe >= 0 THEN cvap_5yr_moe END AS moe
  FROM county_cvap
), choices AS (
  SELECT y."Year", e.end_year, e.vintage,
         row_number() OVER (PARTITION BY y."Year" ORDER BY abs(y."Year" - e.end_year), CASE WHEN e.end_year >= y."Year" THEN 0 ELSE 1 END) AS choice
  FROM (SELECT DISTINCT "Year" FROM county_rows) y
  JOIN (SELECT end_year, min(cvap_5yr_vintage) AS vintage FROM estimates WHERE end_year IS NOT NULL GROUP BY end_year) e
    ON abs(y."Year" - e.end_year) <= 2
), answers AS (
  -- An office that marked every question "does not apply" reports through its neighbor.
  SELECT c."Year", c."State_Abbr", c.county_fips_2022, c.regist_tot, c.regist_actv, c.turnout_tot, c.geo_resolution,
         (coalesce(c.regist_tot, c.regist_actv, c.turnout_tot) IS NULL AND s.regist_tot IN (-88, -77) AND s.turnout_tot IN (-88, -77)
          AND (s.regist_tot = -88 OR s.turnout_tot = -88) AND (s.regist_actv = -99) IS NOT TRUE) IS TRUE AS is_elsewhere,
         (c.turnout_tot IS NULL AND s.turnout_tot = -88 AND c.regist_tot IS NOT NULL
          AND (s.regist_tot = -99 OR s.regist_actv = -99) IS NOT TRUE) IS TRUE AS votes_elsewhere
  FROM county_rows c
  LEFT JOIN timeseries_sentinels s ON s.eavs_row_id = c.eavs_row_id
), counties AS (
  SELECT "Year", "State_Abbr", county_fips_2022,
         bool_or("State_Abbr" = 'WI' AND geo_resolution = 'municipality_single_county') IS TRUE AS is_wisconsin_towns,
         partly_reported(count(regist_tot), count(*) FILTER (WHERE NOT is_elsewhere))
           OR partly_reported(count(regist_actv), count(*) FILTER (WHERE NOT is_elsewhere))
           OR partly_reported(count(turnout_tot), count(*) FILTER (WHERE NOT is_elsewhere AND NOT votes_elsewhere)) AS is_partial
  FROM answers
  GROUP BY "Year", "State_Abbr", county_fips_2022
), shifted AS (
  SELECT state_abbr, year, array_to_string(array_sort(array_agg(DISTINCT 'upstream_errata:' || erratum_id)), '; ') AS reason
  FROM (
    SELECT state_abbr, erratum_id, CAST(trim(unnest(string_to_array(years, ';'))) AS BIGINT) AS year
    FROM upstream_errata
    WHERE code(scope) IN ('statewide', 'multi_jurisdiction') AND array_has(string_to_array(replace(affected_columns, ' ', ''), ';'), 'FIPSCode')
  ) e
  GROUP BY state_abbr, year
)
SELECT c."Year", c."State_Abbr", c.county_fips_2022, e.cvap_5yr_est AS county_cvap_5yr_est,
       round(e.moe) AS county_cvap_5yr_moe, (share(e.moe, e.cvap_5yr_est) > 0.2) IS TRUE AS county_cvap_high_moe_flag,
       CASE WHEN c.is_wisconsin_towns THEN 'partial_wi_county_mcd_exclusion' WHEN s.reason IS NOT NULL THEN s.reason
            WHEN c.is_partial THEN 'partial_county_reporting' END AS county_cvap_suppression_reason,
       h.vintage AS county_cvap_5yr_vintage
FROM counties c
JOIN choices h ON h."Year" = c."Year" AND h.choice = 1
JOIN estimates e ON e.end_year = h.end_year AND e.county_fips_2022 = c.county_fips_2022
LEFT JOIN shifted s ON s.state_abbr = c."State_Abbr" AND s.year = c."Year"
WHERE e.cvap_5yr_est IS NOT NULL
