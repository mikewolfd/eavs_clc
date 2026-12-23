-- Voters expected to leave a county's rolls because they moved or died, on 2022 county codes.
WITH renamed AS (
  SELECT county_fips_2020, county_fips_2022 FROM bridge_county_2020_2022
  WHERE bitemporal_relation_type IN ('merged_bedford', 'renamed_1to1')
), file AS (
  SELECT f.* EXCEPT (county_fips_2022, churn_components_complete), f.county_fips_2022 AS code,
         coalesce(r.county_fips_2022, f.county_fips_2022) AS county_fips_2022,
         CASE WHEN bool_or(f.churn_components_complete IS NOT NULL) OVER () THEN f.churn_components_complete IS TRUE
              ELSE f.expected_natural_churn_count IS NOT NULL END AS is_complete,
         f.is_mortality_suppressed OR (r.county_fips_2022 IS NOT NULL AND f.adult_deaths_count IS NULL
                                       AND f.migration_outflow_count IS NULL) AS deaths_hidden
  FROM expected_churn_file f
  LEFT JOIN renamed r ON r.county_fips_2020 = f.county_fips_2022
), merged AS (
  -- When two old codes became one county, add them up. Hidden deaths in either hide the total.
  SELECT "Year", county_fips_2022, count(*) > 1 AS recount,
         sum(migration_outflow_count) AS moved,
         CASE WHEN count(*) = 1 OR NOT bool_or(deaths_hidden) THEN sum(adult_deaths_count) END AS died,
         sum(denominator_population) AS people,
         max(expected_natural_churn_count) AS churn, max(expected_natural_churn_rate) AS churn_rate,
         bool_or(is_complete) AS is_complete
  FROM file
  WHERE code NOT BETWEEN '09001' AND '09015'
  GROUP BY "Year", county_fips_2022
), ct_deaths AS (
  SELECT f."Year", s.county_fips_2022, sum(f.adult_deaths_count * s.share) AS died
  FROM file f
  JOIN ct_county_shares s ON s.county_fips_2020 = f.code
  WHERE f.adult_deaths_count IS NOT NULL
  GROUP BY f."Year", s.county_fips_2022
  HAVING count(*) = max(s.counties)
), filled AS (
  SELECT m."Year", m.county_fips_2022, m.moved, coalesce(m.died, d.died) AS died, m.people, m.churn, m.churn_rate,
         m.is_complete, m.recount OR (m.died IS NULL AND d.died IS NOT NULL) AS recount
  FROM merged m
  LEFT JOIN ct_deaths d ON d."Year" = m."Year" AND d.county_fips_2022 = m.county_fips_2022
), counted AS (
  SELECT *, CASE WHEN recount THEN moved + died ELSE coalesce(churn, moved + died) END AS total FROM filled
)
SELECT "Year", county_fips_2022,
       moved AS expected_migration_outflow_count,
       died AS expected_adult_deaths_count,
       total AS expected_natural_churn_count,
       CASE WHEN recount THEN share(total, people) ELSE coalesce(churn_rate, share(total, people)) END AS expected_natural_churn_rate,
       CASE WHEN recount THEN moved + died IS NOT NULL ELSE is_complete OR moved + died IS NOT NULL END AS churn_components_complete
FROM counted
