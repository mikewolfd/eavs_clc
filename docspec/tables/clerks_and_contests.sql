-- Whether each county's clerk changed or ran again, and how contested its local races were.
WITH clerks AS (
  -- An odd year counts toward the next election. The study ends in 2020.
  SELECT "Year" + "Year" % 2 AS "Year", county_fips_2022,
         CAST(max(CAST(clerk_turnover > 0 AS INT)) AS DOUBLE) AS ferrer_clerk_turnover,
         first_value(party ORDER BY "Year") FILTER (WHERE party IS NOT NULL) AS ferrer_clerk_party,
         bool_or(has_inc > 0) AS ferrer_has_incumbent
  FROM ferrer_leo
  WHERE "Year" <= 2020
  GROUP BY "Year" + "Year" % 2, county_fips_2022
), contests AS (
  SELECT "Year", county_fips_2022, sum(contest_count) AS lde_contest_count, avg(contested_share) AS lde_contested_share,
         avg(incumbent_turnover_rate) AS lde_incumbent_turnover_rate
  FROM lde_competitiveness
  GROUP BY "Year", county_fips_2022
)
SELECT coalesce(c."Year", l."Year") AS "Year", coalesce(c.county_fips_2022, l.county_fips_2022) AS county_fips_2022,
       c.* EXCEPT ("Year", county_fips_2022), l.* EXCEPT ("Year", county_fips_2022)
FROM clerks c
FULL JOIN contests l ON l."Year" = c."Year" AND l.county_fips_2022 = c.county_fips_2022
