-- Wait times that counties posted while people were voting. Some post minutes, and some post only
-- a range that stops at "over an hour", so the two are never mixed.
WITH posted AS (
  SELECT *, coalesce(election_year, TRY_CAST(left(election_id, 4) AS BIGINT), TRY_CAST(left(polled_utc, 4) AS BIGINT)) AS "Year",
         code(wait_measurement_type) AS kind,
         CASE WHEN wait_minutes BETWEEN 0 AND 1440 THEN wait_minutes END AS possible_minutes
  FROM polling_wait_times_telemetry
), sites AS (
  SELECT "Year", county_fips_2022, wait_measurement_type, count(DISTINCT site_id) AS sites
  FROM posted
  GROUP BY "Year", county_fips_2022, wait_measurement_type
), scales AS (
  SELECT "Year", county_fips_2022, sum(sites) AS sites,
         CASE WHEN count(*) > 1 THEN 'mixed' ELSE min(wait_measurement_type) END AS scale
  FROM sites
  GROUP BY "Year", county_fips_2022
), waits AS (
  SELECT "Year", county_fips_2022,
         avg(wait_minutes) FILTER (WHERE kind = 'continuous') AS mean_minutes,
         percentile_cont(0.9) WITHIN GROUP (ORDER BY possible_minutes) FILTER (WHERE kind = 'continuous') AS p90_minutes,
         avg(CAST(coalesce(wait_minutes >= 61, false)
                  OR coalesce(regexp_like(wait_category, '>\s*1\s*h|more\s+than\s+1\s*h|>\s*60|over\s+60|60\+', 'i'), false) AS INT))
           FILTER (WHERE kind = 'coded_interval_right_censored' AND (wait_minutes IS NOT NULL OR wait_category IS NOT NULL)) AS over_60
  FROM posted
  GROUP BY "Year", county_fips_2022
)
SELECT s."Year", s.county_fips_2022,
       w.mean_minutes AS polling_wait_minutes_live_mean,
       w.p90_minutes AS polling_wait_minutes_live_p90,
       s.sites AS polling_wait_live_site_count,
       w.over_60 AS polling_wait_coded_gt60min_share,
       s.scale AS polling_wait_telemetry_scale_type
FROM scales s
JOIN waits w ON w."Year" = s."Year" AND w.county_fips_2022 = s.county_fips_2022
