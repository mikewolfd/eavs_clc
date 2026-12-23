-- Statewide rates that cover enough ballots and enough voters to publish.
WITH f AS (
  SELECT *, (den > 0 AND num <= den) IS TRUE AS ok,
         (den > 0 AND num <= den) IS TRUE OR (true_zero AND (num > 0) IS NOT TRUE) AS covered
  FROM rows
), g AS (
  SELECT "Year", state, metric, sum(num) FILTER (WHERE ok) AS num, sum(den) FILTER (WHERE ok) AS den, sum(den) AS den_all,
         share(coalesce(sum(reg) FILTER (WHERE covered), 0.0), sum(reg)) AS reg_cov,
         share(coalesce(sum(turnout) FILTER (WHERE covered), 0.0), sum(turnout)) AS turnout_cov
  FROM f GROUP BY "Year", state, metric
)
SELECT "Year", state, metric,
       CASE WHEN den > 0 AND den / den_all >= $minimum_coverage AND coalesce(least(reg_cov, turnout_cov), 1.0) >= $minimum_coverage
            THEN num / den END AS rate
FROM g
