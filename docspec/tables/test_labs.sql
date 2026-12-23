-- Accredited voting system test labs, in total and in each state. Without accreditation dates,
-- today's list counts only from 2024 on.
WITH labs AS (
  SELECT "State_Abbr", TRY_CAST(left(accredited, 4) AS BIGINT) AS started
  FROM eac_testing_labs
  WHERE accreditation_status IS NULL OR regexp_like(lower(accreditation_status), 'accred|active')
), dated AS (
  SELECT "State_Abbr", CASE WHEN (SELECT count(started) FROM labs) > 0 THEN started ELSE 2024 END AS started
  FROM labs
)
SELECT s."Year", s."State_Abbr",
       count(d.started) AS total,
       count(d.started) FILTER (WHERE d."State_Abbr" = s."State_Abbr") AS in_state
FROM state_totals s
LEFT JOIN dated d ON d.started <= s."Year"
WHERE EXISTS (SELECT 1 FROM eac_testing_labs)
  AND (s."Year" >= 2024 OR (SELECT count(started) FROM labs) > 0)
GROUP BY s."Year", s."State_Abbr"
