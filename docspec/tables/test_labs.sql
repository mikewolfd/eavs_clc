-- Accredited voting system test labs, in total and in each state. The list says who is accredited
-- today, without dates, so it counts only from 2024 on.
WITH labs AS (
  SELECT "State_Abbr", count(*) AS labs
  FROM eac_testing_labs
  WHERE lower(trim(accreditation_status)) = 'accredited'
  GROUP BY "State_Abbr"
)
SELECT s."Year", s."State_Abbr", (SELECT sum(labs) FROM labs) AS total, coalesce(l.labs, 0) AS in_state
FROM state_totals s
LEFT JOIN labs l ON l."State_Abbr" = s."State_Abbr"
WHERE s."Year" >= 2024 AND EXISTS (SELECT 1 FROM labs)
