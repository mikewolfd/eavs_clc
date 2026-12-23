-- Accredited voting system test labs, in total and in each state. The list says who is accredited
-- today, without dates, so it counts only from 2024 on.
WITH labs AS (
  SELECT "State_Abbr" FROM eac_testing_labs WHERE lower(trim(accreditation_status)) = 'accredited'
)
SELECT s."Year", s."State_Abbr", count(*) AS total, count(*) FILTER (WHERE l."State_Abbr" = s."State_Abbr") AS in_state
FROM state_totals s
CROSS JOIN labs l
WHERE s."Year" >= 2024
GROUP BY s."Year", s."State_Abbr"
