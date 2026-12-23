-- Election job postings and their average salary, by state and year. Duplicate postings and
-- salaries of zero or above $500,000 are left out, and an average needs three postings.
WITH jobs AS (
  SELECT "Year", "State_Abbr", count(*) AS postings, avg(salary_mean) FILTER (WHERE salary_mean > 0 AND salary_mean <= 500000) AS salary
  FROM bpc_job_descriptions
  WHERE NOT is_duplicate_job
  GROUP BY "Year", "State_Abbr"
), pay AS (
  SELECT w."Year", w."State_Abbr", w.job_posting_count AS postings,
         CASE WHEN EXISTS (SELECT 1 FROM jobs) THEN j.salary
              WHEN w.mean_salary_mean > 0 AND w.mean_salary_mean <= 500000 THEN w.mean_salary_mean END AS salary
  FROM bpc_workforce w
  LEFT JOIN jobs j ON j."Year" = w."Year" AND j."State_Abbr" = w."State_Abbr"
  UNION ALL SELECT "Year", "State_Abbr", postings, salary FROM jobs WHERE NOT EXISTS (SELECT 1 FROM bpc_workforce)
)
SELECT "Year", "State_Abbr", postings AS bpc_state_job_posting_count,
       CASE WHEN (postings < 3) IS NOT TRUE THEN salary END AS bpc_state_mean_salary
FROM pay
