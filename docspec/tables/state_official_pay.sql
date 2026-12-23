-- Election job postings and their average salary, by state and year. Duplicate postings and
-- salaries of zero or above $500,000 are left out, and an average needs three postings.
WITH jobs AS (
  SELECT "Year", "State_Abbr", count(*) AS postings, avg(salary_mean) FILTER (WHERE salary_mean > 0 AND salary_mean <= 500000) AS salary
  FROM bpc_job_descriptions
  WHERE NOT is_duplicate_job
  GROUP BY "Year", "State_Abbr"
), pay AS (
  SELECT w."Year", w."State_Abbr", w.job_posting_count AS postings,
         CASE WHEN j."Year" IS NOT NULL THEN j.salary
              WHEN w.mean_salary_mean > 0 AND w.mean_salary_mean <= 500000 THEN w.mean_salary_mean END AS salary
  FROM bpc_workforce w
  LEFT JOIN jobs j ON j."Year" = w."Year" AND j."State_Abbr" = w."State_Abbr"
  UNION ALL
  SELECT j."Year", j."State_Abbr", j.postings, j.salary
  FROM jobs j
  LEFT ANTI JOIN bpc_workforce w ON w."Year" = j."Year" AND w."State_Abbr" = j."State_Abbr"
)
SELECT "Year", "State_Abbr", postings AS bpc_state_job_posting_count,
       CASE WHEN (postings < 3) IS NOT TRUE THEN salary END AS bpc_state_mean_salary
FROM pay
