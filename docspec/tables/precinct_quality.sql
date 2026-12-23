-- Whether each state's 2024 precinct data passed its checks. A state whose files disagree is left out.
WITH files AS (
  SELECT "State_Abbr", min(upper(status)) AS status,
         count(status) = count(*) AND count(DISTINCT upper(status)) = 1 AS is_uniform
  FROM precinct_results
  GROUP BY "State_Abbr"
)
SELECT f."State_Abbr", f.status
FROM files f
JOIN precinct_releases r ON r."State_Abbr" = f."State_Abbr"
WHERE f.is_uniform AND f.status IN ('PASS', 'WARN_DRIFT', 'GATED') AND coalesce(r.status, f.status) = f.status
UNION ALL
SELECT r."State_Abbr", r.status
FROM precinct_releases r
LEFT ANTI JOIN files f ON f."State_Abbr" = r."State_Abbr"
WHERE r.status IN ('WARN_DRIFT', 'GATED')
