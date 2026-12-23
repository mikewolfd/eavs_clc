-- Whether each state's 2024 precinct data passed its checks. A state whose files disagree is left out.
WITH files AS (
  SELECT "State_Abbr", min(upper(qa_status)) AS status,
         count(qa_status) = count(*) AND count(DISTINCT upper(qa_status)) = 1 AS is_uniform
  FROM precinct_crosswalk_2024
  GROUP BY "State_Abbr"
), ledger AS (
  SELECT "State_Abbr", max(upper(qa_status)) AS status FROM precinct_crosswalk_2024_qa WHERE qa_status IS NOT NULL GROUP BY "State_Abbr"
)
SELECT f."State_Abbr", f.status
FROM files f
LEFT JOIN ledger l ON l."State_Abbr" = f."State_Abbr"
WHERE f.is_uniform AND f.status IN ('PASS', 'WARN_DRIFT', 'GATED') AND coalesce(l.status, f.status) = f.status
UNION ALL
SELECT l."State_Abbr", l.status
FROM ledger l
LEFT ANTI JOIN files f ON f."State_Abbr" = l."State_Abbr"
WHERE l.status IN ('WARN_DRIFT', 'GATED')
