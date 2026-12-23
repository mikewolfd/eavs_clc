-- Certified voting systems, test labs and federal notices in each year the survey covers.
WITH years AS (
  SELECT DISTINCT "Year" FROM state_totals
), systems AS (
  SELECT TRY_CAST(left(certification_date, 4) AS BIGINT) AS started,
         least(TRY_CAST(left(rescinded_date, 4) AS BIGINT), TRY_CAST(left(terminated_date, 4) AS BIGINT),
               TRY_CAST(left(withdrawn_decertified_date, 4) AS BIGINT)) AS ended,
         regexp_like(coalesce(lower(certification_status), ''),
           'in\s*testing|testing|pending|application|under\s*review|submitted|denied|reject') AS is_pending,
         regexp_like(coalesce(lower(certification_status), ''),
           'decert|rescind|withdraw|terminat|revok|inactive|obsolete') AS is_inactive,
         regexp_like(coalesce(upper(testing_standard), ''), '2\.0|2_0|VVSG 2') AS is_vvsg_2
  FROM eac_voting_systems
), active AS (
  SELECT y."Year", count(*) AS systems, count(*) FILTER (WHERE is_vvsg_2) AS vvsg_2
  FROM years y
  JOIN systems s ON s.started <= y."Year" AND (s.ended > y."Year" OR s.ended IS NULL)
  WHERE NOT is_pending AND NOT (is_inactive AND s.ended IS NULL)
  GROUP BY y."Year"
), notices AS (
  SELECT "Year", count(*) AS notices FROM fedreg_documents GROUP BY "Year"
)
SELECT y."Year",
       CASE WHEN EXISTS (SELECT 1 FROM eac_voting_systems) THEN coalesce(a.systems, 0) END AS systems,
       CASE WHEN EXISTS (SELECT 1 FROM eac_voting_systems) THEN coalesce(a.vvsg_2, 0) END AS vvsg_2,
       CASE WHEN EXISTS (SELECT 1 FROM fedreg_documents) THEN coalesce(n.notices, 0) END AS notices
FROM years y
LEFT JOIN active a ON a."Year" = y."Year"
LEFT JOIN notices n ON n."Year" = y."Year"
