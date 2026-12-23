-- Every YYYY|ST|FIPS10 token quoted in an erratum's evidence text, one row each.
WITH split AS (
  SELECT erratum_id,
         unnest(string_to_array(
           regexp_replace(evidence_summary, '.*?\b(\d{4}\|[A-Z]{2}\|\d{10})\b', '${1};', 'gs'), ';')) AS token
  FROM upstream_errata
)
SELECT s.erratum_id,
       CAST(substr(s.token, 1, 4) AS BIGINT) AS "Year",
       substr(s.token, 6, 2) AS state,
       substr(s.token, 9, 10) AS fips10,
       CASE WHEN substr(s.token, 6, 2) = 'CT'
            THEN coalesce(c.planning_region_fips, substr(s.token, 9, 5))
            ELSE substr(s.token, 9, 5) END AS county
FROM split s
LEFT JOIN ct_planning_regions c ON c.legacy_cousub_fips = substr(s.token, 9, 10)
WHERE regexp_like(s.token, '^\d{4}\|[A-Z]{2}\|\d{10}$')
