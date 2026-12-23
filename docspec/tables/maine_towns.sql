-- The county of each place name in Maine's absentee ballots. The state's own list of towns and
-- townships comes first, then the survey. A full name comes before one without words like TWP, so
-- Lincoln is the town in Penobscot County, not Lincoln Plantation in Oxford. A name that fits two
-- counties is left out.
WITH places AS (
  SELECT 'ballots' AS list, municipality AS name, CAST(NULL AS VARCHAR) AS county FROM maine_mail_ballots
  UNION
  SELECT 'state', town, county_fips_2022 FROM maine_places
  UNION
  SELECT 'survey', "Jurisdiction_Name", county_fips_2022
  FROM jurisdictions
  WHERE "State_Abbr" = 'ME' AND county_fips_2022 BETWEEN '23001' AND '23031'
), names AS (
  SELECT *, trim(regexp_replace(full_name, '\s*\b(TWP|PLT|BPP)\b', '', 'g')) AS short_name
  FROM (SELECT *, town_name(replace(name, '''', '')) AS full_name FROM places) p
), matches AS (
  SELECT b.name AS municipality, p.county,
         CASE WHEN p.full_name <> b.full_name THEN 2 ELSE 0 END + CASE WHEN p.list = 'survey' THEN 1 ELSE 0 END AS choice
  FROM names b
  JOIN names p ON p.short_name = b.short_name
  WHERE b.list = 'ballots' AND p.list <> 'ballots'
), best AS (
  SELECT *, min(choice) OVER (PARTITION BY municipality) AS best FROM matches
)
SELECT municipality, min(county) AS county_fips_2022
FROM best
WHERE choice = best
GROUP BY municipality
HAVING count(DISTINCT county) = 1
