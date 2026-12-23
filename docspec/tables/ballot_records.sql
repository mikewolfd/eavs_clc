-- Ballots and unmarked or over-marked contests by place, from published ballot-by-ballot records.
-- Some systems can't tell the two kinds of lost vote apart, so there only their sum is kept.
WITH county_lookup AS (
  SELECT "State_Abbr", name, min(county) AS county
  FROM (
    SELECT DISTINCT "State_Abbr", county, trim(regexp_replace(regexp_replace(regexp_replace(upper(trim(county_name)), '\s*\(PART\)\s*$', ''),
             '\s+(COUNTY|PARISH|BOROUGH|CENSUS AREA|MUNICIPALITY|CITY AND BOROUGH|PLANNING REGION)$', ''), '[^A-Z0-9]+', ' ', 'g')) AS name
    FROM county_districts
    WHERE left(county, 3) <> '091'
  ) c
  GROUP BY "State_Abbr", name
  HAVING count(DISTINCT county) = 1
), records AS (
  SELECT 'ak_cvr' AS source, 'state' AS kind, "Year", "State_Abbr", CAST(NULL AS VARCHAR) AS county, ballots, under, over, residual,
         CASE WHEN is_rcv AND rcv_rounds > 1 THEN exhausted END AS exhausted, false AS is_only_ranked
  FROM ak_ballots
  UNION ALL SELECT 'clark_nv_cvr', 'county', "Year", "State_Abbr", county, ballots, under, over, residual, NULL, false FROM clark_nv_ballots
  UNION ALL
  -- The state file repeats Clark County, sometimes with its mail ballots alone.
  SELECT 'nv_2026g_cvr', 'county', n."Year", n."State_Abbr", n.county, ballots, under, over, residual, NULL, false
  FROM (
    SELECT *, count(ballot_type) OVER (PARTITION BY "Year", county) > 0
              AND count(CASE WHEN code(ballot_type) NOT IN ('mail', 'absentee', 'mail-in') THEN 1 END) OVER (PARTITION BY "Year", county) = 0 AS is_mail_only
    FROM nv_ballots
  ) n
  LEFT ANTI JOIN (SELECT DISTINCT "Year", county FROM clark_nv_ballots) c ON c."Year" = n."Year" AND c.county = n.county
  WHERE NOT (n.county = '32003' AND is_mail_only)
  UNION ALL SELECT 'nyc_ed_cvr', 'county', "Year", "State_Abbr", county, ballots, under, over, residual, NULL, false FROM nyc_ballots
  UNION ALL
  -- The ranked-choice file covers primaries, so where a general election is on file it adds only ranked ballots.
  SELECT 'nyc_rcv_cvr', 'county', r."Year", r."State_Abbr", r.county, r.ballots, r.under, r.over, r.residual,
         CASE WHEN r.is_rcv AND r.rcv_rounds > 1 THEN r.exhausted END, g.county IS NOT NULL
  FROM nyc_ranked_ballots r
  LEFT JOIN (SELECT DISTINCT "Year", county FROM nyc_ballots) g ON g."Year" = r."Year" AND g.county = r.county
  UNION ALL
  SELECT 'kuriwaki_2020', CASE WHEN k.county IS NULL AND code(k.county_name) = 'statewide' THEN 'state' ELSE 'county' END, k."Year", k."State_Abbr",
         coalesce(k.county, n.county), ballots, under, over, residual, NULL, false
  FROM kuriwaki_ballots k
  LEFT JOIN county_lookup n
    ON k.county IS NULL AND n."State_Abbr" = k."State_Abbr"
   AND n.name = trim(regexp_replace(regexp_replace(upper(trim(k.county_name)), '\s+(COUNTY|PARISH|BOROUGH|CENSUS AREA|MUNICIPALITY|CITY AND BOROUGH|PLANNING REGION)$', ''), '[^A-Z0-9]+', ' ', 'g'))
  UNION ALL SELECT 'ga_cvr', 'county', "Year", "State_Abbr", county, ballots, under, over, residual, NULL, false FROM ga_ballots
  UNION ALL SELECT 'wi_dane_2026g_cvr', 'county', "Year", "State_Abbr", county, ballots, under, over, residual, NULL, false FROM dane_wi_ballots
  UNION ALL
  -- Minneapolis lies inside one district, the 5th.
  SELECT 'minneapolis_rcv_cvr', 'district', "Year", 'MN', '2705', ballots, under, over, residual, CASE WHEN is_rcv AND rcv_rounds > 1 THEN exhausted END, false
  FROM minneapolis_ballots
), totals AS (
  SELECT source, kind, "Year", coalesce(r."State_Abbr", s."State_Abbr") AS "State_Abbr", CASE kind WHEN 'state' THEN coalesce(r."State_Abbr", s."State_Abbr") ELSE county END AS place,
         ballots, under, over, is_only_ranked, exhausted,
         coalesce(residual, CASE WHEN coalesce(under, over) IS NOT NULL THEN coalesce(under, 0.0) + coalesce(over, 0.0) END) AS residual
  FROM records r
  LEFT JOIN dim_state s ON kind = 'county' AND s.state_fips = left(county, 2)
), checked AS (
  SELECT *, (residual > 0 AND over = 0 AND (under = 0 OR (under = residual AND source IN ('ga_cvr', 'clark_nv_cvr', 'nyc_ed_cvr')))) IS TRUE AS is_mixed
  FROM totals
  WHERE "State_Abbr" IS NOT NULL AND place IS NOT NULL
), kept AS (
  SELECT source, kind, "Year", "State_Abbr", place, unless(is_only_ranked, ballots) AS ballots, unless(is_only_ranked OR is_mixed, under) AS under,
         unless(is_only_ranked OR is_mixed, over) AS over, unless(is_only_ranked, residual) AS residual,
         CASE WHEN exhausted IS NOT NULL THEN ballots END AS ranked_ballots, exhausted
  FROM checked
)
SELECT kind, "Year", "State_Abbr", place, sum(ballots) AS ballots,
       unless(bool_or(residual > 0 AND (under IS NULL OR over IS NULL)) IS TRUE, sum(under)) AS under,
       unless(bool_or(residual > 0 AND (under IS NULL OR over IS NULL)) IS TRUE, sum(over)) AS over,
       sum(residual) AS residual, sum(ranked_ballots) AS ranked_ballots, sum(exhausted) AS exhausted, array_agg(DISTINCT source) AS sources
FROM kept
GROUP BY kind, "Year", "State_Abbr", place
