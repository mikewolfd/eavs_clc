-- Voters who voted in person, by county. A missing early or Election Day count is taken as none
-- only when every office said the question doesn't apply to it.
WITH answers AS (
  SELECT s."Year", s."State_Abbr", j.county_fips_2022,
         bool_and((s.turnout_ed IN (-88, -77)) IS TRUE) AS no_election_day,
         bool_and((s.turnout_ev IN (-88, -77)) IS TRUE) AS no_early_voting
  FROM timeseries_sentinels s
  JOIN jurisdictions j ON j.eavs_row_id = s.eavs_row_id
  WHERE j.county_fips_2022 IS NOT NULL
  GROUP BY s."Year", s."State_Abbr", j.county_fips_2022
), counted AS (
  SELECT c."Year", c."State_Abbr", c.county_fips_2022,
         coalesce(c.eavs_turnout_ed, CASE WHEN a.no_election_day THEN 0.0 END) +
         coalesce(c.eavs_turnout_ev, CASE WHEN a.no_early_voting THEN 0.0 END) AS voters
  FROM county_totals c
  LEFT JOIN answers a ON a."Year" = c."Year" AND a."State_Abbr" = c."State_Abbr" AND a.county_fips_2022 = c.county_fips_2022
)
SELECT "Year", "State_Abbr", county_fips_2022, voters FROM counted WHERE voters > 0
