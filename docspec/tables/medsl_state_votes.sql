-- Votes and blank ballots for president and senate in regular general elections.
WITH regular AS (
  SELECT *, upper(stage) IN ('GEN', 'GENERAL') AS is_general
  FROM medsl_state_summary
), general AS (
  SELECT *, CASE WHEN upper(office) LIKE '%PRES%' THEN 'president'
                 WHEN upper(office) LIKE '%SENATE%' THEN 'senate' END AS race
  FROM regular
  WHERE NOT special AND (is_general IS TRUE OR (SELECT bool_or(is_general) FROM regular) IS NOT TRUE)
)
SELECT "Year", "State_Abbr",
       max(total_votes) FILTER (WHERE race = 'president') AS president_votes,
       max(residual_votes) FILTER (WHERE race = 'president') AS president_blank,
       max(residual_vote_rate) FILTER (WHERE race = 'president') AS president_blank_rate,
       max(margin_pct) FILTER (WHERE race = 'president') AS president_margin,
       max(total_votes) FILTER (WHERE race = 'senate') AS senate_votes,
       max(residual_votes) FILTER (WHERE race = 'senate') AS senate_blank,
       max(residual_vote_rate) FILTER (WHERE race = 'senate') AS senate_blank_rate
FROM general
GROUP BY "Year", "State_Abbr"
