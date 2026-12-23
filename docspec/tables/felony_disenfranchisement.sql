-- People who can't vote because of a felony conviction, by state and year.
SELECT "Year", "State_Abbr",
       max(total_disenfranchised) FILTER (WHERE people = 'total') AS total,
       max(pct_disenfranchised) FILTER (WHERE people = 'total') AS total_pct,
       max(disenfranchisement_category) FILTER (WHERE people = 'total') AS category,
       max(total_disenfranchised) FILTER (WHERE people = 'black') AS black,
       max(pct_disenfranchised) FILTER (WHERE people = 'black') AS black_pct,
       max(total_disenfranchised) FILTER (WHERE people = 'latino') AS latino,
       max(pct_disenfranchised) FILTER (WHERE people = 'latino') AS latino_pct
FROM (
  SELECT *, CASE WHEN code(demographic_group) = 'total' THEN 'total'
                 WHEN regexp_like(code(demographic_group), 'black|african') THEN 'black'
                 WHEN regexp_like(code(demographic_group), 'latino|latinx|hisp') THEN 'latino' END AS people
  FROM sentencing_project_locked_out
  WHERE "State_Abbr" <> 'US'
    AND coalesce(code(state_name), '') NOT IN ('total', 'united states', 'u.s.', 'us', 'national')
) p
GROUP BY "Year", "State_Abbr"
