-- States that reported four poll workers for every precinct, which is the legal minimum, not a count.
SELECT "Year", "State_Abbr"
FROM timeseries
WHERE pworker_tot IS NOT NULL AND precinct_tot > 0
GROUP BY "Year", "State_Abbr"
HAVING count(*) >= 10 AND avg(CASE WHEN pworker_tot = 4 * precinct_tot THEN 1.0 ELSE 0.0 END) >= 0.95
UNION
SELECT "Year", "State_Abbr" FROM state_errors WHERE pollworker_floor
