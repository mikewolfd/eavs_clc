-- Every survey row with its county in the 2020 and 2022 county versions. Its numbers are as filed.
-- `wrong_*` matches the names of the columns that can't be right: on the row itself, or when added
-- up for its county or state. Numbers on each other's rows still add up.
WITH placed AS (
  SELECT t.*, b.canonical_geo_id, b.geo_resolution, b.regist_tot_jump_flag,
         CASE WHEN b.eavs_row_id IS NULL THEN t.county_fips ELSE b.county_fips_2022 END AS county_fips_2022,
         CASE WHEN b.eavs_row_id IS NULL THEN t.county_fips ELSE b.county_fips_2020 END AS county_fips_2020
  FROM timeseries t
  LEFT JOIN eavs_geo_bridge b ON b.eavs_row_id = t.eavs_row_id
), wrong AS (
  -- `regist_*;turnout_*` becomes a pattern for every name that starts with either.
  SELECT *, '^(' || replace(replace(columns, '*', ''), ';', '|') || ')' AS names FROM corrections WHERE action = 'blank'
), wrong_rows AS (
  SELECT "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name", string_agg(names, '|') AS names
  FROM wrong WHERE level = 'row' GROUP BY "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"
), wrong_counties AS (
  -- A county that reports as one row has no line of its own for the total.
  SELECT "Year", canonical_geo_id AS county, string_agg(names, '|') AS names
  FROM wrong WHERE length(canonical_geo_id) = 5 GROUP BY "Year", canonical_geo_id
), wrong_states AS (
  SELECT "Year", "State_Abbr", string_agg(names, '|') AS names FROM wrong WHERE level = 'state_total' GROUP BY "Year", "State_Abbr"
)
SELECT p.*, r.names AS wrong_row, c.names AS wrong_county, s.names AS wrong_state
FROM placed p
LEFT JOIN wrong_rows r
  ON r."Year" IS NOT DISTINCT FROM p."Year" AND r."State_Abbr" IS NOT DISTINCT FROM p."State_Abbr"
 AND r."FIPSCode" IS NOT DISTINCT FROM p."FIPSCode" AND r."Jurisdiction_Name" IS NOT DISTINCT FROM p."Jurisdiction_Name"
LEFT JOIN wrong_counties c ON c."Year" = p."Year" AND c.county = p.county_fips_2022
LEFT JOIN wrong_states s ON s."Year" = p."Year" AND s."State_Abbr" = p."State_Abbr"
