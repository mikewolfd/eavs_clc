-- Federal disaster declarations and severe storms per county and year. In a year that the
-- disaster file covers, a county it doesn't list had none.
WITH versions AS (
  SELECT DISTINCT "Year", "State_Abbr", county_fips_2020, county_fips_2022 FROM county_rows WHERE county_fips_2020 IS NOT NULL
), declarations AS (
  SELECT *, coalesce("Year", TRY_CAST(left(incident_begin_date, 4) AS BIGINT), TRY_CAST(left(declaration_date, 4) AS BIGINT)) AS year
  FROM fema_declarations
), declared AS (
  SELECT v."Year", v.county_fips_2022, count(DISTINCT d.disaster_number) AS disasters
  FROM versions v
  JOIN declarations d ON d.year = v."Year" AND d.county_fips_2020 = v.county_fips_2020
  WHERE NOT d.is_tribal_noncounty_declaration
  GROUP BY v."Year", v.county_fips_2022
), storms AS (
  SELECT v."Year", v.county_fips_2022, max(n.storm_event_count) AS noaa_storm_event_count,
         max(n.election_day_event_count) AS noaa_election_day_event_count,
         max(n.severe_storm_event_count) AS noaa_severe_storm_event_count,
         max(n.damage_property_usd) AS noaa_damage_property_usd
  FROM versions v
  JOIN noaa_storms n ON n."Year" = v."Year" AND n.county_fips_2020 = v.county_fips_2020
  GROUP BY v."Year", v.county_fips_2022
), years AS (
  SELECT DISTINCT year FROM declarations WHERE year IS NOT NULL
), tribes AS (
  SELECT DISTINCT year, "State_Abbr" FROM declarations
  WHERE is_tribal_noncounty_declaration OR state_has_tribal_noncounty_declaration
)
SELECT c."Year", c."State_Abbr", c.county_fips_2022,
       CASE WHEN y.year IS NOT NULL THEN coalesce(d.disasters, 0) END AS fema_disaster_count,
       CASE WHEN y.year IS NOT NULL THEN coalesce(d.disasters, 0) > 0 END AS fema_has_pre_election_dr,
       CASE WHEN y.year IS NOT NULL THEN t.year IS NOT NULL END AS fema_state_has_tribal_decl,
       n.* EXCEPT ("Year", county_fips_2022)
FROM (SELECT DISTINCT "Year", "State_Abbr", county_fips_2022 FROM county_rows) c
LEFT JOIN years y ON y.year = c."Year"
LEFT JOIN tribes t ON t.year = c."Year" AND t."State_Abbr" = c."State_Abbr"
LEFT JOIN declared d ON d."Year" = c."Year" AND d.county_fips_2022 = c.county_fips_2022
LEFT JOIN storms n ON n."Year" = c."Year" AND n.county_fips_2022 = c.county_fips_2022
