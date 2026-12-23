-- Registered and removed voters from the study of states that left ERIC. The registered count is
-- a snapshot: November if there is one, then October, December and the latest other month.
WITH ranked AS (
  SELECT *, code(geo_level) AS level,
         CASE coalesce("Month", 0) WHEN 11 THEN 0 WHEN 10 THEN 1 WHEN 12 THEN 2 ELSE 100 - coalesce("Month", 0) END AS choice
  FROM eric_panel
)
SELECT "Year", county_fips_2022,
       first_value(active_registered ORDER BY choice) FILTER (WHERE active_registered IS NOT NULL) AS eric_panel_active_registered,
       sum(removed_total) AS eric_panel_removed_total,
       first_value(eric_membership_status ORDER BY choice) FILTER (WHERE eric_membership_status IS NOT NULL) AS county_status
FROM ranked
WHERE level = 'county' AND county_fips_2022 IS NOT NULL
GROUP BY "Year", county_fips_2022
