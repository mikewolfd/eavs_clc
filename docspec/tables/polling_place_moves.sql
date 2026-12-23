-- How many polling places each county closed, and how many precincts moved, between the elections
-- from 2012 to 2020 in the Center for Public Integrity's list.
WITH names AS (
  SELECT "State_Abbr", county_key("Jurisdiction_Name") AS name, min(county_fips_2022) AS county_fips_2022
  FROM jurisdictions
  WHERE "Year" = 2024 AND county_fips_2020 IS NOT NULL AND county_fips_2022 IS NOT NULL
  GROUP BY "State_Abbr", county_key("Jurisdiction_Name")
  HAVING count(DISTINCT county_fips_2022) = 1
), zips AS (
  SELECT h.zip5, d."State_Abbr", h.county_fips_2022, row_number() OVER (PARTITION BY h.zip5 ORDER BY h.homes DESC, h.county_fips_2022) AS place
  FROM (SELECT lpad(zip5, 5, '0') AS zip5, county_fips_2022, sum(res_ratio) AS homes FROM hud_zip_county WHERE res_ratio > 0 GROUP BY 1, 2) h
  JOIN dim_state d ON d.state_fips = left(h.county_fips_2022, 2)
), listed AS (
  SELECT *, lpad(nullif(regexp_replace(regexp_replace(facility_zip, '\.0$', ''), '\D', '', 'g'), ''), greatest(5, length(regexp_replace(regexp_replace(facility_zip, '\.0$', ''), '\D', '', 'g'))), '0') AS digits,
         lower(coalesce(facility_name, '')) AS site, lower(coalesce(facility_street_address, '')) AS street, lower(precinct_id) AS precinct
  FROM publici_sites
), placed AS (
  -- The county's name decides. The ZIP code is only used where the name is missing or shared.
  SELECT l."Year", coalesce(n.county_fips_2022, z.county_fips_2022) AS county_fips_2022, l.precinct, l.zip5,
         concat(site, '|', street, '|', l.zip5) AS site_key, concat(CASE WHEN street <> '' THEN street ELSE site END, '|', l.zip5) AS address
  FROM (SELECT *, CASE WHEN length(digits) = 5 THEN digits END AS zip5 FROM listed) l
  LEFT JOIN names n ON n."State_Abbr" = l."State_Abbr" AND n.name = county_key(coalesce(l.county_name, l.jurisdiction_name))
  LEFT JOIN zips z ON z.zip5 = l.zip5 AND z.place = 1 AND z."State_Abbr" = l."State_Abbr"
  WHERE coalesce(n.county_fips_2022, z.county_fips_2022) IS NOT NULL
), counts AS (
  SELECT "Year", county_fips_2022, CAST(count(DISTINCT site_key) AS DOUBLE) AS sites,
         CASE WHEN count(precinct) >= 0.8 * count(*) THEN CAST(count(DISTINCT precinct) AS DOUBLE) / count(DISTINCT site_key) END AS precincts_per_site
  FROM placed
  GROUP BY "Year", county_fips_2022
), elections AS (
  SELECT *, lag("Year") OVER years AS year_before, lag(sites) OVER years AS sites_before, lag(precincts_per_site) OVER years AS per_site_before,
         row_number() OVER (PARTITION BY county_fips_2022 ORDER BY "Year" DESC) AS place
  FROM counts
  WINDOW years AS (PARTITION BY county_fips_2022 ORDER BY "Year")
), precincts AS (
  -- Some precincts have several addresses. One has moved only if none of them stayed.
  SELECT "Year", county_fips_2022, precinct, array_agg(DISTINCT address) AS addresses, array_agg(DISTINCT zip5) FILTER (WHERE zip5 IS NOT NULL) AS zips
  FROM placed
  WHERE precinct IS NOT NULL
  GROUP BY "Year", county_fips_2022, precinct
), moves AS (
  SELECT e."Year", e.county_fips_2022, CASE WHEN count(*) >= 3 THEN avg(CASE WHEN array_has_any(a.addresses, b.addresses) THEN 0.0 ELSE 1.0 END) END AS moved,
         CASE WHEN count(array_has_any(a.zips, b.zips)) >= 3 THEN avg(CASE WHEN array_has_any(a.zips, b.zips) THEN 0.0 WHEN NOT array_has_any(a.zips, b.zips) THEN 1.0 END) END AS zip_changed
  FROM elections e
  JOIN precincts a ON a.county_fips_2022 = e.county_fips_2022 AND a."Year" = e."Year"
  JOIN precincts b ON b.county_fips_2022 = e.county_fips_2022 AND b."Year" = e.year_before AND b.precinct = a.precinct
  GROUP BY e."Year", e.county_fips_2022
)
SELECT e.county_fips_2022, count(*) AS elections, max(e.sites) FILTER (WHERE e.place = 1) AS latest_sites,
       max(greatest(0.0, 100.0 * (sites_before - sites) / sites_before)) FILTER (WHERE sites_before >= 2) AS sites_closed_pct,
       max(100.0 * (precincts_per_site - per_site_before) / per_site_before) FILTER (WHERE per_site_before > 0) AS precincts_per_site_jump_pct,
       max(100.0 * (sites_before / sites - 1.0)) FILTER (WHERE sites_before >= 2) AS load_jump_pct,
       max(sqrt(s.area_sqmi / (pi() * sites)) - sqrt(s.area_sqmi / (pi() * sites_before))) FILTER (WHERE sites_before >= 2 AND sites < sites_before AND s.area_sqmi > 0) AS radius_jump_miles,
       max(m.moved) AS precincts_moved_share, max(m.zip_changed) AS precincts_zip_changed_share
FROM elections e
LEFT JOIN cdc_svi s ON s.county_fips_2022 = e.county_fips_2022
LEFT JOIN moves m ON m.county_fips_2022 = e.county_fips_2022 AND m."Year" = e."Year"
GROUP BY e.county_fips_2022
