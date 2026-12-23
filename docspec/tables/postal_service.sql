-- How often mail arrived on time in each county in the four weeks around the election. Election
-- mail comes first, then first-class mail. Counties without their own scores get the average of
-- the postal areas they overlap.
WITH weeks AS (
  SELECT *, bool_or(near_election) OVER (PARTITION BY "Year") AS year_has_election_weeks
  FROM (
    SELECT *, coalesce(regexp_like(upper(week), 'W4[1-4]$'), false) AS near_election, code(mail_class) = 'election_mail' AS is_election_mail
    FROM usps_spm_county_rollup
  ) u
), scores AS (
  SELECT "Year", county_fips_2022, max(zcta3_count) AS areas,
         CASE WHEN "Year" >= 2026 THEN CASE WHEN bool_or(usps_mod_has_sdc_or_mpfr) THEN true
              WHEN count(usps_mod_has_sdc_or_mpfr) = count(*) THEN false END END AS has_new_plant,
         avg(weighted_on_time_pct) FILTER (WHERE is_election_mail) AS election_on_time,
         avg(weighted_on_time_plus1_pct) FILTER (WHERE is_election_mail) AS election_on_time_plus1,
         avg(weighted_avg_days_to_deliver) FILTER (WHERE is_election_mail) AS election_days,
         avg(weighted_on_time_pct) FILTER (WHERE is_election_mail IS NOT TRUE) AS other_on_time,
         avg(weighted_on_time_plus1_pct) FILTER (WHERE is_election_mail IS NOT TRUE) AS other_on_time_plus1,
         avg(weighted_avg_days_to_deliver) FILTER (WHERE is_election_mail IS NOT TRUE) AS other_days
  FROM weeks
  WHERE near_election OR NOT year_has_election_weeks
  GROUP BY "Year", county_fips_2022
), area_scores AS (
  SELECT "Year", zcta3, avg(on_time_pct) AS on_time, avg(on_time_plus1_pct) AS on_time_plus1, avg(avg_days_to_deliver) AS days
  FROM (
    SELECT *, code(mail_class) = 'election_mail' AS is_election_mail, bool_or(code(mail_class) = 'election_mail') OVER (PARTITION BY "Year") AS year_has_election_mail
    FROM usps_spm
  ) u
  WHERE regexp_like(zcta3, '^\d{3}$') AND (is_election_mail OR year_has_election_mail IS NOT TRUE)
  GROUP BY "Year", zcta3
), areas AS (
  SELECT zcta3, county_fips_2022,
         CASE WHEN sum(greatest(coalesce(res_ratio, 0.0), 0.0)) OVER (PARTITION BY county_fips_2022) > 0 THEN res_ratio ELSE tot_ratio END AS w
  FROM (
    SELECT *, row_number() OVER (PARTITION BY zcta3, county_fips_2022 ORDER BY year DESC NULLS LAST, quarter DESC NULLS LAST) AS choice
    FROM hud_zcta3_county
  ) z
  WHERE choice = 1
), averaged AS (
  SELECT s."Year", a.county_fips_2022, count(DISTINCT s.zcta3) AS areas,
         sum(s.on_time * a.w) / sum(a.w) FILTER (WHERE s.on_time IS NOT NULL) AS on_time,
         sum(s.on_time_plus1 * a.w) / sum(a.w) FILTER (WHERE s.on_time_plus1 IS NOT NULL) AS on_time_plus1,
         sum(s.days * a.w) / sum(a.w) FILTER (WHERE s.days IS NOT NULL) AS days
  FROM area_scores s
  JOIN areas a ON a.zcta3 = s.zcta3
  LEFT ANTI JOIN scores c ON c."Year" = s."Year" AND c.county_fips_2022 = a.county_fips_2022
  WHERE a.w > 0
  GROUP BY s."Year", a.county_fips_2022
)
SELECT "Year", county_fips_2022, areas AS usps_spm_zcta3_count, has_new_plant,
       election_on_time AS usps_spm_election_mail_ontime_pct, election_days AS usps_spm_election_mail_days_mean,
       coalesce(election_on_time, other_on_time) AS usps_spm_on_time_pct,
       coalesce(election_on_time_plus1, other_on_time_plus1) AS usps_spm_on_time_plus1_pct,
       coalesce(election_days, other_days) AS usps_spm_avg_days_to_deliver
FROM scores
UNION ALL
SELECT "Year", county_fips_2022, areas, NULL, on_time AS election_on_time, days AS election_days, on_time, on_time_plus1, days
FROM averaged
