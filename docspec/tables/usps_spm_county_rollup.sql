-- Weekly Postal Service delivery scores by county. A three-digit ZIP area counts by how much of the
-- county's addresses it holds.
WITH areas AS (
  SELECT county_fips_2022, left(lpad(zip5, 5, '0'), 3) AS zip3, sum(coalesce(res_ratio, 0.0)) AS homes, sum(coalesce(tot_ratio, 0.0)) AS addresses
  FROM hud_county_zip
  WHERE left(county_fips_2022, 2) <> '00'
  GROUP BY county_fips_2022, left(lpad(zip5, 5, '0'), 3)
), weights AS (
  -- A county with no homes is weighted by all of its addresses.
  SELECT county_fips_2022, zip3, CASE WHEN sum(homes) OVER (PARTITION BY county_fips_2022) > 0 THEN homes ELSE addresses END AS weight
  FROM areas
), scores AS (
  SELECT s.*, w.county_fips_2022,
         CASE WHEN sum(w.weight) OVER (PARTITION BY s."Year", s.week, s.rptg_start_date, s.rptg_end_date, s.mail_class, w.county_fips_2022) > 0
              THEN w.weight ELSE 1.0 END AS weight
  FROM usps_spm_zcta3 s
  JOIN weights w ON w.zip3 = s.zcta3
), counties AS (
  SELECT "Year", week, rptg_start_date, rptg_end_date, county_fips_2022, mail_class, count(DISTINCT zcta3) AS zcta3_count,
         sum(CASE WHEN geo_widened_flag THEN 0.0 ELSE weight END) / sum(weight) AS native,
         share(sum(CASE WHEN low_volume_ind THEN weight ELSE 0.0 END) FILTER (WHERE low_volume_ind IS NOT NULL), sum(weight) FILTER (WHERE low_volume_ind IS NOT NULL)) AS low_volume,
         share(sum(weight * on_time_pct), sum(weight) FILTER (WHERE on_time_pct IS NOT NULL)) AS on_time,
         share(sum(weight * on_time_plus1_pct), sum(weight) FILTER (WHERE on_time_plus1_pct IS NOT NULL)) AS on_time_plus1,
         share(sum(weight * avg_days_to_deliver), sum(weight) FILTER (WHERE avg_days_to_deliver IS NOT NULL)) AS days
  FROM scores
  GROUP BY "Year", week, rptg_start_date, rptg_end_date, county_fips_2022, mail_class
), sites AS (
  SELECT county_fips_2022,
         count(*) FILTER (WHERE facility_type = 'Post Office' AND status = 'Suspended') AS suspended,
         count(*) FILTER (WHERE facility_type = 'S&DC') AS sorting,
         count(*) FILTER (WHERE facility_type = 'SCF_PDC') AS plants,
         count(*) FILTER (WHERE facility_type = 'MPFR_LPC') AS downsized,
         count(*) FILTER (WHERE facility_type IN ('S&DC', 'MPFR_LPC', 'LPC')) > 0 AS is_changed
  FROM usps_modernization_facilities
  GROUP BY county_fips_2022
)
SELECT c."Year", c.week, c.rptg_start_date, c.rptg_end_date, c.county_fips_2022, c.mail_class, c.zcta3_count,
       round(c.native, 6) AS native_zcta3_weight_share, round(c.low_volume, 6) AS low_volume_weight_share,
       round(c.on_time, 6) AS weighted_on_time_pct, round(c.on_time_plus1, 6) AS weighted_on_time_plus1_pct,
       round(c.days, 6) AS weighted_avg_days_to_deliver,
       coalesce(s.suspended, 0) AS usps_mod_suspended_po_count, coalesce(s.sorting, 0) AS usps_mod_active_sdc_count,
       coalesce(s.plants, 0) AS usps_mod_active_scf_count, coalesce(s.downsized, 0) AS usps_mod_mpfr_lpc_count,
       coalesce(s.is_changed, false) AS usps_mod_has_sdc_or_mpfr
FROM counties c
LEFT JOIN sites s ON s.county_fips_2022 = c.county_fips_2022
