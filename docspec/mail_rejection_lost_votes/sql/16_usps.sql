-- USPS on-time scores for the four weeks around the election. Election mail wins over first class.
-- Each class has one row a week. Adding the weeks in order keeps the last decimal the same every run.
WITH w AS (
  SELECT *, right(upper(trim(week)), 3) AS wk, code(mail_class) = 'election_mail' AS em FROM usps_spm_county_rollup
), c AS (
  SELECT "Year", county_fips_2022 AS county, em, max(zcta3_count) AS zcta3_count, bool_or(usps_mod_has_sdc_or_mpfr) AS any_mod,
         count(usps_mod_has_sdc_or_mpfr) = count(*) AS all_known,
         four_week_mean(max(weighted_on_time_pct) FILTER (WHERE wk = 'W41'),
                        max(weighted_on_time_pct) FILTER (WHERE wk = 'W42'),
                        max(weighted_on_time_pct) FILTER (WHERE wk = 'W43'),
                        max(weighted_on_time_pct) FILTER (WHERE wk = 'W44')) AS on_time,
         four_week_mean(max(weighted_on_time_plus1_pct) FILTER (WHERE wk = 'W41'),
                        max(weighted_on_time_plus1_pct) FILTER (WHERE wk = 'W42'),
                        max(weighted_on_time_plus1_pct) FILTER (WHERE wk = 'W43'),
                        max(weighted_on_time_plus1_pct) FILTER (WHERE wk = 'W44')) AS on_time_plus1,
         four_week_mean(max(weighted_avg_days_to_deliver) FILTER (WHERE wk = 'W41'),
                        max(weighted_avg_days_to_deliver) FILTER (WHERE wk = 'W42'),
                        max(weighted_avg_days_to_deliver) FILTER (WHERE wk = 'W43'),
                        max(weighted_avg_days_to_deliver) FILTER (WHERE wk = 'W44')) AS days
  FROM w WHERE wk IN ('W41', 'W42', 'W43', 'W44')
  GROUP BY "Year", county_fips_2022, em
)
SELECT "Year", county, max(zcta3_count) AS zcta3_count,
       CASE WHEN "Year" < 2026 THEN NULL WHEN bool_or(any_mod) THEN true WHEN bool_and(all_known) THEN false END AS has_mod,
       max(on_time) FILTER (WHERE em) AS em_on_time, max(days) FILTER (WHERE em) AS em_days,
       coalesce(max(on_time) FILTER (WHERE em), max(on_time) FILTER (WHERE NOT em)) AS on_time,
       coalesce(max(on_time_plus1) FILTER (WHERE em), max(on_time_plus1) FILTER (WHERE NOT em)) AS on_time_plus1,
       coalesce(max(days) FILTER (WHERE em), max(days) FILTER (WHERE NOT em)) AS days
FROM c GROUP BY "Year", county
