-- How many voters left each county's roll between two snapshots, and how unusual that is.
-- Gaps between racial groups use only self-reported race, and only groups of 11 or more voters.
WITH transitions AS (
  SELECT *, coalesce("Year", TRY_CAST(left(snapshot_t1_date, 4) AS BIGINT)) AS cycle,
         CAST(TRY_CAST(snapshot_t1_date AS DATE) - TRY_CAST(snapshot_t0_date AS DATE) AS BIGINT) AS days,
         code(stratification_dim) AS split_by, code(status_transition) AS change
  FROM sentinel_transitions
), longest AS (
  SELECT * FROM (
    SELECT *, dense_rank() OVER (PARTITION BY cycle, county_fips_2022
                                 ORDER BY days DESC NULLS LAST, snapshot_t1_date DESC NULLS LAST, snapshot_t0_date DESC NULLS LAST) AS choice
    FROM transitions
    WHERE cycle IS NOT NULL
  ) w
  WHERE choice = 1
), panel AS (
  SELECT cycle, county_fips_2022, max(days) AS days, max(snapshot_t0_date) AS t0, max(snapshot_t1_date) AS t1,
         min(data_license) AS license,
         max(voter_churn_rate) FILTER (WHERE code(cohort_group) = 't0_panel' AND split_by = 'overall'
                                         AND change = 'active_to_removed' AND NOT is_suppressed) AS churn_rate
  FROM longest
  GROUP BY cycle, county_fips_2022
), race_counts AS (
  SELECT cycle, county_fips_2022, code(stratum_value) AS race, sum(voter_count) AS voters,
         coalesce(sum(voter_count) FILTER (WHERE change IN ('active_to_removed', 'inactive_to_removed',
           'active_to_dropped_from_file', 'inactive_to_dropped_from_file')), 0.0) AS removed
  FROM longest
  WHERE code(cohort_group) = 't0_panel' AND split_by = 'self_reported_race'
    AND "State_Abbr" IN ('AL', 'FL', 'LA', 'NC', 'SC')
    AND regexp_like(coalesce(code(race_taxonomy_vintage), ''), 'bisg|birdie|modeled|imputed') IS NOT TRUE
  GROUP BY cycle, county_fips_2022, code(stratum_value)
  HAVING NOT bool_or(is_suppressed) AND count(voter_count) = count(*)
), race_rates AS (
  SELECT cycle, county_fips_2022,
         max(removed / voters) FILTER (WHERE race = 'white') AS white,
         max(removed / voters) FILTER (WHERE race = 'black') AS black,
         max(removed / voters) FILTER (WHERE race = 'hispanic') AS hispanic
  FROM race_counts
  WHERE voters >= 11 AND (removed = 0 OR removed >= 11)
  GROUP BY cycle, county_fips_2022
), gaps AS (
  SELECT cycle, county_fips_2022, (black - white) * 100.0 AS black_gap, (hispanic - white) * 100.0 AS hispanic_gap
  FROM race_rates
  WHERE white IS NOT NULL AND coalesce(black, hispanic) IS NOT NULL
), scores AS (
  SELECT *, coalesce("Year", TRY_CAST(left(snapshot_t1_date, 4) AS BIGINT)) AS cycle,
         coalesce(window_days, interval_days) AS days,
         (code(data_source_tier) = 'sentinel_roll_panel') IS TRUE AS is_panel,
         coalesce(license, CASE WHEN code(data_source_tier) = 'eavs_a12_national' THEN 'EAVS_PUBLIC_DOMAIN' END) AS score_license,
         coalesce(black_vs_white_removal_gap_pp, sentinel_black_vs_white_removal_gap_pp) AS black_gap,
         coalesce(hisp_vs_white_removal_gap_pp, sentinel_hisp_vs_white_removal_gap_pp) AS hispanic_gap,
         CASE WHEN code(race_disparity_source) = 'self_reported' THEN 'self_reported'
              WHEN birdie_gate_passed THEN 'birdie_validated'
              WHEN coalesce(black_vs_white_removal_gap_pp, sentinel_black_vs_white_removal_gap_pp,
                            hisp_vs_white_removal_gap_pp, sentinel_hisp_vs_white_removal_gap_pp) IS NOT NULL
                   OR race_disparity_source IS NOT NULL THEN 'suppressed_kill_gate' END AS race_source
  FROM sentinel_scores
), best_scores AS (
  SELECT * FROM (
    SELECT *, row_number() OVER (PARTITION BY cycle, county_fips_2022
                                 ORDER BY is_panel DESC, days DESC NULLS LAST, coalesce(snapshot_t1_date, '') DESC,
                                          coalesce(snapshot_t0_date, '') DESC) AS choice
    FROM scores
    WHERE cycle IS NOT NULL
  ) s
  WHERE choice = 1
)
SELECT s.cycle AS "Year", s.county_fips_2022,
       coalesce(s.observed_removal_rate, s.voter_churn_rate, CASE WHEN s.is_panel THEN p.churn_rate END) AS voter_churn_rate,
       coalesce(s.expected_demographic_churn_rate, s.expected_churn_rate) AS sentinel_expected_churn_rate,
       s.eb_posterior_churn_rate AS sentinel_eb_posterior_churn_rate,
       coalesce(s.excess_churn_zscore, s.sentinel_churn_anomaly_z) AS sentinel_churn_anomaly_z,
       s.nmf_reconstruction_residual AS sentinel_nmf_residual,
       CASE WHEN coalesce(s.excess_churn_zscore, s.sentinel_churn_anomaly_z) IS NOT NULL
            THEN s.is_churn_anomaly_flag END AS sentinel_churn_anomaly_flag,
       s.data_source_tier AS sentinel_data_source_tier,
       s.eric_status AS sentinel_eric_status,
       coalesce(s.days, CASE WHEN s.is_panel THEN p.days END) AS sentinel_interval_days,
       coalesce(s.snapshot_t0_date, CASE WHEN s.is_panel THEN p.t0 END) AS sentinel_snapshot_t0_date,
       coalesce(s.snapshot_t1_date, CASE WHEN s.is_panel THEN p.t1 END) AS sentinel_snapshot_t1_date,
       CASE WHEN s.race_source IS DISTINCT FROM 'suppressed_kill_gate'
            THEN coalesce(CASE WHEN s.race_source IS NOT NULL THEN s.black_gap END, g.black_gap) END AS sentinel_black_vs_white_removal_gap_pp,
       CASE WHEN s.race_source IS DISTINCT FROM 'suppressed_kill_gate'
            THEN coalesce(CASE WHEN s.race_source IS NOT NULL THEN s.hispanic_gap END, g.hispanic_gap) END AS sentinel_hisp_vs_white_removal_gap_pp,
       coalesce(s.race_source, CASE WHEN g.cycle IS NOT NULL THEN 'self_reported' END) AS sentinel_race_disparity_source,
       coalesce(s.score_license, CASE WHEN s.is_panel THEN p.license END) AS sentinel_source_license
FROM best_scores s
LEFT JOIN panel p ON p.cycle = s.cycle AND p.county_fips_2022 = s.county_fips_2022
LEFT JOIN gaps g ON g.cycle = s.cycle AND g.county_fips_2022 = s.county_fips_2022
UNION ALL
-- Without any scores, show what the snapshots alone say.
SELECT p.cycle, p.county_fips_2022, p.churn_rate, NULL, NULL, NULL, NULL, NULL, 'sentinel_roll_panel', NULL,
       p.days, p.t0, p.t1, g.black_gap, g.hispanic_gap, CASE WHEN g.cycle IS NOT NULL THEN 'self_reported' END, p.license
FROM panel p
LEFT JOIN gaps g ON g.cycle = p.cycle AND g.county_fips_2022 = p.county_fips_2022
WHERE NOT EXISTS (SELECT 1 FROM best_scores)
