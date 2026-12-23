-- Survey rates and ballot records by congressional district.
WITH rates AS (
  SELECT r.*, s."State_Abbr", CASE WHEN p.join_level IS NOT NULL THEN 'PASS' WHEN r."Year" = 2024 THEN nullif(q.status, 'PASS') END AS qa_status,
         p.* EXCEPT ("Year", congress, cd_geoid, weight_basis), p.weight_basis AS spine_basis,
         p.join_level = 'block_to_cd_direct' OR (p.is_covered AND NOT r.has_split_counties) AS is_exact
  FROM district_rates r
  JOIN dim_state s ON s.state_fips = left(r.cd_geoid, 2)
  LEFT JOIN district_precincts p ON p."Year" = r."Year" AND p.congress = r.congress AND p.cd_geoid = r.cd_geoid
  LEFT JOIN precinct_quality q ON q."State_Abbr" = s."State_Abbr"
), rows AS (
  SELECT "Year", congress, cd_geoid, "State_Abbr", metric_name, aggregation_mode, weight_basis, n_counties_total, n_unsplit_counties, n_split_counties,
         exact_share, has_split_counties, requires_manski_bounds, cd_metric_lower, cd_metric_weighted_est, cd_metric_upper, manski_bound_width,
         cd_denom_weighted_est, cd_metric_point_safe, cd_aggregation_grain, vcu_unit_count, das_small_area_risk_flag,
         CAST(NULL AS DOUBLE) AS cvr_ballot_contest_evaluations, CAST(NULL AS DOUBLE) AS cvr_undervotes, CAST(NULL AS DOUBLE) AS cvr_overvotes,
         CAST(NULL AS DOUBLE) AS cvr_residual_votes, CAST(NULL AS DOUBLE) AS cvr_residual_vote_rate, CAST(NULL AS DOUBLE) AS cvr_observed_vap_share,
         CAST(NULL AS DOUBLE) AS cvr_rcv_ballots_cast, CAST(NULL AS DOUBLE) AS cvr_rcv_exhausted_ballots, CAST(NULL AS DOUBLE) AS cvr_rcv_exhaustion_rate,
         CAST(NULL AS VARCHAR) AS cvr_sources, CAST(NULL AS VARCHAR) AS cvr_contest_scope,
         CASE WHEN is_exact THEN join_level WHEN join_level IS NOT NULL THEN 'county_split_masked' WHEN qa_status = 'WARN_DRIFT' THEN 'qa_warn_drift_masked'
              WHEN qa_status = 'GATED' THEN 'qa_gated_masked' END AS precinct_spine_join_level,
         spine_basis AS precinct_spine_weight_basis, CASE WHEN is_exact THEN precincts END AS precinct_spine_canonical_count,
         CASE WHEN is_exact THEN votes END AS precinct_spine_geographic_votes,
         CASE WHEN is_exact THEN share(other_votes, votes + other_votes) END AS precinct_spine_nongeo_vote_share,
         CASE WHEN is_exact THEN adults END AS precinct_spine_block_vap_2020,
         CASE WHEN is_exact THEN share(small_precincts, precincts) END AS precinct_spine_das_small_area_share,
         race_vintage AS precinct_spine_race_taxonomy_vintage, qa_status AS precinct_spine_qa_status
  FROM rates
  UNION ALL
  SELECT b."Year", b.congress, b.cd_geoid, s."State_Abbr", metric_name, aggregation_mode, weight_basis, n_counties_total, n_unsplit_counties, n_split_counties,
         exact_share, has_split_counties, requires_manski_bounds, NULL, NULL, NULL, NULL, NULL, NULL, cd_aggregation_grain, NULL, NULL,
         cvr_ballot_contest_evaluations, cvr_undervotes, cvr_overvotes, cvr_residual_votes, cvr_residual_vote_rate, cvr_observed_vap_share,
         cvr_rcv_ballots_cast, cvr_rcv_exhausted_ballots, cvr_rcv_exhaustion_rate, cvr_sources, cvr_contest_scope, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
  FROM district_ballot_records b
  JOIN dim_state s ON s.state_fips = left(b.cd_geoid, 2)
)
-- The 118th Congress was elected in 2022, the 119th in 2024 and the 120th in 2026.
SELECT *, cvr_sources IS NOT NULL AS has_cvr_forensics, congress >= 118 AND "Year" < 2 * congress + 1786 AS is_retrojected_boundary,
       congress >= 118 AND "Year" BETWEEN 2 * congress + 1786 AND 2 * congress + 1787 AS is_active_congress_boundary
FROM rows
