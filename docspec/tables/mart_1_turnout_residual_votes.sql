-- Turnout, registration and blank ballots by state and year.
WITH overseas_national AS (
  SELECT "Year", sum(records) AS records, count(DISTINCT series) AS series
  FROM overseas_survey
  WHERE place = 'NATIONAL_OR_UNSPECIFIED' AND is_voter_survey
  GROUP BY "Year"
), overseas_state AS (
  SELECT "Year", place, sum(records) AS records
  FROM overseas_survey
  WHERE NOT regexp_like(sheet, 'not imputed|pev8_states') AND (series = 'seo') IS NOT TRUE
  GROUP BY "Year", place
), joined AS (
  SELECT s.*,
         u.vep, u.vap, u.total_ballots_counted, u.highest_office_votes, u.vep_turnout_rate,
         u.vap_turnout_rate, u.ineligible_felons_total,
         p.epi_index, p.epi_release_year,
         f.fec_pres_total_votes, f.fec_senate_total_votes, f.fec_house_total_votes,
         f.fec_highest_office_votes, f.margin_pct,
         m.president_votes, m.president_blank, m.president_blank_rate, m.president_margin,
         m.senate_votes, m.senate_blank, m.senate_blank_rate,
         c.matched, c.votes AS county_votes,
         d.total, d.total_pct, d.category, d.black, d.latino,
         n.records AS national_records, n.series AS national_series, o.records AS state_records,
         q.trans_tot_clean, q.retrn_tot_clean, q.count_tot_clean, q.rej_tot_clean,
         q.uocava_return_rate, q.uocava_count_rate, q.uocava_rejection_rate,
         q.uocava_late_rejection_share, q.uocava_signature_rejection_share, q.fpca_rejection_rate,
         q.uocava_structural_quarantine_flag, q.uocava_rate_exceeds_one_flag,
         q.uocava_cross_item_anomaly_count, q.sdr_tot, q.sdr_share_of_turnout,
         q.sdr_election_day_share, q.sdr_non_election_day_share, q.sdr_rate_exceeds_one_flag,
         e.any_error IS TRUE AS any_error,
         e.turnout_error IS TRUE AS turnout_error,
         e.blanks_in_other IS TRUE OR c.blanks_in_other IS TRUE AS blanks_in_other
  FROM state_totals s
  LEFT JOIN uf_vep u ON u."Year" = s."Year" AND u."State_Abbr" = s."State_Abbr"
  LEFT JOIN mit_epi p ON p."Year" = s."Year" AND p."State_Abbr" = s."State_Abbr"
  LEFT JOIN fec_state_summary f ON f."Year" = s."Year" AND f."State_Abbr" = s."State_Abbr"
  LEFT JOIN medsl_state_votes m ON m."Year" = s."Year" AND m."State_Abbr" = s."State_Abbr"
  LEFT JOIN medsl_county_votes c ON c."Year" = s."Year" AND c."State_Abbr" = s."State_Abbr"
  LEFT JOIN felony_disenfranchisement d ON d."Year" = s."Year" AND d."State_Abbr" = s."State_Abbr"
  LEFT JOIN overseas_national n ON n."Year" = s."Year"
  LEFT JOIN overseas_state o ON o."Year" = s."Year" AND o.place = s."State_Abbr"
  LEFT JOIN state_survey_ratios q ON q."Year" = s."Year" AND q."State_Abbr" = s."State_Abbr"
  LEFT JOIN state_errors e ON e."Year" = s."Year" AND e."State_Abbr" = s."State_Abbr"
)
SELECT "Year", "State_Abbr",
       jurisdictions AS eavs_jurisdiction_count,
       counties AS eavs_county_count,
       turnout_tot AS eavs_turnout_tot,
       regist_tot AS eavs_regist_tot,
       regist_actv AS eavs_regist_actv,
       regist_coverage AS eavs_regist_jurisdiction_coverage_share,
       turnout_coverage AS eavs_turnout_jurisdiction_coverage_share,
       "Year" < 2020 AS eavs_is_pre2020_ungated_sum,
       is_turnout_all_zero OR (turnout_tot = 0) IS TRUE AS eavs_turnout_all_zero_flag,
       (regist_tot = 0) IS TRUE AS eavs_regist_all_zero_flag,
       any_error AS has_upstream_errata_flag,
       cvap_est AS eavs_cvap_est,
       registration_rate AS eavs_registration_rate,
       unless(turnout_error, turnout_rate) AS eavs_turnout_rate_registered,
       turnout_rate_coverage_share AS eavs_turnout_rate_coverage_share,
       unless(turnout_error, turnout_rate_cvap) AS eavs_turnout_rate_cvap,
       turnout_rate_cvap_coverage_share AS eavs_turnout_rate_cvap_coverage_share,
       active_registration_rate AS eavs_active_registration_rate,
       active_registration_rate > 1 AS eavs_active_registration_rate_exceeds_one_flag,
       vep AS uf_vep,
       vap AS uf_vap,
       total_ballots_counted AS uf_total_ballots_counted,
       highest_office_votes AS uf_highest_office_votes,
       vep_turnout_rate AS uf_vep_turnout_rate,
       vap_turnout_rate AS uf_vap_turnout_rate,
       ineligible_felons_total AS uf_ineligible_felons_total,
       unless(turnout_error, share(turnout_tot, total_ballots_counted)) AS eavs_vs_uf_ballots_ratio,
       unless(turnout_error, turnout_rate_cvap - vep_turnout_rate) AS eavs_cvap_vs_uf_vep_turnout_gap,
       epi_index AS mit_epi_index,
       epi_release_year AS mit_epi_release_year,
       fec_pres_total_votes, fec_senate_total_votes, fec_house_total_votes, fec_highest_office_votes,
       CASE fec_highest_office_votes WHEN fec_pres_total_votes THEN 'pres'
            WHEN fec_senate_total_votes THEN 'sen' WHEN fec_house_total_votes THEN 'house' END AS fec_highest_office_kind,
       margin_pct AS fec_pres_margin_pct,
       unless(turnout_error, share(turnout_tot, fec_highest_office_votes)) AS eavs_vs_fec_highest_office_ratio,
       unless(turnout_error OR turnout_tot = 0 OR turnout_rate_cvap_coverage_share < 0.95,
              share(turnout_tot - fec_highest_office_votes, turnout_tot)) AS implied_eavs_fec_residual_rate,
       president_votes AS medsl_pres_total_votes,
       president_blank AS medsl_pres_residual_votes,
       president_blank_rate AS medsl_pres_residual_vote_rate,
       president_margin AS medsl_pres_margin_pct,
       senate_votes AS medsl_senate_total_votes,
       senate_blank AS medsl_senate_residual_votes,
       senate_blank_rate AS medsl_senate_residual_vote_rate,
       matched AS medsl_county_matched_jurisdictions,
       county_votes AS medsl_county_pres_total_votes,
       unless(turnout_error OR blanks_in_other, share(turnout_tot, county_votes)) AS eavs_vs_medsl_county_ratio,
       blanks_in_other AS medsl_blanks_folded_into_other_flag,
       total AS felony_disenfranchised_total,
       total_pct AS felony_disenfranchised_pct_vep,
       category AS felony_disenfranchisement_category,
       black AS felony_disenfranchised_black,
       latino AS felony_disenfranchised_latino,
       national_records AS fvap_pevs_national_uocava_records,
       national_series AS fvap_pevs_series_count,
       state_records AS fvap_pevs_state_leo_jurisdictions,
       trans_tot_clean AS eavs_uocava_trans_tot,
       retrn_tot_clean AS eavs_uocava_retrn_tot,
       count_tot_clean AS eavs_uocava_count_tot,
       rej_tot_clean AS eavs_uocava_rej_tot,
       uocava_return_rate AS eavs_uocava_return_rate,
       uocava_count_rate AS eavs_uocava_count_rate,
       uocava_rejection_rate AS eavs_uocava_rejection_rate,
       uocava_late_rejection_share AS eavs_uocava_late_rejection_share,
       uocava_signature_rejection_share AS eavs_uocava_signature_rejection_share,
       fpca_rejection_rate AS eavs_fpca_rejection_rate,
       uocava_structural_quarantine_flag AS eavs_uocava_structural_quarantine_flag,
       uocava_rate_exceeds_one_flag AS eavs_uocava_rate_exceeds_one_flag,
       uocava_cross_item_anomaly_count AS eavs_uocava_cross_item_anomaly_count,
       sdr_tot AS eavs_sdr_tot,
       sdr_share_of_turnout AS eavs_sdr_share_of_turnout,
       sdr_election_day_share AS eavs_sdr_election_day_share,
       sdr_non_election_day_share AS eavs_sdr_non_election_day_share,
       sdr_rate_exceeds_one_flag AS eavs_sdr_rate_exceeds_one_flag,
       has_state_rates,
       -- How many outside sources have something for this state and year.
       CAST(coalesce(vep, total_ballots_counted, vep_turnout_rate) IS NOT NULL AS INT)
         + CAST(epi_index IS NOT NULL AS INT)
         + CAST(coalesce(fec_highest_office_votes, fec_pres_total_votes, fec_senate_total_votes, fec_house_total_votes) IS NOT NULL AS INT)
         + CAST(coalesce(president_votes, senate_votes) IS NOT NULL AS INT)
         + CAST(county_votes IS NOT NULL OR (matched > 0) IS TRUE AS INT)
         + CAST(coalesce(total, total_pct) IS NOT NULL AS INT)
         + CAST(coalesce(national_records, state_records) IS NOT NULL AS INT) AS sources_attached_count
FROM joined
