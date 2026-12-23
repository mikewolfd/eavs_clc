SELECT c."Year", c.state AS "State_Abbr", c.county AS county_fips_2022,
  CASE WHEN c.county_2020 IS NULL AND c.county NOT IN ('09110','09120','09130','09140','09150','09160','09170','09180','09190')
       THEN c.county ELSE c.county_2020 END AS county_fips_2020,
  c.n AS eavs_jurisdiction_count,
  c.partial_intra OR c.dropped_share > 0 OR c.excluded AS is_partial_county_reporting,
  c.dropped_share AS dropped_muni_voter_share,
  CASE WHEN c.dropped_share >= 0.05 THEN 'partial_dropped_mcds_material' WHEN c.dropped_share > 0 THEN 'partial_dropped_mcds_minor'
       WHEN c.partial_intra OR c.excluded THEN 'partial_intra_county' ELSE 'complete' END AS county_rollup_completeness_tier,
  c.has_errata AS has_upstream_errata_flag, c.grain AS geo_reporting_grain,
  c.grain = 'municipality' AS is_statistical_county_rollup, CAST(0 AS DOUBLE) AS excluded_errata_voter_share,
  c.sent AS eavs_mail_trans_tot, c.ret AS eavs_mail_ret, c.cnt AS eavs_mail_count, CAST(c.rej AS BIGINT) AS eavs_mail_rej_tot,
  c.rej_late AS eavs_mail_rej_late, c.rej_nosig AS eavs_mail_rej_novotersign, c.rej_nomatch AS eavs_mail_rej_nomatchsign,
  c.cure_tot AS eavs_mail_cure_tot, c.cure_cnt AS eavs_mail_cure_count, c.cure_rej AS eavs_mail_cure_rej,
  CASE WHEN NOT c.return_bad THEN c.return_rate END AS eavs_mail_return_rate,
  CASE WHEN NOT c.rejection_bad AND NOT c.zero_state THEN c.rejection_rate END AS eavs_mail_rejection_rate,
  c.cure_success_rate AS eavs_mail_cure_success_rate, c.cure_rejection_rate AS eavs_mail_cure_rejection_rate,
  c.cure_rate AS eavs_mail_cure_rate, c.cured_share AS eavs_cured_share_of_returned_mail,
  s.success_rate AS state_mail_cure_success_rate, s.rejection_rate AS state_mail_cure_rejection_rate,
  s.cured_share AS state_cured_share_of_returned_mail,
  CASE WHEN s.state IS NOT NULL THEN coalesce(s.success_rate, 0.0) + coalesce(s.rejection_rate, 0.0) > 1.000000001 END
    AS state_mail_cure_share_sum_exceeds_one_flag,
  CASE WHEN NOT c.return_bad THEN c.unret END AS eavs_unreturned_mail_count,
  CASE WHEN NOT c.return_bad THEN 1.0 - c.return_rate END AS eavs_unreturned_mail_rate,
  -- the state files behind the next eleven columns are not public
  CAST(NULL AS DOUBLE) AS state_admin_mail_sent, CAST(NULL AS DOUBLE) AS state_admin_mail_returned,
  CAST(NULL AS DOUBLE) AS state_admin_mail_accepted, CAST(NULL AS DOUBLE) AS state_admin_mail_rejected,
  CAST(NULL AS DOUBLE) AS state_admin_mail_cured, CAST(NULL AS DOUBLE) AS state_admin_mail_rejection_rate,
  CAST(NULL AS DOUBLE) AS state_admin_mail_cure_success_rate, CAST(NULL AS VARCHAR) AS state_admin_mail_source,
  CAST(NULL AS VARCHAR) AS state_admin_mail_channel, CAST(NULL AS BOOLEAN) AS state_admin_mail_conservation_bad_flag,
  false AS has_state_admin_mail_detail,
  u.on_time AS usps_spm_on_time_pct, u.on_time_plus1 AS usps_spm_on_time_plus1_pct, u.days AS usps_spm_avg_days_to_deliver,
  u.zcta3_count AS usps_spm_zcta3_count, u.county IS NOT NULL AS usps_spm_bridged_flag,
  CASE WHEN NOT c.return_bad AND (c.cnt + c.rej > c.ret) IS NOT TRUE THEN c.unret + c.rej END AS estimated_unreturned_plus_rejected_mail,
  CASE WHEN NOT c.return_bad AND (c.cnt + c.rej > c.ret) IS NOT TRUE AND c.unret + c.rej IS NOT NULL
       THEN (c.sent > 0) IS TRUE OR (c.ret > 0) IS TRUE OR (c.rej > 0) IS TRUE END AS lost_votes_understate_caveat_flag,
  f.channel AS mail_funnel_channel, f.requested AS mail_funnel_requested_count, f.sent AS mail_funnel_sent_count,
  f.ret AS mail_funnel_returned_count, f.acc AS mail_funnel_accepted_count, f.acc_gt_ret AS mail_funnel_accepted_gt_returned_flag,
  f.late AS mail_funnel_rejected_late_count, f.cured AS mail_funnel_cured_count, f.unreturned_rate AS mail_funnel_unreturned_rate,
  f.late_rate AS mail_funnel_late_rejection_rate,
  u.em_on_time AS usps_spm_election_mail_ontime_pct, u.em_days AS usps_spm_election_mail_days_mean,
  coalesce(l.sdc OR l.mpfr, u.has_mod) AS usps_mod_has_sdc_or_mpfr,
  l.tier AS postal_delay_risk_tier, l.sdc AS usps_sdc_active_flag, l.mpfr AS usps_mpfr_lpc_affected_flag,
  l.suspended_po AS usps_suspended_po_count, l.storm AS noaa_ev_storm_exposure_tier,
  l.gate_passed AS mail_late_risk_kill_gate_passed, l.predicted AS mail_predicted_late_rate,
  o.rto_gt50mi_res_share AS usps_rto_gt50mi_share, o.is_rto_gt50mi_majority_county AS usps_rto_majority_gt50mi_flag,
  o.res_weighted_dist_to_hub_miles AS usps_rto_mean_hub_distance_miles, trim(o.imb_probe_sampling_stratum) AS usps_rto_imb_probe_stratum,
  w.cure AS lif_mail_cure_flag, w.deadline AS lif_mail_receipt_deadline_kind, w.all_mail AS lif_all_mail_voting_flag,
  w.excuse AS lif_mail_excuse_required_flag
FROM checked c
LEFT JOIN state_cure s ON s."Year" = c."Year" AND s.state = c.state
LEFT JOIN usps u ON u."Year" = c."Year" AND u.county = c.county
LEFT JOIN funnel f ON f."Year" = c."Year" AND f.county = c.county
LEFT JOIN late_risk l ON l."Year" = c."Year" AND l.county = c.county
LEFT JOIN usps_rto o ON c."Year" >= 2026 AND o.county_fips_2022 = c.county
LEFT JOIN law w ON w."Year" = c."Year" AND w.state = c.state
