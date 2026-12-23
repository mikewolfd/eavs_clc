-- Postal and storm risk for mail ballots. The predicted rate is shown only when the model passed
-- its own test.
SELECT "Year", county_fips_2022, postal_delay_risk_tier, usps_sdc_active_flag, usps_mpfr_lpc_affected_flag, usps_suspended_po_count,
       CASE WHEN code(noaa_ev_storm_exposure_tier) NOT IN ('nan', '<na>', 'null') THEN code(noaa_ev_storm_exposure_tier) END AS noaa_ev_storm_exposure_tier,
       late_risk_model_kill_gate_passed AS mail_late_risk_kill_gate_passed,
       CASE WHEN late_risk_model_kill_gate_passed AND NOT national_late_imputation_killed
            THEN coalesce(predicted_late_rejection_rate, predicted_late_rej_share, mail_predicted_late_rate) END AS mail_predicted_late_rate
FROM (
  SELECT *, row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY
           CASE code(return_channel_scope) WHEN 'mail_only_excl_dropbox_uocava' THEN 1
                WHEN 'all_absentee_county_agg' THEN 2 WHEN 'eavs_usps_only' THEN 3 ELSE 9 END) AS choice
  FROM mail_lifecycle_late_risk
  WHERE code(election_id) LIKE '%\_general'
) r
WHERE choice = 1
