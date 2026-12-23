-- Postal and storm risk. The predicted rate stays empty unless the model passed its own test.
SELECT "Year", county, tier, sdc, mpfr, suspended_po, storm, gate_passed, predicted
FROM (
  SELECT "Year", county_fips_2022 AS county, trim(postal_delay_risk_tier) AS tier, usps_sdc_active_flag AS sdc,
         usps_mpfr_lpc_affected_flag AS mpfr, usps_suspended_po_count AS suspended_po,
         code(noaa_ev_storm_exposure_tier) AS storm, late_risk_model_kill_gate_passed AS gate_passed,
         CASE WHEN national_late_imputation_killed IS NOT TRUE AND late_risk_model_kill_gate_passed
              THEN coalesce(predicted_late_rejection_rate, predicted_late_rej_share) END AS predicted,
         row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY
           CASE code(return_channel_scope) WHEN 'mail_only_excl_dropbox_uocava' THEN 1
                WHEN 'all_absentee_county_agg' THEN 2 WHEN 'eavs_usps_only' THEN 3 ELSE 9 END) AS rn
  FROM mail_lifecycle_late_risk
) l WHERE rn = 1
