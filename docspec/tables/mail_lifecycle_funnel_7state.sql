-- How many mail ballots reached each step, from request to count, by county and election in the
-- seven states that publish it.
WITH steps AS (
  -- Where a state doesn't count the ballots still out, they are what is left after every other outcome.
  -- Reasons that add up to more than the rejected ballots say nothing about any one of them.
  SELECT * REPLACE (
           coalesce(outstanding, CASE WHEN source_granularity <> 'eavs_section_c_county' THEN
             greatest(0.0, mailed - returned - coalesce(undeliverable, 0.0) - coalesce(spoiled, 0.0) - coalesce(substituted, 0.0)) END) AS outstanding),
         late + signature + unsigned + envelope AS explained, late + signature + unsigned + envelope + other <= rejected AS is_explained
  FROM mail_ballot_totals
), funnel AS (
  SELECT "Year", election_id, election_date, "State_Abbr", county_fips_2022, county_name,
         CASE WHEN county_fips_2022 LIKE '%000' THEN 'statewide_unassigned' ELSE 'county' END AS geo_scope, mail_channel, issuance_regime, source_granularity, source_dataset_id,
         requested AS stage_1_requested, issued AS stage_2_issued, mailed AS stage_3_mailed, returned AS stage_4_returned, flagged AS stage_5_flagged_defect,
         CASE WHEN coalesce(cured, substituted) IS NOT NULL THEN coalesce(cured, 0.0) + coalesce(substituted, 0.0) END AS stage_6_cured_or_substituted,
         cured AS stage_6a_cured_accepted, substituted AS stage_6b_substituted_in_person, counted AS stage_7_counted, rejected AS stage_8_rejected_total,
         undeliverable AS attrition_undeliverable, spoiled AS attrition_spoiled_or_cancelled, outstanding AS attrition_unreturned_outstanding,
         excluded_dropbox AS excluded_dropbox_returns, excluded_uocava AS excluded_uocava_returns,
         CASE WHEN is_explained THEN late END AS rej_postal_late, CASE WHEN is_explained THEN signature END AS rej_signature_mismatch,
         CASE WHEN is_explained THEN unsigned END AS rej_signature_missing, CASE WHEN is_explained THEN envelope END AS rej_envelope_objective,
         CASE WHEN is_explained THEN rejected - explained END AS rej_other_admin,
         dated AS arrival_curve_n, by_t7 AS arrival_share_by_t7, by_t3 AS arrival_share_by_t3, by_t1 AS arrival_share_by_t1, by_t0 AS arrival_share_by_t0,
         after_t0 AS arrival_share_post_t0, days_out AS median_send_to_return_days
  FROM steps
)
SELECT *,
       round(share(stage_4_returned, stage_3_mailed), 6) AS return_rate, round(share(stage_7_counted, stage_4_returned), 6) AS counted_rate_of_returned,
       round(share(stage_8_rejected_total, stage_4_returned), 6) AS rejection_rate_of_returned, round(share(rej_postal_late, stage_4_returned), 6) AS postal_late_share_of_returned,
       round(share(rej_signature_mismatch, stage_4_returned), 6) AS signature_mismatch_share_of_returned,
       round(share(rej_envelope_objective, stage_4_returned), 6) AS envelope_objective_share_of_returned,
       round(share(stage_6a_cured_accepted, stage_5_flagged_defect), 6) AS cure_resolution_rate,
       -- Each step can hold no more ballots than the one before it.
       coalesce(stage_4_returned <= stage_3_mailed, true) AND coalesce(stage_3_mailed <= stage_2_issued, true) AND coalesce(stage_2_issued <= stage_1_requested, true)
         AND coalesce(stage_6a_cured_accepted <= stage_5_flagged_defect, true) AND coalesce(stage_7_counted + stage_8_rejected_total <= stage_4_returned, true) AS funnel_identity_ok,
       true AS lost_votes_understatement_flag,
       'Documented mail ballot rejections understate true lost votes by mail (Meredith et al. 2024 documented >=47% more lost votes than rejected envelopes in PA 2022 due to unreturned requested ballots, undeliverable mail, and uncounted late arrivals); median_send_to_return_days includes voter home holding time and is not pure USPS transit.' AS lost_votes_understatement_note
FROM funnel
