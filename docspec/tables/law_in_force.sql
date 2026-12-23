-- Voting rules in force in each state on election day.
WITH ranked AS (
  SELECT *, CASE WHEN has_covi_covid_snapshot THEN coalesce(covi_covid_absentee_excuse_req, covi_absentee_excuse_req)
                 ELSE covi_absentee_excuse_req END AS covi_excuse,
         row_number() OVER (PARTITION BY "Year", "State_Abbr"
                            ORDER BY has_tpm_election_row DESC, is_covid = ("Year" = 2020) DESC) AS choice
  FROM law_in_force_master_panel
)
SELECT "Year", "State_Abbr",
       CASE code(tpm_mail_cure) WHEN 'notice_and_cure' THEN true WHEN 'no_notice' THEN false WHEN 'notice_only' THEN false END AS lif_mail_cure_flag,
       tpm_mail_receipt_deadline AS lif_mail_receipt_deadline_kind,
       CASE WHEN code(tpm_mail_automatic) = 'ballots_mailed' THEN true
            WHEN code(tpm_mail_automatic) IN ('none', 'applications_mailed') THEN false
            WHEN covi_no_all_mail_voting IN (0, 1) THEN covi_no_all_mail_voting = 0 END AS lif_all_mail_voting_flag,
       CASE WHEN code(tpm_mail_eligibility) = 'excuse_required' THEN true
            WHEN code(tpm_mail_eligibility) IN ('no_excuse', 'excuse_covid_accepted') THEN false
            WHEN covi_excuse IN (0, 1) THEN covi_excuse = 1 END AS lif_mail_excuse_required_flag,
       coalesce(tpm_voter_identification, covi_voter_identification_tier) AS lif_voter_identification_tier,
       CASE WHEN code(tpm_same_day_registration) IN ('yes', 'early_voting_only') THEN true
            WHEN code(tpm_same_day_registration) IN ('no', 'none') THEN false
            WHEN covi_no_same_day_reg IN (0, 1) THEN covi_no_same_day_reg = 0 END AS lif_same_day_registration_flag,
       CASE WHEN code(tpm_automatic_registration) = 'yes' THEN true
            WHEN code(tpm_automatic_registration) IN ('no', 'none') THEN false
            WHEN covi_no_automatic_reg IN (0, 1) THEN covi_no_automatic_reg = 0 END AS lif_automatic_registration_flag,
       pre_election_judicial_events_count AS lif_pre_election_judicial_events_count,
       pre_election_scotus_shadow_orders_count AS lif_pre_election_scotus_shadow_orders_count,
       pre_election_dd_emergency_count AS lif_pre_election_dd_emergency_count
FROM ranked
WHERE choice = 1
