-- Mail voting rules in force in each state and year.
SELECT "Year", "State_Abbr" AS state,
       CASE WHEN code(tpm_mail_cure) = 'notice_and_cure' THEN true
            WHEN code(tpm_mail_cure) IN ('no_notice', 'notice_only') THEN false END AS cure,
       nullif(trim(tpm_mail_receipt_deadline), '') AS deadline,
       CASE WHEN code(tpm_mail_automatic) = 'ballots_mailed' THEN true
            WHEN code(tpm_mail_automatic) IN ('none', 'applications_mailed') THEN false
            WHEN covi_no_all_mail_voting = 0 THEN true WHEN covi_no_all_mail_voting = 1 THEN false END AS all_mail,
       CASE WHEN code(tpm_mail_eligibility) = 'excuse_required' THEN true
            WHEN code(tpm_mail_eligibility) IN ('no_excuse', 'excuse_covid_accepted') THEN false
            WHEN covi_excuse = 1 THEN true WHEN covi_excuse = 0 THEN false END AS excuse
FROM (
  SELECT *, CASE WHEN has_covi_covid_snapshot THEN coalesce(covi_covid_absentee_excuse_req, covi_absentee_excuse_req)
                 ELSE covi_absentee_excuse_req END AS covi_excuse,
         row_number() OVER (PARTITION BY "Year", "State_Abbr" ORDER BY
           CASE WHEN has_tpm_election_row THEN 0 ELSE 1 END,
           CASE WHEN (has_covi_covid_snapshot IS TRUE) = ("Year" = 2020) THEN 0 ELSE 1 END) AS rn
  FROM law_in_force
) l WHERE rn = 1
