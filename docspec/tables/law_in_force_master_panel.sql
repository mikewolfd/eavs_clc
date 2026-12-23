-- Each state's voting rules on every federal election day since 1996, with the court cases around it.
-- Rules come from Times, Places and Manner since 2016 and from the Cost of Voting Index before that.
WITH index_rows AS (
  SELECT *, CASE WHEN strictphoto = 1 THEN 'strict_photo' WHEN strictid = 1 THEN 'strict_non_photo'
                 WHEN nonstrictphoto = 1 THEN 'non_strict_photo' WHEN nonstrictid = 1 THEN 'non_strict_non_photo'
                 WHEN novoterid = 1 THEN 'none' END AS voter_id
  FROM covi_raw_statutory
), usual AS (
  SELECT * FROM index_rows WHERE NOT is_covid_emergency_snapshot
), covid AS (
  SELECT * FROM index_rows WHERE is_covid_emergency_snapshot
), elections AS (
  SELECT coalesce(e."State_Abbr", u."State_Abbr") AS "State_Abbr", coalesce(e."Year", u."Year") AS "Year"
  FROM law_in_force_elections e
  FULL JOIN usual u ON u."State_Abbr" = e."State_Abbr" AND u."Year" = e."Year"
), compared AS (
  -- Where both sources cover an election, count the rules they agree on.
  SELECT e."State_Abbr", e."Year", r.place, r.rule,
         CASE r.place
           WHEN 1 THEN (e.mail_eligibility = 'excuse_required') = (u.absenteeexcusereq = 1)
           WHEN 2 THEN (e.mail_automatic IN ('ballots_mailed', 'all_voters')) = (u.noallmailvoting = 0)
           WHEN 3 THEN (e.same_day_registration NOT IN ('no', 'none')) = (u.nosamedayreg = 0)
           WHEN 4 THEN (e.online_registration <> 'no') = (u.noonlineregistration = 0)
           WHEN 5 THEN (e.automatic_registration <> 'no') = (u.noautomaticreg = 0)
           WHEN 6 THEN (e.early_voting <> 'none') = (u.noearlyvote = 0)
           WHEN 7 THEN (e.permanent_mail_list IN ('any_voter', 'yes')) = (u.nopermanentabsentee = 0)
           ELSE e.voter_identification = u.voter_id END AS agrees
  FROM law_in_force_elections e
  JOIN usual u ON u."State_Abbr" = e."State_Abbr" AND u."Year" = e."Year"
  CROSS JOIN (VALUES (1, 'mail_excuse_required'), (2, 'all_mail_voting'), (3, 'same_day_registration'), (4, 'online_registration'),
    (5, 'automatic_registration'), (6, 'early_voting'), (7, 'permanent_mail_list'), (8, 'voter_identification_tier')) r (place, rule)
), agreement AS (
  SELECT "State_Abbr", "Year", count(agrees) AS compared, count(*) FILTER (WHERE agrees) AS agreed,
         string_agg(rule, '; ' ORDER BY place) FILTER (WHERE NOT agrees) AS disagreed_rules
  FROM compared
  GROUP BY "State_Abbr", "Year"
), rules AS (
  SELECT 'policy' AS kind, policy AS topic, NULL AS value, event_id, "State_Abbr", effective_date, end_date, is_temporary,
         is_judicial_override, source_type = 'court_stay' AS is_stay, supersedes_event_id
  FROM law_in_force_events
  UNION ALL
  SELECT 'context', layer, value, event_id, "State_Abbr", effective_date, end_date, is_temporary, false, false, supersedes_event_id
  FROM law_in_force_context
), active AS (
  SELECT e."Year", r.*
  FROM law_in_force_elections e
  JOIN rules r ON r."State_Abbr" = e."State_Abbr" AND r.effective_date <= e.election_date
              AND (r.end_date IS NULL OR r.end_date > e.election_date)
), replaced AS (
  SELECT DISTINCT kind, topic, "State_Abbr", "Year", trim(event_id) AS event_id
  FROM (SELECT kind, topic, "State_Abbr", "Year", unnest(string_to_array(supersedes_event_id, ';')) AS event_id FROM active) named
), in_force AS (
  SELECT a.*, row_number() OVER (PARTITION BY a.kind, a.topic, a."State_Abbr", a."Year"
           ORDER BY p.event_id IS NOT NULL, a.effective_date DESC, a.is_temporary DESC, a.event_id DESC) AS place
  FROM active a
  LEFT JOIN replaced p ON p.kind = a.kind AND p.topic = a.topic AND p."State_Abbr" = a."State_Abbr" AND p."Year" = a."Year" AND p.event_id = a.event_id
), context AS (
  SELECT "State_Abbr", "Year",
         max(value) FILTER (WHERE topic = 'mail_processing') AS mail_processing,
         max(value) FILTER (WHERE topic = 'mail_checks') AS mail_checks,
         max(value) FILTER (WHERE topic = 'state_vra') AS state_vra,
         max(value) FILTER (WHERE topic = 'eric_member') AS eric_member,
         max(value) FILTER (WHERE topic = 'line_warming') AS line_warming,
         max(value) FILTER (WHERE topic = 'removal_trigger') AS removal_trigger,
         count(*) FILTER (WHERE is_judicial_override) AS court_rules,
         count(*) FILTER (WHERE is_stay) AS stays,
         count(*) FILTER (WHERE kind = 'policy' AND is_temporary) AS temporary_rules
  FROM in_force
  WHERE place = 1
  GROUP BY "State_Abbr", "Year"
), court_events AS (
  SELECT "State_Abbr", source_feed AS kind, coalesce(TRY_CAST(date_filed AS DATE), TRY_CAST(effective_date AS DATE), TRY_CAST(date_decided AS DATE)) AS day,
         emergency_relief_flag AS is_emergency,
         CASE WHEN purcell_mentioned_flag THEN left(trim(lower(coalesce(case_name, ''))), 40) END AS purcell_case
  FROM purcell_litigation_cases
  UNION ALL
  SELECT "State_Abbr", 'shadow_docket', coalesce(TRY_CAST(date AS DATE), TRY_CAST(effective_date AS DATE)), false, NULL FROM scotus_shadow_docket_elections
  UNION ALL
  SELECT "State_Abbr", 'purcell_citation', coalesce(TRY_CAST(date_filed AS DATE), TRY_CAST(effective_date AS DATE)), false, NULL
  FROM courtlistener_purcell_citations WHERE is_purcell_citation
  UNION ALL
  SELECT "State_Abbr", 'rule_change', TRY_CAST(effective_date AS DATE), false, NULL FROM law_in_force_events WHERE is_judicial_override
), courts AS (
  -- Before means since the last federal election. After means within 90 days.
  SELECT c."State_Abbr", y."Year", c.kind, c.is_emergency, c.day <= election_day(y."Year") AS is_before,
         CAST(c.day AS VARCHAR) || c.purcell_case AS purcell_case
  FROM (SELECT DISTINCT "Year" FROM elections) y
  JOIN court_events c ON c.day > election_day(y."Year" - 2) AND c.day <= election_day(y."Year") + INTERVAL '90 days'
), court_counts AS (
  SELECT "State_Abbr", "Year",
         count(*) FILTER (WHERE is_before AND kind = 'rule_change') AS rule_changes,
         count(*) FILTER (WHERE is_before AND kind = 'democracy_docket') AS dd,
         count(*) FILTER (WHERE is_before AND kind = 'democracy_docket' AND is_emergency) AS dd_emergency,
         count(*) FILTER (WHERE is_before AND kind = 'healthy_elections_2020') AS he2020,
         count(*) FILTER (WHERE is_before AND kind = 'fjc_idb_nos_441') AS fjc,
         count(*) FILTER (WHERE is_before AND kind = 'scdb_2026_01') AS scdb,
         count(DISTINCT purcell_case) FILTER (WHERE is_before) AS purcell,
         count(*) FILTER (WHERE is_before AND kind = 'shadow_docket') AS shadow,
         count(*) FILTER (WHERE is_before AND kind = 'purcell_citation') AS citations,
         count(*) FILTER (WHERE NOT is_before AND kind = 'democracy_docket') AS dd_after,
         count(*) FILTER (WHERE NOT is_before AND kind = 'healthy_elections_2020') AS he2020_after,
         count(*) FILTER (WHERE NOT is_before AND kind = 'fjc_idb_nos_441') AS fjc_after,
         count(*) FILTER (WHERE NOT is_before AND kind = 'shadow_docket') AS shadow_after
  FROM courts
  GROUP BY "State_Abbr", "Year"
)
SELECT k."State_Abbr", k."Year", coalesce(e.election, CAST(k."Year" AS VARCHAR) || '-general') AS election,
       coalesce(e.election_date, CAST(election_day(k."Year") AS VARCHAR)) AS election_date,
       coalesce(e.election_date, CAST(election_day(k."Year") AS VARCHAR)) AS effective_date,
       NULL AS end_date, NULL AS ends_kind,
       CASE WHEN e."Year" IS NOT NULL THEN 'harmonized_tpm_covi_vv_litigation' ELSE 'covi_historical_statute' END AS source_type,
       e."Year" IS NOT NULL AS has_tpm_election_row, u."Year" IS NOT NULL AS has_covi_baseline_row,
       v."Year" IS NOT NULL AS has_covi_covid_snapshot, a."State_Abbr" IS NOT NULL AS has_verified_voting_row,
       e.options_offered AS tpm_options_offered,
       e.temporary_rules AS tpm_temporary_rules,
       e.mail_eligibility AS tpm_mail_eligibility,
       e.mail_automatic AS tpm_mail_automatic,
       e.mail_receipt_deadline AS tpm_mail_receipt_deadline,
       e.mail_receipt_deadline_days AS tpm_mail_receipt_deadline_days,
       e.drop_boxes AS tpm_drop_boxes,
       e.ballot_return_assistance AS tpm_ballot_return_assistance,
       e.voter_identification AS tpm_voter_identification,
       e.student_id AS tpm_student_id,
       e.early_voting AS tpm_early_voting,
       e.early_voting_days AS tpm_early_voting_days,
       e.same_day_registration AS tpm_same_day_registration,
       e.automatic_registration AS tpm_automatic_registration,
       e.online_registration AS tpm_online_registration,
       e.felony_restoration AS tpm_felony_restoration,
       e.no_dpoc AS tpm_no_dpoc,
       e.mail_cure AS tpm_mail_cure,
       e.mail_cure_days AS tpm_mail_cure_days,
       e.no_witness AS tpm_no_witness,
       e.permanent_mail_list AS tpm_permanent_mail_list,
       x.mail_processing AS tpm_ctx_mail_processing, x.mail_checks AS tpm_ctx_mail_checks, x.state_vra AS tpm_ctx_state_vra,
       x.eric_member AS tpm_ctx_eric_member, x.line_warming AS tpm_ctx_line_warming, x.removal_trigger AS tpm_ctx_removal_trigger,
       u.absenteeexcusereq AS covi_absentee_excuse_req, u.noallmailvoting AS covi_no_all_mail_voting, u.nosamedayreg AS covi_no_same_day_reg,
       u.noonlineregistration AS covi_no_online_registration, u.noautomaticreg AS covi_no_automatic_reg, u.noearlyvote AS covi_no_early_vote,
       u.earlyvotingdays AS covi_early_voting_days, u.nopermanentabsentee AS covi_no_permanent_absentee, u.voter_id AS covi_voter_identification_tier,
       v.absenteeexcusereq AS covi_covid_absentee_excuse_req, v.noearlyvote AS covi_covid_no_early_vote, v.earlyvotingdays AS covi_covid_early_voting_days,
       u."Year" IS NOT NULL AND v."Year" IS NOT NULL
         AND (u.absenteeexcusereq IS DISTINCT FROM v.absenteeexcusereq OR u.noearlyvote IS DISTINCT FROM v.noearlyvote
              OR u.earlyvotingdays IS DISTINCT FROM v.earlyvotingdays OR u.noallmailvoting IS DISTINCT FROM v.noallmailvoting) AS covi_covid_changed_flag,
       g.compared AS tpm_covi_compared_rules_count, g.agreed AS tpm_covi_agreed_rules_count,
       g.compared - g.agreed AS tpm_covi_disagreement_count, g.disagreed_rules AS tpm_covi_disagreement_rules,
       a.audit_statute_required_flag AS vv_audit_statute_required_flag, a.rla_authorized_or_required_flag AS vv_rla_authorized_or_required_flag,
       a.recount_automatic_close_margin_flag AS vv_recount_automatic_close_margin_flag,
       a.recount_candidate_initiated_flag AS vv_recount_candidate_initiated_flag, a.recount_voter_initiated_flag AS vv_recount_voter_initiated_flag,
       coalesce(x.court_rules, 0) AS active_judicial_override_count, coalesce(x.stays, 0) AS active_court_stay_count,
       coalesce(x.temporary_rules, 0) AS active_temporary_rule_count, coalesce(c.rule_changes, 0) AS pre_election_judicial_events_count,
       coalesce(c.dd, 0) AS pre_election_dd_cases_count, coalesce(c.dd_emergency, 0) AS pre_election_dd_emergency_count,
       coalesce(c.he2020, 0) AS pre_election_he2020_cases_count, coalesce(c.fjc, 0) AS pre_election_fjc_nos441_cases_count,
       coalesce(c.scdb, 0) AS pre_election_scdb_cases_count, coalesce(c.purcell, 0) AS pre_election_purcell_cases_count,
       coalesce(c.shadow, 0) AS pre_election_scotus_shadow_orders_count, coalesce(c.citations, 0) AS pre_election_courtlistener_purcell_cites_count,
       coalesce(c.dd_after, 0) AS post_election_90d_dd_cases_count, coalesce(c.he2020_after, 0) AS post_election_90d_he2020_cases_count,
       coalesce(c.fjc_after, 0) AS post_election_90d_fjc_nos441_cases_count, coalesce(c.shadow_after, 0) AS post_election_90d_scotus_shadow_orders_count,
       'CC-BY-4.0 / CC0-1.0 / Public Attribution' AS data_license
FROM elections k
LEFT JOIN law_in_force_elections e ON e."State_Abbr" = k."State_Abbr" AND e."Year" = k."Year"
LEFT JOIN usual u ON u."State_Abbr" = k."State_Abbr" AND u."Year" = k."Year"
LEFT JOIN covid v ON v."State_Abbr" = k."State_Abbr" AND v."Year" = k."Year"
LEFT JOIN context x ON x."State_Abbr" = k."State_Abbr" AND x."Year" = k."Year"
LEFT JOIN agreement g ON g."State_Abbr" = k."State_Abbr" AND g."Year" = k."Year"
LEFT JOIN court_counts c ON c."State_Abbr" = k."State_Abbr" AND c."Year" = k."Year"
-- Verified Voting lists today's audit and recount laws, so they only describe recent elections.
LEFT JOIN verified_voting_audit_recount_laws a ON a."State_Abbr" = k."State_Abbr" AND k."Year" >= 2024
