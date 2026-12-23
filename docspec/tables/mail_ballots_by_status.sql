-- Mail ballots in the four states that list each ballot, or count ballots by status, in one shape.
-- Every row says what happened to its ballots. An empty answer means the state doesn't say.
WITH nevada AS (
  SELECT *, coalesce(ballot_status, '') AS status, coalesce(voting_method, '') AS method,
         bool_or(coalesce(cure_status, '') IN ('CURE_NEEDED', 'CURED') OR coalesce(ballot_status, '') IN ('Signature Cure Needed', 'Contact County Clerk', 'Rejected'))
           OVER voter AS was_flagged,
         bool_or(ballot_mail_date IS NOT NULL
                 OR coalesce(ballot_status, '') NOT IN ('', 'Voted In Person', 'Canceled', 'Created but not yet Mailed', 'Queued'))
           OVER voter AS was_mailed,
         -- A voter has a row for each daily report. The last one counts, and the furthest status on a tie.
         row_number() OVER (PARTITION BY election, voter_hmac ORDER BY coalesce(last_snapshot_date, '') DESC,
           coalesce(array_position(['Queued', 'Created but not yet Mailed', 'Canceled', 'Sent', 'Mailed', 'Returned Undeliverable', 'Received', 'Returned',
             'Under Review', 'Contact County Clerk', 'Signature Cure Needed', 'Voted In Person', 'Surrendered and Voted in Person', 'Rejected', 'Accepted'], ballot_status), 0) DESC,
           coalesce(cure_status = 'CURED', false) DESC, ballot_returned_date DESC NULLS LAST, ballot_mail_date DESC NULLS LAST) AS place
  FROM washoe_mail_ballots
  WHERE report_type IS NULL OR report_type = 'mail_ballot_detail'
  WINDOW voter AS (PARTITION BY election, voter_hmac)
), nevada_channels AS (
  SELECT n.*, coalesce(e."Year", TRY_CAST(left(n.election, 4) AS BIGINT)) AS "Year", e.election_date,
         method = 'Surrendered_In_Person' OR status = 'Surrendered and Voted in Person' AS voted_in_person,
         CASE WHEN method = 'Drop Box' THEN 'drop box'
              WHEN uocava_flag OR method IN ('Mail_UOCAVA', 'EASE Military Domestic', 'EASE Military Overseas', 'EASE Overseas Citizen') THEN 'uocava_mail'
              WHEN method IN ('Mail', 'Surrendered_In_Person') THEN 'domestic_mail'
              WHEN method IN ('EASE ADA', 'EASE Tribal Member', 'Email') THEN 'electronic_accessible_other' END AS channel,
         CASE WHEN abs(CAST(ballot_returned_date - e.election_date AS BIGINT)) <= 180 THEN CAST(ballot_returned_date - e.election_date AS BIGINT) END AS days
  FROM nevada n
  LEFT JOIN mail_elections e ON e."State_Abbr" = 'NV' AND e.label = n.election
  WHERE place = 1
), nevada_ballots AS (
  SELECT 'NV' AS "State_Abbr", "Year", election AS election_id, CAST(election_date AS VARCHAR) AS election_date, '32031' AS county_fips_2022, 'WASHOE' AS county_name,
         channel AS mail_channel, 'universal_mail' AS issuance_regime, 'ballot_level_panel' AS source_granularity,
         concat('nv_washoe_mail_panel_', election) AS source_dataset_id, 1.0 AS ballots, true AS is_requested, true AS is_issued, was_mailed AS is_mailed,
         NOT voted_in_person AND status IN ('Accepted', 'Rejected', 'Signature Cure Needed', 'Contact County Clerk', 'Returned', 'Received', 'Under Review') AS is_returned,
         NOT voted_in_person AND was_flagged AS is_flagged, NOT voted_in_person AND status = 'Accepted' AND coalesce(cure_status, '') = 'CURED' AS is_cured,
         voted_in_person AS is_substituted, NOT voted_in_person AND status = 'Accepted' AS is_counted,
         NOT voted_in_person AND status IN ('Rejected', 'Signature Cure Needed', 'Contact County Clerk') AS is_rejected,
         NOT voted_in_person AND status = 'Returned Undeliverable' AS is_undeliverable, NOT voted_in_person AND status = 'Canceled' AS is_spoiled,
         CAST(NULL AS BOOLEAN) AS is_outstanding, false AS is_excluded_dropbox, false AS is_excluded_uocava, mail_defect(status_reason) AS defect,
         days, CASE WHEN CAST(ballot_returned_date - ballot_mail_date AS BIGINT) BETWEEN 0 AND 180 THEN CAST(ballot_returned_date - ballot_mail_date AS BIGINT) END AS days_out
  FROM nevada_channels
  WHERE channel IS NOT NULL
), maine AS (
  SELECT m."Year", coalesce(t.county_fips_2022, m.county_fips_2022, '23000') AS county_fips_2022, coalesce(m.ballot_count, 0.0) AS ballots,
         upper(coalesce(rec_type, '')) AS returned_by, upper(coalesce(issued_type, '')) AS issued_by, upper(coalesce(ballot_status, '')) AS status,
         upper(coalesce(rejection_reason, '')) AS reason,
         upper(coalesce(rec_type, '')) = 'EL' OR upper(coalesce(issued_type, '')) IN ('EL', 'FWAB') OR upper(coalesce(req_type, '')) = 'FPCA'
           OR upper(coalesce(ballot_type, '')) = 'FW' AS is_uocava
  FROM maine_mail_ballots m
  LEFT JOIN maine_towns t ON t.town = town_name(m.municipality)
), maine_ballots AS (
  SELECT m.*, regexp_replace(c.county_name, '(?i) County$', '') AS county_name, returned_by IN ('MA', 'EL') AS came_back,
         returned_by IN ('MA', 'EL') AND status IN ('REJ', 'RNC') AND reason NOT IN ('BRU', 'VIP', 'SBR', 'LDB') AS was_rejected
  FROM maine m
  LEFT JOIN dim_county_2022 c ON c.county_fips_2022 = m.county_fips_2022
), georgia AS (
  SELECT "Year", coalesce(county_fips_2022, '13000') AS county_fips_2022, county_name, coalesce(voter_count, 0.0) AS ballots,
         upper(ballot_style) = 'ELECTRONIC BALLOT DELIVERY' AS is_uocava, upper(coalesce(ballot_status, '')) AS status, upper(coalesce(status_reason, '')) AS reason
  FROM georgia_mail_ballots
  WHERE upper(ballot_style) IN ('ABSENTEE BY MAIL', 'ELECTRONIC BALLOT DELIVERY')
), pennsylvania AS (
  SELECT "Year", coalesce(county_fips_2022, '42000') AS county_fips_2022, county_name, coalesce(ballot_count, 0.0) AS ballots,
         upper(coalesce(ballot_application_disposition, '')) LIKE 'DECL%' AS was_declined, upper(coalesce(ballot_status, '')) AS status,
         CASE WHEN upper(coalesce(ballot_status, '')) <> 'CANCELLED' THEN 'none'
              WHEN regexp_like(upper(coalesce(ballot_status_reason, '')), 'UNDELIVERABLE|UND BATCH') THEN 'undeliverable'
              WHEN regexp_like(upper(coalesce(ballot_status_reason, '')), 'REPLACED|LABEL CANCELLED|VOTER CANCELLED') THEN 'spoiled'
              ELSE 'rejected' END AS cancellation, ballot_status_reason AS reason
  FROM pennsylvania_mail_ballots
), state_ballots AS (
  SELECT 'ME' AS "State_Abbr", "Year", county_fips_2022, county_name, CASE WHEN is_uocava THEN 'uocava_mail' ELSE 'domestic_mail' END AS mail_channel,
         concat('me_absentee_summary_', "Year", 'g') AS source_dataset_id, ballots, true AS is_requested, true AS is_issued,
         came_back AND status IN ('ACT', 'ACU', 'ACH') OR was_rejected AS is_returned,
         came_back AND status IN ('ACU', 'ACH', 'RNC') OR was_rejected AS is_flagged, came_back AND status = 'ACU' AS is_cured, reason = 'VIP' AS is_substituted,
         came_back AND status IN ('ACT', 'ACU', 'ACH') AS is_counted, was_rejected AS is_rejected, reason = 'BRU' AS is_undeliverable, reason IN ('SBR', 'LDB') AS is_spoiled,
         NOT came_back AND reason IN ('BND', 'VDR', '') AS is_outstanding, false AS is_excluded_dropbox, false AS is_excluded_uocava,
         CASE WHEN reason IN ('RAD', 'BND') THEN 'late' WHEN reason = 'SNR' THEN 'signature' WHEN reason = 'ENS' THEN 'unsigned'
              WHEN reason IN ('CBI', 'CNC') THEN 'envelope' ELSE 'other' END AS defect
  FROM maine_ballots
  WHERE is_uocava OR returned_by = 'MA' OR (issued_by = 'MV' AND returned_by = '')
  UNION ALL
  -- Drop box and overseas ballots, which are counted next to domestic mail but not in it.
  SELECT 'ME', "Year", county_fips_2022, county_name, 'domestic_mail', concat('me_absentee_summary_', "Year", 'g'), ballots,
         NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, returned_by = 'DB', is_uocava AND returned_by <> '', NULL
  FROM maine_ballots
  WHERE returned_by = 'DB' OR (is_uocava AND returned_by IN ('MA', 'EL', 'DV', 'IF', 'TP'))
  UNION ALL
  SELECT 'GA', "Year", county_fips_2022, county_name, CASE WHEN is_uocava THEN 'uocava_mail' ELSE 'domestic_mail' END, concat('ga_absentee_', "Year", 'g_county_summary'),
         ballots, true, NOT (status = '' AND regexp_like(reason, 'APPLICATION REJECTED|CURE PENDING')), status IN ('A', 'R'), status = 'R', NULL,
         status = 'C' AND reason LIKE '%SURRENDER%', status = 'A', status = 'R', status = 'C' AND reason LIKE '%UNDELIVERED%',
         status = 'S' OR (status = 'C' AND NOT regexp_like(reason, 'UNDELIVERED|SURRENDER')), status = 'I', NULL, false, mail_defect(reason)
  FROM georgia
  UNION ALL
  SELECT 'PA', "Year", county_fips_2022, county_name, 'mail_combined_unsplit', concat('pa_sure_mail_status_reasons_', "Year", 'g'),
         ballots, true, NOT was_declined, status = 'VOTE RECORDED' OR cancellation = 'rejected', cancellation = 'rejected', NULL, NULL,
         status = 'VOTE RECORDED', cancellation = 'rejected', cancellation = 'undeliverable', cancellation = 'spoiled', status = 'PENDING', NULL, NULL, mail_defect(reason)
  FROM pennsylvania
)
SELECT "State_Abbr", "Year", election_id, election_date, county_fips_2022, county_name, CASE WHEN mail_channel = 'drop box' THEN 'domestic_mail' ELSE mail_channel END AS mail_channel,
       issuance_regime, source_granularity, source_dataset_id, ballots, is_requested, is_issued, is_mailed, is_returned, is_flagged, is_cured, is_substituted, is_counted,
       is_rejected, is_undeliverable, is_spoiled, is_outstanding, is_excluded_dropbox, is_excluded_uocava, defect, CASE WHEN is_returned THEN days END AS days, CASE WHEN is_returned AND days IS NOT NULL THEN days_out END AS days_out
FROM nevada_ballots
WHERE mail_channel <> 'drop box'
UNION ALL
SELECT "State_Abbr", "Year", election_id, election_date, county_fips_2022, county_name, 'domestic_mail', issuance_regime, source_granularity, source_dataset_id, ballots,
       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, mail_channel = 'drop box', mail_channel = 'uocava_mail', NULL, NULL, NULL
FROM nevada_ballots
WHERE mail_channel = 'drop box' OR (mail_channel = 'uocava_mail' AND is_returned)
UNION ALL
SELECT "State_Abbr", "Year", concat("Year", '_general'), CAST(election_day("Year") AS VARCHAR), county_fips_2022, upper(coalesce(county_name, 'STATEWIDE_UNASSIGNED')), mail_channel,
       'no_excuse_absentee', 'county_admin_aggregate', source_dataset_id, ballots, is_requested, is_issued, is_issued AS is_mailed, is_returned, is_flagged, is_cured, is_substituted,
       is_counted, is_rejected, is_undeliverable, is_spoiled, is_outstanding, is_excluded_dropbox, is_excluded_uocava, defect, NULL, NULL
FROM state_ballots
