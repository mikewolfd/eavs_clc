-- Mail ballots from the states' own files: sent, returned, accepted, rejected and fixed by the
-- voter. Primaries are left out when the file also has the general election.
WITH north_carolina AS (
  SELECT "Year", county_fips_2022, coalesce(ballots, 0.0) AS ballots, upper(coalesce(status, '')) AS status
  FROM nc_mail
  WHERE upper(request) = 'MAIL'
), wisconsin AS (
  -- The file has a row per day. Keep the last.
  SELECT *, row_number() OVER (PARTITION BY year, county_fips_2022 ORDER BY kind, coalesce(as_of_date, '') DESC) AS choice
  FROM (
    SELECT *, election_kind(election) AS kind,
           coalesce(TRY_CAST(substr(election, strpos(election, '20'), 4) AS BIGINT), TRY_CAST(left(as_of_date, 4) AS BIGINT)) AS year
    FROM wi_mail
    WHERE NOT is_statewide_total
  ) w
), files AS (
  SELECT 'ca_votecal' AS source, 'ca_votecal_vbm' AS channel, "Year", county_fips_2022, election, vbm_issued AS sent, vbm_returned AS returned,
         vbm_accepted AS accepted, vbm_rejected AS rejected, CAST(NULL AS DOUBLE) AS cured
  FROM california_mail_ballots
  UNION ALL
  SELECT 'pa_dos_mail', 'pa_dos_mail', "Year", county_fips_2022, election, total_ballots, returned_ballots, recorded_ballots, NULL, NULL
  FROM pennsylvania_mail_totals
  UNION ALL
  -- Pennsylvania's other file, for the years that its results file doesn't have. It counts requests
  -- and returned ballots, not ballots sent.
  SELECT 'pa_sure_mail', 'pa_sure_mail', r."Year", r.county_fips_2022, NULL, NULL, r.returned, NULL, NULL, NULL
  FROM pennsylvania_mail_requests r LEFT ANTI JOIN pennsylvania_mail_totals p ON p."Year" = r."Year"
  UNION ALL SELECT 'nv_vivid', 'nv_vivid_mail_cure', "Year", county_fips_2022, NULL, sent, returned, accepted, rejected, cured FROM nv_mail
  UNION ALL SELECT 'ut_master', 'counted_mail_dropbox', "Year", county_fips_2022, election, NULL, NULL, accepted,
         CASE WHEN coalesce(not_cured, not_curable) IS NOT NULL THEN coalesce(not_cured, 0.0) + coalesce(not_curable, 0.0) END,
         CASE WHEN challenged IS NOT NULL AND not_cured IS NOT NULL THEN greatest(challenged - not_cured, 0.0) END
  FROM ut_mail
  UNION ALL SELECT 'or_multnomah', 'or_multnomah_returns', "Year", county_fips_2022, NULL, NULL, returned, NULL, NULL, NULL FROM or_mail
  UNION ALL SELECT 'nc_absentee', 'mail_incl_uocava', "Year", county_fips_2022, NULL, ballots,
         CASE WHEN is_returned THEN ballots ELSE 0.0 END, CASE WHEN is_accepted THEN ballots ELSE 0.0 END,
         CASE WHEN is_returned AND NOT is_accepted THEN ballots ELSE 0.0 END,
         CASE WHEN is_accepted AND status LIKE '%CURED%' THEN ballots ELSE 0.0 END
  FROM (
    SELECT *, status LIKE 'ACCEPTED%' AS is_accepted,
           status LIKE 'ACCEPTED%' OR NOT (status IN ('', 'UNKNOWN', 'PENDING', 'NOT RETURNED')
             OR regexp_like(status, 'UNDELIVERABLE|SPOILED|CANCELLED|CANCELED|NOT VOTED|DUPLICATE')) AS is_returned
    FROM north_carolina
  ) n
  UNION ALL SELECT 'ga_absentee', 'ga_absentee_summary', "Year", county_fips_2022, NULL, coalesce(voter_count, 0.0), NULL,
         CASE WHEN regexp_like(upper(ballot_status), 'ACCEPT|^A$') THEN coalesce(voter_count, 0.0) ELSE 0.0 END,
         CASE WHEN regexp_like(upper(ballot_status), 'REJECT|^R$') THEN coalesce(voter_count, 0.0) ELSE 0.0 END, NULL
  FROM georgia_mail_ballots WHERE county_fips_2022 IS NOT NULL
  UNION ALL SELECT 'oh_absentee', 'oh_absentee_summary', "Year", county_fips_2022, NULL,
         CAST(is_sent AS INT) * ballots, CAST(is_returned AS INT) * ballots, NULL, NULL, NULL
  FROM oh_mail
  UNION ALL SELECT 'wi_absentee', 'wi_absentee_county', year, county_fips_2022, election, sent, returned, NULL, NULL, NULL
  FROM wisconsin WHERE choice = 1
  UNION ALL SELECT 'me_absentee', 'me_absentee_summary', "Year", county_fips_2022, NULL, coalesce(ballot_count, 0.0),
         CASE WHEN regexp_like(upper(ballot_status), '^(ACT|ACU|ACH|REJ|RNC)$|ACC|REJ') THEN coalesce(ballot_count, 0.0) ELSE 0.0 END,
         CASE WHEN regexp_like(upper(ballot_status), '^(ACT|ACU|ACH)$|ACC') THEN coalesce(ballot_count, 0.0) ELSE 0.0 END,
         CASE WHEN regexp_like(upper(ballot_status), 'REJ|^RNC$') THEN coalesce(ballot_count, 0.0) ELSE 0.0 END, NULL
  FROM maine_ballots_by_county WHERE county_fips_2022 IS NOT NULL
  UNION ALL SELECT 'wa_sos', 'wa_sos_all_mail_reconciliation', "Year", county_fips_2022, election, NULL, returned, accepted, rejected, NULL
  FROM wa_mail
), ranked AS (
  SELECT *, election_kind(election) AS kind, min(election_kind(election)) OVER (PARTITION BY source, "Year") AS best FROM files
), new_jersey AS (
  -- Two reports overlap, so take each number from the monthly report first.
  SELECT *, CASE code(report_type) WHEN 'vbm_historical_chart' THEN 1 ELSE 0 END AS choice FROM (
    SELECT *, election_kind(election) AS kind, min(election_kind(election)) OVER (PARTITION BY "Year") AS best FROM nj_mail
  ) n
  WHERE kind = best AND code(report_type) IN ('pl2023_c131_periodic', 'vbm_historical_chart', 'nj_periodic_pdf')
)
SELECT "Year", county_fips_2022, source AS state_admin_mail_source, channel AS state_admin_mail_channel,
       sum(sent) AS state_admin_mail_sent, sum(returned) AS state_admin_mail_returned, sum(accepted) AS state_admin_mail_accepted,
       sum(rejected) AS state_admin_mail_rejected, sum(cured) AS state_admin_mail_cured
FROM ranked
WHERE kind = best
GROUP BY "Year", county_fips_2022, source, channel
UNION ALL
SELECT "Year", county_fips_2022, 'nj_periodic_pdf', first_value(code(report_type) ORDER BY choice),
       first_value(sent ORDER BY choice) FILTER (WHERE sent IS NOT NULL),
       first_value(returned ORDER BY choice) FILTER (WHERE returned IS NOT NULL),
       first_value(accepted ORDER BY choice) FILTER (WHERE accepted IS NOT NULL),
       NULL, NULL
FROM new_jersey
GROUP BY "Year", county_fips_2022
