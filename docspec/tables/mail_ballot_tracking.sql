-- Mail ballots followed from request to count, from states that publish each step.
WITH steps AS (
  SELECT *, coalesce("Year", TRY_CAST(left(election_id, 4) AS BIGINT)) AS cycle, code(mail_channel) AS channel,
         coalesce(stage_3_mailed, stage_2_issued) AS sent,
         (stage_7_counted > stage_4_returned) IS TRUE AS is_impossible
  FROM mail_lifecycle_funnel_7state
  WHERE code(election_id) LIKE '%\_general' AND code(mail_channel) NOT IN ('uocava_mail', 'electronic_accessible_other')
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY cycle, county_fips_2022 ORDER BY
           CASE channel WHEN 'domestic_mail' THEN 1 WHEN 'mail_only_excl_dropbox_uocava' THEN 2
                WHEN 'mail_combined_unsplit' THEN 3 WHEN 'all_absentee_county_agg' THEN 4 ELSE 9 END, channel) AS choice
  FROM steps
)
SELECT cycle AS "Year", county_fips_2022, channel AS mail_funnel_channel,
       stage_1_requested AS mail_funnel_requested_count,
       sent AS mail_funnel_sent_count,
       stage_4_returned AS mail_funnel_returned_count,
       stage_7_counted AS mail_funnel_accepted_count,
       stage_7_counted > stage_4_returned AS mail_funnel_accepted_gt_returned_flag,
       rej_postal_late AS mail_funnel_rejected_late_count,
       coalesce(stage_6a_cured_accepted, stage_6_cured_or_substituted) AS mail_funnel_cured_count,
       unless(is_impossible, coalesce(CASE WHEN sent >= stage_4_returned THEN share(sent - stage_4_returned, sent) END,
                                      CASE WHEN return_rate BETWEEN 0 AND 1 THEN 1.0 - return_rate END)) AS mail_funnel_unreturned_rate,
       unless(is_impossible, coalesce(postal_late_share_of_returned,
                                      CASE WHEN rej_postal_late BETWEEN 0 AND stage_4_returned
                                           THEN share(rej_postal_late, stage_4_returned) END)) AS mail_funnel_late_rejection_rate
FROM ranked
WHERE choice = 1 AND cycle IS NOT NULL
