-- State ballot-tracking files, general elections only, one mail channel per county.
WITH c AS (
  SELECT *, code(mail_channel) AS channel, CAST(coalesce(stage_3_mailed, stage_2_issued) AS DOUBLE) AS sent,
         CAST(stage_4_returned AS DOUBLE) AS ret, CAST(stage_7_counted AS DOUBLE) AS acc, CAST(rej_postal_late AS DOUBLE) AS late
  FROM mail_lifecycle_funnel
  WHERE right(code(election_id), 8) = '_general'
    AND code(mail_channel) NOT IN ('uocava_mail', 'electronic_accessible_other')
), r AS (
  SELECT *, row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY
           CASE channel WHEN 'domestic_mail' THEN 1 WHEN 'mail_only_excl_dropbox_uocava' THEN 2
                WHEN 'mail_combined_unsplit' THEN 3 WHEN 'all_absentee_county_agg' THEN 4 ELSE 9 END, channel) AS rn
  FROM c
)
SELECT "Year", county_fips_2022 AS county, channel, CAST(stage_1_requested AS DOUBLE) AS requested, sent, ret, acc,
       acc > ret AS acc_gt_ret, late, CAST(coalesce(stage_6a_cured_accepted, stage_6_cured_or_substituted) AS DOUBLE) AS cured,
       CASE WHEN (acc > ret) IS TRUE THEN NULL
            ELSE coalesce(CASE WHEN sent > 0 AND sent >= ret THEN (sent - ret) / sent END,
                          CASE WHEN return_rate BETWEEN 0 AND 1 THEN 1.0 - return_rate END) END AS unreturned_rate,
       CASE WHEN (acc > ret) IS TRUE THEN NULL
            ELSE coalesce(postal_late_share_of_returned, CASE WHEN ret > 0 AND late BETWEEN 0 AND ret THEN late / ret END) END AS late_rate
FROM r WHERE rn = 1
