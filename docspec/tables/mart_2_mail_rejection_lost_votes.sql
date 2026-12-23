-- Mail ballots that were sent, returned, rejected, fixed or never came back.
WITH rates AS (
  SELECT "Year", "State_Abbr", county_fips_2022, bool_or(is_partial) AS rate_is_partial,
         max(value) FILTER (WHERE rate = 'returned') AS return_rate,
         max(value) FILTER (WHERE rate = 'rejected') AS rejection_rate,
         max(value) FILTER (WHERE rate = 'cure_success') AS eavs_mail_cure_success_rate,
         max(value) FILTER (WHERE rate = 'cure_rejection') AS eavs_mail_cure_rejection_rate,
         max(value) FILTER (WHERE rate = 'cured') AS eavs_cured_share_of_returned_mail
  FROM county_rates
  WHERE topic = 'mail'
  GROUP BY "Year", "State_Abbr", county_fips_2022
), cures AS (
  -- Ballots fixed plus ballots still rejected stand in for a missing total.
  SELECT "Year", "State_Abbr", county_fips_2022, sum(fixed) / sum(total) AS eavs_mail_cure_rate
  FROM (
    SELECT "Year", "State_Abbr", county_fips_2022, mail_cure_count AS fixed,
           coalesce(mail_cure_tot, reported(mail_cure_count) + reported(mail_cure_rej)) AS total
    FROM county_rows
  ) c
  WHERE total > 0 AND fixed BETWEEN 0 AND total
  GROUP BY "Year", "State_Abbr", county_fips_2022
), joined AS (
  SELECT c.*, r.* EXCEPT ("Year", "State_Abbr", county_fips_2022), k.eavs_mail_cure_rate,
         q.mail_cure_success_rate AS state_mail_cure_success_rate,
         q.mail_cure_rejection_rate AS state_mail_cure_rejection_rate,
         q.cured_share_of_returned_mail AS state_cured_share_of_returned_mail,
         q.mail_cure_share_sum_exceeds_one_flag AS state_mail_cure_share_sum_exceeds_one_flag,
         s.* EXCEPT ("Year", county_fips_2022), u.* EXCEPT ("Year", county_fips_2022), u."Year" IS NOT NULL AS usps_spm_bridged_flag,
         f.* EXCEPT ("Year", county_fips_2022), l.* EXCEPT ("Year", county_fips_2022), o.* EXCEPT (county_fips_2022),
         w.* EXCEPT ("Year", "State_Abbr"), e.zero_mail_rejections, e.mail_swap OR x.mail_swap IS TRUE AS mail_swap,
         CASE WHEN c.eavs_mail_trans_tot >= c.eavs_mail_ret THEN c.eavs_mail_trans_tot - c.eavs_mail_ret END AS unreturned,
         -- Rhode Island gave its 2020 counted ballots as its sent ballots. Its rejection rate still holds.
         (c."Year" = 2020 AND c."State_Abbr" = 'RI' AND c.eavs_mail_trans_tot = c.eavs_mail_count AND c.eavs_mail_rej_tot >= 0
          AND c.eavs_mail_ret = c.eavs_mail_count + c.eavs_mail_rej_tot) IS TRUE AS counted_as_sent
  FROM county_totals c
  LEFT JOIN rates r ON r."Year" = c."Year" AND r."State_Abbr" = c."State_Abbr" AND r.county_fips_2022 = c.county_fips_2022
  LEFT JOIN cures k ON k."Year" = c."Year" AND k."State_Abbr" = c."State_Abbr" AND k.county_fips_2022 = c.county_fips_2022
  LEFT JOIN state_errors e ON e."Year" = c."Year" AND e."State_Abbr" = c."State_Abbr"
  LEFT JOIN county_errors x
    ON x."Year" = c."Year" AND x."State_Abbr" = c."State_Abbr" AND x.county_fips_2022 = c.county_fips_2022
  LEFT JOIN state_survey_ratios q ON q."Year" = c."Year" AND q."State_Abbr" = c."State_Abbr"
  LEFT JOIN state_mail_ballots s ON s."Year" = c."Year" AND s.county_fips_2022 = c.county_fips_2022
  LEFT JOIN postal_service u ON u."Year" = c."Year" AND u.county_fips_2022 = c.county_fips_2022
  LEFT JOIN mail_ballot_tracking f ON f."Year" = c."Year" AND f.county_fips_2022 = c.county_fips_2022
  LEFT JOIN mail_late_risk l ON l."Year" = c."Year" AND l.county_fips_2022 = c.county_fips_2022
  LEFT JOIN usps_rto_county_exposure o ON c."Year" >= 2026 AND o.county_fips_2022 = c.county_fips_2022
  LEFT JOIN law_in_force w ON w."Year" = c."Year" AND w."State_Abbr" = c."State_Abbr"
), tested AS (
  SELECT *,
         mail_swap OR (eavs_mail_rej_tot > eavs_mail_ret) IS TRUE OR (eavs_mail_ret < eavs_mail_count) IS TRUE
           OR (eavs_mail_count = eavs_mail_ret AND eavs_mail_rej_tot > 0) IS TRUE
           OR (eavs_mail_trans_tot = 0 AND eavs_mail_ret = 0 AND eavs_turnout_mail > 0) IS TRUE AS is_impossible,
         (eavs_mail_ret > eavs_mail_trans_tot) IS TRUE OR (unreturned + eavs_mail_rej_tot > eavs_mail_trans_tot) IS TRUE AS is_over_sent,
         (state_admin_mail_accepted + state_admin_mail_rejected > state_admin_mail_returned) IS TRUE AS state_is_impossible,
         coalesce(state_admin_mail_returned, state_admin_mail_sent) AS state_whole,
         coalesce(state_admin_mail_sent, state_admin_mail_returned, state_admin_mail_accepted, state_admin_mail_rejected,
                  state_admin_mail_cured) IS NOT NULL AS has_state_admin_mail_detail,
         rate_is_partial IS TRUE OR array_has_any(partly, make_array(
           'mail_trans_tot', 'mail_ret', 'mail_count', 'mail_rej_tot', 'mail_rej_late', 'mail_rej_novotersign',
           'mail_rej_nomatchsign', 'mail_cure_tot', 'mail_cure_count', 'mail_cure_rej', 'turnout_mail')) AS is_partly
  FROM joined
), lost AS (
  SELECT *, is_impossible OR is_over_sent OR counted_as_sent AS hide_return,
         unless(is_impossible OR is_over_sent OR counted_as_sent
                OR (eavs_mail_count + eavs_mail_rej_tot > eavs_mail_ret) IS TRUE, unreturned + eavs_mail_rej_tot) AS lost_ballots
  FROM tested
)
SELECT * EXCEPT (state_admin_mail_source, state_admin_mail_channel),
       is_partly OR dropped_muni_voter_share > 0 AS is_partial_county_reporting,
       county_completeness(dropped_muni_voter_share, is_partly) AS county_rollup_completeness_tier,
       0.0 AS excluded_errata_voter_share,
       unless(hide_return, return_rate) AS eavs_mail_return_rate,
       unless(is_impossible OR (is_over_sent AND NOT counted_as_sent) OR zero_mail_rejections, rejection_rate) AS eavs_mail_rejection_rate,
       unless(hide_return, unreturned) AS eavs_unreturned_mail_count,
       unless(hide_return, 1.0 - return_rate) AS eavs_unreturned_mail_rate,
       CASE WHEN has_state_admin_mail_detail THEN state_admin_mail_source END AS state_admin_mail_source,
       CASE WHEN has_state_admin_mail_detail THEN state_admin_mail_channel END AS state_admin_mail_channel,
       CASE WHEN has_state_admin_mail_detail THEN state_is_impossible END AS state_admin_mail_conservation_bad_flag,
       CASE WHEN NOT state_is_impossible AND state_admin_mail_rejected BETWEEN 0 AND state_whole
            THEN share(state_admin_mail_rejected, state_whole) END AS state_admin_mail_rejection_rate,
       CASE WHEN NOT state_is_impossible AND state_admin_mail_cured >= 0 AND state_admin_mail_rejected >= 0
            THEN share(state_admin_mail_cured, state_admin_mail_cured + state_admin_mail_rejected) END AS state_admin_mail_cure_success_rate,
       coalesce(usps_sdc_active_flag OR usps_mpfr_lpc_affected_flag, has_new_plant) AS usps_mod_has_sdc_or_mpfr,
       lost_ballots AS estimated_unreturned_plus_rejected_mail,
       CASE WHEN lost_ballots IS NOT NULL
            THEN coalesce(eavs_mail_trans_tot > 0, false) OR coalesce(eavs_mail_ret > 0, false)
                 OR coalesce(eavs_mail_rej_tot > 0, false) END AS lost_votes_understate_caveat_flag
FROM lost
