-- Known errors and impossible answers that affect a whole state in one year.
WITH known AS (
  SELECT "Year", "State_Abbr",
         bool_or(rule = 'all_state_year_keys') AS any_error,
         bool_or(rule = 'turnout_errata_state_years') AS turnout_error,
         bool_or(rule = 'medsl_blanks_folded_state_years') AS blanks_in_other,
         bool_or(rule = 'vt_shift_state_years') AS town_codes_shifted,
         bool_or(rule = 'mail_swap_state_years') AS mail_swap,
         bool_or(rule = 'pollworker_swap_state_years') AS pollworker_swap,
         bool_or(rule = 'pollworker_floor_state_years') AS pollworker_floor
  FROM known_errors
  WHERE place IS NULL
  GROUP BY "Year", "State_Abbr"
), detected AS (
  SELECT "Year", "State_Abbr",
         -- Four poll workers in every precinct is the legal minimum, not a count.
         count(pworker_tot) FILTER (WHERE precinct_tot > 0) >= 10
           AND avg(CAST(pworker_tot = 4 * precinct_tot AS INT)) FILTER (WHERE precinct_tot > 0) >= 0.95 AS pollworker_floor,
         -- The number of polling places was entered as the number of voters.
         count(*) FILTER (WHERE pollplace_ed_tot > 0 AND turnout_ed = pollplace_ed_tot
                            AND turnout_tot > 10 * turnout_ed) >= 10 AS pollplaces_as_turnout,
         -- Nearly every office answered zero, which means the question went unanswered.
         mostly_zero(count(mail_rej_tot), avg(CAST(mail_rej_tot = 0 AS INT)), max(mail_ret)) AS zero_mail_rejections,
         mostly_zero(count(remov_tot), avg(CAST(remov_tot = 0 AS INT)), max(regist_tot)) AS zero_removals,
         mostly_zero(count(confnotc_tot), avg(CAST(confnotc_tot = 0 AS INT)), max(regist_tot)) AS zero_notices,
         mostly_zero(count(pworker_tot), avg(CAST(pworker_tot = 0 AS INT)), max(turnout_tot)) AS zero_pollworkers
  FROM county_rows
  GROUP BY "Year", "State_Abbr"
)
SELECT coalesce(k."Year", d."Year") AS "Year", coalesce(k."State_Abbr", d."State_Abbr") AS "State_Abbr",
       k.any_error IS TRUE AS any_error,
       k.turnout_error IS TRUE AS turnout_error,
       k.blanks_in_other IS TRUE AS blanks_in_other,
       k.town_codes_shifted IS TRUE AS town_codes_shifted,
       k.mail_swap IS TRUE AS mail_swap,
       k.pollworker_floor IS TRUE OR d.pollworker_floor IS TRUE AS pollworker_floor,
       k.pollworker_swap IS TRUE OR d.pollplaces_as_turnout IS TRUE AS pollworker_swap,
       d.zero_mail_rejections IS TRUE AS zero_mail_rejections,
       d.zero_removals IS TRUE AS zero_removals,
       d.zero_notices IS TRUE AS zero_notices,
       d.zero_pollworkers IS TRUE AS zero_pollworkers
FROM known k
FULL JOIN detected d ON d."Year" = k."Year" AND d."State_Abbr" = k."State_Abbr"
