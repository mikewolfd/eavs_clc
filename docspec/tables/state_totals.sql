-- One row per state and year: survey totals, how many jurisdictions reported, and published rates.
WITH totals AS (
  SELECT "Year", "State_Abbr",
         count(*) AS jurisdictions,
         count(DISTINCT county_fips_2022) AS counties,
         sum(turnout_tot) AS turnout_tot,
         sum(regist_tot) AS regist_tot,
         sum(regist_actv) AS regist_actv,
         CAST(count(regist_tot) AS DOUBLE) / count(*) AS regist_coverage,
         CAST(count(turnout_tot) AS DOUBLE) / count(*) AS turnout_coverage,
         -- Empty when no jurisdiction answered the question.
         CASE WHEN count(drenovvpat_use) > 0 THEN count(*) FILTER (WHERE drenovvpat_use > 0) END AS paperless_dre,
         CASE WHEN count(epb_use) > 0 THEN count(*) FILTER (WHERE epb_use > 0) END AS electronic_poll_books,
         bool_or(ballots_unanswered) AND count(turnout_tot) = 0 AND bool_or(regexp_like('turnout_tot', wrong_state)) IS NOT TRUE AS is_turnout_all_zero,
         bool_or(regexp_like('regist_tot', wrong_state)) AS is_regist_wrong, bool_or(regexp_like('turnout_tot', wrong_state)) AS is_turnout_wrong
  FROM state_rows
  GROUP BY "Year", "State_Abbr"
), rates AS (
  SELECT count(*) AS published FROM state_rates
)
SELECT t.* EXCEPT (is_regist_wrong, is_turnout_wrong), r."Year" IS NOT NULL AS has_state_rates,
       r.cvap_est, unless(is_regist_wrong, r.registration_rate) AS registration_rate,
       unless(is_regist_wrong OR is_turnout_wrong, CASE WHEN n.published > 0 THEN r.turnout_rate ELSE share(t.turnout_tot, t.regist_tot) END) AS turnout_rate,
       r.turnout_rate_coverage_share, unless(is_turnout_wrong, r.turnout_rate_cvap) AS turnout_rate_cvap, r.turnout_rate_cvap_coverage_share,
       unless(is_regist_wrong, r.active_registration_rate) AS active_registration_rate
FROM totals t
CROSS JOIN rates n
LEFT JOIN state_rates r ON r."Year" = t."Year" AND r."State_Abbr" = t."State_Abbr"
