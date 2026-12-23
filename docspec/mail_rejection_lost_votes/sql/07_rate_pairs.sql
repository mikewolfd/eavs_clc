-- The five county mail rates in long form: a numerator, a denominator and a voter weight per row.
WITH v AS (
  SELECT *, CASE WHEN sum(weight(regist_tot)) OVER (PARTITION BY "Year", state, county) > 0
                 THEN weight(regist_tot)
                 WHEN sum(weight(turnout_tot)) OVER (PARTITION BY "Year", state, county) > 0
                 THEN weight(turnout_tot)
                 ELSE 1.0 END AS wt
  FROM jurisdictions WHERE county IS NOT NULL
)
SELECT "Year", state, county, wt, 'return' AS metric, mail_ret AS num, mail_trans_tot AS den FROM v
UNION ALL SELECT "Year", state, county, wt, 'rejection', mail_rej_tot, mail_ret FROM v
UNION ALL SELECT "Year", state, county, wt, 'cure_success', mail_cure_count, mail_cure_tot FROM v
UNION ALL SELECT "Year", state, county, wt, 'cure_rejection', mail_cure_rej, mail_cure_tot FROM v WHERE "Year" >= 2024
UNION ALL SELECT "Year", state, county, wt, 'cured_share', mail_cure_count, mail_ret FROM v WHERE "Year" >= 2022
