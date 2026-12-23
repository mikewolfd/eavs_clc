-- Statewide cure rates from 2022: one numerator and denominator per jurisdiction and measure.
WITH t AS (
  SELECT "Year", "State_Abbr" AS state,
         reported(regist_tot) AS reg,
         reported(turnout_tot) AS turnout,
         reported(turnout_mail) AS turnout_mail,
         reported(mail_ret) AS ret,
         reported(mail_cure_count) AS cured,
         CASE WHEN "Year" >= 2024 THEN reported(mail_cure_tot) END AS cure_tot,
         CASE WHEN "Year" >= 2024 THEN reported(mail_cure_rej) END AS cure_rej
  FROM timeseries WHERE "Year" >= 2022
)
SELECT "Year", state, 'success' AS metric, reg, turnout, CASE WHEN "Year" >= 2024 THEN cured END AS num, cure_tot AS den,
       (cure_tot = 0) IS TRUE AS true_zero, cure_rej AS sibling FROM t
UNION ALL SELECT "Year", state, 'rejection', reg, turnout, cure_rej, cure_tot, (cure_tot = 0) IS TRUE,
       CASE WHEN "Year" >= 2024 THEN cured END FROM t
UNION ALL SELECT "Year", state, 'share', reg, turnout, cured, ret, (ret = 0 AND turnout_mail = 0) IS TRUE,
       CAST(NULL AS DOUBLE) FROM t
