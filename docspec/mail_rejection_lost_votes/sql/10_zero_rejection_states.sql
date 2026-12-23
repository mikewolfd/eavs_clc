-- State-years where at least 95% of reported rejection counts are a literal zero.
SELECT "Year", state
FROM jurisdictions WHERE county IS NOT NULL
GROUP BY "Year", state
HAVING count(mail_rej_tot) >= 2 AND bool_or(mail_ret > 0)
   AND CAST(count(*) FILTER (WHERE mail_rej_tot = 0) AS DOUBLE) / CAST(count(mail_rej_tot) AS DOUBLE) >= 0.95
