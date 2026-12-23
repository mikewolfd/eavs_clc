-- Cured share of ballots sent to cure; cured plus rejected stands in when the total is missing.
SELECT "Year", state, county, sum(num) / sum(den) AS cure_rate
FROM (
  SELECT "Year", state, county, mail_cure_count AS num,
         coalesce(mail_cure_tot, CASE WHEN mail_cure_count >= 0 AND mail_cure_rej >= 0
                                      THEN mail_cure_count + mail_cure_rej END) AS den
  FROM jurisdictions WHERE county IS NOT NULL
) c
WHERE den > 0 AND num >= 0 AND num <= den
GROUP BY "Year", state, county
