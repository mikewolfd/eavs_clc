-- County totals with the tests that decide which rates can be shown.
WITH a AS (
  SELECT c.*, d.dropped_share, r.excluded IS TRUE AS excluded, r.return_rate, r.rejection_rate, r.cure_success_rate,
         r.cure_rejection_rate, r.cured_share, k.cure_rate, z.state IS NOT NULL AS zero_state,
         e.county IS NOT NULL OR s.state IS NOT NULL AS has_errata,
         e.mail_swap IS TRUE OR s.is_mail_swap IS TRUE AS mail_swap,
         CASE WHEN sent >= ret THEN sent - ret END AS unret,
         (c."Year" = 2020 AND c.state = 'RI' AND sent = cnt AND ret = cnt + rej AND rej >= 0) IS TRUE AS ri20
  FROM county_totals c
  JOIN dropped_share d ON d."Year" = c."Year" AND d.state = c.state
  LEFT JOIN county_rates r ON r."Year" = c."Year" AND r.state = c.state AND r.county = c.county
  LEFT JOIN county_cure_rate k ON k."Year" = c."Year" AND k.state = c.state AND k.county = c.county
  LEFT JOIN zero_rejection_states z ON z."Year" = c."Year" AND z.state = c.state
  LEFT JOIN county_errata e ON e."Year" = c."Year" AND e.state = c.state AND e.county = c.county
  LEFT JOIN errata_state_years s ON s."Year" = c."Year" AND s.state = c.state
), b AS (
  SELECT *, mail_swap OR (rej > ret) IS TRUE OR (ret < cnt) IS TRUE OR (cnt = ret AND rej > 0) IS TRUE
            OR (sent = 0 AND ret = 0 AND turnout_mail > 0) IS TRUE AS common_bad,
         (ret > sent) IS TRUE OR (unret + rej > sent) IS TRUE AS over_sent
  FROM a
)
SELECT *, common_bad OR over_sent OR ri20 AS return_bad, common_bad OR (over_sent AND NOT ri20) AS rejection_bad FROM b
