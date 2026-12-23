-- When success and rejection are both publishable, both use only rows that report both.
WITH both_ok AS (
  SELECT "Year", state FROM state_cure_alone
  WHERE metric IN ('success', 'rejection') AND rate IS NOT NULL
  GROUP BY "Year", state HAVING count(*) = 2
)
SELECT r."Year", r.state, r.metric, r.reg, r.turnout, r.den,
       CASE WHEN b.state IS NOT NULL AND r.metric <> 'share' AND r.den > 0
                 AND (r.num <= r.den AND r.sibling <= r.den) IS NOT TRUE
            THEN NULL ELSE r.num END AS num,
       r.true_zero AND NOT (b.state IS NOT NULL AND r.metric <> 'share' AND (r.sibling > 0) IS TRUE) AS true_zero
FROM state_cure_rows r
LEFT JOIN both_ok b ON b."Year" = r."Year" AND b.state = r.state
