-- Campaign contributions per state and year, from Colorado and New York. New York's file also
-- lists spending and loans, so keep its contribution schedules, A to D, when it names them.
WITH new_york AS (
  SELECT *, bool_or(is_contribution) OVER (PARTITION BY "Year") AS year_has_schedules
  FROM (SELECT *, upper(schedule) IN ('A', 'B', 'C', 'D') IS TRUE AS is_contribution FROM ny_contributions) n
), money AS (
  SELECT 'co_tracer' AS source, "Year", "State_Abbr", contrib_count AS txn,
         coalesce(contrib_net_dollars, contrib_gross_positive_dollars) AS dollars,
         small_donor_count_le200 AS small_txn, small_donor_dollars_le200 AS small_dollars
  FROM co_contributions
  UNION ALL
  SELECT 'ny_socrata', "Year", "State_Abbr", txn, dollars, small_txn, small_dollars
  FROM new_york
  WHERE is_contribution OR NOT year_has_schedules
)
SELECT "Year", "State_Abbr", source AS state_cf_source, sum(txn) AS state_cf_txn_count, sum(dollars) AS state_cf_total_dollars,
       sum(small_txn) AS state_cf_small_txn_count_le200, sum(small_dollars) AS state_cf_small_txn_dollars_le200
FROM money
GROUP BY "Year", "State_Abbr", source
