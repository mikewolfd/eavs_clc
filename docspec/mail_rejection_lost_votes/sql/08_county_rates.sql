-- Rates over rows where 0 <= num <= den. A rate is dropped when impossible rows hold 20% of voters.
WITH f AS (
  SELECT *, (den > 0 AND num >= 0 AND num <= den) IS TRUE AS ok,
         ((den > 0 AND num > den) OR (den = 0 AND num > 0)) IS TRUE AS anomalous,
         (num IS NULL) <> (den IS NULL) AS one_sided
  FROM rate_pairs
), g AS (
  SELECT "Year", state, county, metric, count(*) AS n,
         sum(num) FILTER (WHERE ok) AS num, sum(den) FILTER (WHERE ok) AS den,
         bool_or(anomalous) AS any_anomalous, bool_or(one_sided) AND bool_or(ok) AS any_one_sided,
         CASE WHEN sum(wt) > 0 THEN sum(CASE WHEN anomalous THEN wt ELSE 0.0 END) / sum(wt) ELSE 0.0 END AS anomalous_share
  FROM f GROUP BY "Year", state, county, metric
), r AS (
  SELECT *, CASE WHEN den > 0 AND NOT (n > 1 AND anomalous_share >= 0.20) THEN num / den END AS rate,
         n > 1 AND (any_anomalous OR any_one_sided) AS excluded
  FROM g
)
SELECT "Year", state, county, bool_or(excluded) AS excluded,
       max(rate) FILTER (WHERE metric = 'return') AS return_rate,
       max(rate) FILTER (WHERE metric = 'rejection') AS rejection_rate,
       max(rate) FILTER (WHERE metric = 'cure_success') AS cure_success_rate,
       max(rate) FILTER (WHERE metric = 'cure_rejection') AS cure_rejection_rate,
       max(rate) FILTER (WHERE metric = 'cured_share') AS cured_share
FROM r GROUP BY "Year", state, county
