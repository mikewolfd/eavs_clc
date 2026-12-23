SELECT "Year", state,
       max(rate) FILTER (WHERE metric = 'success') AS success_rate,
       max(rate) FILTER (WHERE metric = 'rejection') AS rejection_rate,
       max(rate) FILTER (WHERE metric = 'share') AS cured_share
FROM state_cure_final GROUP BY "Year", state
