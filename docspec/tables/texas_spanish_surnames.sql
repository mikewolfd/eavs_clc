-- The share of Texas voters with a Spanish surname, at the general election.
SELECT "Year", county_fips_2022, max(ssvr_share) AS tx_ssvr_share,
       max(coalesce(ss_turnout_share_weighted, ss_turnout_share)) AS tx_ss_turnout_share
FROM (
  SELECT *, election_kind(election) AS kind, min(election_kind(election)) OVER (PARTITION BY "Year") AS best FROM tx_ssvr_county
) t
WHERE kind = best
GROUP BY "Year", county_fips_2022
