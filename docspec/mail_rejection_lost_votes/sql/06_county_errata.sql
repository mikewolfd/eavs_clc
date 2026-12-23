-- Counties touched by an upstream erratum, and those whose mail columns were swapped.
SELECT "Year", state, county, bool_or(mail_swap) AS mail_swap
FROM (
  SELECT "Year", state, county,
         erratum_id IN ('IL_2020_ST_CLAIR_SECTION_A_SWAP', 'IL_2020_STARK_SECTION_A_SWAP',
           'IL_2022_PERRY_SECTION_AC_ANOMALY', 'UT_2022_WASHINGTON_MAIL_RET_MISENTRY',
           'KS_2020_JOHNSON_MAIL_RET_ZERO') AS mail_swap
  FROM errata_tokens
  UNION ALL
  SELECT j."Year", j.state, j.county, false AS mail_swap
  FROM jurisdictions j
  JOIN errata_tokens t ON t."Year" = j."Year" AND t.state = j.state AND t.fips10 = j.fips10
  WHERE j.county IS NOT NULL
) x
GROUP BY "Year", state, county
