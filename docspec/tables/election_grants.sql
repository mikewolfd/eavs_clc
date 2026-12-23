-- Private grants to county and city election offices, from tax filings. An odd year counts toward
-- the next election. Statewide agencies and New York City's board cover many counties, so they
-- are left out.
SELECT "Year" + "Year" % 2 AS "Year", county_fips_2022, sum(total_grant_usd) AS irs990_election_grants_usd,
       count(*) AS irs990_election_grants_count
FROM grant_places
WHERE county_fips_2022 IS NOT NULL
  AND (upper(recipient_irc_section) = 'STATE GOVERNMENT') IS NOT TRUE
  AND regexp_like(recipient_name, '\b(SECRETARY OF (THE )?STATE|DEPARTMENT OF STATE|STATE BOARD OF ELECTIONS|MARYLAND BOARD OF ELECTIONS)\b', 'i') IS NOT TRUE
  AND (county_fips_2022 = '36061' AND regexp_like(recipient_name, '\b(BOARD OF ELECTIONS IN THE CITY OF NEW YORK|NEW YORK CITY BOARD OF ELECTIONS)\b', 'i')) IS NOT TRUE
GROUP BY "Year" + "Year" % 2, county_fips_2022
