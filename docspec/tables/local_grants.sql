-- Private grants to county and city election offices, from tax filings. An odd year counts toward
-- the next election. Statewide agencies and New York City's board cover many places, so they are
-- left out.
SELECT "Year" + "Year" % 2 AS "Year", upper(recipient_state) AS "State_Abbr", county_fips_2022,
       upper(recipient_name) AS recipient_name, total_grant_usd
FROM grant_places
WHERE (upper(recipient_irc_section) = 'STATE GOVERNMENT') IS NOT TRUE
  AND regexp_like(recipient_name, '\b(SECRETARY OF (THE )?STATE|DEPARTMENT OF STATE|STATE BOARD OF ELECTIONS|MARYLAND BOARD OF ELECTIONS)\b', 'i') IS NOT TRUE
  AND (county_fips_2022 = '36061' AND regexp_like(recipient_name, '\b(BOARD OF ELECTIONS IN THE CITY OF NEW YORK|NEW YORK CITY BOARD OF ELECTIONS)\b', 'i')) IS NOT TRUE
