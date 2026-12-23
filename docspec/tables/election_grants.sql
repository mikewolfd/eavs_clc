-- Private grants to county and city election offices, by county.
SELECT "Year", county_fips_2022, sum(total_grant_usd) AS irs990_election_grants_usd,
       count(*) AS irs990_election_grants_count
FROM local_grants
WHERE county_fips_2022 IS NOT NULL
GROUP BY "Year", county_fips_2022
