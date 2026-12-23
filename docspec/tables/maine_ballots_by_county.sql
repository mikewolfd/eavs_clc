-- Maine's absentee ballots with the county of each town. The file ends with statewide totals, such
-- as "Total Issued: 325586", which are left out.
SELECT m.* REPLACE (CASE WHEN m.county_fips_2022 BETWEEN '23001' AND '23031' THEN m.county_fips_2022
                         ELSE t.county_fips_2022 END AS county_fips_2022)
FROM maine_mail_ballots m
LEFT JOIN maine_towns t ON t.municipality = m.municipality
WHERE NOT regexp_like(coalesce(m.municipality, ''), '^total\b', 'i')
  AND NOT (m.county_code IS NULL AND regexp_like(coalesce(m.municipality, ''), ':\s*\d+'))
