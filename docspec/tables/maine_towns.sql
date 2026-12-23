-- The county of each Maine town. A name found in two counties is left out.
WITH towns AS (
  SELECT town_name("Jurisdiction_Name") AS town, county_fips_2022
  FROM jurisdictions
  WHERE "State_Abbr" = 'ME' AND county_fips_2022 BETWEEN '23001' AND '23031'
), names AS (
  SELECT town, county_fips_2022 FROM towns
  UNION SELECT regexp_replace(town, '\s+(CITY|TOWN|PLT|TWP|UNORG(ANIZED)?(\s+TERRITORY)?|UT)$', ''), county_fips_2022 FROM towns
)
SELECT town, min(county_fips_2022) AS county_fips_2022
FROM names
WHERE town NOT IN ('', 'UOCAVA', 'UOCAVA ME', 'STATEWIDE')
GROUP BY town
HAVING count(*) = 1
