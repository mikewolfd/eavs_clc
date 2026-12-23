-- The county of each Maine town, township and plantation. The survey's own name comes first, then
-- the state's election results, which also list places that vote with a neighbor, such as
-- "Machias/Trescott Twp". A name without words like TWP is used only when neither list has the
-- full name: Lincoln is the town in Penobscot County, not Lincoln Plantation. A name found in two
-- counties is left out.
WITH listed AS (
  SELECT town_name("Jurisdiction_Name") AS town, county_fips_2022, 1 AS list
  FROM jurisdictions
  WHERE "State_Abbr" = 'ME' AND county_fips_2022 BETWEEN '23001' AND '23031'
  UNION
  SELECT town_name(place), county_fips_2022, 2
  FROM (SELECT unnest(string_to_array(municipality, '/')) AS place, county_fips_2022 FROM maine_election_results) r
  WHERE county_fips_2022 BETWEEN '23001' AND '23031'
), names AS (
  SELECT * FROM listed UNION SELECT place_name(town), county_fips_2022, 3 FROM listed
), best AS (
  SELECT *, min(list) OVER (PARTITION BY town) AS best FROM names
)
SELECT town, min(county_fips_2022) AS county_fips_2022
FROM best
WHERE list = best AND town NOT IN ('', 'UOCAVA', 'UOCAVA ME', 'STATEWIDE')
GROUP BY town
HAVING count(*) = 1
