-- Precinct parts by congressional district for each Congress. New England and Wisconsin kept the
-- same districts from the 118th to the 120th Congress, so there the 120th's stand in for the others.
SELECT a.*, c.congress
FROM precinct_areas a
CROSS JOIN (VALUES (118), (119), (120)) c (congress)
WHERE a.adults > 0 AND a.cd_geoid IS NOT NULL
  AND (c.congress = 120 OR a."State_Abbr" IN ('CT', 'MA', 'ME', 'NH', 'RI', 'WI'))
