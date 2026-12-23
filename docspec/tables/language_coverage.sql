-- Which election offices must help voters in another language under Section 203 of the Voting
-- Rights Act, one row per office and language. Each year uses the latest list made by then.
WITH areas AS (
  SELECT determination_year, upper("LEVEL") AS level, lpad("ST", 2, '0') AS state_fips, "NAMELSAD" AS name, "LANGUAGE" AS language,
         lpad("ST", 2, '0') || lpad(coalesce("CNTY", ''), 3, '0') AS county, lpad(coalesce("MCD", ''), 5, '0') AS town,
         regexp_replace(regexp_replace(upper("NAMELSAD"), '\s+', ' ', 'g'), ' TOWN CITY$', ' TOWN') AS town_name
  FROM vra_sec203
  WHERE "FLAG_COV" = 1 AND "LANGUAGE" IS NOT NULL
), lists AS (
  SELECT DISTINCT determination_year FROM vra_sec203 WHERE determination_year IS NOT NULL
), years AS (
  SELECT y."Year", max(l.determination_year) AS determination_year
  FROM (SELECT DISTINCT "Year" FROM jurisdictions) y
  JOIN lists l ON l.determination_year <= y."Year"
  GROUP BY y."Year"
), offices AS (
  SELECT j.eavs_row_id, j."State_Abbr", s.state_fips, y.determination_year,
         j.county_fips_2020, j.county_fips_2022,
         regexp_replace(upper(trim(j."Jurisdiction_Name")), '\s+', ' ', 'g') AS office_name,
         CASE WHEN code(j.geo_resolution) IN ('municipal_board', 'unmapped', 'statewide', 'territory_statewide')
                   OR b.code IS NOT NULL OR left(j."FIPSCode", 5) = '23099' THEN NULL
              WHEN regexp_like(j."FIPSCode", '^\d{10}$') AND right(j."FIPSCode", 5) <> '00000'
              THEN left(j."FIPSCode", 2) || right(j."FIPSCode", 5)
              WHEN regexp_like(j.canonical_geo_id, '^\d{10}$') AND right(j.canonical_geo_id, 5) <> '00000'
              THEN left(j.canonical_geo_id, 2) || right(j.canonical_geo_id, 5)
              WHEN j."State_Abbr" = 'WI' AND regexp_like(j."FIPSCode", '^\d{5}$') THEN '55' || j."FIPSCode"
              WHEN s.state_fips IN ('09', '25', '44') THEN 'name' END AS town
  FROM jurisdictions j
  JOIN years y ON y."Year" = j."Year"
  LEFT JOIN dim_state s ON s."State_Abbr" = j."State_Abbr"
  LEFT JOIN (SELECT DISTINCT canonical_geo_id AS code FROM historical_places WHERE geo_resolution = 'municipal_board') b
    ON b.code = j."FIPSCode" OR b.code = j.canonical_geo_id
), keyed AS (
  -- Two Massachusetts towns have new Census codes. Alaska reports as one statewide office.
  SELECT o.*, CASE o.town WHEN '2555955' THEN '2556000' WHEN '2563270' THEN '2563345' ELSE o.town END AS town_code,
         CASE WHEN a.county IS NOT NULL THEN o.county_fips_2020 ELSE o.county_fips_2022 END AS county
  FROM offices o
  LEFT JOIN (SELECT DISTINCT determination_year, county FROM areas WHERE level = 'COUNTY') a
    ON a.determination_year = o.determination_year AND a.county = o.county_fips_2020
), matched AS (
  SELECT k.eavs_row_id, 'statewide' AS level, a.language, a.name
  FROM keyed k JOIN areas a ON a.determination_year = k.determination_year AND a.level = 'STATE' AND a.state_fips = k.state_fips
  UNION ALL
  SELECT k.eavs_row_id, 'county', a.language, a.name
  FROM keyed k JOIN areas a ON a.determination_year = k.determination_year AND a.level = 'COUNTY' AND a.county = k.county
  WHERE k.state_fips <> '02' AND right(a.county, 3) <> '000'
  UNION ALL
  SELECT k.eavs_row_id, 'statewide_ak_boroughs', a.language, a.name
  FROM keyed k JOIN areas a ON a.determination_year = k.determination_year AND a.level = 'COUNTY' AND a.state_fips = '02'
  WHERE k.state_fips = '02'
  UNION ALL
  SELECT k.eavs_row_id, 'mcd', a.language, a.name
  FROM keyed k JOIN areas a ON a.determination_year = k.determination_year AND a.level = 'MCD' AND a.state_fips || a.town = k.town_code
  UNION ALL
  SELECT k.eavs_row_id, 'mcd', a.language, a.name
  FROM keyed k JOIN areas a ON a.determination_year = k.determination_year AND a.level = 'MCD' AND a.state_fips = k.state_fips AND a.town_name = k.office_name
  WHERE k.town_code = 'name'
  UNION ALL
  -- Michigan reports by county, but the law names four of its towns.
  SELECT k.eavs_row_id, 'partial_county_mcd', a.language, a.name
  FROM keyed k
  JOIN (VALUES ('16720', '26005'), ('18560', '26159'), ('27740', '26005'), ('36280', '26163')) m (town, county)
    ON m.county = coalesce(k.county_fips_2020, k.county_fips_2022)
  JOIN areas a ON a.determination_year = k.determination_year AND a.level = 'MCD' AND a.state_fips = '26' AND a.town = m.town
)
SELECT DISTINCT k.eavs_row_id, k.determination_year, m.level, m.language, m.name
FROM keyed k
LEFT JOIN matched m ON m.eavs_row_id = k.eavs_row_id
