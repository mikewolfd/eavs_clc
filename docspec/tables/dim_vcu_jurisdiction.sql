-- Every office that reports to the survey, with its latest name and county. Michigan's towns and
-- Connecticut's towns are added where the survey itself doesn't list them.
WITH offices AS (
  SELECT canonical_geo_id,
         first_value(j."State_Abbr" ORDER BY "Year" DESC, eavs_row_id DESC) AS "State_Abbr",
         first_value("Jurisdiction_Name" ORDER BY "Year" DESC, eavs_row_id DESC) FILTER (WHERE "Jurisdiction_Name" IS NOT NULL) AS name,
         first_value("FIPSCode" ORDER BY "Year" DESC, eavs_row_id DESC) FILTER (WHERE "FIPSCode" IS NOT NULL) AS fips,
         first_value(county_fips_2022 ORDER BY "Year" DESC, eavs_row_id DESC) FILTER (WHERE county_fips_2022 IS NOT NULL) AS county_2022,
         first_value(county_fips_2020 ORDER BY "Year" DESC, eavs_row_id DESC) FILTER (WHERE county_fips_2020 IS NOT NULL) AS county_2020,
         coalesce(first_value(code(geo_resolution) ORDER BY "Year" DESC, eavs_row_id DESC), 'unmapped') AS geo_resolution,
         array_sort(array_agg(DISTINCT "Year")) AS years
  FROM jurisdictions j
  WHERE canonical_geo_id IS NOT NULL
  GROUP BY canonical_geo_id
), connecticut AS (
  SELECT lpad(legacy_cousub_fips, 10, '0') AS id, upper(town_name) || ' TOWN' AS name,
         left(lpad(legacy_cousub_fips, 10, '0'), 5) AS county_2020, planning_region_fips AS county_2022
  FROM ct_towns
), listed AS (
  SELECT o.canonical_geo_id, o."State_Abbr", coalesce(o.name, c.name) AS name, coalesce(o.fips, c.id) AS fips,
         CASE WHEN geo_resolution NOT IN ('multi_county', 'statewide', 'territory_statewide') THEN coalesce(o.county_2022, c.county_2022) END AS county_2022,
         CASE WHEN geo_resolution NOT IN ('multi_county', 'statewide', 'territory_statewide') THEN coalesce(o.county_2020, c.county_2020) END AS county_2020,
         o.geo_resolution, o.years, CAST(NULL AS VARCHAR) AS kind
  FROM offices o
  LEFT JOIN connecticut c ON c.id = o.canonical_geo_id AND o."State_Abbr" = 'CT'
  UNION ALL
  SELECT id, 'CT', name, id AS fips, county_2022, county_2020, 'municipality_single_county', NULL, 'town'
  FROM connecticut
  WHERE NOT EXISTS (
    SELECT 1 FROM offices
    WHERE "State_Abbr" = 'CT' AND geo_resolution IN ('municipality_single_county', 'multi_county', 'municipal_board')
  )
  UNION ALL
  SELECT 'MI_COA_' || jurisdiction_id, 'MI', max(name), NULL, max(county_fips_2022), max(county_fips_2020), 'municipality_single_county', NULL,
         CASE max(code(jurisdiction_type)) WHEN 'charter_township' THEN 'township' ELSE max(code(jurisdiction_type)) END
  FROM mi_wa_va_actuals
  WHERE "State_Abbr" = 'MI' AND code(jurisdiction_type) IN ('city', 'township', 'charter_township', 'village')
  GROUP BY jurisdiction_id
), named AS (
  SELECT l.*, s.state_fips, trim(regexp_replace(upper(l.name), '\s+-\s+.*$', '')) AS office,
         l.geo_resolution IN ('municipality_single_county', 'multi_county', 'municipal_board') AS is_sub_county
  FROM listed l
  JOIN dim_state s ON s."State_Abbr" = l."State_Abbr"
)
SELECT n.canonical_geo_id, n."State_Abbr", n.name AS "Jurisdiction_Name", place_name(n.name) AS normalized_muni_name,
       n.fips AS fips_10_digit,
       CASE WHEN n.geo_resolution <> 'municipality_single_county' THEN NULL
            WHEN regexp_like(n.fips, '^\d{10}$') AND left(n.fips, 2) = n.state_fips AND left(n.fips, 5) <> '23099' AND right(n.fips, 5) <> '00000' THEN n.fips
            WHEN regexp_like(n.canonical_geo_id, '^\d{10}$') AND left(n.canonical_geo_id, 2) = n.state_fips
                 AND left(n.canonical_geo_id, 5) <> '23099' AND right(n.canonical_geo_id, 5) <> '00000' THEN n.canonical_geo_id
            END AS cousub_geoid_10,
       d.county_fips_2022, n.county_2020 AS county_fips_2020, n.geo_resolution,
       CASE WHEN n.geo_resolution IN ('county', 'statewide', 'territory_statewide', 'municipal_board') THEN n.geo_resolution
            WHEN n.kind IS NOT NULL THEN n.kind
            WHEN n."State_Abbr" = 'NH' AND regexp_like(n.office, '\s(0*[1-9]\d*|WARD\s+0*[1-9]\d*)$') THEN 'ward'
            WHEN regexp_like(n.office, '^CITY OF | CITY$') THEN 'city'
            WHEN n."State_Abbr" = 'NH' THEN 'town'
            WHEN regexp_like(n.office, '^VILLAGE OF | VILLAGE$') THEN 'village'
            WHEN regexp_like(n.office, '^(CHARTER )?TOWNSHIP OF | (TOWNSHIP|TWP)$') THEN 'township'
            WHEN regexp_like(n.office, '\bWARD\b|\s0*[1-9]\d*$') THEN 'ward'
            WHEN regexp_like(n.office, '^TOWN OF | TOWN$') OR n.is_sub_county THEN 'town'
            WHEN s.is_territory THEN 'territory_statewide'
            WHEN n."State_Abbr" = 'AK' OR regexp_like(n.office, 'UOCAVA|STATEWIDE') THEN 'statewide'
            ELSE 'town' END AS vcu_admin_grain,
       n.geo_resolution = 'multi_county' AS is_multi_county_vcu, n.is_sub_county AS is_sub_county_vcu,
       n."State_Abbr" = 'VT' AND n.is_sub_county AND array_has_any(n.years, make_array(2014, 2016, 2020, 2024)) AS vt_shift_quarantine_flag,
       n.years[1] AS first_eavs_year, n.years[-1] AS last_eavs_year, coalesce(array_to_string(n.years, ','), '') AS reporting_years_csv
FROM named n
JOIN dim_state s ON s."State_Abbr" = n."State_Abbr"
LEFT JOIN dim_county_2022 d ON d.county_fips_2022 = n.county_2022
