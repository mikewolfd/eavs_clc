-- One row per town or city office and year, with its survey totals. An office listed twice in a
-- year, once without its numbers, is counted once.
WITH rows AS (
  SELECT j.*, code(j.geo_resolution) AS resolution, s.town_codes_shifted,
         row_number() OVER (PARTITION BY j."Year", j."State_Abbr", j.canonical_geo_id
                            ORDER BY reported(j.regist_tot) IS NULL, j.eavs_row_id) AS choice
  FROM jurisdictions j
  LEFT JOIN state_errors s ON s."Year" = j."Year" AND s."State_Abbr" = j."State_Abbr"
  WHERE code(j.geo_resolution) IN ('municipality_single_county', 'multi_county', 'municipal_board')
    AND j.canonical_geo_id IS NOT NULL
), offices AS (
  SELECT "Year", "State_Abbr", canonical_geo_id,
         first_value(eavs_row_id ORDER BY choice) AS eavs_row_id,
         first_value("Jurisdiction_Name" ORDER BY choice) FILTER (WHERE "Jurisdiction_Name" IS NOT NULL) AS "Jurisdiction_Name",
         first_value("FIPSCode" ORDER BY choice) FILTER (WHERE "FIPSCode" IS NOT NULL) AS fips,
         first_value(county_fips_2022 ORDER BY choice) FILTER (WHERE county_fips_2022 IS NOT NULL) AS county_2022,
         first_value(county_fips_2020 ORDER BY choice) FILTER (WHERE county_fips_2020 IS NOT NULL) AS county_fips_2020,
         first_value(resolution ORDER BY choice) AS geo_resolution,
         bool_or(town_codes_shifted) IS TRUE AS vt_shift_quarantine_flag,
         -- Vermont's town codes were shifted in some years, so its numbers for those years are dropped.
         {each number in timeseries: sum(unless(town_codes_shifted OR regexp_like('$c', wrong_row), reported($c))) AS eavs_$c}
  FROM rows
  GROUP BY "Year", "State_Abbr", canonical_geo_id
)
SELECT * EXCEPT (fips, county_2022),
       CASE WHEN geo_resolution <> 'multi_county' THEN county_2022 END AS county_fips_2022,
       CASE WHEN regexp_like(fips, '^\d{10}$') THEN fips
            WHEN regexp_like(canonical_geo_id, '^\d{10}$') THEN canonical_geo_id END AS fips_10_digit
FROM offices
