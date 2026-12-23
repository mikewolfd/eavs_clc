-- Survey rows that have a county. Vermont's town codes were shifted in some years, so its
-- numbers for those years are dropped.
SELECT j.eavs_row_id, j."Year", j."State_Abbr", j.county_fips_2022, nullif(trim(j.county_fips_2020), '') AS county_fips_2020,
       code(j.geo_resolution) AS geo_resolution,
       length(j."FIPSCode") = 10 AND right(j."FIPSCode", 5) <> '00000' AS has_town_code,
       t.any_error IS TRUE AS any_error,
       t.registration_error IS TRUE AS registration_error,
       {each number in timeseries: unless(s.shifted, j.$c) AS $c}
FROM jurisdictions j
LEFT JOIN (
  SELECT "Year", "State_Abbr", place, bool_or(rule = 'all_juris_fips10_keys') AS any_error,
         bool_or(rule = 'mart3_mask_juris_fips10') AS registration_error
  FROM known_errors
  GROUP BY "Year", "State_Abbr", place
) t ON t."Year" = j."Year" AND t."State_Abbr" = j."State_Abbr" AND t.place = j."FIPSCode"
LEFT JOIN (
  SELECT "Year", "State_Abbr", true AS shifted FROM known_errors WHERE rule = 'vt_shift_state_years'
) s ON s."Year" = j."Year" AND s."State_Abbr" = j."State_Abbr"
WHERE j.county_fips_2022 IS NOT NULL
