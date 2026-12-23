-- Survey rows for adding up a county, without the numbers that would make its total wrong. Vermont's
-- town codes were shifted in some years, so its numbers for those years are dropped too.
SELECT j.eavs_row_id, j."Year", j."State_Abbr", j.county_fips_2022, nullif(trim(j.county_fips_2020), '') AS county_fips_2020,
       code(j.geo_resolution) AS geo_resolution,
       length(j."FIPSCode") = 10 AND right(j."FIPSCode", 5) <> '00000' AS has_town_code,
       t.any_error IS TRUE AS any_error,
       t.registration_error IS TRUE AS registration_error, j.regist_tot_jump_flag, j.regist_tot AS regist_tot_filed,
       {each number in timeseries: unless(s.shifted OR regexp_like('$c', j.wrong_county), j.$c) AS $c}
FROM jurisdictions j
LEFT JOIN office_errors t ON t."Year" = j."Year" AND t."State_Abbr" = j."State_Abbr" AND t.fips_10_digit = j."FIPSCode"
LEFT JOIN (
  SELECT "Year", "State_Abbr", true AS shifted FROM known_errors WHERE rule = 'vt_shift_state_years'
) s ON s."Year" = j."Year" AND s."State_Abbr" = j."State_Abbr"
WHERE j.county_fips_2022 IS NOT NULL
