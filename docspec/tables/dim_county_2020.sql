-- Counties as they were in 2020.
SELECT code AS county_fips_2020, state_fips, "State_Abbr", county_name,
       "State_Abbr" = 'CT' AND code < '09110' AS is_ct_legacy_county,
       is_renamed AS is_historical_override
FROM county_codes
WHERE version = 2020
