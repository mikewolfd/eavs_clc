-- Known errors that affect one county in one year.
SELECT "Year", "State_Abbr", place AS county_fips_2022,
       bool_or(rule = 'all_county_keys') AS any_error,
       bool_or(rule = 'mart3_mask_counties') AS registration_error,
       bool_or(rule = 'mart3_sentinel_mask_counties') AS voter_roll_error,
       bool_or(rule = 'mail_swap_counties') AS mail_swap,
       bool_or(rule = 'pollworker_swap_counties') AS pollworker_swap,
       bool_or(rule = 'turnout_errata_counties') AS turnout_error
FROM known_errors
WHERE length(place) = 5
GROUP BY "Year", "State_Abbr", place
