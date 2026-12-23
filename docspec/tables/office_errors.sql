-- Known errors that affect one town or city in one year.
SELECT "Year", "State_Abbr", place AS fips_10_digit,
       bool_or(rule = 'all_juris_fips10_keys') AS any_error,
       bool_or(rule = 'mart3_mask_juris_fips10') AS registration_error
FROM known_errors
WHERE length(place) = 10
GROUP BY "Year", "State_Abbr", place
