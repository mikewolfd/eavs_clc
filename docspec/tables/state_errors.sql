-- One row per state and year with a known error that covers the whole state.
SELECT "Year", "State_Abbr",
       bool_or(rule = 'all_state_year_keys') AS any_error,
       bool_or(rule = 'turnout_errata_state_years') AS turnout_error,
       bool_or(rule = 'pollworker_floor_state_years') AS pollworker_floor,
       bool_or(rule = 'medsl_blanks_folded_state_years') AS blanks_in_other
FROM known_errors
WHERE place IS NULL
GROUP BY "Year", "State_Abbr"
