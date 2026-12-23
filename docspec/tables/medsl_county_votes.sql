-- Presidential votes added up from counties.
SELECT "Year", "State_Abbr",
       count(*) FILTER (WHERE medsl_matched) AS matched,
       sum(votes) AS votes,
       bool_or(medsl_blanks_folded_into_other_flag) AS blanks_in_other
FROM eavs_medsl_presidential
GROUP BY "Year", "State_Abbr"
