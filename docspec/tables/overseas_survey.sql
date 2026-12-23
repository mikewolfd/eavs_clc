-- The federal survey of military and overseas voters, without its notes sheets.
SELECT "Year", code(fvap_survey_series) AS series, upper(state_raw) AS place,
       reported(record_count) AS records, coalesce(code(fvap_source_table), '') AS sheet,
       CASE WHEN table_scope IS NULL THEN code(fvap_survey_series) IN ('adm', 'ocps', 'vao')
            ELSE code(table_scope) LIKE 'survey_%' END AS is_voter_survey
FROM fvap_pevs_uocava
WHERE coalesce(code(fvap_source_table), '') NOT LIKE '%data dictionary%'
