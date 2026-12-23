-- State-years flagged as a whole. Section-D and MEDSL advisories never flag the mail table.
WITH y AS (
  SELECT erratum_id, upper(trim(state_abbr)) AS state, code(scope) AS reach,
         CAST(trim(unnest(string_to_array(years, ';'))) AS BIGINT) AS "Year"
  FROM upstream_errata
)
SELECT "Year", state,
       bool_or(erratum_id = 'VT_S_TOWN_FIPS_SHIFT') AS is_vt_shift,
       bool_or(erratum_id = 'WI_2008_MAIL_RET_REJ_COLUMN_SWAP') AS is_mail_swap
FROM y
WHERE erratum_id = 'VT_S_TOWN_FIPS_SHIFT'
   OR (reach = 'statewide' AND erratum_id <> 'MA_2024_PWORKER_STATUTORY_FLOOR'
       AND right(erratum_id, 22) <> '_MEDSL_BLANKS_IN_OTHER')
   OR erratum_id IN ('AL_2014_PRE2020_TURNOUT_OMISSION', 'IA_2006_PRE2020_TURNOUT_PARTIAL',
       'MA_2006_PRE2020_TURNOUT_PARTIAL', 'VT_2006_PRE2020_TURNOUT_PARTIAL',
       'MD_2006_PRE2020_REPORTING_GAPS', 'NY_2006_PRE2020_REPORTING_GAPS',
       'WI_2006_PRE2020_REPORTING_GAPS')
GROUP BY "Year", state
