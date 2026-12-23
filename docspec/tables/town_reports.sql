-- Every number that a state, a survey or a tax filing gives for a town or city, one row each, with
-- the place as that source writes it. `towns` finds the office.
WITH maine AS (
  SELECT "Year", municipality, ballot_count AS ballots, upper(ballot_status) AS status
  FROM maine_mail_ballots
  WHERE NOT regexp_like(municipality, '^total\b', 'i')
    AND NOT (county_code IS NULL AND regexp_like(municipality, ':\s*\d+'))
), mohr AS (
  -- The survey lists some towns twice.
  SELECT "Year", "State_Abbr", max(county_fips_2022) AS county_fips_2022, code, max(jurisdiction_name) AS name, max(kind) AS kind,
         max(reported(total_expenditure)) AS spent
  FROM (
    SELECT *, coalesce(jurisdiction_fips_10, ct_town_fips) AS code, upper(jurisdiction_type) AS kind FROM mohr_general_finance
  ) m
  WHERE kind IS NULL OR kind NOT IN ('STATE', 'COUNTY')
  GROUP BY "Year", "State_Abbr", code, coalesce(code, concat_ws('|', county_fips_2022, town_key(jurisdiction_name), kind))
), grants AS (
  -- Names on grants often end with the office or the state, as in CITY OF CHELSEA MA - ELECTIONS.
  SELECT "Year", "State_Abbr", county_fips_2022, total_grant_usd,
         CASE WHEN regexp_like(short_name, '^$| OF$') THEN recipient_name ELSE short_name END AS name
  FROM (
    SELECT *, regexp_replace(recipient_name, '([\s,/-]+(\([^)]*\)|(DEPARTMENT|DEPT\.?) OF (ELECTIONS?|(TOWN|CITY) CLERK|FINANCE|VOTER REGISTRATION)|(BOARD|COMMISSION) OF (ELECTION COMMISSIONERS|ELECTIONS|REGISTRARS)|(TOWN AND CITY|CITY|TOWN|TOWNSHIP|VILLAGE|MUNICIPAL) CLERK(''?S)?|CLERK(''?S)?|REGISTRARS?''?S?( OF VOTERS)?|VOTER REGISTRATION|ELECTIONS?|OFFICE(ELECTIONS)?|ADMINISTRATION|COMMISSION|DEPARTMENT|DEPT\.?|BOARD|DIVISION|DEVSION|AUTHORITY|ACCOUNTING (&|AND) FINANCE|FINANCE|STATE DISBURSEMENT ACCOUNT|GENERAL FUND|TREASURER(''?S)?|CT|CONN\.?|CONNECTICUT|MA|MASS\.?|MASSACHUSETTS|ME|MAINE|NH|N\.H\.|NEW HAMPSHIRE|RI|R\.I\.|RHODE ISLAND|VT|VERMONT|WI|WIS\.?|WISCONSIN|IL|ILL\.?|ILLINOIS|MO|MISSOURI))+$', '') AS short_name
    FROM local_grants
  ) g
  WHERE NOT regexp_like(recipient_name, '^(THE )?COUNTY OF\b')
    AND (NOT regexp_like(recipient_name, '\bCOUNTY\b') OR regexp_like(recipient_name, '^(THE )?((CHARTER )?TOWNSHIP|CITY|TOWN|VILLAGE|BOROUGH) OF\b'))
), results AS (
  SELECT * FROM medsl_2024_precincts
  WHERE office = 'US PRESIDENT' AND coalesce(upper(stage), 'GEN') = 'GEN' AND votes >= 0
    AND NOT is_mode_total_duplicate AND NOT special AND NOT is_residual_or_non_candidate
), reports AS (
  SELECT "Year", 'MA' AS "State_Abbr", CAST(NULL AS VARCHAR) AS county_fips_2022, CAST(NULL AS VARCHAR) AS code,
         jurisdiction_name AS name, CAST(NULL AS VARCHAR) AS kind,
         make_array(named_struct('measure', 'ma_sec_registered_voters', 'value', registered_voters)) AS numbers
  FROM ma_registration WHERE coalesce(lower(geo_level), 'municipality') = 'municipality'
  UNION ALL
  SELECT "Year", 'MA', NULL, NULL, town_name, NULL, make_array(
    named_struct('measure', 'ma_sec_ballots_cast', 'value', ballots_cast),
    named_struct('measure', 'ma_sec_mail_ballots_mailed', 'value', mail_ballots_mailed),
    named_struct('measure', 'ma_sec_mail_ballots_returned', 'value', mail_ballots_returned),
    named_struct('measure', 'ma_sec_mail_ballots_accepted', 'value', mail_ballots_accepted),
    named_struct('measure', 'ma_sec_mail_ballots_rejected', 'value', mail_ballots_rejected))
  FROM ma_turnout
  UNION ALL
  -- Wisconsin reports in odd years for the election the year after.
  SELECT "Year" + "Year" % 2, 'WI', county_fips_2022, NULL, municipality, NULL, make_array(
    named_struct('measure', 'wi_list_maint_total_deactivated', 'value', total_deactivated),
    named_struct('measure', 'wi_list_maint_no_response', 'value', no_response))
  FROM wi_list_maintenance
  UNION ALL
  SELECT "Year", 'RI', NULL, NULL, municipality, NULL, make_array(
    named_struct('measure', 'ri_rla_batches_audited', 'value', 1.0),
    named_struct('measure', 'ri_rla_ballots_audited', 'value', ballots_in_batch))
  FROM ri_rla_batches
  UNION ALL
  SELECT "Year", 'ME', NULL, NULL, municipality, NULL, make_array(
    named_struct('measure', 'me_absentee_ballots_accepted', 'value', CASE WHEN status IN ('ACT', 'ACU', 'ACH') THEN coalesce(ballots, 0.0) ELSE 0.0 END),
    named_struct('measure', 'me_absentee_ballots_rejected', 'value', CASE WHEN status IN ('REJ', 'RNC') THEN coalesce(ballots, 0.0) ELSE 0.0 END))
  FROM maine
  UNION ALL
  -- Wisconsin's names start with the county, as in ADAMS | CITY OF WISCONSIN DELLS.
  SELECT "Year", "State_Abbr", NULL, NULL, regexp_replace(jurisdiction_name, '^(.*) \| (.*)$', '$2 - $1 COUNTY'), NULL, make_array(
    named_struct('measure', 'publici_distinct_site_count', 'value', distinct_site_count),
    named_struct('measure', 'publici_distinct_precinct_count', 'value', distinct_precinct_count))
  FROM publici_polling WHERE "Year" <= 2020
  UNION ALL
  SELECT "Year", "State_Abbr", county_fips_2022, code, name, kind,
         make_array(named_struct('measure', 'mohr_vcu_total_expenditure_usd', 'value', spent))
  FROM mohr
  UNION ALL
  SELECT "Year", "State_Abbr", county_fips_2022, ct_town_fips, jurisdiction_name, upper(jurisdiction_type),
         make_array(named_struct('measure', 'comptroller_vcu_spend_total_usd', 'value', reported_amount_usd))
  FROM state_comptroller_spending
  WHERE "State_Abbr" IN ('CT', 'WI') AND (lower(jurisdiction_type) = 'county') IS NOT TRUE
  UNION ALL
  SELECT "Year", "State_Abbr", county_fips_2022, NULL, name, NULL,
         make_array(named_struct('measure', 'irs990_vcu_grants_usd', 'value', total_grant_usd))
  FROM grants
  UNION ALL
  -- New Hampshire's cities report by ward. Massachusetts gives the town only in the precinct's name.
  SELECT 2024, "State_Abbr", county_fips_2022, CASE WHEN "State_Abbr" <> 'MA' THEN jurisdiction_fips END,
         CASE "State_Abbr" WHEN 'MA' THEN regexp_replace(precinct, '_ward\d+.*$', '', 'i')
           WHEN 'NH' THEN concat_ws(' ', coalesce(jurisdiction_name, regexp_replace(precinct, '\b(WARD|WD)\s*\d+.*$', '', 'i')),
                                    regexp_match(precinct, '\b((?:WARD|WD)\s*\d+)', 'i')[1])
           ELSE coalesce(jurisdiction_name, precinct) END, NULL, make_array(
    named_struct('measure', 'medsl_votes', 'value', votes),
    named_struct('measure', 'medsl_votes_dem', 'value', CASE WHEN upper(party_simplified) = 'DEMOCRAT' THEN votes ELSE 0.0 END),
    named_struct('measure', 'medsl_votes_rep', 'value', CASE WHEN upper(party_simplified) = 'REPUBLICAN' THEN votes ELSE 0.0 END))
  FROM results
  UNION ALL
  SELECT 2024, "State_Abbr", county_fips_2022, CASE WHEN regexp_like("GEOID", '^\d{10}$') THEN "GEOID" END,
         regexp_replace(regexp_replace("GEOID", '^\d{5}-(\d{3}-)?', ''), '\s+((WARD\s+\S+\s+)?PRECINCT|WARDS?)\s+.*$', '', 'i'), NULL, make_array(
    named_struct('measure', 'nyt_votes', 'value', votes_total),
    named_struct('measure', 'nyt_votes_dem', 'value', votes_dem),
    named_struct('measure', 'nyt_votes_rep', 'value', votes_rep))
  FROM nyt_2024_precincts WHERE votes_total >= 0
), spelled AS (
  SELECT "Year", "State_Abbr", county_fips_2022, town_code(code) AS code, town_key(name) AS town,
         coalesce(town_kind(kind), town_kind(name)) AS kind, town_key(regexp_match(name, ' - (.+) COUNTY$', 'i')[1]) AS county, numbers
  FROM reports
)
SELECT * EXCEPT (pair), pair['measure'] AS measure, pair['value'] AS value
FROM (SELECT * EXCEPT (numbers), unnest(numbers) AS pair FROM spelled) s
