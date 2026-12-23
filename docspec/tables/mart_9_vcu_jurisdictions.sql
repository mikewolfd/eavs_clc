-- Towns and cities that run their own elections, one row per office and election year.
WITH reports AS (
  SELECT "Year", "State_Abbr", county_fips_2022, code, town, kind, county, measure, sum(value) AS value
  FROM town_reports
  GROUP BY "Year", "State_Abbr", county_fips_2022, code, town, kind, county, measure
), numbers AS (
  SELECT t."Year", t."State_Abbr", t.canonical_geo_id,
         sum(value) FILTER (WHERE measure = 'ma_sec_registered_voters') AS ma_sec_registered_voters,
         sum(value) FILTER (WHERE measure = 'ma_sec_ballots_cast') AS ma_sec_ballots_cast,
         sum(value) FILTER (WHERE measure = 'ma_sec_mail_ballots_mailed') AS ma_sec_mail_ballots_mailed,
         sum(value) FILTER (WHERE measure = 'ma_sec_mail_ballots_returned') AS ma_sec_mail_ballots_returned,
         sum(value) FILTER (WHERE measure = 'ma_sec_mail_ballots_accepted') AS ma_sec_mail_ballots_accepted,
         sum(value) FILTER (WHERE measure = 'ma_sec_mail_ballots_rejected') AS ma_sec_mail_ballots_rejected,
         sum(value) FILTER (WHERE measure = 'wi_list_maint_total_deactivated') AS wi_list_maint_total_deactivated,
         sum(value) FILTER (WHERE measure = 'wi_list_maint_no_response') AS wi_list_maint_no_response,
         sum(value) FILTER (WHERE measure = 'ri_rla_batches_audited') AS ri_rla_batches_audited,
         sum(value) FILTER (WHERE measure = 'ri_rla_ballots_audited') AS ri_rla_ballots_audited,
         sum(value) FILTER (WHERE measure = 'me_absentee_ballots_accepted') AS me_absentee_ballots_accepted,
         sum(value) FILTER (WHERE measure = 'me_absentee_ballots_rejected') AS me_absentee_ballots_rejected,
         sum(value) FILTER (WHERE measure = 'publici_distinct_site_count') AS publici_distinct_site_count,
         sum(value) FILTER (WHERE measure = 'publici_distinct_precinct_count') AS publici_distinct_precinct_count,
         sum(value) FILTER (WHERE measure = 'mohr_vcu_total_expenditure_usd') AS mohr_vcu_total_expenditure_usd,
         sum(value) FILTER (WHERE measure = 'comptroller_vcu_spend_total_usd') AS comptroller_vcu_spend_total_usd,
         sum(value) FILTER (WHERE measure = 'irs990_vcu_grants_usd') AS irs990_vcu_grants_usd,
         sum(value) FILTER (WHERE measure = 'medsl_votes') AS medsl_votes,
         sum(value) FILTER (WHERE measure = 'medsl_votes_dem') AS medsl_votes_dem,
         sum(value) FILTER (WHERE measure = 'medsl_votes_rep') AS medsl_votes_rep,
         sum(value) FILTER (WHERE measure = 'nyt_votes') AS nyt_votes,
         sum(value) FILTER (WHERE measure = 'nyt_votes_dem') AS nyt_votes_dem,
         sum(value) FILTER (WHERE measure = 'nyt_votes_rep') AS nyt_votes_rep
  FROM reports r
  -- The join is only fast when every column is compared in the same way.
  JOIN towns t ON t."Year" IS NOT DISTINCT FROM r."Year" AND t."State_Abbr" IS NOT DISTINCT FROM r."State_Abbr"
    AND t.county_fips_2022 IS NOT DISTINCT FROM r.county_fips_2022 AND t.code IS NOT DISTINCT FROM r.code
    AND t.town IS NOT DISTINCT FROM r.town AND t.kind IS NOT DISTINCT FROM r.kind AND t.county IS NOT DISTINCT FROM r.county
  GROUP BY t."Year", t."State_Abbr", t.canonical_geo_id
), languages AS (
  SELECT eavs_row_id, count(DISTINCT language) FILTER (WHERE level = 'mcd') AS vra_sec203_mcd_language_count
  FROM language_coverage
  GROUP BY eavs_row_id
), grades AS (
  SELECT "State_Abbr", min(coa_scope_grade) AS comptroller_vcu_coa_scope_grade FROM state_comptroller_spending GROUP BY "State_Abbr"
), joined AS (
  -- Where the number of registered voters is missing or left out, the ballots cast show how small the place is.
  SELECT o.*, coalesce(eavs_regist_tot, eavs_turnout_tot) AS voters, n.* EXCEPT ("Year", "State_Abbr", canonical_geo_id), l.vra_sec203_mcd_language_count, g.comptroller_vcu_coa_scope_grade,
         coalesce(e.pollworker_floor, false) AS pollworker_floor,
         f.any_error IS TRUE OR e.any_error IS TRUE OR e.pollworker_floor IS TRUE AS has_upstream_errata_flag,
         f.registration_error IS TRUE AS registration_error, f.any_error IS TRUE AND c.pollworker_swap IS TRUE AS pollworker_swap,
         impossible_mail(eavs_mail_trans_tot, eavs_mail_ret, eavs_mail_count, eavs_mail_rej_tot, eavs_turnout_mail) AS is_impossible,
         (eavs_mail_ret > eavs_mail_trans_tot) IS TRUE AS is_over_sent,
         counted_as_sent(o."Year", o."State_Abbr", eavs_mail_trans_tot, eavs_mail_ret, eavs_mail_count, eavs_mail_rej_tot) AS counted_as_sent,
         nullif(coalesce(eavs_turnout_ed, CASE WHEN a.turnout_ed IN (-88, -77) THEN 0.0 END)
                + coalesce(eavs_turnout_ev, CASE WHEN a.turnout_ev IN (-88, -77) THEN 0.0 END), 0.0) AS in_person,
         coalesce(v.verifier_has_paperless_dre, w.verifier_has_paperless_dre) AS vv_has_paperless_dre,
         coalesce(v.dre_agreement_status, w.dre_agreement_status) AS vv_dre_agreement_status
  FROM town_offices o
  LEFT JOIN state_errors e ON e."Year" = o."Year" AND e."State_Abbr" = o."State_Abbr"
  LEFT JOIN office_errors f ON f."Year" = o."Year" AND f."State_Abbr" = o."State_Abbr" AND f.fips_10_digit = o.fips_10_digit
  LEFT JOIN county_errors c ON c."Year" = o."Year" AND c."State_Abbr" = o."State_Abbr" AND c.county_fips_2022 = o.county_fips_2022
  LEFT JOIN timeseries_sentinels a ON a.eavs_row_id = o.eavs_row_id
  LEFT JOIN verified_voting_dre_audit_2024_jurisdiction v ON v.eavs_row_id = o.eavs_row_id
  LEFT JOIN verified_voting_dre_audit_2024_jurisdiction w ON w."Year" = o."Year" AND w."State_Abbr" = o."State_Abbr" AND w.fips_10_digit = o.fips_10_digit
  LEFT JOIN languages l ON l.eavs_row_id = o.eavs_row_id
  LEFT JOIN numbers n ON n."Year" = o."Year" AND n."State_Abbr" = o."State_Abbr" AND n.canonical_geo_id = o.canonical_geo_id
  LEFT JOIN grades g ON g."State_Abbr" = o."State_Abbr"
)
SELECT * EXCEPT (comptroller_vcu_coa_scope_grade, voters),
       vcu_admin_grain("State_Abbr", "Jurisdiction_Name", geo_resolution) AS vcu_admin_grain,
       geo_resolution = 'multi_county' AS is_multi_county_vcu,
       pollworker_floor AS eavs_pworker_statutory_floor_flag,
       eavs_remov_novote AS eavs_remov_novote_a12e,
       (voters < 100) IS TRUE AS das_small_area_risk_flag,
       too_few(voters) OR too_few(eavs_mail_trans_tot) OR too_few(eavs_mail_ret) OR too_few(eavs_prov_tot)
         OR too_few(in_person) AS small_n_suppressed_flag,
       unless(too_few(voters), proportion(eavs_turnout_tot, eavs_regist_tot)) AS eavs_turnout_rate_registered,
       unless(too_few(voters) OR too_few(eavs_mail_trans_tot) OR is_impossible OR is_over_sent OR counted_as_sent,
              proportion(eavs_mail_ret, eavs_mail_trans_tot)) AS eavs_mail_return_rate,
       unless(too_few(voters) OR too_few(eavs_mail_ret) OR is_impossible OR (is_over_sent AND NOT counted_as_sent),
              proportion(eavs_mail_rej_tot, eavs_mail_ret)) AS eavs_mail_rejection_rate,
       unless(too_few(voters) OR registration_error, proportion(eavs_remov_tot, eavs_regist_tot)) AS eavs_purge_rate_tot,
       unless(too_few(voters) OR too_few(eavs_prov_tot), proportion(eavs_prov_rej, eavs_prov_tot)) AS eavs_provisional_rejection_rate,
       unless(too_few(voters) OR too_few(in_person) OR pollworker_floor OR pollworker_swap OR eavs_pworker_tot < 1,
              share(in_person, eavs_pworker_tot)) AS eavs_voters_per_pollworker,
       CASE WHEN comptroller_vcu_spend_total_usd IS NOT NULL THEN comptroller_vcu_coa_scope_grade END AS comptroller_vcu_coa_scope_grade,
       vra_sec203_mcd_language_count > 0 AS vra_sec203_mcd_covered,
       -- The New York Times map fills in where the official results have no town.
       coalesce(medsl_votes, nyt_votes) AS precinct_pres_votes_total,
       CASE WHEN medsl_votes IS NULL THEN nyt_votes_dem ELSE medsl_votes_dem END AS precinct_pres_votes_dem,
       CASE WHEN medsl_votes IS NULL THEN nyt_votes_rep ELSE medsl_votes_rep END AS precinct_pres_votes_rep,
       CASE WHEN medsl_votes IS NOT NULL THEN 'medsl_2024_official' WHEN nyt_votes IS NOT NULL THEN 'nyt_2024_pres' END AS precinct_pres_source
FROM joined
