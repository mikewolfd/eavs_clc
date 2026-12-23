-- One election budget per county and year. Budgets for elections alone come first. A county with
-- none gets its whole clerk or administration budget, marked as not comparable.
WITH rows AS (
  SELECT * EXCEPT (coa_scope_grade),
         coalesce(coa_scope_grade, CASE WHEN is_preferred_source IS NOT FALSE THEN 'election_only' END) AS coa_scope_grade
  FROM county_election_budgets_harmonized
), new_rows AS (
  -- Michigan, Washington and Virginia audits that the combined file doesn't have yet.
  SELECT m.*, m.election_spend_operating_usd IS NOT NULL AND m.election_spend_capital_usd IS NOT NULL
           AND (m.election_spend_capital_usd > 0 OR (lower(m.cost_class) = 'split_op_cap' AND m.source_system <> 'wa_sao_fit')) AS is_split,
         lower(m.cost_class) IN ('operating', 'split_op_cap') AS has_operating
  FROM mi_wa_va_county_rollup m
  LEFT ANTI JOIN rows r
    ON r."Year" = m."Year" AND r.county_fips_2022 = m.county_fips_2022 AND r.source_system = m.source_system
   AND r.coa_scope_grade = m.coa_scope_grade AND r.spend_basis = m.spend_basis
), combined AS (
  SELECT "Year", "State_Abbr", county_fips_2022, source_system, coa_scope_grade, authority_coverage_tier, spend_basis, cost_class,
         data_quality_flag, is_preferred_source, coalesce(is_headline_comparable, false) AS is_headline_comparable,
         election_spend_total_usd, election_spend_operating_usd, election_spend_capital_usd, election_spend_debt_usd,
         cycle4_operating_spend_per_active_voter, cycle4_total_spend_per_active_voter,
         alfin_code89_general_gov_usd, alfin_total_direct_exp_usd, alfin_survey_kind, alfin_has_county_gov, alfin_unit_scope,
         election_share_of_county_budget, false AS is_new
  FROM rows
  UNION ALL
  SELECT "Year", "State_Abbr", county_fips_2022, source_system, coa_scope_grade, authority_coverage_tier, spend_basis, NULL,
         data_quality_flag, NULL, coalesce(is_headline_comparable, false),
         election_spend_total_usd,
         CASE WHEN coa_scope_grade = 'election_only' AND election_spend_total_usd IS NOT NULL AND (is_split OR has_operating) THEN election_spend_operating_usd END,
         CASE WHEN coa_scope_grade = 'election_only' AND election_spend_total_usd IS NOT NULL AND is_split THEN election_spend_capital_usd END,
         election_spend_debt_usd, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, true
  FROM new_rows
), tiered AS (
  SELECT * EXCEPT (authority_coverage_tier),
         coalesce(authority_coverage_tier,
           CASE WHEN code(coa_scope_grade) = 'county_clerk_partial_authority' OR code(source_system) = 'wi_dor_cmreb' THEN 'county_gov_only'
                WHEN code(source_system) = 'ct_opm_ucoa' THEN 'planning_region_town_rollup'
                WHEN code(source_system) = 'va_apa_exhibit_c1' OR "State_Abbr" IN ('VA', 'MO', 'MD', 'NV', 'DC') THEN 'county_or_independent_city_full_authority'
                ELSE 'county_gov_full_authority' END) AS tier
  FROM combined
), usable AS (
  SELECT *, coa_scope_grade = 'election_only' AS is_elections_only,
         data_quality_flag IS NULL AND election_spend_total_usd > 0 AS is_clean,
         code(tier) = 'county_gov_only' AS is_county_only
  FROM tiered
), preferred AS (
  SELECT *,
         CASE WHEN bool_or(is_new) OVER () OR count(is_preferred_source) OVER () = 0
              THEN (is_elections_only AND is_clean AND NOT is_county_only) IS TRUE
                   AND row_number() OVER (PARTITION BY "Year", county_fips_2022, (is_elections_only AND is_clean AND NOT is_county_only) IS TRUE ORDER BY
                         CASE WHEN source_system IN ('ny_osc_st3', 'wa_sao_fit') THEN 1
                              WHEN source_system IN ('mi_treasury_f65', 'va_apa_exhibit_c1', 'ca_sco') THEN 2
                              WHEN source_system = 'wi_dor_cmreb' THEN 3
                              WHEN source_system = 'mohr_mit_opcap' THEN CASE WHEN cost_class = 'split_op_cap' THEN 4 ELSE 5 END
                              WHEN source_system = 'mohr_general' THEN 6 ELSE 7 END,
                         (spend_basis = 'actual_expenditure') IS NOT TRUE, source_system) = 1
              ELSE coalesce(is_preferred_source, false) END AS is_preferred
  FROM usable
), candidates AS (
  SELECT *, CASE WHEN is_preferred AND is_elections_only
                      AND (code(data_quality_flag) IN ('cross_source_gt10x_outlier', 'mi_partial_unit_panel', 'non_filer_audit_missing',
                             'boe_unreported_or_bundled', 'mohr_opcap_duplicate_conflict',
                             'mi_county_clerk_partial_authority_excludes_munis', 'nyc_five_borough_consolidated')) IS NOT TRUE THEN 1
                 WHEN coa_scope_grade = 'general_admin_proxy' AND is_clean THEN 2 END AS kind
  FROM preferred
  WHERE ("State_Abbr" = 'MI' AND is_county_only) IS NOT TRUE
), chosen AS (
  SELECT *, kind = 1 AS is_admissible_county_budget,
         row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY kind,
           CASE WHEN kind = 1 AND is_headline_comparable
                     AND (NOT is_new OR (spend_basis = 'actual_expenditure' AND NOT is_county_only AND is_clean)) THEN 0 ELSE 1 END,
           (spend_basis = 'actual_expenditure') IS NOT TRUE,
           CASE source_system WHEN 'ny_osc_st3' THEN 1 WHEN 'wa_sao_fit' THEN 2 WHEN 'mi_treasury_f65' THEN 3
                WHEN 'va_apa_exhibit_c1' THEN 4 WHEN 'ca_sco' THEN 5 WHEN 'mohr_mit_opcap' THEN 6
                WHEN 'mohr_general' THEN 7 WHEN 'wi_dor_cmreb' THEN 8 WHEN 'ct_opm_ucoa' THEN 9 ELSE 99 END,
           source_system) AS choice
  FROM candidates
  WHERE kind IS NOT NULL
)
SELECT coalesce(b."Year", f."Year") AS "Year", coalesce(b.county_fips_2022, f.county_fips_2022) AS county_fips_2022,
       CASE WHEN b.kind = 1 THEN b.election_spend_operating_usd END AS election_spend_operating_usd,
       CASE WHEN b.kind = 1 THEN b.election_spend_capital_usd END AS election_spend_capital_usd,
       b.election_spend_debt_usd, b.election_spend_total_usd,
       CASE WHEN b.kind = 1 THEN b.cycle4_operating_spend_per_active_voter END AS cycle4_operating_spend_per_active_voter,
       CASE WHEN b.kind = 1 THEN b.cycle4_total_spend_per_active_voter END AS cycle4_total_spend_per_active_voter,
       b.coa_scope_grade, b.tier AS coa_authority_tier, b.spend_basis, b.is_admissible_county_budget,
       b.is_headline_comparable AND b.kind = 1
         AND (NOT b.is_new OR (b.spend_basis = 'actual_expenditure' AND NOT b.is_county_only AND b.is_clean)) AS is_headline_comparable,
       b.source_system AS finance_harmonized_source,
       CASE WHEN b.kind = 1 AND b.alfin_code89_general_gov_usd > 0 AND b.alfin_total_direct_exp_usd > 0
            THEN b.election_share_of_county_budget END AS published_share,
       coalesce(CASE WHEN b.alfin_code89_general_gov_usd > 0 THEN b.alfin_code89_general_gov_usd END, f.alfin_code89_general_gov_usd) AS alfin_code89_general_gov_usd,
       coalesce(CASE WHEN b.alfin_total_direct_exp_usd > 0 THEN b.alfin_total_direct_exp_usd END, f.alfin_total_direct_exp_usd) AS alfin_total_direct_exp_usd,
       coalesce(CASE WHEN b.alfin_code89_general_gov_usd > 0 OR b.alfin_total_direct_exp_usd > 0 THEN b.alfin_survey_kind END, f.alfin_survey_kind) AS alfin_survey_kind,
       coalesce(CASE WHEN b.alfin_code89_general_gov_usd > 0 OR b.alfin_total_direct_exp_usd > 0 THEN b.alfin_has_county_gov END, f.alfin_has_county_gov) AS alfin_has_county_gov,
       coalesce(CASE WHEN b.alfin_code89_general_gov_usd > 0 OR b.alfin_total_direct_exp_usd > 0 THEN b.alfin_unit_scope END, f.alfin_unit_scope) AS alfin_unit_scope
FROM (SELECT * FROM chosen WHERE choice = 1) b
FULL JOIN county_finances f ON f."Year" = b."Year" AND f.county_fips_2022 = b.county_fips_2022
