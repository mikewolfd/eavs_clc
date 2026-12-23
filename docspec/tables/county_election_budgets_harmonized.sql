-- What each county spent on elections, one row per source, with four-year totals per voter. Exactly
-- one source is preferred for a county and year: a state's own audit first, then the Mohr studies.
WITH general AS (
  -- New England towns and state totals are left out.
  SELECT *, row_number() OVER (PARTITION BY "Year", "State_Abbr", county_fips_2022 ORDER BY total_expenditure DESC) AS choice
  FROM mohr_general_finance
  WHERE county_fips_2022 IS NOT NULL AND total_expenditure >= 0
    AND (lower(jurisdiction_type) = 'county' OR (lower(jurisdiction_type) = 'city' AND "State_Abbr" IN ('VA', 'MO', 'MD', 'NV', 'DC')))
), study AS (
  -- Each state splits its spending in its own way.
  SELECT *,
         CASE "State_Abbr" WHEN 'CA' THEN operating_total WHEN 'NC' THEN elect_op
           WHEN 'FL' THEN personal_services + operating_expenditure
           WHEN 'NV' THEN salaries_and_wages + employee_benefits + services_and_supplies
           WHEN 'NM' THEN salaries + operating END AS running,
         CASE "State_Abbr" WHEN 'CA' THEN capital_total WHEN 'NC' THEN elect_const + elect_fixed
           WHEN 'FL' THEN capital_outlay WHEN 'NV' THEN capital_outlay_b END AS equipment,
         CASE "State_Abbr" WHEN 'FL' THEN debt_service END AS debt,
         CASE "State_Abbr" WHEN 'NJ' THEN county_clerk_election_no_breakdown END AS whole_clerk,
         length(concat({each number in mohr_mit_opcap: CASE WHEN $c IS NOT NULL THEN '1' END})) AS filled
  FROM mohr_mit_opcap
  WHERE "State_Abbr" NOT IN ('MA', 'ME', 'WI') AND coalesce(total, operating_total, capital_total) IS NOT NULL
), summed AS (
  SELECT *,
         coalesce(total, whole_clerk, CASE WHEN "State_Abbr" = 'NM' THEN running ELSE running + equipment + coalesce(debt, 0.0) END) AS spent,
         running + coalesce(equipment, 0.0) + coalesce(debt, 0.0) AS parts,
         -- In California and North Carolina, a missing equipment line means that part is unknown.
         equipment IS NOT NULL OR "State_Abbr" NOT IN ('CA', 'NC') AS has_all_parts
  FROM study
), checked AS (
  SELECT *, (has_all_parts AND abs(parts - spent) <= greatest(1.0, 0.01 * abs(spent))) IS TRUE AS adds_up,
         -- California books some equipment refunds as negative spending.
         (running >= 0 AND (equipment IS NULL OR equipment >= 0 OR "State_Abbr" = 'CA')) IS TRUE AS is_valid
  FROM summed
), split AS (
  -- Some counties appear twice. Keep the row whose parts add up, then the most complete one.
  SELECT *, is_valid AND (adds_up OR NOT has_all_parts) AS is_usable,
         (max(total) OVER same_county - min(total) OVER same_county > 1.0) IS TRUE AS is_conflict,
         row_number() OVER (PARTITION BY "Year", "State_Abbr", county_fips_2022 ORDER BY
           adds_up AND total IS NOT NULL DESC, filled DESC, operating_total IS NOT NULL DESC, total IS NOT NULL DESC,
           regexp_like(coalesce(county, ''), '[A-Z]') DESC, coalesce(county, ''), total DESC NULLS LAST) AS choice
  FROM checked
  WINDOW same_county AS (PARTITION BY "Year", "State_Abbr", county_fips_2022)
), california AS (
  SELECT *, general_fund_expenditure + special_revenue_expenditure + capital_projects_expenditure
              + debt_service_expenditure + permanent_fund_expenditure AS parts,
         row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY total_election_expenditure DESC) AS choice
  FROM ca_sco
  WHERE total_election_expenditure >= 0
), new_york AS (
  -- A county that reports running costs and no equipment line bought no equipment.
  SELECT *, coalesce(equipment, CASE WHEN running IS NOT NULL THEN 0.0 END) AS capital
  FROM (
    SELECT "Year", county_fips_2022, coalesce(min(county_fips_2020), county_fips_2022) AS county_fips_2020, min(jurisdiction_name) AS county_name,
           sum(election_spend_operating_usd) FILTER (WHERE cost_class = 'operating') AS running,
           sum(election_spend_capital_usd) FILTER (WHERE cost_class = 'capital') AS equipment
    FROM state_comptroller_spending
    WHERE source_portal = 'ny_osc_st3' AND county_fips_2022 IS NOT NULL
    GROUP BY "Year", county_fips_2022
  ) n
), general_administration AS (
  -- Wisconsin gives a row per county, Connecticut a row per town.
  SELECT "Year", source_portal, min(county_fips_2022) AS county_fips_2022, min(county_fips_2020) AS county_fips_2020,
         min(jurisdiction_name) AS county_name, max(reported_amount_usd) AS spent
  FROM state_comptroller_spending
  WHERE county_fips_2022 IS NOT NULL AND reported_amount_usd >= 0
    AND (source_portal = 'ct_opm_ucoa' OR (source_portal = 'wi_dor_cmreb' AND jurisdiction_type = 'county'))
  GROUP BY "Year", source_portal, CASE source_portal WHEN 'ct_opm_ucoa' THEN jurisdiction_id ELSE county_fips_2022 END
), audits AS (
  SELECT *, coa_scope_grade = 'election_only' AND election_spend_total_usd IS NOT NULL AS is_elections,
         -- Washington writes 0 for equipment that it books somewhere else.
         (election_spend_operating_usd IS NOT NULL
           AND (election_spend_capital_usd > 0 OR (election_spend_capital_usd IS NOT NULL AND lower(cost_class) = 'split_op_cap' AND source_system <> 'wa_sao_fit'))) IS TRUE AS is_split,
         (election_spend_operating_usd IS NOT NULL AND lower(cost_class) IN ('operating', 'split_op_cap')) IS TRUE AS has_running
  FROM mi_wa_va_county_rollup
  WHERE county_fips_2022 IS NOT NULL
), classed AS (
  SELECT *, CASE WHEN is_elections AND is_split THEN 'split_op_cap' WHEN is_elections AND has_running THEN 'operating' ELSE 'unsplit' END AS class
  FROM audits
), sources AS (
  SELECT "Year", "Year" AS fiscal_year, "State_Abbr", county_fips_2022,
         CASE WHEN county_fips_2022 NOT BETWEEN '09110' AND '09190' THEN county_fips_2020 END AS county_fips_2020,
         jurisdiction_name AS county_name, 'mohr_general' AS source_system,
         CASE WHEN "State_Abbr" = 'MI' THEN 'county_clerk_partial_authority' ELSE 'election_only' END AS coa_scope_grade,
         CAST(NULL AS VARCHAR) AS tier, 'actual_expenditure' AS spend_basis, 'unsplit' AS cost_class, 'unsplit' AS revenue_source,
         total_expenditure AS total, CAST(NULL AS DOUBLE) AS operating, CAST(NULL AS DOUBLE) AS capital, CAST(NULL AS DOUBLE) AS debt,
         false AS sum_check_verified, CAST(NULL AS VARCHAR) AS flag
  FROM general WHERE choice = 1
  UNION ALL
  SELECT "Year", "Year" AS fiscal_year, "State_Abbr", county_fips_2022,
         CASE WHEN county_fips_2022 NOT BETWEEN '09110' AND '09190' THEN county_fips_2020 END, county, 'mohr_mit_opcap',
         CASE WHEN "State_Abbr" = 'MI' THEN 'county_clerk_partial_authority' WHEN whole_clerk IS NOT NULL THEN 'clerk_elections_bundled' ELSE 'election_only' END,
         NULL, 'actual_expenditure', CASE WHEN NOT is_usable THEN 'unsplit' WHEN equipment IS NULL THEN 'operating' ELSE 'split_op_cap' END, 'unsplit',
         spent, CASE WHEN is_usable THEN running END, CASE WHEN is_usable THEN equipment END, CASE WHEN is_usable THEN debt END,
         is_usable AND adds_up AND total IS NOT NULL AND (equipment IS NOT NULL OR "State_Abbr" = 'NM'),
         CASE WHEN is_conflict THEN 'mohr_opcap_duplicate_conflict' END
  FROM split WHERE choice = 1 AND spent >= 0
  UNION ALL
  SELECT "Year", fiscal_year, 'CA', county_fips_2022, county_fips_2020, county_name, 'ca_sco', 'election_only', NULL, 'actual_expenditure',
         'unsplit', 'county_general', total_election_expenditure, NULL, NULL, CASE WHEN debt_service_expenditure > 0 THEN debt_service_expenditure END,
         (abs(parts - total_election_expenditure) <= 1.0) IS TRUE, NULL
  FROM california WHERE choice = 1
  UNION ALL
  SELECT "Year", "Year" AS fiscal_year, 'NY', county_fips_2022, county_fips_2020, county_name, 'ny_osc_st3', 'election_only', NULL, 'actual_expenditure',
         CASE WHEN running IS NULL THEN 'capital' ELSE 'split_op_cap' END, 'county_general',
         coalesce(running, 0.0) + capital, running, capital, NULL, running IS NOT NULL, NULL
  FROM new_york WHERE capital IS NOT NULL
  UNION ALL
  SELECT "Year", "Year" AS fiscal_year, 'WI', county_fips_2022, county_fips_2020, county_name, source_portal, 'general_admin_proxy', NULL,
         'actual_expenditure', 'unsplit' AS cost_class, 'unsplit', spent, NULL, NULL, NULL, false, NULL
  FROM general_administration WHERE source_portal = 'wi_dor_cmreb'
  UNION ALL
  SELECT "Year", "Year" AS fiscal_year, 'CT', county_fips_2022, NULL, NULL, 'ct_opm_ucoa', 'general_admin_proxy', NULL,
         'actual_expenditure', 'unsplit' AS cost_class, 'unsplit', sum(spent), NULL, NULL, NULL, false, NULL
  FROM general_administration WHERE source_portal = 'ct_opm_ucoa'
  GROUP BY "Year", county_fips_2022
  UNION ALL
  SELECT "Year", coalesce(fiscal_year, "Year"), "State_Abbr", county_fips_2022, coalesce(county_fips_2020, county_fips_2022), county_name,
         source_system, coa_scope_grade, authority_coverage_tier, spend_basis, class, revenue_source, election_spend_total_usd,
         CASE WHEN class <> 'unsplit' THEN election_spend_operating_usd END,
         CASE WHEN class = 'split_op_cap' THEN election_spend_capital_usd END, election_spend_debt_usd,
         sum_check_verified AND (coa_scope_grade = 'election_only' OR election_spend_total_usd IS NOT NULL)
           AND (class = 'unsplit' OR abs(election_spend_operating_usd + CASE WHEN class = 'split_op_cap' THEN election_spend_capital_usd ELSE 0.0 END
                  + coalesce(election_spend_debt_usd, 0.0) - election_spend_total_usd) <= greatest(1.0, 0.01 * abs(election_spend_total_usd))),
         data_quality_flag
  FROM classed
), named AS (
  -- New Jersey clerks' budgets cover more than elections, in either study.
  SELECT s.* REPLACE (
           coalesce(d.county_name, s.county_name) AS county_name,
           CASE WHEN s.source_system = 'mohr_general'
                     AND bool_or(s.coa_scope_grade = 'clerk_elections_bundled') OVER (PARTITION BY s."Year", s.county_fips_2022)
                THEN 'clerk_elections_bundled' ELSE s.coa_scope_grade END AS coa_scope_grade,
           coalesce(s.tier, budget_tier(s.coa_scope_grade, s.source_system, s."State_Abbr")) AS tier,
           -- Both studies put New York City's five counties under Manhattan.
           coalesce(s.flag, CASE WHEN s.source_system LIKE 'mohr%' AND s.county_fips_2022 = '36061' THEN 'nyc_five_borough_consolidated' END) AS flag)
  FROM sources s
  JOIN dim_county_2022 d ON d.county_fips_2022 = s.county_fips_2022
), disagreements AS (
  -- Where the two studies differ more than tenfold, the number further from the county's other
  -- years is the wrong one.
  SELECT p."Year", p.county_fips_2022, p.split_total, p.general_total, median(o.total) AS usual
  FROM (
    SELECT "Year", county_fips_2022, max(total) FILTER (WHERE source_system = 'mohr_mit_opcap') AS split_total,
           max(total) FILTER (WHERE source_system = 'mohr_general') AS general_total
    FROM named
    WHERE coa_scope_grade = 'election_only' AND total > 0 AND flag IS NULL
    GROUP BY "Year", county_fips_2022
  ) p
  LEFT JOIN named o ON o.county_fips_2022 = p.county_fips_2022 AND o."Year" <> p."Year" AND o.total > 0
  WHERE greatest(p.split_total / p.general_total, p.general_total / p.split_total) > 10
  GROUP BY p."Year", p.county_fips_2022, p.split_total, p.general_total
), outliers AS (
  SELECT "Year", county_fips_2022,
         CASE WHEN CASE WHEN usual IS NULL THEN split_total >= general_total
                        ELSE abs(ln(split_total / usual)) >= abs(ln(general_total / usual)) END
              THEN 'mohr_mit_opcap' ELSE 'mohr_general' END AS source_system
  FROM disagreements
), ranked AS (
  SELECT n.* REPLACE (coalesce(n.flag, CASE WHEN x."Year" IS NOT NULL THEN 'cross_source_gt10x_outlier' END) AS flag,
           CASE WHEN n.coa_scope_grade = 'election_only' THEN n.operating END AS operating,
           CASE WHEN n.coa_scope_grade = 'election_only' THEN n.capital END AS capital),
         (n.coa_scope_grade = 'election_only' AND n.tier <> 'county_gov_only' AND n.flag IS NULL AND x."Year" IS NULL AND n.total > 0) IS TRUE AS can_lead
  FROM named n
  LEFT JOIN outliers x ON x."Year" = n."Year" AND x.county_fips_2022 = n.county_fips_2022 AND x.source_system = n.source_system
), voters AS (
  SELECT *, has_jump OR (active < turnout) IS TRUE AS is_odd
  FROM (
    SELECT "Year", county_fips_2022, bool_or(regist_tot_jump_flag) IS TRUE AS has_jump,
           nullif(sum(regist_actv) FILTER (WHERE regist_actv >= 0), 0) AS active, nullif(sum(turnout_tot) FILTER (WHERE turnout_tot >= 0), 0) AS turnout
    FROM jurisdictions
    WHERE county_fips_2022 IS NOT NULL
    GROUP BY "Year", county_fips_2022
  ) v
), surveyed AS (
  -- A budget goes with the election of its year or the year before. The newest survey also serves
  -- the two years after it.
  SELECT r.*, v.active, v.is_odd IS TRUE AS is_odd, b.ballots,
         can_lead AND row_number() OVER (PARTITION BY r."Year", r.county_fips_2022, r.can_lead ORDER BY
           budget_rank(r.source_system, r.cost_class), r.spend_basis <> 'actual_expenditure', r.source_system) = 1 AS is_preferred,
         code(r.flag) IN ('cross_source_gt10x_outlier', 'mi_partial_unit_panel', 'non_filer_audit_missing',
           'boe_unreported_or_bundled', 'mohr_opcap_duplicate_conflict') IS TRUE AS is_excluded
  FROM ranked r
  LEFT JOIN (SELECT max("Year") AS last_survey FROM voters) l ON true
  LEFT JOIN voters v
    ON v.county_fips_2022 = r.county_fips_2022
   AND v."Year" = CASE WHEN r."Year" - r."Year" % 2 = l.last_survey + 2 THEN l.last_survey ELSE r."Year" - r."Year" % 2 END
  LEFT JOIN (
    SELECT a."Year", a.county_fips_2022, a.turnout + e.turnout AS ballots
    FROM voters a JOIN voters e ON e.county_fips_2022 = a.county_fips_2022 AND e."Year" = a."Year" - 2
  ) b ON b.county_fips_2022 = r.county_fips_2022 AND b."Year" = r."Year" - r."Year" % 2
), windows AS (
  SELECT *,
         CASE WHEN is_excluded THEN 0 ELSE count(*) FILTER (WHERE total > 0 AND NOT is_excluded) OVER four_years END AS years,
         sum(total) FILTER (WHERE total > 0 AND NOT is_excluded) OVER four_years AS total_4,
         count(*) FILTER (WHERE operating > 0 AND NOT is_excluded) OVER four_years AS operating_years,
         sum(operating) FILTER (WHERE operating > 0 AND NOT is_excluded) OVER four_years AS operating_4,
         count(*) FILTER (WHERE capital >= 0 AND NOT is_excluded) OVER four_years AS capital_years,
         sum(capital) FILTER (WHERE capital >= 0 AND NOT is_excluded) OVER four_years AS capital_4
  FROM surveyed
  WINDOW four_years AS (PARTITION BY "State_Abbr", county_fips_2022, source_system, coa_scope_grade, spend_basis, tier
                        ORDER BY "Year" RANGE BETWEEN 3 PRECEDING AND CURRENT ROW)
), cycles AS (
  SELECT * EXCEPT (total_4, operating_4, capital_4),
         CASE WHEN years = 4 THEN total_4 END AS total_4,
         CASE WHEN operating_years = 4 AND NOT is_excluded THEN operating_4 END AS operating_4,
         CASE WHEN operating_years = 4 AND capital_years = 4 AND NOT is_excluded THEN capital_4 END AS capital_4
  FROM windows
)
SELECT c."Year", c.fiscal_year, c."State_Abbr", c.county_fips_2022, c.county_fips_2020, c.county_name, c.source_system, c.coa_scope_grade,
       c.tier AS authority_coverage_tier, c.spend_basis, c.cost_class, c.revenue_source,
       c.total AS election_spend_total_usd, c.operating AS election_spend_operating_usd, c.capital AS election_spend_capital_usd,
       c.debt AS election_spend_debt_usd, f.alfin_code89_general_gov_usd, f.alfin_total_direct_exp_usd, f.alfin_survey_kind,
       f.alfin_has_county_gov, f.alfin_unit_scope,
       CASE WHEN c.coa_scope_grade = 'election_only' AND c.flag IS NULL AND c.tier <> 'county_plus_muni_twp_total'
                 AND NOT (f.alfin_unit_scope = 'all_local_units_combined' AND c.tier = 'county_gov_only')
                 AND f.alfin_code89_general_gov_usd > 0 AND c.total >= 0 AND c.total < f.alfin_total_direct_exp_usd
            THEN c.total / f.alfin_total_direct_exp_usd END AS election_share_of_county_budget,
       c.active AS eavs_active_voters, c.ballots AS eavs_fed_general_ballots_4yr,
       c."Year" - 3 AS cycle4_window_start_year, c.years AS cycle4_years_observed,
       c.operating_4 AS cycle4_operating_spend_usd, c.capital_4 AS cycle4_capital_spend_usd, c.total_4 AS cycle4_total_spend_usd,
       CASE WHEN c.flag IS NULL THEN c.operating_4 / 4.0 / c.active END AS cycle4_operating_spend_per_active_voter,
       CASE WHEN c.flag IS NULL THEN c.operating_4 / c.ballots END AS cycle4_operating_spend_per_fed_general_ballot,
       CASE WHEN c.flag IS NULL AND c.coa_scope_grade <> 'general_admin_proxy' THEN c.total_4 / 4.0 / c.active END AS cycle4_total_spend_per_active_voter,
       c.sum_check_verified,
       (c.is_preferred AND c.spend_basis = 'actual_expenditure' AND c.total_4 > 0 AND c.active > 0 AND NOT c.is_odd) IS TRUE AS is_headline_comparable,
       c.is_preferred AS is_preferred_source, c.is_odd AS eavs_denominator_anomaly_flag, c.flag AS data_quality_flag
FROM cycles c
LEFT JOIN county_finances f ON f."Year" = c."Year" AND f.county_fips_2022 = c.county_fips_2022
