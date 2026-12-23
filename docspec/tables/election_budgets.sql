-- One election budget per county and year: the preferred budget for elections alone, or else the
-- county's whole administration budget, which can't be compared with the others.
WITH budgets AS (
  SELECT *, coa_scope_grade = 'election_only' AS is_admissible_county_budget
  FROM county_election_budgets_harmonized
  WHERE is_preferred_source OR (coa_scope_grade = 'general_admin_proxy' AND election_spend_total_usd > 0)
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY is_admissible_county_budget DESC, source_system) AS choice
  FROM budgets
)
SELECT coalesce(b."Year", f."Year") AS "Year", coalesce(b.county_fips_2022, f.county_fips_2022) AS county_fips_2022,
       b.election_spend_operating_usd, b.election_spend_capital_usd, b.election_spend_debt_usd, b.election_spend_total_usd,
       b.cycle4_operating_spend_per_active_voter, b.cycle4_total_spend_per_active_voter,
       b.coa_scope_grade, b.authority_coverage_tier AS coa_authority_tier, b.spend_basis, b.is_admissible_county_budget,
       b.is_headline_comparable, b.source_system AS finance_harmonized_source, b.election_share_of_county_budget,
       f.* EXCEPT ("Year", county_fips_2022)
FROM (SELECT * FROM ranked WHERE choice = 1) b
FULL JOIN county_finances f ON f."Year" = b."Year" AND f.county_fips_2022 = b.county_fips_2022
