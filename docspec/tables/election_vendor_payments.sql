-- What counties paid election companies, and the most their contracts allow. Chicago's own board
-- is kept apart from the rest of Cook County.
WITH payments AS (
  SELECT *, (jurisdiction_fips = '1714000000') IS TRUE OR (code(jurisdiction_scope) = 'chicago_boec') IS TRUE AS is_chicago,
         code(basis) IN ('cash_disbursement', 'annual_cash_disbursement') AS is_paid
  FROM election_vendor_checkbooks
  WHERE NOT is_multi_county_jurisdiction AND jurisdiction_fips <> '3651000'
)
SELECT "Year", county_fips_2022,
       sum(usd) FILTER (WHERE is_paid AND NOT is_chicago) AS vendor_contract_usd,
       sum(usd) FILTER (WHERE code(basis) = 'contract_ceiling_award' AND NOT is_chicago) AS vendor_ceiling_award_usd,
       count(DISTINCT vendor_canonical) AS vendor_canonical_count,
       sum(usd) FILTER (WHERE is_paid AND is_chicago) AS chicago_boec_vendor_cash_usd,
       bool_or(rebrand_post_oct2025_flag AND "Year" >= 2025) AS liberty_vote_rebrand_flag
FROM payments
GROUP BY "Year", county_fips_2022
