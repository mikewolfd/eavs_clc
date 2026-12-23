-- What counties paid election companies, and the most their contracts allow. Chicago's own board
-- is kept apart from the rest of Cook County.
WITH payments AS (
  SELECT * FROM vendor_payments_11_places
  UNION ALL
  -- The first five places. The later list has Cook County again, with its years corrected.
  SELECT f.* FROM vendor_payments_5_places f
  LEFT ANTI JOIN vendor_payments_11_places l ON l.record_uid = f.record_uid
  WHERE f.source_portal IS DISTINCT FROM 'cook_socrata_qh8j_6k63'
), sorted AS (
  SELECT *, jurisdiction_fips = '1714000000' AS is_chicago, code(basis) = 'contract_ceiling_award' AS is_ceiling
  FROM payments
  -- New York City spans five counties.
  WHERE jurisdiction_fips <> '3651000'
)
SELECT "Year", county_fips_2022,
       sum(usd) FILTER (WHERE NOT is_ceiling AND NOT is_chicago) AS vendor_contract_usd,
       sum(usd) FILTER (WHERE is_ceiling AND NOT is_chicago) AS vendor_ceiling_award_usd,
       count(DISTINCT vendor_canonical) AS vendor_canonical_count,
       sum(usd) FILTER (WHERE NOT is_ceiling AND is_chicago) AS chicago_boec_vendor_cash_usd,
       -- Dominion became Liberty Vote in October 2025.
       bool_or("Year" >= 2025 AND regexp_like(vendor_raw, 'liberty\s*vote', 'i')) IS TRUE AS liberty_vote_rebrand_flag
FROM sorted
GROUP BY "Year", county_fips_2022
