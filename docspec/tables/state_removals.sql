-- Voters removed from the rolls, from the states' own county reports.
WITH reports AS (
  -- Wisconsin reports in odd years for the election the year after. Its cities that span
  -- counties can't be placed in one.
  SELECT CAST((("Year" + 1) / 2) * 2 AS BIGINT) AS "Year", county_fips_2022, 'wi_list_maint' AS source,
         total_deactivated AS removed, no_response AS inactive
  FROM wi_list_maintenance
  WHERE county_fips_2022 IS NOT NULL AND NOT is_multi_county AND (upper(municipality) LIKE '%MULTIPLE COUNTIES%') IS NOT TRUE
  UNION ALL
  SELECT "Year", county_fips_2022, 'ut_nvra', record_count,
         CASE WHEN regexp_like(code(removal_reason), 'inact|no.?vote|confirm|nvra') THEN record_count ELSE 0.0 END
  FROM ut_nvra_monthly
  WHERE code(record_category) = 'voters_removed'
  UNION ALL
  SELECT "Year", county_fips_2022, 'tn_sixmonth_pdf', purge_total, purge_inactive
  FROM tn_sixmonth_purge
)
SELECT "Year", county_fips_2022, source AS county_source,
       sum(removed) AS state_nvra_removals_total, sum(inactive) AS state_nvra_inactive_purge
FROM reports
GROUP BY "Year", county_fips_2022, source
