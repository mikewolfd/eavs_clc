-- Counties as they were in 2022.
SELECT c.code AS county_fips_2022, c.state_fips, c."State_Abbr", c.county_name,
       c."State_Abbr" = 'CT' AND c.code >= '09110' AS is_ct_planning_region,
       s.eavs_reporting_grain = 'municipality' AS is_statistical_county_rollup,
       s.eavs_reporting_grain
FROM county_codes c
JOIN dim_state s ON s."State_Abbr" = c."State_Abbr"
WHERE c.version = 2022
