-- One row per county and year: survey totals, and how the county was put together. `partly` names
-- the questions that only some of the county's offices answered.
WITH dropped AS (
  SELECT "Year", "State_Abbr",
         CASE WHEN sum(weight(regist_tot)) > 0
              THEN coalesce(sum(weight(regist_tot)) FILTER (WHERE county_fips_2022 IS NULL), 0.0) / sum(weight(regist_tot))
              ELSE CAST(count(*) FILTER (WHERE county_fips_2022 IS NULL) AS DOUBLE) / count(*) END AS share
  FROM jurisdictions
  GROUP BY "Year", "State_Abbr"
), counties AS (
  SELECT "Year", "State_Abbr", county_fips_2022,
         CASE WHEN count(DISTINCT county_fips_2020) = 1 THEN min(county_fips_2020) END AS only_2020,
         count(*) AS offices,
         CASE WHEN bool_or(geo_resolution = 'municipal_board') THEN 'county_and_board'
              WHEN bool_and(geo_resolution IN ('municipality_single_county', 'multi_county', 'municipality')) THEN 'municipality'
              WHEN bool_or(geo_resolution = 'municipality_single_county') AND bool_or(geo_resolution = 'county') THEN 'county_and_board'
              WHEN count(geo_resolution) = 0 AND bool_and(has_town_code)
                   AND "State_Abbr" IN ('CT', 'MA', 'ME', 'NH', 'RI', 'VT', 'WI') THEN 'municipality'
              ELSE 'county' END AS grain,
         bool_or(any_error) AS any_error,
         -- Rows with a known registration error are left out of registration rates. Their share of the
         -- county uses the numbers as filed, even when those are left out of the total.
         CASE WHEN sum(weight(regist_tot_filed)) > 0
              THEN coalesce(sum(weight(regist_tot_filed)) FILTER (WHERE registration_error), 0.0) / sum(weight(regist_tot_filed))
              ELSE CAST(count(*) FILTER (WHERE registration_error) AS DOUBLE) / count(*) END AS excluded_share,
         make_array({each number in timeseries: CASE WHEN partly_reported(count($c), count(*)) THEN '$c' END}) AS partly,
         {each number in timeseries: sum($c) AS eavs_$c}
  FROM county_rows
  GROUP BY "Year", "State_Abbr", county_fips_2022
)
SELECT c.* EXCEPT (only_2020, offices, grain, any_error),
       CASE WHEN c.only_2020 IS NULL AND c.county_fips_2022 NOT BETWEEN '09110' AND '09190'
            THEN c.county_fips_2022 ELSE c.only_2020 END AS county_fips_2020,
       c.offices AS eavs_jurisdiction_count,
       d.share AS dropped_muni_voter_share,
       c.any_error OR e.any_error IS TRUE OR s.any_error IS TRUE AS has_upstream_errata_flag,
       c.grain AS geo_reporting_grain,
       c.grain = 'municipality' AS is_statistical_county_rollup
FROM counties c
JOIN dropped d ON d."Year" = c."Year" AND d."State_Abbr" = c."State_Abbr"
LEFT JOIN county_errors e
  ON e."Year" = c."Year" AND e."State_Abbr" = c."State_Abbr" AND e.county_fips_2022 = c.county_fips_2022
LEFT JOIN state_errors s ON s."Year" = c."Year" AND s."State_Abbr" = c."State_Abbr"
