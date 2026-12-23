-- Survey rates by congressional district. Counties that cross a district line are shared out by
-- population, and the lowest and highest rates possible are given beside the estimate. Each rate
-- uses the finest places that cover the district: towns, then counties, then the whole state.
WITH places AS (
  SELECT "Year", 'county' AS unit_kind, county_fips_2022 AS unit, eavs_turnout_tot AS turnout_tot, eavs_regist_tot AS regist_tot,
         eavs_mail_ret AS mail_ret, eavs_mail_rej_tot AS mail_rej_tot, eavs_prov_tot AS prov_tot, eavs_prov_rej AS prov_rej,
         eavs_remov_tot AS remov_tot
  FROM county_totals
  UNION ALL
  SELECT "Year", 'county_2020', county_fips_2020, sum(turnout_tot), sum(regist_tot), sum(mail_ret), sum(mail_rej_tot), sum(prov_tot), sum(prov_rej), sum(remov_tot)
  FROM county_rows WHERE county_fips_2020 IS NOT NULL GROUP BY "Year", county_fips_2020
  UNION ALL
  SELECT "Year", 'state', "State_Abbr", sum(turnout_tot), sum(regist_tot), sum(mail_ret), sum(mail_rej_tot), sum(prov_tot), sum(prov_rej), sum(remov_tot)
  FROM jurisdictions GROUP BY "Year", "State_Abbr"
  UNION ALL
  SELECT j."Year", 'town', j.canonical_geo_id, sum(turnout_tot), sum(regist_tot), sum(mail_ret), sum(mail_rej_tot), sum(prov_tot), sum(prov_rej),
         CASE WHEN bool_or(e.place IS NOT NULL) IS NOT TRUE THEN sum(remov_tot) END
  FROM jurisdictions j
  LEFT JOIN known_errors e ON e.rule = 'mart3_mask_juris_fips10' AND e."Year" = j."Year" AND e."State_Abbr" = j."State_Abbr" AND e.place = j."FIPSCode"
  WHERE j."State_Abbr" IN ('CT', 'MA', 'ME', 'NH', 'RI', 'WI') AND code(j.geo_resolution) IN ('municipality_single_county', 'multi_county', 'municipal_board')
  GROUP BY j."Year", j.canonical_geo_id
), counts AS (
  SELECT p."Year", p.unit_kind, p.unit, m.metric_name,
         CASE m.metric_name WHEN 'mail_rejection_rate' THEN mail_rej_tot WHEN 'provisional_rejection_rate' THEN prov_rej
              WHEN 'purge_rate' THEN remov_tot ELSE turnout_tot END AS part,
         CASE m.metric_name WHEN 'mail_rejection_rate' THEN mail_ret WHEN 'provisional_rejection_rate' THEN prov_tot ELSE regist_tot END AS whole
  FROM places p
  CROSS JOIN (VALUES ('mail_rejection_rate'), ('provisional_rejection_rate'), ('purge_rate'), ('turnout_rate_registered')) m (metric_name)
), years AS (
  SELECT DISTINCT "Year" FROM jurisdictions
), town_years AS (
  -- Town lines come from the survey year's own precincts, or else from 2024.
  SELECT y."Year", t.congress, t."Year" AS town_year,
         row_number() OVER (PARTITION BY y."Year", t.congress ORDER BY t."Year" = y."Year" DESC, t."Year" = 2024 DESC, t."Year" DESC) AS choice
  FROM years y
  CROSS JOIN (SELECT DISTINCT "Year", congress FROM town_districts) t
), towns AS (
  SELECT y."Year", t.*  EXCEPT ("Year"),
         sum(CASE WHEN p.unit IS NOT NULL THEN t.adults ELSE 0.0 END) OVER (PARTITION BY y."Year", t.congress, t.cd_geoid)
           / sum(t.adults) OVER (PARTITION BY y."Year", t.congress, t.cd_geoid) AS covered
  FROM town_years y
  JOIN town_districts t ON t."Year" = y.town_year AND t.congress = y.congress
  JOIN (SELECT DISTINCT congress, cd_geoid FROM county_districts) d ON d.congress = t.congress AND d.cd_geoid = t.cd_geoid
  LEFT JOIN places p ON p.unit_kind = 'town' AND p."Year" = y."Year" AND p.unit = t.canonical_geo_id
  WHERE y.choice = 1
), shares AS (
  SELECT 1 AS choice, 'vcu_town' AS grain, 'vcu_block_vap_2020' AS weight_basis, 'town' AS unit_kind, "Year", congress, cd_geoid,
         canonical_geo_id AS unit, share, adults AS weight, is_split OR share < 1 - 1e-9 AS is_split, is_small
  FROM towns WHERE covered >= 0.95
  UNION ALL
  SELECT 2, 'county', 'precinct_block_vap_nlcd_2020', 'county', "Year", congress, cd_geoid, county, share, weight, is_split, false
  FROM precinct_county_districts WHERE is_complete
  UNION ALL
  SELECT 3, 'county', c.weight_basis, c.unit_kind, y."Year", c.congress, c.cd_geoid, c.county, c.share, c.weight, c.is_split, false
  FROM county_districts c
  CROSS JOIN years y
  LEFT ANTI JOIN (SELECT DISTINCT "Year", congress, cd_geoid FROM precinct_county_districts WHERE is_complete) p
    ON p."Year" = y."Year" AND p.congress = c.congress AND p.cd_geoid = c.cd_geoid
  UNION ALL
  SELECT DISTINCT 4, 'statewide_at_large', 'statewide_at_large', 'state', y."Year", c.congress, c.cd_geoid, c."State_Abbr", 1.0, 1.0, false, false
  FROM county_districts c
  CROSS JOIN years y
  WHERE c.is_whole_state
), districts AS (
  SELECT choice, grain, weight_basis, "Year", congress, cd_geoid, count(*) AS units, count(*) FILTER (WHERE is_split) AS split_units,
         sum(weight) AS weight, bool_or(is_small) AS is_small
  FROM shares
  GROUP BY choice, grain, weight_basis, "Year", congress, cd_geoid
), sums AS (
  -- A split county's people could all live on either side of the line, which sets the lowest and
  -- highest counts possible in each part.
  SELECT s.choice, s."Year", s.congress, s.cd_geoid, c.metric_name, count(*) AS units, sum(s.weight) AS weight,
         sum(s.share * c.whole) AS whole, sum(CASE WHEN s.is_split THEN 0.0 ELSE s.share * c.whole END) AS whole_unsplit,
         sum(s.share * c.part) AS estimate,
         sum(CASE WHEN s.is_split THEN greatest(0.0, c.part - (c.whole - s.share * c.whole)) ELSE c.part END) AS lowest,
         sum(CASE WHEN s.is_split THEN least(c.part, s.share * c.whole) ELSE c.part END) AS highest
  FROM shares s
  JOIN counts c ON c.unit_kind = s.unit_kind AND c."Year" = s."Year" AND c.unit = s.unit
  WHERE c.part >= 0 AND c.part <= c.whole
  GROUP BY s.choice, s."Year", s.congress, s.cd_geoid, c.metric_name
), covered AS (
  -- Places with no answer could have any rate from 0 to 1.
  SELECT s.*, d.* EXCEPT (choice, "Year", congress, cd_geoid, units, weight), d.units AS all_units, s.units < d.units AS has_missing,
         CASE WHEN s.units = d.units THEN 1.0 WHEN d.weight > 0 THEN least(s.weight / d.weight, 1.0)
              ELSE CAST(s.units AS DOUBLE) / d.units END AS covered,
         row_number() OVER (PARTITION BY s."Year", s.congress, s.cd_geoid, s.metric_name ORDER BY s.choice) AS best
  FROM sums s
  JOIN districts d ON d.choice = s.choice AND d."Year" = s."Year" AND d.congress = s.congress AND d.cd_geoid = s.cd_geoid
  WHERE s.whole > 0
), rates AS (
  SELECT *, estimate / whole AS rate, least(covered * lowest / whole, estimate / whole) AS low,
         greatest(covered * highest / whole + 1 - covered, estimate / whole) AS high, least(whole_unsplit / whole * covered, 1.0) AS exact_share
  FROM covered
  WHERE best = 1
)
SELECT "Year", congress, cd_geoid, metric_name, CASE WHEN choice = 4 THEN grain ELSE 'rate_from_counts' END AS aggregation_mode, weight_basis,
       all_units AS n_counties_total, all_units - split_units AS n_unsplit_counties, split_units AS n_split_counties, exact_share,
       split_units > 0 AS has_split_counties, exact_share < 0.5 OR has_missing AS requires_manski_bounds,
       low AS cd_metric_lower, CASE WHEN whole >= 10 THEN rate END AS cd_metric_weighted_est, high AS cd_metric_upper,
       greatest(high - low, 0.0) AS manski_bound_width, whole AS cd_denom_weighted_est,
       CASE WHEN split_units = 0 AND NOT has_missing THEN rate END AS cd_metric_point_safe, grain AS cd_aggregation_grain,
       CASE WHEN choice = 1 THEN all_units END AS vcu_unit_count, CASE WHEN choice = 1 THEN is_small END AS das_small_area_risk_flag
FROM rates
