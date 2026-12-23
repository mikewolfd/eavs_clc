-- Closed or moved polling places. A jump in voters per site is hidden when the registration or
-- turnout behind it is wrong in either year, and denied when the county kept as many sites.
WITH ends AS (
  SELECT c."Year", c.county_fips_2022, c.eavs_pollplace_ed_tot AS sites, c.eavs_turnout_ed AS voters,
         (c.eavs_regist_actv < c.eavs_turnout_tot) IS TRUE OR e.registration_error IS TRUE AS is_wrong,
         s.town_codes_shifted
  FROM county_totals c
  LEFT JOIN county_errors e
    ON e."Year" = c."Year" AND e."State_Abbr" = c."State_Abbr" AND e.county_fips_2022 = c.county_fips_2022
  LEFT JOIN state_errors s ON s."Year" = c."Year" AND s."State_Abbr" = c."State_Abbr"
), checked AS (
  SELECT f.*, n.sites AS sites, o.sites AS sites_before,
         (code(f.consolidation_shock_source) IN ('eavs_2020_2024', 'both')) IS TRUE
           AND (n.is_wrong IS TRUE OR o.is_wrong IS TRUE OR (n.voters >= 100) IS NOT TRUE OR n.town_codes_shifted IS TRUE) AS is_hidden
  FROM county_polling_shock_features f
  LEFT JOIN ends n ON n."Year" = f."Year" AND n.county_fips_2022 = f.county_fips_2022
  LEFT JOIN ends o ON o."Year" = f."Year" - 4 AND o.county_fips_2022 = f.county_fips_2022
), current AS (
  SELECT *, (consolidation_shock_source = 'publici_2012_2020' AND "Year" > 2020) IS TRUE AS is_stale FROM checked
)
SELECT "Year", county_fips_2022,
       CASE WHEN is_stale OR is_hidden THEN NULL
            WHEN consolidation_shock_source = 'eavs_2020_2024' AND sites >= sites_before THEN false
            ELSE consolidation_load_spike_gt100pct END AS consolidation_load_spike_gt100pct,
       unless(is_stale OR is_hidden, site_load_spike_pct) AS site_load_spike_pct,
       CASE WHEN NOT is_stale THEN distance_jump_gt025mi END AS distance_jump_gt025mi,
       unless(is_stale, catchment_radius_jump_miles) AS catchment_radius_jump_miles,
       CASE WHEN NOT is_stale THEN consolidation_shock_source END AS consolidation_shock_source,
       unless(is_stale, density_calibrated_site_load) AS density_calibrated_site_load,
       CASE WHEN NOT is_stale THEN vote_center_indicator END AS vote_center_indicator,
       ces_geo_bridged_ct_flag AS shock_is_split
FROM current
