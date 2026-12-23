-- What could make voting in person harder in each county in 2024: closed or moved polling places,
-- crowding, weather and commuting.
WITH offices AS (
  SELECT county_fips_2020, county_fips_2022, coalesce(nullif(sum(regist_tot), 0.0), CAST(count(*) AS DOUBLE)) AS weight
  FROM jurisdictions
  WHERE "Year" = 2024 AND county_fips_2020 IS NOT NULL AND county_fips_2022 IS NOT NULL
  GROUP BY county_fips_2020, county_fips_2022
), places AS (
  SELECT county_fips_2022 FROM county_polling_places UNION SELECT county_fips_2022 FROM cdc_svi UNION SELECT county_fips_2022 FROM census_commuting
), study AS (
  SELECT *, county_fips_2022 NOT LIKE '090%' AND county_fips_2022 IN (SELECT county_fips_2022 FROM places) AS is_current FROM ces_county WHERE "Year" = 2024
), study_counties AS (
  SELECT county_fips_2022, effective_n, vv_turnout_rate, educ_ba_plus_share, false AS is_split FROM study WHERE is_current
  UNION ALL
  -- The study uses Connecticut's old counties, so they are shared out among the planning regions.
  SELECT o.county_fips_2022, nullif(sum(coalesce(s.effective_n, 0.0) * o.weight / t.weight), 0.0),
         sum(s.vv_turnout_rate * o.weight) / sum(o.weight) FILTER (WHERE s.vv_turnout_rate IS NOT NULL),
         sum(s.educ_ba_plus_share * o.weight) / sum(o.weight) FILTER (WHERE s.educ_ba_plus_share IS NOT NULL), o.county_fips_2022 LIKE '091%'
  FROM study s
  JOIN offices o ON o.county_fips_2020 = s.county_fips_2022
  JOIN (SELECT county_fips_2020, sum(weight) AS weight FROM offices GROUP BY county_fips_2020) t ON t.county_fips_2020 = o.county_fips_2020
  WHERE NOT s.is_current AND o.county_fips_2022 NOT IN (SELECT county_fips_2022 FROM study WHERE is_current)
  GROUP BY o.county_fips_2022
), machines AS (
  SELECT j.county_fips_2022, bool_or(t.verifier_has_paperless_dre) AS has_paperless_dre
  FROM verified_voting_dre_audit_2024_jurisdiction t
  JOIN jurisdictions j ON j.eavs_row_id = t.eavs_row_id AND j."Year" = 2024
  WHERE j.county_fips_2022 IS NOT NULL
  GROUP BY j.county_fips_2022
), counties AS (
  SELECT p.county_fips_2022, d."State_Abbr", n.* EXCEPT ("Year", county_fips_2022), o.active AS active_2020, o.sites AS sites_2020,
         100.0 * (n.active_per_site - o.active_per_site) / nullif(o.active_per_site, 0.0) AS eavs_jump,
         m.* EXCEPT (county_fips_2022), greatest(m.precincts_per_site_jump_pct, m.load_jump_pct) AS list_jump,
         s.area_sqmi, s.e_totpop, share(s.e_totpop, s.area_sqmi) AS density, c.rac_total_jobs, c.wac_total_jobs, c.jobs_to_resident_workers_ratio,
         c.od_res_cross_county_commute_share, c.od_work_cross_county_inflow_share,
         greatest(m.radius_jump_miles, CASE WHEN s.area_sqmi > 0 AND o.sites >= 2 AND n.sites >= 1
           THEN greatest(0.0, sqrt(s.area_sqmi / (pi() * n.sites)) - sqrt(s.area_sqmi / (pi() * o.sites))) END) AS radius_jump
  FROM places p
  JOIN dim_state d ON d.state_fips = left(p.county_fips_2022, 2)
  LEFT JOIN county_polling_places n ON n.county_fips_2022 = p.county_fips_2022 AND n."Year" = 2024
  LEFT JOIN county_polling_places o ON o.county_fips_2022 = p.county_fips_2022 AND o."Year" = 2020
  LEFT JOIN polling_place_moves m ON m.county_fips_2022 = p.county_fips_2022
  LEFT JOIN cdc_svi s ON s.county_fips_2022 = p.county_fips_2022
  LEFT JOIN census_commuting c ON c.county_fips_2022 = p.county_fips_2022
)
SELECT 2024 AS "Year", c."State_Abbr", c.county_fips_2022, c.active AS eavs_active_voters_2024, c.active_2020 AS eavs_active_voters_2020,
       c.turnout AS eavs_turnout_tot_2024, c.election_day AS eavs_turnout_ed_2024, c.early AS eavs_turnout_ev_2024, c.mail AS eavs_turnout_mail_2024,
       CASE WHEN c.modes_add_up AND c.election_day IS NOT NULL THEN least(c.election_day / c.turnout, 1.0) END AS eavs_inperson_ed_share_2024,
       CASE WHEN c.modes_add_up AND c.early IS NOT NULL THEN least(c.early / c.turnout, 1.0) END AS eavs_early_ev_share_2024,
       CASE WHEN c.modes_add_up AND c.mail IS NOT NULL THEN least(c.mail / c.turnout, 1.0) END AS eavs_mail_share_2024,
       c.sites AS eavs_pollplace_ed_2024, c.sites_2020 AS eavs_pollplace_ed_2020, c.early_sites AS eavs_pollplace_ev_2024, c.precincts AS eavs_precinct_tot_2024,
       c.workers AS eavs_pworker_tot_2024, share(c.precincts, c.sites) AS precincts_per_ed_site_2024,
       CASE WHEN c.sites > 0 AND c.precincts > 0 THEN c.sites < 0.5 * c.precincts END AS vote_center_indicator, c.voters_per_site AS inperson_ed_voters_per_site,
       c.eavs_jump AS eavs_site_load_pct_change_2020_2024, c.elections AS publici_cycles_observed, c.latest_sites AS publici_latest_site_count,
       c.sites_closed_pct AS publici_max_site_drop_pct, c.precincts_per_site_jump_pct AS publici_max_precincts_per_site_spike_pct,
       c.precincts_moved_share AS publici_precinct_relocation_share, c.precincts_zip_changed_share AS publici_precinct_zip_change_share,
       c.area_sqmi, c.e_totpop AS pop_total_2022, c.density AS pop_density_sqmi, c.rac_total_jobs AS lodes_rac_total_jobs, c.wac_total_jobs AS lodes_wac_total_jobs,
       c.jobs_to_resident_workers_ratio AS lodes_jobs_to_res_ratio, c.od_res_cross_county_commute_share AS lodes_commute_outflow_share,
       c.od_work_cross_county_inflow_share AS lodes_commute_inflow_share, c.radius_jump AS catchment_radius_jump_miles, greatest(c.eavs_jump, c.list_jump) AS site_load_spike_pct,
       greatest(c.eavs_jump, c.list_jump) > 100 AS consolidation_load_spike_gt100pct,
       CASE WHEN c.eavs_jump > 100 AND c.list_jump > 100 THEN 'both' WHEN c.eavs_jump > 100 THEN 'eavs_2020_2024' WHEN c.list_jump > 100 THEN 'publici_2012_2020'
            WHEN greatest(c.eavs_jump, c.list_jump) IS NOT NULL THEN 'no_spike' END AS consolidation_shock_source,
       CASE WHEN c.radius_jump IS NOT NULL OR (c.sites_closed_pct IS NOT NULL AND c.precincts_zip_changed_share IS NOT NULL)
            THEN (c.radius_jump > 0.25) IS TRUE OR (c.sites_closed_pct > 0 AND c.precincts_zip_changed_share >= 0.1) IS TRUE END AS distance_jump_gt025mi,
       -- Dense counties and those that many people commute into are busier than their voters per site show.
       c.voters_per_site * (1.0 + 0.25 * ln(1.0 + c.density / 100.0)) * (1.0 + c.od_work_cross_county_inflow_share) AS density_calibrated_site_load,
       w.ghcn_ed_prcp_mean_mm AS noaa_ed_prcp_mean_mm, CASE WHEN w.ghcn_ed_prcp_mean_mm IS NOT NULL THEN w.ed_rain_any_flag END AS noaa_ed_rain_any_flag,
       CASE WHEN w.ghcn_ed_prcp_mean_mm IS NOT NULL THEN w.ed_heavy_rain_flag END AS noaa_ed_heavy_rain_flag, w.ghcn_ed_snow_mean_mm AS noaa_ed_snow_mean_mm,
       w.ed_freeze_flag AS noaa_ed_freeze_flag, w.ghcn_ev_rainy_day_share AS noaa_ev_rainy_day_share,
       y.vv_turnout_rate AS ces_vv_turnout_rate, y.educ_ba_plus_share AS ces_educ_ba_plus_share, y.effective_n AS ces_effective_n, y.is_split AS ces_geo_bridged_ct_flag,
       v.has_paperless_dre AS has_paperless_dre_2024, r.sites AS registry_live_site_count, e.wait_valid_n AS spae_wait_valid_n, e.effective_n AS spae_effective_n,
       e.wait_over_30m_share AS spae_wait_over_30m_share
FROM counties c
LEFT JOIN noaa_weather w ON w.county_fips_2022 = c.county_fips_2022 AND w."Year" = 2024
LEFT JOIN study_counties y ON y.county_fips_2022 = c.county_fips_2022
LEFT JOIN machines v ON v.county_fips_2022 = c.county_fips_2022
LEFT JOIN (SELECT county_fips_2022, count(*) AS sites FROM polling_registry GROUP BY county_fips_2022) r ON r.county_fips_2022 = c.county_fips_2022
LEFT JOIN spae_county e ON e.county_fips_2022 = c.county_fips_2022 AND e."Year" = 2024
