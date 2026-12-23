-- Polling places, poll workers, drop boxes and how long people waited.
WITH rates AS (
  SELECT "Year", "State_Abbr", county_fips_2022, bool_or(is_partial) AS rate_is_partial,
         max(value) FILTER (WHERE rate = 'dropbox_returned') AS eavs_dropbox_mail_return_share,
         max(value) FILTER (WHERE rate = 'new_pollworkers') AS eavs_new_pollworker_share,
         max(value) FILTER (WHERE rate = 'dropboxes') * 100000.0 AS eavs_dropboxes_per_100k_registered
  FROM county_rates
  WHERE topic = 'polling'
  GROUP BY "Year", "State_Abbr", county_fips_2022
), publici AS (
  SELECT "Year", "State_Abbr", sum(distinct_site_count) AS publici_state_site_count,
         sum(distinct_precinct_count) AS publici_state_precinct_count
  FROM publici_polling
  GROUP BY "Year", "State_Abbr"
), spae AS (
  -- Fewer than 10 people is too few to show a rate.
  SELECT "Year", county_fips_2022, unweighted_n AS spae_county_unweighted_n,
         unless(unweighted_n < 10, wait_mean_minutes) AS spae_county_wait_mean_minutes,
         unless(unweighted_n < 10, wait_over_30m_share) AS spae_county_wait_over_30m_share,
         unless(unweighted_n < 10, polling_place_difficult_share) AS spae_county_polling_difficult_share,
         unless(unweighted_n < 10, equipment_problem_rate) AS spae_county_equipment_problem_rate
  FROM spae_county
), weather AS (
  SELECT * EXCEPT (ed_rain_any_flag, ed_heavy_rain_flag, ed_freeze_flag),
         CASE WHEN ghcn_ed_prcp_mean_mm IS NOT NULL AND (ghcn_ed_station_count <= 0) IS NOT TRUE THEN ed_rain_any_flag END AS ghcn_ed_rain_any_flag,
         CASE WHEN ghcn_ed_prcp_mean_mm IS NOT NULL AND (ghcn_ed_station_count <= 0) IS NOT TRUE THEN ed_heavy_rain_flag END AS ghcn_ed_heavy_rain_flag,
         CASE WHEN ghcn_ed_tmin_mean_c IS NOT NULL AND (ghcn_ed_station_count <= 0) IS NOT TRUE THEN ed_freeze_flag END AS ghcn_ed_freeze_flag
  FROM noaa_weather
), commuting AS (
  -- Residents and jobs from different years can't be compared.
  SELECT county_fips_2022, unless(rac_year <> wac_year, rac_total_jobs) AS lodes_rac_total_jobs,
         wac_total_jobs AS lodes_wac_total_jobs,
         unless(rac_year <> wac_year, jobs_to_resident_workers_ratio) AS lodes_jobs_to_resident_workers_ratio,
         od_res_cross_county_commute_share AS lodes_res_cross_county_commute_share,
         od_res_out_of_state_commute_share AS lodes_res_out_of_state_commute_share,
         od_work_cross_county_inflow_share AS lodes_work_cross_county_inflow_share, lodes_od_year
  FROM census_commuting
), modeled AS (
  -- Modeled waits are shown only when the model passed its own test.
  SELECT "Year", county_fips_2022,
         CASE WHEN mrp_kill_gate_passed AND NOT mrp_point_estimates_killed
              THEN coalesce(mrp_wait_mean_minutes, mrp_wait_minutes_mean) END AS mrp_wait_minutes_mean,
         coalesce(mrp_kill_gate_passed, NOT mrp_point_estimates_killed) AS mrp_kill_gate_passed,
         coalesce(wait_model_mode, CASE WHEN mrp_kill_gate_passed AND NOT mrp_point_estimates_killed
                                        THEN 'mrp_validated' ELSE 'descriptive_shock_and_telemetry_only' END) AS model_mode
  FROM polling_wait_times_mrp_county
), checkins AS (
  SELECT coalesce(TRY_CAST(left(election_date, 4) AS BIGINT), election_year) AS "Year", county_fips_2022,
         sum(checkins_count) FILTER (WHERE code(voting_phase) = 'election_day') AS tenex_ed_checkins_total
  FROM tenex_checkins
  GROUP BY 1, 2
), nc_sites AS (
  SELECT "Year", county_fips_2022, coalesce(site_key_norm, polling_place_id) AS site,
         1.0 - max(CAST(site_present_next_cycle AS INT)) AS closed
  FROM nc_polling_places
  WHERE coalesce(site_key_norm, polling_place_id) IS NOT NULL
  GROUP BY 1, 2, 3
), nc AS (
  SELECT "Year", county_fips_2022, count(*) AS nc_polling_site_count, avg(closed) AS nc_polling_site_exit_rate_next_cycle
  FROM nc_sites
  GROUP BY "Year", county_fips_2022
), joined AS (
  SELECT c.*, r.* EXCEPT ("Year", "State_Abbr", county_fips_2022),
         q.dropbox_mail_return_share AS state_dropbox_mail_return_share,
         q.dropboxes_per_100k_registered AS state_dropboxes_per_100k_registered,
         p.* EXCEPT ("Year", "State_Abbr"), g.* EXCEPT (county_fips_2022), f.* EXCEPT ("Year", county_fips_2022),
         a.* EXCEPT ("Year", "State_Abbr"), b.* EXCEPT ("Year", county_fips_2022), h.* EXCEPT ("Year", county_fips_2022),
         i.* EXCEPT ("Year", "State_Abbr"), w.* EXCEPT ("Year", county_fips_2022), l.* EXCEPT (county_fips_2022),
         k.* EXCEPT ("Year", county_fips_2022), t.* EXCEPT ("Year", county_fips_2022), m.* EXCEPT ("Year", county_fips_2022, model_mode),
         coalesce(m.model_mode, CASE WHEN t."Year" IS NOT NULL THEN 'telemetry_only' END) AS wait_model_mode,
         CASE WHEN h.ces_is_split IS NOT NULL OR k.shock_is_split IS NOT NULL
              THEN h.ces_is_split IS TRUE OR k.shock_is_split IS TRUE END AS ces_geo_bridged_ct_flag,
         d.* EXCEPT ("Year", county_fips_2020), d.county_fips_2020 IS NOT NULL AS has_chen_2016_wait_times,
         x.tenex_ed_checkins_total, x."Year" IS NOT NULL AS tenex_hourly_telemetry_available_flag,
         y.* EXCEPT ("Year", county_fips_2022), u.* EXCEPT ("Year", county_fips_2022),
         v.voters AS in_person, e.pollworker_floor, e.pollworker_swap, e.zero_pollworkers,
         z.pollworker_swap IS TRUE AS county_pollworker_swap
  FROM county_totals c
  LEFT JOIN rates r ON r."Year" = c."Year" AND r."State_Abbr" = c."State_Abbr" AND r.county_fips_2022 = c.county_fips_2022
  LEFT JOIN in_person_voters v ON v."Year" = c."Year" AND v."State_Abbr" = c."State_Abbr" AND v.county_fips_2022 = c.county_fips_2022
  LEFT JOIN state_errors e ON e."Year" = c."Year" AND e."State_Abbr" = c."State_Abbr"
  LEFT JOIN county_errors z
    ON z."Year" = c."Year" AND z."State_Abbr" = c."State_Abbr" AND z.county_fips_2022 = c.county_fips_2022
  LEFT JOIN state_survey_ratios q ON q."Year" = c."Year" AND q."State_Abbr" = c."State_Abbr"
  LEFT JOIN publici p ON p."Year" = c."Year" AND p."State_Abbr" = c."State_Abbr"
  LEFT JOIN registry_sites g ON c."Year" >= 2024 AND g.county_fips_2022 = c.county_fips_2022
  LEFT JOIN polling_place_lists f ON f."Year" = c."Year" AND f.county_fips_2022 = c.county_fips_2022
  LEFT JOIN spae_state a ON a."Year" = c."Year" AND a."State_Abbr" = c."State_Abbr"
  LEFT JOIN spae b ON b."Year" = c."Year" AND b.county_fips_2022 = c.county_fips_2022
  LEFT JOIN ces_county_rates h ON h."Year" = c."Year" AND h.county_fips_2022 = c.county_fips_2022
  LEFT JOIN ces_state i ON i."Year" = c."Year" AND i."State_Abbr" = c."State_Abbr"
  LEFT JOIN weather w ON w."Year" = c."Year" AND w.county_fips_2022 = c.county_fips_2022
  LEFT JOIN commuting l ON c."Year" >= 2020 AND l.county_fips_2022 = c.county_fips_2022
  LEFT JOIN polling_shocks k ON k."Year" = c."Year" AND k.county_fips_2022 = c.county_fips_2022
  LEFT JOIN live_wait_times t ON t."Year" = c."Year" AND t.county_fips_2022 = c.county_fips_2022
  LEFT JOIN modeled m ON m."Year" = c."Year" AND m.county_fips_2022 = c.county_fips_2022
  LEFT JOIN chen_wait_times d
    ON c."Year" = 2016 AND coalesce(d."Year", 2016) = 2016 AND d.county_fips_2020 = c.county_fips_2020
       AND c.county_fips_2022 NOT BETWEEN '09110' AND '09190'
  LEFT JOIN checkins x ON x."Year" = c."Year" AND x."Year" IN (2024, 2026) AND x.county_fips_2022 = c.county_fips_2022
  LEFT JOIN nc y ON y."Year" = c."Year" AND y.county_fips_2022 = c.county_fips_2022
  LEFT JOIN county_rurality u ON u."Year" = c."Year" AND u.county_fips_2022 = c.county_fips_2022
), checked AS (
  SELECT *, CASE WHEN eavs_pworker_tot >= 1 THEN in_person / eavs_pworker_tot END AS voters_per_worker,
         rate_is_partial IS TRUE OR array_has_any(partly, make_array(
           'turnout_tot', 'turnout_ed', 'turnout_ev', 'turnout_mail', 'regist_actv', 'regist_tot', 'mail_ret', 'dropbox_tot',
           'mail_ret_dropbox_tot', 'pworker_tot', 'pworker_new', 'pollplace_ed_tot')) AS is_partly
  FROM joined
)
SELECT * EXCEPT (has_upstream_errata_flag),
       has_upstream_errata_flag OR pollworker_floor AS has_upstream_errata_flag,
       is_partly OR dropped_muni_voter_share > 0 AS is_partial_county_reporting,
       county_completeness(dropped_muni_voter_share, is_partly) AS county_rollup_completeness_tier,
       0.0 AS excluded_errata_voter_share,
       pollworker_floor AS eavs_pworker_statutory_floor_flag,
       -- Hidden where the counts are known to be wrong, or where almost everyone voted by mail.
       unless(pollworker_floor OR pollworker_swap OR county_pollworker_swap OR zero_pollworkers
              OR (eavs_turnout_tot > 0 AND in_person / eavs_turnout_tot < 0.02) IS TRUE
              OR (eavs_pworker_tot <= 5 AND voters_per_worker > 5000) IS TRUE, voters_per_worker) AS eavs_voters_per_pollworker
FROM checked
