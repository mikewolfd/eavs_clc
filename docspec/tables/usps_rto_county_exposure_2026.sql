-- How far each county's mail travels to be sorted, and how long First-Class Mail should take to
-- reach it, under the Postal Service's 2026 routing.
WITH zips AS (
  SELECT h.county_fips_2022, r.*, CASE WHEN h.res_ratio > 0 THEN h.res_ratio ELSE h.tot_ratio END AS weight
  FROM hud_zip_county h
  JOIN usps_fast_facility_routing r ON r.zip5 = lpad(h.zip5, 5, '0')
  WHERE left(h.county_fips_2022, 2) <> '00' AND greatest(h.res_ratio, h.tot_ratio) > 0
), routes AS (
  SELECT county_fips_2022, count(DISTINCT zip5) AS zips,
         share(sum(weight * distance_to_processing_miles), sum(weight) FILTER (WHERE distance_to_processing_miles IS NOT NULL)) AS miles,
         max(distance_to_processing_miles) AS most_miles, min(distance_to_processing_miles) AS least_miles,
         sum(CASE WHEN is_rto_gt50mi_corridor THEN weight ELSE 0.0 END) / sum(weight) AS far,
         sum(CASE WHEN is_cross_state_processing THEN weight ELSE 0.0 END) / sum(weight) AS cross_state,
         sum(CASE WHEN processing_facility_tier = 'RPDC' THEN weight ELSE 0.0 END) / sum(weight) AS rpdc,
         sum(CASE WHEN processing_facility_tier = 'LPC' THEN weight ELSE 0.0 END) / sum(weight) AS lpc,
         sum(CASE WHEN is_sdc_delivery_unit THEN weight ELSE 0.0 END) / sum(weight) AS sdc
  FROM zips
  GROUP BY county_fips_2022
), plants AS (
  SELECT county_fips_2022, processing_facility_name AS name, processing_facility_state AS state, processing_facility_tier AS tier,
         row_number() OVER (PARTITION BY county_fips_2022 ORDER BY sum(weight) DESC, processing_facility_name) AS place
  FROM zips
  GROUP BY county_fips_2022, processing_facility_name, processing_facility_state, processing_facility_tier
), areas AS (
  SELECT county_fips_2022, "State_Abbr", lpad(zcta3, 3, '0') AS zip3, res_ratio, tot_ratio,
         CASE WHEN res_ratio > 0 THEN res_ratio ELSE tot_ratio END AS weight
  FROM hud_zcta3_county
  WHERE left(county_fips_2022, 2) <> '00'
), area_states AS (
  SELECT zip3, first_value("State_Abbr" ORDER BY res_ratio DESC, tot_ratio DESC, county_fips_2022) AS state FROM areas GROUP BY zip3
), standards AS (
  SELECT s.dest_zip3 AS zip3, avg(s.fcm_service_standard) AS days, avg(s.fcm_service_standard) FILTER (WHERE s.is_same_zip3) AS local_days,
         avg(s.fcm_service_standard) FILTER (WHERE o.state = d.state) AS state_days,
         max(s.fcm_service_standard) FILTER (WHERE o.state = d.state) AS state_most_days,
         avg(CASE WHEN s.fcm_service_standard > 3 THEN 1.0 ELSE 0.0 END) FILTER (WHERE o.state = d.state) AS state_slow
  FROM usps_service_standards s
  LEFT JOIN area_states o ON o.zip3 = s.origin_zip3
  LEFT JOIN area_states d ON d.zip3 = s.dest_zip3
  WHERE s.fcm_service_standard IS NOT NULL
  GROUP BY s.dest_zip3
), delivery AS (
  SELECT a.county_fips_2022,
         share(sum(a.weight * s.local_days), sum(a.weight) FILTER (WHERE s.local_days IS NOT NULL)) AS local_days,
         round(share(sum(a.weight * s.state_days), sum(a.weight) FILTER (WHERE s.state_days IS NOT NULL)), 4) AS state_days,
         max(s.state_most_days) AS state_most_days,
         share(sum(a.weight * s.state_slow), sum(a.weight) FILTER (WHERE s.state_slow IS NOT NULL)) AS state_slow,
         share(sum(a.weight * s.days), sum(a.weight) FILTER (WHERE s.days IS NOT NULL)) AS days
  FROM areas a
  JOIN standards s ON s.zip3 = a.zip3
  WHERE a.weight > 0
  GROUP BY a.county_fips_2022
), counties AS (
  SELECT c.county_fips_2022, c."State_Abbr", c.county_name, c.is_ct_planning_region, r.* EXCEPT (county_fips_2022, miles, far),
         round(r.miles, 3) AS miles, round(r.far, 5) AS far, r.far AS exact_far, p.name, p.state, p.tier, d.* EXCEPT (county_fips_2022)
  FROM dim_county_2022 c
  LEFT JOIN routes r ON r.county_fips_2022 = c.county_fips_2022
  LEFT JOIN plants p ON p.county_fips_2022 = c.county_fips_2022 AND p.place = 1
  LEFT JOIN delivery d ON d.county_fips_2022 = c.county_fips_2022
), banded AS (
  SELECT *, CASE WHEN miles IS NULL THEN 'unknown' WHEN far >= 0.5 OR miles > 50 THEN 'far' WHEN far > 0 OR miles > 25 THEN 'regional' ELSE 'near' END AS band
  FROM counties
)
SELECT county_fips_2022, "State_Abbr", county_name, is_ct_planning_region, coalesce(zips, 0) AS zip5_count_mapped,
       miles AS res_weighted_dist_to_hub_miles, round(most_miles, 3) AS max_zip_dist_to_hub_miles, round(least_miles, 3) AS min_zip_dist_to_hub_miles,
       far AS rto_gt50mi_res_share, coalesce(exact_far >= 0.5, false) AS is_rto_gt50mi_majority_county,
       coalesce(exact_far > 0, false) AS is_rto_gt50mi_any_corridor_county, round(cross_state, 5) AS cross_state_processing_res_share,
       round(rpdc, 5) AS rpdc_served_res_share, round(lpc, 5) AS lpc_served_res_share, round(sdc, 5) AS sdc_delivery_res_share,
       name AS primary_processing_facility_name, state AS primary_processing_facility_state, tier AS primary_processing_facility_tier,
       round(local_days, 4) AS fcm_local_same_zip3_days, state_days AS fcm_instate_inbound_mean_days, state_most_days AS fcm_instate_inbound_max_days,
       round(state_slow, 4) AS fcm_instate_inbound_gt3d_share, round(days, 4) AS fcm_national_inbound_mean_days,
       CASE band WHEN 'unknown' THEN 'unmapped_remote'
         ELSE CASE band WHEN 'far' THEN 'rto_gt50mi' WHEN 'regional' THEN 'regional_25_to_50mi' ELSE 'metro_le25mi' END
              || CASE WHEN tier IN ('RPDC', 'LPC') THEN '__rpdc_lpc' ELSE '__legacy_scf' END END AS imb_probe_sampling_stratum,
       CASE band WHEN 'unknown' THEN 'unobserved' WHEN 'far' THEN CASE WHEN state_days >= 3 THEN 'critical' ELSE 'high' END
                 WHEN 'regional' THEN 'elevated' ELSE 'low' END AS rto_postmark_lag_risk_tier
FROM banded
