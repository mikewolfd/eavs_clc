-- Who lives in each county, what keeps them from voting, and the lawsuits about it. Census figures
-- from 2020 or later never describe an earlier year.
SELECT c.*,
       array_has_any(partly, make_array('turnout_tot', 'regist_tot', 'regist_actv', 'mail_rej_tot', 'prov_rej', 'remov_tot'))
         OR dropped_muni_voter_share > 0 AS is_partial_county_reporting,
       county_completeness(dropped_muni_voter_share,
         array_has_any(partly, make_array('turnout_tot', 'regist_tot', 'regist_actv', 'mail_rej_tot', 'prov_rej', 'remov_tot')))
         AS county_rollup_completeness_tier,
       0.0 AS excluded_errata_voter_share,
       c."State_Abbr" IN ('AL', 'FL', 'LA', 'NC', 'SC') AS is_self_reported_race_state,
       r.* EXCEPT ("Year", county_fips_2022), r.svra_black_share IS NULL AS ecological_fallacy_guard_flag,
       v.rpl_themes AS svi_rpl_themes, v.rpl_theme1 AS svi_rpl_theme1_ses, v.rpl_theme3 AS svi_rpl_theme3_minority,
       v.ep_disabl AS svi_ep_disabl, v.ep_limeng AS svi_ep_limeng, v.ep_noint AS svi_ep_noint, v.svi_year AS svi_vintage_year,
       b.adult_disability_rate AS acs_b18101_adult_disability_rate,
       b.senior_65plus_disability_rate AS acs_b18101_senior_65plus_disability_rate,
       d.adult_18plus_disability_share AS acs_s1810_adult_disability_share,
       d.ambulatory_difficulty_18plus_share AS acs_s1810_ambulatory_18plus_share,
       d.vision_difficulty_18plus_share AS acs_s1810_vision_18plus_share,
       m.mobility_rate_1yr AS acs_mobility_rate_1yr, m.broadband_any_share AS acs_broadband_any_share,
       m.no_internet_share AS acs_no_internet_share, m.adult_18plus_lep_share AS acs_adult_18plus_lep_share,
       p.raked_turnout_rate AS cps_raked_turnout_rate, p.raked_disability_turnout_rate AS cps_raked_disability_turnout_rate,
       p.raked_nondisability_turnout_rate AS cps_raked_nondisability_turnout_rate,
       p.raked_disability_turnout_gap AS cps_raked_disability_turnout_gap,
       CASE WHEN p."Year" IS NOT NULL THEN coalesce(p.raked_turnout_rate, p.raked_disability_turnout_rate) IS NOT NULL
            END AS cps_hur_achen_raked_flag,
       CASE WHEN c."Year" >= 2020 THEN coalesce(t.has_aiannh_overlap, t.aiannh_land_area_share > 0) END AS has_aiannh_overlap,
       CASE WHEN c."Year" >= 2020 THEN t.aiannh_land_area_share END AS aiannh_land_area_share,
       CASE WHEN c."Year" >= 2022 THEN t.aian_cvap_share END AS aian_cvap_share,
       CASE WHEN c."Year" >= 2022 THEN t.aiannh_tract_cvap_share END AS aiannh_tract_cvap_share,
       CASE WHEN c."Year" >= 2022 THEN t.total_cvap_est END AS tribal_total_cvap_est,
       coalesce(t.race_schema_vintage, CASE WHEN c."Year" >= 2027 THEN 'spd15_2024' ELSE 'spd15_1997' END) AS race_schema_vintage,
       g.low_response_score_pop_wtd AS pdb_low_response_score_pop_wtd,
       g.self_response_rate_cen_2020 AS pdb_self_response_rate_cen_2020,
       g.pct_rural_pop_cen_2020 AS pdb_pct_rural_pop_cen_2020, g.med_hhd_inc_acs_20_24 AS pdb_med_hhd_inc,
       u.* EXCEPT ("Year", county_fips_2022),
       l.vra_case_count AS state_vra_case_count, l.vra_plaintiff_success_count AS state_vra_plaintiff_success_count,
       l.vra_violation_found_count AS state_vra_violation_found_count, o.* EXCEPT ("Year", "State_Abbr"),
       x.* EXCEPT ("Year", county_fips_2022),
       e.n_leas AS urban_ed_n_leas, e.number_of_schools AS urban_ed_number_of_schools,
       e.ccd_total_enrollment AS urban_ed_ccd_total_enrollment, e.saipe_child_poverty_rate AS urban_ed_saipe_child_poverty_rate,
       e.enr_locale_rural_share AS urban_ed_locale_rural_share, e.enr_locale_city_share AS urban_ed_locale_city_share,
       e.year AS urban_ed_data_year,
       f.black AS state_felony_disenfranchised_black, f.black_pct AS state_felony_disenfranchised_black_pct_vep,
       f.latino AS state_felony_disenfranchised_latino, f.latino_pct AS state_felony_disenfranchised_latino_pct_vep,
       h.* EXCEPT ("Year", "State_Abbr", county_fips_2022), k.* EXCEPT ("Year", "State_Abbr", county_fips_2022)
FROM county_totals c
LEFT JOIN voters_by_race r ON r."Year" = c."Year" AND r.county_fips_2022 = c.county_fips_2022
LEFT JOIN cdc_svi v ON c."Year" >= 2020 AND v.county_fips_2022 = c.county_fips_2022
LEFT JOIN acs_b18101 b ON c."Year" >= 2020 AND b.county_fips_2022 = c.county_fips_2022
LEFT JOIN census_s1810 d ON c."Year" >= 2020 AND d.county_fips_2022 = c.county_fips_2022
LEFT JOIN census_mobility_bb m ON c."Year" >= 2020 AND m.county_fips_2022 = c.county_fips_2022
LEFT JOIN cps_disability_state p ON p."Year" = c."Year" AND p."State_Abbr" = c."State_Abbr"
LEFT JOIN tribal_aiannh t ON t.county_fips_2022 = c.county_fips_2022
LEFT JOIN pdb_county g ON c."Year" >= 2020 AND g.county_fips_2022 = c.county_fips_2022
LEFT JOIN county_unemployment u ON u."Year" = c."Year" AND u.county_fips_2022 = c.county_fips_2022
LEFT JOIN umich_vra l ON l."Year" = c."Year" AND l."State_Abbr" = c."State_Abbr"
LEFT JOIN (
  SELECT "Year", "State_Abbr", sum(opinion_count) AS state_courtlistener_opinion_count,
         sum(published_opinion_count) AS state_courtlistener_published_opinion_count
  FROM courtlistener
  GROUP BY "Year", "State_Abbr"
) o ON o."Year" = c."Year" AND o."State_Abbr" = c."State_Abbr"
LEFT JOIN texas_spanish_surnames x ON x."Year" = c."Year" AND x.county_fips_2022 = c.county_fips_2022
LEFT JOIN urban_education_county e ON c."Year" >= 2020 AND e.county_fips_2022 = c.county_fips_2022
LEFT JOIN felony_disenfranchisement f ON f."Year" = c."Year" AND f."State_Abbr" = c."State_Abbr"
LEFT JOIN county_language_help h
  ON h."Year" = c."Year" AND h."State_Abbr" = c."State_Abbr" AND h.county_fips_2022 = c.county_fips_2022
LEFT JOIN county_eligible_voters k
  ON k."Year" = c."Year" AND k."State_Abbr" = c."State_Abbr" AND k.county_fips_2022 = c.county_fips_2022
