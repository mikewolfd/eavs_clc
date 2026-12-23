-- What elections cost, who paid, who runs them, and the disasters that hit them.
WITH joined AS (
  SELECT c.*, CASE WHEN c.eavs_regist_tot BETWEEN 0 AND 5000 THEN '0_5k' WHEN c.eavs_regist_tot <= 25000 THEN '5k_25k'
                   WHEN c.eavs_regist_tot <= 100000 THEN '25k_100k' WHEN c.eavs_regist_tot > 100000 THEN 'over_100k' END AS size_tier
  FROM county_totals c
), money AS (
  SELECT c.*, m.* EXCEPT ("Year", "State_Abbr", county_fips_2022), b.* EXCEPT ("Year", county_fips_2022),
         share(b.election_spend_total_usd, c.eavs_regist_tot) AS spend_per_voter
  FROM joined c
  LEFT JOIN election_costs_study m
    ON m."Year" = c."Year" AND m."State_Abbr" = c."State_Abbr" AND m.county_fips_2022 = c.county_fips_2022
  LEFT JOIN election_budgets b ON b."Year" = c."Year" AND b.county_fips_2022 = c.county_fips_2022
)
SELECT c.* EXCEPT (is_headline_comparable),
       array_has_any(partly, make_array('turnout_tot', 'regist_tot', 'mail_ret', 'mail_rej_tot')) OR dropped_muni_voter_share > 0 AS is_partial_county_reporting,
       county_completeness(dropped_muni_voter_share, array_has_any(partly, make_array('turnout_tot', 'regist_tot', 'mail_ret', 'mail_rej_tot')))
         AS county_rollup_completeness_tier,
       0.0 AS excluded_errata_voter_share,
       is_headline_comparable AND (election_spend_total_usd < 500 OR spend_per_voter < 0.25) IS NOT TRUE AS is_headline_comparable,
       CASE WHEN is_headline_comparable AND (election_spend_total_usd < 500 OR spend_per_voter < 0.25 OR dropped_muni_voter_share > 0.05) IS NOT TRUE
            THEN spend_per_voter END AS election_spend_per_reg_voter_usd,
       g.grant_amount_usd AS ctcl_grant_amount_usd, g.grant_amount_per_capita AS ctcl_grant_per_capita,
       coalesce(g.received_ctcl_grant, g.grant_amount_usd > 0) AS ctcl_received_grant,
       h.award_count AS hava_state_award_count, h.total_award_amount AS hava_state_total_award_amount,
       h.covid_cares_amount AS hava_state_covid_cares_amount,
       s.total_election_expenditure AS ca_sco_total_election_expenditure, s.expenditure_per_capita AS ca_sco_expenditure_per_capita,
       k.* EXCEPT ("Year", county_fips_2022), p.* EXCEPT ("Year", "State_Abbr"),
       v.vca_first_year AS hall_vca_first_year,
       CASE WHEN c."State_Abbr" = 'CA' AND EXISTS (SELECT 1 FROM hall_vbm WHERE left(county_fips_2022, 2) = '06')
            THEN coalesce(c."Year" >= v.vca_first_year, false) END AS hall_vbm_adopted_flag,
       d.mean_nominate_dim1 AS voteview_mean_nominate_dim1, d.sd_nominate_dim1 AS voteview_sd_nominate_dim1,
       d.dem_share AS voteview_dem_share, d.rep_share AS voteview_rep_share,
       x.* EXCEPT ("Year", "State_Abbr", county_fips_2022),
       CASE WHEN EXISTS (SELECT 1 FROM official_survey) THEN c.size_tier END AS evic_jurisdiction_size_tier,
       e.* EXCEPT ("Year", evic_jurisdiction_size_tier),
       a.n_districts AS alarm_cd2020_n_districts, a.enacted_e_dem AS alarm_cd2020_enacted_e_dem,
       a.sim_e_dem_mean AS alarm_cd2020_sim_e_dem_mean, a.enacted_egap AS alarm_cd2020_enacted_egap,
       a.sim_egap_mean AS alarm_cd2020_sim_egap_mean, a.enacted_pbias AS alarm_cd2020_enacted_pbias,
       a.sim_pbias_mean AS alarm_cd2020_sim_pbias_mean, a.enacted_county_splits AS alarm_cd2020_enacted_county_splits,
       a.sim_county_splits_mean AS alarm_cd2020_sim_county_splits_mean,
       f.* EXCEPT ("Year", "State_Abbr"), y.* EXCEPT ("Year", county_fips_2022), i.* EXCEPT ("Year", county_fips_2022),
       r.ers_rucc_2023, r.ers_rural_flag
FROM money c
LEFT JOIN ctcl_grants g ON c."Year" = 2020 AND g."Year" = 2020 AND g.county_fips_2022 = c.county_fips_2022
LEFT JOIN hava_usaspending h ON h."Year" = c."Year" AND h."State_Abbr" = c."State_Abbr"
LEFT JOIN ca_sco s ON s."Year" = c."Year" AND s.county_fips_2022 = c.county_fips_2022
LEFT JOIN clerks_and_contests k ON k."Year" = c."Year" AND k.county_fips_2022 = c.county_fips_2022
LEFT JOIN state_official_pay p ON p."Year" = c."Year" AND p."State_Abbr" = c."State_Abbr"
LEFT JOIN hall_vbm v ON c."State_Abbr" = 'CA' AND v.county_fips_2022 = c.county_fips_2022
LEFT JOIN voteview_delegation d ON d."Year" = c."Year" AND d."State_Abbr" = c."State_Abbr"
LEFT JOIN county_disasters x ON x."Year" = c."Year" AND x."State_Abbr" = c."State_Abbr" AND x.county_fips_2022 = c.county_fips_2022
LEFT JOIN official_survey e ON e."Year" = c."Year" AND e.evic_jurisdiction_size_tier = c.size_tier
LEFT JOIN alarm_simulations a ON c."Year" >= 2020 AND a."State_Abbr" = c."State_Abbr"
LEFT JOIN state_campaign_money f ON f."Year" = c."Year" AND f."State_Abbr" = c."State_Abbr"
LEFT JOIN election_vendor_payments y ON y."Year" = c."Year" AND y.county_fips_2022 = c.county_fips_2022
LEFT JOIN election_grants i ON i."Year" = c."Year" AND i.county_fips_2022 = c.county_fips_2022
LEFT JOIN county_rurality r ON r."Year" = c."Year" AND r.county_fips_2022 = c.county_fips_2022
