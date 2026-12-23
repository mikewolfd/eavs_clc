-- How completely each election office answered the survey's 42 main questions since 2020.
WITH cells AS (
  SELECT row, unnest(answers) AS answer, unnest(reasons) AS reason
  FROM (
    SELECT t.eavs_row_id AS row,
           make_array(
           t.turnout_tot, t.regist_tot, t.regist_actv, t.reg_tot, t.reg_valid, t.reg_updt, t.reg_rej, t.remov_tot,
           t.mail_trans_tot, t.mail_ret, t.mail_rej_tot, t.prov_tot, t.prov_countfull, t.prov_countpart, t.prov_rej, t.prov_oth,
           t.trans_tot, t.retrn_tot, t.count_tot, t.rej_tot, t.rej_late_tot, t.rej_sign_tot, t.fpca_rej_tot, t.mail_cure_tot,
           t.mail_cure_count, t.mail_cure_rej, t.dropbox_tot, t.dropbox_ed_tot, t.dropbox_ev_tot, t.mail_ret_dropbox_tot,
           t.confnotc_tot, t.confnotc_udeliv, t.confnotc_unret, t.confnotc_nochange, t.confnotc_update, t.sdr_tot, t.sdr_ed,
           t.sdr_noed, t.pworker_tot, t.pworker_new, t.drenovvpat_use, t.epb_use) AS answers,
           make_array(
           s.turnout_tot, s.regist_tot, s.regist_actv, s.reg_tot, s.reg_valid, s.reg_updt, s.reg_rej, s.remov_tot,
           s.mail_trans_tot, s.mail_ret, s.mail_rej_tot, s.prov_tot, s.prov_countfull, s.prov_countpart, s.prov_rej, s.prov_oth,
           s.trans_tot, s.retrn_tot, s.count_tot, s.rej_tot, s.rej_late_tot, s.rej_sign_tot, s.fpca_rej_tot, s.mail_cure_tot,
           s.mail_cure_count, s.mail_cure_rej, s.dropbox_tot, s.dropbox_ed_tot, s.dropbox_ev_tot, s.mail_ret_dropbox_tot,
           s.confnotc_tot, s.confnotc_udeliv, s.confnotc_unret, s.confnotc_nochange, s.confnotc_update, s.sdr_tot, s.sdr_ed,
           s.sdr_noed, s.pworker_tot, s.pworker_new, s.drenovvpat_use, s.epb_use) AS reasons
    FROM timeseries t
    LEFT JOIN timeseries_sentinels s ON s.eavs_row_id = t.eavs_row_id
    WHERE t."Year" IN (2020, 2022, 2024)
  ) wide
), counted AS (
  SELECT row, count(*) AS cells,
         count(*) FILTER (WHERE reason = -66) AS n_not_asked,
         count(*) FILTER (WHERE reason = -77) AS n_valid_skip,
         count(*) FILTER (WHERE reason = -88) AS n_not_applicable,
         count(*) FILTER (WHERE reason IN (-99, -99999)) AS n_not_available,
         count(*) FILTER (WHERE reason IS NULL AND answer >= 0) AS n_reported,
         count(*) FILTER (WHERE reason IS NULL AND answer IS NULL) AS n_blank
  FROM cells
  GROUP BY row
), totals AS (
  SELECT *, cells - n_not_asked AS n_asked, cells - n_not_asked - n_not_applicable - n_valid_skip AS n_applicable
  FROM counted
)
SELECT t.eavs_row_id, t."Year", t."State_Full", t."State_Abbr", t."FIPSCode", t.county_fips, t."Jurisdiction_Name",
       n.* EXCEPT (row, cells),
       proportion(n_reported, n_asked) AS reported_share,
       proportion(n_not_available, n_asked) AS not_available_share,
       proportion(n_not_applicable, n_asked) AS not_applicable_share,
       proportion(n_valid_skip, n_asked) AS valid_skip_share,
       proportion(n_blank, n_asked) AS blank_and_anomaly_share,
       proportion(n_reported, n_applicable) AS reported_of_applicable_share,
       proportion(n_not_available, n_applicable) AS not_available_of_applicable_share,
       proportion(n_blank, n_applicable) AS blank_and_anomaly_of_applicable_share,
       completeness_tier(proportion(n_reported, n_applicable)) AS completeness_tier
FROM timeseries t
JOIN totals n ON n.row = t.eavs_row_id
