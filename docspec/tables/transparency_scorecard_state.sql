-- How completely each state's election offices answered the survey's 42 main questions since 2020.
WITH counted AS (
  SELECT "State_Abbr", "Year", count(DISTINCT variable) AS variables_evaluated, max(total_jurisdictions) AS jurisdictions,
         sum(total_jurisdictions) AS total_cells, sum(reported) AS reported, sum(not_available) AS not_available,
         sum(not_applicable) AS not_applicable, sum(valid_skip) AS valid_skip, sum(not_asked) AS not_asked,
         sum(negative_anomaly) AS negative_anomaly, sum(blank) AS blank
  FROM timeseries_missingness
  WHERE "Year" IN (2020, 2022, 2024) AND variable IN (
           'turnout_tot', 'regist_tot', 'regist_actv', 'reg_tot', 'reg_valid', 'reg_updt', 'reg_rej', 'remov_tot',
           'mail_trans_tot', 'mail_ret', 'mail_rej_tot', 'prov_tot', 'prov_countfull', 'prov_countpart', 'prov_rej', 'prov_oth',
           'trans_tot', 'retrn_tot', 'count_tot', 'rej_tot', 'rej_late_tot', 'rej_sign_tot', 'fpca_rej_tot', 'mail_cure_tot',
           'mail_cure_count', 'mail_cure_rej', 'dropbox_tot', 'dropbox_ed_tot', 'dropbox_ev_tot', 'mail_ret_dropbox_tot',
           'confnotc_tot', 'confnotc_udeliv', 'confnotc_unret', 'confnotc_nochange', 'confnotc_update', 'sdr_tot', 'sdr_ed',
           'sdr_noed', 'pworker_tot', 'pworker_new', 'drenovvpat_use', 'epb_use')
  GROUP BY "State_Abbr", "Year"
), totals AS (
  SELECT *, total_cells - not_asked AS asked_cells, total_cells - not_asked - not_applicable - valid_skip AS applicable_cells
  FROM counted
)
SELECT *,
       proportion(reported, asked_cells) AS reported_share,
       proportion(not_available, asked_cells) AS not_available_share,
       proportion(not_applicable, asked_cells) AS not_applicable_share,
       proportion(valid_skip, asked_cells) AS valid_skip_share,
       proportion(blank + negative_anomaly, asked_cells) AS blank_and_anomaly_share,
       proportion(reported, applicable_cells) AS reported_of_applicable_share,
       proportion(not_available, applicable_cells) AS not_available_of_applicable_share,
       proportion(blank + negative_anomaly, applicable_cells) AS blank_and_anomaly_of_applicable_share,
       completeness_tier(proportion(reported, applicable_cells)) AS completeness_tier
FROM totals
