-- Every EAVS jurisdiction row with its county. Vermont's shifted cycles lose their mail counts.
SELECT t."Year", t."State_Abbr" AS state, trim(t."FIPSCode") AS fips10,
       b.county_fips_2022 AS county, b.county_fips_2020 AS county_2020,
       code(b.geo_resolution) AS geo_resolution,
       CAST(t.regist_tot AS DOUBLE) AS regist_tot, CAST(t.turnout_tot AS DOUBLE) AS turnout_tot,
       e.is_vt_shift IS TRUE AS is_vt_shift,
       unless(e.is_vt_shift, t.mail_trans_tot) AS mail_trans_tot,
       unless(e.is_vt_shift, t.mail_ret) AS mail_ret,
       unless(e.is_vt_shift, t.mail_count) AS mail_count,
       unless(e.is_vt_shift, t.mail_rej_tot) AS mail_rej_tot,
       unless(e.is_vt_shift, t.mail_rej_late) AS mail_rej_late,
       unless(e.is_vt_shift, t.mail_rej_novotersign) AS mail_rej_novotersign,
       unless(e.is_vt_shift, t.mail_rej_nomatchsign) AS mail_rej_nomatchsign,
       unless(e.is_vt_shift, t.mail_cure_tot) AS mail_cure_tot,
       unless(e.is_vt_shift, t.mail_cure_count) AS mail_cure_count,
       unless(e.is_vt_shift, t.mail_cure_rej) AS mail_cure_rej,
       unless(e.is_vt_shift, t.turnout_mail) AS turnout_mail
FROM timeseries t
LEFT JOIN eavs_geo_bridge b ON b.eavs_row_id = t.eavs_row_id
LEFT JOIN errata_state_years e ON e."Year" = t."Year" AND e.state = t."State_Abbr"
