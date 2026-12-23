-- One row per county and year: summed counts and how the county was put together.
SELECT "Year", state, county, count(*) AS n,
       CASE WHEN count(DISTINCT nullif(trim(county_2020), '')) = 1 THEN min(nullif(trim(county_2020), '')) END AS county_2020,
       CASE WHEN bool_or(geo_resolution = 'municipal_board') THEN 'county_and_board'
            WHEN bool_and(geo_resolution IN ('municipality_single_county', 'multi_county', 'municipality')) THEN 'municipality'
            WHEN bool_or(geo_resolution = 'municipality_single_county') AND bool_or(geo_resolution = 'county') THEN 'county_and_board'
            ELSE 'county' END AS grain,
       sum(mail_trans_tot) AS sent, sum(mail_ret) AS ret, sum(mail_count) AS cnt, sum(mail_rej_tot) AS rej,
       sum(mail_rej_late) AS rej_late, sum(mail_rej_novotersign) AS rej_nosig, sum(mail_rej_nomatchsign) AS rej_nomatch,
       sum(mail_cure_tot) AS cure_tot, sum(mail_cure_count) AS cure_cnt, sum(mail_cure_rej) AS cure_rej,
       sum(turnout_mail) AS turnout_mail,
       -- some but not all of the county's jurisdictions reported at least one of the counts
       (partly_reported(count(mail_trans_tot), count(*)) OR partly_reported(count(mail_ret), count(*))
        OR partly_reported(count(mail_count), count(*)) OR partly_reported(count(mail_rej_tot), count(*))
        OR partly_reported(count(mail_rej_late), count(*)) OR partly_reported(count(mail_rej_novotersign), count(*))
        OR partly_reported(count(mail_rej_nomatchsign), count(*)) OR partly_reported(count(mail_cure_tot), count(*))
        OR partly_reported(count(mail_cure_count), count(*)) OR partly_reported(count(mail_cure_rej), count(*))
        OR partly_reported(count(turnout_mail), count(*))) AS partial_intra
FROM jurisdictions
WHERE county IS NOT NULL
GROUP BY "Year", state, county
