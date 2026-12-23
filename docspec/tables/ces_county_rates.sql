-- Turnout and mail voting from the Cooperative Election Study, on 2022 county codes. The study
-- uses Connecticut's old counties, so people and rates are shared out among planning regions.
WITH ct AS (
  SELECT c."Year", s.county_fips_2022, c.vv_turnout_rate, c.self_turnout_rate, c.mode_mail_absentee_share,
         c.unweighted_n * s.share AS people,
         CASE WHEN c.unweighted_n * s.share > 0 THEN c.unweighted_n * s.share ELSE s.share END AS w
  FROM ces_county c
  JOIN ct_county_shares s ON s.county_fips_2020 = c.county_fips_2022
), regions AS (
  SELECT "Year", county_fips_2022, sum(people) AS people,
         sum(vv_turnout_rate * w) / sum(w) FILTER (WHERE vv_turnout_rate IS NOT NULL) AS vv_turnout_rate,
         sum(self_turnout_rate * w) / sum(w) FILTER (WHERE self_turnout_rate IS NOT NULL) AS self_turnout_rate,
         sum(mode_mail_absentee_share * w) / sum(w) FILTER (WHERE mode_mail_absentee_share IS NOT NULL) AS mode_mail_absentee_share
  FROM ct
  WHERE NOT EXISTS (SELECT 1 FROM ces_county c WHERE c."Year" = ct."Year" AND c.county_fips_2022 = ct.county_fips_2022)
  GROUP BY "Year", county_fips_2022
), ranked AS (
  -- Round so that the regions still add up to the state total: the largest fractions round up.
  SELECT *, round(sum(people) OVER (PARTITION BY "Year")) - sum(floor(people)) OVER (PARTITION BY "Year") AS spare,
         row_number() OVER (PARTITION BY "Year" ORDER BY people - floor(people) DESC NULLS LAST, county_fips_2022) AS place
  FROM regions
), counties AS (
  SELECT "Year", county_fips_2022, unweighted_n, vv_turnout_rate, self_turnout_rate, mode_mail_absentee_share, false AS is_split
  FROM ces_county
  WHERE county_fips_2022 NOT BETWEEN '09001' AND '09015'
  UNION ALL
  SELECT "Year", county_fips_2022, floor(people) + CASE WHEN place <= spare THEN 1 ELSE 0 END,
         vv_turnout_rate, self_turnout_rate, mode_mail_absentee_share, true
  FROM ranked
)
SELECT "Year", county_fips_2022, unweighted_n AS ces_county_unweighted_n,
       unless(unweighted_n < 10, vv_turnout_rate) AS ces_county_vv_turnout_rate,
       unless(unweighted_n < 10, self_turnout_rate) AS ces_county_self_turnout_rate,
       mode_mail_absentee_share AS ces_county_mode_mail_share, is_split AS ces_is_split
FROM counties
