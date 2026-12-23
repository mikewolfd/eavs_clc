-- How 2020 counties map onto 2022 counties. Connecticut's old counties are split among its
-- planning regions by registered voters, or by number of towns when a town is missing.
WITH towns AS (
  SELECT left(legacy_cousub_fips, 5) AS county_fips_2020, planning_region_fips AS county_fips_2022, count(*) AS towns
  FROM ct_towns
  GROUP BY left(legacy_cousub_fips, 5), planning_region_fips
), voters AS (
  SELECT "Year", county_fips_2020, county_fips_2022, count(DISTINCT eavs_row_id) AS towns, sum(regist_tot) AS voters
  FROM jurisdictions
  WHERE "State_Abbr" = 'CT' AND regist_tot > 0 AND regexp_like('regist_tot', wrong_row) IS NOT TRUE
    AND county_fips_2020 IS NOT NULL AND county_fips_2022 IS NOT NULL
  GROUP BY "Year", county_fips_2020, county_fips_2022
), complete AS (
  -- The newest year in which every town of the old county gave a number that can be right.
  SELECT county_fips_2020, max("Year") AS year
  FROM (
    SELECT v."Year", v.county_fips_2020
    FROM voters v
    LEFT JOIN towns t ON t.county_fips_2020 = v.county_fips_2020 AND t.county_fips_2022 = v.county_fips_2022
    JOIN (SELECT county_fips_2020, count(*) AS regions, sum(towns) AS towns FROM towns GROUP BY county_fips_2020) a
      ON a.county_fips_2020 = v.county_fips_2020
    GROUP BY v."Year", v.county_fips_2020
    HAVING count(*) = count(t.towns) AND count(*) = max(a.regions) AND sum(v.towns) >= max(a.towns)
  )
  GROUP BY county_fips_2020
), shares AS (
  SELECT t.*, CAST(t.towns AS DOUBLE) / sum(t.towns) OVER (PARTITION BY t.county_fips_2020) AS town_share,
         v.voters / sum(v.voters) OVER (PARTITION BY t.county_fips_2020) AS voter_share
  FROM towns t
  LEFT JOIN complete c ON c.county_fips_2020 = t.county_fips_2020
  LEFT JOIN voters v ON v."Year" = c.year AND v.county_fips_2020 = t.county_fips_2020 AND v.county_fips_2022 = t.county_fips_2022
), pairs AS (
  SELECT p.*, CASE WHEN p.county_fips_2020 = '51515' AND p.county_fips_2022 = '51019' THEN 'merged_bedford'
                   WHEN p.county_fips_2020 = p.county_fips_2022 THEN 'unchanged'
                   WHEN left(p.county_fips_2020, 2) = '09' AND left(p.county_fips_2022, 2) = '09' THEN 'split_m2m_ct_towns'
                   ELSE 'renamed_1to1' END AS bitemporal_relation_type
  FROM county_pairs p
)
SELECT p.county_fips_2020, p.county_fips_2022, d."State_Abbr", p.bitemporal_relation_type,
       s.towns AS ct_town_count,
       CASE WHEN p.bitemporal_relation_type <> 'split_m2m_ct_towns' THEN 1.0 ELSE s.town_share END AS town_share_of_2020_county,
       CASE WHEN p.bitemporal_relation_type <> 'split_m2m_ct_towns' THEN 1.0
            ELSE coalesce(s.voter_share, s.town_share) END AS voter_share_of_2020_county
FROM pairs p
JOIN dim_state d ON d.state_fips = left(p.county_fips_2022, 2)
LEFT JOIN shares s ON s.county_fips_2020 = p.county_fips_2020 AND s.county_fips_2022 = p.county_fips_2022
