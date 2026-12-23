-- The share of each old Connecticut county that went to each planning region.
SELECT county_fips_2020, county_fips_2022, voter_share_of_2020_county AS share,
       count(*) OVER (PARTITION BY county_fips_2022) AS counties
FROM bridge_county_2020_2022
WHERE bitemporal_relation_type = 'split_m2m_ct_towns'
