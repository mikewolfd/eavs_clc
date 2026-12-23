-- Wisconsin cities that cross a county line, and the share of their adults in each county.
SELECT column1 AS town, column2 AS county_fips_2022, column3 AS share
FROM (VALUES ('53000', '55079', 1.0), ('00100', '55019', 1215.0 / 1665.0), ('00100', '55073', 450.0 / 1665.0)) v
