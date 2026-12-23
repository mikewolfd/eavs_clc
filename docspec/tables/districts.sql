-- Congressional districts under the 2020 apportionment, which covers the 118th to 120th
-- Congresses. A state's only district is 00. Places whose delegates can't vote have 98.
WITH seats AS (
  SELECT s.*, CASE WHEN n.column2 IS NULL THEN 98 WHEN n.column2 = 1 THEN 0 END AS only_district, n.column2 AS seats
  FROM dim_state s
  LEFT JOIN (VALUES
    ('AL', 7), ('AK', 1), ('AZ', 9), ('AR', 4), ('CA', 52), ('CO', 8), ('CT', 5), ('DE', 1), ('FL',
    28), ('GA', 14), ('HI', 2), ('ID', 2), ('IL', 17), ('IN', 9), ('IA', 4), ('KS', 4), ('KY', 6),
    ('LA', 6), ('ME', 2), ('MD', 8), ('MA', 9), ('MI', 13), ('MN', 8), ('MS', 4), ('MO', 8), ('MT',
    2), ('NE', 3), ('NV', 4), ('NH', 2), ('NJ', 12), ('NM', 3), ('NY', 26), ('NC', 14), ('ND', 1),
    ('OH', 15), ('OK', 5), ('OR', 6), ('PA', 17), ('RI', 2), ('SC', 7), ('SD', 1), ('TN', 9), ('TX',
    38), ('UT', 4), ('VT', 1), ('VA', 11), ('WA', 10), ('WV', 2), ('WI', 8), ('WY', 1)
  ) n ON n.column1 = s."State_Abbr"
), numbered AS (
  SELECT *, unnest(CASE WHEN only_district IS NULL THEN generate_series(1, seats) ELSE make_array(only_district) END) AS district
  FROM seats
)
SELECT state_fips || lpad(CAST(district AS VARCHAR), 2, '0') AS cd_geoid, "State_Abbr", state_fips,
       lpad(CAST(district AS VARCHAR), 2, '0') AS cd_code,
       CASE WHEN "State_Abbr" = 'PR' THEN 'Resident Commissioner District (at Large)' WHEN district = 98 THEN 'Delegate District (at Large)'
            WHEN district = 0 THEN 'Congressional District (at Large)' ELSE 'Congressional District ' || CAST(district AS VARCHAR) END
         || ', ' || state_full AS cd_name,
       state_fips || CASE WHEN district = 98 THEN '00' ELSE lpad(CAST(district AS VARCHAR), 2, '0') END AS hud_cd_geoid
FROM numbered
