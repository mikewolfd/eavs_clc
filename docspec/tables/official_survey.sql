-- What local election officials told a national survey, by how many voters their office serves.
WITH answers AS (
  SELECT "Year", upper(variable_code) AS question, t.tier, t.label,
         CASE WHEN raw_row_json LIKE '{%'
              THEN regexp_match(raw_row_json, '"(' || t.label || ')"\s*:\s*"?\s*([-0-9.]+)')[2]
              ELSE replace(CASE t.tier WHEN '0_5k' THEN size_0_5k_pct WHEN '5k_25k' THEN size_5k_25k_pct
                                WHEN '25k_100k' THEN size_25k_100k_pct ELSE size_over_100k_pct END, '%', '') END AS percent
  FROM evic_leo_survey
  CROSS JOIN (VALUES ('0_5k', '0 to 5,000|0-5,000'), ('5k_25k', '5,001 to 25,000|5,001-25,000'),
                     ('25k_100k', '25,001 to 100,000|25,001-100,000'), ('over_100k', '> ?100,000|100,000\+')) t (tier, label)
  WHERE code(response_option) = 'yes'
)
SELECT "Year", tier AS evic_jurisdiction_size_tier,
       max(TRY_CAST(percent AS DOUBLE)) FILTER (WHERE question = 'RETIREMENTELIG') AS evic_natl_tier_retire_elig_pct,
       max(TRY_CAST(percent AS DOUBLE)) FILTER (WHERE question = 'LEAVELEO') AS evic_natl_tier_leave_leo_pct,
       max(TRY_CAST(percent AS DOUBLE)) FILTER (WHERE question = 'HARASS_MYSELF') AS evic_natl_tier_harass_myself_pct
FROM answers
GROUP BY "Year", tier
