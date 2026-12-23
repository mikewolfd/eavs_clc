-- Which release of the 2024 precinct data each state comes from, and whether it passed its checks.
-- The combined release replaces the two before it. Its files carry their own status.
WITH combined AS (
  SELECT "State_Abbr" FROM precinct_crosswalk_2024 UNION SELECT "State_Abbr" FROM precinct_block_weights_2024
), second AS (
  SELECT "State_Abbr" FROM precinct_2024_expansion UNION SELECT "State_Abbr" FROM precinct_2024_block_weights
), first AS (
  SELECT "State_Abbr" FROM precinct_canonical_crosswalk UNION SELECT "State_Abbr" FROM precinct_block_weights_2020
), checks AS (
  SELECT 'combined' AS release, "State_Abbr", upper(qa_status) AS status FROM precinct_crosswalk_2024_qa
  UNION ALL SELECT 'second', "State_Abbr", upper(qa_status) FROM precinct_2024_expansion_qa
), checked AS (
  SELECT release, "State_Abbr", max(status) AS status FROM checks WHERE status IS NOT NULL GROUP BY release, "State_Abbr"
), states AS (
  SELECT 'combined' AS release, c."State_Abbr", k.status, true AS has_files
  FROM combined c
  LEFT JOIN checked k ON k.release = 'combined' AND k."State_Abbr" = c."State_Abbr"
  UNION ALL
  SELECT k.release, k."State_Abbr", k.status, s."State_Abbr" IS NOT NULL
  FROM checked k
  LEFT JOIN second s ON k.release = 'second' AND s."State_Abbr" = k."State_Abbr"
  LEFT ANTI JOIN combined c ON k.release = 'combined' AND c."State_Abbr" = k."State_Abbr"
  UNION ALL
  -- States checked in the first release, from before results were written down for each state.
  SELECT 'first', f."State_Abbr", 'PASS', true
  FROM first f
  LEFT ANTI JOIN second s ON s."State_Abbr" = f."State_Abbr"
  LEFT ANTI JOIN checked k ON k.release = 'second' AND k."State_Abbr" = f."State_Abbr"
  WHERE f."State_Abbr" IN ('AZ', 'CA', 'CO', 'CT', 'DC', 'DE', 'HI', 'LA', 'ME', 'MO', 'MT', 'NC', 'NM', 'NV', 'TN', 'VA', 'WA', 'WI', 'WV', 'WY')
)
SELECT *
FROM states
WHERE (release = 'combined') = ((SELECT count(*) FROM combined) > 0)
