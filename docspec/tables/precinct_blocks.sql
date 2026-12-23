-- How each precinct divides among 2020 Census blocks, each state from its latest release.
-- The left side of a join has to fit in memory, so the short list comes first.
SELECT b.*
FROM precinct_releases r
JOIN (
  SELECT 'combined' AS release, * FROM precinct_block_weights_2024
  UNION ALL SELECT 'second', * FROM precinct_2024_block_weights
  UNION ALL SELECT 'first', * FROM precinct_block_weights_2020
) b ON r.release = b.release AND r."State_Abbr" = b."State_Abbr"
WHERE r.has_files
