-- How each precinct divides among 2020 Census blocks, each state from its latest release.
SELECT b.*
FROM (
  SELECT 'combined' AS release, * FROM precinct_block_weights_2024
  UNION ALL SELECT 'second', * FROM precinct_2024_block_weights
  UNION ALL SELECT 'first', * FROM precinct_block_weights_2020
) b
JOIN precinct_releases r ON r.release = b.release AND r."State_Abbr" = b."State_Abbr" AND r.has_files
