-- The elections that Nevada's and California's mail ballot files name in their own ways.
SELECT column1 AS "State_Abbr", column2 AS label, column3 AS election_id, CAST(column4 AS DATE) AS election_date, CAST(left(column4, 4) AS BIGINT) AS "Year"
FROM (VALUES
  ('NV', '2024_primary', '2024_primary', '2024-06-11'),
  ('NV', '2024_general', '2024_general', '2024-11-05'),
  ('NV', '2026_primary', '2026_primary', '2026-06-09'),
  ('NV', '2026_general', '2026_general', '2026-11-03'),
  ('CA', '2024_march-primary-2024', '2024_primary', '2024-03-05'),
  ('CA', '2024_november-general-2024', '2024_general', '2024-11-05'),
  ('CA', '2025_november-04-2025-statewide-special', '2025_special', '2025-11-04'),
  ('CA', '2026_june-primary-2026', '2026_primary', '2026-06-02'),
  ('CA', '2026_november-general-2026', '2026_general', '2026-11-03')
) v
