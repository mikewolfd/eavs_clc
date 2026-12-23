-- Polling places and drop boxes counted from published lists: Florida and Maryland by year.
WITH florida AS (
  SELECT *, concat_ws(' ', election_type, election_label, election_code, election_id, election_name) AS label
  FROM fl_ev_dropbox_pdf
), kinds AS (
  SELECT *, regexp_like(label, '(^|[\s_-])gen(eral)?($|[\s_-])|\d{2,4}ge?\b|\bnov(ember)?\b', 'i') AS is_general,
         regexp_like(label, '(^|[\s_-])prim(ary)?($|[\s_-])|\d{2,4}pe?\b|\brunoff\b|\bppp\b|\bspecial\b', 'i') AS is_other
  FROM florida
), ranked AS (
  -- General elections, or everything that isn't clearly another kind when none is labeled.
  SELECT *, CASE WHEN is_general AND NOT is_other THEN 1 WHEN NOT is_other THEN 2 ELSE 3 END AS choice FROM kinds
), best AS (
  SELECT *, min(choice) OVER (PARTITION BY "Year") AS best FROM ranked
), sites AS (
  SELECT "Year", county_fips_2022, CAST(has_drop_box AS INT) AS dropbox, 1 AS early_voting
  FROM best WHERE choice = best
  UNION ALL
  SELECT "Year", county_fips_2022, 1, 0 FROM md_dropbox_pdf
)
SELECT "Year", county_fips_2022, sum(dropbox) AS pdf_dropbox_site_count, sum(early_voting) AS pdf_ev_site_count
FROM sites
GROUP BY "Year", county_fips_2022
