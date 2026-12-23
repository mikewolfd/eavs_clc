-- Polling places and drop boxes counted from published lists: Florida and Maryland by year.
WITH florida AS (
  SELECT *, election_kind(election) AS kind, min(election_kind(election)) OVER (PARTITION BY "Year") AS best
  FROM fl_ev_dropbox_pdf
), sites AS (
  SELECT "Year", county_fips_2022, CAST(has_drop_box AS INT) AS dropbox, 1 AS early_voting
  FROM florida WHERE kind = best
  UNION ALL
  SELECT "Year", county_fips_2022, 1, 0 FROM md_dropbox_pdf
)
SELECT "Year", county_fips_2022, sum(dropbox) AS pdf_dropbox_site_count, sum(early_voting) AS pdf_ev_site_count
FROM sites
GROUP BY "Year", county_fips_2022
