-- Polling places in the national registry. Some feeds cover one city, not the whole county.
WITH partial_feeds AS (
  SELECT column1 AS feed, column2 AS place
  FROM (VALUES ('ma_cambridge_ed', 'Cambridge'), ('ma_boston_ed', 'Boston'),
               ('mi_detroit_ed', 'Detroit'), ('wi_milwaukee_ed', 'Milwaukee')) v
)
SELECT r.county_fips_2022,
       count(r.site_type) AS registry_polling_site_count,
       count(*) FILTER (WHERE code(r.site_type) LIKE '%drop%') AS registry_dropbox_count,
       count(*) FILTER (WHERE regexp_like(code(r.site_type), 'early|vote.?center')) AS registry_early_vote_site_count,
       avg(r.ada_accessible) AS registry_ada_accessible_share,
       count(r.feed) > 0 AND count(r.feed) = count(p.place) AS registry_is_partial_county_feed,
       CASE WHEN count(r.feed) = count(p.place) THEN string_agg(DISTINCT p.place, '; ' ORDER BY p.place) END AS registry_covered_jurisdiction_name
FROM polling_registry r
LEFT JOIN partial_feeds p ON p.feed = code(r.feed)
GROUP BY r.county_fips_2022
