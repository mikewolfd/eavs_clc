-- The share of registered voters, or of ballots, by race, in states that ask voters their race.
-- Only the latest count of each year is used, and rows that add up other rows are left out.
WITH alabama_ballots AS (
  SELECT *, coalesce(race_black, 0.0) + coalesce(race_hispanic, 0.0) + coalesce(race_white, 0.0) + coalesce(race_asian, 0.0)
              + coalesce(race_american_indian, 0.0) + coalesce(race_federal_only, 0.0) + coalesce(race_korean, 0.0)
              + coalesce(race_other, 0.0) + coalesce(race_not_identified, 0.0) AS counted,
         coalesce(total_ballots_cast, registered_voters) AS listed
  FROM (
    SELECT *, election_kind(election) AS kind, min(election_kind(election)) OVER (PARTITION BY "Year") AS best FROM al_race_turnout
  ) a
  WHERE kind = best AND code(report_type) = 'participation_by_race'
    AND coalesce(race_black, race_hispanic, race_white, race_asian, race_american_indian, race_federal_only,
                 race_korean, race_other, race_not_identified) IS NOT NULL
), counts AS (
  SELECT 'al_vr_race' AS source, "Year", county_fips_2022, race_group, voters,
         concat_ws('|', sort_key(report_month), sort_key(sheet_name)) AS snapshot
  FROM (
    SELECT *, code(registration_status) AS status, bool_or(code(registration_status) = 'total') OVER (PARTITION BY "Year", report_month) AS has_total
    FROM al_voters_by_race
  ) a
  WHERE CASE WHEN has_total THEN status = 'total' ELSE status IN ('active', 'inactive') END
  UNION ALL
  SELECT 'fl_bookclosing', "Year", county_fips_2022, race_group, voters, sort_key(election_label)
  FROM (SELECT *, election_kind(election) AS kind, min(election_kind(election)) OVER (PARTITION BY "Year") AS best FROM fl_voters_by_race) f
  WHERE kind = best
  UNION ALL SELECT 'la_vr_race', "Year", county_fips_2022, race_group, voters, sort_key(snapshot_date) FROM la_voters_by_race
  UNION ALL SELECT 'sc_vr_race', "Year", county_fips_2022, race_group, voters, sort_key(snapshot_date) FROM sc_voters_by_race
), latest AS (
  SELECT *, regexp_replace(code(race_group), '\s+', ' ', 'g') AS race,
         coalesce(snapshot, '') = max(coalesce(snapshot, '')) OVER (PARTITION BY source, "Year", county_fips_2022) AS is_latest
  FROM counts
), totals AS (
  SELECT source, "Year", county_fips_2022, sum(voters) AS voters,
         sum(CASE WHEN regexp_like(race, 'black|african') THEN voters ELSE 0.0 END) AS black,
         sum(CASE WHEN regexp_like(race, 'hisp|latin') THEN voters ELSE 0.0 END) AS hispanic,
         sum(CASE WHEN regexp_like(race, 'white|cauc') THEN voters ELSE 0.0 END) AS white,
         sum(CASE WHEN race LIKE '%asian%' THEN voters ELSE 0.0 END) AS asian
  FROM latest
  WHERE is_latest AND voters >= 0
    AND NOT (coalesce(race, '') IN ('county total', 'statewide total', 'subtotal')
             OR regexp_like(coalesce(race, ''), '^(grand\s+)?total\b|^all\b'))
  GROUP BY source, "Year", county_fips_2022
  UNION ALL
  SELECT 'nc_voter_roll', "Year", county_fips_2022, sum(coalesce(voter_count, 0.0)),
         sum(CASE WHEN upper(race_code) = 'B' THEN coalesce(voter_count, 0.0) ELSE 0.0 END),
         sum(CASE WHEN upper(ethnic_code) = 'HL' THEN coalesce(voter_count, 0.0) ELSE 0.0 END),
         sum(CASE WHEN upper(race_code) = 'W' THEN coalesce(voter_count, 0.0) ELSE 0.0 END),
         sum(CASE WHEN upper(race_code) = 'A' THEN coalesce(voter_count, 0.0) ELSE 0.0 END)
  FROM nc_voters_by_race
  WHERE upper(status) IN ('A', 'I')
  GROUP BY "Year", county_fips_2022
  UNION ALL
  SELECT 'al_race_pdf', "Year", county_fips_2022, CASE WHEN listed >= counted THEN listed ELSE counted END,
         race_black, race_hispanic, race_white, race_asian
  FROM alabama_ballots
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY "Year", county_fips_2022 ORDER BY source) AS choice
  FROM totals
  WHERE voters > 0 OR source = 'al_race_pdf'
)
SELECT "Year", county_fips_2022, source AS svra_source, share(black, voters) AS svra_black_share,
       share(hispanic, voters) AS svra_hispanic_share, share(white, voters) AS svra_white_share,
       share(asian, voters) AS svra_asian_share
FROM ranked
WHERE choice = 1
