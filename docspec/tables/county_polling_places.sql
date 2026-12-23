-- Polling places, precincts and voters by county in 2020 and 2024, without site counts that are
-- clearly typing mistakes. Voters per site uses only the offices that report both.
WITH offices AS (
  SELECT "Year", county_fips_2022, reported(regist_actv) AS active, reported(turnout_tot) AS turnout, reported(turnout_ed) AS election_day,
         reported(turnout_ev) AS early, reported(turnout_mail) AS mail, reported(turnout_allmail) AS all_mail, reported(precinct_tot) AS precincts,
         reported(pollplace_ev_tot) AS early_sites, reported(pworker_tot) AS workers,
         unless(impossible_sites(reported(pollplace_ed_tot), reported(regist_actv), reported(precinct_tot)), reported(pollplace_ed_tot)) AS sites
  FROM jurisdictions
  WHERE "Year" IN (2020, 2024) AND county_fips_2022 IS NOT NULL
), counties AS (
  SELECT "Year", county_fips_2022, sum(active) AS active, sum(turnout) AS turnout, sum(election_day) AS election_day, sum(early) AS early,
         -- Some offices count all-mail voters inside their mail voters. Then only the larger number counts.
         sum(CASE WHEN mail > 0 AND all_mail > 0 AND coalesce(election_day, 0.0) + coalesce(early, 0.0) + mail + all_mail > 1.05 * turnout AND turnout > 0
                  THEN greatest(mail, all_mail)
                  WHEN coalesce(mail, all_mail) IS NOT NULL THEN coalesce(mail, 0.0) + coalesce(all_mail, 0.0) END) AS mail,
         sum(precincts) AS precincts, sum(sites) AS all_sites, sum(early_sites) AS early_sites, sum(workers) AS workers,
         share(sum(election_day) FILTER (WHERE sites > 0), sum(sites) FILTER (WHERE election_day IS NOT NULL)) AS voters_per_site,
         share(sum(active) FILTER (WHERE sites > 0), sum(sites) FILTER (WHERE active IS NOT NULL)) AS active_per_site
  FROM offices
  GROUP BY "Year", county_fips_2022
)
SELECT * EXCEPT (all_sites, voters_per_site, active_per_site), unless(impossible_sites(all_sites, active, precincts), all_sites) AS sites,
       unless(impossible_sites(all_sites, active, precincts), voters_per_site) AS voters_per_site,
       unless(impossible_sites(all_sites, active, precincts), active_per_site) AS active_per_site,
       (coalesce(election_day, 0.0) + coalesce(early, 0.0) + coalesce(mail, 0.0) <= 1.05 * turnout) IS TRUE AS modes_add_up
FROM counties
