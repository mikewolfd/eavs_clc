-- County rates, added up from offices that reported both counts. A share is dropped when offices
-- with impossible counts hold 20% of the county's voters. `is_partial` marks a county where the
-- rate had to leave an office out.
WITH checked AS (
  SELECT *, (whole > 0 AND part >= 0 AND (is_ratio OR part <= whole)) IS TRUE AS usable,
         (whole >= 0 AND part > whole AND (whole = 0 OR NOT is_ratio)) IS TRUE AS impossible,
         (part IS NULL) <> (whole IS NULL) AS one_sided
  FROM county_rate_rows
), added AS (
  SELECT "Year", "State_Abbr", county_fips_2022, topic, rate, is_ratio, count(*) AS offices,
         sum(part) FILTER (WHERE usable) AS part, sum(whole) FILTER (WHERE usable) AS whole,
         bool_or(usable) AS any_usable, bool_or(impossible) AS any_impossible, bool_or(one_sided) AS any_one_sided,
         CASE WHEN sum(weight(regist_tot)) > 0 THEN sum(weight(regist_tot)) FILTER (WHERE impossible) / sum(weight(regist_tot))
              WHEN sum(weight(turnout_tot)) > 0 THEN sum(weight(turnout_tot)) FILTER (WHERE impossible) / sum(weight(turnout_tot))
              ELSE CAST(count(*) FILTER (WHERE impossible) AS DOUBLE) / count(*) END AS impossible_share
  FROM checked
  GROUP BY "Year", "State_Abbr", county_fips_2022, topic, rate, is_ratio
), kept AS (
  SELECT *, NOT is_ratio AND offices > 1 AND (impossible_share >= 0.20) IS TRUE AS hidden FROM added
)
SELECT "Year", "State_Abbr", county_fips_2022, topic, rate,
       unless(hidden, part) AS part, unless(hidden, whole) AS whole, unless(hidden, part / whole) AS value,
       offices > 1 AND (any_impossible AND (any_usable OR NOT is_ratio) OR any_one_sided AND any_usable) AS is_partial
FROM kept
