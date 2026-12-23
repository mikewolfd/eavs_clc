-- For each election office, whether its survey answer about paperless voting machines agrees with
-- Verified Voting's records. Only machines that stand alone count. Scanners that also have a
-- paperless touch screen, as in Oklahoma, are marked apart.
WITH equipment AS (
  SELECT fips_10_digit, max(verifier_jurisdiction) AS verifier_jurisdiction, max(verifier_dre_models) AS verifier_dre_models,
         bool_or(verifier_has_paperless_dre) AS verifier_has_paperless_dre,
         bool_or(verifier_has_standalone_paperless_dre) AS verifier_has_standalone_paperless_dre,
         bool_or(verifier_has_hybrid_paperless_dre) AS verifier_has_hybrid_paperless_dre
  FROM verified_voting_equipment
  WHERE "Year" = 2024 AND fips_10_digit IS NOT NULL
  GROUP BY fips_10_digit
), offices AS (
  SELECT eavs_row_id, "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name", drenovvpat_use, county_fips,
         regexp_match(upper(trim("Jurisdiction_Name")), '(?:\bWARD\s+|\s+)0*([1-9][0-9]?)$')[1] AS ward
  FROM timeseries
  WHERE "Year" = 2024
), codes AS (
  -- Every code that could stand for the office, best first. New Hampshire adds the ward number to
  -- the city's code. Wisconsin uses its own five-digit codes.
  SELECT eavs_row_id, "FIPSCode" AS code, 'exact_10_digit' AS method, 1 AS choice FROM offices
  UNION ALL SELECT eavs_row_id, '1100000000', 'exact_10_digit', 1 FROM offices WHERE "FIPSCode" = '1100100000'
  UNION ALL SELECT eavs_row_id, '2501900000', 'ma_consolidated_county_alias', 2 FROM offices WHERE "FIPSCode" = '2501943790'
  UNION ALL SELECT eavs_row_id, lpad(CAST(CAST("FIPSCode" AS BIGINT) - CAST(ward AS BIGINT) AS VARCHAR), 10, '0'), 'nh_ward_to_city_fallback', 3
  FROM offices WHERE "State_Abbr" = 'NH' AND ward IS NOT NULL
  UNION ALL SELECT eavs_row_id, left("FIPSCode", 9) || '0', 'nh_ward_to_city_fallback', 4
  FROM offices WHERE "State_Abbr" = 'NH'
  UNION ALL
  SELECT o.eavs_row_id, e.code, 'wi_mcd_5_digit', 5
  FROM offices o
  JOIN (
    SELECT right(fips_10_digit, 5) AS town, max(fips_10_digit) AS code
    FROM equipment WHERE left(fips_10_digit, 2) = '55' GROUP BY right(fips_10_digit, 5) HAVING count(*) = 1
  ) e ON e.town = o."FIPSCode"
  WHERE o."State_Abbr" = 'WI'
  UNION ALL
  SELECT o.eavs_row_id, e.code, 'wi_county_muni_name_fallback', 6
  FROM offices o
  JOIN (
    SELECT left(fips_10_digit, 5) AS county, town_key(verifier_jurisdiction) AS town, max(fips_10_digit) AS code
    FROM equipment WHERE left(fips_10_digit, 2) = '55' GROUP BY left(fips_10_digit, 5), town_key(verifier_jurisdiction) HAVING count(*) = 1
  ) e ON e.county = o.county_fips AND e.town = town_key(o."Jurisdiction_Name")
  WHERE o."State_Abbr" = 'WI'
), matched AS (
  SELECT c.eavs_row_id, c.method, e.*, row_number() OVER (PARTITION BY c.eavs_row_id ORDER BY c.choice) AS place
  FROM codes c
  JOIN equipment e ON e.fips_10_digit = c.code
)
SELECT o.eavs_row_id, o."Year", o."State_Abbr", o."FIPSCode", o."Jurisdiction_Name", m.fips_10_digit, m.verifier_jurisdiction,
       coalesce(m.method, 'unmatched') AS verifier_join_method, o.drenovvpat_use,
       m.verifier_has_paperless_dre, m.verifier_has_standalone_paperless_dre, m.verifier_has_hybrid_paperless_dre, m.verifier_dre_models,
       m.verifier_has_paperless_dre AND NOT m.verifier_has_standalone_paperless_dre AS hybrid_only_paperless_dre,
       CASE WHEN m.fips_10_digit IS NULL THEN 'verifier_unmatched'
            WHEN o.drenovvpat_use IS NULL OR o.drenovvpat_use NOT IN (0, 1) THEN 'eavs_missing'
            WHEN m.verifier_has_standalone_paperless_dre THEN CASE WHEN o.drenovvpat_use = 1 THEN 'agree_paperless_dre' ELSE 'verifier_only_paperless_dre' END
            WHEN o.drenovvpat_use = 1 THEN 'eavs_only_paperless_dre' ELSE 'agree_no_paperless_dre' END AS dre_agreement_status
FROM offices o
LEFT JOIN matched m ON m.eavs_row_id = o.eavs_row_id AND m.place = 1
