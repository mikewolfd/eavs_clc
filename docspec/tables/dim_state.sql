-- States and territories, and who runs elections and reports the survey in each.
WITH states AS (
  SELECT column1 AS state_fips, column2 AS "State_Abbr", column3 AS state_full,
         column2 IN ('AS', 'GU', 'MP', 'PR', 'VI') AS is_territory
  FROM (VALUES
    ('01', 'AL', 'Alabama'), ('02', 'AK', 'Alaska'), ('04', 'AZ', 'Arizona'),
    ('05', 'AR', 'Arkansas'), ('06', 'CA', 'California'), ('08', 'CO', 'Colorado'),
    ('09', 'CT', 'Connecticut'), ('10', 'DE', 'Delaware'), ('11', 'DC', 'District of Columbia'),
    ('12', 'FL', 'Florida'), ('13', 'GA', 'Georgia'), ('15', 'HI', 'Hawaii'), ('16', 'ID', 'Idaho'),
    ('17', 'IL', 'Illinois'), ('18', 'IN', 'Indiana'), ('19', 'IA', 'Iowa'), ('20', 'KS', 'Kansas'),
    ('21', 'KY', 'Kentucky'), ('22', 'LA', 'Louisiana'), ('23', 'ME', 'Maine'),
    ('24', 'MD', 'Maryland'), ('25', 'MA', 'Massachusetts'), ('26', 'MI', 'Michigan'),
    ('27', 'MN', 'Minnesota'), ('28', 'MS', 'Mississippi'), ('29', 'MO', 'Missouri'),
    ('30', 'MT', 'Montana'), ('31', 'NE', 'Nebraska'), ('32', 'NV', 'Nevada'),
    ('33', 'NH', 'New Hampshire'), ('34', 'NJ', 'New Jersey'), ('35', 'NM', 'New Mexico'),
    ('36', 'NY', 'New York'), ('37', 'NC', 'North Carolina'), ('38', 'ND', 'North Dakota'),
    ('39', 'OH', 'Ohio'), ('40', 'OK', 'Oklahoma'), ('41', 'OR', 'Oregon'),
    ('42', 'PA', 'Pennsylvania'), ('44', 'RI', 'Rhode Island'), ('45', 'SC', 'South Carolina'),
    ('46', 'SD', 'South Dakota'), ('47', 'TN', 'Tennessee'), ('48', 'TX', 'Texas'),
    ('49', 'UT', 'Utah'), ('50', 'VT', 'Vermont'), ('51', 'VA', 'Virginia'),
    ('53', 'WA', 'Washington'), ('54', 'WV', 'West Virginia'), ('55', 'WI', 'Wisconsin'),
    ('56', 'WY', 'Wyoming'), ('60', 'AS', 'American Samoa'), ('66', 'GU', 'Guam'),
    ('69', 'MP', 'Northern Mariana Islands'), ('72', 'PR', 'Puerto Rico'),
    ('78', 'VI', 'U.S. Virgin Islands')
  ) v
), reported AS (
  SELECT *, CASE WHEN "State_Abbr" IN ('CT', 'MA', 'ME', 'NH', 'RI', 'VT', 'WI') THEN 'municipality'
                 WHEN "State_Abbr" IN ('IL', 'MO') THEN 'county_and_board'
                 WHEN "State_Abbr" = 'AK' THEN 'statewide'
                 WHEN is_territory THEN 'territory_statewide'
                 ELSE 'county' END AS eavs_reporting_grain
  FROM states
)
SELECT "State_Abbr", state_fips, state_full,
       'ocd-division/country:us/' || CASE WHEN "State_Abbr" = 'DC' THEN 'district' WHEN is_territory THEN 'territory' ELSE 'state' END
         || ':' || lower("State_Abbr") AS ocd_id,
       is_territory, eavs_reporting_grain,
       CASE WHEN "State_Abbr" = 'MI' THEN 'municipality_and_county'
            WHEN eavs_reporting_grain = 'county_and_board' THEN 'mixed'
            ELSE eavs_reporting_grain END AS admin_authority_grain,
       eavs_reporting_grain IN ('county', 'county_and_board') AS has_county_election_admin
FROM reported
