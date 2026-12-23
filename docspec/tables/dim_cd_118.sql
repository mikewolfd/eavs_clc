-- Congressional districts of the 118th Congress.
SELECT cd_geoid AS cd_geoid_118, * EXCEPT (cd_geoid) FROM districts
