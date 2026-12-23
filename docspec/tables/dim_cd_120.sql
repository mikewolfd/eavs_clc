-- Congressional districts of the 120th Congress.
SELECT cd_geoid AS cd_geoid_120, * EXCEPT (cd_geoid) FROM districts
