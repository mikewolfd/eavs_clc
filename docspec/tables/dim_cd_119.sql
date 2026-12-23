-- Congressional districts of the 119th Congress.
SELECT cd_geoid AS cd_geoid_119, * EXCEPT (cd_geoid) FROM districts
