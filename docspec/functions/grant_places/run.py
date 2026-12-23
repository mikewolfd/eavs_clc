"""Calls the project's own grant rules, so there is one copy of them."""

from docspec_function import table_function

from eavs.grant_places import (
    build_county_name_lookup,
    build_vcu_name_lookup,
    classify_irs990_government_grantee,
    resolve_irs990_county_fips,
)


@table_function
def grant_places(tables, parameters):
    grants = tables["grants"].to_pandas()
    grants = grants.astype(object).where(grants.notna(), None)
    if grants["recipient_name"].notna().any():
        names = grants["recipient_name"], grants["recipient_irc_section"]
        government = [classify_irs990_government_grantee(*row) for row in zip(*names, strict=True)]
        grants = grants[government].copy()
        counties = build_county_name_lookup(tables["counties"].to_pandas())
        towns = build_vcu_name_lookup(tables["towns"].to_pandas())
        grants["county_fips_2022"] = [
            resolve_irs990_county_fips(
                row.recipient_name,
                row.recipient_state,
                row.recipient_zip5,
                county_lookup=counties,
                vcu_lookup=towns or None,
                existing_county_fips=row.county_fips_2022,
                existing_match_method=row.county_match_method,
            )[0]
            for row in grants.itertuples()
        ]
    else:
        grants = grants[grants["is_government_grantee"].astype(bool)]
    keep = ["Year", "county_fips_2022", "recipient_name", "recipient_irc_section"]
    return grants[[*keep, "recipient_state", "total_grant_usd"]]
