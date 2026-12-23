"""Calls the project's own rules for ERIC membership on each election day."""

from docspec_function import table_function

from eavs.policy_survey import derive_eric_cycle_membership

COLUMNS = ["Year", "State_Abbr", "eric_member_election_day", "eric_member_intercycle"]


@table_function
def eric_membership(tables, parameters):
    asked = tables["state_years"].to_pandas()
    if asked.empty:
        return asked.reindex(columns=COLUMNS)
    membership = derive_eric_cycle_membership(
        years=sorted(asked["Year"].unique()), states=sorted(asked["State_Abbr"].unique())
    )
    return membership[COLUMNS]
