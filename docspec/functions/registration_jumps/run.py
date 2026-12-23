"""Calls the project's own check, so there is one copy of the rules."""

from docspec_function import table_function

from eavs.geo_bridge import flag_regist_tot_jumps


@table_function
def registration_jumps(tables, parameters):
    rows = tables["jurisdictions"].to_pandas()
    bridge = rows[["eavs_row_id", "canonical_geo_id", "Year"]]
    rows["jumped"] = flag_regist_tot_jumps(bridge, rows, **parameters)
    return rows[["eavs_row_id", "jumped"]]
