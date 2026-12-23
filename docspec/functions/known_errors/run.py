"""Lists what the project's own error index says, so there is one copy of its rules."""

from docspec_function import table_function
import pandas as pd

from eavs.known_errors import load_errata_index


@table_function
def known_errors(tables, parameters):
    index = load_errata_index()
    rows = []
    for rule in index.__dataclass_fields__:
        for year, state, *place in sorted(getattr(index, rule)):
            code = place[0] if place else None
            rows.append((rule, year, state, code))
    return pd.DataFrame(rows, columns=["rule", "Year", "State_Abbr", "place"])
