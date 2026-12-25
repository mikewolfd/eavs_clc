"""List every number in the cleaned survey that isn't what the federal file has, and say why.

The list is made by comparing the file before and after, so a change can't be left out of it. Codes
for no answer, such as -88, count as empty on both sides. Comments aren't in it: they move with the
numbers that they are about.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

ZERO_GONE = (
    "In 2006 the federal 2004-2024 file has a 0 where an office gave no answer. "
    "The federal file for 2006 alone has no 0 in any of these places."
)
ZERO_FILED = (
    "In 2006 the federal 2004-2024 file has nothing where an office gave 0. "
    "The federal file for 2006 alone has the 0."
)
COLUMNS = {
    "eavs_row_id": "string",
    "Year": "int64",
    "State_Abbr": "string",
    "question": "string",
    "filed_number": "float64",
    "number": "float64",
    "reason": "string",
    "filed_on": "string",
    "evidence": "string",
}


def numbers(column: pd.Series) -> np.ndarray:
    """A column's numbers. Text and negative codes are empty."""
    found = pd.to_numeric(column, errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    return np.where(found < 0, np.nan, found)


def written(number: float) -> str:
    return "no number" if np.isnan(number) else f"{number:,.10g}"


def changed_values(
    filed: pd.DataFrame, shown: pd.DataFrame, source_rows: dict[str, np.ndarray]
) -> pd.DataFrame:
    """Compare the two, whose rows are in the same order. `source_rows` comes from `move_rows`."""
    row_ids = filed["eavs_row_id"].astype(str).to_numpy()
    names = filed["Jurisdiction_Name"].astype(str).str.title().to_numpy()
    years = filed["Year"].to_numpy(dtype=int)
    states = filed["State_Abbr"].astype(str).to_numpy()
    places = states + filed["FIPSCode"].astype(str).to_numpy()
    surveys = pd.Series(np.arange(len(filed))).groupby(places).indices
    if not (shown["eavs_row_id"].astype(str).to_numpy() == row_ids).all():
        raise ValueError("The rows of the two files are in different orders")

    def other_years(row: int, now: np.ndarray) -> str:
        near = [r for r in surveys[places[row]] if years[r] != years[row] and not np.isnan(now[r])]
        near = sorted(sorted(near, key=lambda r: abs(years[r] - years[row]))[:3])
        given = [f"{written(now[r])} in {years[r]}" for r in sorted(near, key=lambda r: years[r])]
        return f" This office's nearest other surveys have {', '.join(given)}." if given else ""

    lines = []
    for question in filed.columns.intersection(shown.columns):
        if not pd.api.types.is_numeric_dtype(shown[question]) or question == "Year":
            continue
        was, now = numbers(filed[question]), numbers(shown[question])
        same = (was == now) | (np.isnan(was) & np.isnan(now))
        for row in np.flatnonzero(~same):
            source = source_rows[question][row] if question in source_rows else row
            on = None
            if source == -1:
                reason = "other_row"
                why = (
                    "The number on this office's row is another office's, "
                    "and the federal file lost this one's."
                )
                why += other_years(row, now)
            elif source != row and (was[source] == now[row] or np.isnan(now[row])):
                reason, on = "other_row", row_ids[source]
                why = f"The federal file has this office's number on the row of {names[source]}."
                why += other_years(row, now)
            elif years[row] == 2006 and (was[row] == 0 or now[row] == 0):
                reason, why = "zero_2006", ZERO_FILED if now[row] == 0 else ZERO_GONE
            else:
                reason = "added_up_again"
                why = (
                    "The federal number was worked out from this row's other answers when one of "
                    "them was another office's. This is the same sum with this office's own ones."
                )
                why += other_years(row, now)
            place = (row_ids[row], years[row], states[row])
            lines.append((*place, question, was[row], now[row], reason, on, why))
    return pd.DataFrame(lines, columns=list(COLUMNS)).astype(COLUMNS)
