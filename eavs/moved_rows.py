"""Put survey numbers that the federal file holds on the wrong place's row back on their own row.

The federal 2004-2024 file was made by joining tables on their row order. In some states and years
one table sorted the places another way ("WEST HAVEN" before or after "WESTBROOK", "ST. ALBANS" as
"ST." or "SAINT"), so a run of places holds each other's numbers. In 2012 the voting machines were a
list by name next to places listed by code, in at least 23 states. The numbers are right and their
rows are wrong. `assets/moved_rows.csv` lists each place, the row that holds its numbers, and the
columns that slipped; one with a `!` in front stayed on its own row. An empty `numbers_are_on` means
that the file lost the place's number: a column that slid down a list drops the numbers at its end.
An empty `eavs_row_id` means that the number on that row can't be given to a place: it is dropped.

The federal file added up some totals after its parts had slipped, so these are a mix of two places.
`assets/added_up_again.csv` names such a total in a state and year, and its parts. One with a `-` in
front is taken away: Michigan got its Election Day voters by taking the others from all voters.
"""

from __future__ import annotations

import fnmatch
from pathlib import Path

import numpy as np
import pandas as pd

MOVED_ROWS_PATH: Path = Path(__file__).parent / "assets" / "moved_rows.csv"
SUMS_PATH: Path = Path(__file__).parent / "assets" / "added_up_again.csv"


def load_moved_rows(path: Path | None = None) -> pd.DataFrame:
    """Read the list. A place that the file has no numbers for is on the row of one without any."""
    return pd.read_csv(path or MOVED_ROWS_PATH, dtype=str, keep_default_na=False)


def load_sums(path: Path | None = None) -> pd.DataFrame:
    """Read the totals that the federal file added up from numbers of two places."""
    return pd.read_csv(path or SUMS_PATH, dtype=str, keep_default_na=False)


def move_rows(
    df: pd.DataFrame, moved: pd.DataFrame, sums: pd.DataFrame | None = None
) -> tuple[pd.DataFrame, dict[str, np.ndarray]]:
    """Give every listed place its own numbers, all at once, so that a chain of rows can swap.

    Lines about a state and year that `df` lacks are left out, so a part of the survey can be
    cleaned alone. Any other line that names an unknown row or column stops the build, and so does
    one that would use a number twice or lose one. A place whose number the file lost becomes empty,
    and the row that then holds nobody's number may only have a 0, nothing, or a repeat of a used
    number, unless a line without a place says to drop it. Then add up the totals in `sums` again.
    The second result gives, for each column that moved, the row that each row's number was on: -1
    if the file lost it.
    """
    position = pd.Series(np.arange(len(df)), index=df["eavs_row_id"])
    state_year = slice(0, len("2004|AL"))
    either_row = moved["eavs_row_id"].where(moved["eavs_row_id"] != "", moved["numbers_are_on"])
    moved = moved[either_row.str[state_year].isin(df["eavs_row_id"].str[state_year])]
    nobody = moved["eavs_row_id"] == ""
    place_known = moved["eavs_row_id"].isin(position.index) | nobody
    source_known = moved["numbers_are_on"].isin(position.index)
    lost = moved["numbers_are_on"] == ""
    if (unknown := ~place_known | ~(source_known | lost)).any():
        line = moved[unknown].iloc[0]
        raise ValueError(f"moved_rows names a row that the survey lacks: {line.to_dict()}")

    row_of: dict[str, dict[int, int | None]] = {}
    dropped: dict[str, set[int]] = {}
    for line in moved.itertuples():
        place = position[line.eavs_row_id] if line.eavs_row_id else None
        source = position[line.numbers_are_on] if line.numbers_are_on else None
        patterns = line.columns.split(";")
        stay = [pattern[1:] for pattern in patterns if pattern.startswith("!")]
        for pattern in patterns:
            wanted = pattern.removeprefix("!")
            columns = [c for c in df.columns if fnmatch.fnmatchcase(c, wanted)]
            if not columns:
                raise ValueError(f"moved_rows names columns that the survey lacks: {pattern}")
            for column in columns:
                if any(fnmatch.fnmatchcase(column, name) for name in stay):
                    continue
                if place is None:
                    dropped.setdefault(column, set()).add(source)
                    continue
                if place in row_of.setdefault(column, {}):
                    raise ValueError(f"moved_rows lists {line.eavs_row_id} twice for {column}")
                row_of[column][place] = source

    out = df.copy()
    order_of = {}
    for column, rows in row_of.items():
        used = [source for source in rows.values() if source is not None]
        numbers = {0, *df[column].iloc[used].dropna()}
        wrong = {row for row in used if row not in rows or used.count(row) > 1} | {
            row
            for row in set(rows) - set(used) - dropped.get(column, set())
            if pd.notna(value := df[column].iloc[row]) and value not in numbers
        }
        if wrong:
            odd = df["eavs_row_id"].iloc[min(wrong)]
            raise ValueError(f"moved_rows would use {column} of a row twice or lose it, see {odd}")
        order = np.arange(len(df))
        order[list(rows)] = [-1 if source is None else source for source in rows.values()]
        out[column] = df[column].array.take(order, allow_fill=True)
        order_of[column] = order
    for line in () if sums is None else sums.itertuples():
        out[line.total] = add_up_again(df, out, line, order_of)
    return out, order_of


def add_up_again(
    before: pd.DataFrame, after: pd.DataFrame, line, order_of: dict[str, np.ndarray]
) -> pd.Series:
    """Correct a total that was the sum of its parts on its old row, and isn't on its new one."""
    parts = {}
    for pattern in line.parts.split(";"):
        wanted = pattern.removeprefix("-")
        for column in fnmatch.filter(before.columns, wanted):
            if column != line.total:
                parts[column] = -1 if pattern.startswith("-") else 1

    def number(df: pd.DataFrame, column: str) -> np.ndarray:
        found = pd.to_numeric(df[column], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        return np.where(found < 0, np.nan, found)  # A negative number is a code for no answer.

    def added(df: pd.DataFrame) -> np.ndarray:
        return sum(sign * np.nan_to_num(number(df, part)) for part, sign in parts.items())

    own_row = np.arange(len(before))
    held = number(before, line.total) == added(before)
    held = held[order_of.get(line.total, own_row)]
    here = (before["Year"] == int(line.year)) & (before["State_Abbr"] == line.state)
    mixed = here.to_numpy(bool, na_value=False) & held & (number(after, line.total) != added(after))
    if here.any() and not mixed.any():
        raise ValueError(f"{line.total} is right in {line.state} {line.year}, or was no sum")
    if any((order_of.get(part, own_row)[mixed] < 0).any() for part in parts):
        raise ValueError(f"{line.total} has a lost part in {line.state} {line.year}")
    return after[line.total].mask(mixed, pd.Series(added(after), index=after.index))
