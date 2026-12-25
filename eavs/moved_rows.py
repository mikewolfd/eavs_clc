"""Put survey numbers that the federal file holds on the wrong place's row back on their own row.

The federal 2004-2024 file was made by joining tables on their row order. In some states and years
one table sorted the places another way ("WEST HAVEN" before or after "WESTBROOK", "ST. ALBANS" as
"ST." or "SAINT"), so a run of places holds each other's numbers. The numbers are right and their
rows are wrong. `assets/moved_rows.csv` lists each place, the row that holds its numbers, and the
columns that slipped; one with a `!` in front stayed on its own row. An empty `numbers_are_on` means
that the file lost the place's number: a column that slid down a list drops the numbers at its end.
An empty `eavs_row_id` means that the number on that row can't be given to a place, so it is dropped.
"""

from __future__ import annotations

from fnmatch import fnmatchcase
from pathlib import Path

import numpy as np
import pandas as pd

MOVED_ROWS_PATH: Path = Path(__file__).parent / "assets" / "moved_rows.csv"


def load_moved_rows(path: Path | None = None) -> pd.DataFrame:
    """Read the list. A place that the file has no numbers for is on the row of one without any."""
    return pd.read_csv(path or MOVED_ROWS_PATH, dtype=str, keep_default_na=False)


def move_rows(df: pd.DataFrame, moved: pd.DataFrame) -> pd.DataFrame:
    """Give every listed place its own numbers, all at once, so that a chain of rows can swap.

    Lines about a state and year that `df` lacks are left out, so a part of the survey can be
    cleaned alone. Any other line that names an unknown row or column stops the build, and so does
    one that would use a number twice or lose one. A place whose number the file lost becomes empty,
    and the row that then holds nobody's number may only have a 0, nothing, or a repeat of a used
    number, unless a line without a place says to drop it.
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
            columns = [c for c in df.columns if fnmatchcase(c, wanted)]
            if not columns:
                raise ValueError(f"moved_rows names columns that the survey lacks: {pattern}")
            for column in columns:
                if any(fnmatchcase(column, name) for name in stay):
                    continue
                if place is None:
                    dropped.setdefault(column, set()).add(source)
                    continue
                if place in row_of.setdefault(column, {}):
                    raise ValueError(f"moved_rows lists {line.eavs_row_id} twice for {column}")
                row_of[column][place] = source

    out = df.copy()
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
    return out
