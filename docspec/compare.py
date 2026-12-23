"""Compare a table DocSpec built with the Python version, row by row and column by column.

    python docspec/compare.py PYTHON.parquet DOCSPEC.parquet KEY [KEY ...]

Text, counts and yes/no values must match exactly. Decimal numbers may differ only by rounding.
Exits unsuccessfully when anything else differs.
"""

import sys

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROUNDING = 1e-12


def read_both(old_path, new_path, keys: list[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    old, new = (
        pq.read_table(path).to_pandas().sort_values(keys).reset_index(drop=True)
        for path in (old_path, new_path)
    )
    return old, new


def label(frame: pd.DataFrame, keys: list[str]) -> pd.Series:
    """Each row's key as text, with a number for repeated keys."""
    rows = zip(*(frame[key].astype(str) for key in keys), strict=True)
    text = pd.Series([", ".join(row) for row in rows], index=frame.index, dtype=str)
    return text + text.groupby(text).cumcount().map(lambda n: f" (copy {n + 1})" if n else "")


def differences(old_path, new_path, keys: list[str]) -> list[str]:
    """Rows on one side only, then each column that differs in the rows both sides have."""
    old, new = read_both(old_path, new_path, keys)
    if list(old.columns) != list(new.columns):
        return [f"columns differ: {sorted(set(old.columns) ^ set(new.columns))}"]
    old.index, new.index = label(old, keys), label(new, keys)
    found = []
    for side, rows in (
        ("Python", old.index.difference(new.index)),
        ("DocSpec", new.index.difference(old.index)),
    ):
        if len(rows):
            found.append(f"rows only in {side}: {len(rows)}, such as {'; '.join(rows[:3])}")
    shared = old.index.intersection(new.index)
    old, new = old.loc[shared], new.loc[shared]
    for column in old.columns:
        a, b = old[column], new[column]
        both = a.notna() & b.notna()
        same = a.isna() & b.isna()
        if pd.api.types.is_float_dtype(a) and pd.api.types.is_float_dtype(b):
            same |= both & np.isclose(
                a.astype(float), b.astype(float), rtol=ROUNDING, atol=ROUNDING
            )
        else:
            same |= both & (a == b)
        if not same.all():
            row = (~same).idxmax()
            filled, emptied = (a.isna() & b.notna()).sum(), (a.notna() & b.isna()).sum()
            found.append(
                f"{column}: {(~same).sum()} rows ({filled} only in DocSpec, {emptied} only in "
                f"Python), first {row}: {a[row]!r} became {b[row]!r}"
            )
    return found


def empty_columns(old_path, new_path, keys: list[str]) -> list[str]:
    """Columns with no value on either side. They match, but that proves nothing."""
    old, new = read_both(old_path, new_path, keys)
    return [c for c in old.columns if c in new and old[c].isna().all() and new[c].isna().all()]


if __name__ == "__main__":
    problems = differences(sys.argv[1], sys.argv[2], sys.argv[3:])
    empty = empty_columns(sys.argv[1], sys.argv[2], sys.argv[3:])
    print("\n".join(problems) or "Every row and column matches.")
    if empty:
        print(f"Not tested, because both sides are empty: {', '.join(empty)}")
    sys.exit(bool(problems))
