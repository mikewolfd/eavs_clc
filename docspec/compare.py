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


def differences(old_path, new_path, keys: list[str]) -> list[str]:
    old, new = (
        pq.read_table(path).to_pandas().sort_values(keys).reset_index(drop=True)
        for path in (old_path, new_path)
    )
    if list(old.columns) != list(new.columns):
        return [f"columns differ: {sorted(set(old.columns) ^ set(new.columns))}"]
    if not old[keys].astype(str).equals(new[keys].astype(str)):
        return [f"rows differ: {len(old)} in Python, {len(new)} in DocSpec"]
    found = []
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
            where = ", ".join(str(old.loc[row, key]) for key in keys)
            found.append(
                f"{column}: {(~same).sum()} rows, first {where}: {a[row]!r} became {b[row]!r}"
            )
    return found


if __name__ == "__main__":
    problems = differences(sys.argv[1], sys.argv[2], sys.argv[3:])
    print("\n".join(problems) or "Every row and column matches.")
    sys.exit(bool(problems))
