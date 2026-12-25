"""Turn the zeros of 2006 the right way around.

The federal 2004-2024 file holds 2006 with "0" and "no answer" swapped in most columns: a 0 where
the office gave no answer, and nothing where it gave 0. The Election Assistance Commission's file
for 2006 alone has them right. Compared with it, not one 0 in these columns was filed.
`assets/zeros_2006.csv` lists the columns and, for each state, the counties (the last three digits
of their code) that filed a 0; `*` stands for every place in the state that has nothing there. A
column without a state had no filed zeros.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

ZEROS_2006_PATH: Path = Path(__file__).parent / "assets" / "zeros_2006.csv"


def load_zeros_2006(path: Path | None = None) -> pd.DataFrame:
    """Read the list of columns, states and counties."""
    return pd.read_csv(path or ZEROS_2006_PATH, dtype=str, keep_default_na=False)


def fix_zeros_2006(df: pd.DataFrame, zeros: pd.DataFrame) -> pd.DataFrame:
    """Empty the zeros that nobody filed in 2006, and fill in the ones that offices did file."""
    year = (df["Year"] == 2006).fillna(False).to_numpy(bool)
    if not year.any():
        return df
    df = df.copy()
    state = df["State_Abbr"].astype(str).to_numpy()
    county = df["FIPSCode"].astype(str).str[2:].to_numpy()
    for column, lines in zeros.groupby("column", sort=False):
        empty = year & df[column].isna().to_numpy(bool)
        unfiled = year & (df[column] == 0).fillna(False).to_numpy(bool)
        filed = pd.Series(False, index=df.index).to_numpy(copy=True)
        for line in lines.itertuples():
            here = year & (state == line.state)
            if line.counties != "*":
                codes = [f"{code}00000" for code in line.counties.split()]
                here &= pd.Series(county).isin(codes).to_numpy()
                if here.sum() != len(codes) or not empty[here].all():
                    raise ValueError(f"zeros_2006 has a wrong county for {column} in {line.state}")
            filed |= here & empty
        df.loc[unfiled, column] = pd.NA
        df.loc[filed, column] = 0
    return df
