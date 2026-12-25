"""In 2006 the federal file has "0" and "no answer" the wrong way around."""

import pandas as pd
import pytest

from eavs.zeros_2006 import fix_zeros_2006, load_zeros_2006


def survey() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Year": [2006, 2006, 2006, 2006, 2008],
            "State_Abbr": ["VA", "VA", "VA", "TX", "VA"],
            "FIPSCode": ["5100100000", "5100300000", "5100500000", "4800100000", "5100100000"],
            "turnout_ev": [0, pd.NA, pd.NA, pd.NA, 0],
        }
    ).convert_dtypes(dtype_backend="pyarrow")


def zeros(*lines: tuple[str, str, str]) -> pd.DataFrame:
    return pd.DataFrame(lines, columns=["column", "state", "counties"])


def values(df: pd.DataFrame) -> list:
    return [None if pd.isna(v) else v for v in df["turnout_ev"]]


@pytest.mark.parametrize(
    ("lines", "expected"),
    [
        ([("turnout_ev", "VA", "*")], [None, 0, 0, None, 0]),
        ([("turnout_ev", "VA", "005")], [None, None, 0, None, 0]),
        ([("turnout_ev", "", "")], [None, None, None, None, 0]),
    ],
)
def test_unfiled_zeros_go_and_filed_zeros_come_back(lines, expected):
    out = fix_zeros_2006(survey(), zeros(*lines))
    assert values(out) == expected
    assert out.dtypes.equals(survey().dtypes)


@pytest.mark.parametrize("county", ["001", "999"])
def test_a_county_that_is_unknown_or_has_a_number_stops_the_build(county):
    with pytest.raises(ValueError, match="wrong county"):
        fix_zeros_2006(survey(), zeros(("turnout_ev", "VA", county)))


def test_the_real_list_names_each_column_and_state_once():
    listed = load_zeros_2006()
    assert not listed.duplicated(["column", "state"]).any()
