"""Every number that differs from the federal file is listed with its reason."""

import pandas as pd

from eavs.changed_values import changed_values
from eavs.moved_rows import move_rows


def test_each_change_is_listed_with_where_the_number_was_and_why():
    filed = pd.DataFrame(
        [
            ("2008|ME|1|EAST|1", 2008, 110, 10, 100),
            ("2010|ME|1|EAST|1", 2010, 130, 30, 100),
            ("2010|ME|2|WEST|1", 2010, 210, 10, 200),
            ("2010|ME|3|YORK|1", 2010, -88, 9, 5),
            ("2006|ME|2|WEST|1", 2006, 230, 30, 0),
            ("2006|ME|3|YORK|1", 2006, 7, 7, None),
        ],
        columns=["eavs_row_id", "Year", "regist_tot", "inctv", "actv"],
    )
    filed["State_Abbr"], filed["FIPSCode"] = "ME", filed["eavs_row_id"].str.split("|").str[2]
    filed["Jurisdiction_Name"] = filed["eavs_row_id"].str.split("|").str[3]
    east, west, york = filed["eavs_row_id"][1:4]
    moved = pd.DataFrame(
        [(east, west, "inctv"), (west, east, "inctv"), (york, "", "inctv"), ("", york, "inctv")],
        columns=["eavs_row_id", "numbers_are_on", "columns"],
    )
    sums = pd.DataFrame(
        [("2010", "ME", "regist_tot", "actv;inctv")], columns=["year", "state", "total", "parts"]
    )
    shown, source_rows = move_rows(filed, moved, sums)
    shown["regist_tot"] = shown["regist_tot"].mask(shown["regist_tot"] < 0)
    shown.loc[4, "actv"], shown.loc[5, "actv"] = None, 0
    changed = changed_values(filed, shown, source_rows).set_index(["eavs_row_id", "question"])
    found = {
        (*key, line.reason): (line.filed_number, line.number, line.filed_on)
        for key, line in changed.astype(object).where(changed.notna(), None).iterrows()
    }
    assert found == {
        (east, "regist_tot", "added_up_again"): (130, 110, None),
        (west, "regist_tot", "added_up_again"): (210, 230, None),
        (east, "inctv", "other_row"): (30, 10, west),
        (west, "inctv", "other_row"): (10, 30, east),
        (york, "inctv", "other_row"): (9, None, None),
        ("2006|ME|2|WEST|1", "actv", "zero_2006"): (0, None, None),
        ("2006|ME|3|YORK|1", "actv", "zero_2006"): (None, 0, None),
    }
    why = changed.loc[(east, "inctv"), "evidence"]
    assert "on the row of West" in why and "10 in 2008" in why
