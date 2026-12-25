"""Numbers that the federal file holds on the wrong place's row go back to their own row."""

import pandas as pd
import pytest

from eavs.moved_rows import load_moved_rows, move_rows

A, B, C, D = (f"2012|ME|230000000{n}|TOWN {n}|1" for n in range(1, 5))
OTHER_YEAR = "2014|ME|2300000001|TOWN 1|1"


def survey() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "eavs_row_id": [A, B, C, D, OTHER_YEAR],
            "Year": [2012, 2012, 2012, 2012, 2014],
            "regist_tot": [10, 20, 30, pd.NA, 50],
            "regist_com": ["a", "b", "c", pd.NA, "e"],
            "reg_tot": [1, 2, 3, 4, 5],
        }
    ).convert_dtypes(dtype_backend="pyarrow")


def moved(*lines: tuple[str, str, str]) -> pd.DataFrame:
    return pd.DataFrame(lines, columns=["eavs_row_id", "numbers_are_on", "columns"])


def test_a_chain_of_rows_moves_at_once_and_other_columns_stay():
    chain = moved((A, B, "regist_*"), (B, C, "regist_*"), (C, A, "regist_*"))
    out, _ = move_rows(survey(), chain)
    assert out["regist_tot"].tolist()[:3] == [20, 30, 10]
    assert out["regist_com"].tolist()[:3] == ["b", "c", "a"]
    assert out["regist_tot"].iloc[4] == 50
    assert out["reg_tot"].tolist() == [1, 2, 3, 4, 5]
    assert out.dtypes.equals(survey().dtypes)


def test_a_named_column_can_stay_on_its_own_row():
    swap = moved((A, B, "reg*;!regist_*"), (B, A, "!regist_*;reg*"))
    out, _ = move_rows(survey(), swap)
    assert out["reg_tot"].tolist()[:2] == [2, 1]
    assert out["regist_tot"].tolist()[:2] == [10, 20]


def test_a_place_whose_number_the_file_lost_becomes_empty():
    # A column that slid down the list by one: town 1's number is lost, and its row's is used.
    slid = survey()
    slid.loc[:3, "regist_tot"] = [20, 30, 40, 0]
    out, _ = move_rows(
        slid, moved(*[(p, s, "regist_tot") for p, s in [(A, ""), (B, A), (C, B), (D, C)]])
    )
    assert out["regist_tot"].isna().tolist()[:4] == [True, False, False, False]
    assert out["regist_tot"].tolist()[1:4] == [20, 30, 40]


def test_a_number_that_belongs_to_nobody_is_dropped():
    # A stray number slid the list up by one: 10 is nobody's, and town 3's number is lost.
    lines = [(A, B, "regist_tot"), (B, C, "regist_tot"), (C, "", "regist_tot")]
    with pytest.raises(ValueError, match="twice or lose"):
        move_rows(survey(), moved(*lines))
    out, _ = move_rows(survey(), moved(*lines, ("", A, "regist_tot")))
    assert out["regist_tot"].tolist()[:2] == [20, 30]
    assert out["regist_tot"].isna().tolist()[:3] == [False, False, True]


@pytest.mark.parametrize(
    ("lines", "message"),
    [
        ([(A, B, "regist_*")], "twice or lose"),
        ([(A, B, "regist_*"), (B, B, "regist_*")], "twice or lose"),
        ([(A, "", "regist_*"), (B, A, "regist_*")], "twice or lose"),
        ([(A, B, "regist_*"), (B, A, "regist_*"), (A, C, "regist_tot")], "lists"),
        ([(A, "2012|ME|9|NOWHERE|1", "regist_*")], "row that the survey lacks"),
        ([("2012|ME|9|NOWHERE|1", "2012|ME|8|NOWHERE|1", "regist_*")], "row that the survey lacks"),
        ([(A, B, "nothing_*"), (B, A, "nothing_*")], "columns that the survey lacks"),
    ],
)
def test_a_wrong_line_stops_the_build(lines, message):
    with pytest.raises(ValueError, match=message):
        move_rows(survey(), moved(*lines))


def test_lines_about_states_that_the_file_lacks_are_left_out():
    other = "2012|VT|5000000001|TOWN 1|1", "2012|VT|5000000002|TOWN 2|1"
    assert move_rows(survey(), moved((*other, "regist_*")))[0].equals(survey())


def test_the_real_list_can_be_read():
    assert set(load_moved_rows().columns) == {"eavs_row_id", "numbers_are_on", "columns"}


def sums(*lines: tuple[str, str, str, str]) -> pd.DataFrame:
    return pd.DataFrame(lines, columns=["year", "state", "total", "parts"])


def test_a_total_that_was_added_up_from_two_places_is_added_up_again():
    # Towns 1 and 2 have each other's inactive voters, and the file added the totals up like that.
    mixed = survey().assign(
        State_Abbr="ME", actv=[100, 200, 300, 400, 500], inctv=[2, 1, 3, -88, 5]
    )
    mixed["regist_tot"] = [102, 201, 999, 400, 505]
    swap = moved((A, B, "inctv"), (B, A, "inctv"))
    out, _ = move_rows(mixed, swap, sums(("2012", "ME", "regist_tot", "actv;inctv")))
    assert out["regist_tot"].tolist() == [101, 202, 999, 400, 505]
    # The other way around: active voters are what is left of the total.
    out, _ = move_rows(mixed, swap, sums(("2012", "ME", "actv", "regist_tot;-inctv")))
    assert out["actv"].tolist() == [101, 199, 300, 400, 500]
    with pytest.raises(ValueError, match="is right in ME 2012"):
        move_rows(mixed, moved(), sums(("2012", "ME", "regist_tot", "actv;inctv")))
