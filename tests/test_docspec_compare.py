"""The comparison between Python's tables and DocSpec's must not hide a difference."""

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "docspec"))

import compare

ROWS = {"place": ["a", "b", "c"], "votes": [1.0, 2.0, None], "note": [None, None, None]}


@pytest.fixture
def check(tmp_path):
    def run(new: dict, old: dict = ROWS, look=compare.differences) -> list[str]:
        paths = tmp_path / "old.parquet", tmp_path / "new.parquet"
        for path, rows in zip(paths, (old, new), strict=True):
            types = {"place": "string", "votes": "float64", "note": "string"}
            pd.DataFrame(rows).astype(types).to_parquet(path)
        return look(*paths, ["place"])

    return run


def test_same_rows_in_another_order_match(check):
    assert check({k: v[::-1] for k, v in ROWS.items()}) == []


def test_rounding_matches_but_a_real_change_does_not(check):
    assert check({**ROWS, "votes": [1.0 + 1e-14, 2.0, None]}) == []
    assert check({**ROWS, "votes": [1.001, 2.0, None]})[0].startswith("votes: 1 rows")


def test_rows_on_one_side_do_not_hide_a_change_in_the_others(check):
    found = check({"place": ["a", "b", "d"], "votes": [1.0, 5.0, 3.0], "note": [None] * 3})
    assert found[0].startswith("rows only in Python: 1, such as c")
    assert found[1].startswith("rows only in DocSpec: 1, such as d")
    assert found[2].startswith("votes: 1 rows")


def test_filled_and_emptied_values_are_counted(check):
    found = check({**ROWS, "votes": [None, 2.0, 3.0]})
    assert "2 rows (1 only in DocSpec, 1 only in Python)" in found[0]


def test_repeated_keys_are_compared_one_by_one(check):
    twice = {"place": ["a", "a"], "votes": [1.0, 1.0], "note": [None, None]}
    once = {k: v[:1] for k, v in twice.items()}
    assert check(once, old=twice)[0].startswith("rows only in Python: 1")


def test_empty_tables_match_each_other_only(check):
    none = {k: [] for k in ROWS}
    assert check(none, old=none) == []
    assert check(none)[0].startswith("rows only in Python: 3")


def test_columns_empty_on_both_sides_are_reported(check):
    assert check(ROWS, look=compare.empty_columns) == ["note"]
