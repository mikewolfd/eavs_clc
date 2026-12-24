"""Fixtures that several test files share."""

from pathlib import Path

import pytest

from eavs import moved_rows


@pytest.fixture
def no_moved_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Clean a made-up survey, which lacks the places that `moved_rows.csv` lists."""
    empty = tmp_path / "no_moved_rows.csv"
    empty.write_text("eavs_row_id,numbers_are_on,columns\n")
    monkeypatch.setattr(moved_rows, "MOVED_ROWS_PATH", empty)
