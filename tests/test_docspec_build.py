"""The DocSpec job reads each source file once and builds everything else itself."""

from fnmatch import fnmatch
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "docspec"))

import build  # noqa: E402


@pytest.fixture
def folders(tmp_path: Path) -> tuple[Path, Path, Path]:
    data = tmp_path / "data"
    data.mkdir()
    return data, tmp_path / "out", tmp_path / "work"


def test_every_table_builds_and_every_source_is_read(folders) -> None:
    job = build.job(*folders, list(build.OUTPUTS), allow_missing=True)
    steps = [step["name"] for step in job["steps"]]
    assert len(steps) == len(set(steps))
    assert set(steps) == build.SOURCES.keys() | build.TABLES.keys()


def test_no_source_reads_a_file_that_a_table_writes() -> None:
    patterns = {
        (name, pattern.rsplit("/", 1)[-1])
        for name, source in build.SOURCES.items()
        for pattern in source.get("files", [source.get("path", "")])
    }
    clashes = {
        (name, table)
        for name, pattern in patterns
        for table in build.TABLES
        if fnmatch(f"{table}.parquet", pattern)
    }
    assert not clashes


def test_no_file_is_declared_twice() -> None:
    first = [json.dumps(s["files"][:1]) for s in build.SOURCES.values() if "files" in s]
    assert len(first) == len(set(first))


def test_a_missing_file_stops_the_build_unless_it_is_optional(folders, capsys) -> None:
    with pytest.raises(FileNotFoundError, match="law_in_force_elections"):
        build.job(*folders, ["law_in_force_master_panel"])
    optional = {name for name, source in build.SOURCES.items() if "optional" in source}
    with pytest.raises(FileNotFoundError) as error:
        build.job(*folders, list(build.OUTPUTS))
    assert not [name for name in optional if f"{name} (" in str(error.value)]
    build.job(*folders, ["law_in_force_master_panel"], allow_missing=True)
    assert "law_in_force_elections" in capsys.readouterr().err


def test_a_source_reads_the_newest_file(folders) -> None:
    data, out, work = folders
    (data / "external").mkdir()
    for year in (2024, 2025):
        table = pa.table({"county_fips": ["1001"], "acs_end_year": [year]})
        pq.write_table(table, data / "external" / f"county_cvap_5yr_{year}.parquet")
    job = build.job(data, out, work, ["dim_county_2022"], allow_missing=True)
    paths = [i["path"] for i in job["inputs"] if i["name"].startswith("county_cvap_file")]
    assert [Path(path).name for path in paths] == ["county_cvap_5yr_2025.parquet"]
