"""The corrections table names real errors, whole places and survey columns that exist."""

from collections import defaultdict
import csv
from pathlib import Path
import re

REPO = Path(__file__).resolve().parents[1]
ASSETS = REPO / "eavs" / "assets"
# The survey names its columns by group, such as regist_tot and regist_actv. "precinct_*" is
# precinct_tot, and so on. A misspelled group would leave the wrong number in place.
COLUMN_GROUPS = {
    f"{group}_*"
    for group in (
        *("regist", "sdr", "reg", "regtot", "regnew", "regdup", "regrej", "confnotc", "remov"),
        *("turnout", "mail", "precinct", "pollplace", "dropbox", "pworker", "prov"),
    )
}
PLACE = {"row": r"\d{5}|\d{10}|[A-Z]{2}_\w+", "county_total": r"\d{5}", "state_total": r"[A-Z]{2}"}


def read(name: str) -> list[dict[str, str]]:
    with (ASSETS / name).open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_each_correction_belongs_to_a_known_error():
    errors = {row["erratum_id"]: row for row in read("upstream_errata.csv")}
    for row in read("corrections.csv"):
        error = errors[row["erratum_id"]]
        assert row["State_Abbr"] == error["state_abbr"], row
        assert row["Year"] in error["years"].split(";"), row


def test_each_correction_says_what_to_do_and_where():
    for row in read("corrections.csv"):
        assert re.fullmatch(PLACE[row["level"]], row["canonical_geo_id"]), row
        assert row["cause"] in {"rows", "size"}, row
        # A survey row is found by its code and name, because some rows have no code.
        assert bool(row["Jurisdiction_Name"]) == (row["level"] == "row"), row
        # Every correction so far leaves a number out. A new value needs its own rule here first.
        assert (row["action"], row["correct_value"]) == ("blank", ""), row


def test_no_place_is_corrected_twice_for_one_column():
    seen = defaultdict(set)
    for row in read("corrections.csv"):
        if row["level"] != "row":
            continue
        key = (row["Year"], row["State_Abbr"], row["FIPSCode"], row["Jurisdiction_Name"])
        columns = set(row["columns"].split(";"))
        assert not columns & seen[key], row
        seen[key] |= columns


def test_each_column_pattern_names_a_group_of_survey_columns():
    patterns = {part for row in read("corrections.csv") for part in row["columns"].split(";")}
    assert patterns <= COLUMN_GROUPS
