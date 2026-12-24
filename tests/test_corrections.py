"""The corrections table names real errors, whole places and survey columns that exist."""

from collections import defaultdict
import csv
from pathlib import Path
import re

from eavs.provenance import load_upstream_errata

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
# Some errors sit in part of a group. The pattern then names a smaller group, or whole columns.
SMALLER_GROUPS = {"mail_rej_*"}
SINGLE_COLUMNS = {
    *("regist_tot", "regist_actv", "regist_inctv", "regist_oth", "remov_tot", "remov_death"),
    *("turnout_tot", "turnout_ed", "turnout_ev", "turnout_mail", "turnout_uocava"),
    *("mail_trans_tot", "mail_ret", "mail_count", "mail_unret", "mail_oth1", "mail_rej_tot"),
    "mail_rej_nomatchsign",
    *("mail_rej_late", "mail_rej_novotersign", "regist_actv", "regist_inctv"),
    *("remov_tot", "remov_moved", "remov_novote"),
    *("confnotc_tot", "confnotc_unret", "confnotc_nochange"),
    *(f"mail_rej_oth{number}" for number in (1, 2, 3, 4)),
    *(
        "pollplace_tot",
        "pollplace_ed_tot",
        "pollplace_ed_noneo",
        "pollplace_ed_eo",
        "pollplace_ev_tot",
    ),
    *("pworker_tot", "pworker_ev", "pworker_under18", "pworker_18to25", "pworker_26to40"),
    *("pworker_41to60", "pworker_61to70", "pworker_over70"),
}
# The website shows the state's own number for these when a line has one.
OFFICIAL_COLUMNS = {"turnout_tot", "mail_rej_tot"}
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


def test_each_place_that_the_evidence_names_is_listed():
    for row in load_upstream_errata().itertuples():
        named = re.findall(r"\b\d{4}\|[A-Z]{2}\|(\d{10})\b", row.evidence_summary)
        assert set(named) <= set(row.places.split(";")), row.erratum_id


def test_each_correction_says_what_to_do_and_where():
    for row in read("corrections.csv"):
        assert re.fullmatch(PLACE[row["level"]], row["canonical_geo_id"]), row
        assert row["cause"] in {"rows", "size"}, row
        # A survey row is found by its code and name, because some rows have no code.
        assert bool(row["Jurisdiction_Name"]) == (row["level"] == "row"), row
        if row["action"] == "set":
            assert row["columns"] in OFFICIAL_COLUMNS, row
            assert re.fullmatch(r"\d+", row["correct_value"]), row
        else:
            assert (row["action"], row["correct_value"]) == ("blank", ""), row


def test_each_official_number_names_its_source():
    errors = {row["erratum_id"]: row for row in read("upstream_errata.csv")}
    for row in read("corrections.csv"):
        if row["action"] == "set":
            assert "https://" in errors[row["erratum_id"]]["source_reference"], row


def test_new_evidence_has_no_long_dashes():
    used = {row["erratum_id"] for row in read("corrections.csv")}
    for row in read("upstream_errata.csv"):
        if row["erratum_id"] in used:
            assert not re.search("[\u2013\u2014]", row["evidence_summary"]), row["erratum_id"]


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
    assert patterns <= COLUMN_GROUPS | SMALLER_GROUPS | SINGLE_COLUMNS
