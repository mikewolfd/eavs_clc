"""Unit tests for unified Wave 2B ENR adapters (EnhancedVoting, Clarity XML, AZ cdn1)."""

from __future__ import annotations

import io
import json
from pathlib import Path
import zipfile

import pandas as pd

from companions.intake.adapters import (
    ELECTION_RESULTS_ARROW_SCHEMA,
    ELECTION_RESULTS_COLUMNS,
    parse_az_cdn_json,
    parse_clarity_detail_xml,
    parse_enhancedvoting_json,
    reconcile_vote_type_totals,
)
from companions.intake.writers import write_silver_parquet


def test_enhancedvoting_json_with_group_results_and_conservation() -> None:
    sample = {
        "electionName": "Detroit General 2026",
        "electionDate": "2026-11-03",
        "results": {
            "id": "u1",
            "name": "City of Detroit",
            "ballotItems": [
                {
                    "id": "1",
                    "name": "Straight Party Ticket",
                    "contestType": "Candidate",
                    "voteFor": 1,
                    "precinctsParticipating": 452,
                    "precinctsReporting": 452,
                    "ballotOptions": [
                        {
                            "id": "10",
                            "name": "Democratic Party",
                            "politicalParty": "Democrat",
                            "voteCount": 158838,
                            "groupResults": [
                                {"groupName": "Early Voting", "voteCount": 18870},
                                {"groupName": "Election Day", "voteCount": 76959},
                                {"groupName": "Absentee", "voteCount": 63009},
                            ],
                        }
                    ],
                }
            ],
        },
    }
    df = parse_enhancedvoting_json(
        json.dumps(sample).encode(),
        source_r2_key="raw/ev/detroit.json.gz",
        state_abbr="MI",
    )
    assert list(df.columns) == list(ELECTION_RESULTS_COLUMNS)
    assert len(df) == 3
    assert df["votes"].sum() == 158838
    assert reconcile_vote_type_totals(df) == []


def test_clarity_detail_xml_zip_and_conservation() -> None:
    xml_body = b"""<?xml version="1.0" encoding="utf-8"?>
<ElectionResult>
  <ElectionName>2026 Primary Election</ElectionName>
  <ElectionDate>3/3/2026</ElectionDate>
  <Region>Parker</Region>
  <Contest key="88" text="United States Senator" voteFor="1" isQuestion="false"
           precinctsReporting="46" precinctsReported="46">
    <Choice key="3" text="Alice Example" party="DEM" totalVotes="3898">
      <VoteType name="Absentee" votes="170"/>
      <VoteType name="Early Voting" votes="2000"/>
      <VoteType name="Election Day" votes="1728"/>
    </Choice>
  </Contest>
</ElectionResult>"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("detail.xml", xml_body)
    df = parse_clarity_detail_xml(
        buf.getvalue(),
        source_r2_key="raw/clarity/parker.zip",
        state_abbr="TX",
    )
    assert len(df) == 3
    assert df["jurisdiction_name"].iloc[0] == "Parker"
    assert reconcile_vote_type_totals(df) == []


def test_az_cdn_json_and_unified_silver_write(tmp_path: Path) -> None:
    az_sample = [
        {
            "CountyName": "Apache",
            "ContestId": 3064,
            "StateContestMatchId": 13967,
            "ContestTypeId": 1,
            "NumberToElect": 1,
            "ContestName": "President of the United States",
            "ChoiceMatchId": 27929,
            "ChoiceName": "Harris, Kamala D. (DEM)",
            "PrecinctsParticipating": 44,
            "PrecinctsReported": 44,
            "ChoiceTotalVotes": 18872,
        },
        # Two retention justices share ContestId=3135; must stay distinct via StateContestMatchId.
        {
            "CountyName": "Apache",
            "ContestId": 3135,
            "StateContestMatchId": 15510,
            "ContestTypeId": 17,
            "ContestName": "Justice of the Arizona Supreme Court",
            "ChoiceName": "Yes",
            "ChoiceTotalVotes": 17337,
        },
        {
            "CountyName": "Apache",
            "ContestId": 3135,
            "StateContestMatchId": 15511,
            "ContestTypeId": 17,
            "ContestName": "Justice of the Arizona Supreme Court",
            "ChoiceName": "Yes",
            "ChoiceTotalVotes": 18862,
        },
    ]
    df_az = parse_az_cdn_json(
        json.dumps(az_sample).encode(),
        source_r2_key="raw/az/all_county_races_47.json.gz",
        election_name="2024 General",
        election_date="2024-11-05",
    )
    assert df_az["party"].iloc[0] == "DEM"
    assert df_az["choice_name"].iloc[0] == "Harris, Kamala D."
    assert reconcile_vote_type_totals(df_az) == []

    out_pq, out_rec = write_silver_parquet(
        pd.concat([df_az], ignore_index=True),
        tmp_path / "enr_canonical.parquet",
        expected_columns=ELECTION_RESULTS_COLUMNS,
        arrow_schema=ELECTION_RESULTS_ARROW_SCHEMA,
        source_urls=["https://cdn1.arizona.vote/data/47/0/all_county_races_47_0_en_12036.json"],
    )
    assert out_pq.is_file() and out_rec.is_file()
