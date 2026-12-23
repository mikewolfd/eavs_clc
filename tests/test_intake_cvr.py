"""Unit tests for Wave 3A NIST-inspired canonical CVR aggregator."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from companions.intake.adapters.cvr_canonical import (
    CVR_CANONICAL_ARROW_SCHEMA,
    CVR_CANONICAL_COLUMNS,
    aggregate_dominion_4row_csv,
    aggregate_ess_flat_csv,
    aggregate_nist_or_hart_xml,
    assert_cvr_source_allowed,
)
from companions.intake.writers import write_silver_parquet
from scripts.provenance.mirror_intake_oracle import KNOWN_MISLABELED_MIRROR_KEYS


def test_quarantine_gate_blocks_known_mislabeled_and_pii() -> None:
    bad_key = next(iter(KNOWN_MISLABELED_MIRROR_KEYS))
    with pytest.raises(ValueError, match="quarantined"):
        assert_cvr_source_allowed(bad_key)
    with pytest.raises(ValueError, match="PII-restricted"):
        assert_cvr_source_allowed(
            "raw/fl/port_st_lucie.csv",
            license_class="private_browser_or_terms_restricted",
        )


def test_dominion_4row_aggregates_without_ballot_rows() -> None:
    lines = [
        "Sample County 2024 General,5.17.18.1,,,,",
        ",,,President (Vote For=1),President (Vote For=1),President (Vote For=1)",
        ",,,Alice,Bob,Undervote",
        ",,,DEM,REP,",
        "Cast Vote Record,Precinct,Ballot Type,ColA,ColB,ColC",
        "1,P01,Mail,1,0,0",
        "2,P01,Mail,1,0,0",
        "3,P01,InPerson,0,1,0",
        "4,P01,Mail,0,0,1",
    ]
    df = aggregate_dominion_4row_csv(lines, source_r2_key="raw/vdb/sample.csv.gz")
    assert list(df.columns) == list(CVR_CANONICAL_COLUMNS)
    assert df["votes"].sum() == 4
    assert int(df.loc[df["is_undervote"], "votes"].sum()) == 1
    assert (df["source_trust"] == "unverified_third_party_mirror").all()
    assert (df["reconciled_vs_official"] == False).all()  # noqa: E712


def test_ess_flat_csv_and_nist_xml_emit_same_schema(tmp_path: Path) -> None:
    ess_lines = [
        "Cast Vote Record,Precinct,Ballot Style,President,US Senate",
        "1,P01,BS1,Alice,Undervote",
        "2,P01,BS1,Alice,Write-In: Bob",
        "3,P02,BS2,Overvote,",
    ]
    df_ess = aggregate_ess_flat_csv(ess_lines, source_r2_key="raw/vdb/ess.csv")
    assert df_ess["votes"].sum() == 6
    assert int(df_ess.loc[df_ess["is_overvote"], "votes"].sum()) == 1
    assert int(df_ess.loc[df_ess["is_undervote"], "votes"].sum()) == 2
    assert int(df_ess.loc[df_ess["is_writein"], "votes"].sum()) == 1

    xml_data = b"""<?xml version="1.0"?>
<CastVoteRecordReport>
  <CVR>
    <Precinct>P01</Precinct>
    <BallotType>Mail</BallotType>
    <CVRContest>
      <ContestId>President</ContestId>
      <CVRContestSelection><SelectionId>Alice</SelectionId></CVRContestSelection>
    </CVRContest>
  </CVR>
  <CVR>
    <Precinct>P01</Precinct>
    <BallotType>Mail</BallotType>
    <CVRContest>
      <ContestId>President</ContestId>
      <Undervotes>1</Undervotes>
    </CVRContest>
  </CVR>
</CastVoteRecordReport>"""
    df_xml = aggregate_nist_or_hart_xml(xml_data, source_r2_key="raw/vdb/hart.xml")
    assert df_xml["votes"].sum() == 2
    assert int(df_xml.loc[df_xml["is_undervote"], "votes"].sum()) == 1

    combined = pd.concat([df_ess, df_xml], ignore_index=True)
    out_pq, _ = write_silver_parquet(
        combined,
        tmp_path / "cvr_canonical.parquet",
        expected_columns=CVR_CANONICAL_COLUMNS,
        arrow_schema=CVR_CANONICAL_ARROW_SCHEMA,
        source_urls=["https://votedatabase.com/cvr/example"],
    )
    assert out_pq.is_file()
