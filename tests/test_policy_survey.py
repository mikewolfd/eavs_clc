"""Offline mocked tests (+ opt-in network test) for EAC Policy Survey v2.0 & ERIC timeline."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import re

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eavs.config import CLEANED_DATA_DIR
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import federal_general_election_day as io_federal_general_election_day
import eavs.policy_survey as policy_survey_mod
from eavs.policy_survey import (
    EAVS_STATE_ABBRS,
    ERIC_DERIVED_COLUMNS,
    ERIC_TIMELINE_COLUMNS,
    ERIC_TIMELINE_PATH,
    POLICY_EXTRACT_COLUMNS,
    POLICY_MANIFEST_PATH,
    POLICY_SENTINELS,
    POLICY_STRING_COLUMNS,
    clean_policy_survey,
    derive_eric_cycle_membership,
    download_policy_survey,
    federal_general_election_day,
    join_policy_and_eric,
    load_eric_timeline,
    load_policy_survey_manifest,
    manifest_raw_path,
)
from eavs.policy_survey import (
    main as policy_survey_main,
)

_TEST_AVR_FLAG_COLUMNS: tuple[str, ...] = (
    "autoreg_optoutinter",
    "autoreg_optinout",
    "autoreg_optoutmail",
    "autoreg_automatic",
    "autoreg_oth",
    "autoreg_notavailable",
)

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
PINNED_POLICY_SURVEY_SHA256 = "7ded9c24562ec7c182bf9c51339de9f7b9b19d540b326091d84ac490e359c8aa"


def _sha256(payload: bytes) -> str:
    return sha256(payload).hexdigest()


def _base_policy_row(**overrides: object) -> dict[str, object]:
    """Build a valid synthetic Policy Survey row with all required columns."""
    row: dict[str, object] = {
        "Year": 2024,
        "STATE": "CO",
        "STATE_FULL": "COLORADO",
    }
    for col in POLICY_EXTRACT_COLUMNS:
        if col in POLICY_STRING_COLUMNS:
            row[col] = None
        elif col in _TEST_AVR_FLAG_COLUMNS:
            row[col] = 0
        elif col in ("cure_use", "sdr_use", "dropbox_use", "allmail_use", "idreq_use"):
            row[col] = 2
        elif col == "idreq_photo":
            row[col] = -77
        elif col == "allmail_statejuris":
            row[col] = -88
        elif col == "reg_database":
            row[col] = 1
        elif col == "dropbox_quant":
            row[col] = -77
        elif col == "autoreg_use":
            row[col] = -55
        else:
            row[col] = 0
    row["autoreg_notavailable"] = 1
    row.update(overrides)
    return row


def _write_policy_xlsx(path: Path, rows: list[dict[str, object]]) -> Path:
    cols = ["Year", "STATE", "STATE_FULL", *POLICY_EXTRACT_COLUMNS]
    pd.DataFrame(rows)[cols].to_excel(path, sheet_name="Sheet1", index=False)
    return path


def test_policy_survey_manifest_schema_and_sha256() -> None:
    manifest = load_policy_survey_manifest(POLICY_MANIFEST_PATH)
    assert manifest["dataset"] == "policy_survey_timeseries"
    assert manifest["version"] == "2.0"
    assert manifest["format"] == "excel"
    assert manifest["sheet"] == "Sheet1"
    assert manifest["years"] == [2008, 2010, 2012, 2014, 2016, 2018, 2020, 2022, 2024]
    assert str(manifest["url"]).startswith("https://www.eac.gov/")
    assert manifest["size_bytes"] == 927688
    assert SHA256_RE.match(str(manifest["sha256sum"]))
    assert manifest["sha256sum"] == PINNED_POLICY_SURVEY_SHA256


def test_policy_survey_manifest_raw_path_default_custom_and_invalid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not hasattr(policy_survey_mod, "_raw_path_from_manifest")
    default_path = manifest_raw_path()
    assert default_path.parts[-3:] == (
        "policy_survey",
        "2.0",
        "Policy_Survey_Time_Series_2008_2024.xlsx",
    )

    # clean_policy_survey routes raw_path=None directly through manifest_raw_path().
    called: list[bool] = []
    raw_csv = tmp_path / "routed_policy.csv"
    cols = ["Year", "STATE", "STATE_FULL", *POLICY_EXTRACT_COLUMNS]
    pd.DataFrame([_base_policy_row()])[cols].to_csv(raw_csv, index=False)

    def _spy_manifest_raw_path(**kwargs: object) -> Path:
        called.append(True)
        return raw_csv

    monkeypatch.setattr(policy_survey_mod, "manifest_raw_path", _spy_manifest_raw_path)
    df_routed = clean_policy_survey(raw_path=None, out_path=None)
    assert called == [True]
    assert len(df_routed) == 1

    custom_manifest = tmp_path / "custom_manifest.json"
    custom_manifest.write_text(
        json.dumps(
            {
                "dataset": "policy_survey_timeseries",
                "version": "2.1",
                "format": "excel",
                "sheet": "Sheet1",
                "years": [2024],
                "url": "https://example.test/eac/Policy_Survey_Custom.xlsx",
                "sha256sum": "0" * 64,
            }
        ),
        encoding="utf-8",
    )
    assert manifest_raw_path(raw_dir=tmp_path / "raw", manifest_path=custom_manifest) == (
        tmp_path / "raw" / "policy_survey" / "2.1" / "Policy_Survey_Custom.xlsx"
    )

    bad_manifest = tmp_path / "bad_manifest.json"
    bad_manifest.write_text(
        json.dumps(
            {
                "dataset": "policy_survey_timeseries",
                "version": "2.1",
                "format": "excel",
                "sheet": "Sheet1",
                "years": [2024],
                "url": "https://example.test/eac/",
                "sha256sum": "0" * 64,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unable to derive filename"):
        manifest_raw_path(raw_dir=tmp_path / "raw", manifest_path=bad_manifest)


def test_download_policy_survey_mock_transport_and_fail_closed(tmp_path: Path) -> None:
    payload = b"synthetic-policy-survey-xlsx-bytes"
    manifest_path = tmp_path / "policy_survey_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "dataset": "policy_survey_timeseries",
                "version": "2.0",
                "format": "excel",
                "sheet": "Sheet1",
                "years": [2024],
                "url": "https://example.test/eac/Policy_Survey_Time_Series_2008_2024.xlsx",
                "size_bytes": len(payload),
                "sha256sum": _sha256(payload),
            }
        ),
        encoding="utf-8",
    )

    seen_requests: list[httpx.Request] = []

    def ok_handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return httpx.Response(200, content=payload)

    transport = httpx.MockTransport(ok_handler)
    raw_dir = tmp_path / "raw"
    dest = download_policy_survey(raw_dir=raw_dir, manifest_path=manifest_path, transport=transport)

    expected_dest = raw_dir / "policy_survey" / "2.0" / "Policy_Survey_Time_Series_2008_2024.xlsx"
    assert dest == expected_dest
    assert dest.read_bytes() == payload
    assert len(seen_requests) == 1
    assert seen_requests[0].headers["user-agent"] == DEFAULT_USER_AGENT
    assert not list(raw_dir.rglob("*.tmp"))

    # Second run verifies cached file on disk without making any network requests.
    seen_requests.clear()
    dest_cached = download_policy_survey(
        raw_dir=raw_dir, manifest_path=manifest_path, transport=transport
    )
    assert dest_cached == expected_dest
    assert seen_requests == []

    # Offline mode verifies cached SHA-256 with zero HTTP and fails closed on missing/corrupt.
    dest_offline = download_policy_survey(
        raw_dir=raw_dir, manifest_path=manifest_path, offline=True
    )
    assert dest_offline == expected_dest
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        download_policy_survey(
            raw_dir=tmp_path / "raw_missing_offline",
            manifest_path=manifest_path,
            offline=True,
        )
    corrupt_dir = tmp_path / "raw_corrupt_offline"
    corrupt_dest = (
        corrupt_dir / "policy_survey" / "2.0" / "Policy_Survey_Time_Series_2008_2024.xlsx"
    )
    corrupt_dest.parent.mkdir(parents=True)
    corrupt_dest.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="Existing file checksum mismatch"):
        download_policy_survey(raw_dir=corrupt_dir, manifest_path=manifest_path, offline=True)

    # SHA-256 mismatch fails closed and cleans up temporary file.
    bad_raw = tmp_path / "raw_bad_hash"
    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_policy_survey(
            raw_dir=bad_raw,
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"tampered")),
        )
    assert not (
        bad_raw / "policy_survey" / "2.0" / "Policy_Survey_Time_Series_2008_2024.xlsx"
    ).exists()
    assert not list(bad_raw.rglob("*.tmp"))

    # HTTP 404 fails closed.
    raw_404 = tmp_path / "raw_404"
    with pytest.raises(httpx.HTTPStatusError):
        download_policy_survey(
            raw_dir=raw_404,
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(404, text="Not Found")),
        )
    assert not list(raw_404.rglob("*.xlsx"))


def test_clean_policy_survey_sentinels_state_full_fixes_and_derived_fields(
    tmp_path: Path,
) -> None:
    rows = [
        # 2020 row: all 6 Q8_1..Q8_6 flags are -55 -> eac_selfreported_autoreg_tier must be NA.
        _base_policy_row(
            Year=2020,
            STATE=" vi ",
            STATE_FULL="VIRGIN ISLANDS",
            autoreg_use=0,
            autoreg_optoutinter=-55,
            autoreg_optinout=-55,
            autoreg_optoutmail=-55,
            autoreg_automatic=-55,
            autoreg_oth=-55,
            autoreg_notavailable=-55,
            autoreg_oth_str="ITEM NOT COVERED IN POLICY SURVEY YEAR",
            cure_use=-66,
            cure_deadline="-66",
            maildeadline_postmark="Valid skip",
            maildeadline_receipt="11/10/2020",
            maildeadline_com="ITEM NOT COVERED IN POLICY SURVEY YEAR",
            sdr_use=2,
            dropbox_use=2,
            reg_database=-100,
            allmail_use=-66,
            allmail_statejuris=-66,
            idreq_use=-55,
            idreq_photo=-55,
            ineligsource_eric=0,
        ),
        # 2024 VI row with canonical spelling verifies STATE_FULL_FIXES yields 1 name per VI.
        _base_policy_row(
            Year=2024,
            STATE="VI",
            STATE_FULL="U.S. VIRGIN ISLANDS",
            autoreg_notavailable=1,
            cure_use=2,
            maildeadline_postmark="-77",
            maildeadline_com="Ballots must be received by close of polls.",
            reg_database=2,
            allmail_use=2,
            allmail_statejuris=-88,
            idreq_use=1,
            idreq_photo=2,
        ),
        # 2024 AS row with typo "AMERICAN SAOMOA" normalized to "AMERICAN SAMOA".
        # Parent idreq_use=1 with missing idreq_photo -> has_voter_id=True, voter_id_policy=NA.
        _base_policy_row(
            Year=2024,
            STATE="AS",
            STATE_FULL="AMERICAN SAOMOA",
            autoreg_notavailable=1,
            cure_use=2,
            sdr_use=2,
            dropbox_use=2,
            reg_database=1,
            allmail_use=2,
            allmail_statejuris=-77,
            idreq_use=1,
            idreq_photo=-77,
        ),
        # 2024 optout_avr via optoutinter + optinout (optout_avr takes precedence!).
        _base_policy_row(
            Year=2024,
            STATE="CO",
            STATE_FULL="COLORADO",
            autoreg_optoutinter=1,
            autoreg_optinout=1,
            autoreg_optoutmail=1,
            autoreg_notavailable=0,
            cure_use=1,
            cure_deadline="11/13/2024",
            sdr_use=1,
            dropbox_use=1,
            dropbox_quant=4,
            reg_database=1,
            allmail_use=1,
            allmail_statejuris=1,
            idreq_use=1,
            idreq_photo=1,
            ineligsource_eric=1,
        ),
        # 2024 optout_avr via autoreg_oth (NV model); idreq_use=2 + idreq_photo=-77 -> "none".
        _base_policy_row(
            Year=2024,
            STATE="NV",
            STATE_FULL="NEVADA",
            autoreg_oth=1,
            autoreg_notavailable=0,
            autoreg_oth_str="Drop-box opt-out at agency.",
            cure_use=1,
            sdr_use=1,
            dropbox_use=1,
            reg_database=3,
            allmail_use=1,
            allmail_statejuris=2,
            idreq_use=2,
            idreq_photo=-77,
            ineligsource_eric=1,
        ),
        # 2024 prompted_optinout_only (NC model).
        _base_policy_row(
            Year=2024,
            STATE="NC",
            STATE_FULL="NORTH CAROLINA",
            autoreg_optinout=1,
            autoreg_notavailable=0,
            cure_use=1,
            sdr_use=1,
            dropbox_use=2,
            reg_database=1,
            allmail_use=2,
            allmail_statejuris=-88,
            idreq_use=1,
            idreq_photo=1,
            ineligsource_eric=0,
        ),
    ]
    raw_xlsx = _write_policy_xlsx(tmp_path / "mini_policy.xlsx", rows)
    out_parquet = tmp_path / "policy_survey.parquet"
    sentinels_parquet = tmp_path / "policy_survey_sentinels.parquet"

    df = clean_policy_survey(raw_path=raw_xlsx, out_path=out_parquet)
    assert out_parquet.exists() and sentinels_parquet.exists()
    assert len(df) == len(rows)
    assert not df.duplicated(subset=["Year", "State_Abbr"]).any()

    # Check State_Full normalization.
    assert df.loc[df["State_Abbr"] == "VI", "State_Full"].unique().tolist() == [
        "U.S. VIRGIN ISLANDS"
    ]
    assert df.loc[df["State_Abbr"] == "AS", "State_Full"].unique().tolist() == ["AMERICAN SAMOA"]

    by_key = df.set_index(["Year", "State_Abbr"])

    # Check 3-tier self-reported autoreg classification + preserved raw flags (old name removed).
    assert "avr_policy_tier" not in df.columns
    assert not hasattr(policy_survey_mod, "POLICY_AVR_FLAG_COLUMNS")
    assert pd.isna(by_key.loc[(2020, "VI"), "eac_selfreported_autoreg_tier"])
    assert pd.isna(by_key.loc[(2020, "VI"), "autoreg_optoutinter"])
    assert by_key.loc[(2024, "CO"), "eac_selfreported_autoreg_tier"] == "optout_avr"
    assert int(by_key.loc[(2024, "CO"), "autoreg_optoutinter"]) == 1
    assert int(by_key.loc[(2024, "CO"), "autoreg_optinout"]) == 1
    assert int(by_key.loc[(2024, "CO"), "autoreg_optoutmail"]) == 1
    assert by_key.loc[(2024, "NV"), "eac_selfreported_autoreg_tier"] == "optout_avr"
    assert by_key.loc[(2024, "NV"), "autoreg_oth_str"] == "Drop-box opt-out at agency."
    assert by_key.loc[(2024, "NC"), "eac_selfreported_autoreg_tier"] == "prompted_optinout_only"
    assert by_key.loc[(2024, "VI"), "eac_selfreported_autoreg_tier"] == "none"

    # Check derived policy indicators.
    assert bool(by_key.loc[(2024, "CO"), "has_ballot_curing"]) is True
    assert bool(by_key.loc[(2024, "VI"), "has_ballot_curing"]) is False
    assert pd.isna(by_key.loc[(2020, "VI"), "has_ballot_curing"])

    assert bool(by_key.loc[(2024, "CO"), "has_sdr"]) is True
    assert bool(by_key.loc[(2024, "AS"), "has_sdr"]) is False
    assert bool(by_key.loc[(2024, "CO"), "has_dropbox"]) is True
    assert bool(by_key.loc[(2024, "NC"), "has_dropbox"]) is False

    assert by_key.loc[(2024, "CO"), "reg_database_type"] == "top_down"
    assert by_key.loc[(2024, "VI"), "reg_database_type"] == "bottom_up"
    assert by_key.loc[(2024, "NV"), "reg_database_type"] == "hybrid"
    assert pd.isna(by_key.loc[(2020, "VI"), "reg_database_type"])

    assert bool(by_key.loc[(2024, "CO"), "has_allmail"]) is True
    assert bool(by_key.loc[(2024, "CO"), "is_statewide_allmail"]) is True
    assert bool(by_key.loc[(2024, "NV"), "has_allmail"]) is True
    assert bool(by_key.loc[(2024, "NV"), "is_statewide_allmail"]) is False
    assert bool(by_key.loc[(2024, "VI"), "has_allmail"]) is False
    assert bool(by_key.loc[(2024, "VI"), "is_statewide_allmail"]) is False
    assert pd.isna(by_key.loc[(2020, "VI"), "has_allmail"])
    assert pd.isna(by_key.loc[(2020, "VI"), "is_statewide_allmail"])

    # idreq_use parent gate + idreq_photo -77 valid skip (never conflate -77 into 2=No).
    assert pd.isna(by_key.loc[(2020, "VI"), "idreq_photo"])
    assert pd.isna(by_key.loc[(2020, "VI"), "has_voter_id"])
    assert pd.isna(by_key.loc[(2020, "VI"), "voter_id_policy"])
    assert pd.isna(by_key.loc[(2024, "NV"), "idreq_photo"])
    assert bool(by_key.loc[(2024, "NV"), "has_voter_id"]) is False
    assert by_key.loc[(2024, "NV"), "voter_id_policy"] == "none"
    assert int(by_key.loc[(2024, "VI"), "idreq_photo"]) == 2
    assert bool(by_key.loc[(2024, "VI"), "has_voter_id"]) is True
    assert by_key.loc[(2024, "VI"), "voter_id_policy"] == "non_photo_id"
    assert int(by_key.loc[(2024, "CO"), "idreq_photo"]) == 1
    assert bool(by_key.loc[(2024, "CO"), "has_voter_id"]) is True
    assert by_key.loc[(2024, "CO"), "voter_id_policy"] == "photo_id"
    assert bool(by_key.loc[(2024, "AS"), "has_voter_id"]) is True
    assert pd.isna(by_key.loc[(2024, "AS"), "voter_id_policy"])

    # Text & stringified numeric sentinels are nulled while real text survives.
    assert pd.isna(by_key.loc[(2020, "VI"), "autoreg_oth_str"])
    assert pd.isna(by_key.loc[(2020, "VI"), "cure_deadline"])
    assert pd.isna(by_key.loc[(2020, "VI"), "maildeadline_postmark"])
    assert pd.isna(by_key.loc[(2020, "VI"), "maildeadline_com"])
    assert pd.isna(by_key.loc[(2024, "VI"), "maildeadline_postmark"])
    assert by_key.loc[(2020, "VI"), "maildeadline_receipt"] == "11/10/2020"
    assert by_key.loc[(2024, "VI"), "maildeadline_com"] == (
        "Ballots must be received by close of polls."
    )

    # Zero negative values remain anywhere in cleaned numeric columns.
    for col in df.columns:
        if pd.api.types.is_numeric_dtype(df[col]) and not pd.api.types.is_bool_dtype(df[col]):
            assert not (df[col] < 0).fillna(False).any(), f"Negative survived in {col}"

    # Sentinel ledger logs all 5 sentinel codes and exact labels.
    ledger = pd.read_parquet(sentinels_parquet)
    assert list(ledger.columns) == [
        "Year",
        "State_Abbr",
        "variable",
        "sentinel_code",
        "sentinel_label",
    ]
    assert set(ledger["sentinel_code"].tolist()) == set(POLICY_SENTINELS.keys())
    for code, label in POLICY_SENTINELS.items():
        subset = ledger[ledger["sentinel_code"] == code]
        assert not subset.empty
        assert set(subset["sentinel_label"].tolist()) == {label}

    # Verify text/stringified sentinel entries logged specifically.
    assert (
        int(
            ledger.query(
                "Year == 2020 and State_Abbr == 'VI' and variable == 'maildeadline_postmark'"
            )["sentinel_code"].iloc[0]
        )
        == -77
    )
    assert (
        int(
            ledger.query("Year == 2020 and State_Abbr == 'VI' and variable == 'cure_deadline'")[
                "sentinel_code"
            ].iloc[0]
        )
        == -66
    )
    assert (
        int(
            ledger.query("Year == 2024 and State_Abbr == 'NV' and variable == 'idreq_photo'")[
                "sentinel_code"
            ].iloc[0]
        )
        == -77
    )

    # Parquet contract: single row group, ZSTD compression, statistics enabled.
    for p in (out_parquet, sentinels_parquet):
        pf = pq.ParquetFile(p)
        assert pf.num_row_groups == 1
        rg = pf.metadata.row_group(0)
        assert {rg.column(i).compression for i in range(rg.num_columns)} == {"ZSTD"}
        assert all(rg.column(i).is_stats_set for i in range(rg.num_columns))


def test_clean_policy_survey_fails_fast_on_unexpected_negative_duplicates_and_missing_cols(
    tmp_path: Path,
) -> None:
    # Unexpected negative value (-99 is an EAVS sentinel, NOT a valid Policy Survey sentinel).
    bad_neg = _write_policy_xlsx(tmp_path / "bad_neg.xlsx", [_base_policy_row(dropbox_quant=-99)])
    with pytest.raises(ValueError, match="Unexpected non-sentinel negative"):
        clean_policy_survey(raw_path=bad_neg, out_path=None)

    # Duplicate (Year, State_Abbr) primary key.
    dup_pk = _write_policy_xlsx(
        tmp_path / "dup_pk.xlsx",
        [_base_policy_row(Year=2024, STATE="CO"), _base_policy_row(Year=2024, STATE="CO")],
    )
    with pytest.raises(ValueError, match="duplicate \\(Year, State_Abbr\\)"):
        clean_policy_survey(raw_path=dup_pk, out_path=None)

    # Inconsistent State_Full for same State_Abbr.
    bad_state_full = _write_policy_xlsx(
        tmp_path / "bad_state_full.xlsx",
        [
            _base_policy_row(Year=2022, STATE="CO", STATE_FULL="COLORADO"),
            _base_policy_row(Year=2024, STATE="CO", STATE_FULL="COLORADO STATE"),
        ],
    )
    with pytest.raises(RuntimeError, match="Inconsistent State_Full"):
        clean_policy_survey(raw_path=bad_state_full, out_path=None)

    # Missing required column.
    missing_col = tmp_path / "missing_col.xlsx"
    pd.DataFrame([{"Year": 2024, "STATE": "CO", "STATE_FULL": "COLORADO"}]).to_excel(
        missing_col, sheet_name="Sheet1", index=False
    )
    with pytest.raises(RuntimeError, match="expected Policy Survey column"):
        clean_policy_survey(raw_path=missing_col, out_path=None)


def test_federal_general_election_day() -> None:
    expected = {
        2008: date(2008, 11, 4),
        2010: date(2010, 11, 2),
        2012: date(2012, 11, 6),
        2014: date(2014, 11, 4),
        2016: date(2016, 11, 8),
        2018: date(2018, 11, 6),
        2020: date(2020, 11, 3),
        2022: date(2022, 11, 8),
        2024: date(2024, 11, 5),
        2026: date(2026, 11, 3),
    }
    for year, expected_dt in expected.items():
        assert federal_general_election_day(year) == expected_dt
        assert io_federal_general_election_day(year) == expected_dt

    with pytest.raises(ValueError, match="even integer"):
        federal_general_election_day(2023)


def test_policy_survey_large_fractional_float_preserves_float64(tmp_path: Path) -> None:
    raw_csv = tmp_path / "frac_policy.csv"
    cols = ["Year", "STATE", "STATE_FULL", *POLICY_EXTRACT_COLUMNS]
    rows = [
        _base_policy_row(Year=2024, STATE="CO", STATE_FULL="COLORADO", dropbox_quant="100000.5"),
        _base_policy_row(Year=2024, STATE="NV", STATE_FULL="NEVADA", dropbox_quant="-77"),
    ]
    pd.DataFrame(rows)[cols].to_csv(raw_csv, index=False)
    df = clean_policy_survey(raw_path=raw_csv, out_path=None).set_index("State_Abbr")
    assert df["dropbox_quant"].dtype == pd.ArrowDtype(pa.float64())
    assert float(df.loc["CO", "dropbox_quant"]) == pytest.approx(100_000.5)
    assert pd.isna(df.loc["NV", "dropbox_quant"])


def test_eric_timeline_asset_integrity_and_cycle_derivation() -> None:
    tl = load_eric_timeline(ERIC_TIMELINE_PATH)
    assert tuple(tl.columns) == ERIC_TIMELINE_COLUMNS
    assert len(tl) == 37
    assert tl["state_abbr"].nunique() == 36
    assert not tl.duplicated(subset=["state_abbr", "membership_spell"]).any()

    # Zero-padded 2-digit FIPS codes must be preserved verbatim.
    fips_by_state = dict(zip(tl["state_abbr"].tolist(), tl["state_fips"].tolist(), strict=True))
    assert fips_by_state["AL"] == "01"
    assert fips_by_state["AK"] == "02"
    assert fips_by_state["AZ"] == "04"
    assert fips_by_state["CO"] == "08"
    assert fips_by_state["CT"] == "09"
    assert fips_by_state["VA"] == "51"

    # Operational exit derivation (default), including year deduplication.
    assert "eric_exit_operational_date" in ERIC_DERIVED_COLUMNS
    cyc_op = derive_eric_cycle_membership(tl, use_operational_exit=True)
    assert len(cyc_op) == 8 * len(EAVS_STATE_ABBRS)
    assert not cyc_op.duplicated(subset=["Year", "State_Abbr"]).any()
    cyc_dedup = derive_eric_cycle_membership(tl, years=(2024, 2024))
    assert len(cyc_dedup) == len(EAVS_STATE_ABBRS)
    assert not cyc_dedup.duplicated(subset=["Year", "State_Abbr"]).any()

    active_counts_op = (
        cyc_op.groupby("Year")["eric_member_election_day"].sum().astype(int).to_dict()
    )
    assert active_counts_op == {
        2012: 7,
        2014: 12,
        2016: 21,
        2018: 24,
        2020: 31,
        2022: 33,
        2024: 25,
        2026: 28,
    }

    # Bylaw formal exit derivation captures peak 34 members in 2022 (prior to LA Nov 9 exit).
    cyc_bylaw = derive_eric_cycle_membership(tl, use_operational_exit=False)
    active_counts_bylaw = (
        cyc_bylaw.groupby("Year")["eric_member_election_day"].sum().astype(int).to_dict()
    )
    assert active_counts_bylaw[2022] == 34
    assert active_counts_bylaw[2024] == 25
    assert active_counts_bylaw[2026] == 28

    op_idx = cyc_op.set_index(["Year", "State_Abbr"])
    by_idx = cyc_bylaw.set_index(["Year", "State_Abbr"])

    # LA operational vs. bylaw exit distinction (with explicit eric_exit_operational_date).
    assert bool(op_idx.loc[(2022, "LA"), "eric_member_election_day"]) is False
    assert op_idx.loc[(2022, "LA"), "eric_member_intercycle"] == "exited_mid_cycle"
    assert int(op_idx.loc[(2022, "LA"), "eric_membership_spell"]) == 1
    assert op_idx.loc[(2022, "LA"), "eric_exit_operational_date"] == "2022-01-27"
    assert op_idx.loc[(2022, "LA"), "eric_exit_effective_date"] == "2022-11-09"
    assert bool(op_idx.loc[(2024, "LA"), "eric_member_election_day"]) is False
    assert op_idx.loc[(2024, "LA"), "eric_member_intercycle"] == "non_member"
    assert pd.isna(op_idx.loc[(2024, "LA"), "eric_membership_spell"])
    assert pd.isna(op_idx.loc[(2024, "LA"), "eric_exit_operational_date"])

    assert bool(by_idx.loc[(2022, "LA"), "eric_member_election_day"]) is True
    assert by_idx.loc[(2022, "LA"), "eric_member_intercycle"] == "full_cycle_member"
    assert by_idx.loc[(2022, "LA"), "eric_exit_operational_date"] == "2022-01-27"
    assert bool(by_idx.loc[(2024, "LA"), "eric_member_election_day"]) is False
    assert by_idx.loc[(2024, "LA"), "eric_member_intercycle"] == "exited_mid_cycle"

    assert op_idx.loc[(2024, "AL"), "eric_exit_operational_date"] == "2023-01-16"
    assert op_idx.loc[(2024, "AL"), "eric_exit_effective_date"] == "2023-04-28"

    # VA spell 1 exit in 2024 + spell 2 rejoin in 2026.
    assert bool(op_idx.loc[(2022, "VA"), "eric_member_election_day"]) is True
    assert op_idx.loc[(2022, "VA"), "eric_member_intercycle"] == "full_cycle_member"
    assert int(op_idx.loc[(2022, "VA"), "eric_membership_spell"]) == 1

    assert bool(op_idx.loc[(2024, "VA"), "eric_member_election_day"]) is False
    assert op_idx.loc[(2024, "VA"), "eric_member_intercycle"] == "exited_mid_cycle"
    assert int(op_idx.loc[(2024, "VA"), "eric_membership_spell"]) == 1
    assert op_idx.loc[(2024, "VA"), "eric_exit_announced_date"] == "2023-05-11"
    assert op_idx.loc[(2024, "VA"), "eric_exit_effective_date"] == "2023-08-10"

    assert bool(op_idx.loc[(2026, "VA"), "eric_member_election_day"]) is True
    assert op_idx.loc[(2026, "VA"), "eric_member_intercycle"] == "rejoined_mid_cycle"
    assert int(op_idx.loc[(2026, "VA"), "eric_membership_spell"]) == 2
    assert op_idx.loc[(2026, "VA"), "eric_join_date"] == "2026-04-30"
    assert pd.isna(op_idx.loc[(2026, "VA"), "eric_exit_effective_date"])

    # All 8 2023 exits classified as exited_mid_cycle in 2024.
    exited_2024 = sorted(
        cyc_op.loc[
            (cyc_op["Year"] == 2024) & (cyc_op["eric_member_intercycle"] == "exited_mid_cycle"),
            "State_Abbr",
        ].tolist()
    )
    assert exited_2024 == ["AL", "FL", "IA", "MO", "OH", "TX", "VA", "WV"]

    # Mid-cycle joins: TX (2020), ME/MA/NJ (2022), HI/NY (2026).
    assert op_idx.loc[(2020, "TX"), "eric_member_intercycle"] == "joined_mid_cycle"
    for st in ("ME", "MA", "NJ"):
        assert op_idx.loc[(2022, st), "eric_member_intercycle"] == "joined_mid_cycle"
    for st in ("HI", "NY"):
        assert bool(op_idx.loc[(2024, st), "eric_member_election_day"]) is False
        assert op_idx.loc[(2024, st), "eric_member_intercycle"] == "non_member"
        assert bool(op_idx.loc[(2026, st), "eric_member_election_day"]) is True
        assert op_idx.loc[(2026, st), "eric_member_intercycle"] == "joined_mid_cycle"

    # Territories are non_member across all cycles.
    for terr in ("AS", "GU", "MP", "PR", "VI"):
        assert not cyc_op.loc[cyc_op["State_Abbr"] == terr, "eric_member_election_day"].any()


def test_load_eric_timeline_rejects_duplicate_and_overlapping_spells(tmp_path: Path) -> None:
    header = ",".join(ERIC_TIMELINE_COLUMNS)
    cases = [
        (
            "dup.csv",
            "VA,51,1,2012-06-01,year,2023-05-11,2023-08-10,,https://ericstates.org/who-we-are/,s1\n"
            "VA,51,1,2026-04-30,day,,,,https://ericstates.org/who-we-are/,dup\n",
            "Duplicate ERIC timeline primary key",
        ),
        (
            "overlap_open.csv",
            "VA,51,1,2012-06-01,year,,,,https://ericstates.org/who-we-are/,still open\n"
            "VA,51,2,2026-04-30,day,,,,https://ericstates.org/who-we-are/,rejoin\n",
            "Overlapping ERIC spells",
        ),
        (
            "overlap_eff_after_rejoin.csv",
            "LA,22,1,2014-01-01,year,2022-01-27,2022-11-09,2022-01-27,https://ericstates.org/who-we-are/,s1\n"
            "LA,22,2,2022-06-01,day,,,,https://ericstates.org/who-we-are/,early rejoin\n",
            "Overlapping ERIC spells",
        ),
        (
            "unknown_state.csv",
            "XX,99,1,2020-01-01,year,,,,https://ericstates.org/who-we-are/,bad state\n",
            "Invalid or unknown state_abbr",
        ),
        (
            "mismatched_fips.csv",
            "VA,51,1,2012-06-01,year,2023-05-11,2023-08-10,,https://ericstates.org/who-we-are/,s1\n"
            "VA,52,2,2026-04-30,day,,,,https://ericstates.org/who-we-are/,wrong fips\n",
            "Inconsistent state_fips",
        ),
        (
            "ann_after_eff.csv",
            "VA,51,1,2012-06-01,year,2023-09-01,2023-08-10,,https://ericstates.org/who-we-are/,bad\n",
            "exceeds exit_effective_date",
        ),
        (
            "op_after_eff.csv",
            "LA,22,1,2014-01-01,year,2022-01-27,2022-11-09,2022-12-01,https://ericstates.org/who-we-are/,bad\n",
            "exceeds exit_effective_date",
        ),
    ]
    for name, body, match in cases:
        p = tmp_path / name
        p.write_text(f"{header}\n{body}", encoding="utf-8")
        with pytest.raises(ValueError, match=match):
            load_eric_timeline(p)


def test_raw_ineligsource_eric_disagrees_with_audited_eric_membership_in_2024(
    tmp_path: Path,
) -> None:
    """Prove raw `ineligsource_eric` misclassifies 7 states in 2024 and join is idempotent."""
    # Exact 2024 raw Policy Survey telemetry for the 7 discrepant states + 2 controls.
    sample_2024 = [
        ("AL", "ALABAMA", 1),  # false positive (exited 2023)
        ("LA", "LOUISIANA", 1),  # false positive (suspended Jan 2022)
        ("WV", "WEST VIRGINIA", 1),  # false positive (exited Jun 2023)
        ("MS", "MISSISSIPPI", 1),  # false positive (never a member)
        ("IL", "ILLINOIS", 0),  # false negative (active member)
        ("MA", "MASSACHUSETTS", 0),  # false negative (active member)
        ("NJ", "NEW JERSEY", 0),  # false negative (active member)
        ("CO", "COLORADO", 1),  # true positive
        ("TX", "TEXAS", 0),  # true negative (exited 2023)
    ]
    raw_xlsx = _write_policy_xlsx(
        tmp_path / "eric_discrepancy_2024.xlsx",
        [
            _base_policy_row(Year=2024, STATE=st, STATE_FULL=full, ineligsource_eric=raw_val)
            for st, full, raw_val in sample_2024
        ],
    )
    df = clean_policy_survey(raw_path=raw_xlsx, out_path=None)

    false_positives = sorted(
        df.loc[
            (df["ineligsource_eric"] == 1) & (~df["eric_member_election_day"]), "State_Abbr"
        ].tolist()
    )
    false_negatives = sorted(
        df.loc[
            (df["ineligsource_eric"] == 0) & (df["eric_member_election_day"]), "State_Abbr"
        ].tolist()
    )
    assert false_positives == ["AL", "LA", "MS", "WV"]
    assert false_negatives == ["IL", "MA", "NJ"]

    # Re-joining with use_operational_exit=False replaces ERIC columns idempotently.
    bylaw_eric = derive_eric_cycle_membership(years=(2024,), use_operational_exit=False)
    rejoined = join_policy_and_eric(df, bylaw_eric)
    assert len(rejoined) == len(df)
    assert not any(c.endswith(("_x", "_y")) for c in rejoined.columns)
    la_row = rejoined[rejoined["State_Abbr"] == "LA"].iloc[0]
    assert la_row["eric_member_intercycle"] == "exited_mid_cycle"

    # join_policy_and_eric normalizes case/whitespace before duplicate checks & rejects nulls.
    with pytest.raises(ValueError, match="duplicate \\(Year, State_Abbr\\)"):
        join_policy_and_eric(pd.DataFrame({"Year": [2024, 2024], "State_Abbr": ["co", " CO "]}))
    with pytest.raises(ValueError, match="null State_Abbr"):
        join_policy_and_eric(pd.DataFrame({"Year": [2024], "State_Abbr": [None]}))
    with pytest.raises(ValueError, match="null Year"):
        join_policy_and_eric(pd.DataFrame({"Year": [None], "State_Abbr": ["CO"]}))


def test_policy_survey_cli_flags_delegate_correctly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, object]] = []
    fake_raw = tmp_path / "fake.xlsx"
    custom_raw_dir = tmp_path / "custom_raw"

    def fake_download(*, raw_dir: Path | None = None, offline: bool = False) -> Path:
        calls.append(("download", (raw_dir, offline)))
        return fake_raw

    def fake_clean(
        raw_path: Path | None = None,
        out_path: Path | None = None,
        *,
        raw_dir: Path | None = None,
    ) -> pd.DataFrame:
        calls.append(("clean", (raw_path, out_path, raw_dir)))
        return pd.DataFrame()

    monkeypatch.setattr("eavs.policy_survey.download_policy_survey", fake_download)
    monkeypatch.setattr("eavs.policy_survey.clean_policy_survey", fake_clean)

    policy_survey_main(["--download-only"])
    policy_survey_main(["--clean-only", "--raw-path", str(fake_raw), "--out-path", str(tmp_path)])
    policy_survey_main(
        [
            "--clean-only",
            "--raw-dir",
            str(custom_raw_dir),
            "--out-path",
            str(tmp_path / "c.parquet"),
        ]
    )
    policy_survey_main(["--raw-path", str(fake_raw), "--out-path", str(tmp_path / "local.parquet")])
    policy_survey_main(["--out-path", str(tmp_path / "out.parquet")])
    policy_survey_main(
        [
            "--skip-downloads",
            "--raw-dir",
            str(custom_raw_dir),
            "--out-path",
            str(tmp_path / "offline.parquet"),
        ]
    )
    policy_survey_main(["--skip-downloads", "--download-only", "--raw-dir", str(custom_raw_dir)])

    assert calls == [
        ("download", (None, False)),
        ("clean", (fake_raw, tmp_path, None)),
        ("clean", (None, tmp_path / "c.parquet", custom_raw_dir)),
        ("clean", (fake_raw, tmp_path / "local.parquet", None)),
        ("download", (None, False)),
        ("clean", (fake_raw, tmp_path / "out.parquet", None)),
        ("download", (custom_raw_dir, True)),
        ("clean", (fake_raw, tmp_path / "offline.parquet", custom_raw_dir)),
        ("download", (custom_raw_dir, True)),
    ]

    with pytest.raises(SystemExit):
        policy_survey_main(["--download-only", "--clean-only"])
    with pytest.raises(SystemExit):
        policy_survey_main(["--download-only", "--raw-path", str(fake_raw)])
    with pytest.raises(SystemExit):
        policy_survey_main(["--raw-path", str(fake_raw), "--raw-dir", str(custom_raw_dir)])
    with pytest.raises(SystemExit):
        policy_survey_main(["--skip-downloads", "--clean-only"])


def test_policy_survey_clean_sentinels_handles_mixed_object_columns() -> None:
    base = _base_policy_row(Year=2024, STATE="CO", STATE_FULL="COLORADO")
    row1 = {**base, "State_Abbr": "CO", "State_Full": "COLORADO"}
    row2 = {**base, "Year": 2022, "State_Abbr": "NV", "State_Full": "NEVADA"}
    df = pd.DataFrame([row1, row2])
    df["cure_deadline"] = pd.Series(["11/13/2024", -77], dtype=object)
    df["dropbox_quant"] = pd.Series([4, "VALID SKIP"], dtype=object)

    cleaned, ledger = policy_survey_mod._clean_policy_sentinels(df)
    assert cleaned["cure_deadline"].dtype == pd.ArrowDtype(pa.string())
    assert cleaned["cure_deadline"].iloc[0] == "11/13/2024"
    assert pd.isna(cleaned["cure_deadline"].iloc[1])
    assert cleaned["dropbox_quant"].dtype == pd.ArrowDtype(pa.int64())
    assert int(cleaned["dropbox_quant"].iloc[0]) == 4
    assert pd.isna(cleaned["dropbox_quant"].iloc[1])
    assert set(zip(ledger["State_Abbr"].tolist(), ledger["variable"].tolist(), strict=True)) >= {
        ("NV", "cure_deadline"),
        ("NV", "dropbox_quant"),
    }


@pytest.mark.network
def test_live_policy_survey_v2_download_clean_and_verify(tmp_path: Path) -> None:
    """Opt-in live verification against EAC Policy Survey v2.0 + optional EAVS timeseries."""
    raw_path = download_policy_survey(raw_dir=tmp_path / "raw")
    assert raw_path.exists()
    assert raw_path.stat().st_size == 927688

    out_path = tmp_path / "policy_survey.parquet"
    df = clean_policy_survey(raw_path=raw_path, out_path=out_path)
    sentinels = pd.read_parquet(tmp_path / "policy_survey_sentinels.parquet")

    # 503 rows (2008-2024; 56 jurisdictions per cycle except 55 in 2018 where MP is absent).
    assert len(df) == 503
    assert sorted(df["Year"].unique().tolist()) == [
        2008,
        2010,
        2012,
        2014,
        2016,
        2018,
        2020,
        2022,
        2024,
    ]
    assert not df.duplicated(subset=["Year", "State_Abbr"]).any()
    assert df.groupby("State_Abbr")["State_Full"].nunique().max() == 1
    assert df.loc[df["State_Abbr"] == "VI", "State_Full"].unique().tolist() == [
        "U.S. VIRGIN ISLANDS"
    ]

    # Zero surviving negative values; all 5 Policy Survey sentinels captured in ledger.
    for col in df.columns:
        if pd.api.types.is_numeric_dtype(df[col]) and not pd.api.types.is_bool_dtype(df[col]):
            assert not (df[col] < 0).fillna(False).any(), f"Negative remained in {col}"
    assert set(sentinels["sentinel_code"].unique().tolist()) == set(POLICY_SENTINELS.keys())

    # Exact 2024 3-tier self-reported autoreg and voter ID counts, and pre-2022 NA.
    d24 = df[df["Year"] == 2024]
    avr_2024 = d24["eac_selfreported_autoreg_tier"].value_counts(dropna=False).to_dict()
    assert avr_2024 == {"none": 24, "optout_avr": 23, "prompted_optinout_only": 9}
    assert df[df["Year"] < 2022]["eac_selfreported_autoreg_tier"].isna().all()
    assert d24["voter_id_policy"].value_counts(dropna=False).to_dict() == {
        "photo_id": 26,
        "none": 17,
        "non_photo_id": 13,
    }
    assert d24["has_voter_id"].value_counts(dropna=False).to_dict() == {True: 39, False: 17}
    assert df[df["Year"] < 2022]["voter_id_policy"].isna().all()

    # Exact 2024 ERIC membership count + 7 raw ineligsource_eric discrepancies.
    assert int(d24["eric_member_election_day"].sum()) == 25
    fp = sorted(
        d24.loc[
            (d24["ineligsource_eric"] == 1) & (~d24["eric_member_election_day"]), "State_Abbr"
        ].tolist()
    )
    fn = sorted(
        d24.loc[
            (d24["ineligsource_eric"] == 0) & (d24["eric_member_election_day"]), "State_Abbr"
        ].tolist()
    )
    assert fp == ["AL", "LA", "MS", "WV"]
    assert fn == ["IL", "MA", "NJ"]

    # Optional real-data join check against EAVS timeseries.parquet when available locally.
    ts_env = os.environ.get("EAVS_TIMESERIES_PARQUET")
    ts_path = Path(ts_env) if ts_env else CLEANED_DATA_DIR / "timeseries.parquet"
    if ts_path.exists():
        ts = pd.read_parquet(ts_path, columns=["Year", "State_Abbr"])
        ts_keys = ts[ts["Year"] >= 2008][["Year", "State_Abbr"]].drop_duplicates()
        joined = ts_keys.merge(
            df[["Year", "State_Abbr", "eac_selfreported_autoreg_tier", "eric_member_election_day"]],
            on=["Year", "State_Abbr"],
            how="left",
            indicator=True,
        )
        assert int((joined["_merge"] != "both").sum()) == 0
