"""Regression tests for PR #34: sentinels, missingness summary, schema gate, ZSTD Parquet."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pandera as pa
from pandera.io import from_yaml
import pyarrow.parquet as pq
import pytest

from eavs.clean_timeseries import clean_timeseries, load_column_mapping
from eavs.sentinels import clean_sentinels_and_summarize, extract_sentinel_ledger


def _write_raw_csv(path: Path, rows: list[dict[str, object]]) -> Path:
    cols = [c["raw_name"] for c in load_column_mapping("timeseries", "2.0")] + [
        "mail_rej_oth1_str",
        "reg_com",
    ]
    base = {c: 0 for c in cols} | {"mail_rej_oth1_str": None, "reg_com": None}
    pd.DataFrame([{**base, **r} for r in rows])[cols].to_csv(path, index=False)
    return path


def test_strips_sentinels_preserves_missingness_quarantines_anomalies_and_writes_zstd(
    tmp_path: Path,
) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw.csv",
        [
            {
                "FIPSCode": "0605300000",
                "Jurisdiction_Name": "MONTEREY",
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2004,
                "reg_rej": -99,
                "remov_convic": -88,
                "remov_novote": -77,
                "prov_oth": -66,
                "mail_rej_tot": -63584,
                "mail_rej_oth1_str": "-88",
                "reg_com": "ITEM NOT COVERED IN EAVS YEAR",
            },
            {
                "FIPSCode": "0600100000",
                "Jurisdiction_Name": "ALAMEDA",
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2024,
                "reg_rej": 1200,
                "mail_rej_tot": 3500,
                "mail_rej_oth1_str": "SUPERSEDING BALLOT ACCEPTED",
                "reg_com": "Reported from EMS",
            },
        ],
    )
    out = tmp_path / "timeseries.parquet"
    df = clean_timeseries(raw_path=raw, out_path=out)

    assert df["Year"].tolist() == [2004, 2024]
    assert int(df["reg_rej"].sum()) == 1200
    assert int(df["mail_rej_tot"].sum()) == 3500
    assert pd.isna(df.loc[0, "mail_rej_oth1_str"]) and pd.isna(df.loc[0, "reg_com"])
    assert df.loc[1, "reg_com"] == "Reported from EMS"

    miss = pd.read_parquet(tmp_path / "timeseries_missingness.parquet")
    assert int(miss.query("Year==2004 and variable=='reg_rej'")["not_available"].iloc[0]) == 1
    assert (
        int(miss.query("Year==2004 and variable=='mail_rej_tot'")["negative_anomaly"].iloc[0]) == 1
    )

    anom = pd.read_parquet(tmp_path / "timeseries_negative_anomalies.parquet")
    assert len(anom) == 1 and anom.loc[0, "raw_value"] == -63584.0

    rg = pq.ParquetFile(out).metadata.row_group(0)
    assert {rg.column(i).compression for i in range(rg.num_columns)} == {"ZSTD"}
    assert all(rg.column(i).is_stats_set for i in range(rg.num_columns))


def test_pandera_schema_rejects_negative_sentinels_and_zero_na_fips(tmp_path: Path) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw.csv",
        [
            {
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "reg_rej": 70,
            }
        ],
    )
    df = clean_timeseries(raw_path=raw, out_path=tmp_path / "out.parquet")
    schema = from_yaml(
        Path(__file__).resolve().parents[1] / "eavs" / "assets" / "timeseries_process_schema.yaml"
    )
    schema.validate(df)

    for col, bad_val in [("reg_rej", -99), ("FIPSCode", "0<NA>"), ("Year", 2023)]:
        bad = df.copy()
        bad.loc[0, col] = bad_val
        with pytest.raises(pa.errors.SchemaError):
            schema.validate(bad)


def test_preserves_jurisdiction_sentinel_ledger_tracks_all_numeric_and_cleans_text_variants(
    tmp_path: Path,
) -> None:
    cols = [c["raw_name"] for c in load_column_mapping("timeseries", "2.0")] + [
        "extra_numeric_metric",
        "mail_rej_oth1_str",
        "reg_com",
    ]
    base = {c: 0 for c in cols} | {
        "extra_numeric_metric": 0,
        "mail_rej_oth1_str": None,
        "reg_com": None,
    }
    rows = [
        {
            **base,
            "FIPSCode": "0500100000",
            "Jurisdiction_Name": "ARKANSAS COUNTY",
            "State_Full": "ARKANSAS",
            "State_Abbr": "AR",
            "Year": 2024,
            "reg_rej": -88,
            "extra_numeric_metric": -99,
            "mail_rej_oth1_str": "DNA (DATA NOT AVAILABLE)",
            "reg_com": "-88. -88",
        },
        {
            **base,
            "FIPSCode": "4903500000",
            "Jurisdiction_Name": "SALT LAKE COUNTY",
            "State_Full": "UTAH",
            "State_Abbr": "UT",
            "Year": 2024,
            "reg_rej": "Data not available",
            "remov_tot": "Does not apply",
            "mail_rej_oth1_str": "Does not apply; Valid skip",
            "reg_com": "SAME DAY REGISTRATION IS NOT AVAILABLE IN GEORGIA",
        },
    ]
    raw = tmp_path / "raw_variants.csv"
    pd.DataFrame(rows)[cols].to_csv(raw, index=False)

    out = tmp_path / "timeseries.parquet"
    df = clean_timeseries(raw_path=raw, out_path=out)

    # Variant/concatenated string sentinels are nulled; real comments survive.
    by_j = df.set_index("Jurisdiction_Name")
    assert pd.isna(by_j.loc["ARKANSAS COUNTY", "mail_rej_oth1_str"])
    assert pd.isna(by_j.loc["ARKANSAS COUNTY", "reg_com"])
    assert pd.isna(by_j.loc["SALT LAKE COUNTY", "mail_rej_oth1_str"])
    assert (
        by_j.loc["SALT LAKE COUNTY", "reg_com"]
        == "SAME DAY REGISTRATION IS NOT AVAILABLE IN GEORGIA"
    )

    # All numeric columns (including ones outside timeseries.yaml) appear in missingness summary,
    # and Title-Case text sentinels are classified (not pre-nulled into blank).
    miss = pd.read_parquet(tmp_path / "timeseries_missingness.parquet")
    assert (
        int(
            miss.query("State_Abbr=='AR' and variable=='extra_numeric_metric'")[
                "not_available"
            ].iloc[0]
        )
        == 1
    )
    ut_reg = miss.query("State_Abbr=='UT' and variable=='reg_rej'").iloc[0]
    assert int(ut_reg["not_available"]) == 1 and int(ut_reg["blank"]) == 0
    ut_rem = miss.query("State_Abbr=='UT' and variable=='remov_tot'").iloc[0]
    assert int(ut_rem["not_applicable"]) == 1 and int(ut_rem["blank"]) == 0

    # Sparse jurisdiction-level sentinel ledger preserves exact -88 vs -99 codes downstream.
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")
    ar_code = int(ledger.query("State_Abbr=='AR' and variable=='reg_rej'")["sentinel_code"].iloc[0])
    ut_code = int(ledger.query("State_Abbr=='UT' and variable=='reg_rej'")["sentinel_code"].iloc[0])
    assert ar_code == -88 and ut_code == -99
    assert "eavs_row_id" in ledger.columns and ledger["eavs_row_id"].notna().all()
    assert set(ledger["eavs_row_id"]).issubset(set(df["eavs_row_id"]))


def test_eavs_row_id_disambiguates_duplicates_across_timeseries_and_sidecars(
    tmp_path: Path,
) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw_dups.csv",
        [
            {
                "FIPSCode": None,
                "Jurisdiction_Name": "APPLETON",
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2004,
                "reg_rej": -99,
                "mail_rej_tot": -500,
            },
            {
                "FIPSCode": None,
                "Jurisdiction_Name": "APPLETON",
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2004,
                "reg_rej": 42,
                "mail_rej_tot": 10,
            },
            {
                "FIPSCode": "33007",
                "Jurisdiction_Name": "THOMPSON & MESERVE'S PURCHASE 00",
                "State_Full": "NEW HAMPSHIRE",
                "State_Abbr": "NH",
                "Year": 2012,
                "reg_rej": -88,
            },
            {
                "FIPSCode": "33007",
                "Jurisdiction_Name": "THOMPSON & MESERVE'S PURCHASE 00",
                "State_Full": "NEW HAMPSHIRE",
                "State_Abbr": "NH",
                "Year": 2012,
                "reg_rej": 0,
            },
        ],
    )
    out = tmp_path / "timeseries.parquet"
    df = clean_timeseries(raw_path=raw, out_path=out)
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")
    anomalies = pd.read_parquet(tmp_path / "timeseries_negative_anomalies.parquet")

    assert df.columns[0] == "eavs_row_id"
    assert df["eavs_row_id"].notna().all() and df["eavs_row_id"].is_unique
    assert set(df["eavs_row_id"]) == {
        "2004|WI|NA|APPLETON|1",
        "2004|WI|NA|APPLETON|2",
        "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|1",
        "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|2",
    }

    # Row |1 had the sentinel (-99) & anomaly (-500); row |2 kept valid counts after mergesort.
    by_id = df.set_index("eavs_row_id")
    assert pd.isna(by_id.loc["2004|WI|NA|APPLETON|1", "reg_rej"])
    assert int(by_id.loc["2004|WI|NA|APPLETON|2", "reg_rej"]) == 42
    assert set(ledger["eavs_row_id"]) == {
        "2004|WI|NA|APPLETON|1",
        "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|1",
    }
    assert anomalies["eavs_row_id"].tolist() == ["2004|WI|NA|APPLETON|1"]

    # Pandera schema enforces non-null, pattern-valid, unique eavs_row_id.
    schema = from_yaml(
        Path(__file__).resolve().parents[1] / "eavs" / "assets" / "timeseries_process_schema.yaml"
    )
    schema.validate(df)

    dup_id_df = df.copy()
    dup_id_df.loc[1, "eavs_row_id"] = dup_id_df.loc[0, "eavs_row_id"]
    with pytest.raises(pa.errors.SchemaError):
        schema.validate(dup_id_df)

    for bad_id in ("NOT_A_VALID_ID", "2004|WI|NA|EXTRA|PIPE|1"):
        bad_fmt_df = df.copy()
        bad_fmt_df.loc[0, "eavs_row_id"] = bad_id
        with pytest.raises(pa.errors.SchemaError):
            schema.validate(bad_fmt_df)


def test_sentinels_helpers_remain_backwards_compatible_without_eavs_row_id() -> None:
    df = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["AL"],
            "FIPSCode": ["0100100000"],
            "Jurisdiction_Name": ["AUTAUGA"],
            "reg_rej": [-99],
            "mail_rej_tot": [-500],
        }
    )
    ledger = extract_sentinel_ledger(df)
    _, _, anomalies = clean_sentinels_and_summarize(df)
    assert "eavs_row_id" in ledger.columns and ledger["eavs_row_id"].isna().all()
    assert "eavs_row_id" in anomalies.columns and anomalies["eavs_row_id"].isna().all()


def test_pr6a_uocava_curing_and_dropbox_columns_clean_and_validate(tmp_path: Path) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw_pr6a.csv",
        [
            {
                "FIPSCode": "0600100000",
                "Jurisdiction_Name": "ALAMEDA",
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2008,
                "trans_tot": 125.5,
                "retrn_tot": 100.5,
                "count_tot": 95.5,
                "rej_tot": 5.0,
                "fwab_rec_tot": 12.5,
                "fwab_count_tot": 10.5,
                "mail_cure_tot": -66,
                "dropbox_tot": -66,
            },
            {
                "FIPSCode": "0605300000",
                "Jurisdiction_Name": "MONTEREY",
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2024,
                "trans_tot": 0,
                "retrn_tot": -77,
                "count_tot": -77,
                "rej_tot": -77,
                "mail_cure_tot": 200,
                "mail_cure_count": 150,
                "mail_cure_rej": 50,
                "dropbox_tot": 18,
                "mail_ret_dropbox_tot": -99,
            },
        ],
    )
    out = tmp_path / "timeseries.parquet"
    df = clean_timeseries(raw_path=raw, out_path=out)
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")

    assert float(df.loc[0, "trans_tot"]) == pytest.approx(125.5)
    assert float(df.loc[0, "fwab_rec_tot"]) == pytest.approx(12.5)
    assert pd.isna(df.loc[0, "mail_cure_tot"])
    assert pd.isna(df.loc[1, "retrn_tot"])
    assert pd.isna(df.loc[1, "mail_ret_dropbox_tot"])

    ledger_codes = {
        (int(r.Year), r.variable): int(r.sentinel_code) for r in ledger.itertuples(index=False)
    }
    assert ledger_codes[(2008, "mail_cure_tot")] == -66
    assert ledger_codes[(2008, "dropbox_tot")] == -66
    assert ledger_codes[(2024, "retrn_tot")] == -77
    assert ledger_codes[(2024, "mail_ret_dropbox_tot")] == -99

    schema = from_yaml(
        Path(__file__).resolve().parents[1] / "eavs" / "assets" / "timeseries_process_schema.yaml"
    )
    for col in ("trans_tot", "mail_cure_tot", "dropbox_tot"):
        bad = df.copy()
        bad.loc[1, col] = -1
        with pytest.raises(pa.errors.SchemaError):
            schema.validate(bad)


def test_pr6b_notices_sdr_pollworker_and_equipment_columns_clean_and_validate(
    tmp_path: Path,
) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw_pr6b.csv",
        [
            {
                "FIPSCode": "2200100000",
                "Jurisdiction_Name": "ACADIA PARISH",
                "State_Full": "LOUISIANA",
                "State_Abbr": "LA",
                "Year": 2008,
                "pworker_tot": 245.5,
                "pworker_recruit": "Somewhat difficult; Very difficult",
                "drenovvpat_use": 1,
                "epb_use": -66,
                "confnotc_update": -66,
                "sdr_tot": -88,
            },
            {
                "FIPSCode": "4820100000",
                "Jurisdiction_Name": "HARRIS COUNTY",
                "State_Full": "TEXAS",
                "State_Abbr": "TX",
                "Year": 2024,
                "confnotc_tot": 50_000,
                "confnotc_udeliv": 3_000,
                "confnotc_unret": 25_000,
                "confnotc_update": 5_000,
                "confrsn_moved": 20_000,
                "sdr_tot": -88,
                "pworker_tot": 9_000.0,
                "pworker_recruit": "ITEM NOT COVERED IN EAVS YEAR",
                "drenovvpat_use": 0,
                "epb_use": 1,
            },
        ],
    )
    out = tmp_path / "timeseries.parquet"
    df = clean_timeseries(raw_path=raw, out_path=out)
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")

    assert float(df.loc[0, "pworker_tot"]) == pytest.approx(245.5)
    assert df.loc[0, "pworker_recruit"] == "Somewhat difficult; Very difficult"
    assert pd.isna(df.loc[1, "pworker_recruit"])
    assert int(df.loc[0, "drenovvpat_use"]) == 1
    assert pd.isna(df.loc[0, "epb_use"])
    assert int(df.loc[1, "epb_use"]) == 1

    ledger_codes = {
        (int(r.Year), r.State_Abbr, r.variable): int(r.sentinel_code)
        for r in ledger.itertuples(index=False)
    }
    assert ledger_codes[(2008, "LA", "epb_use")] == -66
    assert ledger_codes[(2008, "LA", "confnotc_update")] == -66
    assert ledger_codes[(2024, "TX", "sdr_tot")] == -88

    schema = from_yaml(
        Path(__file__).resolve().parents[1] / "eavs" / "assets" / "timeseries_process_schema.yaml"
    )
    # Binary indicators reject >1; confnotc_tot/udeliv/unret and sdr_tot reject negatives.
    for col, bad_val in (
        ("drenovvpat_use", 2),
        ("epb_use", 2),
        ("sdr_tot", -1),
        ("confnotc_tot", -1),
        ("confnotc_udeliv", -1),
        ("confnotc_unret", -1),
    ):
        bad = df.copy()
        bad.loc[1, col] = bad_val
        with pytest.raises(pa.errors.SchemaError):
            schema.validate(bad)
