"""Regression tests for PR #34: sentinels, missingness summary, schema gate, ZSTD Parquet."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pandera as pa
from pandera.io import from_yaml
import pyarrow as pyarrow
import pyarrow.parquet as pq
import pytest

import eavs.clean_timeseries as clean_timeseries_mod
from eavs.clean_timeseries import (
    clean_timeseries,
    load_column_mapping,
)
from eavs.clean_timeseries import (
    main as clean_timeseries_main,
)
from eavs.sentinels import (
    CORE_RATE_COLUMNS,
    SENTINEL_MATRIX_KEY_COLUMNS,
    _parse_string_sentinel_code,
    clean_sentinels_and_summarize,
    combine_multi_slot_sentinels,
    extract_sentinel_ledger,
    filter_sentinel_ledger_by_years,
    load_sentinel_ledger,
    resolve_sentinel_ledger,
    sentinel_series_for_column,
)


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

    # Wide int8 sentinel matrix preserves exact -88 vs -99 codes across ALL sentinel-bearing cols.
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")
    assert len(ledger) == len(df)
    assert ledger["reg_rej"].dtype == pd.ArrowDtype(pyarrow.int8())
    assert ledger["extra_numeric_metric"].dtype == pd.ArrowDtype(pyarrow.int8())
    by_st = ledger.set_index("State_Abbr")
    assert int(by_st.loc["AR", "reg_rej"]) == -88
    assert int(by_st.loc["UT", "reg_rej"]) == -99
    assert int(by_st.loc["AR", "extra_numeric_metric"]) == -99
    assert int(by_st.loc["UT", "remov_tot"]) == -88
    assert "eavs_row_id" in ledger.columns and ledger["eavs_row_id"].notna().all()
    assert ledger["eavs_row_id"].tolist() == df["eavs_row_id"].tolist()


@pytest.mark.usefixtures("no_moved_rows")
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
    assert ledger["eavs_row_id"].tolist() == df["eavs_row_id"].tolist()
    sent_by_id = ledger.set_index("eavs_row_id")
    assert int(sent_by_id.loc["2004|WI|NA|APPLETON|1", "reg_rej"]) == -99
    assert pd.isna(sent_by_id.loc["2004|WI|NA|APPLETON|2", "reg_rej"])
    assert int(sent_by_id.loc["2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|1", "reg_rej"]) == -88
    assert pd.isna(sent_by_id.loc["2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|2", "reg_rej"])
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
    _, _, anomalies, sent_matrix = clean_sentinels_and_summarize(df)
    pd.testing.assert_frame_equal(ledger, sent_matrix)
    assert "eavs_row_id" in ledger.columns and ledger["eavs_row_id"].isna().all()
    assert int(ledger["reg_rej"].iloc[0]) == -99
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

    assert ledger["eavs_row_id"].tolist() == df["eavs_row_id"].tolist()
    by_yr = ledger.set_index("Year")
    assert int(by_yr.loc[2008, "mail_cure_tot"]) == -66
    assert int(by_yr.loc[2008, "dropbox_tot"]) == -66
    assert int(by_yr.loc[2024, "retrn_tot"]) == -77
    assert int(by_yr.loc[2024, "mail_ret_dropbox_tot"]) == -99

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

    by_st = ledger.set_index(["Year", "State_Abbr"])
    assert int(by_st.loc[(2008, "LA"), "epb_use"]) == -66
    assert int(by_st.loc[(2008, "LA"), "confnotc_update"]) == -66
    assert int(by_st.loc[(2024, "TX"), "sdr_tot"]) == -88
    assert int(by_st.loc[(2024, "TX"), "pworker_recruit"]) == -66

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


def test_sentinel_ledger_captures_all_11_regrej_channel_columns(tmp_path: Path) -> None:
    expected_regrej = (
        "regrej_mail",
        "regrej_inpers",
        "regrej_online",
        "regrej_automatic",
        "regrej_dmv",
        "regrej_nvra",
        "regrej_stagncy",
        "regrej_recruit",
        "regrej_nonnvra",
        "regrej_drives",
        "regrej_polls",
    )
    # CORE_RATE_COLUMNS retains its core audit semantics without inflating variables_audited.
    assert set(expected_regrej).isdisjoint(set(CORE_RATE_COLUMNS))

    row: dict[str, object] = {
        "FIPSCode": "0600100000",
        "Jurisdiction_Name": "ALAMEDA",
        "State_Full": "CALIFORNIA",
        "State_Abbr": "CA",
        "Year": 2024,
    }
    sentinel_cycle = (-99, -88, -77, -66)
    for idx, col in enumerate(expected_regrej):
        row[col] = sentinel_cycle[idx % len(sentinel_cycle)]

    raw = _write_raw_csv(tmp_path / "raw_regrej.csv", [row])
    out = tmp_path / "timeseries.parquet"
    df = clean_timeseries(raw_path=raw, out_path=out)
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")

    for idx, col in enumerate(expected_regrej):
        assert pd.isna(df.loc[0, col])
        assert col in ledger.columns
        assert ledger[col].dtype == pd.ArrowDtype(pyarrow.int8())
        assert int(ledger.loc[0, col]) == sentinel_cycle[idx % len(sentinel_cycle)]


def test_sentinels_fractional_large_float_string_column_does_not_truncate_or_crash() -> None:
    df = pd.DataFrame(
        {
            "Year": pd.Series([2024, 2024, 2024], dtype=pd.ArrowDtype(pyarrow.int64())),
            "State_Abbr": pd.Series(["CA", "CA", "CA"], dtype=pd.ArrowDtype(pyarrow.string())),
            "metric_str": pd.Series(
                ["100000.5", "-99", "10000.05"], dtype=pd.ArrowDtype(pyarrow.string())
            ),
        }
    )
    cleaned, missingness, anomalies, _ = clean_sentinels_and_summarize(
        df, numeric_hint_cols=["metric_str"]
    )
    assert cleaned["metric_str"].dtype == pd.ArrowDtype(pyarrow.float64())
    assert float(cleaned["metric_str"].iloc[0]) == pytest.approx(100_000.5)
    assert pd.isna(cleaned["metric_str"].iloc[1])
    assert float(cleaned["metric_str"].iloc[2]) == pytest.approx(10_000.05)
    assert int(missingness["not_available"].iloc[0]) == 1
    assert anomalies.empty


def test_sentinels_null_year_grouping_arrow_empty_returns_and_bare_dna() -> None:
    # Null Year / State_Abbr rows group cleanly without TypeError, and bare "DNA" is nulled
    # while genuine prose containing "DNA" survives.
    df = pd.DataFrame(
        {
            "Year": pd.Series([2024, pd.NA, pd.NA], dtype=pd.ArrowDtype(pyarrow.int64())),
            "State_Abbr": pd.Series(["AL", "AL", pd.NA], dtype=pd.ArrowDtype(pyarrow.string())),
            "reg_rej": pd.Series([10, -99, 5], dtype=pd.ArrowDtype(pyarrow.int64())),
            "reg_com": pd.Series(
                ["DNA", "dna; N/A", "DNA testing required"],
                dtype=pd.ArrowDtype(pyarrow.string()),
            ),
        }
    )
    cleaned, missingness, anomalies, _ = clean_sentinels_and_summarize(df)
    assert len(missingness) == 3
    assert missingness["Year"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert missingness["State_Abbr"].dtype == pd.ArrowDtype(pyarrow.string())
    assert missingness["Year"].isna().sum() == 2
    assert pd.isna(cleaned["reg_com"].iloc[0])
    assert pd.isna(cleaned["reg_com"].iloc[1])
    assert cleaned["reg_com"].iloc[2] == "DNA testing required"

    # Zero-sentinel input produces wide matrix with only the 5 typed key columns (0 data cols).
    clean_no_sent = pd.DataFrame(
        {
            "eavs_row_id": pd.Series(["2024|AL|0100100000|AUTAUGA|1"], dtype="string"),
            "reg_rej": pd.Series([10], dtype=pd.ArrowDtype(pyarrow.int64())),
        }
    )
    no_sent_matrix = extract_sentinel_ledger(clean_no_sent)
    _, empty_miss, empty_anom, no_sent_single = clean_sentinels_and_summarize(clean_no_sent)
    pd.testing.assert_frame_equal(no_sent_matrix, no_sent_single)
    assert tuple(no_sent_matrix.columns) == SENTINEL_MATRIX_KEY_COLUMNS
    assert len(no_sent_matrix) == 1
    assert no_sent_matrix["eavs_row_id"].dtype == pd.ArrowDtype(pyarrow.string())
    assert no_sent_matrix["Year"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert extract_sentinel_ledger(clean_no_sent.iloc[:0]).empty
    assert empty_miss.empty
    assert empty_miss["Year"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert empty_miss["State_Abbr"].dtype == pd.ArrowDtype(pyarrow.string())
    assert empty_miss["reported"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert empty_anom.empty
    assert empty_anom["eavs_row_id"].dtype == pd.ArrowDtype(pyarrow.string())
    assert empty_anom["Year"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert empty_anom["raw_value"].dtype == pd.ArrowDtype(pyarrow.float64())
    assert anomalies["raw_value"].dtype == pd.ArrowDtype(pyarrow.float64())


def test_sentinel_ledger_captures_in_person_turnout_columns_without_changing_core_rates(
    tmp_path: Path,
) -> None:
    assert {"turnout_ed", "turnout_ev"}.isdisjoint(set(CORE_RATE_COLUMNS))
    assert len(CORE_RATE_COLUMNS) == 42

    direct_df = pd.DataFrame(
        {
            "eavs_row_id": ["2024|OR|4105100000|MULTNOMAH|1", "2024|AL|0100100000|AUTAUGA|1"],
            "Year": [2024, 2024],
            "State_Abbr": ["OR", "AL"],
            "FIPSCode": ["4105100000", "0100100000"],
            "Jurisdiction_Name": ["MULTNOMAH", "AUTAUGA"],
            "turnout_ed": [-88, -99],
            "turnout_ev": [-99, -88],
        }
    )
    direct_ledger = extract_sentinel_ledger(direct_df)
    by_st = direct_ledger.set_index("State_Abbr")
    assert int(by_st.loc["OR", "turnout_ed"]) == -88
    assert int(by_st.loc["OR", "turnout_ev"]) == -99
    assert int(by_st.loc["AL", "turnout_ed"]) == -99
    assert int(by_st.loc["AL", "turnout_ev"]) == -88

    # Verify clean_timeseries also writes turnout_ed/turnout_ev sentinels to sidecar Parquet.
    raw = _write_raw_csv(
        tmp_path / "raw_inperson.csv",
        [
            {
                "FIPSCode": "4105100000",
                "Jurisdiction_Name": "MULTNOMAH",
                "State_Full": "OREGON",
                "State_Abbr": "OR",
                "Year": 2024,
                "turnout_ed": -88,
                "turnout_ev": -99,
            }
        ],
    )
    out = tmp_path / "timeseries.parquet"
    cleaned = clean_timeseries(raw_path=raw, out_path=out)
    assert pd.isna(cleaned.loc[0, "turnout_ed"]) and pd.isna(cleaned.loc[0, "turnout_ev"])
    ledger = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")
    assert int(ledger.loc[0, "turnout_ed"]) == -88
    assert int(ledger.loc[0, "turnout_ev"]) == -99


def test_clean_timeseries_cli_help_and_args_delegate(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert not hasattr(clean_timeseries_mod, "PARQUET_KWARGS")
    calls: list[tuple[Path | None, Path | None]] = []

    def fake_clean(raw_path: Path | None = None, out_path: Path | None = None) -> pd.DataFrame:
        calls.append((raw_path, out_path))
        return pd.DataFrame()

    monkeypatch.setattr("eavs.clean_timeseries.clean_timeseries", fake_clean)

    with pytest.raises(SystemExit) as exc_info:
        clean_timeseries_main(["--help"])
    assert exc_info.value.code == 0
    assert calls == []

    raw_p = tmp_path / "in.xlsx"
    out_p = tmp_path / "out.parquet"
    clean_timeseries_main(["--raw-path", str(raw_p), "--out-path", str(out_p)])
    assert calls == [(raw_p, out_p)]


def test_sentinels_classify_dna_and_na_in_numeric_hint_and_handle_mixed_object_strings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    df = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|CA|0600100000|ALAMEDA|1",
                "2024|CA|0605300000|MONTEREY|1",
                "2024|CA|0607500000|SAN FRANCISCO|1",
                "2024|CA|0603700000|LOS ANGELES|1",
                "2024|CA|0607300000|SAN DIEGO|1",
            ],
            "Year": pd.Series([2024] * 5, dtype=pd.ArrowDtype(pyarrow.int64())),
            "State_Abbr": pd.Series(["CA"] * 5, dtype=pd.ArrowDtype(pyarrow.string())),
            "FIPSCode": pd.Series(
                ["0600100000", "0605300000", "0607500000", "0603700000", "0607300000"],
                dtype=pd.ArrowDtype(pyarrow.string()),
            ),
            "Jurisdiction_Name": pd.Series(
                ["ALAMEDA", "MONTEREY", "SAN FRANCISCO", "LOS ANGELES", "SAN DIEGO"],
                dtype=pd.ArrowDtype(pyarrow.string()),
            ),
            # String-typed numeric column with uppercase/lowercase DNA and N/A tokens.
            "reg_rej": pd.Series(
                ["DNA", "dna", "N/A", " n/a ", "42"],
                dtype=pd.ArrowDtype(pyarrow.string()),
            ),
            # Mixed-type object column (strings + negative int sentinel + None) must not crash.
            "reg_com": pd.Series(["Reported", -88, None, "Reported", -99], dtype=object),
        }
    )

    ledger = extract_sentinel_ledger(df, columns=["reg_rej"])
    cleaned, missingness, anomalies, full_matrix = clean_sentinels_and_summarize(
        df, numeric_hint_cols=["reg_rej"]
    )

    assert anomalies.empty
    assert cleaned["reg_rej"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert cleaned["reg_rej"].iloc[:4].isna().all()
    assert int(cleaned["reg_rej"].iloc[4]) == 42

    reg_miss = missingness.query("variable == 'reg_rej'").iloc[0]
    assert int(reg_miss["not_available"]) == 2
    assert int(reg_miss["not_applicable"]) == 2
    assert int(reg_miss["reported"]) == 1
    assert int(reg_miss["blank"]) == 0

    assert ledger["reg_rej"].dtype == pd.ArrowDtype(pyarrow.int8())
    by_j = ledger.set_index("Jurisdiction_Name")
    assert int(by_j.loc["ALAMEDA", "reg_rej"]) == -99
    assert int(by_j.loc["MONTEREY", "reg_rej"]) == -99
    assert int(by_j.loc["SAN FRANCISCO", "reg_rej"]) == -88
    assert int(by_j.loc["LOS ANGELES", "reg_rej"]) == -88
    assert pd.isna(by_j.loc["SAN DIEGO", "reg_rej"])
    # Single-pass matrix captures string-column sentinels as well (-88/-99 on reg_com).
    assert int(full_matrix.set_index("Jurisdiction_Name").loc["MONTEREY", "reg_com"]) == -88
    assert int(full_matrix.set_index("Jurisdiction_Name").loc["SAN DIEGO", "reg_com"]) == -99

    # Mixed-type object string column converted cleanly via to_arrow_string without ArrowTypeError.
    assert cleaned["reg_com"].dtype == pd.ArrowDtype(pyarrow.string())
    assert cleaned["reg_com"].iloc[0] == "Reported"
    assert pd.isna(cleaned["reg_com"].iloc[1])
    assert pd.isna(cleaned["reg_com"].iloc[2])
    assert cleaned["reg_com"].iloc[3] == "Reported"
    assert pd.isna(cleaned["reg_com"].iloc[4])

    # Legacy list-format column mapping YAML is rejected cleanly (dead branch removed).
    legacy_dir = tmp_path / "legacy_maps"
    legacy_dir.mkdir()
    (legacy_dir / "legacy.yaml").write_text(
        "- version: '2.0'\n  columns:\n    - raw_name: Year\n      dtype: int64\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(clean_timeseries_mod, "COLUMN_METADATA_DIR", legacy_dir)
    with pytest.raises(RuntimeError, match="contains no entry for version"):
        load_column_mapping("legacy", "2.0")


def test_sentinel_ledger_captures_fpca_tot_and_canonical_readers_live_in_sentinels(
    tmp_path: Path,
) -> None:
    assert "fpca_tot" not in set(CORE_RATE_COLUMNS)
    assert len(CORE_RATE_COLUMNS) == 42

    raw = _write_raw_csv(
        tmp_path / "raw_fpca.csv",
        [
            {
                "FIPSCode": "3001300000",
                "Jurisdiction_Name": "CASCADE",
                "State_Full": "MONTANA",
                "State_Abbr": "MT",
                "Year": 2022,
                "fpca_tot": -99,
                "fpca_rej_tot": -77,
            }
        ],
    )
    out = tmp_path / "timeseries.parquet"
    cleaned = clean_timeseries(raw_path=raw, out_path=out)
    assert pd.isna(cleaned.loc[0, "fpca_tot"])

    ledger_path = tmp_path / "timeseries_sentinels.parquet"
    loaded = load_sentinel_ledger(ledger_path)
    resolved = resolve_sentinel_ledger(out)
    pd.testing.assert_frame_equal(loaded, resolved)
    assert int(resolved.loc[0, "fpca_tot"]) == -99
    assert int(resolved.loc[0, "fpca_rej_tot"]) == -77
    fpca_sent = sentinel_series_for_column(cleaned, "fpca_tot", sentinels=resolved)
    assert fpca_sent.tolist() == [-99.0]


def test_coerce_arrow_int_rejects_fractional_and_infinite_float_series() -> None:
    """R5-2 P1-1: _coerce_arrow_int fails closed on fractional/infinite float Series."""
    from eavs.io import apply_arrow_schema

    schema = pyarrow.schema([("n", pyarrow.int64())])

    # Exact integer float Series (numpy float64, pandas Float64, Arrow float64) and all-NaN succeed.
    for series in (
        pd.Series([1.0, 2.0, np.nan], dtype="float64"),
        pd.Series([1.0, 2.0, pd.NA], dtype="Float64"),
        pd.Series([1.0, 2.0, pd.NA], dtype=pd.ArrowDtype(pyarrow.float64())),
    ):
        out = apply_arrow_schema(pd.DataFrame({"n": series}), schema)
        assert out["n"].dtype == pd.ArrowDtype(pyarrow.int64())
        assert int(out["n"].iloc[0]) == 1
        assert int(out["n"].iloc[1]) == 2
        assert pd.isna(out["n"].iloc[2])

    all_na = apply_arrow_schema(
        pd.DataFrame({"n": pd.Series([np.nan, np.nan], dtype="float64")}), schema
    )
    assert all_na["n"].dtype == pd.ArrowDtype(pyarrow.int64())
    assert all_na["n"].isna().all()

    # Fractional floats, +/-inf, and float64 >= 2^53 (float OR object/string) fail closed.
    for bad_series in (
        pd.Series([1.5, 2.0, np.nan], dtype="float64"),
        pd.Series([1.5, 2.0, pd.NA], dtype="Float64"),
        pd.Series([1.5, 2.0, pd.NA], dtype=pd.ArrowDtype(pyarrow.float64())),
        pd.Series([np.inf, 2.0, np.nan], dtype="float64"),
        pd.Series([-np.inf, 2.0, np.nan], dtype="float64"),
        pd.Series([float(1 << 53), 2.0], dtype="float64"),
        pd.Series([float(1 << 53), None], dtype=object),
        pd.Series(["9007199254740992.0", None], dtype=object),
        pd.Series(["-9007199254740992.0", None], dtype=pd.ArrowDtype(pyarrow.string())),
    ):
        with pytest.raises(TypeError, match="non-equivalent float"):
            apply_arrow_schema(pd.DataFrame({"n": bad_series}), schema)

    # parse_nonneg_int rejects numpy.bool_ identically to Python bool, and rejects float >= 2^53.
    from eavs.io import parse_nonneg_int

    assert parse_nonneg_int(np.bool_(True)) is None
    assert parse_nonneg_int(np.bool_(False)) is None
    assert parse_nonneg_int(float(1 << 53)) is None
    with pytest.raises(ValueError, match="Missing integer"):
        parse_nonneg_int(np.bool_(True), field_name="flag")
    with pytest.raises(ValueError, match="Non-integer value"):
        parse_nonneg_int(float(1 << 53), field_name="big")


def test_r6_wide_sentinel_matrix_lossless_confrsn_text_parity_and_multi_slot(
    tmp_path: Path,
) -> None:
    """R6 Root Cause 1: lossless wide int8 matrix, text sentinel parity, and multi-slot merge."""
    assert len(CORE_RATE_COLUMNS) == 42

    # 1. Text sentinels work identically in sentinel_series_for_column with OR without a ledger.
    raw_text_df = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|AL|0100100000|A|1",
                "2024|NH|3300100000|B|1",
                "2024|GA|1300100000|C|1",
                "2024|GA|1300300000|D|1",
                "2024|GA|1300500000|E|1",
                "2024|GA|1300700000|F|1",
            ],
            "Year": [2024] * 6,
            "State_Abbr": ["AL", "NH", "GA", "GA", "GA", "GA"],
            "FIPSCode": [
                "0100100000",
                "3300100000",
                "1300100000",
                "1300300000",
                "1300500000",
                "1300700000",
            ],
            "Jurisdiction_Name": ["A", "B", "C", "D", "E", "F"],
            "confrsn_undeliv": [
                "Data not available",
                "Does not apply",
                "Valid skip",
                "Item not covered in EAVS year",
                "-99999",
                "42",
            ],
            # Arbitrary column outside any historical whitelist is STILL captured losslessly!
            "unlisted_custom_metric": [-99, -88, 5, 10, -77, -66],
        }
    )
    direct_sent = sentinel_series_for_column(
        raw_text_df, "confrsn_undeliv", raw_series=raw_text_df["confrsn_undeliv"]
    )
    assert direct_sent.iloc[:5].tolist() == [-99.0, -88.0, -77.0, -66.0, -99.0]
    assert pd.isna(direct_sent.iloc[5])

    cleaned, miss, anom, wide_matrix = clean_sentinels_and_summarize(
        raw_text_df, numeric_hint_cols=["confrsn_undeliv"]
    )
    assert anom.empty
    assert "unlisted_custom_metric" in wide_matrix.columns
    assert wide_matrix["confrsn_undeliv"].dtype == pd.ArrowDtype(pyarrow.int8())
    assert wide_matrix["unlisted_custom_metric"].dtype == pd.ArrowDtype(pyarrow.int8())
    from_matrix = sentinel_series_for_column(
        cleaned, "confrsn_undeliv", raw_series=cleaned["confrsn_undeliv"], sentinels=wide_matrix
    )
    pd.testing.assert_series_equal(direct_sent, from_matrix)

    # Subset / reordered lookup aligns via eavs_row_id cleanly; missing column returns all-NA.
    sub_reordered = cleaned.iloc[[4, 1, 0]].copy()
    sub_sent = sentinel_series_for_column(sub_reordered, "confrsn_undeliv", sentinels=wide_matrix)
    assert sub_sent.tolist() == [-99.0, -88.0, -99.0]
    assert (
        sentinel_series_for_column(cleaned, "no_sentinels_col", sentinels=wide_matrix).isna().all()
    )

    # Retired legacy long-format sentinel ledgers fail closed in v0.3.0.
    legacy_long = pd.DataFrame(
        {
            "eavs_row_id": ["2024|AL|0100100000|A|1", "2024|NH|3300100000|B|1"],
            "Year": [2024, 2024],
            "State_Abbr": ["AL", "NH"],
            "FIPSCode": ["0100100000", "3300100000"],
            "Jurisdiction_Name": ["A", "B"],
            "variable": ["confrsn_undeliv", "confrsn_undeliv"],
            "sentinel_code": [-99, -88],
        }
    )
    with pytest.raises(ValueError, match="retired"):
        sentinel_series_for_column(cleaned, "confrsn_undeliv", sentinels=legacy_long)
    with pytest.raises(ValueError, match="retired"):
        sentinel_series_for_column(cleaned, "confrsn_undeliv", sentinels=legacy_long.iloc[:0])

    # 2. combine_multi_slot_sentinels precedence: -99 > (-88 w/ -77/-66) > (-77 w/ -66) > NaN.
    vals = pd.Series([pd.NA, pd.NA, pd.NA, pd.NA, pd.NA, 5.0], dtype="Float64")
    s1 = pd.Series([-99.0, -88.0, -77.0, -88.0, -66.0, -99.0])
    s2 = pd.Series([-88.0, -77.0, -77.0, np.nan, -66.0, -88.0])
    s3 = pd.Series([-66.0, -66.0, -66.0, -66.0, -66.0, -66.0])
    comb = combine_multi_slot_sentinels([s1, s2, s3], vals)
    assert comb.iloc[0] == -99.0
    assert comb.iloc[1] == -88.0
    assert comb.iloc[2] == -77.0
    assert pd.isna(comb.iloc[3])
    assert pd.isna(comb.iloc[4])
    assert pd.isna(comb.iloc[5])

    # 3. clean_timeseries persists all 14 confrsn_* + arbitrary columns in wide int8 matrix.
    raw_csv = _write_raw_csv(
        tmp_path / "raw_confrsn.csv",
        [
            {
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "confrsn_undeliv": -99,
                "confrsn_moved": -88,
                "confrsn_oth1": -99,
                "confrsn_oth2": -77,
                "confrsn_oth3": -77,
            }
        ],
    )
    cleaned_ts = clean_timeseries(raw_path=raw_csv, out_path=tmp_path / "ts.parquet")
    saved_sent = pd.read_parquet(tmp_path / "ts_sentinels.parquet")
    assert saved_sent["eavs_row_id"].tolist() == cleaned_ts["eavs_row_id"].tolist()
    assert int(saved_sent.loc[0, "confrsn_undeliv"]) == -99
    assert int(saved_sent.loc[0, "confrsn_moved"]) == -88
    assert int(saved_sent.loc[0, "confrsn_oth1"]) == -99
    assert saved_sent["confrsn_undeliv"].dtype == pd.ArrowDtype(pyarrow.int8())


def test_r7_unified_string_sentinel_parsing_fast_path_guard_and_lockfile_skip(
    tmp_path: Path,
) -> None:
    """R7: 100% string-sentinel int8 coverage, retired whitelists, fast-path guard, ~$ skip."""
    import eavs.sentinels as sent_mod

    for retired in (
        "REGREJ_CHANNEL_COLUMNS",
        "IN_PERSON_TURNOUT_SENTINEL_COLUMNS",
        "UOCAVA_DENOM_SENTINEL_COLUMNS",
        "CONFRSN_SENTINEL_COLUMNS",
        "SENTINEL_LEDGER_COLUMNS",
        "is_long_sentinel_ledger",
    ):
        assert not hasattr(sent_mod, retired)

    # 1. Unified _parse_string_sentinel_code covers single & compound tokens with -99>-88>-77>-66.
    cases = [
        ("-88. -88", -88),
        ("-88. -8", -88),
        ("-88888. -88. -88. -88", -88),
        ("-99999.. -99999.", -99),
        ("-999999", -99),
        ("N/A,N/A,N/A,N/A,N/A", -88),
        ("na", -88),
        ("DOES NOT APPLY.", -88),
        ("DATA NOT AVAILABLE.", -99),
        ("Does not apply; Valid skip", -88),
        ("VALID SKIP; DOES NOT APPLY", -88),
        ("Does not apply; Data not available", -99),
        ("N/A. Data not available", -99),
        ("-777777; -66", -77),
        ("ITEM NOT COVERED IN EAVS YEAR", -66),
        ("DNA testing required", None),
        ("-8", None),
    ]
    for raw_text, expected_code in cases:
        assert _parse_string_sentinel_code(raw_text) == expected_code, raw_text

    str_df = pd.DataFrame(
        {
            "eavs_row_id": [f"2024|AL|0100100000|R{i}|1" for i in range(len(cases))],
            "Year": [2024] * len(cases),
            "State_Abbr": ["AL"] * len(cases),
            "FIPSCode": ["0100100000"] * len(cases),
            "Jurisdiction_Name": [f"R{i}" for i in range(len(cases))],
            "reg_com": pd.Series([c[0] for c in cases], dtype="string"),
        }
    )
    cleaned_s, _, _, wide_s = clean_sentinels_and_summarize(str_df)
    extracted_s = extract_sentinel_ledger(str_df)
    pd.testing.assert_frame_equal(wide_s, extracted_s)
    # Exact 1:1 parity: every nulled string-sentinel cell has its int8 code and vice versa.
    assert (cleaned_s["reg_com"].isna() == wide_s["reg_com"].notna()).all()
    for idx, (_, exp) in enumerate(cases):
        if exp is None:
            assert pd.notna(cleaned_s.loc[idx, "reg_com"])
            assert pd.isna(wide_s.loc[idx, "reg_com"])
        else:
            assert pd.isna(cleaned_s.loc[idx, "reg_com"])
            assert int(wide_s.loc[idx, "reg_com"]) == exp

    # 2. Positional fast-path guard rejects blank/duplicate eavs_row_id and falls back to 4-tuple.
    for bad_ids in (["", ""], ["   ", "   "], ["DUP", "DUP"]):
        ts_bad = pd.DataFrame(
            {
                "eavs_row_id": bad_ids,
                "Year": [2024, 2024],
                "State_Abbr": ["AL", "AL"],
                "FIPSCode": ["0100100000", "0100300000"],
                "Jurisdiction_Name": ["AUTAUGA", "BALDWIN"],
            }
        )
        # Reversed row order in wide sentinel matrix: positional lookup would return [-88, -99]!
        wide_rev = pd.DataFrame(
            {
                "eavs_row_id": bad_ids,
                "Year": [2024, 2024],
                "State_Abbr": ["AL", "AL"],
                "FIPSCode": ["0100300000", "0100100000"],
                "Jurisdiction_Name": ["BALDWIN", "AUTAUGA"],
                "reg_rej": pd.Series([-88, -99], dtype=pd.ArrowDtype(pyarrow.int8())),
            }
        )
        resolved = sentinel_series_for_column(ts_bad, "reg_rej", sentinels=wide_rev)
        assert resolved.tolist() == [-99.0, -88.0]

    # 3. filter_sentinel_ledger_by_years filters wide matrices and rejects retired long ledgers.
    wide_multi = pd.DataFrame(
        {
            "eavs_row_id": ["2020|AL|0100100000|A|1", "2024|AL|0100100000|A|1"],
            "Year": [2020, 2024],
            "State_Abbr": ["AL", "AL"],
            "FIPSCode": ["0100100000", "0100100000"],
            "Jurisdiction_Name": ["A", "A"],
            "reg_rej": pd.Series([-88, -99], dtype=pd.ArrowDtype(pyarrow.int8())),
        }
    )
    filtered_wide = filter_sentinel_ledger_by_years(wide_multi, (2024,))
    assert filtered_wide is not None and filtered_wide["Year"].tolist() == [2024]

    long_multi = pd.DataFrame(
        {
            "eavs_row_id": ["2020|AL|0100100000|A|1", "2024|AL|0100100000|A|1"],
            "Year": [2020, 2024],
            "State_Abbr": ["AL", "AL"],
            "FIPSCode": ["0100100000", "0100100000"],
            "Jurisdiction_Name": ["A", "A"],
            "variable": ["reg_rej", "mail_ret"],
            "sentinel_code": [-88, -99],
        }
    )
    with pytest.raises(ValueError, match="retired"):
        filter_sentinel_ledger_by_years(long_multi, (2020, 2024))
    with pytest.raises(ValueError, match="retired"):
        filter_sentinel_ledger_by_years(long_multi.iloc[:0], (2020, 2024))
    legacy_pq = tmp_path / "legacy_long_sentinels.parquet"
    long_multi.to_parquet(legacy_pq, index=False)
    with pytest.raises(ValueError, match="retired"):
        load_sentinel_ledger(legacy_pq)

    # 4. Excel lockfile (~$*.xlsx) is skipped by clean_timeseries(raw_dir=...).
    raw_dir = tmp_path / "raw_root"
    ts_dir = raw_dir / "timeseries" / "2.0"
    ts_dir.mkdir(parents=True)
    _write_raw_csv(
        ts_dir / "EAVS_Time_Series_2004_2024.csv",
        [
            {
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "reg_rej": 5,
            }
        ],
    )
    (ts_dir / "~$EAVS_Time_Series_2004_2024.xlsx").write_bytes(b"excel-lockfile-garbage")
    out_lock = tmp_path / "lock_test.parquet"
    cleaned_lock = clean_timeseries(raw_dir=raw_dir, out_path=out_lock)
    assert len(cleaned_lock) == 1 and int(cleaned_lock.loc[0, "reg_rej"]) == 5


def test_r8_unified_text_sentinel_numeric_coercion_and_extract_ledger_delegation() -> None:
    """R8 Finding 4: raw fallback & numeric coercion share string sentinel parsing; mixed floats."""
    raw_df = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|AL|0100100000|A|1",
                "2024|AL|0100300000|B|1",
                "2024|AL|0100500000|C|1",
                "2024|AL|0100700000|D|1",
            ],
            "Year": [2024, 2024, 2024, 2024],
            "State_Abbr": ["AL", "AL", "AL", "AL"],
            "FIPSCode": ["0100100000", "0100300000", "0100500000", "0100700000"],
            "Jurisdiction_Name": ["A", "B", "C", "D"],
            "mixed_col": pd.Series([10.0, -99.0, "Does not apply.", "-999999"], dtype=object),
            "na_col": pd.Series(["NA", "N/A.", "-88, -88", "5"], dtype=object),
        }
    )
    # 1. sentinel_series_for_column raw fallback (sentinels=None) parses extended text variants.
    fb_mixed = sentinel_series_for_column(raw_df, "mixed_col", raw_df["mixed_col"], sentinels=None)
    assert np.isnan(fb_mixed.iloc[0])
    assert fb_mixed.iloc[1] == -99.0
    assert fb_mixed.iloc[2] == -88.0
    assert fb_mixed.iloc[3] == -99.0

    fb_na = sentinel_series_for_column(raw_df, "na_col", raw_df["na_col"], sentinels=None)
    assert fb_na.iloc[:3].tolist() == [-88.0, -88.0, -88.0]
    assert np.isnan(fb_na.iloc[3])

    # 2. extract_sentinel_ledger delegates to clean_sentinels_and_summarize (keeps float -99.0).
    extracted = extract_sentinel_ledger(raw_df)
    _, _, _, cleaned_wide = clean_sentinels_and_summarize(raw_df, summary_cols=())
    assert extracted["mixed_col"].tolist() == [pd.NA, -99, -88, -99]
    assert extracted["na_col"].tolist() == [-88, -88, -88, pd.NA]
    assert extracted.equals(cleaned_wide)
