"""Regression tests for PR #36: reproducible Tableau exporter."""

from __future__ import annotations

from pathlib import Path
import sys
import warnings

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.aggregate import aggregate_state_rates
from eavs.export_tableau import build_tableau_tables, export_tableau
from eavs.export_tableau import main as export_main
from eavs.fips import assign_eavs_row_id


def _make_ts() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "FIPSCode": "0100100000",
                "county_fips": "01001",
                "Jurisdiction_Name": "AUTAUGA COUNTY",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "regist_tot": 40_000,
                "reg_tot": 25_747,
                "reg_valid": 15_000,
                "reg_updt": 10_000,
                "reg_rej": 70,
                "regtot_automatic": 5_000,
                "regtot_polls": 300,
                "mail_ret": 2_000,
                "mail_rej_tot": 25,
                "mail_rej_nosecrenvel": 4,
                "mail_rej_postmark": 2,
                "mail_rej_ineligible": 1,
                "mail_rej_oth1": 2,
                "mail_rej_oth2": 1,
                "mail_rej_oth3": None,
                "prov_tot": 100,
                "prov_countfull": 80,
                "prov_countpart": 5,
                "prov_rej": 15,
                "prov_oth": 0,
                "prov_rej_oth1": 6,
                "remov_tot": 3_000,
                "remov_moved": 1_200,
                "remov_oth1": 250,
            },
            {
                "FIPSCode": "0900104720",
                "county_fips": "09190",
                "Jurisdiction_Name": "BETHEL TOWN",
                "State_Full": "CONNECTICUT",
                "State_Abbr": "CT",
                "Year": 2022,
                "regist_tot": 14_000,
                "reg_tot": 2_000,
                "reg_valid": 900,
                "reg_updt": None,
                "reg_rej": 100,
                "regtot_automatic": None,
                "regtot_polls": None,
                "mail_ret": 1_000,
                "mail_rej_tot": 10,
                "mail_rej_nosecrenvel": None,
                "mail_rej_postmark": None,
                "mail_rej_ineligible": None,
                "mail_rej_oth1": None,
                "mail_rej_oth2": None,
                "mail_rej_oth3": None,
                "prov_tot": 20,
                "prov_countfull": 10,
                "prov_countpart": 0,
                "prov_rej": 5,
                "prov_oth": 0,
                "prov_rej_oth1": None,
                "remov_tot": 500,
                "remov_moved": 200,
                "remov_oth1": None,
            },
        ]
    )


def test_separates_totals_breakdowns_and_weighted_rates() -> None:
    tables = build_tableau_tables(_make_ts(), years=[2022, 2024])
    breakdowns, rates = tables["breakdowns"], tables["rates"]

    # Breakdown table never mixes 'Total' rows with sub-reasons.
    assert "Total" not in set(breakdowns["Category"].dropna())

    # Mail Rejected 'Other' sums oth1+oth2+oth3 (min_count=1 -> NA when all NA).
    al_other = breakdowns.query(
        "FIPSCode=='0100100000' and Metric=='Mail Rejected' and Category=='Other'"
    )["Value"].iloc[0]
    ct_other = breakdowns.query(
        "FIPSCode=='0900104720' and Metric=='Mail Rejected' and Category=='Other'"
    )["Value"].iloc[0]
    assert al_other == pytest.approx(3.0)
    assert pd.isna(ct_other)

    # Both EAC (removed/registered) and CLC (removed/(registered+removed)) purge denominators exist,
    # with explicit formula labels ('Purged (CLC)' and 'Purged (EAC)', never bare 'Purged').
    assert "Purged" not in set(rates["Metric"])
    al_eac = rates.query("FIPSCode=='0100100000' and Metric=='Purged (EAC)'").iloc[0]
    al_clc = rates.query("FIPSCode=='0100100000' and Metric=='Purged (CLC)'").iloc[0]
    assert al_eac["Denominator"] == pytest.approx(40_000)
    assert al_clc["Denominator"] == pytest.approx(43_000)


def test_export_tableau_preserves_leading_zero_fips(tmp_path: Path) -> None:
    ts_path = tmp_path / "timeseries.parquet"
    _make_ts().to_parquet(ts_path, index=False)

    paths = export_tableau(
        timeseries_path=ts_path, out_dir=tmp_path / "out", years=[2022, 2024], write_csv=True
    )
    rates_pq = pd.read_parquet(paths["rates_parquet"])
    rates_csv = pd.read_csv(paths["rates_csv"], dtype={"FIPSCode": str, "county_fips": str})
    assert set(rates_pq["FIPSCode"]) == {"0100100000", "0900104720"}
    assert set(rates_csv["FIPSCode"]) == {"0100100000", "0900104720"}
    assert rates_pq["Year"].isna().sum() == 0


def test_export_tableau_defaults_to_parquet_only_single_sorted_row_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ts_path = tmp_path / "timeseries.parquet"
    _make_ts().to_parquet(ts_path, index=False)
    out_dir = tmp_path / "parquet_only"

    paths = export_tableau(timeseries_path=ts_path, out_dir=out_dir, years=[2022, 2024])
    assert set(paths.keys()) == {
        "totals_parquet",
        "breakdowns_parquet",
        "rates_parquet",
        "channel_rates_parquet",
        "mail_reasons_parquet",
    }
    assert list(out_dir.glob("*.csv")) == []
    for path in paths.values():
        pf = pq.ParquetFile(path)
        assert pf.metadata.num_row_groups == 1
        rg = pf.metadata.row_group(0)
        assert {rg.column(i).compression for i in range(rg.num_columns)} == {"ZSTD"}

    # Leading-zero FIPS preserved across the two new tables as well.
    for key in ("channel_rates_parquet", "mail_reasons_parquet"):
        df = pd.read_parquet(paths[key])
        assert set(df["FIPSCode"]) == {"0100100000", "0900104720"}
        assert df["Year"].isna().sum() == 0

    # CLI --with-csv opts into legacy CSV emission.
    csv_dir = tmp_path / "cli_csv"
    monkeypatch.setattr(
        sys,
        "argv",
        ["export_tableau", "--input", str(ts_path), "--out-dir", str(csv_dir), "--with-csv"],
    )
    export_main()
    assert len(list(csv_dir.glob("*.parquet"))) == 5
    assert len(list(csv_dir.glob("*.csv"))) == 5


def test_pairwise_matched_rates_prevent_utah_rollup_purge_inversion_and_pooled_leakage() -> None:
    ts = pd.DataFrame(
        [
            # UT 2024: Sevier reports reg_rej only, Washington reports reg_updt only,
            # Salt Lake reports neither -> zero cross-county division, no purge inversion.
            {
                "FIPSCode": "4904100000",
                "county_fips": "49041",
                "Jurisdiction_Name": "SEVIER",
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "Year": 2024,
                "regist_tot": 14_000,
                "reg_tot": 6_500,
                "reg_valid": 6_000,
                "reg_updt": None,
                "reg_rej": 39,
                "mail_ret": 9_000,
                "mail_rej_tot": 90,
                "prov_tot": 100,
                "prov_countfull": 80,
                "prov_countpart": 0,
                "prov_rej": 20,
                "prov_oth": 0,
                "remov_tot": 500,
            },
            {
                "FIPSCode": "4905300000",
                "county_fips": "49053",
                "Jurisdiction_Name": "WASHINGTON",
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "Year": 2024,
                "regist_tot": 120_000,
                "reg_tot": 60_000,
                "reg_valid": 15_000,
                "reg_updt": 45_000,
                "reg_rej": None,
                "mail_ret": 90_000,
                "mail_rej_tot": 900,
                "prov_tot": 500,
                "prov_countfull": None,
                "prov_countpart": None,
                "prov_rej": 50,
                "prov_oth": None,
                "remov_tot": None,
            },
            {
                "FIPSCode": "4903500000",
                "county_fips": "49035",
                "Jurisdiction_Name": "SALT LAKE",
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "Year": 2024,
                "regist_tot": 700_000,
                "reg_tot": 310_000,
                "reg_valid": 100_000,
                "reg_updt": None,
                "reg_rej": None,
                "mail_ret": 480_000,
                "mail_rej_tot": 4_800,
                "prov_tot": 1_000,
                "prov_countfull": 900,
                "prov_countpart": 0,
                "prov_rej": 100,
                "prov_oth": 0,
                "remov_tot": None,
            },
            # PA 2022: reg_updt is NA (-66); must not leak 2022 numerators into pooled excl_updates.
            {
                "FIPSCode": "4200300000",
                "county_fips": "42003",
                "Jurisdiction_Name": "ALLEGHENY",
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "Year": 2022,
                "regist_tot": 900_000,
                "reg_tot": 1_000,
                "reg_valid": 400,
                "reg_updt": None,
                "reg_rej": 100,
                "mail_ret": 10_000,
                "mail_rej_tot": 100,
                "prov_tot": 200,
                "prov_countfull": 150,
                "prov_countpart": 0,
                "prov_rej": 50,
                "prov_oth": 0,
                "remov_tot": 10_000,
            },
            # PA 2024: reg_tot=1000, reg_updt=500, reg_rej=50 -> 50/500 = 10%
            {
                "FIPSCode": "4200300000",
                "county_fips": "42003",
                "Jurisdiction_Name": "ALLEGHENY",
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "Year": 2024,
                "regist_tot": 900_000,
                "reg_tot": 1_000,
                "reg_valid": 450,
                "reg_updt": 500,
                "reg_rej": 50,
                "mail_ret": 10_000,
                "mail_rej_tot": 100,
                "prov_tot": 200,
                "prov_countfull": 160,
                "prov_countpart": 0,
                "prov_rej": 40,
                "prov_oth": 0,
                "remov_tot": 10_000,
            },
        ]
    )
    rates = build_tableau_tables(ts, years=[2022, 2024])["rates"]

    # Hard invariant: Numerator and Denominator are always pairwise-masked together.
    assert (rates["Numerator"].isna() == rates["Denominator"].isna()).all()

    # UT 2024 Applicants: matched sum = 39 / 6500 (not 39 / 376500), flagged below 80% coverage.
    ut_app = rates.query("State_Abbr=='UT' and Metric=='Applicants'")
    assert ut_app["Numerator"].sum() / ut_app["Denominator"].sum() == pytest.approx(39 / 6_500)
    assert not ut_app["Meets_Coverage_Threshold"].any()

    # UT 2024 Applicants (Excl Updates): zero counties reported both -> no cross-county division.
    ut_excl = rates.query("State_Abbr=='UT' and Metric=='Applicants (Excl Updates)'")
    assert ut_excl["Numerator"].isna().all() and ut_excl["Denominator"].isna().all()

    # UT 2024 Purge: Purged (EAC) = 500/14000 > Purged (CLC) = 500/14500 (never inverted).
    ut_eac = rates.query("State_Abbr=='UT' and Metric=='Purged (EAC)'")
    ut_clc = rates.query("State_Abbr=='UT' and Metric=='Purged (CLC)'")
    eac_r = ut_eac["Numerator"].sum() / ut_eac["Denominator"].sum()
    clc_r = ut_clc["Numerator"].sum() / ut_clc["Denominator"].sum()
    assert eac_r == pytest.approx(500 / 14_000)
    assert clc_r == pytest.approx(500 / 14_500)
    assert eac_r > clc_r

    # Pooled 2022+2024 PA Applicants (Excl Updates) equals exact 2024 50/500 = 10%.
    pa_excl = rates.query("State_Abbr=='PA' and Metric=='Applicants (Excl Updates)'")
    assert pa_excl["Numerator"].sum() / pa_excl["Denominator"].sum() == pytest.approx(50 / 500)

    # Time-consistent Applicants (New + Rejected) works across 2022 and 2024.
    pa22_new = rates.query(
        "State_Abbr=='PA' and Year==2022 and Metric=='Applicants (New + Rejected)'"
    )
    assert pa22_new["Numerator"].sum() / pa22_new["Denominator"].sum() == pytest.approx(100 / 500)

    # Provisional Rejected uses EAC Appendix D + incomplete guard (Washington UT excluded).
    ut_prov = rates.query("State_Abbr=='UT' and Metric=='Provisional Rejected'")
    assert ut_prov["Numerator"].sum() / ut_prov["Denominator"].sum() == pytest.approx(120 / 1_100)


def test_breakdowns_include_2022_and_2024_categories() -> None:
    breakdowns = build_tableau_tables(_make_ts(), years=[2022, 2024])["breakdowns"]
    al24 = breakdowns.query("FIPSCode=='0100100000' and Year==2024")
    lookup = {(r.Metric, r.Category): r.Value for r in al24.itertuples()}
    assert lookup[("Applicants", "Automatic Registration")] == pytest.approx(5_000)
    assert lookup[("Applicants", "Polling Places")] == pytest.approx(300)
    assert lookup[("Mail Rejected", "No Secrecy Envelope")] == pytest.approx(4)
    assert lookup[("Mail Rejected", "Missing/Illegible Postmark")] == pytest.approx(2)
    assert lookup[("Mail Rejected", "Voter Ineligible")] == pytest.approx(1)
    assert lookup[("Provisional Rejected", "Other")] == pytest.approx(6)
    assert lookup[("Purged", "Other")] == pytest.approx(250)


def test_reliability_flags_wilson_ci_anomalies_reconciled_and_aggregate_parity() -> None:
    ts = pd.DataFrame(
        [
            # AR 2024 C1: normal reporting, Small_Denominator_Flag on prov (D=10 < 25),
            # High_Variance_Flag on mail (D=50 in [25, 100)).
            {
                "FIPSCode": "0500100000",
                "county_fips": "05001",
                "Jurisdiction_Name": "C1",
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2024,
                "regist_tot": 50_000,
                "turnout_tot": 30_000,
                "turnout_mail": 50,
                "reg_tot": 1_000,
                "reg_valid": 490,
                "reg_updt": 500,
                "reg_rej": 10,
                "mail_ret": 50,
                "mail_rej_tot": 5,
                "prov_tot": 10,
                "prov_countfull": 10,
                "prov_countpart": 0,
                "prov_rej": 0,
                "prov_oth": 0,
                "remov_tot": 500,
            },
            # AR 2024 C2: -88 reg_rej reconciled to 0; denom==0 & numer>0 mail anomaly;
            # prov_tot==0 verified zero denom (no 0/0 emitted).
            {
                "FIPSCode": "0500300000",
                "county_fips": "05003",
                "Jurisdiction_Name": "C2",
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2024,
                "regist_tot": 45_000,
                "turnout_tot": 27_000,
                "turnout_mail": 322,
                "reg_tot": 4_000,
                "reg_valid": 2_000,
                "reg_updt": 2_000,
                "reg_rej": -88,
                "mail_ret": 0,
                "mail_rej_tot": 26,
                "prov_tot": 0,
                "prov_countfull": 0,
                "prov_countpart": 0,
                "prov_rej": 0,
                "prov_oth": 0,
                "remov_tot": 400,
            },
            # AR 2024 C3: N > D anomaly on mail (14/11) -> Rate_Anomaly_Flag=True, null Wilson CI!
            # Also has N == D (100/100) on provisional -> exact Wilson upper bound == 1.0!
            {
                "FIPSCode": "0500500000",
                "county_fips": "05005",
                "Jurisdiction_Name": "C3",
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2024,
                "regist_tot": 5_000,
                "turnout_tot": 3_000,
                "turnout_mail": 11,
                "reg_tot": 500,
                "reg_valid": 250,
                "reg_updt": 240,
                "reg_rej": 10,
                "mail_ret": 11,
                "mail_rej_tot": 14,
                "prov_tot": 100,
                "prov_countfull": 0,
                "prov_countpart": 0,
                "prov_rej": 100,
                "prov_oth": 0,
                "remov_tot": 100,
            },
        ]
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        tables = build_tableau_tables(ts, years=[2024])
    assert not [w for w in caught if issubclass(w.category, RuntimeWarning)]

    rates, totals = tables["rates"], tables["totals"]

    # Small_Denominator_Flag (<25) vs High_Variance_Flag ([25, 100)) vs large (>=100).
    c1_prov = rates.query("FIPSCode=='0500100000' and Metric=='Provisional Rejected'").iloc[0]
    c1_mail = rates.query("FIPSCode=='0500100000' and Metric=='Mail Rejected'").iloc[0]
    c3_prov = rates.query("FIPSCode=='0500500000' and Metric=='Provisional Rejected'").iloc[0]
    assert bool(c1_prov["Small_Denominator_Flag"]) and not bool(c1_prov["High_Variance_Flag"])
    assert bool(c1_mail["High_Variance_Flag"]) and not bool(c1_mail["Small_Denominator_Flag"])
    assert not bool(c3_prov["Small_Denominator_Flag"]) and not bool(c3_prov["High_Variance_Flag"])

    # Exact Wilson 95% bounds for N == 0 (0/10 -> exact 0.0), N == D (100/100 -> exact 1.0),
    # and interior p (5/50 = 0.10), with zero floating-point endpoint tolerance needed.
    z = 1.959963984540054
    assert float(c1_prov["Rate_CI_Low"]) == 0.0
    assert c1_prov["Rate_CI_High"] == pytest.approx((z**2) / (10 + z**2))
    assert float(c3_prov["Rate_CI_High"]) == 1.0
    assert c3_prov["Rate_CI_Low"] == pytest.approx(100 / (100 + z**2))
    assert float(c1_mail["Rate_CI_Low"]) < 0.10 < float(c1_mail["Rate_CI_High"])
    has_ci = rates["Rate_CI_Low"].notna()
    obs_p = rates.loc[has_ci, "Numerator"] / rates.loc[has_ci, "Denominator"]
    assert (rates.loc[has_ci, "Rate_CI_Low"] <= obs_p).all()
    assert (obs_p <= rates.loc[has_ci, "Rate_CI_High"]).all()

    # Stock/flow Purged (EAC) has null CI; binomial Purged (CLC) has valid CI.
    c1_eac = rates.query("FIPSCode=='0500100000' and Metric=='Purged (EAC)'").iloc[0]
    c1_clc = rates.query("FIPSCode=='0500100000' and Metric=='Purged (CLC)'").iloc[0]
    assert pd.isna(c1_eac["Rate_CI_Low"]) and pd.isna(c1_eac["Rate_CI_High"])
    assert c1_clc["Rate_CI_Low"] < (500 / 50_500) < c1_clc["Rate_CI_High"]

    # denom==0 & numer>0 (C2 mail): excluded (NA/NA), Rate_Anomaly_Flag=True, null CI.
    c2_mail = rates.query("FIPSCode=='0500300000' and Metric=='Mail Rejected'").iloc[0]
    assert pd.isna(c2_mail["Numerator"]) and pd.isna(c2_mail["Denominator"])
    assert bool(c2_mail["Rate_Anomaly_Flag"])
    assert pd.isna(c2_mail["Rate_CI_Low"]) and pd.isna(c2_mail["Rate_CI_High"])

    # denom==0 & numer==0 (C2 prov): no 0/0 emitted, Rate_Anomaly_Flag=False, verified zero covered.
    c2_prov = rates.query("FIPSCode=='0500300000' and Metric=='Provisional Rejected'").iloc[0]
    assert pd.isna(c2_prov["Numerator"]) and pd.isna(c2_prov["Denominator"])
    assert not bool(c2_prov["Rate_Anomaly_Flag"])
    assert c2_prov["State_Coverage_Share"] == pytest.approx(1.0)

    # N > D (C3 mail 14/11): excluded from strict-binomial sums (NA/NA), Rate_Anomaly_Flag=True,
    # null Wilson CI (zero sqrt warnings!).
    c3_mail = rates.query("FIPSCode=='0500500000' and Metric=='Mail Rejected'").iloc[0]
    assert pd.isna(c3_mail["Numerator"]) and pd.isna(c3_mail["Denominator"])
    assert bool(c3_mail["Rate_Anomaly_Flag"])
    assert pd.isna(c3_mail["Rate_CI_Low"]) and pd.isna(c3_mail["Rate_CI_High"])

    # Is_Zero_Reconciled=True only on C2 Applicants metrics; tableau_totals stays <NA>!
    c2_app = rates.query("FIPSCode=='0500300000' and Metric=='Applicants'").iloc[0]
    c2_new = rates.query("FIPSCode=='0500300000' and Metric=='Applicants (New + Rejected)'").iloc[0]
    c2_excl = rates.query("FIPSCode=='0500300000' and Metric=='Applicants (Excl Updates)'").iloc[0]
    c2_tot_rej = totals.query("FIPSCode=='0500300000' and Metric=='Registrations Rejected'").iloc[0]
    assert bool(c2_app["Is_Zero_Reconciled"])
    assert bool(c2_new["Is_Zero_Reconciled"])
    assert bool(c2_excl["Is_Zero_Reconciled"])
    assert not bool(c2_mail["Is_Zero_Reconciled"])
    assert pd.isna(c2_tot_rej["Value"])

    # Exact parity with aggregate_state_rates on both rates and coverage share!
    sr = aggregate_state_rates(ts, cvap=None, years=[2024]).iloc[0]
    for tb_metric, sr_col in (
        ("Applicants", "reg_rejection_rate"),
        ("Applicants (New + Rejected)", "reg_rejection_rate_new_applicants"),
        ("Applicants (Excl Updates)", "reg_rejection_rate_excl_updates"),
        ("Mail Rejected", "mail_rejection_rate"),
        ("Provisional Rejected", "provisional_rejection_rate"),
        ("Purged (EAC)", "purge_rate"),
    ):
        sub_r = rates.query("Metric == @tb_metric")
        tb_cov = float(sub_r["State_Coverage_Share"].iloc[0])
        assert tb_cov == pytest.approx(float(sr[f"{sr_col}_coverage_share"]), abs=1e-12)
        if bool(sub_r["Meets_Coverage_Threshold"].iloc[0]):
            tb_rate = float(sub_r["Numerator"].sum() / sub_r["Denominator"].sum())
            assert tb_rate == pytest.approx(float(sr[sr_col]), abs=1e-12)
        else:
            assert pd.isna(sr[sr_col])
    # Mail Rejected was suppressed (C2 45% denom==0 anom + C3 5% N>D anom -> vb_cov = 0.50 < 0.80).
    assert np.isnan(sr["mail_rejection_rate"])
    assert sr["mail_rejection_rate_coverage_share"] == pytest.approx(0.50)


def test_export_tableau_attaches_geo_bridge_canonical_geo_id_for_prior_vbm(tmp_path: Path) -> None:
    """Activate canonical_geo_id seam: renamed jurisdictions match Year - 2 VBM via geo_bridge."""
    ts = pd.DataFrame(
        [
            {
                "FIPSCode": "5109700000",
                "county_fips": "51097",
                "Jurisdiction_Name": "KING & QUEEN COUNTY",
                "State_Full": "VIRGINIA",
                "State_Abbr": "VA",
                "Year": 2018,
                "regist_tot": 5_000,
                "turnout_tot": 4_000,
                "reg_tot": 500,
                "reg_valid": 450,
                "reg_updt": None,
                "reg_rej": 5,
                "mail_ret": 400,
                "mail_rej_tot": 0,
                "prov_tot": 10,
                "prov_countfull": 8,
                "prov_countpart": 0,
                "prov_rej": 2,
                "prov_oth": 0,
                "remov_tot": 100,
            },
            {
                "FIPSCode": "5109700000",
                "county_fips": "51097",
                "Jurisdiction_Name": "KING AND QUEEN COUNTY",
                "State_Full": "VIRGINIA",
                "State_Abbr": "VA",
                "Year": 2020,
                "regist_tot": 5_200,
                "turnout_tot": 5_000,
                "reg_tot": 600,
                "reg_valid": 550,
                "reg_updt": None,
                "reg_rej": 6,
                "mail_ret": 2_000,
                "mail_rej_tot": 0,
                "prov_tot": 12,
                "prov_countfull": 10,
                "prov_countpart": 0,
                "prov_rej": 2,
                "prov_oth": 0,
                "remov_tot": 120,
            },
        ]
    )
    ts["eavs_row_id"] = assign_eavs_row_id(ts)
    bridge = pd.DataFrame(
        {
            "eavs_row_id": ts["eavs_row_id"],
            "canonical_geo_id": ["51097", "51097"],
            "Year": ts["Year"],
            "State_Abbr": ts["State_Abbr"],
            "FIPSCode": ts["FIPSCode"],
            "Jurisdiction_Name": ts["Jurisdiction_Name"],
        }
    )

    # Without geo_bridge, name change prevents 2018 -> 2020 jurisdiction VBM match.
    mr_no_bridge = build_tableau_tables(ts, years=(2020,))["mail_reasons"]
    assert mr_no_bridge["Prior_Cycle_VBM_Share"].isna().all()

    # With geo_bridge passed directly to build_tableau_tables, canonical_geo_id matches 400/4000!
    mr_direct = build_tableau_tables(ts, geo_bridge=bridge, years=(2020,))["mail_reasons"]
    late = mr_direct[mr_direct["Reason"] == "Late / Missed Deadline"].iloc[0]
    assert late["VBM_Share"] == pytest.approx(0.40)
    assert late["Prior_Cycle_VBM_Share"] == pytest.approx(0.10)
    assert late["VBM_Expansion_Delta"] == pytest.approx(0.30)

    # Via export_tableau with explicit geo_bridge_path AND automatic sibling discovery.
    ts_path = tmp_path / "timeseries.parquet"
    ts.to_parquet(ts_path, index=False)
    explicit_bridge_path = tmp_path / "custom_bridge.parquet"
    bridge.to_parquet(explicit_bridge_path, index=False)

    paths_explicit = export_tableau(
        timeseries_path=ts_path,
        out_dir=tmp_path / "out_explicit",
        geo_bridge_path=explicit_bridge_path,
        years=(2020,),
    )
    mr_exp = pd.read_parquet(paths_explicit["mail_reasons_parquet"])
    assert mr_exp["Prior_Cycle_VBM_Share"].iloc[0] == pytest.approx(0.10)

    sibling_bridge_path = tmp_path / "eavs_geo_bridge.parquet"
    bridge.to_parquet(sibling_bridge_path, index=False)
    paths_auto = export_tableau(
        timeseries_path=ts_path, out_dir=tmp_path / "out_auto", years=(2020,)
    )
    mr_auto = pd.read_parquet(paths_auto["mail_reasons_parquet"])
    assert mr_auto["Prior_Cycle_VBM_Share"].iloc[0] == pytest.approx(0.10)

    with pytest.raises(FileNotFoundError, match="(?i)geo bridge"):
        export_tableau(
            timeseries_path=ts_path,
            out_dir=tmp_path / "out_missing",
            geo_bridge_path=tmp_path / "missing_bridge.parquet",
            years=(2020,),
        )

    # Without any prebuilt sibling bridge file, export_tableau builds geo bridge in memory
    # via load_or_build_geo_bridge and still links renamed King & Queen County!
    sibling_bridge_path.unlink()
    paths_inmem = export_tableau(
        timeseries_path=ts_path, out_dir=tmp_path / "out_inmem", years=(2020,)
    )
    mr_inmem = pd.read_parquet(paths_inmem["mail_reasons_parquet"])
    assert mr_inmem["Prior_Cycle_VBM_Share"].iloc[0] == pytest.approx(0.10)

    # CLI main(argv=...) accepts explicit argv without mutating sys.argv.
    cli_dir = tmp_path / "out_cli_argv"
    export_main(["--input", str(ts_path), "--out-dir", str(cli_dir), "--years", "2020"])
    assert len(list(cli_dir.glob("*.parquet"))) == 5


def test_export_tableau_excl_updates_zero_denom_flags_anomaly_with_aggregate_parity() -> None:
    ts = pd.DataFrame(
        [
            {
                "FIPSCode": "4200100000",
                "county_fips": "42001",
                "Jurisdiction_Name": "GOOD COUNTY",
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "Year": 2024,
                "regist_tot": 50_000,
                "turnout_tot": 30_000,
                "reg_tot": 1_000,
                "reg_valid": 450,
                "reg_updt": 500,
                "reg_rej": 50,
                "mail_ret": 500,
                "mail_rej_tot": 5,
                "prov_tot": 50,
                "prov_countfull": 45,
                "prov_countpart": 0,
                "prov_rej": 5,
                "prov_oth": 0,
                "remov_tot": 200,
            },
            {
                "FIPSCode": "4200300000",
                "county_fips": "42003",
                "Jurisdiction_Name": "ZERO EXCL ANOMALY",
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "Year": 2024,
                "regist_tot": 50_000,
                "turnout_tot": 30_000,
                "reg_tot": 1_000,
                "reg_valid": 0,
                "reg_updt": 1_000,
                "reg_rej": 15,
                "mail_ret": 500,
                "mail_rej_tot": 5,
                "prov_tot": 50,
                "prov_countfull": 45,
                "prov_countpart": 0,
                "prov_rej": 5,
                "prov_oth": 0,
                "remov_tot": 200,
            },
        ]
    )
    rates = build_tableau_tables(ts, years=(2024,))["rates"]
    excl = rates[rates["Metric"] == "Applicants (Excl Updates)"].set_index("Jurisdiction_Name")
    anom = excl.loc["ZERO EXCL ANOMALY"]
    assert pd.isna(anom["Denominator"]) and pd.isna(anom["Numerator"])
    assert bool(anom["Rate_Anomaly_Flag"]) is True
    assert pd.isna(anom["Rate_CI_Low"]) and pd.isna(anom["Rate_CI_High"])
    assert excl["State_Coverage_Share"].iloc[0] == pytest.approx(0.50)
    assert not bool(excl["Meets_Coverage_Threshold"].iloc[0])

    sr = aggregate_state_rates(ts, cvap=None, years=[2024]).iloc[0]
    assert sr["reg_rejection_rate_excl_updates_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(sr["reg_rejection_rate_excl_updates"])


def test_export_tableau_minus66_excl_updates_purge_clc_anomaly_sentinels_and_atomic_csv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R3-1 MAJOR-2, MINOR-5 & R3-3 Findings 2 & 8 regressions."""
    import eavs.export_tableau as exp_mod

    ts = pd.DataFrame(
        [
            # 2022 WI Town of Williamstown pattern: regist_tot=0, remov_tot=2 -> BOTH Purged (EAC)
            # and Purged (CLC) must null Numerator/Denominator and set Rate_Anomaly_Flag=True!
            # Also synthetic reg_updt=50 in 2022 must still be masked (-66) on Excl Updates!
            {
                "FIPSCode": "5502787325",
                "county_fips": None,
                "Jurisdiction_Name": "TOWN OF WILLIAMSTOWN",
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2022,
                "regist_tot": 0,
                "turnout_tot": 100,
                "reg_tot": 100,
                "reg_valid": 40,
                "reg_updt": 50,
                "reg_rej": 10,
                "mail_ret": 20,
                "mail_rej_tot": 1,
                "prov_tot": 0,
                "prov_countfull": 0,
                "prov_countpart": 0,
                "prov_rej": 0,
                "prov_oth": 0,
                "remov_tot": 2,
            },
            # 2024 WI normal county for active-cycle comparison.
            {
                "FIPSCode": "5502500000",
                "county_fips": "55025",
                "Jurisdiction_Name": "DANE COUNTY",
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2024,
                "regist_tot": 10_000,
                "turnout_tot": 8_000,
                "reg_tot": 1_000,
                "reg_valid": 450,
                "reg_updt": 500,
                "reg_rej": 50,
                "mail_ret": 2_000,
                "mail_rej_tot": 10,
                "prov_tot": 20,
                "prov_countfull": 18,
                "prov_countpart": 0,
                "prov_rej": 2,
                "prov_oth": 0,
                "remov_tot": 300,
            },
        ]
    )
    rates = build_tableau_tables(ts, years=(2022, 2024))["rates"]

    # R3-1 MAJOR-2: Excl Updates in 2022 emits Item_Not_Covered_Flag=True & State_Coverage_Share=NA.
    excl22 = rates[(rates["Metric"] == "Applicants (Excl Updates)") & (rates["Year"] == 2022)].iloc[
        0
    ]
    excl24 = rates[(rates["Metric"] == "Applicants (Excl Updates)") & (rates["Year"] == 2024)].iloc[
        0
    ]
    assert bool(excl22["Item_Not_Covered_Flag"]) is True
    assert pd.isna(excl22["State_Coverage_Share"])
    assert pd.isna(excl22["Denominator"]) and pd.isna(excl22["Numerator"])
    assert bool(excl22["Meets_Coverage_Threshold"]) is False
    assert bool(excl24["Item_Not_Covered_Flag"]) is False
    assert excl24["Denominator"] == pytest.approx(500.0)
    assert excl24["Numerator"] == pytest.approx(50.0)

    # R3-1 MINOR-5: Purged (CLC) matches Purged (EAC) anomaly guard on regist_tot==0 & remov_tot>0.
    will = rates[
        (rates["Jurisdiction_Name"] == "TOWN OF WILLIAMSTOWN")
        & (rates["Metric"].isin(["Purged (CLC)", "Purged (EAC)"]))
    ].set_index("Metric")
    for metric in ("Purged (CLC)", "Purged (EAC)"):
        row = will.loc[metric]
        assert pd.isna(row["Denominator"]) and pd.isna(row["Numerator"])
        assert bool(row["Rate_Anomaly_Flag"]) is True
        assert pd.isna(row["Rate_CI_Low"]) and pd.isna(row["Rate_CI_High"])

    # R3-3 Finding 2: missing explicit sentinels_path raises FileNotFoundError;
    # --sentinels CLI works and never falls back to global SENTINELS_PATH.
    ts_path = tmp_path / "mini_ts.parquet"
    ts.to_parquet(ts_path, index=False)
    with pytest.raises(FileNotFoundError, match="Sentinel ledger"):
        export_tableau(
            timeseries_path=ts_path,
            out_dir=tmp_path / "fail_out",
            sentinels_path=tmp_path / "missing_sent.parquet",
            years=(2024,),
        )

    global_sent = tmp_path / "global_sent.parquet"
    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "5502500000",
                "Jurisdiction_Name": "DANE COUNTY",
                "variable": "reg_rej",
                "sentinel_code": -88,
            }
        ]
    ).to_parquet(global_sent, index=False)
    import eavs.sentinels as sentinels_mod

    monkeypatch.setattr(sentinels_mod, "SENTINELS_PATH", global_sent)

    # Explicit --sentinels CLI + atomic CSV writing via write_text_atomic (R3-3 Finding 8).
    explicit_sent = tmp_path / "explicit_sent.parquet"
    pd.DataFrame(
        columns=[
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "Jurisdiction_Name",
            "variable",
            "sentinel_code",
        ]
    ).to_parquet(explicit_sent, index=False)

    atomic_calls: list[Path] = []
    real_write_text = exp_mod.write_text_atomic

    def _spy_write_text(content: str, path: Path, *, encoding: str = "utf-8") -> Path:
        atomic_calls.append(Path(path))
        return real_write_text(content, path, encoding=encoding)

    monkeypatch.setattr(exp_mod, "write_text_atomic", _spy_write_text)
    cli_out = tmp_path / "cli_sent_out"
    export_main(
        [
            "--input",
            str(ts_path),
            "--out-dir",
            str(cli_out),
            "--sentinels",
            str(explicit_sent),
            "--years",
            "2024",
            "--with-csv",
        ]
    )
    assert len(atomic_calls) == 5
    assert all(p.suffix == ".csv" and p.is_file() for p in atomic_calls)
    assert list(cli_out.glob("*.tmp")) == []


def test_r5_tableau_rates_strict_binomial_exclusion_and_sentinel_verified_zero_parity() -> None:
    """R5-1 MAJOR-1 & MAJOR-2(a): exact state_rates <-> tableau_rates parity on N>D & -88/-99."""
    ts = pd.DataFrame(
        [
            # AR 2020 Crawford/Lawrence pattern: healthy + 2 N>D counties.
            {
                "FIPSCode": "0511900000",
                "county_fips": "05119",
                "Jurisdiction_Name": "PULASKI COUNTY",
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2020,
                "regist_tot": 900_000,
                "turnout_tot": 600_000,
                "turnout_mail": 102_853,
                "reg_tot": 50_000,
                "reg_valid": 45_000,
                "reg_updt": None,
                "reg_rej": 500,
                "mail_ret": 107_882,
                "mail_rej_tot": 5_029,
                "prov_tot": 200,
                "prov_countfull": 150,
                "prov_countpart": 0,
                "prov_rej": 50,
                "prov_oth": 0,
                "remov_tot": 10_000,
            },
            {
                "FIPSCode": "0503300000",
                "county_fips": "05033",
                "Jurisdiction_Name": "CRAWFORD COUNTY",
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2020,
                "regist_tot": 35_524,
                "turnout_tot": 23_920,
                "turnout_mail": 2_000,
                "reg_tot": 2_000,
                "reg_valid": 1_800,
                "reg_updt": None,
                "reg_rej": 20,
                "mail_ret": 2_111,
                "mail_rej_tot": 2_152,
                "prov_tot": 10,
                "prov_countfull": 8,
                "prov_countpart": 0,
                "prov_rej": 2,
                "prov_oth": 0,
                "remov_tot": 500,
            },
            # SD 2024 cleaned + sentinel ledger: prov_tot=0 with prov_rej=-99 NOT verified zero!
            {
                "FIPSCode": "4609900000",
                "county_fips": "46099",
                "Jurisdiction_Name": "MINNEHAHA COUNTY",
                "State_Full": "SOUTH DAKOTA",
                "State_Abbr": "SD",
                "Year": 2024,
                "regist_tot": 90_000,
                "turnout_tot": 60_000,
                "turnout_mail": 5_000,
                "reg_tot": 5_000,
                "reg_valid": 2_000,
                "reg_updt": 2_900,
                "reg_rej": 100,
                "mail_ret": 5_000,
                "mail_rej_tot": 25,
                "prov_tot": 100,
                "prov_countfull": 60,
                "prov_countpart": 0,
                "prov_rej": 40,
                "prov_oth": 0,
                "remov_tot": 1_000,
            },
            {
                "FIPSCode": "4600500000",
                "county_fips": "46005",
                "Jurisdiction_Name": "BEADLE COUNTY",
                "State_Full": "SOUTH DAKOTA",
                "State_Abbr": "SD",
                "Year": 2024,
                "regist_tot": 10_000,
                "turnout_tot": 6_000,
                "turnout_mail": 500,
                "reg_tot": 500,
                "reg_valid": 200,
                "reg_updt": 290,
                "reg_rej": 10,
                "mail_ret": 500,
                "mail_rej_tot": 5,
                "prov_tot": 0,
                "prov_countfull": None,
                "prov_countpart": None,
                "prov_rej": None,
                "prov_oth": None,
                "remov_tot": 100,
            },
        ]
    )
    ts["eavs_row_id"] = assign_eavs_row_id(ts)
    sentinels = pd.DataFrame(
        [
            {
                "eavs_row_id": ts.loc[3, "eavs_row_id"],
                "Year": 2024,
                "State_Abbr": "SD",
                "FIPSCode": "4600500000",
                "Jurisdiction_Name": "BEADLE COUNTY",
                "variable": "prov_rej",
                "sentinel_code": -99,
            }
        ]
    )

    rates = build_tableau_tables(ts, sentinels=sentinels, years=(2020, 2024))["rates"]
    sr = aggregate_state_rates(ts, cvap=None, sentinels=sentinels, years=[2020, 2024]).set_index(
        ["State_Abbr", "Year"]
    )

    ar_mail = rates[(rates["State_Abbr"] == "AR") & (rates["Metric"] == "Mail Rejected")].set_index(
        "Jurisdiction_Name"
    )
    assert pd.isna(ar_mail.loc["CRAWFORD COUNTY", "Numerator"])
    assert pd.isna(ar_mail.loc["CRAWFORD COUNTY", "Denominator"])
    assert bool(ar_mail.loc["CRAWFORD COUNTY", "Rate_Anomaly_Flag"]) is True
    assert pd.isna(ar_mail.loc["CRAWFORD COUNTY", "Rate_CI_Low"])
    assert float(ar_mail["Numerator"].sum() / ar_mail["Denominator"].sum()) == pytest.approx(
        float(sr.loc[("AR", 2020), "mail_rejection_rate"]), abs=1e-12
    )
    assert float(ar_mail["State_Coverage_Share"].iloc[0]) == pytest.approx(
        float(sr.loc[("AR", 2020), "mail_rejection_rate_coverage_share"]), abs=1e-12
    )

    sd_prov = rates[(rates["State_Abbr"] == "SD") & (rates["Metric"] == "Provisional Rejected")]
    assert float(sd_prov["State_Coverage_Share"].iloc[0]) == pytest.approx(0.90, abs=1e-12)
    assert float(sd_prov["State_Coverage_Share"].iloc[0]) == pytest.approx(
        float(sr.loc[("SD", 2024), "provisional_rejection_rate_coverage_share"]), abs=1e-12
    )


def test_r6_export_tableau_prunes_stale_csvs_when_write_csv_false(tmp_path: Path) -> None:
    """R6 Root Cause 4: default Parquet-only export removes stale legacy CSVs from prior runs."""
    ts_path = tmp_path / "timeseries.parquet"
    _make_ts().to_parquet(ts_path, index=False)
    out_dir = tmp_path / "tableau_out"

    # First run with --with-csv creates 5 Parquets + 5 CSVs (plus an unrelated note file).
    export_tableau(timeseries_path=ts_path, out_dir=out_dir, years=[2022, 2024], write_csv=True)
    assert len(list(out_dir.glob("tableau_*.csv"))) == 5
    unrelated = out_dir / "keep_me.csv"
    unrelated.write_text("do_not_delete\n", encoding="utf-8")

    # Second run with write_csv=False prunes all 5 stale tableau_*.csv while preserving Parquets
    # and leaving unrelated files untouched.
    paths = export_tableau(
        timeseries_path=ts_path, out_dir=out_dir, years=[2022, 2024], write_csv=False
    )
    assert len(paths) == 5
    assert list(out_dir.glob("tableau_*.csv")) == []
    assert len(list(out_dir.glob("tableau_*.parquet"))) == 5
    assert unrelated.is_file()


def test_r7_tableau_denom_sentinel_parity_on_new_applicants_and_excl_updates() -> None:
    """R7: Tableau combines denom_sentinel on New Applicants & Excl Updates matching state_rates."""
    from eavs.sentinels import clean_sentinels_and_summarize

    raw = pd.DataFrame(
        [
            # County A (75% voter base): normal reporting
            {
                "FIPSCode": "0100100000",
                "county_fips": "01001",
                "Jurisdiction_Name": "AUTAUGA",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "regist_tot": 75_000.0,
                "turnout_tot": 45_000.0,
                "turnout_mail": 500.0,
                "reg_tot": 1_000.0,
                "reg_valid": 450.0,
                "reg_updt": 500.0,
                "reg_rej": 50.0,
                "mail_ret": 500.0,
                "mail_rej_tot": 5.0,
                "prov_tot": 100.0,
                "prov_countfull": 80.0,
                "prov_countpart": 0.0,
                "prov_rej": 20.0,
                "prov_oth": 0.0,
                "remov_tot": 100.0,
            },
            # County B (25% voter base): reg_tot == 0, reg_rej == -77 (valid skip),
            # BUT reg_valid == -99 and reg_updt == -88 -> NOT verified zero for either derived rate!
            {
                "FIPSCode": "0100300000",
                "county_fips": "01003",
                "Jurisdiction_Name": "BALDWIN",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "regist_tot": 25_000.0,
                "turnout_tot": 15_000.0,
                "turnout_mail": 0.0,
                "reg_tot": 0.0,
                "reg_valid": -99.0,
                "reg_updt": -88.0,
                "reg_rej": -77.0,
                "mail_ret": 0.0,
                "mail_rej_tot": 0.0,
                "prov_tot": 0.0,
                "prov_countfull": -99.0,
                "prov_countpart": -99.0,
                "prov_rej": -77.0,
                "prov_oth": -77.0,
                "remov_tot": 0.0,
            },
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)
    cleaned, _, _, sent = clean_sentinels_and_summarize(raw)

    sr = aggregate_state_rates(cleaned, cvap=None, sentinels=sent, years=[2024]).iloc[0]
    tb = build_tableau_tables(cleaned, sentinels=sent, years=[2024])["rates"]

    for tb_metric, sr_col in (
        ("Applicants (New + Rejected)", "reg_rejection_rate_new_applicants"),
        ("Applicants (Excl Updates)", "reg_rejection_rate_excl_updates"),
        ("Provisional Rejected", "provisional_rejection_rate"),
    ):
        sub = tb[tb["Metric"] == tb_metric]
        tb_cov = float(sub["State_Coverage_Share"].iloc[0])
        sr_cov = float(sr[f"{sr_col}_coverage_share"])
        assert tb_cov == pytest.approx(0.75, abs=1e-12), f"{tb_metric} leaked VZD: {tb_cov}"
        assert tb_cov == pytest.approx(sr_cov, abs=1e-12)
        assert bool(sub["Meets_Coverage_Threshold"].iloc[0]) is False
        assert pd.isna(sr[sr_col])
