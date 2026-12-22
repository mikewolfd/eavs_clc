"""Regression tests for PR #35: coverage-guarded rates, Issue #30, and removal reasons."""

from __future__ import annotations

from pathlib import Path

from loguru import logger
import numpy as np
import pandas as pd
import pytest

import eavs.aggregate as agg_mod
from eavs.aggregate import (
    MIN_CVAP_COVERAGE_SHARE,
    SUM_COLS,
    aggregate_state_rates,
    build_matched_state_rate,
    combine_rate_sentinels,
    compute_excl_updates_denom,
    compute_matched_coverage,
    compute_new_app_denom,
    compute_provisional_denominator,
    compute_provisional_weight,
    reconciled_reg_rej_mask,
    verified_zero_denom_mask,
)
import eavs.sentinels as sentinels_mod
from eavs.sentinels import resolve_sentinel_ledger, sentinel_series_for_column

_CVAP = pd.DataFrame(
    {
        "state_join": [
            "Utah",
            "Pennsylvania",
            "Idaho",
            "California",
            "New Jersey",
            "Arkansas",
            "Oregon",
            "North Dakota",
            "South Dakota",
            "Kansas",
            "West Virginia",
            "Texas",
        ],
        "cvap_est": [
            2_200_000,
            9_900_000,
            1_400_000,
            26_000_000,
            6_500_000,
            2_200_000,
            3_200_000,
            589_500,
            680_000,
            2_100_000,
            1_400_000,
            19_500_000,
        ],
    }
)


def _row(state_full: str, state_abbr: str, year: int, **overrides: object) -> dict[str, object]:
    base: dict[str, object] = {c: 0 for c in SUM_COLS}
    base.update({"State_Full": state_full, "State_Abbr": state_abbr, "Year": year})
    base.update(overrides)
    return base


def test_partial_coverage_suppresses_utah_and_idaho_rates() -> None:
    ts = pd.DataFrame(
        [
            _row(
                "UTAH",
                "UT",
                2024,
                regist_tot=14_046,
                reg_tot=6_564,
                reg_rej=39,
                mail_ret=9_000,
                mail_rej_tot=90,
            ),
            _row(
                "UTAH",
                "UT",
                2024,
                regist_tot=709_030,
                reg_tot=313_899,
                reg_rej=np.nan,
                mail_ret=480_000,
                mail_rej_tot=4_800,
            ),
            _row("IDAHO", "ID", 2022, mail_ret=400, mail_rej_tot=1),
            _row("IDAHO", "ID", 2022, mail_ret=99_600, mail_rej_tot=np.nan),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2022, 2024])
    ut = out.query("State_Abbr == 'UT' and Year == 2024").iloc[0]
    id_row = out.query("State_Abbr == 'ID' and Year == 2022").iloc[0]

    assert pd.isna(ut["reg_rejection_rate"])
    assert ut["reg_rejection_rate_metric_coverage_share"] == pytest.approx(
        6_564 / (6_564 + 313_899)
    )
    assert ut["reg_rejection_rate_voter_base_coverage_share"] == pytest.approx(
        14_046 / (14_046 + 709_030)
    )
    assert ut["reg_rejection_rate_coverage_share"] == pytest.approx(14_046 / (14_046 + 709_030))
    assert int(ut["reg_rejection_rate_reporting_jurisdictions"]) == 1
    assert ut["mail_rejection_rate"] == pytest.approx(4_890 / 489_000)

    assert pd.isna(id_row["mail_rejection_rate"])
    assert id_row["mail_rejection_rate_coverage_share"] == pytest.approx(400 / 100_000)


def test_matched_rate_issue30_excl_updates_and_removal_reasons() -> None:
    ts = pd.DataFrame(
        [
            _row(
                "PENNSYLVANIA",
                "PA",
                2024,
                reg_tot=900,
                reg_updt=450,
                reg_rej=90,
                remov_tot=90,
                remov_moved=40,
                remov_death=20,
                remov_convic=5,
                remov_novote=15,
                remov_incomp=1,
                remov_voterreq=4,
                remov_duplicate=5,
            ),
            _row(
                "PENNSYLVANIA",
                "PA",
                2024,
                reg_tot=100,
                reg_updt=50,
                reg_rej=np.nan,
                remov_tot=10,
                remov_moved=5,
                remov_death=3,
                remov_novote=2,
            ),
        ]
    )
    pa = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2024]).iloc[0]

    # Matched rate is 90/900 = 10%, not naive 90/1000 = 9%.
    assert pa["reg_rejection_rate"] == pytest.approx(0.10)
    assert pa["reg_rejection_rate_coverage_share"] == pytest.approx(0.90)
    # Issue #30 update-adjusted rate: 90 / (900 - 450) = 20%.
    assert pa["reg_rejection_rate_excl_updates"] == pytest.approx(0.20)
    assert pa["remov_moved"] == pytest.approx(45)
    assert pa["remov_death"] == pytest.approx(23)
    assert pa["remov_duplicate"] == pytest.approx(5)


def test_noncircular_coverage_new_applicants_and_removal_other() -> None:
    ts = pd.DataFrame(
        [
            # 2022: reg_updt is NA (-66), so excl_updates is NA but new_applicants still works.
            _row(
                "PENNSYLVANIA",
                "PA",
                2022,
                reg_tot=1000,
                reg_valid=400,
                reg_updt=np.nan,
                reg_rej=100,
            ),
            # 2024: only 1 small county has reg_updt; coverage must NOT be circular 100%.
            _row(
                "UTAH",
                "UT",
                2024,
                reg_tot=100,
                reg_valid=40,
                reg_updt=50,
                reg_rej=10,
                remov_oth1=7,
                remov_oth2=3,
            ),
            _row(
                "UTAH",
                "UT",
                2024,
                reg_tot=900,
                reg_valid=400,
                reg_updt=np.nan,
                reg_rej=90,
                remov_oth3=5,
            ),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2022, 2024])
    pa22 = out.query("State_Abbr == 'PA' and Year == 2022").iloc[0]
    ut24 = out.query("State_Abbr == 'UT' and Year == 2024").iloc[0]

    assert pd.isna(pa22["reg_rejection_rate_excl_updates"])
    assert pa22["reg_rejection_rate_new_applicants"] == pytest.approx(100 / 500)

    # True reg_tot coverage for UT excl_updates is 100/1000 = 10%, so it MUST be suppressed.
    assert ut24["reg_rejection_rate_excl_updates_coverage_share"] == pytest.approx(0.10)
    assert pd.isna(ut24["reg_rejection_rate_excl_updates"])
    # Time-consistent new_applicants has 100% reg_tot coverage: (10+90) / (10+40+90+400) = 100/540.
    assert ut24["reg_rejection_rate_new_applicants"] == pytest.approx(100 / 540)
    assert ut24["remov_oth1"] + ut24["remov_oth2"] + ut24["remov_oth3"] == pytest.approx(15)


def test_provisional_denom_guards_incomplete_dispositions_and_preserves_nj_style() -> None:
    ts = pd.DataFrame(
        [
            # Good county in CA
            _row(
                "CALIFORNIA",
                "CA",
                2022,
                prov_tot=9_000,
                prov_countfull=8_000,
                prov_countpart=100,
                prov_rej=900,
                prov_oth=0,
            ),
            # San Bernardino pattern: prov_countfull/part/oth all NA while prov_tot > prov_rej.
            _row(
                "CALIFORNIA",
                "CA",
                2022,
                prov_tot=1_000,
                prov_countfull=np.nan,
                prov_countpart=np.nan,
                prov_rej=100,
                prov_oth=np.nan,
            ),
            # NJ 2020 / OR 2024 pattern: prov_countfull NA but non-rejected ballots are in prov_oth.
            _row(
                "NEW JERSEY",
                "NJ",
                2020,
                prov_tot=1_000,
                prov_countfull=np.nan,
                prov_countpart=np.nan,
                prov_rej=100,
                prov_oth=900,
            ),
            # SD 2022 with 100% matched coverage must NOT be arbitrarily nullified.
            _row(
                "SOUTH DAKOTA",
                "SD",
                2022,
                prov_tot=100,
                prov_countfull=30,
                prov_countpart=5,
                prov_rej=65,
                prov_oth=0,
            ),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2020, 2022])
    ca22 = out.query("State_Abbr == 'CA' and Year == 2022").iloc[0]
    nj20 = out.query("State_Abbr == 'NJ' and Year == 2020").iloc[0]
    sd22 = out.query("State_Abbr == 'SD' and Year == 2022").iloc[0]

    # Incomplete San Bernardino row is excluded, giving 900/9000 = 10% at 90% coverage.
    assert ca22["provisional_rejection_rate"] == pytest.approx(0.10)
    assert ca22["provisional_rejection_rate_coverage_share"] == pytest.approx(0.90)
    assert nj20["provisional_rejection_rate"] == pytest.approx(0.10)
    assert sd22["provisional_rejection_rate"] == pytest.approx(0.65)


def test_sentinel_shares_ar_reconciliation_oregon_not_applicable_and_nd_cvap_turnout() -> None:
    ts = pd.DataFrame(
        [
            # AR 2024 mixed state: County 1 reports 10; County 2 has -88 reconciling A3 == 0.
            {
                **_row(
                    "ARKANSAS", "AR", 2024, reg_tot=1_000, reg_valid=490, reg_updt=500, reg_rej=10
                ),
                "FIPSCode": "0500100000",
                "Jurisdiction_Name": "C1",
            },
            {
                **_row(
                    "ARKANSAS",
                    "AR",
                    2024,
                    reg_tot=4_000,
                    reg_valid=2_000,
                    reg_updt=2_000,
                    reg_rej=-88,
                ),
                "FIPSCode": "0500300000",
                "Jurisdiction_Name": "C2",
            },
            # OR 2024 statewide -88: must stay NA (not 0.0%) with not_applicable_share == 1.0.
            {
                **_row(
                    "OREGON",
                    "OR",
                    2024,
                    reg_tot=5_000,
                    reg_valid=3_000,
                    reg_updt=2_000,
                    reg_rej=-88,
                ),
                "FIPSCode": "4105100000",
                "Jurisdiction_Name": "MULTNOMAH",
            },
            # UT 2024 -99 non-reporting state: suppressed with not_available_share == 0.90.
            {
                **_row("UTAH", "UT", 2024, reg_tot=100, reg_valid=90, reg_rej=10),
                "FIPSCode": "4904100000",
                "Jurisdiction_Name": "SEVIER",
            },
            {
                **_row("UTAH", "UT", 2024, reg_tot=900, reg_valid=900, reg_rej=-99),
                "FIPSCode": "4903500000",
                "Jurisdiction_Name": "SALT LAKE",
            },
            # ND 2024: no voter registration (-88), valid turnout_tot -> CVAP turnout populated.
            {
                **_row(
                    "NORTH DAKOTA", "ND", 2024, turnout_tot=371_974, regist_tot=-88, regist_actv=-88
                ),
                "FIPSCode": "3801700000",
                "Jurisdiction_Name": "CASS",
            },
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2024])
    ar = out.query("State_Abbr == 'AR'").iloc[0]
    or_row = out.query("State_Abbr == 'OR'").iloc[0]
    ut = out.query("State_Abbr == 'UT'").iloc[0]
    nd = out.query("State_Abbr == 'ND'").iloc[0]

    assert ar["reg_rejection_rate"] == pytest.approx(10 / 5_000)
    assert ar["reg_rejection_rate_coverage_share"] == pytest.approx(1.0)

    assert pd.isna(or_row["reg_rejection_rate"])
    assert or_row["reg_rejection_rate_not_applicable_share"] == pytest.approx(1.0)
    assert or_row["reg_rejection_rate_not_available_share"] == pytest.approx(0.0)

    assert pd.isna(ut["reg_rejection_rate"])
    assert ut["reg_rejection_rate_not_available_share"] == pytest.approx(0.90)
    assert ut["reg_rejection_rate_not_applicable_share"] == pytest.approx(0.0)

    assert pd.isna(nd["turnout_rate"])
    assert nd["turnout_rate_cvap"] == pytest.approx(371_974 / 589_500)


def test_cleaned_timeseries_with_sentinel_ledger_and_actv_fallback_metadata() -> None:
    # Cleaned timeseries has NaN (not -88/-99), with codes provided via sentinel ledger.
    ts = pd.DataFrame(
        [
            {
                **_row(
                    "ARKANSAS",
                    "AR",
                    2024,
                    turnout_tot=500,
                    regist_tot=1_000,
                    regist_actv=np.nan,
                    reg_tot=1_000,
                    reg_valid=490,
                    reg_updt=500,
                    reg_rej=10,
                ),
                "FIPSCode": "0500100000",
                "Jurisdiction_Name": "C1",
            },
            {
                **_row(
                    "ARKANSAS",
                    "AR",
                    2024,
                    turnout_tot=2_000,
                    regist_tot=4_000,
                    regist_actv=np.nan,
                    reg_tot=4_000,
                    reg_valid=2_000,
                    reg_updt=2_000,
                    reg_rej=np.nan,
                ),
                "FIPSCode": "0500300000",
                "Jurisdiction_Name": "C2",
            },
        ]
    )
    ledger = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "AR",
                "FIPSCode": "0500300000",
                "Jurisdiction_Name": "C2",
                "reg_rej": -88,
            }
        ]
    )
    ar = aggregate_state_rates(ts=ts, cvap=_CVAP, sentinels=ledger, years=[2024]).iloc[0]
    assert ar["reg_rejection_rate"] == pytest.approx(10 / 5_000)
    assert ar["uses_regist_tot_fallback"]
    assert ar["turnout_rate_regist_actv"] == pytest.approx(2_500 / 5_000)
    assert ar["turnout_rate_regist_actv_coverage_share"] == pytest.approx(1.0)
    assert int(ar["turnout_rate_regist_actv_reporting_jurisdictions"]) == 2


def test_dual_coverage_suppresses_ks_bogus_zero_and_wv_missing_denom_mail() -> None:
    ts = pd.DataFrame(
        [
            # KS 2020: Johnson County reports mail_ret=0 despite turnout_mail=149_244 -> bogus zero.
            {
                **_row(
                    "KANSAS",
                    "KS",
                    2020,
                    regist_tot=100_000,
                    turnout_tot=70_000,
                    mail_ret=10_000,
                    mail_rej_tot=50,
                ),
                "turnout_mail": 10_000,
            },
            {
                **_row(
                    "KANSAS",
                    "KS",
                    2020,
                    regist_tot=400_000,
                    turnout_tot=300_000,
                    mail_ret=0,
                    mail_rej_tot=np.nan,
                ),
                "turnout_mail": 149_244,
            },
            # WV 2022: Kanawha County is missing mail_ret (NA) -> metric_cov >= 80%, vb_cov < 80%.
            {
                **_row(
                    "WEST VIRGINIA",
                    "WV",
                    2022,
                    regist_tot=70_000,
                    turnout_tot=35_000,
                    mail_ret=9_000,
                    mail_rej_tot=90,
                ),
                "turnout_mail": 8_900,
            },
            {
                **_row(
                    "WEST VIRGINIA",
                    "WV",
                    2022,
                    regist_tot=5_000,
                    turnout_tot=2_500,
                    mail_ret=1_000,
                    mail_rej_tot=np.nan,
                ),
                "turnout_mail": 1_000,
            },
            {
                **_row(
                    "WEST VIRGINIA",
                    "WV",
                    2022,
                    regist_tot=25_000,
                    turnout_tot=12_500,
                    mail_ret=np.nan,
                    mail_rej_tot=9,
                ),
                "turnout_mail": 500,
            },
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2020, 2022])
    ks20 = out.query("State_Abbr == 'KS' and Year == 2020").iloc[0]
    wv22 = out.query("State_Abbr == 'WV' and Year == 2022").iloc[0]

    assert ks20["mail_rejection_rate_metric_coverage_share"] == pytest.approx(1.0)
    assert ks20["mail_rejection_rate_voter_base_coverage_share"] == pytest.approx(70_000 / 370_000)
    assert pd.isna(ks20["mail_rejection_rate"])

    assert wv22["mail_rejection_rate_metric_coverage_share"] == pytest.approx(0.90)
    assert wv22["mail_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.70)
    assert pd.isna(wv22["mail_rejection_rate"])


def test_verified_zero_denom_preserves_sd_provisional_and_nd_missing_regist_tot() -> None:
    ts = pd.DataFrame(
        [
            # SD 2022: County 1 has provisionals; County 2 has prov_tot=0 with -77 valid skips;
            # County 3 has prov_tot=0 with 0 parts; County 4 (Yankton) has prov_tot=1, NA rej.
            _row(
                "SOUTH DAKOTA",
                "SD",
                2022,
                regist_tot=400_000,
                turnout_tot=200_000,
                prov_tot=100,
                prov_countfull=35,
                prov_rej=65,
            ),
            _row(
                "SOUTH DAKOTA",
                "SD",
                2022,
                regist_tot=200_000,
                turnout_tot=100_000,
                prov_tot=0,
                prov_countfull=-77,
                prov_countpart=-77,
                prov_rej=-77,
                prov_oth=np.nan,
            ),
            _row(
                "SOUTH DAKOTA",
                "SD",
                2022,
                regist_tot=44_000,
                turnout_tot=22_000,
                prov_tot=0,
                prov_countfull=0,
                prov_countpart=0,
                prov_rej=0,
                prov_oth=0,
            ),
            _row(
                "SOUTH DAKOTA",
                "SD",
                2022,
                regist_tot=16_000,
                turnout_tot=8_000,
                prov_tot=1,
                prov_countfull=np.nan,
                prov_countpart=np.nan,
                prov_rej=np.nan,
                prov_oth=0,
            ),
            # ND 2024: regist_tot=-88 (NA), turnout_tot > 0 -> voter-base cov uses turnout_tot=1.0.
            _row(
                "NORTH DAKOTA",
                "ND",
                2024,
                regist_tot=-88,
                turnout_tot=371_974,
                mail_ret=100_000,
                mail_rej_tot=500,
            ),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2022, 2024])
    sd22 = out.query("State_Abbr == 'SD' and Year == 2022").iloc[0]
    nd24 = out.query("State_Abbr == 'ND' and Year == 2024").iloc[0]

    assert sd22["provisional_rejection_rate"] == pytest.approx(0.65)
    assert sd22["provisional_rejection_rate_voter_base_coverage_share"] == pytest.approx(
        644_000 / 660_000
    )

    assert nd24["mail_rejection_rate"] == pytest.approx(0.005)
    assert nd24["mail_rejection_rate_coverage_share"] == pytest.approx(1.0)
    assert nd24["turnout_rate_cvap_coverage_share"] == pytest.approx(1.0)
    assert nd24["turnout_rate_cvap"] == pytest.approx(371_974 / 589_500)


def test_bell_tx_provisional_na_ut_washington_guard_and_zero_denom_anomaly_exclusion() -> None:
    # TX 2022 Bell County: prov_tot/prov_rej/prov_countfull all -99/NA, only prov_countpart == 0.
    bell_df = pd.DataFrame(
        [
            _row(
                "TEXAS",
                "TX",
                2022,
                prov_tot=-99,
                prov_countfull=-99,
                prov_countpart=0,
                prov_rej=-99,
                prov_oth=np.nan,
            )
        ]
    )
    assert pd.isna(compute_provisional_denominator(bell_df).iloc[0])

    # UT 2022 Washington County: prereg-only row with reg_valid=-99 and reg_rej=-88 stays NA.
    ut_df = pd.DataFrame(
        [
            {
                **_row("UTAH", "UT", 2022, reg_tot=1_000, reg_valid=990, reg_rej=10),
                "reg_prereg": 0,
            },
            {
                **_row("UTAH", "UT", 2022, reg_tot=1_596, reg_valid=-99, reg_rej=-88),
                "reg_prereg": 1_596,
            },
        ]
    )
    reg_rej_clean = pd.to_numeric(ut_df["reg_rej"], errors="coerce").where(lambda s: s >= 0)
    reg_rej_sent = pd.Series([np.nan, -88.0], index=ut_df.index)
    assert not reconciled_reg_rej_mask(ut_df, reg_rej_clean, reg_rej_sent).any()

    # denom == 0 & numer > 0 anomaly (AR 2024 Crittenden pattern): excluded from sums & coverage.
    anom_df = pd.DataFrame(
        [
            _row(
                "ARKANSAS",
                "AR",
                2024,
                regist_tot=90_000,
                turnout_tot=45_000,
                mail_ret=1_000,
                mail_rej_tot=10,
            ),
            _row(
                "ARKANSAS",
                "AR",
                2024,
                regist_tot=10_000,
                turnout_tot=5_000,
                mail_ret=0,
                mail_rej_tot=26,
            ),
        ]
    )
    ar24 = aggregate_state_rates(ts=anom_df, cvap=_CVAP, years=[2024]).iloc[0]
    assert ar24["mail_rejection_rate"] == pytest.approx(10 / 1_000)
    assert ar24["mail_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.90)
    assert ar24["mail_rejection_rate_coverage_share"] == pytest.approx(0.90)


def test_cvap_coverage_gating_and_cvap_none_decoupling() -> None:
    assert MIN_CVAP_COVERAGE_SHARE == pytest.approx(0.95)
    ts = pd.DataFrame(
        [
            # UT 2022 pattern: 88% turnout covered by regist_tot (< 95% CVAP threshold) ->
            # registration_rate suppressed by default while matched turnout_rate (80% gate) stays!
            _row("UTAH", "UT", 2022, regist_tot=1_600_000, turnout_tot=880_000),
            _row("UTAH", "UT", 2022, regist_tot=np.nan, turnout_tot=120_000),
            # AR 2024 pattern: 94.96% regist_tot covered by turnout_tot (< 95% CVAP threshold) ->
            # turnout_rate_cvap suppressed by default, raw counts & coverage share preserved.
            _row("ARKANSAS", "AR", 2024, regist_tot=949_600, turnout_tot=600_000),
            _row("ARKANSAS", "AR", 2024, regist_tot=50_400, turnout_tot=np.nan),
            # Exact 95.0% boundary (PA 2024): NOT strictly below 0.95 -> stays populated!
            _row("PENNSYLVANIA", "PA", 2024, regist_tot=950_000, turnout_tot=600_000),
            _row("PENNSYLVANIA", "PA", 2024, regist_tot=50_000, turnout_tot=np.nan),
            # Low-coverage state (<80%): both CVAP rates suppressed.
            _row("IDAHO", "ID", 2024, regist_tot=700_000, turnout_tot=500_000),
            _row("IDAHO", "ID", 2024, regist_tot=np.nan, turnout_tot=300_000),
            _row("IDAHO", "ID", 2024, regist_tot=300_000, turnout_tot=np.nan),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2022, 2024])
    ut22 = out.query("State_Abbr == 'UT' and Year == 2022").iloc[0]
    ar24 = out.query("State_Abbr == 'AR' and Year == 2024").iloc[0]
    pa24 = out.query("State_Abbr == 'PA' and Year == 2024").iloc[0]
    id24 = out.query("State_Abbr == 'ID' and Year == 2024").iloc[0]

    # Default 0.95 CVAP gate suppresses UT 2022 (88%) and AR 2024 (94.96%), preserving counts/cov.
    assert ut22["registration_rate_coverage_share"] == pytest.approx(0.88)
    assert pd.isna(ut22["registration_rate"])
    assert ut22["regist_tot"] == pytest.approx(1_600_000)
    assert ut22["turnout_rate"] == pytest.approx(880_000 / 1_600_000)

    assert ar24["turnout_rate_cvap_coverage_share"] == pytest.approx(0.9496)
    assert pd.isna(ar24["turnout_rate_cvap"])
    assert ar24["turnout_tot"] == pytest.approx(600_000)

    # Exact 95.0% boundary passes the full-state CVAP gate.
    assert pa24["turnout_rate_cvap_coverage_share"] == pytest.approx(0.95)
    assert pa24["turnout_rate_cvap"] == pytest.approx(600_000 / 9_900_000)

    assert id24["registration_rate_coverage_share"] == pytest.approx(500_000 / 800_000)
    assert id24["turnout_rate_cvap_coverage_share"] == pytest.approx(700_000 / 1_000_000)
    assert pd.isna(id24["registration_rate"])
    assert pd.isna(id24["turnout_rate_cvap"])

    # Custom min_cvap_coverage_share=0.85 restores non-inverted UT 2022 and AR 2024 rates.
    custom = aggregate_state_rates(
        ts=ts, cvap=_CVAP, years=[2022, 2024], min_cvap_coverage_share=0.85
    )
    ut22_c = custom.query("State_Abbr == 'UT' and Year == 2022").iloc[0]
    ar24_c = custom.query("State_Abbr == 'AR' and Year == 2024").iloc[0]
    id24_c = custom.query("State_Abbr == 'ID' and Year == 2024").iloc[0]
    assert ut22_c["registration_rate"] == pytest.approx(1_600_000 / 2_200_000)
    assert ar24_c["turnout_rate_cvap"] == pytest.approx(600_000 / 2_200_000)
    assert pd.isna(id24_c["registration_rate"])
    assert pd.isna(id24_c["turnout_rate_cvap"])

    # Decoupling: cvap=None runs cleanly for non-CVAP rates and sets CVAP columns to NA.
    no_cvap = aggregate_state_rates(ts=ts, cvap=None, years=[2022, 2024])
    assert len(no_cvap) == 4
    assert no_cvap["cvap_est"].isna().all()
    assert no_cvap["registration_rate"].isna().all()
    assert no_cvap["turnout_rate_cvap"].isna().all()
    assert no_cvap.query("State_Abbr == 'UT'")["turnout_rate"].iloc[0] == pytest.approx(
        880_000 / 1_600_000
    )


def test_cvap_monotonic_registration_inversion_guard_at_all_thresholds() -> None:
    """Hard invariant: registration_rate < active_registration_rate is NEVER emitted."""
    ts = pd.DataFrame(
        [
            # UT 2022 empirical pattern: Davis & Morgan Counties omit regist_tot (-99) while
            # reporting regist_actv -> regist_tot (1,614,198; 87.85% cov) < regist_actv (1,690,442;
            # 100% cov), inverting registration_rate < active_registration_rate.
            _row(
                "UTAH",
                "UT",
                2022,
                regist_tot=1_614_198,
                regist_actv=1_491_117,
                turnout_tot=943_797,
            ),
            _row(
                "UTAH",
                "UT",
                2022,
                regist_tot=-99,
                regist_actv=191_890,
                turnout_tot=125_335,
            ),
            _row(
                "UTAH",
                "UT",
                2022,
                regist_tot=-99,
                regist_actv=7_435,
                turnout_tot=5_212,
            ),
            # Equal-coverage upstream contradiction (100% coverage for both, regist_tot < actv):
            # monotonic invariant must still suppress registration_rate while keeping active rate.
            _row(
                "KANSAS",
                "KS",
                2024,
                regist_tot=1_500_000,
                regist_actv=1_550_000,
                turnout_tot=1_200_000,
            ),
            # Exact equality (regist_tot == regist_actv at 100% coverage): valid, NOT suppressed.
            _row(
                "IDAHO",
                "ID",
                2024,
                regist_tot=1_000_000,
                regist_actv=1_000_000,
                turnout_tot=800_000,
            ),
        ]
    )

    # Check default (0.95) AND lowered thresholds (0.80, 0.0): inversion is NEVER emitted!
    for thresh in (0.95, 0.80, 0.0):
        out = aggregate_state_rates(
            ts=ts, cvap=_CVAP, years=[2022, 2024], min_cvap_coverage_share=thresh
        ).set_index(["State_Abbr", "Year"])

        ut22 = out.loc[("UT", 2022)]
        assert pd.isna(ut22["registration_rate"])
        assert ut22["active_registration_rate"] == pytest.approx(1_690_442 / 2_200_000)
        assert ut22["registration_rate_coverage_share"] == pytest.approx(943_797 / 1_074_344)
        assert ut22["active_registration_rate_coverage_share"] == pytest.approx(1.0)
        assert ut22["regist_tot"] == pytest.approx(1_614_198)
        assert ut22["regist_actv"] == pytest.approx(1_690_442)

        ks24 = out.loc[("KS", 2024)]
        assert pd.isna(ks24["registration_rate"])
        assert ks24["active_registration_rate"] == pytest.approx(1_550_000 / 2_100_000)
        assert ks24["registration_rate_coverage_share"] == pytest.approx(1.0)

        id24 = out.loc[("ID", 2024)]
        assert id24["registration_rate"] == pytest.approx(1_000_000 / 1_400_000)
        assert id24["active_registration_rate"] == pytest.approx(1_000_000 / 1_400_000)

        both = out["registration_rate"].notna() & out["active_registration_rate"].notna()
        assert not (
            out.loc[both, "registration_rate"] < out.loc[both, "active_registration_rate"]
        ).any()


def test_mail_verified_zero_fails_closed_when_turnout_mail_missing_or_sentinel() -> None:
    # mail_ret == 0 only counts as verified zero when turnout_mail == 0 explicitly;
    # -99, string sentinels, or an absent turnout_mail column must fail closed (False).
    ts_sent = pd.DataFrame(
        [
            {
                **_row(
                    "KANSAS",
                    "KS",
                    2020,
                    regist_tot=50_000,
                    turnout_tot=30_000,
                    mail_ret=1_000,
                    mail_rej_tot=10,
                ),
                "turnout_mail": 1_000,
            },
            {
                **_row(
                    "KANSAS",
                    "KS",
                    2020,
                    regist_tot=25_000,
                    turnout_tot=15_000,
                    mail_ret=0,
                    mail_rej_tot=0,
                ),
                "turnout_mail": -99,
            },
            {
                **_row(
                    "KANSAS",
                    "KS",
                    2020,
                    regist_tot=25_000,
                    turnout_tot=15_000,
                    mail_ret=0,
                    mail_rej_tot=0,
                ),
                "turnout_mail": "DATA NOT AVAILABLE",
            },
        ]
    )
    mask_sent = verified_zero_denom_mask(
        ts_sent, "mail", ts_sent["mail_ret"], ts_sent["mail_rej_tot"]
    )
    assert mask_sent.tolist() == [False, False, False]
    out_sent = aggregate_state_rates(ts=ts_sent, cvap=None, years=[2020]).iloc[0]
    assert out_sent["mail_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(out_sent["mail_rejection_rate"])

    # Absent turnout_mail column also fails closed.
    ts_absent = ts_sent.drop(columns=["turnout_mail"])
    mask_absent = verified_zero_denom_mask(
        ts_absent, "mail", ts_absent["mail_ret"], ts_absent["mail_rej_tot"]
    )
    assert mask_absent.tolist() == [False, False, False]
    out_absent = aggregate_state_rates(ts=ts_absent, cvap=None, years=[2020]).iloc[0]
    assert out_absent["mail_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(out_absent["mail_rejection_rate"])

    # Explicit turnout_mail == 0 DOES count as verified zero.
    ts_ok = ts_sent.copy()
    ts_ok["turnout_mail"] = [1_000, 0, 0]
    mask_ok = verified_zero_denom_mask(ts_ok, "mail", ts_ok["mail_ret"], ts_ok["mail_rej_tot"])
    assert mask_ok.tolist() == [False, True, True]
    out_ok = aggregate_state_rates(ts=ts_ok, cvap=None, years=[2020]).iloc[0]
    assert out_ok["mail_rejection_rate_voter_base_coverage_share"] == pytest.approx(1.0)
    assert out_ok["mail_rejection_rate"] == pytest.approx(10 / 1_000)


def test_reconciled_reg_rej_mask_null_group_keys_and_main_without_cvap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Null State_Abbr/Year row must never coerce NaN -> True in groupby().transform("any").
    ts_null = pd.DataFrame(
        [
            _row("ARKANSAS", "AR", 2024, reg_tot=1_000, reg_valid=990, reg_rej=10),
            {
                **_row("ARKANSAS", "AR", 2024, reg_tot=500, reg_valid=500, reg_rej=-88),
                "State_Abbr": None,
                "Year": None,
            },
        ]
    )
    clean = pd.to_numeric(ts_null["reg_rej"], errors="coerce").where(lambda s: s >= 0)
    sent = pd.Series([np.nan, -88.0], index=ts_null.index)
    assert reconciled_reg_rej_mask(ts_null, clean, sent).tolist() == [False, False]

    # main() without CVAP writes state_rates.parquet and logs CVAP-absent message.
    ts_path = tmp_path / "timeseries.parquet"
    out_path = tmp_path / "processed" / "state_rates.parquet"
    pd.DataFrame(
        [
            _row(
                "ALABAMA",
                "AL",
                2024,
                regist_tot=1_000,
                turnout_tot=700,
                mail_ret=100,
                mail_rej_tot=2,
            )
        ]
    ).to_parquet(ts_path, index=False)
    monkeypatch.setattr(agg_mod, "TIMESERIES_PATH", ts_path)
    monkeypatch.setattr(sentinels_mod, "SENTINELS_PATH", tmp_path / "missing_sentinels.parquet")
    monkeypatch.setattr(agg_mod, "STATE_CVAP_PARQUET_PATH", tmp_path / "missing_cvap.parquet")
    monkeypatch.setattr(agg_mod, "PROCESSED_DATA_DIR", out_path.parent)
    monkeypatch.setattr(agg_mod, "OUTPUT_PATH", out_path)

    messages: list[str] = []
    sink_id = logger.add(lambda msg: messages.append(str(msg)))
    try:
        agg_mod.main([])
    finally:
        logger.remove(sink_id)

    assert out_path.exists()
    saved = pd.read_parquet(out_path)
    assert saved["cvap_est"].isna().all()
    assert saved["cvap_moe"].isna().all()
    assert saved["cvap_vintage"].isna().all()
    assert saved["race_schema_vintage"].isna().all()
    assert saved["registration_rate"].isna().all()
    assert saved["active_registration_rate"].isna().all()
    assert saved["turnout_rate_cvap"].isna().all()
    assert saved["mail_rejection_rate"].iloc[0] == pytest.approx(0.02)
    assert any("CVAP data absent" in m for m in messages)
    assert not any("No states with registration_rate > 1.0" in m for m in messages)


def test_year_matched_cvap_dual_turnout_active_reg_and_territories() -> None:
    ts = pd.DataFrame(
        [
            # ND across 2020/2022/2024: no voter registration (-88) -> CVAP turnout populated,
            # active_registration_rate & registration_rate NA, distinct prior-year CVAPs!
            _row("NORTH DAKOTA", "ND", 2020, turnout_tot=360_000, regist_tot=-88, regist_actv=-88),
            _row("NORTH DAKOTA", "ND", 2022, turnout_tot=240_000, regist_tot=-88, regist_actv=-88),
            _row("NORTH DAKOTA", "ND", 2024, turnout_tot=371_974, regist_tot=-88, regist_actv=-88),
            # DC 2024: full active & total registration reporting.
            _row(
                "DISTRICT OF COLUMBIA",
                "DC",
                2024,
                turnout_tot=325_000,
                regist_tot=450_000,
                regist_actv=420_000,
            ),
            # UT 2024: regist_tot 100% covered, regist_actv only 70% covered -> active rate
            # MUST be suppressed (NO fallback to regist_tot!), while registration_rate stays set.
            _row(
                "UTAH",
                "UT",
                2024,
                turnout_tot=400_000,
                regist_tot=700_000,
                regist_actv=630_000,
            ),
            _row(
                "UTAH",
                "UT",
                2024,
                turnout_tot=100_000,
                regist_tot=300_000,
                regist_actv=np.nan,
            ),
            # AR 2024: regist_actv completely missing -> uses_regist_tot_fallback=True for
            # turnout_rate_regist_actv, but active_registration_rate MUST stay NA!
            _row(
                "ARKANSAS",
                "AR",
                2024,
                turnout_tot=1_200_000,
                regist_tot=1_800_000,
                regist_actv=np.nan,
            ),
            # Territories AS/GU/MP/VI: cleanly NA for all CVAP columns & rates.
            _row(
                "AMERICAN SAMOA",
                "AS",
                2024,
                turnout_tot=10_000,
                regist_tot=15_000,
                regist_actv=14_000,
            ),
            _row("GUAM", "GU", 2024, turnout_tot=30_000, regist_tot=55_000, regist_actv=50_000),
            _row(
                "NORTHERN MARIANA ISLANDS",
                "MP",
                2024,
                turnout_tot=12_000,
                regist_tot=18_000,
                regist_actv=17_000,
            ),
            _row(
                "U.S. VIRGIN ISLANDS",
                "VI",
                2024,
                turnout_tot=20_000,
                regist_tot=40_000,
                regist_actv=35_000,
            ),
        ]
    )
    year_cvap = pd.DataFrame(
        {
            "Year": [2020, 2022, 2024, 2024, 2024, 2024],
            "State_Abbr": ["ND", "ND", "ND", "DC", "UT", "AR"],
            "state_join": [
                "North Dakota",
                "North Dakota",
                "North Dakota",
                "District of Columbia",
                "Utah",
                "Arkansas",
            ],
            "cvap_est": [567_545, 576_588, 589_860, 508_689, 2_300_000, 2_250_000],
            "cvap_moe": [3_405, 2_518, 3_270, 3_565, 12_000, 11_000],
            "cvap_vintage": [2019, 2021, 2023, 2023, 2023, 2023],
            "race_schema_vintage": ["spd15_1997"] * 6,
        }
    )

    out = aggregate_state_rates(ts=ts, cvap=year_cvap, years=[2020, 2022, 2024]).set_index(
        ["State_Abbr", "Year"]
    )
    assert "state_join" not in out.columns

    # Mandatory dual turnout + CVAP provenance columns always exposed.
    for col in (
        "turnout_rate_cvap",
        "turnout_rate",
        "turnout_rate_regist_actv",
        "registration_rate",
        "active_registration_rate",
        "active_registration_rate_coverage_share",
        "cvap_est",
        "cvap_moe",
        "cvap_vintage",
        "race_schema_vintage",
        "has_cvap",
    ):
        assert col in out.columns
    assert out["has_cvap"].dtype == bool
    assert not out["has_cvap"].isna().any()
    matched_keys = (
        ("ND", 2020),
        ("ND", 2022),
        ("ND", 2024),
        ("DC", 2024),
        ("UT", 2024),
        ("AR", 2024),
    )
    for matched_key in matched_keys:
        assert bool(out.loc[matched_key, "has_cvap"]) is True

    # Prior-year mapping: 2020->2019, 2022->2021, 2024->2023.
    assert out.loc[("ND", 2020), "cvap_vintage"] == 2019
    assert out.loc[("ND", 2020), "cvap_est"] == pytest.approx(567_545)
    assert out.loc[("ND", 2020), "cvap_moe"] == pytest.approx(3_405)
    assert out.loc[("ND", 2020), "turnout_rate_cvap"] == pytest.approx(360_000 / 567_545)
    assert out.loc[("ND", 2022), "cvap_vintage"] == 2021
    assert out.loc[("ND", 2022), "turnout_rate_cvap"] == pytest.approx(240_000 / 576_588)
    assert out.loc[("ND", 2024), "cvap_vintage"] == 2023
    assert out.loc[("ND", 2024), "turnout_rate_cvap"] == pytest.approx(371_974 / 589_860)
    assert pd.isna(out.loc[("ND", 2024), "active_registration_rate"])
    assert pd.isna(out.loc[("ND", 2024), "registration_rate"])
    assert pd.isna(out.loc[("ND", 2024), "turnout_rate"])

    # DC 2024: all three turnout rates + active_registration_rate populated.
    dc = out.loc[("DC", 2024)]
    assert dc["cvap_est"] == pytest.approx(508_689)
    assert dc["cvap_moe"] == pytest.approx(3_565)
    assert dc["race_schema_vintage"] == "spd15_1997"
    assert dc["active_registration_rate_coverage_share"] == pytest.approx(1.0)
    assert dc["active_registration_rate"] == pytest.approx(420_000 / 508_689)
    assert dc["registration_rate"] == pytest.approx(450_000 / 508_689)
    assert dc["turnout_rate_cvap"] == pytest.approx(325_000 / 508_689)
    assert dc["turnout_rate"] == pytest.approx(325_000 / 450_000)
    assert dc["turnout_rate_regist_actv"] == pytest.approx(325_000 / 420_000)

    # UT 2024: partial active coverage (min(700/1000, 400/500) = 0.70 < 0.80) suppresses
    # active_registration_rate without suppressing registration_rate.
    ut = out.loc[("UT", 2024)]
    assert ut["active_registration_rate_coverage_share"] == pytest.approx(0.70)
    assert pd.isna(ut["active_registration_rate"])
    assert ut["registration_rate"] == pytest.approx(1_000_000 / 2_300_000)

    # AR 2024: missing regist_actv falls back for turnout_rate_regist_actv ONLY.
    ar = out.loc[("AR", 2024)]
    assert bool(ar["uses_regist_tot_fallback"])
    assert ar["turnout_rate_regist_actv"] == pytest.approx(1_200_000 / 1_800_000)
    assert pd.isna(ar["active_registration_rate"])

    # Territories AS/GU/MP/VI cleanly NA with has_cvap=False.
    for terr in ("AS", "GU", "MP", "VI"):
        row = out.loc[(terr, 2024)]
        assert bool(row["has_cvap"]) is False
        assert pd.isna(row["cvap_est"])
        assert pd.isna(row["cvap_moe"])
        assert pd.isna(row["cvap_vintage"])
        assert pd.isna(row["race_schema_vintage"])
        assert pd.isna(row["registration_rate"])
        assert pd.isna(row["active_registration_rate"])
        assert pd.isna(row["turnout_rate_cvap"])


def test_cvap_vintage_derivation_state_join_merge_legacy_backcompat_and_dup_guard() -> None:
    ts = pd.DataFrame(
        [
            _row("NORTH DAKOTA", "ND", 2020, turnout_tot=360_000, regist_tot=-88, regist_actv=-88),
            _row("NORTH DAKOTA", "ND", 2024, turnout_tot=371_974, regist_tot=-88, regist_actv=-88),
        ]
    )

    # cvap_vintage without Year + state_join without State_Abbr (minimal fixture omitting moe/race).
    minimal_vintage = pd.DataFrame(
        {
            "cvap_vintage": [2019, 2023],
            "state_join": ["North Dakota", "North Dakota"],
            "cvap_est": [567_545, 589_860],
        }
    )
    out_min = aggregate_state_rates(ts=ts, cvap=minimal_vintage, years=[2020, 2024]).set_index(
        "Year"
    )
    assert out_min.loc[2020, "turnout_rate_cvap"] == pytest.approx(360_000 / 567_545)
    assert out_min.loc[2024, "turnout_rate_cvap"] == pytest.approx(371_974 / 589_860)
    assert out_min["cvap_moe"].isna().all()
    assert out_min["race_schema_vintage"].isna().all()
    assert out_min.loc[2020, "cvap_vintage"] == 2019
    assert out_min.loc[2024, "cvap_vintage"] == 2023

    # Legacy 2-column ["state_join", "cvap_est"] still works identically and backfills metadata NA.
    out_legacy = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2020, 2024]).set_index("Year")
    assert out_legacy.loc[2020, "turnout_rate_cvap"] == pytest.approx(360_000 / 589_500)
    assert out_legacy.loc[2024, "turnout_rate_cvap"] == pytest.approx(371_974 / 589_500)
    assert out_legacy["cvap_moe"].isna().all()
    assert out_legacy["cvap_vintage"].isna().all()
    assert out_legacy["race_schema_vintage"].isna().all()

    # Duplicate right keys fail fast.
    dup_cvap = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["ND", "ND"],
            "cvap_est": [589_860, 589_861],
        }
    )
    with pytest.raises(ValueError, match="Duplicate"):
        aggregate_state_rates(ts=ts, cvap=dup_cvap, years=[2024])


def test_load_cvap_parquet_only_and_rejects_legacy_csv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert not hasattr(agg_mod, "CVAP_PATH")
    assert not hasattr(agg_mod, "_load_legacy_cvap_csv")

    pq_path = tmp_path / "state_cvap_1yr.parquet"
    csv_path = tmp_path / "State.csv"

    pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["ND"],
            "state_join": ["North Dakota"],
            "cvap_est": [589_860],
            "cvap_moe": [3_270],
            "cvap_vintage": [2023],
            "race_schema_vintage": ["spd15_1997"],
        }
    ).to_parquet(pq_path, index=False)

    csv_path.write_text(
        "geoname,lntitle,cvap_est\nNorth Dakota,Total,589500\nNorth Dakota,White Alone,450000\n",
        encoding="latin1",
    )

    # Explicit Parquet loads cleanly; legacy CSV is rejected.
    df_pq = agg_mod.load_cvap(pq_path)
    assert int(df_pq["cvap_est"].iloc[0]) == 589_860
    assert int(df_pq["cvap_vintage"].iloc[0]) == 2023

    with pytest.raises(ValueError, match="Unsupported CVAP file"):
        agg_mod.load_cvap(csv_path)

    # Default loads STATE_CVAP_PARQUET_PATH when present, else returns empty DataFrame.
    monkeypatch.setattr(agg_mod, "STATE_CVAP_PARQUET_PATH", pq_path)
    assert "cvap_vintage" in agg_mod.load_cvap().columns

    monkeypatch.setattr(agg_mod, "STATE_CVAP_PARQUET_PATH", tmp_path / "missing.parquet")
    assert agg_mod.load_cvap().empty


def test_sentinel_series_prefers_eavs_row_id_for_duplicate_rows_and_falls_back() -> None:
    # Reproduces 2004 WI (null FIPS) and 2012 NH duplicate 4-tuple rows; eavs_row_id must
    # preserve both rows without colliding on drop_duplicates(subset=4-tuple).
    ts = pd.DataFrame(
        {
            "eavs_row_id": [
                "2004|WI|NA|APPLETON|1",
                "2004|WI|NA|APPLETON|2",
                "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|1",
                "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|2",
            ],
            "Year": [2004, 2004, 2012, 2012],
            "State_Abbr": ["WI", "WI", "NH", "NH"],
            "FIPSCode": [pd.NA, pd.NA, "33007", "33007"],
            "Jurisdiction_Name": [
                "APPLETON",
                "APPLETON",
                "THOMPSON & MESERVE'S PURCHASE 00",
                "THOMPSON & MESERVE'S PURCHASE 00",
            ],
            "reg_rej": [np.nan, np.nan, np.nan, 0.0],
        }
    )
    sentinels = pd.DataFrame(
        {
            "eavs_row_id": [
                "2004|WI|NA|APPLETON|1",
                "2004|WI|NA|APPLETON|2",
                "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|1",
            ],
            "Year": [2004, 2004, 2012],
            "State_Abbr": ["WI", "WI", "NH"],
            "FIPSCode": [pd.NA, pd.NA, "33007"],
            "Jurisdiction_Name": [
                "APPLETON",
                "APPLETON",
                "THOMPSON & MESERVE'S PURCHASE 00",
            ],
            "reg_rej": [-99, -88, -77],
        }
    )
    resolved = sentinel_series_for_column(ts, "reg_rej", sentinels=sentinels)
    assert resolved.iloc[0] == -99.0
    assert resolved.iloc[1] == -88.0
    assert resolved.iloc[2] == -77.0
    assert pd.isna(resolved.iloc[3])

    # Backwards-compatible 4-tuple fallback when eavs_row_id is absent or all-null.
    ts_legacy = ts.iloc[[0, 2]].drop(columns=["eavs_row_id"]).reset_index(drop=True)
    sent_legacy = sentinels.iloc[[0, 2]].assign(eavs_row_id=pd.NA)
    fallback = sentinel_series_for_column(ts_legacy, "reg_rej", sentinels=sent_legacy)
    assert fallback.iloc[0] == -99.0
    assert fallback.iloc[1] == -77.0
    assert fallback.dtype == np.dtype("float64")

    # P0-1: Arrow-backed sentinel column + raw_series must still return plain numpy float64.
    import pyarrow as pa

    ts_arrow = ts.iloc[[0, 2]].copy().reset_index(drop=True)
    ts_arrow["reg_rej"] = pd.Series([pd.NA, -66], dtype=pd.ArrowDtype(pa.int64()))
    sent_arrow = sentinels.iloc[[0, 2]].copy().reset_index(drop=True)
    sent_arrow["reg_rej"] = sent_arrow["reg_rej"].astype(pd.ArrowDtype(pa.int8()))
    arrow_out = sentinel_series_for_column(
        ts_arrow, "reg_rej", raw_series=ts_arrow["reg_rej"], sentinels=sent_arrow
    )
    assert arrow_out.dtype == np.dtype("float64")
    assert arrow_out.iloc[0] == -99.0
    assert arrow_out.iloc[1] == -66.0

    # P1-2: partial-null, empty-string, and duplicate eavs_row_id on ts (or partial-null on sub)
    # must fall back cleanly to the 4-tuple key instead of mismatching or silently dropping rows.
    base_ts = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["AL", "AL"],
            "FIPSCode": ["0100100000", "0100300000"],
            "Jurisdiction_Name": ["AUTAUGA", "BALDWIN"],
        }
    )
    base_sent = pd.DataFrame(
        {
            "eavs_row_id": ["ID_A", "ID_B"],
            "Year": [2024, 2024],
            "State_Abbr": ["AL", "AL"],
            "FIPSCode": ["0100100000", "0100300000"],
            "Jurisdiction_Name": ["AUTAUGA", "BALDWIN"],
            "reg_rej": [-99, -88],
        }
    )
    for bad_ids in (
        ["WRONG_1", pd.NA],  # partial-null on ts
        ["WRONG_1", "   "],  # empty/whitespace on ts
        ["DUP_ID", "DUP_ID"],  # duplicate eavs_row_id on ts
    ):
        ts_bad = base_ts.assign(eavs_row_id=bad_ids)
        out = sentinel_series_for_column(ts_bad, "reg_rej", sentinels=base_sent)
        assert out.tolist() == [-99.0, -88.0]

    # Partial-null / empty eavs_row_id on sentinel ledger sub also falls back to 4-tuple.
    ts_ok = base_ts.assign(eavs_row_id=["STALE_A", "STALE_B"])
    for bad_sub_ids in (["ID_A", pd.NA], ["ID_A", ""]):
        sent_bad = base_sent.assign(eavs_row_id=bad_sub_ids)
        out = sentinel_series_for_column(ts_ok, "reg_rej", sentinels=sent_bad)
        assert out.tolist() == [-99.0, -88.0]


def test_missing_timeseries_fails_closed_in_load_and_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing_ts = tmp_path / "does_not_exist.parquet"
    monkeypatch.setattr(agg_mod, "TIMESERIES_PATH", missing_ts)
    with pytest.raises(FileNotFoundError, match="timeseries"):
        agg_mod.load_timeseries()
    with pytest.raises(FileNotFoundError, match="timeseries"):
        agg_mod.main([])


def test_excl_updates_zero_denom_triggers_anomaly_and_shared_denom_helpers() -> None:
    ts = pd.DataFrame(
        [
            # Normal county: reg_tot=1000, reg_updt=500 -> excl_denom=500, reg_rej=50.
            _row(
                "PENNSYLVANIA",
                "PA",
                2024,
                regist_tot=50_000,
                turnout_tot=30_000,
                reg_tot=1_000,
                reg_valid=450,
                reg_updt=500,
                reg_rej=50,
                prov_tot=120,
                prov_countfull=90,
                prov_countpart=0,
                prov_rej=10,
                prov_oth=0,
            ),
            # Anomaly county: reg_tot == reg_updt == 1000 with reg_rej=15 > 0 ->
            # excl_denom == 0 must trigger zero_denom_anomaly (NOT silently NA!),
            # remain excluded from both_ok, and drop state coverage to 50% (< 80% -> suppressed).
            _row(
                "PENNSYLVANIA",
                "PA",
                2024,
                regist_tot=50_000,
                turnout_tot=30_000,
                reg_tot=1_000,
                reg_valid=0,
                reg_updt=1_000,
                reg_rej=15,
                prov_tot=80,
                prov_countfull=80,
                prov_countpart=10,
                prov_rej=10,
                prov_oth=0,
            ),
            # Negative difference (reg_tot < reg_updt) stays NA.
            _row(
                "UTAH",
                "UT",
                2024,
                regist_tot=10_000,
                turnout_tot=7_000,
                reg_tot=100,
                reg_valid=50,
                reg_updt=150,
                reg_rej=5,
                prov_tot=np.nan,
                prov_countfull=20,
                prov_countpart=0,
                prov_rej=5,
                prov_oth=0,
            ),
        ]
    )

    excl = compute_excl_updates_denom(ts)
    assert excl.iloc[0] == pytest.approx(500.0)
    assert excl.iloc[1] == pytest.approx(0.0)
    assert pd.isna(excl.iloc[2])

    mc = compute_matched_coverage(
        ts.iloc[:2],
        ts.iloc[:2]["reg_rej"],
        excl.iloc[:2],
        coverage_weight=ts.iloc[:2]["reg_tot"],
        zero_denom_kind="reg",
    )
    assert mc.both_ok.tolist() == [True, False]
    assert mc.zero_denom_anomaly.tolist() == [False, True]
    assert mc.verified_zero.tolist() == [False, False]

    out = aggregate_state_rates(ts=ts, cvap=None, years=[2024]).set_index("State_Abbr")
    pa = out.loc["PA"]
    assert pd.isna(pa["reg_rejection_rate_excl_updates"])
    assert pa["reg_rejection_rate_excl_updates_coverage_share"] == pytest.approx(0.50)

    new_app = compute_new_app_denom(ts)
    assert new_app.tolist() == [pytest.approx(500.0), pytest.approx(15.0), pytest.approx(55.0)]
    prov_w = compute_provisional_weight(ts)
    assert prov_w.tolist() == [pytest.approx(120.0), pytest.approx(100.0), pytest.approx(25.0)]


def test_nd_partial_cvap_coverage_uses_unit_response_fallback_not_fail_open_one() -> None:
    ts = pd.DataFrame(
        [
            # Partial ND 2024: 1/2 counties reports turnout_tot with all-null regist_tot (-88) ->
            # coverage MUST be 0.50 (unit response), NOT 1.0, suppressing turnout_rate_cvap!
            _row("NORTH DAKOTA", "ND", 2024, turnout_tot=200_000, regist_tot=-88, regist_actv=-88),
            _row("NORTH DAKOTA", "ND", 2024, turnout_tot=-99, regist_tot=-88, regist_actv=-88),
            # Full ND 2022: 2/2 counties report turnout_tot with all-null regist_tot -> 1.0!
            _row("NORTH DAKOTA", "ND", 2022, turnout_tot=120_000, regist_tot=-88, regist_actv=-88),
            _row("NORTH DAKOTA", "ND", 2022, turnout_tot=130_000, regist_tot=-88, regist_actv=-88),
            # Partial registration with all-null turnout_tot -> unit-response fallback 0.50!
            _row("IDAHO", "ID", 2024, turnout_tot=-99, regist_tot=500_000, regist_actv=450_000),
            _row("IDAHO", "ID", 2024, turnout_tot=-99, regist_tot=-99, regist_actv=-99),
            # Partial active_registration with all-null turnout_tot & regist_tot -> 0.50!
            _row("KANSAS", "KS", 2024, turnout_tot=-99, regist_tot=-99, regist_actv=700_000),
            _row("KANSAS", "KS", 2024, turnout_tot=-99, regist_tot=-99, regist_actv=-99),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=_CVAP, years=[2022, 2024]).set_index(
        ["State_Abbr", "Year"]
    )

    nd24 = out.loc[("ND", 2024)]
    assert nd24["turnout_rate_cvap_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(nd24["turnout_rate_cvap"])

    nd22 = out.loc[("ND", 2022)]
    assert nd22["turnout_rate_cvap_coverage_share"] == pytest.approx(1.0)
    assert nd22["turnout_rate_cvap"] == pytest.approx(250_000 / 589_500)

    id24 = out.loc[("ID", 2024)]
    assert id24["registration_rate_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(id24["registration_rate"])

    ks24 = out.loc[("KS", 2024)]
    assert ks24["active_registration_rate_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(ks24["active_registration_rate"])


def test_arrow_int64_regist_tot_na_preserves_active_turnout_and_cli_args(tmp_path: Path) -> None:
    """R2-3 Finding 3: Arrow Kleene <NA> in regist_actv == regist_tot must NOT trigger fallback."""
    import pyarrow as pa

    ts = pd.DataFrame(
        [
            # Arrow int64: regist_actv present, regist_tot = <NA> -> uses_regist_tot_fallback=False!
            _row("UTAH", "UT", 2024, turnout_tot=30_000, regist_tot=pd.NA, regist_actv=50_000),
            # Arrow int64: both present and distinct -> uses_regist_tot_fallback=False.
            _row("IDAHO", "ID", 2024, turnout_tot=60_000, regist_tot=100_000, regist_actv=80_000),
            # Arrow int64: regist_actv = <NA>, regist_tot present -> uses_regist_tot_fallback=True.
            _row("ARKANSAS", "AR", 2024, turnout_tot=60_000, regist_tot=100_000, regist_actv=pd.NA),
        ]
    )
    for col in ("turnout_tot", "regist_tot", "regist_actv"):
        ts[col] = ts[col].astype(pd.ArrowDtype(pa.int64()))

    out = aggregate_state_rates(ts=ts, cvap=None, years=[2024]).set_index("State_Abbr")
    assert out["uses_regist_tot_fallback"].dtype == np.dtype("bool")

    ut = out.loc["UT"]
    assert bool(ut["uses_regist_tot_fallback"]) is False
    assert int(ut["turnout_rate_regist_actv_reporting_jurisdictions"]) == 1
    assert ut["turnout_rate_regist_actv_voter_base_coverage_share"] == pytest.approx(1.0)

    id_row = out.loc["ID"]
    assert bool(id_row["uses_regist_tot_fallback"]) is False
    assert id_row["turnout_rate_regist_actv"] == pytest.approx(60_000 / 80_000)

    ar = out.loc["AR"]
    assert bool(ar["uses_regist_tot_fallback"]) is True
    assert ar["turnout_rate_regist_actv"] == pytest.approx(60_000 / 100_000)

    # CLI flags (--timeseries-path, --cvap-path, --sentinels-path, --out-path) run cleanly.
    ts_path = tmp_path / "ts.parquet"
    cvap_path = tmp_path / "cvap.parquet"
    sent_path = tmp_path / "sent.parquet"
    out_path = tmp_path / "state_rates.parquet"
    ts.to_parquet(ts_path, index=False)
    pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["ID"],
            "state_join": ["Idaho"],
            "cvap_est": [1_400_000],
            "cvap_moe": [8_000],
            "cvap_vintage": [2023],
            "race_schema_vintage": ["spd15_1997"],
        }
    ).to_parquet(cvap_path, index=False)
    pd.DataFrame(
        columns=[
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "Jurisdiction_Name",
        ]
    ).to_parquet(sent_path, index=False)

    agg_mod.main(
        [
            "--timeseries-path",
            str(ts_path),
            "--cvap-path",
            str(cvap_path),
            "--sentinels-path",
            str(sent_path),
            "--out-path",
            str(out_path),
        ]
    )
    saved = pd.read_parquet(out_path).set_index("State_Abbr")
    assert saved.loc["ID", "turnout_rate_cvap"] == pytest.approx(60_000 / 1_400_000)
    assert bool(saved.loc["UT", "uses_regist_tot_fallback"]) is False


def test_resolve_sentinel_ledger_isolation_and_cli_sys_argv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R3-2 P1.3 & R3-3 Finding 2: fail-closed explicit path, no global fallback, standard argv."""
    global_sent = tmp_path / "global_sentinels.parquet"
    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "OR",
                "FIPSCode": "4105100000",
                "Jurisdiction_Name": "MULTNOMAH",
                "reg_rej": -88,
            }
        ]
    ).to_parquet(global_sent, index=False)
    monkeypatch.setattr(sentinels_mod, "SENTINELS_PATH", global_sent)

    custom_ts = tmp_path / "custom" / "mini.parquet"
    custom_ts.parent.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                **_row("OREGON", "OR", 2024, regist_tot=10_000, reg_tot=1_000, reg_rej=np.nan),
                "FIPSCode": "4105100000",
                "Jurisdiction_Name": "MULTNOMAH",
            }
        ]
    ).to_parquet(custom_ts, index=False)

    # Unused temporary re-exports removed from eavs.aggregate.
    assert not hasattr(agg_mod, "load_sentinel_ledger")
    assert not hasattr(agg_mod, "SENTINELS_PATH")

    # Without sibling mini_sentinels.parquet, NEVER falls back to global SENTINELS_PATH.
    assert resolve_sentinel_ledger(custom_ts).empty

    # Missing explicit sentinels_path fails closed with FileNotFoundError.
    with pytest.raises(FileNotFoundError, match="Sentinel ledger"):
        resolve_sentinel_ledger(custom_ts, tmp_path / "nonexistent_sentinels.parquet")

    # Standard sys.argv parsing when argv=None (no custom []-hack).
    out_path = tmp_path / "out_sys_argv.parquet"
    monkeypatch.setattr(agg_mod, "STATE_CVAP_PARQUET_PATH", tmp_path / "no_cvap.parquet")
    monkeypatch.setattr(
        "sys.argv",
        [
            "eavs.aggregate",
            "--timeseries-path",
            str(custom_ts),
            "--out-path",
            str(out_path),
        ],
    )
    agg_mod.main()
    saved = pd.read_parquet(out_path)
    # Global -88 sentinel must NOT have leaked into custom_ts output.
    assert saved["reg_rejection_rate_not_applicable_share"].iloc[0] == pytest.approx(0.0)

    # Sibling mini_sentinels.parquet IS discovered automatically.
    sibling_sent = custom_ts.with_name("mini_sentinels.parquet")
    pd.read_parquet(global_sent).to_parquet(sibling_sent, index=False)
    assert len(resolve_sentinel_ledger(custom_ts)) == 1
    agg_mod.main(["--timeseries-path", str(custom_ts), "--out-path", str(out_path)])
    saved_sib = pd.read_parquet(out_path)
    assert saved_sib["reg_rejection_rate_not_applicable_share"].iloc[0] == pytest.approx(1.0)


def test_combine_rate_sentinels_voter_base_fallback_and_minus66_active_cycle_guard() -> None:
    """R3-1 MAJOR-1 & MAJOR-2: denominator sentinels, 0 NaN sentinel shares, and -66 guard."""
    # Direct unit test of combine_rate_sentinels priority rules.
    n_s = pd.Series([np.nan, -88.0, -99.0, -77.0, -77.0, -99.0], dtype="float64")
    d_s = pd.Series([-99.0, -99.0, -88.0, -99.0, -77.0, np.nan], dtype="float64")
    comb = combine_rate_sentinels(n_s, d_s)
    assert comb is not None
    assert comb.tolist() == [-99.0, -88.0, -88.0, -99.0, -77.0, -99.0]

    ts = pd.DataFrame(
        [
            # VT 2024: prov_tot=-99, prov_rej=-99 -> fallback gives not_available=1.0 (not NaN!).
            _row(
                "VERMONT",
                "VT",
                2024,
                regist_tot=500_000,
                turnout_tot=350_000,
                prov_tot=-99,
                prov_countfull=-99,
                prov_countpart=-99,
                prov_rej=-99,
                prov_oth=-99,
            ),
            # ID 2024: prov_tot=-88, prov_rej=-88 -> fallback gives not_applicable=1.0 (not NaN!).
            _row(
                "IDAHO",
                "ID",
                2024,
                regist_tot=1_000_000,
                turnout_tot=700_000,
                prov_tot=-88,
                prov_countfull=-88,
                prov_countpart=-88,
                prov_rej=-88,
                prov_oth=-88,
            ),
            # ND 2024: regist_tot=-88, turnout_tot>0 -> turnout_rate & purge_rate -88 = 1.0!
            _row(
                "NORTH DAKOTA",
                "ND",
                2024,
                regist_tot=-88,
                regist_actv=-88,
                turnout_tot=371_974,
                remov_tot=-88,
                reg_tot=-88,
                reg_valid=-88,
                reg_updt=-88,
                reg_rej=-88,
            ),
            # AL 2024: mail_ret=-99 with reported mail_rej_tot=50 -> mail_rejection_rate -99 = 1.0!
            _row(
                "ALABAMA",
                "AL",
                2024,
                regist_tot=3_000_000,
                turnout_tot=2_000_000,
                mail_ret=-99,
                mail_rej_tot=50,
            ),
            # MO 2024: reg_tot & reg_rej reported, reg_updt=-99 -> excl_updates -99 = 1.0!
            _row(
                "MISSOURI",
                "MO",
                2024,
                regist_tot=4_000_000,
                turnout_tot=3_000_000,
                reg_tot=500_000,
                reg_valid=250_000,
                reg_updt=-99,
                reg_rej=1_000,
            ),
            # PA 2020 & 2022: reg_updt is -66 (not asked) even with reg_tot=0 or synthetic data ->
            # excl_updates rate, coverage, and sentinel shares MUST all be NaN!
            _row(
                "PENNSYLVANIA",
                "PA",
                2020,
                regist_tot=500_000,
                turnout_tot=400_000,
                reg_tot=0,
                reg_valid=0,
                reg_updt=-66,
                reg_rej=0,
            ),
            _row(
                "PENNSYLVANIA",
                "PA",
                2022,
                regist_tot=500_000,
                turnout_tot=350_000,
                reg_tot=10_000,
                reg_valid=5_000,
                reg_updt=2_000,  # Synthetic noise in inactive 2022 MUST be masked by min_year=2024!
                reg_rej=50,
            ),
        ]
    )

    out = aggregate_state_rates(ts=ts, cvap=None, years=[2020, 2022, 2024]).set_index(
        ["State_Abbr", "Year"]
    )

    assert out.loc[("VT", 2024), "provisional_rejection_rate_not_available_share"] == pytest.approx(
        1.0
    )
    assert out.loc[
        ("VT", 2024), "provisional_rejection_rate_not_applicable_share"
    ] == pytest.approx(0.0)
    assert out.loc[
        ("ID", 2024), "provisional_rejection_rate_not_applicable_share"
    ] == pytest.approx(1.0)
    assert out.loc[("ND", 2024), "turnout_rate_not_applicable_share"] == pytest.approx(1.0)
    assert out.loc[("ND", 2024), "purge_rate_not_applicable_share"] == pytest.approx(1.0)
    assert out.loc[("AL", 2024), "mail_rejection_rate_not_available_share"] == pytest.approx(1.0)
    assert out.loc[
        ("MO", 2024), "reg_rejection_rate_excl_updates_not_available_share"
    ] == pytest.approx(1.0)

    for yr in (2020, 2022):
        row = out.loc[("PA", yr)]
        assert pd.isna(row["reg_rejection_rate_excl_updates"])
        assert pd.isna(row["reg_rejection_rate_excl_updates_coverage_share"])
        assert pd.isna(row["reg_rejection_rate_excl_updates_metric_coverage_share"])
        assert pd.isna(row["reg_rejection_rate_excl_updates_voter_base_coverage_share"])
        assert pd.isna(row["reg_rejection_rate_excl_updates_not_available_share"])
        assert pd.isna(row["reg_rejection_rate_excl_updates_not_applicable_share"])
        assert int(row["reg_rejection_rate_excl_updates_reporting_jurisdictions"]) == 0

    # Direct build_matched_state_rate max_year guard test as well.
    direct = build_matched_state_rate(
        ts[ts["State_Abbr"] == "PA"],
        ["State_Full", "State_Abbr", "Year"],
        "test_metric",
        pd.Series([10.0, 20.0], index=ts[ts["State_Abbr"] == "PA"].index),
        pd.Series([100.0, 200.0], index=ts[ts["State_Abbr"] == "PA"].index),
        numer_sentinel=pd.Series([np.nan, -99.0], index=ts[ts["State_Abbr"] == "PA"].index),
        max_year=2020,
    ).set_index("Year")
    assert direct.loc[2020, "test_metric"] == pytest.approx(0.10)
    assert pd.isna(direct.loc[2022, "test_metric"])
    assert pd.isna(direct.loc[2022, "test_metric_coverage_share"])
    assert pd.isna(direct.loc[2022, "test_metric_not_available_share"])
    assert int(direct.loc[2022, "test_metric_reporting_jurisdictions"]) == 0


def test_r4_partial_denominator_sentinels_nd_fallback_and_actv_cov_weight() -> None:
    """R4-1 MAJOR-1 & MINOR-3: partial-denom -99/-88 telemetry, ND fallback=False, actv weight."""
    ts = pd.DataFrame(
        [
            # WV 2022 pattern: 2 reporting counties + Kanawha missing mail_ret (-99).
            # mail_rejection_rate_not_available_share must switch to regist_tot (NOT 0.0!).
            {
                **_row(
                    "WEST VIRGINIA",
                    "WV",
                    2022,
                    regist_tot=70_000,
                    turnout_tot=35_000,
                    mail_ret=9_000,
                    mail_rej_tot=90,
                ),
                "turnout_mail": 8_900,
            },
            {
                **_row(
                    "WEST VIRGINIA",
                    "WV",
                    2022,
                    regist_tot=5_000,
                    turnout_tot=2_500,
                    mail_ret=1_000,
                    mail_rej_tot=-99,
                ),
                "turnout_mail": 1_000,
            },
            {
                **_row(
                    "WEST VIRGINIA",
                    "WV",
                    2022,
                    regist_tot=25_000,
                    turnout_tot=12_500,
                    mail_ret=-99,
                    mail_rej_tot=9,
                ),
                "turnout_mail": 500,
            },
            # UT 2022 pattern: Davis & Morgan missing regist_tot (-99) while reporting regist_actv
            # and turnout_tot -> turnout_rate -99 share switches to turnout_tot (12.15%, NOT 0.0!)
            # and turnout_rate_regist_actv_metric_coverage_share uses max(regist_tot, regist_actv).
            _row(
                "UTAH",
                "UT",
                2022,
                regist_tot=1_614_198,
                regist_actv=1_491_117,
                turnout_tot=943_797,
            ),
            _row(
                "UTAH",
                "UT",
                2022,
                regist_tot=-99,
                regist_actv=191_890,
                turnout_tot=125_335,
            ),
            _row(
                "UTAH",
                "UT",
                2022,
                regist_tot=-99,
                regist_actv=7_435,
                turnout_tot=5_212,
            ),
            # ID 2020 pattern: partial reg_tot = -99 -> reg_rejection_rate switches to regist_tot!
            _row(
                "IDAHO",
                "ID",
                2020,
                regist_tot=600_000,
                turnout_tot=450_000,
                reg_tot=80_000,
                reg_valid=75_000,
                reg_rej=500,
            ),
            _row(
                "IDAHO",
                "ID",
                2020,
                regist_tot=400_000,
                turnout_tot=300_000,
                reg_tot=-99,
                reg_valid=-99,
                reg_rej=-99,
            ),
            # ND 2024: regist_tot=-88 and regist_actv=-88 -> uses_regist_tot_fallback is False!
            _row(
                "NORTH DAKOTA",
                "ND",
                2024,
                regist_tot=-88,
                regist_actv=-88,
                turnout_tot=371_974,
            ),
            # AR 2024: regist_actv=NA, regist_tot present -> uses_regist_tot_fallback stays True!
            _row(
                "ARKANSAS",
                "AR",
                2024,
                regist_tot=1_800_000,
                regist_actv=np.nan,
                turnout_tot=1_200_000,
            ),
        ]
    )
    out = aggregate_state_rates(ts=ts, cvap=None, years=[2020, 2022, 2024]).set_index(
        ["State_Abbr", "Year"]
    )

    wv22 = out.loc[("WV", 2022)]
    assert wv22["mail_rejection_rate_not_available_share"] == pytest.approx(30_000 / 100_000)
    assert wv22["mail_rejection_rate_not_applicable_share"] == pytest.approx(0.0)

    ut22 = out.loc[("UT", 2022)]
    assert ut22["turnout_rate_not_available_share"] == pytest.approx(130_547 / 1_074_344)
    assert ut22["turnout_rate_regist_actv_metric_coverage_share"] == pytest.approx(1.0)
    assert ut22["turnout_rate_regist_actv"] == pytest.approx(1_074_344 / 1_690_442)

    id20 = out.loc[("ID", 2020)]
    assert id20["reg_rejection_rate_not_available_share"] == pytest.approx(0.40)

    nd24 = out.loc[("ND", 2024)]
    assert bool(nd24["uses_regist_tot_fallback"]) is False
    assert pd.isna(nd24["turnout_rate_regist_actv"])

    ar24 = out.loc[("AR", 2024)]
    assert bool(ar24["uses_regist_tot_fallback"]) is True
    assert ar24["turnout_rate_regist_actv"] == pytest.approx(1_200_000 / 1_800_000)


def test_r5_strict_binomial_excludes_numer_gt_denom_and_preserves_non_binomial() -> None:
    """R5-1 MAJOR-1: strict binomial N > D rows excluded; stock/flow & turnout stay intact."""
    ts = pd.DataFrame(
        [
            # AR 2020 Crawford/Lawrence pattern: mail_rej_tot > mail_ret excluded from sums & cov.
            {
                **_row(
                    "ARKANSAS",
                    "AR",
                    2020,
                    regist_tot=900_000,
                    turnout_tot=600_000,
                    mail_ret=107_882,
                    mail_rej_tot=5_029,
                    remov_tot=10_000,
                ),
                "turnout_mail": 102_853,
            },
            {
                **_row(
                    "ARKANSAS",
                    "AR",
                    2020,
                    regist_tot=35_524,
                    turnout_tot=23_920,
                    mail_ret=2_111,
                    mail_rej_tot=2_152,
                    remov_tot=500,
                ),
                "turnout_mail": 2_000,
            },
            {
                **_row(
                    "ARKANSAS",
                    "AR",
                    2020,
                    regist_tot=8_502,
                    turnout_tot=5_208,
                    mail_ret=350,
                    mail_rej_tot=351,
                    remov_tot=100,
                ),
                "turnout_mail": 300,
            },
            # Stock/flow purge_rate and cross-instrument turnout_rate allow numer > denom.
            _row(
                "KANSAS",
                "KS",
                2022,
                regist_tot=1_000,
                turnout_tot=1_100,
                remov_tot=1_200,
                mail_ret=10_000,
                mail_rej_tot=100,
            ),
        ]
    )
    mc_strict = compute_matched_coverage(
        ts[ts["State_Abbr"] == "AR"],
        ts.loc[ts["State_Abbr"] == "AR", "mail_rej_tot"],
        ts.loc[ts["State_Abbr"] == "AR", "mail_ret"],
        zero_denom_kind="mail",
        exclude_numer_gt_denom=True,
    )
    assert mc_strict.both_ok.tolist() == [True, False, False]
    assert mc_strict.numer_gt_denom_anomaly.tolist() == [False, True, True]
    assert mc_strict.verified_zero.tolist() == [False, False, False]

    out = aggregate_state_rates(ts=ts, cvap=None, years=[2020, 2022]).set_index(
        ["State_Abbr", "Year"]
    )
    ar20 = out.loc[("AR", 2020)]
    assert ar20["mail_rejection_rate"] == pytest.approx(5_029 / 107_882)
    assert int(ar20["mail_rejection_rate_reporting_jurisdictions"]) == 1

    ks22 = out.loc[("KS", 2022)]
    assert ks22["turnout_rate"] == pytest.approx(1_100 / 1_000)
    assert ks22["purge_rate"] == pytest.approx(1_200 / 1_000)


def test_r5_sentinel_verified_zero_prov_denom_pass2_weight_and_no_cvap_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R5-1 MAJOR-2 (a/b/c) & --no-cvap CLI: -88/-99 verified-zero, prov denom, Pass 2 weight."""
    ts = pd.DataFrame(
        [
            # (a) ME 2020: prov_tot=0 with prov_rej=-88 must NOT be erased as verified zero!
            _row(
                "MAINE",
                "ME",
                2020,
                regist_tot=80_000,
                turnout_tot=60_000,
                prov_tot=0,
                prov_countfull=-88,
                prov_countpart=-88,
                prov_rej=-88,
                prov_oth=-88,
            ),
            _row(
                "MAINE",
                "ME",
                2020,
                regist_tot=20_000,
                turnout_tot=15_000,
                prov_tot=5,
                prov_countfull=-88,
                prov_countpart=-88,
                prov_rej=-88,
                prov_oth=-88,
            ),
            # (a)+(b) SD 2024: reporting + verified zero + (prov_tot=0, prov_rej=-99) +
            # (prov_tot=-99, prov_rej=-99, prov_countfull=0) -> both -99 patterns preserved!
            _row(
                "SOUTH DAKOTA",
                "SD",
                2024,
                regist_tot=80_000,
                turnout_tot=50_000,
                prov_tot=100,
                prov_countfull=50,
                prov_countpart=0,
                prov_rej=50,
                prov_oth=0,
            ),
            _row(
                "SOUTH DAKOTA",
                "SD",
                2024,
                regist_tot=15_000,
                turnout_tot=10_000,
                prov_tot=0,
                prov_countfull=0,
                prov_countpart=0,
                prov_rej=0,
                prov_oth=0,
            ),
            _row(
                "SOUTH DAKOTA",
                "SD",
                2024,
                regist_tot=3_000,
                turnout_tot=2_000,
                prov_tot=0,
                prov_countfull=-99,
                prov_countpart=-99,
                prov_rej=-99,
                prov_oth=np.nan,
            ),
            _row(
                "SOUTH DAKOTA",
                "SD",
                2024,
                regist_tot=2_000,
                turnout_tot=1_500,
                prov_tot=-99,
                prov_countfull=0,
                prov_countpart=0,
                prov_rej=-99,
                prov_oth=np.nan,
            ),
            # (c) ME 2024 Pass 2 weight selection: regular town + all-NA township + UOCAVA-ME
            # (regist_tot=-99, turnout_tot=6,589) -> Pass 2 picks turnout_tot (covers UOCAVA-ME)!
            {
                **_row(
                    "MAINE",
                    "ME",
                    2024,
                    regist_tot=900_000,
                    turnout_tot=835_858,
                    mail_ret=200_000,
                    mail_rej_tot=1_000,
                ),
                "turnout_mail": 199_000,
            },
            {
                **_row(
                    "MAINE",
                    "ME",
                    2024,
                    regist_tot=-99,
                    turnout_tot=-99,
                    mail_ret=-99,
                    mail_rej_tot=-99,
                ),
                "turnout_mail": -99,
            },
            {
                **_row(
                    "MAINE",
                    "ME",
                    2024,
                    regist_tot=-99,
                    turnout_tot=6_589,
                    mail_ret=-99,
                    mail_rej_tot=-99,
                ),
                "turnout_mail": -99,
            },
        ]
    )

    # (b) compute_provisional_denominator masks denom==0 when both prov_tot & prov_rej are NA.
    prov_denoms = compute_provisional_denominator(ts)
    assert pd.isna(prov_denoms.iloc[5])

    # (a) verified_zero_denom_mask excludes -88 and -99 numerators.
    vzd_sd = verified_zero_denom_mask(
        ts.iloc[2:6], "prov", prov_denoms.iloc[2:6], ts.iloc[2:6]["prov_rej"]
    )
    assert vzd_sd.tolist() == [False, True, False, False]

    out = aggregate_state_rates(ts=ts, cvap=None, years=[2020, 2024]).set_index(
        ["State_Abbr", "Year"]
    )
    me20 = out.loc[("ME", 2020)]
    assert pd.isna(me20["provisional_rejection_rate"])
    assert me20["provisional_rejection_rate_not_applicable_share"] == pytest.approx(1.0)
    assert me20["provisional_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.0)

    sd24 = out.loc[("SD", 2024)]
    assert sd24["provisional_rejection_rate"] == pytest.approx(0.50)
    assert sd24["provisional_rejection_rate_not_available_share"] == pytest.approx(5_000 / 100_000)

    me24 = out.loc[("ME", 2024)]
    expected_uoc_share = 6_589 / (835_858 + 6_589)
    assert me24["mail_rejection_rate_not_available_share"] == pytest.approx(expected_uoc_share)
    assert me24["turnout_rate_not_available_share"] == pytest.approx(expected_uoc_share)

    # (d) --no-cvap CLI skips default STATE_CVAP_PARQUET_PATH even when present on disk.
    ts_path = tmp_path / "ts.parquet"
    cvap_path = tmp_path / "state_cvap_1yr.parquet"
    out_path = tmp_path / "state_rates_nocvap.parquet"
    ts.iloc[:2].to_parquet(ts_path, index=False)
    pd.DataFrame(
        {
            "Year": [2020],
            "State_Abbr": ["ME"],
            "state_join": ["Maine"],
            "cvap_est": [1_100_000],
            "cvap_moe": [5_000],
            "cvap_vintage": [2019],
            "race_schema_vintage": ["spd15_1997"],
        }
    ).to_parquet(cvap_path, index=False)
    monkeypatch.setattr(agg_mod, "STATE_CVAP_PARQUET_PATH", cvap_path)

    agg_mod.main(["--timeseries-path", str(ts_path), "--out-path", str(out_path), "--no-cvap"])
    saved = pd.read_parquet(out_path)
    assert saved["cvap_est"].isna().all()
    assert saved["registration_rate"].isna().all()

    with pytest.raises(SystemExit) as exc_info:
        agg_mod.main(
            [
                "--timeseries-path",
                str(ts_path),
                "--cvap-path",
                str(cvap_path),
                "--no-cvap",
            ]
        )
    assert exc_info.value.code == 2


def test_r6_centralized_vzd_sentinel_exclusion_exempt_rows_and_binomial_ast_contract() -> None:
    """R6 Root Cause 2: compute_matched_coverage excludes -88/-99 on custom VZD unless exempt."""
    import ast

    ts = pd.DataFrame(
        [
            _row("TEST", "TS", 2024, regist_tot=60_000, turnout_tot=40_000),
            _row("TEST", "TS", 2024, regist_tot=20_000, turnout_tot=10_000),
            _row("TEST", "TS", 2024, regist_tot=20_000, turnout_tot=10_000),
        ]
    )
    numer = pd.Series([10.0, np.nan, np.nan], dtype="float64")
    denom = pd.Series([100.0, 0.0, 0.0], dtype="float64")
    vzd = pd.Series([False, True, True], dtype="bool")
    sent = pd.Series([np.nan, -99.0, -88.0], dtype="float64")

    # Without exempt_rows, BOTH -99 and -88 are centrally excluded from custom verified_zero_denom.
    mc_strict = compute_matched_coverage(
        ts,
        numer,
        denom,
        verified_zero_denom=vzd,
        numer_sentinel=sent,
        exclude_numer_gt_denom=True,
    )
    assert mc_strict.verified_zero.tolist() == [False, False, False]
    assert mc_strict.group["voter_base_coverage_share"].iloc[0] == pytest.approx(0.60)

    # Explicit exempt_rows overrides sentinel exclusion ONLY on exempted rows (Maine UOCAVA-ME).
    exempt = pd.Series([False, True, False], dtype="bool")
    mc_ex = compute_matched_coverage(
        ts,
        numer,
        denom,
        verified_zero_denom=vzd,
        exempt_rows=exempt,
        numer_sentinel=sent,
        exclude_numer_gt_denom=True,
    )
    assert mc_ex.verified_zero.tolist() == [False, True, False]
    assert mc_ex.group["voter_base_coverage_share"].iloc[0] == pytest.approx(0.80)

    # AST contract: EVERY call to compute_matched_coverage or compute_pairwise_rate_columns across
    # `eavs/` must explicitly declare `exclude_numer_gt_denom=...` (never silently omitted).
    eavs_dir = Path(__file__).resolve().parents[1] / "eavs"
    missing_kw: list[str] = []
    hit_files: set[str] = set()
    call_count = 0
    for py_path in sorted(eavs_dir.glob("*.py")):
        tree = ast.parse(py_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)):
                continue
            if node.func.id not in {"compute_matched_coverage", "compute_pairwise_rate_columns"}:
                continue
            call_count += 1
            hit_files.add(py_path.name)
            kw_names = {kw.arg for kw in node.keywords if kw.arg is not None}
            if "exclude_numer_gt_denom" not in kw_names:
                missing_kw.append(f"{py_path.name}:{node.lineno} {node.func.id}()")
    assert call_count >= 2
    assert {"aggregate.py", "state_topic_metrics.py"} <= hit_files
    assert not missing_kw, f"Missing explicit exclude_numer_gt_denom kwarg: {missing_kw}"


def test_r7_provisional_denom_sentinel_folds_incomplete_parts_with_precedence() -> None:
    """R7: prov_denom.isna() folds -99/-88 from prov_countfull/part/oth (CA 2022 San Bernardino)."""
    from eavs.sentinels import clean_sentinels_and_summarize

    raw = pd.DataFrame(
        [
            # CA 2022 Los Angeles: valid provisional counts (90% of prov_tot weight)
            _row(
                "CALIFORNIA",
                "CA",
                2022,
                FIPSCode="0603700000",
                Jurisdiction_Name="LOS ANGELES COUNTY",
                regist_tot=900_000,
                turnout_tot=450_000,
                prov_tot=27_000,
                prov_countfull=24_000,
                prov_countpart=500,
                prov_rej=2_500,
                prov_oth=0,
            ),
            # CA 2022 San Bernardino: prov_tot=3006 & prov_rej=464 valid, parts=-99 -> prov_denom=NA
            _row(
                "CALIFORNIA",
                "CA",
                2022,
                FIPSCode="0607100000",
                Jurisdiction_Name="SAN BERNARDINO COUNTY",
                regist_tot=100_000,
                turnout_tot=50_000,
                prov_tot=3_000,
                prov_countfull=-99,
                prov_countpart=-99,
                prov_rej=464,
                prov_oth=np.nan,
            ),
            # Precedence check (-99 > -88) when prov_tot=-88 and parts=-99 vs all parts=-88
            _row(
                "TESTSTATE",
                "TS",
                2022,
                FIPSCode="9900100000",
                Jurisdiction_Name="ALPHA",
                regist_tot=50_000,
                turnout_tot=25_000,
                prov_tot=-88,
                prov_countfull=-99,
                prov_countpart=-88,
                prov_rej=np.nan,
                prov_oth=-77,
            ),
            _row(
                "TESTSTATE",
                "TS",
                2022,
                FIPSCode="9900300000",
                Jurisdiction_Name="BETA",
                regist_tot=50_000,
                turnout_tot=25_000,
                prov_tot=np.nan,
                prov_countfull=-88,
                prov_countpart=-88,
                prov_rej=np.nan,
                prov_oth=-77,
            ),
        ]
    )
    cleaned, _, _, sent = clean_sentinels_and_summarize(raw)
    sr = aggregate_state_rates(cleaned, cvap=None, sentinels=sent, years=[2022]).set_index(
        "State_Abbr"
    )

    # CA 2022 gets non-zero not_available_share (3000 / 30000 = 0.10) instead of 0.0!
    assert sr.loc["CA", "provisional_rejection_rate"] == pytest.approx(2_500 / 27_000)
    assert sr.loc["CA", "provisional_rejection_rate_not_available_share"] == pytest.approx(0.10)
    assert sr.loc["CA", "provisional_rejection_rate_not_applicable_share"] == pytest.approx(0.0)

    # TS 2022: ALPHA gets -99 (-99 > -88 precedence), BETA gets -88 -> 50% / 50%!
    assert sr.loc["TS", "provisional_rejection_rate_not_available_share"] == pytest.approx(0.50)
    assert sr.loc["TS", "provisional_rejection_rate_not_applicable_share"] == pytest.approx(0.50)


def test_state_rates_emits_canonical_int64_counts_and_odcs_parity_with_sentinels_and_nulls(
    tmp_path: Path,
) -> None:
    """state_rates emits pa.int64() for SUM_COLS and CVAP even on sentinel/null/no-cvap inputs."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from companions.odcs import (
        CORE_DATASET_SPECS,
        assert_odcs_arrow_parity,
        build_odcs_contract_from_parquet,
    )
    from eavs.io import write_parquet_atomic

    ts = pd.DataFrame(
        [
            _row(
                "VIRGINIA",
                "VA",
                2024,
                FIPSCode="5101300000",
                Jurisdiction_Name="ARLINGTON",
                regist_tot=150_000,
                turnout_tot=120_000,
                mail_ret=20_000,
                mail_rej_tot=-99,  # negative sentinel forces float upcast before coercion
                remov_novote=np.nan,  # all-null group sum on numpy float64
            ),
            _row(
                "COLORADO",
                "CO",
                2024,
                FIPSCode="0803100000",
                Jurisdiction_Name="DENVER",
                regist_tot=450_000,
                turnout_tot=350_000,
                mail_ret=320_000,
                mail_rej_tot=1_250,
                remov_novote=900,
            ),
        ]
    )
    cvap = pd.DataFrame(
        [{"Year": 2024, "State_Abbr": "CO", "cvap_est": 480_000.0, "cvap_moe": 500.0}]
    )
    for label, cvap_in in (("with_cvap", cvap), ("no_cvap", None)):
        sr = aggregate_state_rates(ts, cvap=cvap_in, years=[2024])
        assert sr["has_cvap"].dtype == bool
        assert not sr["has_cvap"].isna().any()
        if cvap_in is None:
            assert (sr["has_cvap"] == False).all()  # noqa: E712
        else:
            sr_idx = sr.set_index("State_Abbr")
            assert bool(sr_idx.loc["CO", "has_cvap"]) is True
            assert bool(sr_idx.loc["VA", "has_cvap"]) is False
        pq_path = write_parquet_atomic(sr, tmp_path / f"state_rates_{label}.parquet")
        schema = pq.read_schema(pq_path)
        for col in ("cvap_est", "cvap_moe", "mail_rej_tot", "remov_novote", "turnout_tot"):
            assert schema.field(col).type == pa.int64(), (
                f"{label}.{col} was {schema.field(col).type}"
            )
        assert schema.field("has_cvap").type == pa.bool_()
        assert schema.field("State_Abbr").type == pa.string()
        contract = build_odcs_contract_from_parquet(pq_path, CORE_DATASET_SPECS["state_rates"])
        assert_odcs_arrow_parity(pq_path, contract)


def test_state_rates_large_missing_jurisdiction_telemetry_non_breaking() -> None:
    """Missing county >=5% (e.g. NY Nassau ~8.8%) flags telemetry without suppressing >=80%."""
    ts = pd.DataFrame(
        [
            # NY 2024: Nassau (~8.8% of state registered voters) missing mail_rej_tot;
            # rest of state (91.2%) reports -> rate STILL publishes, telemetry flags >=5% omission!
            _row(
                "NEW YORK",
                "NY",
                2024,
                FIPSCode="3605900000",
                Jurisdiction_Name="NASSAU",
                regist_tot=88_000,
                turnout_tot=60_000,
                mail_ret=10_000,
                mail_rej_tot=-99,
            ),
            _row(
                "NEW YORK",
                "NY",
                2024,
                FIPSCode="3606100000",
                Jurisdiction_Name="NEW YORK",
                regist_tot=912_000,
                turnout_tot=640_000,
                mail_ret=100_000,
                mail_rej_tot=1_500,
            ),
            # VA 2024: tiny county (2% of state voters) missing mail_rej_tot -> flag stays False.
            _row(
                "VIRGINIA",
                "VA",
                2024,
                FIPSCode="5100100000",
                Jurisdiction_Name="ACCOMACK",
                regist_tot=20_000,
                turnout_tot=14_000,
                mail_ret=1_000,
                mail_rej_tot=-99,
            ),
            _row(
                "VIRGINIA",
                "VA",
                2024,
                FIPSCode="5105900000",
                Jurisdiction_Name="FAIRFAX",
                regist_tot=980_000,
                turnout_tot=720_000,
                mail_ret=100_000,
                mail_rej_tot=1_000,
            ),
            # CO 2024: 100% reporting -> max_missing_jurisdiction_voter_share == 0.0, flag False.
            _row(
                "COLORADO",
                "CO",
                2024,
                FIPSCode="0803100000",
                Jurisdiction_Name="DENVER",
                regist_tot=500_000,
                turnout_tot=400_000,
                mail_ret=380_000,
                mail_rej_tot=1_900,
            ),
        ]
    )
    sr = aggregate_state_rates(ts, cvap=None, years=[2024]).set_index("State_Abbr")

    # NY: rate STILL publishes (91.2% >= 80%), while large-missing telemetry flags 8.8% Nassau gap!
    assert float(sr.loc["NY", "mail_rejection_rate"]) == pytest.approx(1_500 / 100_000)
    assert float(sr.loc["NY", "max_missing_jurisdiction_voter_share"]) == pytest.approx(0.088)
    assert bool(sr.loc["NY", "has_large_missing_jurisdiction_flag"]) is True
    assert "mail_rejection_rate" in str(sr.loc["NY", "large_missing_jurisdiction_metrics"]).split(
        ";"
    )

    # VA: 2% missing single county < 5% threshold -> flag False, metrics NULL.
    assert float(sr.loc["VA", "mail_rejection_rate"]) == pytest.approx(1_000 / 100_000)
    assert float(sr.loc["VA", "max_missing_jurisdiction_voter_share"]) == pytest.approx(0.02)
    assert bool(sr.loc["VA", "has_large_missing_jurisdiction_flag"]) is False
    assert pd.isna(sr.loc["VA", "large_missing_jurisdiction_metrics"])

    # CO: complete reporting -> 0.0 missing share, flag False, metrics NULL.
    assert float(sr.loc["CO", "max_missing_jurisdiction_voter_share"]) == pytest.approx(0.0)
    assert bool(sr.loc["CO", "has_large_missing_jurisdiction_flag"]) is False
    assert pd.isna(sr.loc["CO", "large_missing_jurisdiction_metrics"])
