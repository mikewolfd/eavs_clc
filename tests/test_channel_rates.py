"""Unit and invariant tests for registration-channel rejection rates and mail rejection reasons."""

from __future__ import annotations

import warnings

from loguru import logger
import pandas as pd
import pyarrow as pa
import pytest

from eavs.channel_rates import (
    MAIL_REASON_SPECS,
    REGISTRATION_CHANNEL_SPECS,
    build_channel_rates_table,
    build_id_frame,
    build_mail_reasons_table,
    compute_prior_cycle_vbm_share,
    validate_channel_and_mail_tables,
    wilson_ci_95,
)
from eavs.export_tableau import build_tableau_tables
from eavs.fips import assign_eavs_row_id
from eavs.sentinels import clean_sentinels_and_summarize


def _base_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "FIPSCode": "4200300000",
        "county_fips": "42003",
        "Jurisdiction_Name": "ALLEGHENY",
        "State_Full": "PENNSYLVANIA",
        "State_Abbr": "PA",
        "Year": 2024,
        "regist_tot": 100_000,
        "turnout_tot": 80_000,
        "turnout_mail": 20_000,
        "reg_tot": 10_000,
        "reg_valid": 9_000,
        "reg_updt": 800,
        "reg_rej": 200,
        "mail_ret": 20_000,
        "mail_rej_tot": 200,
        "prov_tot": 100,
        "prov_countfull": 90,
        "prov_countpart": 0,
        "prov_rej": 10,
        "prov_oth": 0,
        "remov_tot": 1_000,
    }
    row.update(overrides)
    return row


def test_channel_rates_all_11_channels_and_2024_only_minus66_guard() -> None:
    # Deliberately populate synthetic non-zero values for automatic/polls in 2020 & 2022
    # to prove the -66 instrument guard enforces Item_Not_Covered_Flag regardless of raw noise.
    ts = pd.DataFrame(
        [
            _base_row(
                Year=2020,
                regtot_mail=1_000,
                regrej_mail=25,
                regtot_online=2_000,
                regrej_online=60,
                regtot_automatic=500,
                regrej_automatic=10,
                regtot_polls=0,
                regrej_polls=0,
            ),
            _base_row(
                Year=2022,
                regtot_mail=800,
                regrej_mail=16,
                regtot_automatic=0,
                regrej_automatic=0,
                regtot_polls=100,
                regrej_polls=1,
            ),
            _base_row(
                Year=2024,
                regtot_mail=1_000,
                regrej_mail=20,
                regtot_inpers=500,
                regrej_inpers=5,
                regtot_online=2_000,
                regrej_online=60,
                regtot_automatic=4_000,
                regrej_automatic=40,
                regtot_dmv=3_000,
                regrej_dmv=90,
                regtot_nvra=200,
                regrej_nvra=44,
                regtot_stagncy=50,
                regrej_stagncy=8,
                regtot_recruit=20,
                regrej_recruit=3,
                regtot_nonnvra=100,
                regrej_nonnvra=15,
                regtot_drives=300,
                regrej_drives=27,
                regtot_polls=600,
                regrej_polls=6,
            ),
        ]
    )

    ch = build_channel_rates_table(ts, years=(2020, 2022, 2024))
    assert len(ch) == len(ts) * 11
    assert set(ch["Channel"]) == {lbl for lbl, _, _ in REGISTRATION_CHANNEL_SPECS}
    assert set(ch["Channel_Stem"]) == {stem for _, stem, _ in REGISTRATION_CHANNEL_SPECS}
    assert "Other" not in set(ch["Channel"])

    # 2020/2022 automatic & polls strictly null and flagged Item_Not_Covered_Flag=True.
    inactive = ch[
        (ch["Channel_Stem"].isin(["automatic", "polls"])) & (ch["Year"].isin([2020, 2022]))
    ]
    assert len(inactive) == 4
    assert inactive["Item_Not_Covered_Flag"].all()
    assert inactive["Denominator"].isna().all()
    assert inactive["Numerator"].isna().all()
    assert inactive["State_Coverage_Share"].isna().all()
    assert (~inactive["Meets_Coverage_Threshold"]).all()
    assert inactive["Rate_CI_Low"].isna().all() and inactive["Rate_CI_High"].isna().all()

    # 2024 automatic & polls active with exact rates, coverage, and Wilson CIs.
    active24 = ch[(ch["Channel_Stem"].isin(["automatic", "polls"])) & (ch["Year"] == 2024)]
    assert (~active24["Item_Not_Covered_Flag"]).all()
    assert active24["Meets_Coverage_Threshold"].all()
    auto24 = active24[active24["Channel_Stem"] == "automatic"].iloc[0]
    assert auto24["Numerator"] == pytest.approx(40.0)
    assert auto24["Denominator"] == pytest.approx(4_000.0)
    assert float(auto24["Rate_CI_Low"]) < 0.01 < float(auto24["Rate_CI_High"])


def test_channel_rates_verified_zero_denom_recovery_and_anomalies() -> None:
    ts = pd.DataFrame(
        [
            # Large county reports valid Disabilities (20/100) and small-N Armed Forces (2/10).
            _base_row(
                FIPSCode="4200300000",
                Jurisdiction_Name="BIG COUNTY",
                regist_tot=30_000,
                turnout_tot=20_000,
                regtot_mail=50,
                regrej_mail=5,
                regtot_stagncy=100,
                regrej_stagncy=20,
                regtot_recruit=10,
                regrej_recruit=2,
                regtot_nvra=50,
                regrej_nvra=60,  # N > D anomaly!
            ),
            # Small town 1: genuine 0 applications with -77 valid skip on Disabilities.
            _base_row(
                FIPSCode="4200500000",
                Jurisdiction_Name="SMALL TOWN A",
                regist_tot=35_000,
                turnout_tot=25_000,
                regtot_stagncy=0,
                regrej_stagncy=-77,
                regtot_recruit=0,
                regrej_recruit=0,
                regtot_nvra=0,
                regrej_nvra=5,  # denom == 0 & numer > 0 anomaly!
            ),
            # Small town 2: genuine 0 on Disabilities, but missing (-99 -> NA) on Armed Forces.
            _base_row(
                FIPSCode="4200700000",
                Jurisdiction_Name="SMALL TOWN B",
                regist_tot=35_000,
                turnout_tot=25_000,
                regtot_stagncy=0,
                regrej_stagncy=0,
                regtot_recruit=-99,
                regrej_recruit=-99,
                regtot_nvra=200,
                regrej_nvra=40,
            ),
        ]
    )
    # Cast channel columns to Arrow int64 to exercise Arrow <NA> sentinel-comparison semantics.
    for col in ("regtot_stagncy", "regrej_stagncy", "regtot_recruit", "regrej_recruit"):
        ts[col] = ts[col].astype(pd.ArrowDtype(pa.int64()))

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        ch = build_channel_rates_table(ts, years=(2024,))
    assert not [w for w in caught if issubclass(w.category, RuntimeWarning)]

    # Disabilities: both zero-activity towns (-77 and 0) recovered -> 100% coverage, no 0/0 emitted.
    dis = ch[ch["Channel"] == "Disabilities"]
    assert dis["State_Coverage_Share"].iloc[0] == pytest.approx(1.0)
    assert bool(dis["Meets_Coverage_Threshold"].iloc[0])
    assert dis["Numerator"].sum() == pytest.approx(20.0)
    assert dis["Denominator"].sum() == pytest.approx(100.0)
    assert not (dis["Denominator"] == 0).fillna(False).any()

    # Armed Forces: SMALL TOWN B is -99 -> NEVER exempted -> dual cov = min(65/100, 45/70).
    af = ch[ch["Channel"] == "Armed Forces"]
    assert af["State_Coverage_Share"].iloc[0] == pytest.approx(45 / 70)
    assert not bool(af["Meets_Coverage_Threshold"].iloc[0])
    big_af = af[af["Jurisdiction_Name"] == "BIG COUNTY"].iloc[0]
    assert bool(big_af["Small_Denominator_Flag"]) and not bool(big_af["High_Variance_Flag"])

    # Mail: BIG COUNTY has valid D=50 in [25, 100) -> High_Variance_Flag=True.
    mail_big = ch[(ch["Channel"] == "Mail") & (ch["Jurisdiction_Name"] == "BIG COUNTY")].iloc[0]
    assert bool(mail_big["High_Variance_Flag"]) and not bool(mail_big["Small_Denominator_Flag"])

    # NVRA: BIG COUNTY has N > D (60/50) -> excluded (NA/NA), Rate_Anomaly_Flag=True, null CI.
    # SMALL TOWN A has D==0 & N==5 -> excluded (NA/NA), Rate_Anomaly_Flag=True, NOT verified zero!
    nvra = ch[ch["Channel"] == "NVRA"].set_index("Jurisdiction_Name")
    assert bool(nvra.loc["BIG COUNTY", "Rate_Anomaly_Flag"])
    assert pd.isna(nvra.loc["BIG COUNTY", "Denominator"])
    assert pd.isna(nvra.loc["BIG COUNTY", "Numerator"])
    assert not bool(nvra.loc["BIG COUNTY", "High_Variance_Flag"])
    assert pd.isna(nvra.loc["BIG COUNTY", "Rate_CI_Low"])
    assert pd.isna(nvra.loc["BIG COUNTY", "Rate_CI_High"])
    assert bool(nvra.loc["SMALL TOWN A", "Rate_Anomaly_Flag"])
    assert pd.isna(nvra.loc["SMALL TOWN A", "Denominator"])
    assert nvra.loc["SMALL TOWN A", "State_Coverage_Share"] == pytest.approx(35 / 100)


def test_verified_zero_excludes_minus99_dna_raw_and_via_sentinel_ledger() -> None:
    # P1-1: (regtot == 0, regrej == -99) must NEVER be credited as verified zero (IN/AR pattern),
    # whether -99 appears raw on the column OR via the sidecar sentinel ledger on cleaned data.
    raw_ts = pd.DataFrame(
        [
            _base_row(
                FIPSCode="1800100000",
                Jurisdiction_Name="ADAMS",
                State_Full="INDIANA",
                State_Abbr="IN",
                Year=2024,
                regist_tot=40_000,
                turnout_tot=20_000,
                regtot_drives=100,
                regrej_drives=10,
            ),
            _base_row(
                FIPSCode="1800300000",
                Jurisdiction_Name="ALLEN",
                State_Full="INDIANA",
                State_Abbr="IN",
                Year=2024,
                regist_tot=60_000,
                turnout_tot=30_000,
                regtot_drives=0,
                regrej_drives=-99,  # DNA, NOT verified zero!
            ),
        ]
    )
    raw_ts["regtot_drives"] = raw_ts["regtot_drives"].astype(pd.ArrowDtype(pa.int64()))
    raw_ts["regrej_drives"] = raw_ts["regrej_drives"].astype(pd.ArrowDtype(pa.int64()))

    ch_raw = build_channel_rates_table(raw_ts, years=(2024,))
    dr_raw = ch_raw[ch_raw["Channel"] == "Registered Drives"]
    assert dr_raw["State_Coverage_Share"].iloc[0] == pytest.approx(0.40)
    assert not bool(dr_raw["Meets_Coverage_Threshold"].iloc[0])

    # Cleaned timeseries (regrej_drives masked to <NA>) paired with sentinel ledger (-99).
    cleaned_ts = raw_ts.copy()
    cleaned_ts.loc[1, "regrej_drives"] = pd.NA
    sentinels = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "IN",
                "FIPSCode": "1800300000",
                "Jurisdiction_Name": "ALLEN",
                "variable": "regrej_drives",
                "sentinel_code": -99,
            }
        ]
    )
    ch_ledger = build_tableau_tables(cleaned_ts, sentinels=sentinels, years=(2024,))[
        "channel_rates"
    ]
    dr_ledger = ch_ledger[ch_ledger["Channel"] == "Registered Drives"]
    assert dr_ledger["State_Coverage_Share"].iloc[0] == pytest.approx(0.40)
    assert not bool(dr_ledger["Meets_Coverage_Threshold"].iloc[0])

    # Contrast: sentinel code -77 (Valid Skip) on the same cleaned row IS credited as verified zero.
    sentinels_77 = sentinels.assign(sentinel_code=-77)
    ch_77 = build_tableau_tables(cleaned_ts, sentinels=sentinels_77, years=(2024,))["channel_rates"]
    dr_77 = ch_77[ch_77["Channel"] == "Registered Drives"]
    assert dr_77["State_Coverage_Share"].iloc[0] == pytest.approx(1.0)
    assert bool(dr_77["Meets_Coverage_Threshold"].iloc[0])


def test_wilson_ci_95_exact_endpoints_and_defensive_guards() -> None:
    numer = pd.Series([0.0, 100.0, 5.0, 14.0, 1.0, -1.0, pd.NA], dtype="Float64")
    denom = pd.Series([10.0, 100.0, 50.0, 11.0, 0.0, 10.0, 10.0], dtype="Float64")
    valid = pd.Series([True] * len(numer), dtype="bool")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        lo, hi = wilson_ci_95(numer, denom, valid)
    assert not [w for w in caught if issubclass(w.category, RuntimeWarning)]

    z = 1.959963984540054
    assert float(lo.iloc[0]) == 0.0
    assert float(hi.iloc[0]) == pytest.approx((z**2) / (10.0 + z**2))
    assert float(lo.iloc[1]) == pytest.approx(100.0 / (100.0 + z**2))
    assert float(hi.iloc[1]) == 1.0
    assert float(lo.iloc[2]) < 0.10 < float(hi.iloc[2])
    # Rows 3..6 are invalid (N>D, D==0, N<0, NA) -> strictly pd.NA despite valid=True.
    for idx in (3, 4, 5, 6):
        assert pd.isna(lo.iloc[idx]) and pd.isna(hi.iloc[idx])


def test_mail_reasons_all_18_reasons_groups_cycle_guards_and_reason_share_matching() -> None:
    ts = pd.DataFrame(
        [
            _base_row(
                Year=2020,
                mail_ret=1_000,
                mail_rej_tot=50,
                mail_rej_late=10,
                mail_rej_nomatchsign=20,
                mail_rej_novotersign=5,
                mail_rej_noeosign=3,  # Active in 2020!
                mail_rej_postmark=99,  # -66 in 2020 (must be masked despite synthetic value)
                mail_rej_nosecrenvel=88,  # -66 in 2020
                mail_rej_ineligible=77,  # -66 in 2020
                mail_rej_oth1=2,
                mail_rej_oth2=3,
                mail_rej_oth3=None,
                mail_rej_oth4=None,
            ),
            # P1-2: mail_rej_tot is NA -> Numerator/Denominator kept, reason-share pair both NA!
            _base_row(
                Year=2022,
                mail_ret=2_000,
                mail_rej_tot=None,
                mail_rej_late=10,
                mail_rej_postmark=4,
                mail_rej_nosecrenvel=6,
                mail_rej_ineligible=2,
                mail_rej_noeosign=15,  # Retired (-66) in 2022!
            ),
            # P1-2: mail_rej_tot == 0 with mail_rej_late == 10 -> reason-share pair both NA!
            _base_row(
                Year=2024,
                mail_ret=2_500,
                mail_rej_tot=0,
                mail_rej_late=10,
                mail_rej_postmark=5,
                mail_rej_nosecrenvel=7,
                mail_rej_ineligible=3,
                mail_rej_noeosign=0,  # Retired (-66) in 2024!
            ),
        ]
    )

    mr = build_mail_reasons_table(ts, years=(2020, 2022, 2024))
    assert len(mr) == len(ts) * 18
    assert (mr["Reason_Share_Numerator"].isna() == mr["Total_Mail_Rejected_Matched"].isna()).all()
    assert set(mr["Reason"]) == {r for r, *_ in MAIL_REASON_SPECS}
    assert set(mr["Reason_Group"]) == {
        "timing",
        "signature_discretionary",
        "signature_missing",
        "envelope_mechanical",
        "eligibility",
        "documentation",
        "official_error",
        "other",
    }

    # 2020 -66 items strictly null & flagged; active in 2022/2024.
    new_in_22 = ["Missing/Illegible Postmark", "No Secrecy Envelope", "Voter Ineligible"]
    nc20 = mr[(mr["Reason"].isin(new_in_22)) & (mr["Year"] == 2020)]
    assert nc20["Item_Not_Covered_Flag"].all()
    assert nc20["Numerator"].isna().all()
    assert nc20["Reason_Share_Numerator"].isna().all()
    assert nc20["Total_Mail_Rejected_Matched"].isna().all()
    act22 = mr[(mr["Reason"].isin(new_in_22)) & (mr["Year"] == 2022)]
    assert (~act22["Item_Not_Covered_Flag"]).all()
    assert act22["Numerator"].notna().all()

    # P1-2: Late / Missed Deadline across 2020 (valid tot=50), 2022 (tot=NA), 2024 (tot=0).
    late = mr[mr["Reason"] == "Late / Missed Deadline"].set_index("Year")
    assert late.loc[2020, "Numerator"] == pytest.approx(10.0)
    assert late.loc[2020, "Reason_Share_Numerator"] == pytest.approx(10.0)
    assert late.loc[2020, "Total_Mail_Rejected_Matched"] == pytest.approx(50.0)
    for yr in (2022, 2024):
        assert late.loc[yr, "Numerator"] == pytest.approx(10.0)
        assert pd.isna(late.loc[yr, "Reason_Share_Numerator"])
        assert pd.isna(late.loc[yr, "Total_Mail_Rejected_Matched"])

    # Retired mail_rej_noeosign active in 2020, strictly -66 guarded in 2022 & 2024.
    eo = mr[mr["Reason"] == "No Election Official Signature"].set_index("Year")
    assert not bool(eo.loc[2020, "Item_Not_Covered_Flag"])
    assert eo.loc[2020, "Numerator"] == pytest.approx(3.0)
    assert eo.loc[2020, "Reason_Share_Numerator"] == pytest.approx(3.0)
    assert eo.loc[2020, "Total_Mail_Rejected_Matched"] == pytest.approx(50.0)
    for yr in (2022, 2024):
        assert bool(eo.loc[yr, "Item_Not_Covered_Flag"])
        assert pd.isna(eo.loc[yr, "Numerator"])
        assert pd.isna(eo.loc[yr, "Reason_Share_Numerator"])
        assert pd.isna(eo.loc[yr, "Total_Mail_Rejected_Matched"])
        assert pd.isna(eo.loc[yr, "State_Coverage_Share"])
        assert not bool(eo.loc[yr, "Meets_Coverage_Threshold"])

    # Other sums oth1..oth4 (2+3=5 in 2020; NA in 2022/2024 where all four are absent).
    oth = mr[mr["Reason"] == "Other"].set_index("Year")
    assert oth.loc[2020, "Numerator"] == pytest.approx(5.0)
    assert oth.loc[2020, "Reason_Share_Numerator"] == pytest.approx(5.0)
    assert oth.loc[2020, "Total_Mail_Rejected_Matched"] == pytest.approx(50.0)
    assert pd.isna(oth.loc[2022, "Numerator"])
    assert pd.isna(oth.loc[2022, "Reason_Share_Numerator"])
    assert pd.isna(oth.loc[2022, "Total_Mail_Rejected_Matched"])


def test_true_eac_active_years_preserve_2016_2018_and_handle_ineligible_gap() -> None:
    # P1-3: 2016/2018 data preserved on historical items; 2006/2008/2010 boundaries respected.
    years = (2006, 2008, 2010, 2016, 2018, 2020, 2022, 2024)
    ts = pd.DataFrame(
        [
            _base_row(
                Year=yr,
                regtot_mail=1_000,
                regrej_mail=20,
                regtot_online=500,
                regrej_online=15,
                regtot_automatic=200,
                regrej_automatic=4,
                mail_ret=1_000,
                mail_rej_tot=30,
                mail_rej_late=10,
                mail_rej_postmark=2,
                mail_rej_ineligible=4,
                mail_rej_noeosign=1,
            )
            for yr in years
        ]
    )

    ch = build_channel_rates_table(ts, years=years)
    mr = build_mail_reasons_table(ts, years=years)

    # Registration channels: mail active 2008+, online active 2010+, automatic active 2024 only.
    mail_ch = ch[ch["Channel"] == "Mail"].set_index("Year")
    assert bool(mail_ch.loc[2006, "Item_Not_Covered_Flag"])
    for yr in (2008, 2010, 2016, 2018, 2020, 2022, 2024):
        assert not bool(mail_ch.loc[yr, "Item_Not_Covered_Flag"])
        assert mail_ch.loc[yr, "Numerator"] == pytest.approx(20.0)

    online_ch = ch[ch["Channel"] == "Online"].set_index("Year")
    assert bool(online_ch.loc[2008, "Item_Not_Covered_Flag"])
    for yr in (2010, 2016, 2018, 2020, 2022, 2024):
        assert not bool(online_ch.loc[yr, "Item_Not_Covered_Flag"])
        assert online_ch.loc[yr, "Numerator"] == pytest.approx(15.0)

    auto_ch = ch[ch["Channel"] == "Automatic Registration"].set_index("Year")
    for yr in (2016, 2018, 2020, 2022):
        assert bool(auto_ch.loc[yr, "Item_Not_Covered_Flag"])
    assert not bool(auto_ch.loc[2024, "Item_Not_Covered_Flag"])

    # Mail reasons: late preserved in 2016/2018; postmark 2022+; ineligible active 2006 & 2022+!
    late_mr = mr[mr["Reason"] == "Late / Missed Deadline"].set_index("Year")
    for yr in (2006, 2016, 2018, 2020, 2022, 2024):
        assert not bool(late_mr.loc[yr, "Item_Not_Covered_Flag"])
        assert late_mr.loc[yr, "Numerator"] == pytest.approx(10.0)

    inelig_mr = mr[mr["Reason"] == "Voter Ineligible"].set_index("Year")
    for yr in (2006, 2022, 2024):
        assert not bool(inelig_mr.loc[yr, "Item_Not_Covered_Flag"])
        assert inelig_mr.loc[yr, "Numerator"] == pytest.approx(4.0)
    for yr in (2008, 2010, 2016, 2018, 2020):
        assert bool(inelig_mr.loc[yr, "Item_Not_Covered_Flag"])
        assert pd.isna(inelig_mr.loc[yr, "Numerator"])

    eo_mr = mr[mr["Reason"] == "No Election Official Signature"].set_index("Year")
    for yr in (2006, 2016, 2018, 2020):
        assert not bool(eo_mr.loc[yr, "Item_Not_Covered_Flag"])
    for yr in (2022, 2024):
        assert bool(eo_mr.loc[yr, "Item_Not_Covered_Flag"])


def test_prior_cycle_vbm_share_aligned_denom_anomalies_coverage_gate_and_canonical_keys() -> None:
    # P0-1 & P2-2: aligned denom = turnout_tot + mail_rej_tot.fillna(0), 10x anomaly excluded at
    # BOTH jurisdiction and state levels, 80% turnout-weighted state gate, and dup warning logged.
    ts_fallback = pd.DataFrame(
        [
            _base_row(
                Year=2018, mail_ret=1_000, turnout_tot=19_900, mail_rej_tot=100
            ),  # 1000/20000
            # Historical duplicate in 2018: deduplicated with warning, no row explosion.
            _base_row(Year=2018, mail_ret=1_000, turnout_tot=19_900, mail_rej_tot=100),
            _base_row(Year=2020, mail_ret=16_000, turnout_tot=39_800, mail_rej_tot=200),  # 40%
            _base_row(Year=2022, mail_ret=7_500, turnout_tot=29_800, mail_rej_tot=200),  # 25%
            _base_row(Year=2024, mail_ret=12_000, turnout_tot=39_800, mail_rej_tot=200),  # 30%
            # All-mail county: mail_ret (1010) > turnout_tot (1000) because 15 mail rejected ->
            # aligned denom = 1000 + 15 = 1015, so VBM_Share = 1010 / 1015 (in [0, 1]!).
            _base_row(
                FIPSCode="4200500000",
                Jurisdiction_Name="ALLMAIL COUNTY",
                Year=2024,
                mail_ret=1_010,
                turnout_tot=1_000,
                mail_rej_tot=15,
            ),
            # 10x upstream data-entry anomaly: mail_ret=10000 vs turnout_tot=1000, mail_rej_tot=5 ->
            # masked NA at BOTH jurisdiction and state levels (state retains >=80% turnout cov!).
            _base_row(
                FIPSCode="4200700000",
                Jurisdiction_Name="ANOMALY COUNTY",
                Year=2024,
                mail_ret=10_000,
                turnout_tot=1_000,
                mail_rej_tot=5,
            ),
            # Low-coverage state (NY 2024): 60% of turnout missing mail_ret -> State_VBM_Share NA.
            _base_row(
                FIPSCode="3600100000",
                Jurisdiction_Name="ALBANY",
                State_Full="NEW YORK",
                State_Abbr="NY",
                Year=2024,
                mail_ret=2_000,
                turnout_tot=40_000,
                mail_rej_tot=0,
            ),
            _base_row(
                FIPSCode="3606100000",
                Jurisdiction_Name="NEW YORK",
                State_Full="NEW YORK",
                State_Abbr="NY",
                Year=2024,
                mail_ret=None,
                turnout_tot=60_000,
                mail_rej_tot=0,
            ),
        ]
    )

    logged_warnings: list[str] = []
    sink_id = logger.add(logged_warnings.append, level="WARNING")
    try:
        tables = build_tableau_tables(ts_fallback, years=(2020, 2022, 2024))
    finally:
        logger.remove(sink_id)
    assert any("duplicate prior-cycle VBM key" in msg for msg in logged_warnings)

    mr = tables["mail_reasons"]
    late = mr[mr["Reason"] == "Late / Missed Deadline"]
    all_pa = late[late["Jurisdiction_Name"] == "ALLEGHENY"].set_index("Year")

    assert all_pa.loc[2020, "VBM_Share"] == pytest.approx(0.40)
    assert all_pa.loc[2020, "Prior_Cycle_VBM_Share"] == pytest.approx(0.05)
    assert all_pa.loc[2020, "VBM_Expansion_Delta"] == pytest.approx(0.35)
    assert all_pa.loc[2022, "Prior_Cycle_VBM_Share"] == pytest.approx(0.40)
    assert all_pa.loc[2022, "VBM_Expansion_Delta"] == pytest.approx(-0.15)
    assert all_pa.loc[2024, "Prior_Cycle_VBM_Share"] == pytest.approx(0.25)
    assert all_pa.loc[2024, "VBM_Expansion_Delta"] == pytest.approx(0.05)

    # All-mail county preserved with exact aligned ratio 1010 / 1015.
    allmail = late[late["Jurisdiction_Name"] == "ALLMAIL COUNTY"].iloc[0]
    assert allmail["VBM_Share"] == pytest.approx(1_010 / 1_015)

    # 10x anomaly excluded from BOTH jurisdiction VBM_Share and state State_VBM_Share!
    anom = late[late["Jurisdiction_Name"] == "ANOMALY COUNTY"].iloc[0]
    assert pd.isna(anom["VBM_Share"]) and pd.isna(anom["VBM_Expansion_Delta"])
    expected_pa24_state = (12_000 + 1_010) / (40_000 + 1_015)
    assert all_pa.loc[2024, "State_VBM_Share"] == pytest.approx(expected_pa24_state)
    assert all_pa.loc[2024, "State_Prior_Cycle_VBM_Share"] == pytest.approx(0.25)

    # Low-coverage NY 2024 (40% turnout coverage < 80%) suppresses State_VBM_Share to NA.
    ny24 = late[late["State_Abbr"] == "NY"]
    assert ny24["State_VBM_Share"].isna().all()

    # canonical_geo_id matches renamed jurisdictions across cycles and never joins null IDs.
    ts_canon = pd.DataFrame(
        [
            _base_row(
                Year=2018,
                canonical_geo_id="51097",
                Jurisdiction_Name="KING & QUEEN COUNTY",
                mail_ret=500,
                turnout_tot=5_000,
                mail_rej_tot=0,
            ),
            _base_row(
                Year=2020,
                canonical_geo_id="51097",
                Jurisdiction_Name="KING AND QUEEN COUNTY",
                mail_ret=2_000,
                turnout_tot=5_000,
                mail_rej_tot=0,
            ),
            _base_row(
                Year=2018,
                canonical_geo_id=None,
                Jurisdiction_Name="UNMAPPED A",
                mail_ret=100,
                turnout_tot=1_000,
                mail_rej_tot=0,
            ),
            _base_row(
                Year=2020,
                canonical_geo_id=None,
                Jurisdiction_Name="UNMAPPED B",
                mail_ret=200,
                turnout_tot=1_000,
                mail_rej_tot=0,
            ),
        ]
    )
    vbm = compute_prior_cycle_vbm_share(ts_canon)
    assert vbm.loc[1, "Prior_Cycle_VBM_Share"] == pytest.approx(0.10)
    assert vbm.loc[1, "VBM_Expansion_Delta"] == pytest.approx(0.30)
    assert pd.isna(vbm.loc[3, "Prior_Cycle_VBM_Share"])


def test_validate_channel_and_mail_tables_rejects_broken_invariants() -> None:
    ts = pd.DataFrame([_base_row(Year=2024, regtot_mail=100, regrej_mail=5, mail_rej_late=2)])
    ch = build_channel_rates_table(ts, years=(2024,))
    mr = build_mail_reasons_table(ts, years=(2024,))
    validate_channel_and_mail_tables(ch, mr, n_rows=1)

    with pytest.raises(ValueError, match="row count"):
        validate_channel_and_mail_tables(ch.iloc[:-1], mr, n_rows=1)

    bad_ch = ch.copy()
    bad_ch.loc[0, ["Denominator", "Numerator"]] = [0.0, 0.0]
    with pytest.raises(ValueError, match="Zero Denominator"):
        validate_channel_and_mail_tables(bad_ch, mr, n_rows=1)

    bad_ch2 = ch.copy()
    bad_ch2.loc[0, "Denominator"] = 100.0
    bad_ch2.loc[0, "Numerator"] = pd.NA
    with pytest.raises(ValueError, match="Unmatched"):
        validate_channel_and_mail_tables(bad_ch2, mr, n_rows=1)

    bad_mr = mr.copy()
    nc_idx = bad_mr.index[bad_mr["Item_Not_Covered_Flag"]].tolist()[0]
    bad_mr.loc[nc_idx, ["Denominator", "Numerator"]] = [100.0, 1.0]
    with pytest.raises(ValueError, match="Item_Not_Covered_Flag"):
        validate_channel_and_mail_tables(ch, bad_mr, n_rows=1)

    # Unmatched Reason_Share_Numerator / Total_Mail_Rejected_Matched
    bad_mr2 = mr.copy()
    valid_idx = bad_mr2.index[bad_mr2["Numerator"].notna()].tolist()[0]
    bad_mr2.loc[valid_idx, "Total_Mail_Rejected_Matched"] = pd.NA
    with pytest.raises(ValueError, match="Reason_Share_Numerator"):
        validate_channel_and_mail_tables(ch, bad_mr2, n_rows=1)

    # Zero Total_Mail_Rejected_Matched
    bad_mr3 = mr.copy()
    bad_mr3.loc[valid_idx, ["Reason_Share_Numerator", "Total_Mail_Rejected_Matched"]] = [1.0, 0.0]
    with pytest.raises(ValueError, match="Zero Total_Mail_Rejected_Matched"):
        validate_channel_and_mail_tables(ch, bad_mr3, n_rows=1)

    # Both VBM_Share > 1 and State_VBM_Share > 1 rejected, and Reason_Share_Coverage_Share > 1.
    for col in ("Reason_Share_Coverage_Share", "VBM_Share", "State_VBM_Share"):
        bad_vbm = mr.copy()
        bad_vbm.loc[0, col] = 1.05
        with pytest.raises(ValueError, match=f"{col} outside"):
            validate_channel_and_mail_tables(ch, bad_vbm, n_rows=1)

    bad_nc_rs = mr.copy()
    bad_nc_rs.loc[nc_idx, "Reason_Share_Coverage_Share"] = 0.90
    with pytest.raises(ValueError, match="Item_Not_Covered_Flag"):
        validate_channel_and_mail_tables(ch, bad_nc_rs, n_rows=1)


def test_end_to_end_sentinel_ledger_blocks_minus99_verified_zero_for_regrej_drives() -> None:
    """End-to-end BLOCKER #1 regression: extract_sentinel_ledger + clean -> build_channel_rates."""
    raw = pd.DataFrame(
        [
            _base_row(
                FIPSCode="1800100000",
                Jurisdiction_Name="ADAMS",
                State_Full="INDIANA",
                State_Abbr="IN",
                Year=2024,
                regist_tot=40_000,
                turnout_tot=20_000,
                regtot_drives=100,
                regrej_drives=10,
            ),
            _base_row(
                FIPSCode="1800300000",
                Jurisdiction_Name="ALLEN",
                State_Full="INDIANA",
                State_Abbr="IN",
                Year=2024,
                regist_tot=60_000,
                turnout_tot=30_000,
                regtot_drives=0,
                regrej_drives=-99,  # DNA must NEVER become Verified_Zero_Denom after cleaning!
            ),
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)

    cleaned, _, _, ledger = clean_sentinels_and_summarize(raw)
    assert pd.isna(cleaned.loc[1, "regrej_drives"])
    assert "regrej_drives" in ledger.columns and int(ledger.loc[1, "regrej_drives"]) == -99

    ch = build_channel_rates_table(cleaned, sentinels=ledger, years=(2024,))
    drives = ch[ch["Channel_Stem"] == "drives"].set_index("Jurisdiction_Name")
    assert bool(drives.loc["ALLEN", "Verified_Zero_Denom"]) is False
    assert bool(drives.loc["ALLEN", "Meets_Coverage_Threshold"]) is False
    assert drives.loc["ALLEN", "State_Coverage_Share"] == pytest.approx(0.40)

    # -88 (Does Not Apply) through the same pipeline is ALSO excluded from Verified_Zero_Denom.
    raw_88 = raw.copy()
    raw_88.loc[1, "regrej_drives"] = -88
    cleaned_88, _, _, ledger_88 = clean_sentinels_and_summarize(raw_88)
    ch_88 = build_channel_rates_table(cleaned_88, sentinels=ledger_88, years=(2024,))
    drives_88 = ch_88[ch_88["Channel_Stem"] == "drives"].set_index("Jurisdiction_Name")
    assert bool(drives_88.loc["ALLEN", "Verified_Zero_Denom"]) is False
    assert bool(drives_88.loc["ALLEN", "Meets_Coverage_Threshold"]) is False
    assert drives_88.loc["ALLEN", "State_Coverage_Share"] == pytest.approx(0.40)

    # Contrast: -77 (Valid Skip) through the exact same pipeline IS credited as verified zero.
    raw_77 = raw.copy()
    raw_77.loc[1, "regrej_drives"] = -77
    cleaned_77, _, _, ledger_77 = clean_sentinels_and_summarize(raw_77)
    ch_77 = build_channel_rates_table(cleaned_77, sentinels=ledger_77, years=(2024,))
    drives_77 = ch_77[ch_77["Channel_Stem"] == "drives"].set_index("Jurisdiction_Name")
    assert bool(drives_77.loc["ALLEN", "Verified_Zero_Denom"]) is True
    assert bool(drives_77.loc["ALLEN", "Meets_Coverage_Threshold"]) is True
    assert drives_77.loc["ALLEN", "State_Coverage_Share"] == pytest.approx(1.0)


def test_prior_cycle_vbm_share_docstring_documents_biennial_year_minus_2() -> None:
    doc = compute_prior_cycle_vbm_share.__doc__ or ""
    assert "Year - 2" in doc
    assert "Year - 4" in doc


def test_mail_reasons_reason_share_coverage_gate_and_anomaly_flag() -> None:
    """R2-1 M2: dedicated Reason_Share coverage gate (<80% mail_rej_tot) and anomaly flag."""
    ts = pd.DataFrame(
        [
            # OH 2024 pattern: >=80% mail_ret coverage (9000/9500=94.7%, 85k/95k=89.5% voters),
            # but only 50% of mail_rej_tot (100/200) reports the reason -> Reason_Share fails!
            _base_row(
                FIPSCode="3904900000",
                county_fips="39049",
                Jurisdiction_Name="FRANKLIN",
                State_Full="OHIO",
                State_Abbr="OH",
                Year=2024,
                regist_tot=85_000,
                turnout_tot=60_000,
                turnout_mail=9_000,
                mail_ret=9_000,
                mail_rej_tot=100,
                mail_rej_late=40,
            ),
            _base_row(
                FIPSCode="3903500000",
                county_fips="39035",
                Jurisdiction_Name="CUYAHOGA",
                State_Full="OHIO",
                State_Abbr="OH",
                Year=2024,
                regist_tot=10_000,
                turnout_tot=6_000,
                turnout_mail=500,
                mail_ret=500,
                mail_rej_tot=100,
                mail_rej_late=None,  # 50% of state mail_rej_tot missing!
            ),
            # KS 2024 McPherson pattern: Reason_Share_Numerator (52) > Total_Mail_Rejected (2),
            # plus a verified-zero rejection county (mail_rej_tot=0, reason=0) and a zero-denom
            # anomaly county (mail_rej_tot=0, reason=7 > 0).
            _base_row(
                FIPSCode="2011300000",
                county_fips="20113",
                Jurisdiction_Name="MCPHERSON",
                State_Full="KANSAS",
                State_Abbr="KS",
                Year=2024,
                regist_tot=50_000,
                turnout_tot=30_000,
                turnout_mail=1_000,
                mail_ret=1_000,
                mail_rej_tot=2,
                mail_rej_unsealenvel=52,  # 52 > 2 -> Reason_Share_Anomaly_Flag=True!
                mail_rej_late=1,
            ),
            _base_row(
                FIPSCode="2000100000",
                county_fips="20001",
                Jurisdiction_Name="ALLEN",
                State_Full="KANSAS",
                State_Abbr="KS",
                Year=2024,
                regist_tot=45_000,
                turnout_tot=27_000,
                turnout_mail=500,
                mail_ret=500,
                mail_rej_tot=0,  # Verified zero rejections -> covered, NOT anomaly!
                mail_rej_unsealenvel=0,
                mail_rej_late=0,
            ),
            _base_row(
                FIPSCode="2000300000",
                county_fips="20003",
                Jurisdiction_Name="ANDERSON",
                State_Full="KANSAS",
                State_Abbr="KS",
                Year=2024,
                regist_tot=5_000,
                turnout_tot=3_000,
                turnout_mail=200,
                mail_ret=200,
                mail_rej_tot=0,
                mail_rej_unsealenvel=0,
                mail_rej_late=7,  # mail_rej_tot==0 & reason>0 -> Reason_Share_Anomaly_Flag=True!
            ),
        ]
    )

    mr = build_mail_reasons_table(ts, years=(2024,))
    oh_late = mr[(mr["State_Abbr"] == "OH") & (mr["Reason"] == "Late / Missed Deadline")]
    assert oh_late["State_Coverage_Share"].iloc[0] == pytest.approx(85_000 / 95_000)
    assert bool(oh_late["Meets_Coverage_Threshold"].iloc[0]) is True
    assert oh_late["Reason_Share_Coverage_Share"].iloc[0] == pytest.approx(0.50)
    assert bool(oh_late["Meets_Reason_Share_Coverage_Threshold"].iloc[0]) is False
    assert not oh_late["Reason_Share_Anomaly_Flag"].any()

    ks_unseal = mr[(mr["State_Abbr"] == "KS") & (mr["Reason"] == "Envelope Not Sealed")].set_index(
        "Jurisdiction_Name"
    )
    # R6 strict-binomial guard: McPherson (52/2) is flagged AND nulled from matched sums/coverage.
    assert pd.isna(ks_unseal.loc["MCPHERSON", "Reason_Share_Numerator"])
    assert pd.isna(ks_unseal.loc["MCPHERSON", "Total_Mail_Rejected_Matched"])
    assert bool(ks_unseal.loc["MCPHERSON", "Reason_Share_Anomaly_Flag"]) is True
    assert bool(ks_unseal.loc["MCPHERSON", "Rate_Anomaly_Flag"]) is False
    assert bool(ks_unseal.loc["ALLEN", "Reason_Share_Anomaly_Flag"]) is False
    assert ks_unseal["Reason_Share_Coverage_Share"].iloc[0] == pytest.approx(0.0)
    assert bool(ks_unseal["Meets_Reason_Share_Coverage_Threshold"].iloc[0]) is False

    ks_late = mr[(mr["State_Abbr"] == "KS") & (mr["Reason"] == "Late / Missed Deadline")].set_index(
        "Jurisdiction_Name"
    )
    assert bool(ks_late.loc["ANDERSON", "Reason_Share_Anomaly_Flag"]) is True
    assert pd.isna(ks_late.loc["ANDERSON", "Reason_Share_Numerator"])
    assert pd.isna(ks_late.loc["ANDERSON", "Total_Mail_Rejected_Matched"])
    assert bool(ks_late.loc["MCPHERSON", "Reason_Share_Anomaly_Flag"]) is False

    # Retired -66 item in 2024 (No Election Official Signature) keeps all reason-share cols clean.
    eo24 = mr[mr["Reason"] == "No Election Official Signature"]
    assert eo24["Item_Not_Covered_Flag"].all()
    assert eo24["Reason_Share_Coverage_Share"].isna().all()
    assert (~eo24["Meets_Reason_Share_Coverage_Threshold"]).all()
    assert (~eo24["Reason_Share_Anomaly_Flag"]).all()


def test_mail_reasons_decouples_reason_share_from_missing_mail_ret_and_mixed_id_frame() -> None:
    """R3-1 MINOR-4 & R3-3 Finding 3: retain Weber UT / Kanawha WV reason shares + mixed IDs."""
    ts = pd.DataFrame(
        [
            # UT 2024 Weber County pattern: mail_ret is missing, mail_rej_tot=1015, late=147.
            _base_row(
                FIPSCode="4905700000",
                county_fips="49057",
                Jurisdiction_Name="WEBER COUNTY",
                State_Full="UTAH",
                State_Abbr="UT",
                Year=2024,
                regist_tot=150_000,
                turnout_tot=110_000,
                turnout_mail=None,
                mail_ret=None,
                mail_rej_tot=1_015,
                mail_rej_late=147,
            ),
            # WV 2022 Kanawha County pattern: mail_ret is missing, mail_rej_tot=9, late=3.
            _base_row(
                FIPSCode="5403900000",
                county_fips="54039",
                Jurisdiction_Name="KANAWHA COUNTY",
                State_Full="WEST VIRGINIA",
                State_Abbr="WV",
                Year=2022,
                regist_tot=120_000,
                turnout_tot=60_000,
                turnout_mail=None,
                mail_ret=None,
                mail_rej_tot=9,
                mail_rej_late=3,
            ),
        ]
    )
    ch = build_channel_rates_table(ts, years=(2022, 2024))
    mr = build_mail_reasons_table(ts, years=(2022, 2024))
    validate_channel_and_mail_tables(ch, mr, n_rows=len(ts))

    late = mr[mr["Reason"] == "Late / Missed Deadline"].set_index("Jurisdiction_Name")
    for jn, exp_num, exp_den in (("WEBER COUNTY", 147.0, 1_015.0), ("KANAWHA COUNTY", 3.0, 9.0)):
        row = late.loc[jn]
        assert pd.isna(row["Denominator"]) and pd.isna(row["Numerator"])
        assert row["Reason_Share_Numerator"] == pytest.approx(exp_num)
        assert row["Total_Mail_Rejected_Matched"] == pytest.approx(exp_den)
        assert bool(row["Meets_Reason_Share_Coverage_Threshold"]) is True

    # Mixed-type object IDs (int + str + None) convert safely via to_arrow_string.
    mixed = pd.DataFrame(
        {
            "FIPSCode": [100100000, "4905700000", None],
            "county_fips": [1001, "49057", None],
            "Jurisdiction_Name": ["AUTAUGA", "WEBER", "TEST"],
            "State_Full": ["ALABAMA", "UTAH", "UTAH"],
            "State_Abbr": ["AL", "UT", "UT"],
            "Year": [2024, 2024, 2024],
        }
    )
    ids = build_id_frame(mixed)
    assert ids["FIPSCode"].dtype == pd.ArrowDtype(pa.string())
    assert ids["county_fips"].dtype == pd.ArrowDtype(pa.string())
    assert ids["FIPSCode"].iloc[0] == "100100000"
    assert pd.isna(ids["FIPSCode"].iloc[2])


def test_r5_channel_rates_excludes_numer_gt_denom_and_prior_vbm_sums_duplicates() -> None:
    """R5-1 MAJOR-1 & R5-3 WARNING [3]: channel N>D exclusion + prior VBM duplicate summation."""
    # 1. Channel N > D row (150/50) excluded from matched sums so state rate stays in [0, 1].
    ts_ch = pd.DataFrame(
        [
            _base_row(
                FIPSCode="3904900000",
                Jurisdiction_Name="FRANKLIN",
                State_Full="OHIO",
                State_Abbr="OH",
                Year=2024,
                regist_tot=900_000,
                turnout_tot=600_000,
                regtot_stagncy=500,
                regrej_stagncy=30,
            ),
            _base_row(
                FIPSCode="3903500000",
                Jurisdiction_Name="ANOMALY_COUNTY",
                State_Full="OHIO",
                State_Abbr="OH",
                Year=2024,
                regist_tot=50_000,
                turnout_tot=30_000,
                regtot_stagncy=50,
                regrej_stagncy=150,
            ),
        ]
    )
    ch = build_channel_rates_table(ts_ch, years=(2024,))
    dis = ch[ch["Channel_Stem"] == "stagncy"].set_index("Jurisdiction_Name")
    assert pd.isna(dis.loc["ANOMALY_COUNTY", "Numerator"])
    assert pd.isna(dis.loc["ANOMALY_COUNTY", "Denominator"])
    assert bool(dis.loc["ANOMALY_COUNTY", "Rate_Anomaly_Flag"]) is True
    assert pd.isna(dis.loc["ANOMALY_COUNTY", "Rate_CI_Low"])
    assert float(dis["Numerator"].sum() / dis["Denominator"].sum()) == pytest.approx(30 / 500)
    assert bool(dis["Meets_Coverage_Threshold"].iloc[0]) is True

    # 2. Duplicate (canonical_geo_id, Year) prior-cycle rows are summed (100+900)/(1000+3000)=0.25,
    #    NOT arbitrarily truncated to the first row (100/1000=0.10)!
    ts_dup = pd.DataFrame(
        [
            _base_row(
                Year=2018,
                canonical_geo_id="WI_DUP_1",
                Jurisdiction_Name="SPLIT TOWN PART A",
                mail_ret=100,
                turnout_tot=1_000,
                mail_rej_tot=0,
            ),
            _base_row(
                Year=2018,
                canonical_geo_id="WI_DUP_1",
                Jurisdiction_Name="SPLIT TOWN PART B",
                mail_ret=900,
                turnout_tot=3_000,
                mail_rej_tot=0,
            ),
            _base_row(
                Year=2020,
                canonical_geo_id="WI_DUP_1",
                Jurisdiction_Name="SPLIT TOWN",
                mail_ret=2_000,
                turnout_tot=4_000,
                mail_rej_tot=0,
            ),
        ]
    )
    vbm = compute_prior_cycle_vbm_share(ts_dup)
    assert vbm.loc[2, "VBM_Share"] == pytest.approx(0.50)
    assert vbm.loc[2, "Prior_Cycle_VBM_Share"] == pytest.approx(0.25)
    assert vbm.loc[2, "VBM_Expansion_Delta"] == pytest.approx(0.25)

    # Empty valid prior-cycle rows return cleanly with all-NA Prior_Cycle_VBM_Share.
    ts_empty_prior = pd.DataFrame(
        [_base_row(Year=2020, canonical_geo_id="X1", mail_ret=None, turnout_tot=1_000)]
    )
    vbm_empty = compute_prior_cycle_vbm_share(ts_empty_prior)
    assert vbm_empty["Prior_Cycle_VBM_Share"].isna().all()


def test_r6_mail_reasons_strict_binomial_and_sentinel_vzd_exclusion() -> None:
    """R6 Root Causes 1 & 2: mail_reasons enforces N<=D on both ratios + excludes -88/-99 VZD."""
    raw = pd.DataFrame(
        [
            _base_row(
                FIPSCode="2000100000",
                county_fips="20001",
                Jurisdiction_Name="CLEAN COUNTY",
                State_Full="KANSAS",
                State_Abbr="KS",
                Year=2024,
                regist_tot=60_000,
                turnout_tot=40_000,
                turnout_mail=500,
                mail_ret=500,
                mail_rej_tot=100,
                mail_rej_unsealenvel=10,
                mail_rej_oth1=5,
                mail_rej_oth2=0,
                mail_rej_oth3=0,
                mail_rej_oth4=-66,
            ),
            # Both reason > mail_ret AND reason > mail_rej_tot -> nulled & both anomaly flags True!
            _base_row(
                FIPSCode="2000300000",
                county_fips="20003",
                Jurisdiction_Name="EXCEEDS BOTH",
                State_Full="KANSAS",
                State_Abbr="KS",
                Year=2024,
                regist_tot=10_000,
                turnout_tot=6_000,
                turnout_mail=20,
                mail_ret=20,
                mail_rej_tot=5,
                mail_rej_unsealenvel=50,
                mail_rej_oth1=0,
                mail_rej_oth2=0,
                mail_rej_oth3=0,
                mail_rej_oth4=-66,
            ),
            # mail_rej_tot==0 & reason==-99 / other=(-88,-88,-88,-66) -> NEVER verified zero!
            _base_row(
                FIPSCode="2000500000",
                county_fips="20005",
                Jurisdiction_Name="ZERO REJ SENTINEL",
                State_Full="KANSAS",
                State_Abbr="KS",
                Year=2024,
                regist_tot=30_000,
                turnout_tot=20_000,
                turnout_mail=400,
                mail_ret=400,
                mail_rej_tot=0,
                mail_rej_unsealenvel=-99,
                mail_rej_oth1=-88,
                mail_rej_oth2=-88,
                mail_rej_oth3=-88,
                mail_rej_oth4=-66,
            ),
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)
    cleaned, _, _, sent = clean_sentinels_and_summarize(raw)

    mr = build_mail_reasons_table(cleaned, sentinels=sent, years=(2024,))
    unseal = mr[mr["Reason"] == "Envelope Not Sealed"].set_index("Jurisdiction_Name")
    assert pd.isna(unseal.loc["EXCEEDS BOTH", "Numerator"])
    assert pd.isna(unseal.loc["EXCEEDS BOTH", "Denominator"])
    assert bool(unseal.loc["EXCEEDS BOTH", "Rate_Anomaly_Flag"]) is True
    assert pd.isna(unseal.loc["EXCEEDS BOTH", "Reason_Share_Numerator"])
    assert pd.isna(unseal.loc["EXCEEDS BOTH", "Total_Mail_Rejected_Matched"])
    assert bool(unseal.loc["EXCEEDS BOTH", "Reason_Share_Anomaly_Flag"]) is True
    # ZERO REJ SENTINEL (-99) excluded from VZD -> voter_base_cov = 60k / 100k = 0.60 < 0.80.
    assert unseal["Reason_Share_Coverage_Share"].iloc[0] == pytest.approx(0.60)
    assert bool(unseal["Meets_Reason_Share_Coverage_Threshold"].iloc[0]) is False

    # Other (-88, -88, -88, -66) also excluded from verified zero ->
    # dual voter_base_cov = min(70k/100k, 46k/66k) = 46/66 (< 0.80).
    other = mr[mr["Reason"] == "Other"]
    assert other["Reason_Share_Coverage_Share"].iloc[0] == pytest.approx(46_000 / 66_000)
    assert bool(other["Meets_Reason_Share_Coverage_Threshold"].iloc[0]) is False


def test_r8_mail_reasons_zero_mail_ok_excludes_minus99_mail_rej_tot_from_vzd() -> None:
    """R8 Finding 2: mail_ret=0, turnout_mail=0, mail_rej_tot=-99 & blank Other must not be VZD."""
    raw = pd.DataFrame(
        [
            _base_row(
                FIPSCode="0500100000",
                county_fips="05001",
                Jurisdiction_Name="REPORTED COUNTY",
                State_Full="ARKANSAS",
                State_Abbr="AR",
                Year=2024,
                regist_tot=75_000,
                turnout_tot=40_000,
                turnout_mail=500,
                mail_ret=500,
                mail_rej_tot=50,
                mail_rej_oth1=5,
                mail_rej_oth2=0,
                mail_rej_oth3=0,
                mail_rej_oth4=-66,
            ),
            # Woodruff AR pattern: mail_ret=0, turnout_mail=0, mail_rej_tot=-99, blank oth1..3
            _base_row(
                FIPSCode="0514700000",
                county_fips="05147",
                Jurisdiction_Name="WOODRUFF COUNTY",
                State_Full="ARKANSAS",
                State_Abbr="AR",
                Year=2024,
                regist_tot=25_000,
                turnout_tot=10_000,
                turnout_mail=0,
                mail_ret=0,
                mail_rej_tot=-99,
                mail_rej_oth1=None,
                mail_rej_oth2=None,
                mail_rej_oth3=None,
                mail_rej_oth4=-66,
            ),
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)
    cleaned, _, _, sent = clean_sentinels_and_summarize(raw)
    mr = build_mail_reasons_table(cleaned, sentinels=sent, years=(2024,))
    other = mr[mr["Reason"] == "Other"]
    # Woodruff (25% regist, 20% turnout) has mail_rej_tot=-99 -> excluded from VZD -> cov = 0.75.
    assert other["Reason_Share_Coverage_Share"].iloc[0] == pytest.approx(0.75)
    assert bool(other["Meets_Reason_Share_Coverage_Threshold"].iloc[0]) is False
