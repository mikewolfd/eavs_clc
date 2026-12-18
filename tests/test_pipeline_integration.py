"""Multi-year end-to-end test: raw .xlsx -> clean -> aggregate -> tableau -> usda_ers."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import httpx
import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.aggregate import aggregate_state_rates, load_cvap
from eavs.clean_timeseries import clean_timeseries, load_column_mapping
from eavs.cvap import STATE_CVAP_STATES, build_state_cvap
from eavs.export_tableau import build_tableau_tables, export_tableau
from eavs.geo_bridge import build_geo_bridge
from eavs.io import write_parquet_atomic
from eavs.modules import build_all_modules
from eavs.policy_survey import POLICY_EXTRACT_COLUMNS, clean_policy_survey
import run_pipeline as run_pipeline_mod
from usda_ers.clean import merge_ERS_to_EAVS


def _write_mini_xlsx(path: Path) -> Path:
    cols = [c["raw_name"] for c in load_column_mapping("timeseries", "2.0")] + [
        "mail_rej_oth1_str",
        "reg_com",
    ]
    base: dict[str, object] = {c: 0 for c in cols} | {"mail_rej_oth1_str": None, "reg_com": None}
    rows = [
        # 2024 AL: 9-digit numeric Excel FIPS (leading zero stripped), normal reporting + AVR.
        base
        | {
            "FIPSCode": 100100000,
            "Jurisdiction_Name": "AUTAUGA",
            "State_Full": "ALABAMA",
            "State_Abbr": "AL",
            "Year": 2024,
            "turnout_tot": 28_000,
            "regist_tot": 40_000,
            "regist_actv": 38_000,
            "reg_tot": 25_000,
            "reg_valid": 14_930,
            "reg_updt": 10_000,
            "reg_rej": 70,
            "regtot_automatic": 5_000,
            "mail_ret": 2_000,
            "mail_rej_tot": 20,
            "prov_tot": 100,
            "prov_countfull": 85,
            "prov_rej": 15,
            "remov_tot": 3_000,
            "remov_moved": 1_500,
            "remov_oth1": 200,
        },
        # 2022 AL: reg_updt & remov_duplicate are -66 (Item Not Covered); tests multi-year pooling.
        base
        | {
            "FIPSCode": 100100000,
            "Jurisdiction_Name": "AUTAUGA",
            "State_Full": "ALABAMA",
            "State_Abbr": "AL",
            "Year": 2022,
            "turnout_tot": 20_000,
            "regist_tot": 39_000,
            "regist_actv": 37_000,
            "reg_tot": 10_000,
            "reg_valid": 4_900,
            "reg_updt": -66,
            "reg_rej": 100,
            "mail_ret": 1_000,
            "mail_rej_tot": 10,
            "prov_tot": 50,
            "prov_countfull": 40,
            "prov_rej": 10,
            "remov_tot": 2_000,
            "remov_duplicate": -66,
        },
        # 2024 IL: Danville City PLACE FIPS -> Vermilion 17183 (NOT Wabash 17185); Chicago -> 17031.
        base
        | {
            "FIPSCode": "1718563000",
            "Jurisdiction_Name": "DANVILLE CITY",
            "State_Full": "ILLINOIS",
            "State_Abbr": "IL",
            "Year": 2024,
            "turnout_tot": 10_000,
            "regist_tot": 15_000,
            "regist_actv": 14_000,
            "reg_tot": 2_000,
            "reg_valid": 1_000,
            "reg_updt": 950,
            "reg_rej": 50,
        },
        base
        | {
            "FIPSCode": "1714000000",
            "Jurisdiction_Name": "CHICAGO CITY",
            "State_Full": "ILLINOIS",
            "State_Abbr": "IL",
            "Year": 2024,
            "turnout_tot": 800_000,
            "regist_tot": 1_200_000,
            "regist_actv": 1_100_000,
            "reg_tot": 200_000,
            "reg_valid": 100_000,
            "reg_updt": 98_000,
            "reg_rej": 2_000,
        },
        # 2024 CT: legacy 10-digit town FIPS maps to 2022+ Planning Region 09120 for ERS join.
        base
        | {
            "FIPSCode": "0900108070",
            "Jurisdiction_Name": "BRIDGEPORT TOWN",
            "State_Full": "CONNECTICUT",
            "State_Abbr": "CT",
            "Year": 2024,
            "turnout_tot": 35_000,
            "regist_tot": 60_000,
            "regist_actv": 55_000,
            "reg_tot": 10_000,
            "reg_valid": 5_000,
            "reg_updt": 5_000,
            "reg_rej": -99,
            "prov_oth": -77,
        },
        # 2024 WI: 5-digit MCD -> county_fips NA (must NOT join ERS).
        base
        | {
            "FIPSCode": "00100",
            "Jurisdiction_Name": "ABBOTSFORD",
            "State_Full": "WISCONSIN",
            "State_Abbr": "WI",
            "Year": 2024,
            "turnout_tot": 800,
            "regist_tot": 1_000,
            "regist_actv": 950,
            "reg_tot": 200,
            "reg_rej": -99,
            "mail_rej_oth1_str": "DNA (DATA NOT AVAILABLE)",
            "reg_com": "-88. -88",
        },
        # 2024 UT: Sevier reports reg_rej=39, Salt Lake is -99 -> suppressed in state_rates
        # AND pairwise-matched (39/6500, Meets_Coverage_Threshold=False) in Tableau!
        base
        | {
            "FIPSCode": "4904100000",
            "Jurisdiction_Name": "SEVIER",
            "State_Full": "UTAH",
            "State_Abbr": "UT",
            "Year": 2024,
            "turnout_tot": 10_000,
            "regist_tot": 14_000,
            "regist_actv": 13_000,
            "reg_tot": 6_500,
            "reg_valid": 6_000,
            "reg_updt": -99,
            "reg_rej": 39,
            "remov_tot": 500,
        },
        base
        | {
            "FIPSCode": "4903500000",
            "Jurisdiction_Name": "SALT LAKE",
            "State_Full": "UTAH",
            "State_Abbr": "UT",
            "Year": 2024,
            "turnout_tot": 500_000,
            "regist_tot": 700_000,
            "regist_actv": 650_000,
            "reg_tot": 310_000,
            "reg_valid": 100_000,
            "reg_updt": -99,
            "reg_rej": -99,
            "remov_tot": -99,
        },
        # 2024 AR: mixed -88 reconciled to 0 via exact Section A3 identity.
        base
        | {
            "FIPSCode": "0500100000",
            "Jurisdiction_Name": "ARKANSAS COUNTY",
            "State_Full": "ARKANSAS",
            "State_Abbr": "AR",
            "Year": 2024,
            "reg_tot": 1_000,
            "reg_valid": 490,
            "reg_updt": 500,
            "reg_rej": 10,
        },
        base
        | {
            "FIPSCode": "0500300000",
            "Jurisdiction_Name": "ASHLEY COUNTY",
            "State_Full": "ARKANSAS",
            "State_Abbr": "AR",
            "Year": 2024,
            "reg_tot": 4_000,
            "reg_valid": 2_000,
            "reg_updt": 2_000,
            "reg_rej": -88,
        },
        # 2022 CA: San Bernardino incomplete prov_denom guard + non-sentinel negative anomaly.
        base
        | {
            "FIPSCode": "0600100000",
            "Jurisdiction_Name": "ALAMEDA",
            "State_Full": "CALIFORNIA",
            "State_Abbr": "CA",
            "Year": 2022,
            "prov_tot": 9_000,
            "prov_countfull": 8_000,
            "prov_countpart": 100,
            "prov_rej": 900,
            "prov_oth": 0,
            "mail_rej_tot": -63584,
        },
        base
        | {
            "FIPSCode": "0607100000",
            "Jurisdiction_Name": "SAN BERNARDINO",
            "State_Full": "CALIFORNIA",
            "State_Abbr": "CA",
            "Year": 2022,
            "prov_tot": 1_000,
            "prov_countfull": -99,
            "prov_countpart": -99,
            "prov_rej": 100,
            "prov_oth": -99,
        },
        # 2024 ND (no voter registration -> CVAP turnout) + DC (_title_fix) + AS typo + null FIPS.
        base
        | {
            "FIPSCode": "3801700000",
            "Jurisdiction_Name": "CASS",
            "State_Full": "NORTH DAKOTA",
            "State_Abbr": "ND",
            "Year": 2024,
            "turnout_tot": 371_974,
            "regist_tot": -88,
            "regist_actv": -88,
            "reg_tot": -88,
            "reg_rej": -88,
        },
        base
        | {
            "FIPSCode": "1100100000",
            "Jurisdiction_Name": "DISTRICT OF COLUMBIA",
            "State_Full": "DISTRICT OF COLUMBIA",
            "State_Abbr": "DC",
            "Year": 2024,
            "turnout_tot": 325_000,
            "regist_tot": 450_000,
            "regist_actv": 420_000,
        },
        base
        | {
            "FIPSCode": None,
            "Jurisdiction_Name": "AMERICAN SAMOA",
            "State_Full": "AMERICAN SAOMOA",
            "State_Abbr": "AS",
            "Year": 2024,
            "turnout_tot": 10_000,
        },
    ]
    pd.DataFrame(rows)[cols].to_excel(path, index=False)
    return path


def test_full_pipeline_clean_aggregate_tableau_and_ers(tmp_path: Path) -> None:
    ts_path = tmp_path / "timeseries.parquet"
    cleaned = clean_timeseries(raw_path=_write_mini_xlsx(tmp_path / "raw.xlsx"), out_path=ts_path)
    assert len(cleaned) == 15
    assert (cleaned["FIPSCode"] == "0<NA>").fillna(False).sum() == 0
    assert (cleaned["reg_rej"] < 0).fillna(False).sum() == 0
    assert cleaned.query("State_Abbr=='AS'")["State_Full"].iloc[0] == "AMERICAN SAMOA"

    # Sidecar logs written and accurate.
    miss = pd.read_parquet(tmp_path / "timeseries_missingness.parquet")
    sentinels = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")
    anomalies = pd.read_parquet(tmp_path / "timeseries_negative_anomalies.parquet")
    assert {"reg_updt", "remov_duplicate", "regtot_automatic"}.issubset(set(miss["variable"]))
    assert len(anomalies) == 1 and anomalies["raw_value"].iloc[0] == -63584.0
    assert (
        int(sentinels.query("State_Abbr=='AR' and variable=='reg_rej'")["sentinel_code"].iloc[0])
        == -88
    )

    cvap = pd.DataFrame(
        {
            "state_join": [
                "Alabama",
                "Illinois",
                "Connecticut",
                "Wisconsin",
                "Utah",
                "Arkansas",
                "California",
                "North Dakota",
                "District of Columbia",
            ],
            "cvap_est": [
                3_800_000,
                9_300_000,
                2_600_000,
                4_400_000,
                2_200_000,
                2_200_000,
                26_000_000,
                589_500,
                530_000,
            ],
        }
    )
    rates = aggregate_state_rates(
        ts=cleaned, cvap=cvap, sentinels=sentinels, years=[2022, 2024]
    ).set_index(["State_Abbr", "Year"])

    # UT 2024 suppressed (-99); AR 2024 reconciled (-88); CA 2022 San Bernardino guarded.
    assert pd.isna(rates.loc[("UT", 2024), "reg_rejection_rate"])
    assert rates.loc[("UT", 2024), "reg_rejection_rate_not_available_share"] > 0.90
    assert rates.loc[("AR", 2024), "reg_rejection_rate"] == pytest.approx(10 / 5_000)
    assert rates.loc[("CA", 2022), "provisional_rejection_rate"] == pytest.approx(900 / 9_000)
    # Time-consistent Issue #30 rate works in 2022 & 2024; excl_updates is 2024-only.
    assert rates.loc[("AL", 2022), "reg_rejection_rate_new_applicants"] == pytest.approx(
        100 / 5_000
    )
    assert pd.isna(rates.loc[("AL", 2022), "reg_rejection_rate_excl_updates"])
    assert rates.loc[("AL", 2024), "reg_rejection_rate_excl_updates"] == pytest.approx(70 / 15_000)
    # ND gets CVAP turnout; DC matches CVAP via _title_fix.
    assert rates.loc[("ND", 2024), "turnout_rate_cvap"] == pytest.approx(371_974 / 589_500)
    assert pd.isna(rates.loc[("ND", 2024), "active_registration_rate"])
    assert rates.loc[("DC", 2024), "turnout_rate_cvap"] == pytest.approx(325_000 / 530_000)
    assert rates.loc[("DC", 2024), "active_registration_rate"] == pytest.approx(420_000 / 530_000)
    assert pd.isna(rates.loc[("AS", 2024), "cvap_est"])
    assert pd.isna(rates.loc[("AS", 2024), "turnout_rate_cvap"])

    # Tableau export: Parquet-only by default (1 row group), pairwise-matched, provenance flags.
    tb_dir = tmp_path / "tableau"
    out = export_tableau(timeseries_path=ts_path, out_dir=tb_dir, years=[2022, 2024])
    assert set(out.keys()) == {
        "totals_parquet",
        "breakdowns_parquet",
        "rates_parquet",
        "channel_rates_parquet",
        "mail_reasons_parquet",
    }
    assert list(tb_dir.glob("*.csv")) == []
    for pq_path in out.values():
        assert pq.ParquetFile(pq_path).metadata.num_row_groups == 1

    tb_rates = pd.read_parquet(out["rates_parquet"])
    tb_totals = pd.read_parquet(out["totals_parquet"])
    tb_break = pd.read_parquet(out["breakdowns_parquet"])
    assert (tb_rates["Numerator"].isna() == tb_rates["Denominator"].isna()).all()
    assert not (tb_rates["Denominator"] == 0).fillna(False).any()

    # AR 2024 Ashley County (-88 reconciled): Is_Zero_Reconciled=True, totals.Value stays <NA>.
    ashley_rate = tb_rates.query(
        "State_Abbr=='AR' and Jurisdiction_Name=='ASHLEY COUNTY' and Metric=='Applicants'"
    ).iloc[0]
    ashley_tot = tb_totals.query(
        "State_Abbr=='AR' and Jurisdiction_Name=='ASHLEY COUNTY' "
        "and Metric=='Registrations Rejected'"
    ).iloc[0]
    assert bool(ashley_rate["Is_Zero_Reconciled"])
    assert pd.isna(ashley_tot["Value"])

    # Exact parity between state_rates and tableau_rates on coverage and rates.
    for tb_metric, sr_col in (
        ("Applicants", "reg_rejection_rate"),
        ("Applicants (New + Rejected)", "reg_rejection_rate_new_applicants"),
        ("Applicants (Excl Updates)", "reg_rejection_rate_excl_updates"),
        ("Mail Rejected", "mail_rejection_rate"),
        ("Provisional Rejected", "provisional_rejection_rate"),
        ("Purged (EAC)", "purge_rate"),
    ):
        for (st, yr), grp in tb_rates[tb_rates["Metric"] == tb_metric].groupby(
            ["State_Abbr", "Year"]
        ):
            sr_cov = rates.loc[(st, yr), f"{sr_col}_coverage_share"]
            tb_cov = grp["State_Coverage_Share"].iloc[0]
            if pd.isna(sr_cov):
                assert pd.isna(tb_cov)
            else:
                assert float(tb_cov) == pytest.approx(float(sr_cov), abs=1e-12)
            if bool(grp["Meets_Coverage_Threshold"].iloc[0]) and grp["Denominator"].notna().any():
                tb_r = float(grp["Numerator"].sum() / grp["Denominator"].sum())
                assert tb_r == pytest.approx(float(rates.loc[(st, yr), sr_col]), abs=1e-12)
            else:
                assert pd.isna(rates.loc[(st, yr), sr_col])

    # Wilson CIs present on valid binomial rows and strictly null on Purged (EAC).
    eac_rows = tb_rates[tb_rates["Metric"] == "Purged (EAC)"]
    assert eac_rows["Rate_CI_Low"].isna().all() and eac_rows["Rate_CI_High"].isna().all()
    valid_binom = tb_rates[
        (tb_rates["Metric"] != "Purged (EAC)")
        & tb_rates["Denominator"].notna()
        & (tb_rates["Numerator"] <= tb_rates["Denominator"])
    ]
    assert valid_binom["Rate_CI_Low"].notna().all()
    obs_rate = valid_binom["Numerator"] / valid_binom["Denominator"]
    assert (valid_binom["Rate_CI_Low"] <= obs_rate).all()
    assert (obs_rate <= valid_binom["Rate_CI_High"]).all()

    ut_app = tb_rates.query("State_Abbr=='UT' and Year==2024 and Metric=='Applicants'")
    assert ut_app["Numerator"].sum() / ut_app["Denominator"].sum() == pytest.approx(39 / 6_500)
    assert not ut_app["Meets_Coverage_Threshold"].any()

    ut_eac = tb_rates.query("State_Abbr=='UT' and Year==2024 and Metric=='Purged (EAC)'")
    ut_clc = tb_rates.query("State_Abbr=='UT' and Year==2024 and Metric=='Purged (CLC)'")
    assert (ut_eac["Numerator"].sum() / ut_eac["Denominator"].sum()) > (
        ut_clc["Numerator"].sum() / ut_clc["Denominator"].sum()
    )

    al_excl_all = tb_rates.query("State_Abbr=='AL' and Metric=='Applicants (Excl Updates)'")
    assert al_excl_all["Numerator"].sum() / al_excl_all["Denominator"].sum() == pytest.approx(
        70 / 15_000
    )

    al_avr = tb_break.query(
        "State_Abbr=='AL' and Year==2024 and Metric=='Applicants' "
        "and Category=='Automatic Registration'"
    )["Value"].iloc[0]
    assert al_avr == pytest.approx(5_000)

    # ERS join: AL 9-digit FIPS, IL Danville->Vermilion & Chicago->Cook, CT->PR 09120, WI->NA.
    ers = pd.DataFrame(
        {
            "ers_fips_code": [1001.0, 17183.0, 17185.0, 17031.0, 9120.0],
            "jurisdiction_name": ["AUTAUGA", "VERMILION", "WABASH", "COOK", "BRIDGEPORT PR"],
            "state_abbr": ["AL", "IL", "IL", "IL", "CT"],
            "rural_urban_continuum_code_2023": [2, 4, 7, 1, 1],
        }
    )
    enr = merge_ERS_to_EAVS(ers, cleaned).query("Year == 2024").set_index("Jurisdiction_Name")
    assert enr.loc["AUTAUGA", "rural_urban_continuum_code_2023"] == 2
    assert enr.loc["DANVILLE CITY", "rural_urban_continuum_code_2023"] == 4
    assert enr.loc["CHICAGO CITY", "rural_urban_continuum_code_2023"] == 1
    assert enr.loc["BRIDGEPORT TOWN", "rural_urban_continuum_code_2023"] == 1
    assert pd.isna(enr.loc["ABBOTSFORD", "rural_urban_continuum_code_2023"])


def test_year_matched_state_cvap_pipeline_integration(tmp_path: Path) -> None:
    """End-to-end: build_state_cvap (mocked) -> load_cvap -> aggregate_state_rates."""
    ts_path = tmp_path / "timeseries.parquet"
    cleaned = clean_timeseries(raw_path=_write_mini_xlsx(tmp_path / "raw.xlsx"), out_path=ts_path)
    sentinels = pd.read_parquet(tmp_path / "timeseries_sentinels.parquet")

    def _dat_bytes(vintage: int, overrides: dict[str, tuple[int, int]]) -> bytes:
        lines = ["GEO_ID|B29001_E001|B29001_M001"]
        for idx, (fips, abbr, _, _) in enumerate(STATE_CVAP_STATES, start=1):
            est, moe = overrides.get(abbr, (1_000_000 + idx * 10_000 + vintage, 5_000 + idx))
            lines.append(f"0400000US{fips}|{est}|{moe}")
        return ("\n".join(lines) + "\n").encode("utf-8")

    dat_2021 = _dat_bytes(2021, {"AL": (3_750_000, 12_500), "CA": (26_028_290, 39_993)})
    dat_2023 = _dat_bytes(
        2023,
        {
            "AL": (3_820_000, 13_100),
            "ND": (589_860, 3_270),
            "DC": (508_689, 3_565),
        },
    )
    manifest = {
        "dataset": "state_cvap_1yr",
        "vintages": {
            "2021": {
                "election_year": 2022,
                "cvap_vintage": 2021,
                "format": "table_based_sf",
                "url": "https://example.test/acsdt1y2021-b29001.dat",
                "sha256sum": sha256(dat_2021).hexdigest(),
                "expected_states": 52,
            },
            "2023": {
                "election_year": 2024,
                "cvap_vintage": 2023,
                "format": "table_based_sf",
                "url": "https://example.test/acsdt1y2023-b29001.dat",
                "sha256sum": sha256(dat_2023).hexdigest(),
                "expected_states": 52,
            },
        },
    }
    manifest_path = tmp_path / "cvap_manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    payloads = {
        "/acsdt1y2021-b29001.dat": dat_2021,
        "/acsdt1y2023-b29001.dat": dat_2023,
    }
    cvap_pq = tmp_path / "external" / "state_cvap_1yr.parquet"
    build_state_cvap(
        election_years=(2022, 2024),
        raw_dir=tmp_path / "raw_cvap",
        out_path=cvap_pq,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, content=payloads[req.url.path])
        ),
    )

    cvap_df = load_cvap(cvap_pq)
    rates = aggregate_state_rates(
        ts=cleaned, cvap=cvap_df, sentinels=sentinels, years=[2022, 2024]
    ).set_index(["State_Abbr", "Year"])

    # AL 2022 uses 2021 ACS CVAP; AL 2024 uses 2023 ACS CVAP.
    assert rates.loc[("AL", 2022), "cvap_vintage"] == 2021
    assert rates.loc[("AL", 2022), "cvap_est"] == pytest.approx(3_750_000)
    assert rates.loc[("AL", 2022), "cvap_moe"] == pytest.approx(12_500)
    assert rates.loc[("AL", 2022), "active_registration_rate"] == pytest.approx(37_000 / 3_750_000)
    assert rates.loc[("AL", 2024), "cvap_vintage"] == 2023
    assert rates.loc[("AL", 2024), "cvap_est"] == pytest.approx(3_820_000)
    assert rates.loc[("AL", 2024), "cvap_moe"] == pytest.approx(13_100)
    assert rates.loc[("AL", 2024), "active_registration_rate"] == pytest.approx(38_000 / 3_820_000)
    assert rates.loc[("AL", 2024), "race_schema_vintage"] == "spd15_1997"

    # ND 2024: dual-turnout contract (CVAP turnout populated, registered & active reg NA).
    assert rates.loc[("ND", 2024), "turnout_rate_cvap"] == pytest.approx(371_974 / 589_860)
    assert rates.loc[("ND", 2024), "cvap_moe"] == pytest.approx(3_270)
    assert pd.isna(rates.loc[("ND", 2024), "active_registration_rate"])
    assert pd.isna(rates.loc[("ND", 2024), "turnout_rate"])

    # DC 2024 matched; AS 2024 territory cleanly NA.
    assert rates.loc[("DC", 2024), "turnout_rate_cvap"] == pytest.approx(325_000 / 508_689)
    assert rates.loc[("DC", 2024), "active_registration_rate"] == pytest.approx(420_000 / 508_689)
    assert pd.isna(rates.loc[("AS", 2024), "cvap_est"])
    assert pd.isna(rates.loc[("AS", 2024), "cvap_vintage"])
    assert pd.isna(rates.loc[("AS", 2024), "turnout_rate_cvap"])


def test_end_to_end_core_pipeline_geo_bridge_sentinels_modules_and_manifest(
    tmp_path: Path,
) -> None:
    """Offline core pipeline: clean -> geo_bridge -> policy -> aggregate -> tableau -> modules."""
    data_dir = tmp_path / "data"
    raw_xlsx = data_dir / "raw" / "timeseries" / "2.0" / "EAVS_mini.xlsx"
    raw_xlsx.parent.mkdir(parents=True, exist_ok=True)

    cols = [c["raw_name"] for c in load_column_mapping("timeseries", "2.0")]
    base: dict[str, object] = {c: 0 for c in cols}
    base["pworker_recruit"] = None

    rows = [
        # 2022 VA: "KING & QUEEN COUNTY" (renamed to "KING AND QUEEN COUNTY" in 2024).
        base
        | {
            "FIPSCode": "5109700000",
            "Jurisdiction_Name": "KING & QUEEN COUNTY",
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "Year": 2022,
            "turnout_tot": 4_000,
            "regist_tot": 5_000,
            "regist_actv": 4_800,
            "reg_tot": 500,
            "reg_valid": 490,
            "reg_updt": -66,
            "reg_rej": 10,
            "regtot_drives": 0,
            "regrej_drives": -77,
            "mail_ret": 400,
            "mail_rej_tot": 0,
            "prov_tot": 20,
            "prov_countfull": 18,
            "prov_rej": 2,
            "remov_tot": 100,
            "confnotc_tot": 500,
            "confnotc_udeliv": 50,
            "confnotc_unret": 200,
            "confnotc_nochange": 250,
            "confnotc_update": -66,
        },
        # 2024 VA: renamed "KING AND QUEEN COUNTY" + regtot_drives=0, regrej_drives=-99 (DNA!).
        base
        | {
            "FIPSCode": "5109700000",
            "Jurisdiction_Name": "KING AND QUEEN COUNTY",
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "Year": 2024,
            "turnout_tot": 5_000,
            "regist_tot": 5_200,
            "regist_actv": 5_000,
            "reg_tot": 600,
            "reg_valid": 400,
            "reg_updt": 190,
            "reg_rej": 10,
            "regtot_drives": 0,
            "regrej_drives": -99,
            "mail_ret": 2_000,
            "mail_rej_tot": 20,
            "mail_rej_late": 12,
            "prov_tot": 25,
            "prov_countfull": 20,
            "prov_rej": 5,
            "remov_tot": 120,
            "confnotc_tot": 1_000,
            "confnotc_udeliv": 100,
            "confnotc_unret": 400,
            "confnotc_nochange": 300,
            "confnotc_update": 200,
            "confrsn_undeliv": 350,
            "confrsn_moved": 450,
            "confrsn_novote": 200,
        },
        # 2024 VA: Henrico with verified-zero drives (regtot_drives=0, regrej_drives=-77).
        base
        | {
            "FIPSCode": "5108700000",
            "Jurisdiction_Name": "HENRICO COUNTY",
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "Year": 2024,
            "turnout_tot": 100_000,
            "regist_tot": 120_000,
            "regist_actv": 115_000,
            "reg_tot": 20_000,
            "reg_valid": 10_000,
            "reg_updt": 9_900,
            "reg_rej": 100,
            "regtot_drives": 0,
            "regrej_drives": -77,
            "mail_ret": 25_000,
            "mail_rej_tot": 100,
            "mail_rej_late": 40,
            "prov_tot": 500,
            "prov_countfull": 450,
            "prov_rej": 50,
            "remov_tot": 4_000,
            "confnotc_tot": 5_000,
            "confnotc_udeliv": 500,
            "confnotc_unret": 2_000,
            "confnotc_nochange": 1_500,
            "confnotc_update": 1_000,
            "confrsn_undeliv": 1_500,
            "confrsn_moved": 2_500,
            "confrsn_novote": 1_000,
        },
        # 2024 CO: full-cycle ERIC member + active domain modules.
        base
        | {
            "FIPSCode": "0803100000",
            "Jurisdiction_Name": "DENVER COUNTY",
            "State_Full": "COLORADO",
            "State_Abbr": "CO",
            "Year": 2024,
            "turnout_tot": 350_000,
            "regist_tot": 450_000,
            "regist_actv": 420_000,
            "reg_tot": 80_000,
            "reg_valid": 40_000,
            "reg_updt": 39_500,
            "reg_rej": 500,
            "regtot_drives": 1_000,
            "regrej_drives": 10,
            "mail_ret": 330_000,
            "mail_rej_tot": 1_000,
            "mail_rej_late": 300,
            "prov_tot": 1_000,
            "prov_countfull": 900,
            "prov_rej": 100,
            "remov_tot": 15_000,
            "trans_tot": 5_000,
            "retrn_tot": 4_000,
            "count_tot": 3_900,
            "rej_tot": 100,
            "mail_cure_tot": 800,
            "mail_cure_count": 600,
            "mail_cure_rej": 200,
            "dropbox_tot": 40,
            "mail_ret_dropbox_tot": 200_000,
            "confnotc_tot": 10_000,
            "confnotc_udeliv": 1_000,
            "confnotc_unret": 3_000,
            "confnotc_nochange": 4_000,
            "confnotc_update": 2_000,
            "confrsn_undeliv": 2_000,
            "confrsn_moved": 6_000,
            "confrsn_novote": 2_000,
            "sdr_tot": 12_000,
            "sdr_ed": 7_000,
            "sdr_noed": 5_000,
            "pworker_tot": 2_000,
            "pworker_new": 500,
            "pworker_recruit": "Somewhat difficult",
            "drenovvpat_use": 0,
            "epb_use": 1,
        },
    ]
    pd.DataFrame(rows)[cols].to_excel(raw_xlsx, index=False)

    # 1. Clean timeseries + real sidecar ledgers.
    ts_path = data_dir / "cleaned" / "timeseries.parquet"
    cleaned = clean_timeseries(raw_path=raw_xlsx, out_path=ts_path)
    sentinels = pd.read_parquet(data_dir / "cleaned" / "timeseries_sentinels.parquet")
    kq_sent = sentinels.query(
        "State_Abbr=='VA' and Year==2024 and Jurisdiction_Name=='KING AND QUEEN COUNTY' "
        "and variable=='regrej_drives'"
    )
    assert len(kq_sent) == 1 and int(kq_sent["sentinel_code"].iloc[0]) == -99

    # 2. Build bitemporal geo bridge alongside timeseries.parquet.
    bridge_path = data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    bridge = build_geo_bridge(cleaned, out_path=bridge_path)
    va_kq_ids = bridge.query("FIPSCode=='5109700000'")["canonical_geo_id"].unique().tolist()
    assert va_kq_ids == ["51097"]

    # 3. Clean Policy Survey + audited ERIC timeline.
    policy_raw_csv = data_dir / "raw" / "policy_survey" / "2.0" / "policy_mini.csv"
    policy_raw_csv.parent.mkdir(parents=True, exist_ok=True)
    ps_base = {col: 1 for col in POLICY_EXTRACT_COLUMNS}
    for s_col in (
        "autoreg_oth_str",
        "cure_deadline",
        "maildeadline_postmark",
        "maildeadline_receipt",
        "maildeadline_com",
    ):
        ps_base[s_col] = ""
    pd.DataFrame(
        [
            {"Year": 2022, "STATE": "VA", "STATE_FULL": "VIRGINIA", **ps_base},
            {"Year": 2024, "STATE": "VA", "STATE_FULL": "VIRGINIA", **ps_base},
            {"Year": 2024, "STATE": "CO", "STATE_FULL": "COLORADO", **ps_base},
        ]
    ).to_csv(policy_raw_csv, index=False)
    policy_path = data_dir / "cleaned" / "policy_survey.parquet"
    clean_policy_survey(raw_path=policy_raw_csv, out_path=policy_path)

    # 4. Aggregate state rates and persist under data/processed/.
    state_rates = aggregate_state_rates(
        ts=cleaned, cvap=None, sentinels=sentinels, years=[2022, 2024]
    )
    state_rates_path = data_dir / "processed" / "state_rates.parquet"
    write_parquet_atomic(state_rates, state_rates_path, single_row_group=True)

    # 5. Export Tableau: auto-attaches sibling eavs_geo_bridge + timeseries_sentinels Parquets.
    tb_dir = data_dir / "processed" / "tableau"
    tb_written = export_tableau(timeseries_path=ts_path, out_dir=tb_dir, years=[2022, 2024])

    # 5a. Prove geo_bridge canonical_geo_id attachment preserves Year - 2 VBM across rename!
    mail_reasons = pd.read_parquet(tb_written["mail_reasons_parquet"])
    kq_2024_mail = mail_reasons.query(
        "State_Abbr=='VA' and Year==2024 and Jurisdiction_Name=='KING AND QUEEN COUNTY' "
        "and Reason=='Late / Missed Deadline'"
    ).iloc[0]
    assert kq_2024_mail["Prior_Cycle_VBM_Share"] == pytest.approx(400 / 4_000)
    assert kq_2024_mail["VBM_Share"] == pytest.approx(2_000 / 5_020)
    assert kq_2024_mail["VBM_Expansion_Delta"] == pytest.approx((2_000 / 5_020) - 0.10)

    # Contrast without geo_bridge: rename breaks Prior_Cycle_VBM_Share linkage!
    no_bridge_mail = build_tableau_tables(
        cleaned, sentinels=sentinels, geo_bridge=None, years=[2022, 2024]
    )["mail_reasons"]
    kq_no_bridge = no_bridge_mail.query(
        "State_Abbr=='VA' and Year==2024 and Jurisdiction_Name=='KING AND QUEEN COUNTY' "
        "and Reason=='Late / Missed Deadline'"
    ).iloc[0]
    assert pd.isna(kq_no_bridge["Prior_Cycle_VBM_Share"])

    # 5b. Prove end-to-end regtot_drives=0, regrej_drives=-99 exclusion via real sentinel ledger!
    ch_rates = pd.read_parquet(tb_written["channel_rates_parquet"])
    kq_drives = ch_rates.query(
        "State_Abbr=='VA' and Year==2024 and Jurisdiction_Name=='KING AND QUEEN COUNTY' "
        "and Channel_Stem=='drives'"
    ).iloc[0]
    henrico_drives = ch_rates.query(
        "State_Abbr=='VA' and Year==2024 and Jurisdiction_Name=='HENRICO COUNTY' "
        "and Channel_Stem=='drives'"
    ).iloc[0]
    assert not bool(kq_drives["Verified_Zero_Denom"])
    assert bool(henrico_drives["Verified_Zero_Denom"])

    # 6. Build all 10 domain modules + scorecards + complete build_manifest.json.
    mod_dir = data_dir / "processed" / "modules"
    manifest_path = data_dir / "processed" / "build_manifest.json"
    mod_written = build_all_modules(
        timeseries_path=ts_path,
        out_dir=mod_dir,
        policy_survey_path=policy_path,
        manifest_path=manifest_path,
        data_dir=data_dir,
        repo_root=tmp_path,
        years=(2022, 2024),
    )
    assert len(mod_written) == 11  # 10 module/scorecard Parquets + build_manifest

    # 6a. Verify confirmation_notice_reasons_state long table + Policy Survey ERIC join.
    reasons_df = pd.read_parquet(mod_written["confirmation_notice_reasons_state"])
    assert len(reasons_df) == 24  # 12 reasons x 2 states (CO, VA) in 2024
    va_moved = reasons_df.query(
        "State_Abbr=='VA' and Year==2024 and reason_key=='confrsn_moved'"
    ).iloc[0]
    assert va_moved["count"] == pytest.approx(2_950)
    assert va_moved["share_of_notices"] == pytest.approx(2_950 / 6_000)
    assert bool(va_moved["meets_coverage_threshold"])

    notices_df = pd.read_parquet(mod_written["confirmation_notices_state"]).set_index(
        ["State_Abbr", "Year"]
    )
    assert bool(notices_df.loc[("VA", 2022), "eric_member_election_day"]) is True
    assert notices_df.loc[("VA", 2022), "eric_member_intercycle"] == "full_cycle_member"
    assert bool(notices_df.loc[("VA", 2024), "eric_member_election_day"]) is False
    assert notices_df.loc[("VA", 2024), "eric_member_intercycle"] == "exited_mid_cycle"
    assert bool(notices_df.loc[("CO", 2024), "eric_member_election_day"]) is True
    assert notices_df.loc[("CO", 2024), "eric_member_intercycle"] == "full_cycle_member"

    # 6b. Verify complete build_manifest.json covers raw inputs, cleaned, tableau, and modules.
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["schema_version"] == "1.0"
    assert manifest["upstream_errata"]["entry_count"] == 15
    input_names = {entry["name"] for entry in manifest["inputs"]}
    output_by_name = {entry["name"]: entry for entry in manifest["outputs"]}
    assert "raw/timeseries/2.0/EAVS_mini.xlsx" in input_names
    assert "raw/policy_survey/2.0/policy_mini.csv" in input_names
    for expected_out in (
        "cleaned/timeseries.parquet",
        "cleaned/timeseries_sentinels.parquet",
        "cleaned/eavs_geo_bridge.parquet",
        "cleaned/policy_survey.parquet",
        "processed/state_rates.parquet",
        "processed/tableau/tableau_channel_rates.parquet",
        "processed/tableau/tableau_mail_reasons.parquet",
        "processed/modules/confirmation_notices_state.parquet",
        "processed/modules/confirmation_notice_reasons_state.parquet",
    ):
        assert expected_out in output_by_name
        assert len(output_by_name[expected_out]["sha256"]) == 64
        assert output_by_name[expected_out]["row_count"] is not None


def test_cli_help_zero_warnings_and_run_pipeline_wiring(tmp_path: Path) -> None:
    """Verify `-W error --help` CLIs emit zero warnings and `run_pipeline` wires all stages."""
    repo_root = Path(__file__).resolve().parents[1]
    for cmd in (
        [sys.executable, "-W", "error", "-m", "eavs.modules", "--help"],
        [sys.executable, "-W", "error", str(repo_root / "run_pipeline.py"), "--help"],
    ):
        proc = subprocess.run(cmd, cwd=repo_root, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Command {cmd} failed:\n{proc.stderr}"
        assert proc.stderr == "", f"Unexpected stderr for {cmd}:\n{proc.stderr}"
        assert "usage:" in proc.stdout.lower()

    # 1. Core default pipeline order.
    calls: list[str] = []
    ps_argvs: list[list[str]] = []

    def _rec(name: str):
        return lambda: calls.append(name)

    def _ps(argv: list[str] | tuple[str, ...]) -> None:
        calls.append("policy_survey")
        ps_argvs.append(list(argv))

    executed = run_pipeline_mod.run_pipeline(
        clean_timeseries_fn=_rec("clean_timeseries"),
        cvap_fn=_rec("cvap"),
        geo_bridge_fn=_rec("geo_bridge"),
        policy_survey_fn=_ps,
        aggregate_fn=_rec("aggregate"),
        export_tableau_fn=_rec("export_tableau"),
        modules_fn=_rec("modules"),
        state_cvap_path=tmp_path / "missing_cvap.parquet",
        legacy_cvap_path=tmp_path / "missing_legacy.csv",
    )
    expected_core = [
        "clean_timeseries",
        "cvap",
        "geo_bridge",
        "policy_survey",
        "aggregate",
        "export_tableau",
        "modules",
    ]
    assert executed == expected_core
    assert calls == expected_core
    assert ps_argvs == [[]]

    # 2. --skip-downloads with cached CVAP + cached raw Policy Survey.
    cached_cvap = tmp_path / "state_cvap_1yr.parquet"
    cached_cvap.write_bytes(b"cached")
    cached_ps_raw = tmp_path / "Policy_Survey_Time_Series_2008_2024.xlsx"
    cached_ps_raw.write_bytes(b"cached")
    calls.clear()
    ps_argvs.clear()
    executed_offline = run_pipeline_mod.run_pipeline(
        skip_downloads=True,
        clean_timeseries_fn=_rec("clean_timeseries"),
        cvap_fn=_rec("cvap"),
        geo_bridge_fn=_rec("geo_bridge"),
        policy_survey_fn=_ps,
        aggregate_fn=_rec("aggregate"),
        export_tableau_fn=_rec("export_tableau"),
        modules_fn=_rec("modules"),
        state_cvap_path=cached_cvap,
        policy_survey_raw_path=cached_ps_raw,
        policy_survey_out_path=tmp_path / "missing_ps.parquet",
    )
    assert "cvap" not in executed_offline
    assert "policy_survey" in executed_offline
    assert ps_argvs == [["--clean-only", "--raw-path", str(cached_ps_raw)]]

    # 3. --skip-downloads degrades gracefully when Policy Survey raw + parquet are absent.
    calls.clear()
    ps_argvs.clear()
    executed_graceful = run_pipeline_mod.run_pipeline(
        skip_downloads=True,
        clean_timeseries_fn=_rec("clean_timeseries"),
        cvap_fn=_rec("cvap"),
        geo_bridge_fn=_rec("geo_bridge"),
        policy_survey_fn=_ps,
        aggregate_fn=_rec("aggregate"),
        export_tableau_fn=_rec("export_tableau"),
        modules_fn=_rec("modules"),
        state_cvap_path=cached_cvap,
        policy_survey_raw_path=tmp_path / "absent_ps.xlsx",
        policy_survey_out_path=tmp_path / "absent_ps.parquet",
    )
    assert executed_graceful == [
        "clean_timeseries",
        "geo_bridge",
        "aggregate",
        "export_tableau",
        "modules",
    ]
    assert ps_argvs == []

    # 4. --with-connectors executes all 4 opt-in connectors and refreshes build_manifest.json.
    calls.clear()
    ps_argvs.clear()
    executed_all = run_pipeline_mod.run_pipeline(
        with_connectors=True,
        clean_timeseries_fn=_rec("clean_timeseries"),
        cvap_fn=_rec("cvap"),
        geo_bridge_fn=_rec("geo_bridge"),
        policy_survey_fn=_ps,
        aggregate_fn=_rec("aggregate"),
        export_tableau_fn=_rec("export_tableau"),
        modules_fn=_rec("modules"),
        ers_download_fn=_rec("usda_ers.download"),
        ers_clean_fn=_rec("usda_ers.clean"),
        medsl_download_fn=_rec("medsl.download"),
        medsl_clean_fn=_rec("medsl.clean"),
        vv_download_fn=_rec("verified_voting.download"),
        vv_clean_fn=_rec("verified_voting.clean"),
        vv_audit_fn=_rec("verified_voting.audit"),
        census_context_fn=_rec("census_context"),
        manifest_refresh_fn=_rec("build_manifest_refresh"),
        state_cvap_path=cached_cvap,
    )
    expected_all = [
        *expected_core,
        "usda_ers.download",
        "usda_ers.clean",
        "medsl.download",
        "medsl.clean",
        "verified_voting.download",
        "verified_voting.clean",
        "verified_voting.audit",
        "census_context",
        "build_manifest_refresh",
    ]
    assert executed_all == expected_all
    assert calls == expected_all

    # 5. --with-connectors --skip-downloads skips all network downloaders cleanly.
    calls.clear()
    executed_all_offline = run_pipeline_mod.run_pipeline(
        with_connectors=True,
        skip_downloads=True,
        clean_timeseries_fn=_rec("clean_timeseries"),
        cvap_fn=_rec("cvap"),
        geo_bridge_fn=_rec("geo_bridge"),
        policy_survey_fn=_ps,
        aggregate_fn=_rec("aggregate"),
        export_tableau_fn=_rec("export_tableau"),
        modules_fn=_rec("modules"),
        ers_download_fn=_rec("usda_ers.download"),
        ers_clean_fn=_rec("usda_ers.clean"),
        medsl_download_fn=_rec("medsl.download"),
        medsl_clean_fn=_rec("medsl.clean"),
        vv_download_fn=_rec("verified_voting.download"),
        vv_clean_fn=_rec("verified_voting.clean"),
        vv_audit_fn=_rec("verified_voting.audit"),
        census_context_fn=_rec("census_context"),
        manifest_refresh_fn=_rec("build_manifest_refresh"),
        state_cvap_path=cached_cvap,
        policy_survey_raw_path=cached_ps_raw,
    )
    assert executed_all_offline == [
        "clean_timeseries",
        "geo_bridge",
        "policy_survey",
        "aggregate",
        "export_tableau",
        "modules",
        "usda_ers.clean",
        "medsl.clean",
        "verified_voting.clean",
        "verified_voting.audit",
        "census_context",
        "build_manifest_refresh",
    ]
