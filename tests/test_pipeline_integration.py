"""Multi-year end-to-end test: raw .xlsx -> clean -> aggregate -> tableau -> usda_ers."""

from __future__ import annotations

from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys

import httpx
import pandas as pd
import pyarrow.parquet as pq
import pytest

import census_context.pipeline as census_context_pipeline
from eavs import (
    aggregate as eavs_aggregate,
)
from eavs import (
    clean_timeseries as eavs_clean_timeseries,
)
from eavs import (
    cvap as eavs_cvap,
)
from eavs import (
    download as eavs_download,
)
from eavs import (
    export_tableau as eavs_export_tableau,
)
from eavs import (
    geo_bridge as eavs_geo_bridge,
)
from eavs import (
    modules as eavs_modules,
)
from eavs import (
    pipeline as eavs_pipeline,
)
from eavs import (
    policy_survey as eavs_policy_survey,
)
from eavs import (
    provenance as eavs_provenance,
)
from eavs.aggregate import aggregate_state_rates, load_cvap
from eavs.clean_timeseries import clean_timeseries, load_column_mapping
from eavs.config import DataLayout
from eavs.cvap import STATE_CVAP_STATES, build_state_cvap
from eavs.export_tableau import build_tableau_tables, export_tableau
from eavs.geo_bridge import build_geo_bridge
from eavs.io import write_parquet_atomic
from eavs.modules import build_all_modules
from eavs.policy_survey import POLICY_EXTRACT_COLUMNS, clean_policy_survey
from medsl import clean as medsl_clean
from medsl import config as medsl_config
from medsl import download as medsl_download
import run_pipeline as run_pipeline_mod
from usda_ers import clean as usda_ers_clean
from usda_ers import config as usda_ers_config
from usda_ers import download as usda_ers_download
from usda_ers.clean import ERSCT_2025_SHEET, get_manifest_version, merge_ERS_to_EAVS
from verified_voting import audit as vv_audit
from verified_voting import clean as vv_clean
from verified_voting import config as vv_config
from verified_voting import download as vv_download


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
    assert sentinels["eavs_row_id"].tolist() == cleaned["eavs_row_id"].tolist()
    ar_sent = sentinels.query("State_Abbr=='AR'")["reg_rej"].dropna()
    assert len(ar_sent) >= 1 and int(ar_sent.iloc[0]) == -88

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
        "State_Abbr=='VA' and Year==2024 and Jurisdiction_Name=='KING AND QUEEN COUNTY'"
    )
    assert len(kq_sent) == 1 and int(kq_sent["regrej_drives"].iloc[0]) == -99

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

    # 6. Build all 10 domain modules + scorecards, then write scoped build_manifest.json.
    mod_dir = data_dir / "processed" / "modules"
    manifest_path = data_dir / "processed" / "build_manifest.json"
    mod_written = build_all_modules(
        timeseries_path=ts_path,
        out_dir=mod_dir,
        policy_survey_path=policy_path,
        years=(2022, 2024),
    )
    assert len(mod_written) == 10  # 10 module/scorecard Parquets (eavs.provenance owns manifest)
    assert not manifest_path.exists()
    manifest_inputs, manifest_outputs = eavs_provenance.collect_manifest_files(
        data_dir,
        exclude_paths=(manifest_path,),
        include_connectors=False,
    )
    eavs_provenance.write_build_manifest(
        inputs=manifest_inputs,
        outputs=manifest_outputs,
        out_path=manifest_path,
        repo_root=tmp_path,
        data_dir=data_dir,
        with_connectors=False,
    )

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
    assert manifest["package_version"] == "0.3.0"
    assert len(manifest["curated_assets"]) == 6
    assert manifest["git_sha"] == "unknown"
    assert manifest["git_dirty"] is None
    assert manifest["git_has_untracked"] is None
    expected_errata_count = len(eavs_provenance.load_upstream_errata())
    assert expected_errata_count >= 20
    assert manifest["upstream_errata"]["entry_count"] == expected_errata_count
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


RUNNABLE_CLI_TARGETS: tuple[str, ...] = (
    "eavs",
    "eavs.pipeline",
    "eavs.provenance",
    "eavs.download",
    "eavs.clean_timeseries",
    "eavs.cvap",
    "eavs.policy_survey",
    "eavs.geo_bridge",
    "eavs.aggregate",
    "eavs.export_tableau",
    "eavs.modules",
    "usda_ers.download",
    "usda_ers.clean",
    "medsl.download",
    "medsl.clean",
    "verified_voting.download",
    "verified_voting.clean",
    "verified_voting.audit",
    "census_context",
    "census_context.pipeline",
    "census_context.cvap_county",
    "census_context.sec203",
    "census_context.openfema",
    "companions.mart",
    "companions.odcs",
    "run_pipeline.py",
)


@pytest.mark.parametrize("cli_target", RUNNABLE_CLI_TARGETS)
def test_all_runnable_clis_help_zero_warnings(cli_target: str) -> None:
    """Every runnable CLI entrypoint must exit 0 with zero stderr warnings under `-W error`."""
    repo_root = Path(__file__).resolve().parents[1]
    cmd = (
        [sys.executable, "-W", "error", str(repo_root / "run_pipeline.py"), "--help"]
        if cli_target == "run_pipeline.py"
        else [sys.executable, "-W", "error", "-m", cli_target, "--help"]
    )
    proc = subprocess.run(cmd, cwd=repo_root, capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"Command {cmd} failed:\n{proc.stderr}"
    assert proc.stderr == "", f"Unexpected stderr for {cmd}:\n{proc.stderr}"
    assert "usage:" in proc.stdout.lower()


def test_eavs_pipeline_console_script_help_zero_warnings() -> None:
    """Installed `[project.scripts]` entrypoint `eavs-pipeline --help` exits 0 cleanly."""
    script_path = Path(sys.executable).parent / "eavs-pipeline"
    assert script_path.is_file(), f"Expected installed console script at {script_path}"
    env = {**os.environ, "PYTHONWARNINGS": "error"}
    proc = subprocess.run(
        [str(script_path), "--help"],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    assert proc.returncode == 0, f"eavs-pipeline --help failed:\n{proc.stderr}"
    assert proc.stderr == "", f"Unexpected stderr for eavs-pipeline --help:\n{proc.stderr}"
    assert "usage:" in proc.stdout.lower()


def _install_pipeline_spies(
    monkeypatch: pytest.MonkeyPatch,
    *,
    data_dir: Path,
    manifest_path: Path,
    repo_root: Path | None = None,
) -> tuple[
    list[str],
    dict[str, list[list[str] | None]],
    list[bool],
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
]:
    calls: list[str] = []
    argvs: dict[str, list[list[str] | None]] = {}
    census_skip_flags: list[bool] = []
    collect_calls: list[dict[str, object]] = []
    manifest_kwargs: list[dict[str, object]] = []
    manifest_calls: list[dict[str, object]] = []

    def _main_spy(name: str):
        def _run(argv: list[str] | tuple[str, ...] | None = None) -> None:
            calls.append(name)
            argvs.setdefault(name, []).append(None if argv is None else list(argv))

        return _run

    stage_modules = (
        ("eavs.download", eavs_download),
        ("clean_timeseries", eavs_clean_timeseries),
        ("cvap", eavs_cvap),
        ("geo_bridge", eavs_geo_bridge),
        ("policy_survey", eavs_policy_survey),
        ("aggregate", eavs_aggregate),
        ("export_tableau", eavs_export_tableau),
        ("modules", eavs_modules),
        ("usda_ers.download", usda_ers_download),
        ("usda_ers.clean", usda_ers_clean),
        ("medsl.download", medsl_download),
        ("medsl.clean", medsl_clean),
        ("verified_voting.download", vv_download),
        ("verified_voting.clean", vv_clean),
        ("verified_voting.audit", vv_audit),
    )
    for name, mod in stage_modules:
        monkeypatch.setattr(mod, "main", _main_spy(name))

    def _census_spy(*, skip_downloads: bool = False, **_kwargs: object) -> dict[str, Path]:
        calls.append("census_context")
        census_skip_flags.append(skip_downloads)
        return {}

    monkeypatch.setattr(census_context_pipeline, "run_census_context_pipeline", _census_spy)

    real_collect_manifest = eavs_provenance.collect_manifest_files

    def _collect_spy(
        target_dir: Path,
        *,
        exclude_paths: tuple[Path, ...] = (),
        include_connectors: bool = True,
    ) -> tuple[dict[str, Path], dict[str, Path]]:
        collect_calls.append(
            {
                "data_dir": target_dir,
                "exclude_paths": exclude_paths,
                "include_connectors": include_connectors,
            }
        )
        return real_collect_manifest(
            target_dir,
            exclude_paths=exclude_paths,
            include_connectors=include_connectors,
        )

    real_write_manifest = eavs_provenance.write_build_manifest

    def _manifest_spy(**kwargs: object) -> dict[str, object]:
        calls.append("build_manifest")
        manifest_kwargs.append(dict(kwargs))
        result = real_write_manifest(**kwargs)
        manifest_calls.append(result)
        return result

    monkeypatch.setattr(eavs_provenance, "collect_manifest_files", _collect_spy)
    monkeypatch.setattr(eavs_provenance, "write_build_manifest", _manifest_spy)
    resolved_data_dir = data_dir.resolve()
    monkeypatch.setenv("EAVS_DATA_DIR", str(resolved_data_dir))
    if repo_root is not None:
        monkeypatch.setattr(eavs_pipeline, "PROJ_ROOT", repo_root)
    return calls, argvs, census_skip_flags, collect_calls, manifest_kwargs, manifest_calls


def test_run_pipeline_wiring_monkeypatch_and_single_pass_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify packaged eavs.pipeline wiring, unified --skip-downloads, and scoped manifest."""
    assert run_pipeline_mod.run_pipeline is eavs_pipeline.run_pipeline
    assert run_pipeline_mod.main is eavs_pipeline.main
    assert not hasattr(eavs_pipeline, "_scoped_attr")
    assert not hasattr(eavs_pipeline, "_scoped_env")
    assert not hasattr(eavs_pipeline, "DEFAULT_MANIFEST_PATH")
    assert not hasattr(eavs_pipeline, "DEFAULT_LEGACY_CVAP_PATH")
    assert not hasattr(eavs_pipeline, "DEFAULT_STATE_CVAP_PATH")
    assert not hasattr(eavs_pipeline, "DEFAULT_POLICY_SURVEY_PATH")
    assert not hasattr(eavs_pipeline, "_ensure_census_context_cached_raw")
    assert not hasattr(eavs_pipeline, "_default_policy_survey_raw_path")
    assert not hasattr(eavs_modules, "load_upstream_errata")
    assert "manifest_path" not in inspect.signature(eavs_modules.build_all_modules).parameters

    data_dir = (tmp_path / "data").resolve()
    core = DataLayout.from_root(data_dir)
    manifest_path = core.build_manifest_json
    # Populate core + stale connector files to verify core-only runs never stamp connectors.
    core_raw = data_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx"
    core_raw.parent.mkdir(parents=True, exist_ok=True)
    core_raw.write_bytes(b"core-raw")
    core_out = core.timeseries_parquet
    core_out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024]}).to_parquet(core_out, index=False)
    stale_conn_raw = data_dir / "raw" / "medsl" / "2024.tab"
    stale_conn_raw.parent.mkdir(parents=True, exist_ok=True)
    stale_conn_raw.write_bytes(b"stale-medsl-raw")
    stale_conn_ext = data_dir / "external" / "county_cvap_5yr.parquet"
    stale_conn_ext.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024]}).to_parquet(stale_conn_ext, index=False)
    stale_conn_enr = data_dir / "enriched" / "enr_eavs.parquet"
    stale_conn_enr.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024]}).to_parquet(stale_conn_enr, index=False)

    (
        calls,
        argvs,
        census_skip_flags,
        collect_calls,
        manifest_kwargs,
        manifest_calls,
    ) = _install_pipeline_spies(
        monkeypatch,
        data_dir=data_dir,
        manifest_path=manifest_path,
        repo_root=tmp_path,
    )

    expected_core = [
        "eavs.download",
        "clean_timeseries",
        "cvap",
        "geo_bridge",
        "policy_survey",
        "aggregate",
        "export_tableau",
        "modules",
        "build_manifest",
    ]
    expected_all = [
        "eavs.download",
        "clean_timeseries",
        "cvap",
        "geo_bridge",
        "policy_survey",
        "aggregate",
        "export_tableau",
        "modules",
        "usda_ers.download",
        "usda_ers.clean",
        "medsl.download",
        "medsl.clean",
        "verified_voting.download",
        "verified_voting.clean",
        "verified_voting.audit",
        "census_context",
        "build_manifest",
    ]

    # 1. Core default pipeline: runs all 9 core stages with explicit DataLayout paths,
    # excludes stale connector files, and records executed_steps + with_connectors=False.
    executed = eavs_pipeline.run_pipeline()
    assert executed == expected_core
    assert calls == expected_core
    assert argvs["eavs.download"] == [["--raw-dir", str(core.raw_dir)]]
    assert argvs["clean_timeseries"] == [
        ["--raw-dir", str(core.raw_dir), "--out-path", str(core.timeseries_parquet)]
    ]
    assert argvs["cvap"] == [
        ["--raw-dir", str(core.state_cvap_raw_dir), "--out", str(core.state_cvap_parquet)]
    ]
    assert argvs["geo_bridge"] == [
        ["--input", str(core.timeseries_parquet), "--output", str(core.geo_bridge_parquet)]
    ]
    assert argvs["policy_survey"] == [
        ["--raw-dir", str(core.raw_dir), "--out-path", str(core.policy_survey_parquet)]
    ]
    assert argvs["aggregate"] == [
        [
            "--timeseries-path",
            str(core.timeseries_parquet),
            "--cvap-path",
            str(core.state_cvap_parquet),
            "--out-path",
            str(core.state_rates_parquet),
        ]
    ]
    assert argvs["export_tableau"] == [
        ["--input", str(core.timeseries_parquet), "--out-dir", str(core.tableau_dir)]
    ]
    assert argvs["modules"] == [
        ["--input", str(core.timeseries_parquet), "--out-dir", str(core.modules_dir)]
    ]
    assert collect_calls == [
        {
            "data_dir": data_dir,
            "exclude_paths": (manifest_path,),
            "include_connectors": False,
        }
    ]
    assert len(manifest_calls) == 1
    assert manifest_kwargs[0]["with_connectors"] is False
    assert manifest_kwargs[0]["executed_steps"] == expected_core
    assert manifest_kwargs[0]["data_dir"] == data_dir
    assert manifest_kwargs[0]["repo_root"] == tmp_path
    assert manifest_path.is_file()
    core_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert core_manifest["with_connectors"] is False
    assert core_manifest["executed_steps"] == expected_core
    assert {e["name"] for e in core_manifest["inputs"]} == {"raw/timeseries/2.0/EAVS.xlsx"}
    assert {e["name"] for e in core_manifest["outputs"]} == {"cleaned/timeseries.parquet"}
    assert all(all(a is not None for a in recorded) for recorded in argvs.values()), (
        "Stage main() must always receive an explicit argv list, never None"
    )

    # 2. Core --skip-downloads: unified fail-closed contract passes "--skip-downloads" to
    # eavs.download, eavs.cvap, and eavs.policy_survey alongside explicit DataLayout paths.
    calls.clear()
    argvs.clear()
    collect_calls.clear()
    manifest_kwargs.clear()
    manifest_calls.clear()
    executed_offline = eavs_pipeline.run_pipeline(skip_downloads=True)
    assert executed_offline == expected_core
    assert calls == expected_core
    assert argvs["eavs.download"] == [["--skip-downloads", "--raw-dir", str(core.raw_dir)]]
    assert argvs["cvap"] == [
        [
            "--skip-downloads",
            "--raw-dir",
            str(core.state_cvap_raw_dir),
            "--out",
            str(core.state_cvap_parquet),
        ]
    ]
    assert argvs["policy_survey"] == [
        [
            "--skip-downloads",
            "--raw-dir",
            str(core.raw_dir),
            "--out-path",
            str(core.policy_survey_parquet),
        ]
    ]
    for stage in ("clean_timeseries", "geo_bridge", "aggregate", "export_tableau", "modules"):
        assert "--skip-downloads" not in (argvs[stage][0] or [])
    assert collect_calls[0]["include_connectors"] is False
    assert manifest_kwargs[0]["with_connectors"] is False
    assert manifest_kwargs[0]["executed_steps"] == expected_core
    assert len(manifest_calls) == 1

    # 3. --with-connectors runs all 4 opt-in connectors with connector-owned paths_for() layouts.
    calls.clear()
    argvs.clear()
    census_skip_flags.clear()
    collect_calls.clear()
    manifest_kwargs.clear()
    manifest_calls.clear()
    executed_all = eavs_pipeline.run_pipeline(with_connectors=True)
    assert executed_all == expected_all
    assert calls == expected_all
    for stage in (
        "eavs.download",
        "cvap",
        "policy_survey",
        "modules",
        "usda_ers.download",
        "medsl.download",
        "verified_voting.download",
    ):
        assert "--skip-downloads" not in (argvs[stage][0] or [])
        assert str(data_dir) in " ".join(argvs[stage][0] or [])
    assert census_skip_flags == [False]
    assert collect_calls[0]["include_connectors"] is True
    assert manifest_kwargs[0]["with_connectors"] is True
    assert manifest_kwargs[0]["executed_steps"] == expected_all
    assert len(manifest_calls) == 1
    full_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert full_manifest["with_connectors"] is True
    assert full_manifest["executed_steps"] == expected_all
    assert "raw/medsl/2024.tab" in {e["name"] for e in full_manifest["inputs"]}
    assert {
        "cleaned/timeseries.parquet",
        "external/county_cvap_5yr.parquet",
        "enriched/enr_eavs.parquet",
    } == {e["name"] for e in full_manifest["outputs"]}

    # 4. CLI main() with --with-connectors --skip-downloads passes "--skip-downloads" to all 6
    # download stages, delegates skip_downloads=True to census_context.pipeline, and never bleeds
    # --skip-downloads into downstream clean/transform stages.
    monkeypatch.setattr(sys, "argv", ["eavs-pipeline", "--with-connectors", "--skip-downloads"])
    calls.clear()
    argvs.clear()
    census_skip_flags.clear()
    collect_calls.clear()
    manifest_kwargs.clear()
    manifest_calls.clear()
    run_pipeline_mod.main()
    assert calls == expected_all
    for dl_stage in (
        "eavs.download",
        "cvap",
        "policy_survey",
        "usda_ers.download",
        "medsl.download",
        "verified_voting.download",
    ):
        recorded = argvs[dl_stage][0] or []
        assert "--skip-downloads" in recorded
        assert "--raw-dir" in recorded
        assert str(data_dir) in " ".join(recorded)
    for transform_stage in (
        "clean_timeseries",
        "geo_bridge",
        "aggregate",
        "export_tableau",
        "modules",
        "usda_ers.clean",
        "medsl.clean",
        "verified_voting.clean",
        "verified_voting.audit",
    ):
        recorded = argvs[transform_stage][0] or []
        assert "--skip-downloads" not in recorded
        assert str(data_dir) in " ".join(recorded)
    assert census_skip_flags == [True]
    assert collect_calls[0]["include_connectors"] is True
    assert manifest_kwargs[0]["with_connectors"] is True
    assert manifest_kwargs[0]["executed_steps"] == expected_all
    assert len(manifest_calls) == 1
    assert all(all(a is not None for a in recorded) for recorded in argvs.values())

    # 5. Fail-closed errors from census_context.pipeline propagate without writing a manifest.
    def _census_missing(*, skip_downloads: bool = False, **_kwargs: object) -> dict[str, Path]:
        assert skip_downloads is True
        raise FileNotFoundError("Missing cached census_context raw file(s)")

    manifest_calls.clear()
    monkeypatch.setattr(census_context_pipeline, "run_census_context_pipeline", _census_missing)
    with pytest.raises(FileNotFoundError, match="Missing cached census_context raw file"):
        eavs_pipeline.run_pipeline(with_connectors=True, skip_downloads=True)
    assert manifest_calls == []


def test_run_pipeline_build_manifest_records_git_dirty(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_pipeline writes scoped build_manifest.json once with accurate git_sha and git_dirty."""
    git_repo = tmp_path / "repo"
    git_repo.mkdir()
    git_env = {
        **os.environ,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
    }
    subprocess.run(["git", "init", "-q"], cwd=git_repo, check=True, env=git_env)
    (git_repo / ".gitignore").write_text("data/\n", encoding="utf-8")
    subprocess.run(["git", "add", ".gitignore"], cwd=git_repo, check=True, env=git_env)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.test",
            "commit",
            "-q",
            "-m",
            "init",
        ],
        cwd=git_repo,
        check=True,
        env=git_env,
    )

    data_dir = git_repo / "data"
    raw_file = data_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx"
    raw_file.parent.mkdir(parents=True)
    raw_file.write_bytes(b"raw-eavs")
    out_pq = data_dir / "cleaned" / "timeseries.parquet"
    out_pq.parent.mkdir(parents=True)
    pd.DataFrame({"Year": [2024], "State_Abbr": ["VA"]}).to_parquet(out_pq, index=False)
    conn_pq = data_dir / "enriched" / "enr_eavs.parquet"
    conn_pq.parent.mkdir(parents=True)
    pd.DataFrame({"Year": [2024], "State_Abbr": ["VA"]}).to_parquet(conn_pq, index=False)
    manifest_path = data_dir / "processed" / "build_manifest.json"

    _, _, _, _, _, manifest_calls = _install_pipeline_spies(
        monkeypatch,
        data_dir=data_dir,
        manifest_path=manifest_path,
        repo_root=git_repo,
    )

    eavs_pipeline.run_pipeline(with_connectors=True, skip_downloads=True)
    assert len(manifest_calls) == 1
    clean_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert len(clean_manifest["git_sha"]) == 40
    assert clean_manifest["git_dirty"] is False
    assert clean_manifest["git_has_untracked"] is False
    assert clean_manifest["package_version"] == "0.3.0"
    assert len(clean_manifest["curated_assets"]) == 9
    assert clean_manifest["with_connectors"] is True
    assert {e["name"] for e in clean_manifest["inputs"]} == {"raw/timeseries/2.0/EAVS.xlsx"}
    assert {e["name"] for e in clean_manifest["outputs"]} == {
        "cleaned/timeseries.parquet",
        "enriched/enr_eavs.parquet",
    }

    # Dirty tracked file + core-only run -> git_dirty flips to True and connector output excluded.
    (git_repo / ".gitignore").write_text("data/\n*.tmp\n", encoding="utf-8")
    manifest_calls.clear()
    eavs_pipeline.run_pipeline(with_connectors=False, skip_downloads=True)
    assert len(manifest_calls) == 1
    dirty_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert dirty_manifest["git_sha"] == clean_manifest["git_sha"]
    assert dirty_manifest["git_dirty"] is True
    assert dirty_manifest["git_has_untracked"] is False
    assert dirty_manifest["with_connectors"] is False
    assert len(dirty_manifest["curated_assets"]) == 6
    assert {e["name"] for e in dirty_manifest["outputs"]} == {"cleaned/timeseries.parquet"}


def test_run_pipeline_custom_data_dir_isolates_paths_and_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Passing `data_dir` (Python or `--data-dir` CLI) routes all stages & manifest cleanly."""
    default_dir = (tmp_path / "default_data").resolve()
    custom_dir = (tmp_path / "custom_data").resolve()
    (custom_dir / "raw" / "timeseries" / "2.0").mkdir(parents=True, exist_ok=True)
    (custom_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx").write_bytes(b"custom-raw")
    (custom_dir / "cleaned").mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024]}).to_parquet(
        custom_dir / "cleaned" / "timeseries.parquet", index=False
    )

    observed_env: list[str | None] = []
    observed_raw_dirs: dict[str, Path] = {}
    census_kwargs: list[dict[str, object]] = []
    argvs: dict[str, list[list[str] | None]] = {}

    def _spy(name: str):
        def _run(argv: list[str] | tuple[str, ...] | None = None) -> None:
            argvs.setdefault(name, []).append(None if argv is None else list(argv))
            if name == "eavs.download":
                observed_env.append(os.environ.get("EAVS_DATA_DIR"))
                observed_raw_dirs["eavs.download"] = eavs_download.RAW_DATA_DIR
            elif name == "clean_timeseries":
                observed_raw_dirs["clean_timeseries"] = eavs_clean_timeseries.RAW_DATA_DIR
            elif name == "usda_ers.download":
                observed_raw_dirs["usda_ers.download"] = usda_ers_download.RAW_DATA_DIR

        return _run

    for name, mod in (
        ("eavs.download", eavs_download),
        ("clean_timeseries", eavs_clean_timeseries),
        ("cvap", eavs_cvap),
        ("geo_bridge", eavs_geo_bridge),
        ("policy_survey", eavs_policy_survey),
        ("aggregate", eavs_aggregate),
        ("export_tableau", eavs_export_tableau),
        ("modules", eavs_modules),
        ("usda_ers.download", usda_ers_download),
        ("usda_ers.clean", usda_ers_clean),
        ("medsl.download", medsl_download),
        ("medsl.clean", medsl_clean),
        ("verified_voting.download", vv_download),
        ("verified_voting.clean", vv_clean),
        ("verified_voting.audit", vv_audit),
    ):
        monkeypatch.setattr(mod, "main", _spy(name))

    def _census_spy(**kwargs: object) -> dict[str, Path]:
        census_kwargs.append(dict(kwargs))
        return {}

    monkeypatch.setattr(census_context_pipeline, "run_census_context_pipeline", _census_spy)
    monkeypatch.setenv("EAVS_DATA_DIR", str(default_dir))
    monkeypatch.setattr(eavs_pipeline, "PROJ_ROOT", tmp_path)

    orig_eavs_raw = eavs_download.RAW_DATA_DIR
    orig_clean_raw = eavs_clean_timeseries.RAW_DATA_DIR
    orig_ers_raw = usda_ers_download.RAW_DATA_DIR

    eavs_pipeline.run_pipeline(
        with_connectors=True,
        skip_downloads=True,
        data_dir=custom_dir,
    )

    # Zero runtime env mutation or global RAW_DATA_DIR monkeypatching occurred during execution.
    assert observed_env == [str(default_dir)]
    assert os.environ.get("EAVS_DATA_DIR") == str(default_dir)
    assert observed_raw_dirs["eavs.download"] == orig_eavs_raw
    assert observed_raw_dirs["clean_timeseries"] == orig_clean_raw
    assert observed_raw_dirs["usda_ers.download"] == orig_ers_raw
    assert eavs_download.RAW_DATA_DIR == orig_eavs_raw
    assert usda_ers_download.RAW_DATA_DIR == orig_ers_raw

    # Every single stage received explicit paths rooted inside custom_dir (never default_dir).
    for stage in (
        "eavs.download",
        "clean_timeseries",
        "cvap",
        "geo_bridge",
        "policy_survey",
        "aggregate",
        "export_tableau",
        "modules",
        "usda_ers.download",
        "usda_ers.clean",
        "medsl.download",
        "medsl.clean",
        "verified_voting.download",
        "verified_voting.clean",
        "verified_voting.audit",
    ):
        flat = " ".join(argvs[stage][0] or [])
        assert str(custom_dir) in flat, f"{stage} missing custom_dir path: {flat}"
        assert str(default_dir) not in flat, f"{stage} leaked default_dir path: {flat}"

    # Verify connector path ownership helpers match routed paths exactly.
    ers_paths = usda_ers_config.paths_for(custom_dir)
    medsl_paths = medsl_config.paths_for(custom_dir)
    vv_paths = vv_config.paths_for(custom_dir)
    assert argvs["usda_ers.download"][0] == [
        "--skip-downloads",
        "--raw-dir",
        str(ers_paths.raw_dir),
    ]
    assert str(medsl_paths.cleaned_parquet) in (argvs["medsl.clean"][0] or [])
    assert str(medsl_paths.enriched_parquet) in (argvs["medsl.clean"][0] or [])
    assert str(vv_paths.raw_zip(vv_download.DEFAULT_YEAR)) in (
        argvs["verified_voting.clean"][0] or []
    )
    assert str(vv_paths.verifier_parquet(vv_download.DEFAULT_YEAR)) in (
        argvs["verified_voting.audit"][0] or []
    )

    assert len(census_kwargs) == 1
    assert census_kwargs[0]["skip_downloads"] is True
    assert census_kwargs[0]["timeseries_parquet"] == custom_dir / "cleaned" / "timeseries.parquet"
    assert census_kwargs[0]["raw_dir"] == custom_dir / "raw" / "census_context"
    assert census_kwargs[0]["external_dir"] == custom_dir / "external"
    assert census_kwargs[0]["out_dir"] == custom_dir / "enriched" / "census_context"

    custom_manifest = custom_dir / "processed" / "build_manifest.json"
    assert custom_manifest.is_file()
    assert not (default_dir / "processed" / "build_manifest.json").exists()
    manifest = json.loads(custom_manifest.read_text(encoding="utf-8"))
    assert {e["name"] for e in manifest["inputs"]} == {"raw/timeseries/2.0/EAVS.xlsx"}
    assert {e["name"] for e in manifest["outputs"]} == {"cleaned/timeseries.parquet"}

    # CLI `--data-dir` forwards cleanly to run_pipeline().
    cli_dir = (tmp_path / "cli_data").resolve()
    (cli_dir / "cleaned").mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024]}).to_parquet(
        cli_dir / "cleaned" / "timeseries.parquet", index=False
    )
    eavs_pipeline.main(["--skip-downloads", "--data-dir", str(cli_dir)])
    assert (cli_dir / "processed" / "build_manifest.json").is_file()
    assert not (default_dir / "processed" / "build_manifest.json").exists()


def test_run_pipeline_custom_data_dir_real_core_stages(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real core stages (incl. policy_survey) + real usda_ers connector run isolated in data_dir."""
    default_dir = (tmp_path / "untouched_default").resolve()
    custom_dir = (tmp_path / "isolated_run").resolve()
    core = DataLayout.from_root(custom_dir)

    # 1. Stage cached EAVS timeseries workbook + SHA-256 manifest for real eavs.download offline.
    raw_xlsx = core.raw_dir / "timeseries" / "2.0" / "EAVS_mini.xlsx"
    raw_xlsx.parent.mkdir(parents=True, exist_ok=True)
    _write_mini_xlsx(raw_xlsx)
    eavs_manifest = tmp_path / "eavs_manifest.jsonl"
    eavs_manifest.write_text(
        json.dumps(
            {
                "year": "timeseries",
                "version": "2.0",
                "format": "excel",
                "url": "https://example.test/eavs/EAVS_mini.xlsx",
                "sha256sum": sha256(raw_xlsx.read_bytes()).hexdigest(),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(eavs_download, "MANIFEST_PATH", eavs_manifest)

    # 2. Stage cached Policy Survey workbook + SHA-256 manifest for real eavs.policy_survey.main.
    ps_raw = core.raw_dir / "policy_survey" / "2.0" / "Policy_Survey_Time_Series_2008_2024.xlsx"
    ps_raw.parent.mkdir(parents=True, exist_ok=True)
    ps_base: dict[str, object] = {col: 1 for col in POLICY_EXTRACT_COLUMNS}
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
            {"Year": 2022, "STATE": "AL", "STATE_FULL": "ALABAMA", **ps_base},
            {"Year": 2024, "STATE": "AL", "STATE_FULL": "ALABAMA", **ps_base},
            {"Year": 2024, "STATE": "CT", "STATE_FULL": "CONNECTICUT", **ps_base},
            {"Year": 2024, "STATE": "IL", "STATE_FULL": "ILLINOIS", **ps_base},
        ]
    )[["Year", "STATE", "STATE_FULL", *POLICY_EXTRACT_COLUMNS]].to_excel(
        ps_raw, sheet_name="Sheet1", index=False
    )
    ps_manifest = tmp_path / "policy_manifest.json"
    ps_manifest.write_text(
        json.dumps(
            {
                "dataset": "policy_survey_timeseries",
                "version": "2.0",
                "format": "excel",
                "sheet": "Sheet1",
                "years": [2022, 2024],
                "url": "https://example.test/eac/Policy_Survey_Time_Series_2008_2024.xlsx",
                "sha256sum": sha256(ps_raw.read_bytes()).hexdigest(),
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(eavs_policy_survey, "POLICY_MANIFEST_PATH", ps_manifest)

    # 3. Stage cached 2-vintage ACS 1-year CVAP files and run real build_state_cvap offline.
    def _dat_bytes(vintage: int) -> bytes:
        lines = ["GEO_ID|B29001_E001|B29001_M001"]
        for idx, (fips, _abbr, _, _) in enumerate(STATE_CVAP_STATES, start=1):
            lines.append(f"0400000US{fips}|{1_000_000 + idx * 10_000 + vintage}|{5_000 + idx}")
        return ("\n".join(lines) + "\n").encode("utf-8")

    dat_2021 = _dat_bytes(2021)
    dat_2023 = _dat_bytes(2023)
    for vint, payload in ((2021, dat_2021), (2023, dat_2023)):
        p = core.state_cvap_raw_dir / str(vint) / f"acsdt1y{vint}-b29001.dat"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(payload)
    cvap_manifest = tmp_path / "cvap_manifest.json"
    cvap_manifest.write_text(
        json.dumps(
            {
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
        ),
        encoding="utf-8",
    )
    real_cvap_main = eavs_cvap.main
    monkeypatch.setattr(
        eavs_cvap,
        "main",
        lambda argv=None: real_cvap_main(
            [*(argv or []), "--years", "2022", "2024", "--manifest", str(cvap_manifest)]
        ),
    )

    # 4. Stage cached USDA ERS workbooks + SHA-256 manifest for real usda_ers.{download,clean}.
    ers_paths = usda_ers_config.paths_for(custom_dir)
    rucc_ver = get_manifest_version("RUCC", 2023)
    uic_ver = get_manifest_version("UIC", 2024)
    ersct_ver = get_manifest_version("ERSCT", 2025)
    rucc_xlsx = ers_paths.raw_dir / "RUCC" / "2023" / rucc_ver / "rucc2023.xlsx"
    uic_xlsx = ers_paths.raw_dir / "UIC" / "2024" / uic_ver / "uic2024.xlsx"
    ersct_xlsx = ers_paths.raw_dir / "ERSCT" / "2025" / ersct_ver / "ersct2025.xlsx"
    for p in (rucc_xlsx, uic_xlsx, ersct_xlsx):
        p.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "FIPS": [1001, 9120, 17183, 17031],
            "State": ["AL", "CT", "IL", "IL"],
            "County_Name": ["Autauga", "Greater Bridgeport PR", "Vermilion", "Cook"],
            "Population_2020": [58805, 325000, 74188, 5200000],
            "RUCC_2023": [2, 1, 4, 1],
            "Description": ["Metro", "Metro", "Nonmetro", "Metro"],
        }
    ).to_excel(rucc_xlsx, index=False)
    pd.DataFrame(
        {
            "FIPS": [1001, 9120, 17183, 17031],
            "State": ["AL", "CT", "IL", "IL"],
            "County_Name": ["Autauga", "Greater Bridgeport PR", "Vermilion", "Cook"],
            "Population_2020": [58805, 325000, 74188, 5200000],
            "UIC_2024": [4, 1, 5, 1],
            "Description": ["Small metro", "Large metro", "Micro", "Large metro"],
        }
    ).to_excel(uic_xlsx, index=False)
    ersct_df = pd.DataFrame(
        {
            "FIPStxt": [1001, 9001, 9120, 17183, 17031],
            "State": ["AL", "CT", "CT", "IL", "IL"],
            "County_Name": ["Autauga", "Fairfield", "Greater Bridgeport PR", "Vermilion", "Cook"],
            "Metro2023": [1, 1, 1, 0, 1],
            "High_Farming_2025": [0, 0, 99, 1, 0],
            "High_Mining_2025": [0, 0, 99, 0, 0],
            "High_Manufacturing_2025": [0, 0, 99, 1, 0],
            "High_Government_2025": [0, 0, 99, 0, 0],
            "High_Recreation_2025": [0, 0, 99, 0, 0],
            "Nonspecialized_2025": [1, 1, 99, 0, 1],
            "Industry_Dependence_2025": [0, 0, 99, 3, 0],
            "Low_PostSecondary_Ed_2025": [0, 99, 1, 1, 0],
            "Low_Employment_2025": [0, 99, 1, 0, 0],
            "Population_Loss_2025": [0, 0, 99, 1, 0],
            "Housing_Stress_2025": [0, 99, 1, 0, 1],
            "Retirement_Destination_2025": [0, 0, 99, 0, 0],
            "Persistent_Poverty_1721": [0, 0, 99, 0, 0],
        }
    )
    with pd.ExcelWriter(ersct_xlsx, engine="openpyxl") as writer:
        ersct_df.to_excel(writer, sheet_name=ERSCT_2025_SHEET, index=False)
    ers_manifest = tmp_path / "ers_manifest.json"
    ers_manifest.write_text(
        json.dumps(
            [
                {
                    "measure": "RUCC",
                    "year": 2023,
                    "version": rucc_ver,
                    "format": "excel",
                    "url": "https://example.test/ers/rucc2023.xlsx",
                    "sha256sum": sha256(rucc_xlsx.read_bytes()).hexdigest(),
                },
                {
                    "measure": "UIC",
                    "year": 2024,
                    "version": uic_ver,
                    "format": "excel",
                    "url": "https://example.test/ers/uic2024.xlsx",
                    "sha256sum": sha256(uic_xlsx.read_bytes()).hexdigest(),
                },
                {
                    "measure": "ERSCT",
                    "year": 2025,
                    "version": ersct_ver,
                    "format": "excel",
                    "url": "https://example.test/ers/ersct2025.xlsx",
                    "sha256sum": sha256(ersct_xlsx.read_bytes()).hexdigest(),
                },
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(usda_ers_download, "MANIFEST_PATH", ers_manifest)

    # Stub only the remaining 3 external connectors after verifying their paths stay in custom_dir.
    def _assert_custom_only(argv=None) -> None:
        flat = " ".join(argv or [])
        assert str(custom_dir) in flat and str(default_dir) not in flat

    for mod in (medsl_download, medsl_clean, vv_download, vv_clean, vv_audit):
        monkeypatch.setattr(mod, "main", _assert_custom_only)

    def _census_noop(**kwargs: object) -> dict[str, Path]:
        for key in (
            "timeseries_parquet",
            "geo_bridge_parquet",
            "raw_dir",
            "external_dir",
            "out_dir",
        ):
            assert str(custom_dir) in str(kwargs[key])
            assert str(default_dir) not in str(kwargs[key])
        return {}

    monkeypatch.setattr(census_context_pipeline, "run_census_context_pipeline", _census_noop)
    monkeypatch.setenv("EAVS_DATA_DIR", str(default_dir))
    monkeypatch.setattr(eavs_pipeline, "PROJ_ROOT", tmp_path)

    executed = eavs_pipeline.run_pipeline(
        with_connectors=True,
        skip_downloads=True,
        data_dir=custom_dir,
    )
    assert executed[-1] == "build_manifest"
    assert not default_dir.exists()
    for expected_rel in (
        "cleaned/timeseries.parquet",
        "cleaned/timeseries_sentinels.parquet",
        "cleaned/eavs_geo_bridge.parquet",
        "cleaned/policy_survey.parquet",
        "cleaned/policy_survey_sentinels.parquet",
        "external/state_cvap_1yr.parquet",
        "processed/state_rates.parquet",
        "processed/tableau/tableau_rates.parquet",
        "processed/modules/sdr_state.parquet",
        "processed/modules/confirmation_notices_state.parquet",
        "enriched/enr_eavs.parquet",
        "processed/build_manifest.json",
    ):
        assert (custom_dir / expected_rel).is_file(), f"Missing {expected_rel} in isolated data_dir"

    # Verify real policy_survey, CVAP-backed state_rates, and real usda_ers outputs!
    ps_out = pd.read_parquet(core.policy_survey_parquet)
    assert len(ps_out) == 4
    assert "eric_member_election_day" in ps_out.columns
    sr_out = pd.read_parquet(core.state_rates_parquet)
    assert (
        sr_out.loc[(sr_out["State_Abbr"] == "AL") & (sr_out["Year"] == 2024), "cvap_est"]
        .notna()
        .all()
    )
    enr_out = pd.read_parquet(ers_paths.enriched_parquet)
    enr_24 = enr_out[enr_out["Year"] == 2024].set_index("Jurisdiction_Name")
    assert int(enr_24.loc["AUTAUGA", "rural_urban_continuum_code_2023"]) == 2
    assert int(enr_24.loc["BRIDGEPORT TOWN", "rural_urban_continuum_code_2023"]) == 1
    assert int(enr_24.loc["BRIDGEPORT TOWN", "housing_stress_2025"]) == 1

    manifest = json.loads(core.build_manifest_json.read_text(encoding="utf-8"))
    output_names = {entry["name"] for entry in manifest["outputs"]}
    assert "cleaned/policy_survey.parquet" in output_names
    assert "processed/state_rates.parquet" in output_names
    assert "processed/tableau/tableau_rates.parquet" in output_names
    assert "processed/modules/sdr_state.parquet" in output_names
    assert "enriched/enr_eavs.parquet" in output_names


def test_justfile_connector_recipes_forward_args_to_downloaders_only() -> None:
    """Connector justfile recipes accept `*args` and forward flags only to downloader stages."""
    repo_root = Path(__file__).resolve().parents[1]
    just_text = (repo_root / "justfile").read_text(encoding="utf-8")
    lines = just_text.splitlines()

    def _recipe_body(header: str) -> list[str]:
        assert header in lines, f"Expected justfile recipe header {header!r}"
        idx = lines.index(header) + 1
        body: list[str] = []
        while idx < len(lines) and (lines[idx].startswith((" ", "\t")) or lines[idx] == ""):
            if lines[idx].strip():
                body.append(lines[idx].strip())
            idx += 1
        return body

    ers_body = _recipe_body("ers *args:")
    assert ers_body == [
        "uv run -m usda_ers.download {{ args }}",
        "uv run -m usda_ers.clean",
    ]
    medsl_body = _recipe_body("medsl *args:")
    assert medsl_body == [
        "uv run -m medsl.download {{ args }}",
        "uv run -m medsl.clean",
    ]
    vv_body = _recipe_body('verified-voting year="2024" *args:')
    assert vv_body == [
        "uv run -m verified_voting.download --year {{ year }} {{ args }}",
        "uv run -m verified_voting.clean --year {{ year }}",
        "uv run -m verified_voting.audit --year {{ year }}",
    ]
