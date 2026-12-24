"""Offline tests for the pipeline's companion tiers, catalog contracts and CLI flags."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from companions.common import (
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_catalog_odcs_parity,
    emit_catalog_odcs_contracts,
)
from companions.odcs import (
    main as odcs_main,
)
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
from eavs.io import write_parquet_atomic
from eavs.provenance import (
    DEFAULT_METHODOLOGY_NOTES,
    collect_manifest_files,
    write_build_manifest,
)
from eavs.provenance import (
    main as provenance_main,
)


def _stage_core_eavs(data_dir: Path) -> None:
    """Write minimal multi-state synthetic Core EAVS Parquets under ``data_dir``."""
    ts_rows = [
        # AL Autauga (self-reported race state, unsplit county, high purge vs churn)
        {
            "eavs_row_id": "2024:AL:0100100000",
            "Year": 2024,
            "State_Abbr": "AL",
            "FIPSCode": "0100100000",
            "Jurisdiction_Name": "AUTAUGA",
            "county_fips": "01001",
            "turnout_tot": 28_000.0,
            "turnout_ed": 20_000.0,
            "turnout_ev": 6_000.0,
            "turnout_mail": 2_000.0,
            "regist_tot": 40_000.0,
            "regist_actv": 38_000.0,
            "regist_inctv": 2_000.0,
            "mail_trans_tot": 2_500.0,
            "mail_ret": 2_000.0,
            "mail_count": 1_960.0,
            "mail_rej_tot": 40,
            "mail_rej_late": 20.0,
            "mail_rej_novotersign": 10.0,
            "mail_rej_nomatchsign": 10.0,
            "mail_cure_tot": 30.0,
            "mail_cure_count": 20.0,
            "mail_cure_rej": 10.0,
            "prov_tot": 100.0,
            "prov_rej": 15.0,
            "remov_tot": 3_000.0,
            "remov_moved": 1_000.0,
            "remov_death": 400.0,
            "remov_convic": 150.0,  # A12d (felony/criminal conviction)
            "remov_novote": 600,  # A12e (NVRA Sec 8(d) failure to vote)
            "confnotc_tot": 2_000.0,
            "dropbox_tot": 4.0,
            "mail_ret_dropbox_tot": 500.0,
            "pworker_tot": 200.0,
            "pworker_new": 40.0,
            "drenovvpat_use": 0.0,
            "epb_use": 1.0,
        },
        # VA Fairfax (non-self-reported race state, split across CDs, normal purge vs churn)
        {
            "eavs_row_id": "2024:VA:5105900000",
            "Year": 2024,
            "State_Abbr": "VA",
            "FIPSCode": "5105900000",
            "Jurisdiction_Name": "FAIRFAX COUNTY",
            "county_fips": "51059",
            "turnout_tot": 500_000.0,
            "turnout_ed": 250_000.0,
            "turnout_ev": 150_000.0,
            "turnout_mail": 100_000.0,
            "regist_tot": 700_000.0,
            "regist_actv": 650_000.0,
            "regist_inctv": 50_000.0,
            "mail_trans_tot": 120_000.0,
            "mail_ret": 100_000.0,
            "mail_count": 99_000.0,
            "mail_rej_tot": 1_000,
            "mail_rej_late": 400.0,
            "mail_rej_novotersign": 300.0,
            "mail_rej_nomatchsign": 300.0,
            "mail_cure_tot": 500.0,
            "mail_cure_count": 400.0,
            "mail_cure_rej": 100.0,
            "prov_tot": 2_000.0,
            "prov_rej": 200.0,
            "remov_tot": 10_000.0,
            "remov_moved": 5_000.0,
            "remov_death": 2_000.0,
            "remov_convic": 300.0,
            "remov_novote": 1_200,
            "confnotc_tot": 15_000.0,
            "dropbox_tot": 20.0,
            "mail_ret_dropbox_tot": 30_000.0,
            "pworker_tot": 2_500.0,
            "pworker_new": 500.0,
            "drenovvpat_use": 0.0,
            "epb_use": 1.0,
        },
        # NV Clark County (VIVID mail curing + Clark CVR)
        {
            "eavs_row_id": "2024:NV:3200300000",
            "Year": 2024,
            "State_Abbr": "NV",
            "FIPSCode": "3200300000",
            "Jurisdiction_Name": "CLARK COUNTY",
            "county_fips": "32003",
            "turnout_tot": 900_000.0,
            "turnout_ed": 200_000.0,
            "turnout_ev": 300_000.0,
            "turnout_mail": 400_000.0,
            "regist_tot": 1_300_000.0,
            "regist_actv": 1_150_000.0,
            "regist_inctv": 150_000.0,
            "mail_trans_tot": 1_000_000.0,
            "mail_ret": 400_000.0,
            "mail_count": 392_000.0,
            "mail_rej_tot": 8_000,
            "mail_rej_late": 2_000.0,
            "mail_rej_novotersign": 2_000.0,
            "mail_rej_nomatchsign": 4_000.0,
            "mail_cure_tot": 10_000.0,
            "mail_cure_count": 6_000.0,
            "mail_cure_rej": 4_000.0,
            "prov_tot": 5_000.0,
            "prov_rej": 500.0,
            "remov_tot": 25_000.0,
            "remov_moved": 12_000.0,
            "remov_death": 5_000.0,
            "remov_convic": 200.0,
            "remov_novote": 4_000,
            "confnotc_tot": 30_000.0,
            "dropbox_tot": 40.0,
            "mail_ret_dropbox_tot": 120_000.0,
            "pworker_tot": 3_000.0,
            "pworker_new": 600.0,
            "drenovvpat_use": 0.0,
            "epb_use": 1.0,
        },
        # CO Denver (RLA audits + ERIC member)
        {
            "eavs_row_id": "2024:CO:0803100000",
            "Year": 2024,
            "State_Abbr": "CO",
            "FIPSCode": "0803100000",
            "Jurisdiction_Name": "DENVER COUNTY",
            "county_fips": "08031",
            "turnout_tot": 350_000.0,
            "turnout_ed": 20_000.0,
            "turnout_ev": 10_000.0,
            "turnout_mail": 320_000.0,
            "regist_tot": 450_000.0,
            "regist_actv": 420_000.0,
            "regist_inctv": 30_000.0,
            "mail_trans_tot": 420_000.0,
            "mail_ret": 320_000.0,
            "mail_count": 318_000.0,
            "mail_rej_tot": 2_000,
            "mail_rej_late": 500.0,
            "mail_rej_novotersign": 500.0,
            "mail_rej_nomatchsign": 1_000.0,
            "mail_cure_tot": 1_500.0,
            "mail_cure_count": 1_200.0,
            "mail_cure_rej": 300.0,
            "prov_tot": 400.0,
            "prov_rej": 40.0,
            "remov_tot": 8_000.0,
            "remov_moved": 4_000.0,
            "remov_death": 1_500.0,
            "remov_convic": 100.0,
            "remov_novote": 900,
            "confnotc_tot": 10_000.0,
            "dropbox_tot": 45.0,
            "mail_ret_dropbox_tot": 200_000.0,
            "pworker_tot": 800.0,
            "pworker_new": 150.0,
            "drenovvpat_use": 0.0,
            "epb_use": 1.0,
        },
        # AK At-Large (AK CVR RCV exhaustion + binomial anomaly test row in separate county)
        {
            "eavs_row_id": "2024:AK:0202000000",
            "Year": 2024,
            "State_Abbr": "AK",
            "FIPSCode": "0202000000",
            "Jurisdiction_Name": "ANCHORAGE",
            "county_fips": "02020",
            "turnout_tot": 120_000.0,
            "turnout_ed": 60_000.0,
            "turnout_ev": 30_000.0,
            "turnout_mail": 30_000.0,
            "regist_tot": 200_000.0,
            "regist_actv": 180_000.0,
            "regist_inctv": 20_000.0,
            "mail_trans_tot": 35_000.0,
            "mail_ret": 30_000.0,
            "mail_count": 29_700.0,
            "mail_rej_tot": 300,
            "mail_rej_late": 100.0,
            "mail_rej_novotersign": 100.0,
            "mail_rej_nomatchsign": 100.0,
            "mail_cure_tot": 100.0,
            "mail_cure_count": 60.0,
            "mail_cure_rej": 40.0,
            "prov_tot": 500.0,
            "prov_rej": 50.0,
            "remov_tot": 4_000.0,
            "remov_moved": 2_000.0,
            "remov_death": 800.0,
            "remov_convic": 50.0,
            "remov_novote": 500,
            "confnotc_tot": 5_000.0,
            "dropbox_tot": 10.0,
            "mail_ret_dropbox_tot": 5_000.0,
            "pworker_tot": 400.0,
            "pworker_new": 80.0,
            "drenovvpat_use": 0.0,
            "epb_use": 1.0,
        },
        # TX Travis County (TX SSVR + anomaly guard row where mail_rej_tot > mail_ret for Mart 8)
        {
            "eavs_row_id": "2024:TX:4845300000",
            "Year": 2024,
            "State_Abbr": "TX",
            "FIPSCode": "4845300000",
            "Jurisdiction_Name": "TRAVIS COUNTY",
            "county_fips": "48453",
            "turnout_tot": 600_000.0,
            "turnout_ed": 200_000.0,
            "turnout_ev": 370_000.0,
            "turnout_mail": 30_000.0,
            "regist_tot": 900_000.0,
            "regist_actv": 820_000.0,
            "regist_inctv": 80_000.0,
            "mail_trans_tot": 35_000.0,
            "mail_ret": 100.0,
            "mail_count": 90.0,
            "mail_rej_tot": 150,  # Intentional upstream anomaly N > D to test Manski guard!
            "mail_rej_late": 50.0,
            "mail_rej_novotersign": 50.0,
            "mail_rej_nomatchsign": 50.0,
            "mail_cure_tot": 20.0,
            "mail_cure_count": 10.0,
            "mail_cure_rej": 10.0,
            "prov_tot": 1_000.0,
            "prov_rej": 200.0,
            "remov_tot": 15_000.0,
            "remov_moved": 7_000.0,
            "remov_death": 3_000.0,
            "remov_convic": 400.0,
            "remov_novote": 2_000,
            "confnotc_tot": 20_000.0,
            "dropbox_tot": 1.0,
            "mail_ret_dropbox_tot": 50.0,
            "pworker_tot": 2_000.0,
            "pworker_new": 400.0,
            "drenovvpat_use": 1.0,
            "epb_use": 1.0,
        },
    ]
    ts_df = pd.DataFrame(ts_rows)
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")

    bridge_df = pd.DataFrame(
        {
            "eavs_row_id": ts_df["eavs_row_id"],
            "Year": ts_df["Year"],
            "State_Abbr": ts_df["State_Abbr"],
            "FIPSCode": ts_df["FIPSCode"],
            "county_fips_2022": ts_df["county_fips"],
            "county_fips_2020": ts_df["county_fips"],
            "canonical_geo_id": ts_df["county_fips"],
        }
    )
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    sr_df = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "AL",
                "has_cvap": True,
                "cvap_est": 50_000,
                "turnout_rate": 0.70,
                "turnout_rate_cvap": 0.56,
                "active_registration_rate": 0.76,
            },
            {
                "Year": 2024,
                "State_Abbr": "VA",
                "has_cvap": True,
                "cvap_est": 750_000,
                "turnout_rate": 500_000.0 / 700_000.0,
                "turnout_rate_cvap": 500_000.0 / 750_000.0,
                "active_registration_rate": 650_000.0 / 750_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "NV",
                "has_cvap": True,
                "cvap_est": 1_400_000,
                "turnout_rate": 900_000.0 / 1_300_000.0,
                "turnout_rate_cvap": 900_000.0 / 1_400_000.0,
                "active_registration_rate": 1_150_000.0 / 1_400_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "CO",
                "has_cvap": True,
                "cvap_est": 480_000,
                "turnout_rate": 350_000.0 / 450_000.0,
                "turnout_rate_cvap": 350_000.0 / 480_000.0,
                "active_registration_rate": 420_000.0 / 480_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "AK",
                "has_cvap": True,
                "cvap_est": 220_000,
                "turnout_rate": 120_000.0 / 200_000.0,
                "turnout_rate_cvap": 120_000.0 / 220_000.0,
                "active_registration_rate": 180_000.0 / 220_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "has_cvap": True,
                "cvap_est": 950_000,
                "turnout_rate": 600_000.0 / 900_000.0,
                "turnout_rate_cvap": 600_000.0 / 950_000.0,
                "active_registration_rate": 820_000.0 / 950_000.0,
            },
        ]
    )
    write_parquet_atomic(sr_df, data_dir / "processed" / "state_rates.parquet")


def _stage_synthetic_companions(data_dir: Path, extra_root: Path) -> None:
    """Write synthetic Tier A/B/C and extra_root companion Parquets."""
    t_a = data_dir / "external" / "companions"
    t_b = data_dir / "external" / "companions_api"
    t_c = data_dir / "external" / "companions_local"

    # Mart 1 sources
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "vep": 48_000,
                    "vap": 52_000,
                    "total_ballots_counted": 28_500.0,
                    "highest_office_votes": 28_200.0,
                    "vep_turnout_rate": 0.59375,
                    "vap_turnout_rate": 0.54807,
                    "ineligible_felons_total": 1_500.0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "vep": 740_000,
                    "vap": 790_000,
                    "total_ballots_counted": 502_000.0,
                    "highest_office_votes": 498_000.0,
                    "vep_turnout_rate": 0.67838,
                    "vap_turnout_rate": 0.63544,
                    "ineligible_felons_total": 8_000.0,
                },
            ]
        ),
        t_a / "benchmarks" / "uf_vep" / "uf_vep_turnout.parquet",
        source_urls=["https://example.test/uf_vep"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"Year": 2024, "State_Abbr": "AL", "epi_release_year": 2024, "epi_index": 0.64},
                {"Year": 2024, "State_Abbr": "VA", "epi_release_year": 2024, "epi_index": 0.81},
            ]
        ),
        t_a / "benchmarks" / "mit_epi" / "mit_epi_indicators.parquet",
        source_urls=["https://example.test/mit_epi"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "fec_pres_total_votes": 27_720.0,
                    "fec_senate_total_votes": 0.0,
                    "fec_house_total_votes": 27_000.0,
                    "fec_highest_office_votes": 27_720.0,
                    "margin_pct": 0.25,
                }
            ]
        ),
        t_a / "benchmarks" / "fec" / "fec_state_summary.parquet",
        source_urls=["https://example.test/fec"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "office": "US PRESIDENT",
                    "special": False,
                    "total_votes": 495_000.0,
                    "residual_votes": 5_000.0,
                    "residual_vote_rate": 0.01,
                    "margin_pct": 0.05,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "office": "US SENATE",
                    "special": False,
                    "total_votes": 490_000.0,
                    "residual_votes": 10_000.0,
                    "residual_vote_rate": 0.02,
                    "margin_pct": 0.06,
                },
            ]
        ),
        t_a / "benchmarks" / "medsl_state" / "medsl_state_summary.parquet",
        source_urls=["https://example.test/medsl_state"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    # Mart 2 sources: NV VIVID mail cure + USPS SPM + HUD ZCTA3->County
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "sent_total": 1_000_000,
                    "received_total": 400_000,
                    "accepted_total": 392_000,
                    "rejected_total": 8_000,
                    "successfully_cured_total": 6_000,
                }
            ]
        ),
        t_c / "state_admin" / "mail_nv" / "nv_vivid_mail_cure.parquet",
        source_urls=["https://example.test/nv_vivid"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "zcta3": "220",
                    "on_time_pct": 94.0,
                    "on_time_plus1_pct": 98.0,
                    "avg_days_to_deliver": 1.8,
                },
                {
                    "Year": 2024,
                    "zcta3": "221",
                    "on_time_pct": 98.0,
                    "on_time_plus1_pct": 99.5,
                    "avg_days_to_deliver": 1.2,
                },
            ]
        ),
        t_a / "shocks_polls" / "polling_registry" / "usps_spm_election_mail.parquet",
        source_urls=["https://example.test/usps_spm"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "year": 2026,
                    "quarter": 3,
                    "zcta3": "220",
                    "county_fips_2022": "51059",
                    "State_Abbr": "VA",
                    "res_ratio": 0.75,
                    "tot_ratio": 0.75,
                },
                {
                    "year": 2026,
                    "quarter": 3,
                    "zcta3": "221",
                    "county_fips_2022": "51059",
                    "State_Abbr": "VA",
                    "res_ratio": 0.25,
                    "tot_ratio": 0.25,
                },
            ]
        ),
        t_b / "crosswalks" / "hud_zip" / "zcta3_to_county_2026q3.parquet",
        source_urls=["https://example.test/hud_zcta3"],
        entity_grain="voter_aggregate",
        tier="B",
    )

    # Mart 3 sources: COVI, SDI, MAP, jloffredo, LegiScan, OpenStates, Expected Churn
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "final_covi": 1.2,
                    "final_rank": 46.0,
                    "covi_2022_irt": 1.1,
                }
            ]
        ),
        t_a / "policy" / "covi" / "covi_values_1996_2024.parquet",
        source_urls=["https://example.test/covi"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [{"Year": 2024, "State_Abbr": "CO", "democracy_mcmc": 1.85, "democracy_additive": 0.92}]
        ),
        t_a / "policy" / "sdi" / "sdi_2_0_scores.parquet",
        source_urls=["https://example.test/sdi"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [{"Year": 2024, "State_Abbr": "CO", "overall_score": 42.5, "overall_score_pct": 0.85}]
        ),
        t_c / "policy" / "map_scores" / "map_scores_2024.parquet",
        source_urls=["https://example.test/map"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "ncsl_bill_count": 12,
                    "ncsl_enacted_count": 3,
                    "vrl_bill_count": 8,
                    "vrl_expansive_count": 2,
                    "vrl_restrictive_count": 5,
                }
            ]
        ),
        t_a / "policy" / "jloffredo" / "jloffredo_state_year_summary.parquet",
        source_urls=["https://example.test/jloffredo"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "year_start": 2024,
                    "State_Abbr": "AL",
                    "election_bills_count": 25,
                    "enacted_election_bills": 4,
                }
            ]
        ),
        t_b / "policy" / "legiscan" / "legiscan_session_summary.parquet",
        source_urls=["https://example.test/legiscan"],
        entity_grain="voter_aggregate",
        tier="B",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"Year": 2024, "State_Abbr": "AL", "bill_id": "ocd-bill/1"},
                {"Year": 2024, "State_Abbr": "AL", "bill_id": "ocd-bill/2"},
            ]
        ),
        t_b / "policy" / "openstates" / "openstates_bills.parquet",
        source_urls=["https://example.test/openstates"],
        entity_grain="voter_aggregate",
        tier="B",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # AL Autauga: expected churn=1000 vs EAVS remov_tot=3000 -> ratio=3.0 (anomaly!)
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "state_fips": "01",
                    "county_fips_2022": "01001",
                    "cvap_denominator": 40_000,
                    "migration_outflow_count": 700.0,
                    "adult_deaths_count": 300.0,
                    "expected_natural_churn_count": 1_000.0,
                    "expected_natural_churn_rate": 0.025,
                    "churn_components_complete": True,
                },
                # VA Fairfax: expected churn=8000 vs EAVS remov_tot=10000 -> ratio=1.25 (normal)
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "state_fips": "51",
                    "county_fips_2022": "51059",
                    "cvap_denominator": 750_000,
                    "migration_outflow_count": 6_000.0,
                    "adult_deaths_count": 2_000.0,
                    "expected_natural_churn_count": 8_000.0,
                    "expected_natural_churn_rate": 0.011,
                    "churn_components_complete": True,
                },
                # NV Clark: incomplete churn components -> ratio & excess must stay NaN!
                {
                    "Year": 2024,
                    "State_Abbr": "NV",
                    "state_fips": "32",
                    "county_fips_2022": "32003",
                    "cvap_denominator": 1_400_000,
                    "migration_outflow_count": 15_000.0,
                    "adult_deaths_count": float("nan"),
                    "expected_natural_churn_count": float("nan"),
                    "expected_natural_churn_rate": float("nan"),
                    "churn_components_complete": False,
                },
            ]
        ),
        t_c / "equity_public" / "expected_churn" / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/expected_churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Mart 4 sources: PublicI, Registry, SPAE state/county, CES
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "distinct_site_count": 250,
                    "distinct_precinct_count": 260,
                }
            ]
        ),
        t_a / "shocks_polls" / "publici_polling" / "publici_polling_jurisdiction_panel.parquet",
        source_urls=["https://example.test/publici"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "51059",
                    "facility_name": "Fairfax High School",
                    "site_type": "polling_place",
                    "ada_accessible": True,
                },
                {
                    "county_fips_2022": "51059",
                    "facility_name": "Fairfax Government Center",
                    "site_type": "drop_box",
                    "ada_accessible": True,
                },
                {
                    "county_fips_2022": "51059",
                    "facility_name": "Reston Regional Library",
                    "site_type": "early_voting",
                    "ada_accessible": False,
                },
            ]
        ),
        t_a / "shocks_polls" / "polling_registry" / "polling_places_national_registry.parquet",
        source_urls=["https://example.test/registry"],
        entity_grain="public_facility",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "wait_mean_minutes": 11.5,
                    "wait_over_30m_share": 0.08,
                    "polling_place_difficult_share": 0.03,
                    "reg_problem_rate": 0.02,
                    "confidence_own_share": 0.91,
                }
            ]
        ),
        t_c / "benchmarks" / "spae_hud" / "spae_2024_state.parquet",
        source_urls=["https://example.test/spae_state"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2022": "51059",
                    "unweighted_n": 120,
                    "wait_mean_minutes": 14.2,
                    "wait_over_30m_share": 0.11,
                    "polling_place_difficult_share": 0.04,
                    "equipment_problem_rate": 0.01,
                }
            ]
        ),
        t_c / "benchmarks" / "spae_hud" / "spae_2024_county_hud.parquet",
        source_urls=["https://example.test/spae_county"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2022": "51059",
                    "unweighted_n": 300,
                    "vv_turnout_rate": 0.72,
                    "self_turnout_rate": 0.85,
                    "mode_mail_absentee_share": 0.22,
                }
            ]
        ),
        t_c / "benchmarks" / "ces_stream" / "ces_county_year.parquet",
        source_urls=["https://example.test/ces_county"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Mart 5 sources: Verified Voting equipment & audit laws, EAC, FedReg, CO RLA
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "verifier_has_paperless_dre": True,
                    "verifier_has_standalone_paperless_dre": False,
                    "verifier_has_hybrid_paperless_dre": True,
                    "verifier_all_mail_ballot": False,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "verifier_has_paperless_dre": False,
                    "verifier_has_standalone_paperless_dre": False,
                    "verifier_has_hybrid_paperless_dre": False,
                    "verifier_all_mail_ballot": True,
                },
            ]
        ),
        data_dir / "external" / "verified_voting" / "verified_voting_2024.parquet",
        source_urls=["https://example.test/vv_eq"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Companion DRE audit rollup must be excluded from equipment counts!
    write_parquet_with_receipt(
        pd.DataFrame([{"Year": 2024, "State_Abbr": "TX", "dre_audit_gap_jurisdictions": 99}]),
        data_dir / "external" / "verified_voting" / "verified_voting_dre_audit_2024_state.parquet",
        source_urls=["https://example.test/vv_dre_audit"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "has_audit_law": True,
                    "has_rla": True,
                    "is_binding": True,
                    "all_ballots_audited": True,
                    "audit_main_text": "Risk-Limiting Audit",
                }
            ]
        ),
        data_dir / "external" / "verified_voting" / "audit_laws_2022_2026.parquet",
        source_urls=["https://example.test/vv_laws"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"certification_date": "2023-05-01", "testing_standard": "VVSG 2.0"},
                {"certification_date": "2021-03-01", "testing_standard": "VVSG 1.0"},
            ]
        ),
        t_a / "federal" / "eac_jsonapi" / "eac_voting_systems.parquet",
        source_urls=["https://example.test/eac_sys"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame([{"State_Abbr": "AL", "accreditation_status": "Accredited"}]),
        t_a / "federal" / "eac_jsonapi" / "eac_testing_labs.parquet",
        source_urls=["https://example.test/eac_labs"],
        entity_grain="election_office",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame([{"publication_year": 2024, "document_number": "2024-00001"}]),
        t_a / "federal" / "fedreg" / "fedreg_documents.parquet",
        source_urls=["https://example.test/fedreg"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [{"county_fips_2022": "08031", "election_year": 2024, "contest_name": "President"}]
        ),
        t_a / "state_admin" / "admin_co" / "co_rla_contest_list.parquet",
        source_urls=["https://example.test/co_rla_c"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "county_fips_2022": "08031",
                    "batch_id": "B1",
                    "difference": 0,
                },
                {
                    "election_year": 2024,
                    "county_fips_2022": "08031",
                    "batch_id": "B2",
                    "difference": -2,
                },
            ]
        ),
        t_a / "state_admin" / "admin_co" / "co_rla_batch_comparison.parquet",
        source_urls=["https://example.test/co_rla_b"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    # Mart 6 sources: Mohr, CTCL, HAVA, Ferrer, LDE, BPC, Voteview, OpenFEMA (w/ tribal 000), NOAA
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "51059",
                    "county_fips_2020": "51059",
                    "total_expenditure": 8_000_000.0,
                    "cost_per_registered_voter": 11.43,
                    "cost_per_ballot": 16.0,
                }
            ]
        ),
        t_a / "finance" / "mohr" / "mohr_general_finance.parquet",
        source_urls=["https://example.test/mohr"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "award_count": 2,
                    "total_award_amount": 5_000_000.0,
                    "covid_cares_amount": 1_000_000.0,
                }
            ]
        ),
        t_a / "finance" / "hava_usaspending" / "hava_usaspending_state_year.parquet",
        source_urls=["https://example.test/hava"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Non-tribal county disaster in VA 51059
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2020": "51059",
                    "disaster_number": 4800,
                    "is_tribal_noncounty_declaration": False,
                },
                # Tribal non-county declaration in AL (must NOT pollute AL 01001 county count!)
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2020": "01000",
                    "disaster_number": 4899,
                    "is_tribal_noncounty_declaration": True,
                },
            ]
        ),
        data_dir / "external" / "openfema_disasters.parquet",
        source_urls=["https://example.test/fema"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2020": "51059",
                    "storm_event_count": 4,
                    "election_day_event_count": 1,
                    "severe_storm_event_count": 2,
                    "damage_property_usd": 250_000.0,
                }
            ]
        ),
        t_c / "shocks_polls" / "noaa_storms" / "noaa_storm_shocks_county.parquet",
        source_urls=["https://example.test/noaa"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Mart 7 sources: AL race PDF, SVI, CPS Disability, Tribal AIANNH, TX SSVR
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "01001",
                    "total_ballots_cast": 28_000.0,
                    "race_black": 5_600.0,
                    "race_hispanic": 840.0,
                    "race_white": 21_000.0,
                    "race_asian": 560.0,
                }
            ]
        ),
        t_c / "pdf_ingest" / "al_race_turnout_county.parquet",
        source_urls=["https://example.test/al_pdf"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "01001",
                    "rpl_themes": 0.48,
                    "rpl_theme1": 0.42,
                    "rpl_theme3": 0.55,
                    "ep_disabl": 14.5,
                    "ep_limeng": 1.2,
                    "ep_noint": 11.0,
                }
            ]
        ),
        t_a / "equity_public" / "cdc_svi" / "cdc_svi_2022_county.parquet",
        source_urls=["https://example.test/svi"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "raked_turnout_rate": 0.59,
                    "raked_disability_turnout_rate": 0.51,
                    "raked_nondisability_turnout_rate": 0.61,
                    "raked_disability_turnout_gap": -0.10,
                }
            ]
        ),
        t_b / "equity_api" / "cps_disability" / "cps_voting_disability_state_2008_2024.parquet",
        source_urls=["https://example.test/cps"],
        entity_grain="voter_aggregate",
        tier="B",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "02020",
                    "state_fips": "02",
                    "State_Abbr": "AK",
                    "has_aiannh_overlap": True,
                    "aiannh_land_area_share": 0.18,
                    "aian_cvap_share": 0.09,
                    "aiannh_tract_cvap_share": 0.15,
                    "total_cvap_est": 210_000,
                    "aian_cvap_est": 18_900,
                    "aian_alone_or_combo_cvap_est": 24_000,
                    "race_schema_vintage": "spd15_1997",
                }
            ]
        ),
        t_c / "equity_public" / "tribal_aiannh" / "tribal_aiannh_county_2024.parquet",
        source_urls=["https://example.test/tribal"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "48453",
                    "ssvr_share": 0.21,
                    "ss_turnout_share_weighted": 0.17,
                }
            ]
        ),
        t_a / "protocols" / "tx_tlc_ckan" / "tx_ssvr_county_2024.parquet",
        source_urls=["https://example.test/tx_ssvr"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    # Mart 8 sources: CD119 & CD118 crosswalks + Open CVR (stage AK CVR in extra_root!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Unsplit county AL 01001 -> AL-02 (exact_share = 1.0)
                {
                    "congress": 119,
                    "cd_geoid_119": "0102",
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # Split county VA 51059 -> VA-08 (40%) and VA-11 (60%) => exact_share = 0.0 < 0.50!
                {
                    "congress": 119,
                    "cd_geoid_119": "5108",
                    "State_Abbr": "VA",
                    "county_fips_2022": "51059",
                    "county_land_share_in_cd": 0.40,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid_119": "5111",
                    "State_Abbr": "VA",
                    "county_fips_2022": "51059",
                    "county_land_share_in_cd": 0.60,
                    "is_split_county": True,
                },
                # NV 32003 split into NV-01 (50%)
                {
                    "congress": 119,
                    "cd_geoid_119": "3201",
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "county_land_share_in_cd": 0.50,
                    "is_split_county": True,
                },
                # AK 02020 unsplit into AK-00
                {
                    "congress": 119,
                    "cd_geoid_119": "0200",
                    "State_Abbr": "AK",
                    "county_fips_2022": "02020",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # TX 48453 unsplit into TX-37 (tests binomial N>D guard on mail_rejection_rate!)
                {
                    "congress": 119,
                    "cd_geoid_119": "4837",
                    "State_Abbr": "TX",
                    "county_fips_2022": "48453",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
            ]
        ),
        t_a / "crosswalks" / "cd_sld_manski" / "rel2020_cd119_county_2022.parquet",
        source_urls=["https://example.test/cd119"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 118,
                    "cd_geoid": "0102",
                    "State_Abbr": "AL",
                    "county_fips_2020": "01001",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                }
            ]
        ),
        t_a / "crosswalks" / "cd_sld_manski" / "rel2020_cd118_county_2020.parquet",
        source_urls=["https://example.test/cd118"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Place AK CVR inside extra_root to test extra_roots discovery!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "ballots_cast": 100_000,
                    "undervotes": 1_500,
                    "overvotes": 500,
                    "residual_votes": 2_000,
                    "rcv_exhausted_ballots": 4_000,
                }
            ]
        ),
        extra_root / "cvr_ak" / "ak_cvr_rcv_summary.parquet",
        source_urls=["https://example.test/ak_cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "ballots_cast": 800_000,
                    "undervotes": 12_000,
                    "overvotes": 4_000,
                    "residual_votes": 16_000,
                    "residual_vote_rate": 0.02,
                }
            ]
        ),
        t_c / "cvr" / "clark_nv" / "clark_nv_cvr_forensics.parquet",
        source_urls=["https://example.test/clark_cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )


def test_provenance_manifest_tiers_filtering_backward_compat_and_kill_list_caveats(
    tmp_path: Path,
) -> None:
    """`manifest_tiers` cleanly separates core/tier_a/tier_b/tier_c while keeping legacy parity."""
    data_dir = tmp_path / "data"
    # Core
    core_raw = data_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx"
    core_raw.parent.mkdir(parents=True, exist_ok=True)
    core_raw.write_bytes(b"core-raw")
    write_parquet_atomic(
        pd.DataFrame({"Year": [2024]}), data_dir / "cleaned" / "timeseries.parquet"
    )
    # Tier A (existing zero-key connector + companions/)
    write_parquet_atomic(
        pd.DataFrame({"Year": [2024]}), data_dir / "enriched" / "eavs_medsl_presidential.parquet"
    )
    write_parquet_atomic(
        pd.DataFrame({"Year": [2024]}),
        data_dir / "external" / "companions" / "benchmarks" / "uf_vep" / "uf_vep_turnout.parquet",
    )
    # Tier B (companions_api/)
    write_parquet_atomic(
        pd.DataFrame({"Year": [2024]}),
        data_dir / "external" / "companions_api" / "equity_api" / "cps.parquet",
    )
    # Tier C (companions_local/)
    write_parquet_atomic(
        pd.DataFrame({"Year": [2024]}),
        data_dir / "external" / "companions_local" / "cvr" / "ak.parquet",
    )

    # Backward compatibility: include_connectors=False -> core only
    c_in, c_out = collect_manifest_files(data_dir, include_connectors=False)
    assert set(c_in) == {"raw/timeseries/2.0/EAVS.xlsx"}
    assert set(c_out) == {"cleaned/timeseries.parquet"}

    # Backward compatibility: include_connectors=True -> core + tier_a (isolates tier_b & tier_c!)
    a_in, a_out = collect_manifest_files(data_dir, include_connectors=True)
    assert set(a_out) == {
        "cleaned/timeseries.parquet",
        "enriched/eavs_medsl_presidential.parquet",
        "external/companions/benchmarks/uf_vep/uf_vep_turnout.parquet",
    }
    assert "external/companions_api/equity_api/cps.parquet" not in a_out
    assert "external/companions_local/cvr/ak.parquet" not in a_out

    # Explicit manifest_tiers selects exact requested tiers
    _, ab_out = collect_manifest_files(data_dir, manifest_tiers=("core", "tier_b"))
    assert set(ab_out) == {
        "cleaned/timeseries.parquet",
        "external/companions_api/equity_api/cps.parquet",
    }
    _, all_out = collect_manifest_files(
        data_dir, manifest_tiers=("core", "tier_a", "tier_b", "tier_c")
    )
    assert len(all_out) == 5

    # Invalid tier or bare string fails closed
    with pytest.raises(ValueError, match="Unsupported manifest tier"):
        collect_manifest_files(data_dir, manifest_tiers=("core", "tier_z"))
    with pytest.raises(ValueError, match="not a bare string"):
        collect_manifest_files(data_dir, manifest_tiers="core")  # type: ignore[arg-type]

    # build_manifest.json records manifest_tiers AND all 5 Methodological Kill-List caveats
    m_path = data_dir / "processed" / "build_manifest.json"
    manifest = write_build_manifest(
        inputs=a_in,
        outputs=all_out,
        out_path=m_path,
        data_dir=data_dir,
        with_connectors=True,
        manifest_tiers=("core", "tier_a", "tier_b", "tier_c"),
    )
    assert manifest["with_connectors"] is True
    assert manifest["manifest_tiers"] == ["core", "tier_a", "tier_b", "tier_c"]
    notes = manifest["methodology_notes"]
    assert isinstance(notes, dict)
    for required_key in (
        "list_maintenance",
        "uocava_structural_quarantine",
        "a12e_nonvoting_removals",
        "cps_hur_achen_raking",
        "ecological_fallacy_kuriwaki_mccartan",
        "mail_rejection_lost_votes_meredith",
        "congressional_manski_bounds",
    ):
        assert (
            required_key in notes and notes[required_key] == DEFAULT_METHODOLOGY_NOTES[required_key]
        )

    # CLI --tiers works and --core-only + --tiers fails cleanly
    cli_out = data_dir / "processed" / "tiered_manifest.json"
    provenance_main(
        ["--data-dir", str(data_dir), "--out-path", str(cli_out), "--tiers", "core", "tier_c"]
    )
    cli_loaded = json.loads(cli_out.read_text(encoding="utf-8"))
    assert cli_loaded["manifest_tiers"] == ["core", "tier_c"]
    assert {e["name"] for e in cli_loaded["outputs"]} == {
        "cleaned/timeseries.parquet",
        "external/companions_local/cvr/ak.parquet",
    }
    with pytest.raises(SystemExit) as exc:
        provenance_main(["--core-only", "--tiers", "core"])
    assert exc.value.code != 0


def test_pipeline_extended_cli_flags_and_end_to_end_odcs_wiring(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pipeline parser & runner wire Tier B/C receipt verification and ODCS cleanly."""
    parser = eavs_pipeline.build_parser()
    parsed = parser.parse_args(
        [
            "--with-api-connectors",
            "--with-local-connectors",
            "--emit-odcs",
            "--extra-companion-root",
            str(tmp_path / "r1"),
            "--extra-companion-root",
            str(tmp_path / "r2"),
            "--skip-downloads",
        ]
    )
    assert parsed.with_api_connectors is True
    assert parsed.with_local_connectors is True
    assert parsed.emit_odcs is True
    assert parsed.extra_companion_roots == [tmp_path / "r1", tmp_path / "r2"]

    with pytest.raises(SystemExit) as exc:
        eavs_pipeline.main(["--core-only", "--emit-odcs"])
    assert exc.value.code != 0

    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)

    # Stub core stages as no-ops (core Parquets already staged)
    for mod in (
        eavs_download,
        eavs_clean_timeseries,
        eavs_cvap,
        eavs_geo_bridge,
        eavs_policy_survey,
        eavs_aggregate,
        eavs_modules,
    ):
        monkeypatch.setattr(mod, "main", lambda argv=None: None)
    monkeypatch.setattr(eavs_pipeline, "PROJ_ROOT", tmp_path)
    orig_emit = emit_catalog_odcs_contracts
    monkeypatch.setattr(
        "companions.odcs.emit_catalog_odcs_contracts",
        lambda *args, **kwargs: orig_emit(*args, strict_quality_columns=False, **kwargs),
    )

    executed = eavs_pipeline.run_pipeline(
        with_connectors=False,
        with_api_connectors=True,
        with_local_connectors=True,
        emit_odcs=True,
        extra_companion_roots=(extra_root,),
        skip_downloads=True,
        data_dir=data_dir,
    )
    assert "companions.tier_b" in executed
    assert "companions.tier_c" in executed
    assert "companions.odcs" in executed
    assert executed[-1] == "build_manifest"

    manifest = json.loads((data_dir / "processed" / "build_manifest.json").read_text("utf-8"))
    assert manifest["manifest_tiers"] == ["core", "tier_a", "tier_b", "tier_c"]
    assert assert_catalog_odcs_parity(data_dir)["ok"] is True

    # Tampered Tier C Parquet fails closed under --with-local-connectors!
    tampered = paths_for(data_dir, tier="C", subdir="cvr/clark_nv").external_dir / (
        "clark_nv_cvr_forensics.parquet"
    )
    write_parquet_atomic(pd.DataFrame({"Year": [1999]}), tampered)
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        eavs_pipeline.run_pipeline(
            with_local_connectors=True,
            skip_downloads=True,
            data_dir=data_dir,
        )


def test_r4_p2_1_odcs_verify_only_honors_manifest_include_tiers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P2-1: `companions.odcs --verify-only` honors manifest['include_tiers'] when --tiers unset."""
    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)
    odcs_dir = tmp_path / "odcs_core_a"
    orig_emit = emit_catalog_odcs_contracts
    monkeypatch.setattr(
        "companions.odcs.emit_catalog_odcs_contracts",
        lambda *args, **kwargs: orig_emit(*args, strict_quality_columns=False, **kwargs),
    )

    # Emit ONLY core + tier_a while tier_b and tier_c Parquets exist on disk
    odcs_main(
        [
            "--data-dir",
            str(data_dir),
            "--out-dir",
            str(odcs_dir),
            "--tiers",
            "core",
            "tier_a",
        ]
    )
    # Now verify WITHOUT passing --tiers: MUST succeed by honoring manifest["include_tiers"]!
    odcs_main(["--data-dir", str(data_dir), "--out-dir", str(odcs_dir), "--verify-only"])


def test_reviewer_b_missing_county_manski_and_multi_congress_guard() -> None:
    """MAJOR-1 + MINOR-2: missing counties suppress point_safe; multi-congress requires filter."""
    from companions.crosswalks.cd_sld_manski import (
        aggregate_county_to_cd_manski,
        resolve_cd_crosswalk_weights,
    )

    # 1. Partial-coverage CD (UT-01 with 4 unsplit counties, only 1 observed = 10% VAP share)
    cw = pd.DataFrame(
        [
            {
                "congress": 119,
                "cd_geoid": "4901",
                "State_Abbr": "UT",
                "county_fips_2022": "49003",
                "vap20": 40_000,
                "county_vap_share_in_cd": 1.0,
                "is_split_county": False,
            },
            {
                "congress": 119,
                "cd_geoid": "4901",
                "State_Abbr": "UT",
                "county_fips_2022": "49005",
                "vap20": 100_000,
                "county_vap_share_in_cd": 1.0,
                "is_split_county": False,
            },
            {
                "congress": 119,
                "cd_geoid": "4901",
                "State_Abbr": "UT",
                "county_fips_2022": "49011",
                "vap20": 160_000,
                "county_vap_share_in_cd": 1.0,
                "is_split_county": False,
            },
            {
                "congress": 119,
                "cd_geoid": "4901",
                "State_Abbr": "UT",
                "county_fips_2022": "49057",
                "vap20": 100_000,
                "county_vap_share_in_cd": 1.0,
                "is_split_county": False,
            },
        ]
    )
    only_one = pd.DataFrame([{"county_fips_2022": "49003", "rej": 50.0, "ret": 1_000.0}])
    res = aggregate_county_to_cd_manski(
        only_one,
        cw,
        metric_col="rej",
        denom_col="ret",
        county_col="county_fips_2022",
    ).set_index("cd_geoid")
    ut01 = res.loc["4901"]
    assert int(ut01["n_counties_total"]) == 4
    assert float(ut01["exact_share"]) == pytest.approx(0.10)
    assert bool(ut01["requires_manski_bounds"]) is True
    assert pd.isna(ut01["cd_metric_point_safe"])
    assert float(ut01["cd_metric_lower"]) == pytest.approx(0.005)
    assert float(ut01["cd_metric_weighted_est"]) == pytest.approx(0.05)
    assert float(ut01["cd_metric_upper"]) == pytest.approx(0.905)
    assert float(ut01["cd_metric_lower"]) <= float(ut01["cd_metric_weighted_est"])
    assert float(ut01["cd_metric_weighted_est"]) <= float(ut01["cd_metric_upper"])

    # 2. Multi-congress DataFrame without explicit congress= must raise ValueError!
    multi_cong = pd.DataFrame(
        [
            {
                "congress": 118,
                "cd_geoid": "4901",
                "county_fips_2022": "49003",
                "county_vap_share_in_cd": 1.0,
            },
            {
                "congress": 119,
                "cd_geoid": "4901",
                "county_fips_2022": "49003",
                "county_vap_share_in_cd": 1.0,
            },
        ]
    )
    with pytest.raises(ValueError, match="multiple congress values"):
        resolve_cd_crosswalk_weights(multi_cong)

    # 3. Geocorr drift > 0.001 (partial slice) is NOT silently re-normalized!
    partial_geo = pd.DataFrame(
        [
            {
                "congress": 120,
                "cd_geoid": "3501",
                "county_fips_2022": "35043",
                "pop20": 128_705,
                "afact_county_to_cd": 0.995,  # drift = 0.005 > 0.001 -> untouched
            }
        ]
    )
    cw_partial, _, _, sh_col, _ = resolve_cd_crosswalk_weights(partial_geo, congress=120)
    assert float(cw_partial[sh_col].iloc[0]) == pytest.approx(0.995)


# ---------------------------------------------------------------------------
# Wave 3-A Dreams #2-#6 Mart Integration & KILL-Gate Regression Tests
# ---------------------------------------------------------------------------


def test_dim_cd_118_119_120_statutory_441_offline_and_crosswalk_enrichment(tmp_path: Path) -> None:
    """dim_cd_118/119/120 always seed 441 statutory CDs offline and enrich when crosswalks exist."""
    from companions.dimensions import _hud_cd_alias, build_cd_dimension

    data_dir = tmp_path / "data"
    (data_dir / "cleaned").mkdir(parents=True)

    for cong in (118, 119, 120):
        cd_col = f"cd_geoid_{cong}"
        dim = build_cd_dimension(cong, data_dir)
        assert len(dim) == 441
        assert dim[cd_col].is_unique
        nonvoting = dim[dim[cd_col].str.endswith("98")]
        assert sorted(nonvoting[cd_col].tolist()) == [
            "1198",
            "6098",
            "6698",
            "6998",
            "7298",
            "7898",
        ]
        voting = dim[~dim[cd_col].str.endswith("98")]
        assert len(voting) == 435
        at_large = voting[voting[cd_col].str.endswith("00")]
        assert sorted(at_large["State_Abbr"].tolist()) == ["AK", "DE", "ND", "SD", "VT", "WY"]
        for cd, hud in zip(dim[cd_col].tolist(), dim["hud_cd_geoid"].tolist(), strict=True):
            assert hud == _hud_cd_alias(cd)

    # Enrich with crosswalk names while excluding non-statutory ZZ water slivers and preserving
    # state disambiguators so every cd_name remains globally unique across all 441 districts.
    cw_path = (
        data_dir
        / "external"
        / "companions_local"
        / "crosswalks"
        / "county_to_cd_vap_weights.parquet"
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid": "5108",
                    "State_Abbr": "VA",
                    "cd_name": "Congressional District 8 (Virginia)",
                },
                {
                    "congress": 119,
                    "cd_geoid": "0101",
                    "State_Abbr": "AL",
                    "cd_name": "Congressional District 1",
                },
                {
                    "congress": 119,
                    "cd_geoid": "17ZZ",
                    "State_Abbr": "IL",
                    "cd_name": "Congressional Districts Not Defined",
                },
            ]
        ),
        cw_path,
    )
    enriched = build_cd_dimension(119, data_dir).set_index("cd_geoid_119")
    assert len(enriched) == 441
    assert str(enriched.loc["5108", "cd_name"]) == "Congressional District 8 (Virginia)"
    assert str(enriched.loc["0101", "cd_name"]) == "Congressional District 1, Alabama"
    assert enriched["cd_name"].is_unique
    assert "17ZZ" not in enriched.index
    assert not enriched["cd_code"].eq("ZZ").any()


# ---------------------------------------------------------------------------
# Wave 2A: New England & Sub-County VCU Remediation Tests (Seams 1-10)
# ---------------------------------------------------------------------------
