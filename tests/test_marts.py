"""Comprehensive offline tests for all 8 analytical marts, catalog ODCS, tiers, and CLI flags."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pyarrow as pa
import pytest

from companions import COMPANION_REGISTRY, companions_by_tier, list_companion_modules
from companions.common import (
    assert_entity_grain_pii_clean,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.mart import (
    DATASET_SPECS,
    build_all_marts,
    build_mart_1_turnout_residual_votes,
    build_mart_2_mail_rejection_lost_votes,
    build_mart_3_list_maintenance_policy,
    build_mart_4_polling_access_voter_exp,
    build_mart_5_tech_audits_certification,
    build_mart_6_governance_finance_shocks,
    build_mart_7_equity_disability_tribal_litigation,
    build_mart_8_cd_rollups_cvr_forensics,
)
from companions.odcs import (
    ODCS_API_VERSION,
    assert_catalog_odcs_parity,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    emit_catalog_odcs_contracts,
    verify_catalog_odcs_parity,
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
                "cvap_est": 50_000,
                "turnout_rate": 0.70,
                "turnout_rate_cvap": 0.56,
                "active_registration_rate": 0.76,
            },
            {
                "Year": 2024,
                "State_Abbr": "VA",
                "cvap_est": 750_000,
                "turnout_rate": 500_000.0 / 700_000.0,
                "turnout_rate_cvap": 500_000.0 / 750_000.0,
                "active_registration_rate": 650_000.0 / 750_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "NV",
                "cvap_est": 1_400_000,
                "turnout_rate": 900_000.0 / 1_300_000.0,
                "turnout_rate_cvap": 900_000.0 / 1_400_000.0,
                "active_registration_rate": 1_150_000.0 / 1_400_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "CO",
                "cvap_est": 480_000,
                "turnout_rate": 350_000.0 / 450_000.0,
                "turnout_rate_cvap": 350_000.0 / 480_000.0,
                "active_registration_rate": 420_000.0 / 480_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "AK",
                "cvap_est": 220_000,
                "turnout_rate": 120_000.0 / 200_000.0,
                "turnout_rate_cvap": 120_000.0 / 220_000.0,
                "active_registration_rate": 180_000.0 / 220_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "cvap_est": 950_000,
                "turnout_rate": 600_000.0 / 900_000.0,
                "turnout_rate_cvap": 600_000.0 / 950_000.0,
                "active_registration_rate": 820_000.0 / 950_000.0,
            },
        ]
    )
    write_parquet_atomic(sr_df, data_dir / "processed" / "state_rates.parquet")


def _stage_synthetic_companions(data_dir: Path, extra_root: Path) -> None:
    """Write synthetic Tier A/B/C and extra_root companion Parquets covering all 8 marts."""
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
                    "vep": 48_000.0,
                    "vap": 52_000.0,
                    "total_ballots_counted": 28_500.0,
                    "highest_office_votes": 28_200.0,
                    "vep_turnout_rate": 0.59375,
                    "vap_turnout_rate": 0.54807,
                    "ineligible_felons_total": 1_500.0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "vep": 740_000.0,
                    "vap": 790_000.0,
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
        pd.DataFrame([{"election_year": 2024, "contest_name": "President"}]),
        t_a / "state_admin" / "admin_co" / "co_rla_contest_list.parquet",
        source_urls=["https://example.test/co_rla_c"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"election_year": 2024, "batch_id": "B1", "difference": 0},
                {"election_year": 2024, "batch_id": "B2", "difference": -2},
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
                    "disaster_number": "4800",
                    "is_tribal_noncounty_declaration": False,
                },
                # Tribal non-county declaration in AL (must NOT pollute AL 01001 county count!)
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2020": "01000",
                    "disaster_number": "4899",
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
                    "has_aiannh_overlap": True,
                    "aiannh_land_area_share": 0.18,
                    "aian_cvap_share": 0.09,
                    "aiannh_tract_cvap_share": 0.15,
                    "total_cvap_est": 210_000,
                    "aian_cvap_est": 18_900,
                    "aian_alone_or_combo_cvap_est": 24_000,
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


def test_build_all_8_marts_with_companions_parity_and_invariants(tmp_path: Path) -> None:
    """All 8 marts build cleanly, satisfy kill-list invariants, PII guard, and ODCS parity."""
    data_dir = tmp_path / "data"
    extra_root = tmp_path / "harvest_corpus"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)

    results = build_all_marts(data_dir, extra_roots=(extra_root,), tier="C")
    assert len(results) == 8
    assert set(results.keys()) == set(DATASET_SPECS.keys())

    proc_dir = (data_dir / "processed").resolve()
    for key, res in results.items():
        pq_path: Path = res["parquet_path"]
        rec_path: Path = res["receipt_path"]
        assert pq_path.is_file()
        assert rec_path.is_file()
        assert proc_dir not in pq_path.resolve().parents
        assert "companions_local/marts" in pq_path.as_posix()
        # Verify receipt & zero absolute host path leakage
        receipt = verify_parquet_receipt(pq_path)
        assert not any(str(u).startswith("/") for u in receipt["source_urls"])
        assert not any(str(k).startswith("/") for k in (receipt["raw_sha256"] or {}))
        # Verify PII guard + ODCS parity
        df = pd.read_parquet(pq_path)
        assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=key)
        contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[key])
        assert_odcs_arrow_parity(pq_path, contract)

    # Mart 1: UF VEP + MIT EPI + FEC + MEDSL Pres/Senate residual rates
    m1 = pd.read_parquet(results["mart_1_turnout_residual_votes"]["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert float(m1.loc[(2024, "AL"), "mit_epi_index"]) == pytest.approx(0.64)
    assert float(m1.loc[(2024, "AL"), "implied_eavs_fec_residual_rate"]) == pytest.approx(
        (28_000.0 - 27_720.0) / 28_000.0
    )
    assert float(m1.loc[(2024, "VA"), "medsl_pres_residual_vote_rate"]) == pytest.approx(0.01)
    assert float(m1.loc[(2024, "VA"), "medsl_senate_residual_vote_rate"]) == pytest.approx(0.02)

    # Mart 2: NV VIVID curing + USPS SPM ZCTA3->County weighted average + lost-votes caveat
    m2 = pd.read_parquet(results["mart_2_mail_rejection_lost_votes"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert bool(m2.loc[(2024, "51059"), "lost_votes_understate_caveat_flag"]) is True
    assert bool(m2.loc[(2024, "51059"), "usps_spm_bridged_flag"]) is True
    # 0.75 * 94.0 + 0.25 * 98.0 = 95.0
    assert float(m2.loc[(2024, "51059"), "usps_spm_on_time_pct"]) == pytest.approx(95.0)
    assert int(m2.loc[(2024, "51059"), "usps_spm_zcta3_count"]) == 2
    assert float(m2.loc[(2024, "32003"), "state_admin_mail_cured"]) == pytest.approx(6_000.0)
    assert str(m2.loc[(2024, "32003"), "state_admin_mail_source"]) == "nv_vivid"

    # Mart 3: Exact A12e (NOT A12d) separation + Expected-Churn Residualized Purge Detector
    m3 = pd.read_parquet(results["mart_3_list_maintenance_policy"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    al3 = m3.loc[(2024, "01001")]
    assert float(al3["eavs_remov_novote_a12e"]) == pytest.approx(600.0)
    assert float(al3["eavs_remov_convic_a12d"]) == pytest.approx(150.0)
    assert bool(al3["eavs_a12e_verified_not_a12d"]) is True
    assert float(al3["purge_vs_expected_churn_ratio"]) == pytest.approx(3.0)
    assert float(al3["excess_removals_above_churn"]) == pytest.approx(2_000.0)
    assert bool(al3["excess_purge_anomaly_flag"]) is True
    assert int(al3["jloffredo_ncsl_bill_count"]) == 12
    assert int(al3["legiscan_election_bills_count"]) == 25
    assert int(al3["openstates_election_bill_count"]) == 2

    va3 = m3.loc[(2024, "51059")]
    assert float(va3["purge_vs_expected_churn_ratio"]) == pytest.approx(1.25)
    assert bool(va3["excess_purge_anomaly_flag"]) is False
    # Incomplete churn components -> ratio & excess stay NaN
    assert pd.isna(m3.loc[(2024, "32003"), "purge_vs_expected_churn_ratio"])
    assert bool(m3.loc[(2024, "08031"), "eric_member_election_day"]) is True

    # Mart 4: PublicI + Registry + SPAE state/county + CES
    m4 = pd.read_parquet(results["mart_4_polling_access_voter_exp"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    va4 = m4.loc[(2024, "51059")]
    assert int(va4["registry_polling_site_count"]) == 3
    assert int(va4["registry_dropbox_count"]) == 1
    assert float(va4["spae_county_wait_mean_minutes"]) == pytest.approx(14.2)
    assert float(va4["ces_county_vv_turnout_rate"]) == pytest.approx(0.72)

    # Mart 5: Verified Voting + EAC + FedReg + CO RLA
    m5 = pd.read_parquet(results["mart_5_tech_audits_certification"]["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    co5 = m5.loc[(2024, "CO")]
    assert bool(co5["vv_has_rla"]) is True
    assert int(co5["eac_vvsg_2_0_systems_total"]) == 1
    assert int(co5["fedreg_eac_notice_count"]) == 1
    assert int(co5["state_rla_batches_or_precincts_audited"]) == 2
    assert float(co5["state_rla_total_abs_variance"]) == pytest.approx(2.0)

    # Mart 6: Mohr + HAVA + NOAA + OpenFEMA tribal 000 isolation
    m6 = pd.read_parquet(results["mart_6_governance_finance_shocks"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert float(m6.loc[(2024, "51059"), "mohr_total_expenditure"]) == pytest.approx(8_000_000.0)
    assert int(m6.loc[(2024, "51059"), "fema_disaster_count"]) == 1
    assert int(m6.loc[(2024, "51059"), "noaa_election_day_event_count"]) == 1
    # AL tribal 000 declaration sets state flag without creating a county disaster count!
    assert bool(m6.loc[(2024, "01001"), "fema_state_has_tribal_decl"]) is True
    assert pd.isna(m6.loc[(2024, "01001"), "fema_disaster_count"])

    # Mart 7: SVRA anchor (AL) vs ecological fallacy guard (VA) + Hur-Achen CPS + Tribal + TX SSVR
    m7 = pd.read_parquet(
        results["mart_7_equity_disability_tribal_litigation"]["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    al7 = m7.loc[(2024, "01001")]
    assert bool(al7["is_self_reported_race_state"]) is True
    assert bool(al7["ecological_fallacy_guard_flag"]) is False
    assert float(al7["svra_black_share"]) == pytest.approx(0.20)
    assert bool(al7["cps_hur_achen_raked_flag"]) is True
    assert float(al7["cps_raked_disability_turnout_gap"]) == pytest.approx(-0.10)
    assert bool(m7.loc[(2024, "51059"), "ecological_fallacy_guard_flag"]) is True
    assert bool(m7.loc[(2024, "02020"), "has_aiannh_overlap"]) is True
    assert float(m7.loc[(2024, "48453"), "tx_ssvr_share"]) == pytest.approx(0.21)
    assert any(
        "Hur & Achen" in c
        for c in DATASET_SPECS["mart_7_equity_disability_tribal_litigation"].caveats
    )

    # Mart 8: Manski bounds for split CD (exact_share < 0.50) + unsplit CD + Open CVR forensics
    m8 = pd.read_parquet(results["mart_8_cd_rollups_cvr_forensics"]["parquet_path"]).set_index(
        ["Year", "congress", "cd_geoid", "metric_name"]
    )
    # Split CD VA-08 (exact_share = 0.0 < 0.50): sharp Manski bounds, point_safe suppressed!
    va08 = m8.loc[(2024, 119, "5108", "mail_rejection_rate")]
    assert float(va08["exact_share"]) == pytest.approx(0.0)
    assert bool(va08["requires_manski_bounds"]) is True
    assert float(va08["cd_metric_lower"]) < float(va08["cd_metric_weighted_est"])
    assert float(va08["cd_metric_weighted_est"]) < float(va08["cd_metric_upper"])
    assert pd.isna(va08["cd_metric_point_safe"])

    # Unsplit CD AL-02 (exact_share = 1.0): exact point estimate preserved, bounds collapse
    al02 = m8.loc[(2024, 119, "0102", "mail_rejection_rate")]
    assert float(al02["exact_share"]) == pytest.approx(1.0)
    assert bool(al02["requires_manski_bounds"]) is False
    assert float(al02["cd_metric_lower"]) == pytest.approx(40.0 / 2_000.0)
    assert float(al02["cd_metric_upper"]) == pytest.approx(40.0 / 2_000.0)
    assert float(al02["cd_metric_point_safe"]) == pytest.approx(40.0 / 2_000.0)

    # CD118 also populated for AL-02
    assert (2024, 118, "0102", "mail_rejection_rate") in m8.index

    # AK-00 carries AK CVR residual & RCV exhaustion forensics loaded from extra_root!
    ak00 = m8.loc[(2024, 119, "0200", "mail_rejection_rate")]
    assert bool(ak00["has_cvr_forensics"]) is True
    assert float(ak00["cvr_residual_vote_rate"]) == pytest.approx(0.02)
    assert float(ak00["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.04)

    # NV-01 carries Clark NV county-bridged CVR forensics (50% land share allocation -> same rate)
    nv01 = m8.loc[(2024, 119, "3201", "mail_rejection_rate")]
    assert bool(nv01["has_cvr_forensics"]) is True
    assert float(nv01["cvr_residual_vote_rate"]) == pytest.approx(0.02)

    # TX-37 mail_rejection_rate skipped cleanly due to upstream N>D anomaly, while purge_rate ran!
    assert (2024, 119, "4837", "mail_rejection_rate") not in m8.index
    assert (2024, 119, "4837", "purge_rate") in m8.index


def test_all_8_marts_graceful_core_only_auto_tier_and_processed_guard(tmp_path: Path) -> None:
    """Marts build gracefully with zero companions, route pure Tier A, and block data/processed/."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)

    results = build_all_marts(data_dir, tier="auto")
    assert len(results) == 8
    for key, res in results.items():
        assert res["tier"] == "A", f"Expected pure Tier A for core-only {key}"
        assert "enriched/companions/marts/" in res["parquet_path"].as_posix()
        assert verify_parquet_receipt(res["parquet_path"])["tier"] == "A"

    with pytest.raises(ValueError, match="data/processed"):
        build_mart_1_turnout_residual_votes(data_dir, out_dir=data_dir / "processed" / "marts")


def test_emit_and_verify_catalog_odcs_contracts_skips_raw_and_checks_tiers(tmp_path: Path) -> None:
    """Catalog ODCS emitter skips raw/**, enforces Arrow parity, and catches schema drift."""
    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)
    build_all_marts(data_dir, extra_roots=(extra_root,), tier="C")

    # Stage Bucket 1 raw files (including a raw Parquet!) that must NEVER receive ODCS contracts.
    raw_pq = data_dir / "raw" / "timeseries" / "2.0" / "raw_dump.parquet"
    write_parquet_atomic(pd.DataFrame({"x": [1]}), raw_pq)
    ext_raw_pq = data_dir / "external" / "usda_ers" / "raw" / "raw_ers.parquet"
    write_parquet_atomic(pd.DataFrame({"x": [1]}), ext_raw_pq)
    # Stage internal diagnostic sentinel table
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ["2024:AL:0100100000"],
                "reg_rej": pd.Series([-99], dtype=pd.ArrowDtype(pa.int8())),
            }
        ),
        data_dir / "cleaned" / "timeseries_sentinels.parquet",
    )

    emitted = emit_catalog_odcs_contracts(data_dir)
    manifest = emitted["manifest"]
    manifest_path: Path = emitted["manifest_path"]
    assert manifest["apiVersion"] == ODCS_API_VERSION
    assert manifest_path.is_file()
    assert "processed" not in manifest_path.relative_to(data_dir).parts
    if os.name == "posix":
        assert (os.stat(manifest_path).st_mode & 0o444) == 0o444

    rels = {entry["parquet_rel_path"] for entry in manifest["contracts"]}
    assert "cleaned/timeseries.parquet" in rels
    assert "processed/state_rates.parquet" in rels
    assert "enriched/companions_local/marts/mart_3_list_maintenance_policy.parquet" in rels
    # Bucket 1 strict exclusion: zero raw/ or external/**/raw/ paths!
    assert not any(r.startswith("raw/") or "/raw/" in r for r in rels)

    by_rel = {entry["parquet_rel_path"]: entry for entry in manifest["contracts"]}
    assert by_rel["cleaned/timeseries_sentinels.parquet"]["visibility"] == "internal"
    assert by_rel["cleaned/timeseries.parquet"]["origin"] == "rule"
    assert (
        by_rel["external/companions/benchmarks/uf_vep/uf_vep_turnout.parquet"]["origin"]
        == "publisher"
    )

    # Full catalog parity verification succeeds 100%
    report = assert_catalog_odcs_parity(data_dir)
    assert report["ok"] is True
    assert report["verified_count"] == manifest["contract_count"]

    # Tier-scoped emission (core + tier_a only) excludes tier_b and tier_c
    scoped_dir = tmp_path / "odcs_core_a"
    scoped = emit_catalog_odcs_contracts(
        data_dir, out_dir=scoped_dir, include_tiers=("core", "tier_a")
    )
    scoped_tiers = {e["manifest_tier"] for e in scoped["manifest"]["contracts"]}
    assert scoped_tiers == {"core", "tier_a"}
    assert assert_catalog_odcs_parity(data_dir, odcs_dir=scoped_dir)["ok"] is True

    # Schema drift on disk is detected immediately and fails closed!
    drifted = data_dir / "processed" / "state_rates.parquet"
    write_parquet_atomic(pd.DataFrame({"Year": [2024], "State_Abbr": ["AL"]}), drifted)
    bad_report = verify_catalog_odcs_parity(data_dir)
    assert bad_report["ok"] is False
    assert "processed/state_rates.parquet" in bad_report["parity_errors"]
    with pytest.raises(ValueError, match="Catalog ODCS Arrow parity failure"):
        assert_catalog_odcs_parity(data_dir)

    # Guard against emitting into data/processed/
    with pytest.raises(ValueError, match="data/processed"):
        emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "processed" / "odcs")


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
    write_parquet_atomic(pd.DataFrame({"Year": [2024]}), data_dir / "enriched" / "enr_eavs.parquet")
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
        "enriched/enr_eavs.parquet",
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


def test_pipeline_extended_cli_flags_and_end_to_end_mart_odcs_wiring(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pipeline parser & runner wire Tier B/C receipt verification, 8 marts, and ODCS cleanly."""
    parser = eavs_pipeline.build_parser()
    parsed = parser.parse_args(
        [
            "--with-api-connectors",
            "--with-local-connectors",
            "--build-marts",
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
    assert parsed.build_marts is True
    assert parsed.emit_odcs is True
    assert parsed.extra_companion_roots == [tmp_path / "r1", tmp_path / "r2"]

    with pytest.raises(SystemExit) as exc:
        eavs_pipeline.main(["--core-only", "--build-marts"])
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
        eavs_export_tableau,
        eavs_modules,
    ):
        monkeypatch.setattr(mod, "main", lambda argv=None: None)
    monkeypatch.setattr(eavs_pipeline, "PROJ_ROOT", tmp_path)

    executed = eavs_pipeline.run_pipeline(
        with_connectors=False,
        with_api_connectors=True,
        with_local_connectors=True,
        build_marts=True,
        emit_odcs=True,
        extra_companion_roots=(extra_root,),
        skip_downloads=True,
        data_dir=data_dir,
    )
    assert "companions.tier_b" in executed
    assert "companions.tier_c" in executed
    assert "companions.marts" in executed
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


def test_companion_registry_completeness_and_new_cli_help_zero_warnings() -> None:
    """COMPANION_REGISTRY covers 100% of companion modules and new CLIs exit 0 cleanly."""
    repo_root = Path(__file__).resolve().parents[1]
    comp_root = repo_root / "companions"
    disk_modules = sorted(
        p.relative_to(repo_root).with_suffix("").as_posix().replace("/", ".")
        for p in comp_root.rglob("*.py")
        if not p.name.startswith("_") and p.name not in {"common.py", "odcs.py"}
    )
    reg_modules = [entry.module for entry in COMPANION_REGISTRY]
    assert len(reg_modules) == len(set(reg_modules)), "Duplicate module in COMPANION_REGISTRY"
    assert sorted(reg_modules) == disk_modules

    by_tier = companions_by_tier()
    assert set(by_tier.keys()) == {"A", "B", "C"}
    assert sum(len(v) for v in by_tier.values()) == len(COMPANION_REGISTRY)
    assert len(list_companion_modules(tier="B")) >= 8
    assert any(e.module == "companions.mart" for e in by_tier["C"])

    for target in ("companions.mart", "companions.odcs"):
        proc = subprocess.run(
            [sys.executable, "-W", "error", "-m", target, "--help"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"{target} --help failed:\n{proc.stderr}"
        assert proc.stderr == "", f"Unexpected stderr for {target}:\n{proc.stderr}"
        assert "usage:" in proc.stdout.lower()


# ---------------------------------------------------------------------------
# R4 Blind Review Regression Tests (P0-1 .. P2-3)
# ---------------------------------------------------------------------------


def _stage_minimal_counties(
    data_dir: Path,
    rows: list[dict[str, object]],
) -> None:
    """Write a minimal Core EAVS timeseries + bitemporal geo bridge for targeted unit tests."""
    ts_rows: list[dict[str, object]] = []
    br_rows: list[dict[str, object]] = []
    sr_rows: list[dict[str, object]] = []
    seen_states: set[tuple[int, str]] = set()
    for i, r in enumerate(rows):
        yr = int(r.get("Year", 2024))
        st = str(r["State_Abbr"])
        c22 = str(r["county_fips_2022"])
        c20 = str(r.get("county_fips_2020", c22))
        fips = str(r.get("FIPSCode", f"{c22}{i:05d}"))
        row_id = f"{yr}:{st}:{fips}"
        ts_rows.append(
            {
                "eavs_row_id": row_id,
                "Year": yr,
                "State_Abbr": st,
                "FIPSCode": fips,
                "Jurisdiction_Name": str(r.get("Jurisdiction_Name", f"JUR_{i}")),
                "county_fips": c22,
                "turnout_tot": float(r.get("turnout_tot", 10_000.0)),
                "regist_tot": float(r.get("regist_tot", 15_000.0)),
                "regist_actv": float(r.get("regist_actv", 14_000.0)),
                "regist_inctv": float(r.get("regist_inctv", 1_000.0)),
                "mail_trans_tot": float(r.get("mail_trans_tot", 2_000.0)),
                "mail_ret": float(r.get("mail_ret", 1_000.0)),
                "mail_count": float(r.get("mail_count", 980.0)),
                "mail_rej_tot": int(r.get("mail_rej_tot", 20)),
                "mail_cure_tot": float(r.get("mail_cure_tot", 10.0)),
                "mail_cure_count": float(r.get("mail_cure_count", 6.0)),
                "mail_cure_rej": float(r.get("mail_cure_rej", 4.0)),
                "prov_tot": float(r.get("prov_tot", 100.0)),
                "prov_rej": float(r.get("prov_rej", 10.0)),
                "remov_tot": float(r.get("remov_tot", 500.0)),
                "remov_moved": float(r.get("remov_moved", 200.0)),
                "remov_death": float(r.get("remov_death", 100.0)),
                "remov_convic": float(r.get("remov_convic", 20.0)),
                "remov_novote": int(r.get("remov_novote", 80)),
                "confnotc_tot": float(r.get("confnotc_tot", 400.0)),
                "dropbox_tot": float(r.get("dropbox_tot", 2.0)),
                "mail_ret_dropbox_tot": float(r.get("mail_ret_dropbox_tot", 300.0)),
                "pworker_tot": float(r.get("pworker_tot", 50.0)),
                "pworker_new": float(r.get("pworker_new", 10.0)),
                "drenovvpat_use": float(r.get("drenovvpat_use", 0.0)),
                "epb_use": float(r.get("epb_use", 1.0)),
            }
        )
        br_rows.append(
            {
                "eavs_row_id": row_id,
                "Year": yr,
                "State_Abbr": st,
                "FIPSCode": fips,
                "county_fips_2022": c22,
                "county_fips_2020": c20,
                "canonical_geo_id": c22,
            }
        )
        if (yr, st) not in seen_states:
            seen_states.add((yr, st))
            sr_rows.append(
                {
                    "Year": yr,
                    "State_Abbr": st,
                    "cvap_est": 20_000,
                    "turnout_rate": 0.65,
                    "turnout_rate_cvap": 0.50,
                    "active_registration_rate": 0.70,
                }
            )
    write_parquet_atomic(pd.DataFrame(ts_rows), data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(pd.DataFrame(br_rows), data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    write_parquet_atomic(pd.DataFrame(sr_rows), data_dir / "processed" / "state_rates.parquet")


def test_r4_p0_1_load_first_priority_and_openfema_pre_election_max(tmp_path: Path) -> None:
    """P0-1: load_first honors pattern priority over fallback name; OpenFEMA uses max dr_count."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "CA", "county_fips_2022": "06001"},
            {"State_Abbr": "AL", "county_fips_2022": "01001"},
        ],
    )
    t_a = data_dir / "external" / "companions"

    # Pattern priority: covi_values_*.parquet MUST beat alphabetically later covi_master_*.parquet!
    write_parquet_with_receipt(
        pd.DataFrame([{"Year": 2024, "State_Abbr": "CA", "final_covi": -1.4, "final_rank": 3.0}]),
        t_a / "policy" / "covi" / "covi_values_1996_2024.parquet",
        source_urls=["https://example.test/covi_values"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame([{"Year": 2024, "State_Abbr": "CA", "other_indicator": 999.0}]),
        t_a / "policy" / "covi" / "covi_master_indicators.parquet",
        source_urls=["https://example.test/covi_master"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Pattern priority: hall_ca_vbm_adoption*.parquet MUST beat hall_vbm_panel*.parquet!
    write_parquet_with_receipt(
        pd.DataFrame([{"county_fips_2022": "06001", "vca_first_year": 2018}]),
        t_a / "governance" / "hall_vbm" / "hall_ca_vbm_adoption_county.parquet",
        source_urls=["https://example.test/hall_ca"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame([{"county_fips_2022": "06001", "unrelated_col": 1}]),
        t_a / "governance" / "hall_vbm" / "hall_vbm_panel.parquet",
        source_urls=["https://example.test/hall_panel"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # OpenFEMA enriched pre-election table: 3 municipality rows in CA 06001 with dr_count=2
    # MUST take max=2 (NOT sum=6!) and preserve state_has_tribal_noncounty_declaration!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "dr_count": 2,
                    "has_pre_election_dr": True,
                    "state_has_tribal_noncounty_declaration": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "dr_count": 2,
                    "has_pre_election_dr": True,
                    "state_has_tribal_noncounty_declaration": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "dr_count": 1,
                    "has_pre_election_dr": True,
                    "state_has_tribal_noncounty_declaration": True,
                },
            ]
        ),
        data_dir / "enriched" / "openfema_pre_election_2024.parquet",
        source_urls=["https://example.test/openfema_pre"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    m3_res = build_mart_3_list_maintenance_policy(data_dir)
    m3 = pd.read_parquet(m3_res["parquet_path"]).set_index(["Year", "county_fips_2022"])
    assert float(m3.loc[(2024, "06001"), "covi_final_score"]) == pytest.approx(-1.4)
    assert float(m3.loc[(2024, "06001"), "covi_final_rank"]) == pytest.approx(3.0)

    m6_res = build_mart_6_governance_finance_shocks(data_dir)
    m6 = pd.read_parquet(m6_res["parquet_path"]).set_index(["Year", "county_fips_2022"])
    assert int(m6.loc[(2024, "06001"), "hall_vca_first_year"]) == 2018
    assert bool(m6.loc[(2024, "06001"), "hall_vbm_adopted_flag"]) is True
    assert int(m6.loc[(2024, "06001"), "fema_disaster_count"]) == 2
    assert bool(m6.loc[(2024, "06001"), "fema_has_pre_election_dr"]) is True
    assert bool(m6.loc[(2024, "06001"), "fema_state_has_tribal_decl"]) is True


def test_r4_p0_2_ut_nvra_filter_and_nj_routing_to_mart_2(tmp_path: Path) -> None:
    """P0-2: UT NVRA counts only voters_removed; NJ rejected ballots route to Mart 2, NOT Mart 3."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "UT", "county_fips_2022": "49035"},
            {"State_Abbr": "NJ", "county_fips_2022": "34013"},
        ],
    )
    t_a = data_dir / "external" / "companions"
    t_c = data_dir / "external" / "companions_local"

    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "49035",
                    "record_category": "voters_removed",
                    "record_count": 400,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "49035",
                    "record_category": "confirmations_sent",
                    "record_count": 9_000,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "49035",
                    "record_category": "confirmations_received",
                    "record_count": 3_000,
                },
            ]
        ),
        t_a / "state_admin" / "mail_ut" / "ut_nvra_monthly_county.parquet",
        source_urls=["https://example.test/ut_nvra"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "34013",
                    "election_type": "General",
                    "vbm_ballots_issued": 5_000,
                    "vbm_received_svrs": 4_000,
                    "vbm_ballots_tallied": 3_850,
                    "ballots_rejected": 150,
                }
            ]
        ),
        t_c / "pdf_ingest" / "nj_periodic_nvra_county.parquet",
        source_urls=["https://example.test/nj_pdf"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m3 = pd.read_parquet(build_mart_3_list_maintenance_policy(data_dir)["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert float(m3.loc[(2024, "49035"), "state_nvra_removals_total"]) == pytest.approx(400.0)
    assert str(m3.loc[(2024, "49035"), "state_nvra_geo_level"]) == "county"
    # NJ rejected cast ballots must NEVER bleed into Mart 3 NVRA voter-roll removals!
    assert pd.isna(m3.loc[(2024, "34013"), "state_nvra_removals_total"])

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_sent"]) == pytest.approx(5_000.0)
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_returned"]) == pytest.approx(4_000.0)
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_accepted"]) == pytest.approx(3_850.0)
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_rejected"]) == pytest.approx(150.0)
    assert str(m2.loc[(2024, "34013"), "state_admin_mail_source"]) == "nj_periodic_pdf"


def test_r4_p0_3_real_wave_filenames_and_columns(tmp_path: Path) -> None:
    """P0-3: Real Wave 1-3 filenames/columns work across Marts 1, 2, 5, and 8."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "CA", "county_fips_2022": "06037"},
            {"State_Abbr": "WI", "county_fips_2022": "55079"},
            {"State_Abbr": "NY", "county_fips_2022": "36061"},
            {"State_Abbr": "NY", "county_fips_2022": "36047"},
        ],
    )
    t_a = data_dir / "external" / "companions"
    t_c = data_dir / "external" / "companions_local"

    # Mart 1: real MEDSL county column `total_pres_votes`
    write_parquet_with_receipt(
        pd.DataFrame([{"Year": 2024, "State_Abbr": "CA", "total_pres_votes": 9_500.0}]),
        data_dir / "enriched" / "eavs_medsl_presidential.parquet",
        source_urls=["https://example.test/medsl_county"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Mart 2: real CA filename `ca_votecal_vbm_rejections.parquet` + WI latest as_of_date snapshot
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "06037",
                    "election_label": "2024 General",
                    "vbm_issued": 10_000,
                    "vbm_returned": 8_000,
                    "vbm_accepted": 7_680,
                    "vbm_rejected": 320,
                }
            ]
        ),
        t_a / "state_admin" / "mail_ca" / "ca_votecal_vbm_rejections.parquet",
        source_urls=["https://example.test/ca_vbm"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Statewide summary row (must be excluded!)
                {
                    "election_label": "2024_11_general",
                    "as_of_date": "2024-11-05",
                    "county_fips_2022": "55079",
                    "is_statewide_total": True,
                    "applications_total": 999_999,
                    "ballots_sent": 999_999,
                    "ballots_returned": 999_999,
                },
                # Earlier daily snapshot (must be superseded by 2024-11-05!)
                {
                    "election_label": "2024_11_general",
                    "as_of_date": "2024-11-01",
                    "county_fips_2022": "55079",
                    "is_statewide_total": False,
                    "ballots_sent": 1_500,
                    "ballots_returned": 1_200,
                },
                # Latest daily snapshot
                {
                    "election_label": "2024_11_general",
                    "as_of_date": "2024-11-05",
                    "county_fips_2022": "55079",
                    "is_statewide_total": False,
                    "ballots_sent": 2_200,
                    "ballots_returned": 2_000,
                },
            ]
        ),
        t_a / "state_admin" / "admin_wi" / "wi_absentee_2024_county.parquet",
        source_urls=["https://example.test/wi_abs"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Mart 8: CD119 crosswalk for NY-12 (36061) & NY-09 (36047) + NYC CVR real columns
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid_119": "3612",
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "cd_geoid_119": "3609",
                    "State_Abbr": "NY",
                    "county_fips_2022": "36047",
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
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "ballots_cast": 100_000,
                    "undervotes": 1_000,
                    "overvotes": 500,
                    "residual_votes": 1_500,
                    "rcv_exhausted_ballots": 7_500,
                }
            ]
        ),
        t_c / "cvr" / "nyc" / "nyc_rcv_cvr_exhaustion.parquet",
        source_urls=["https://example.test/nyc_rcv"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36047",
                    "ballots_cast": 200_000,
                    "explicit_undervotes": 3_000,
                    "explicit_overvotes": 1_000,
                    "residual_votes": 4_000,
                }
            ]
        ),
        t_c / "cvr" / "nyc" / "nyc_edlevel_residual_votes.parquet",
        source_urls=["https://example.test/nyc_ed"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m1 = pd.read_parquet(build_mart_1_turnout_residual_votes(data_dir)["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert float(m1.loc[(2024, "CA"), "medsl_county_pres_total_votes"]) == pytest.approx(9_500.0)

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m2.loc[(2024, "06037"), "state_admin_mail_rejected"]) == pytest.approx(320.0)
    assert str(m2.loc[(2024, "06037"), "state_admin_mail_source"]) == "ca_votecal"
    # WI keeps ONLY latest 2024-11-05 non-statewide snapshot (2200 sent, 2000 returned)!
    assert float(m2.loc[(2024, "55079"), "state_admin_mail_sent"]) == pytest.approx(2_200.0)
    assert float(m2.loc[(2024, "55079"), "state_admin_mail_returned"]) == pytest.approx(2_000.0)

    m8 = pd.read_parquet(build_mart_8_cd_rollups_cvr_forensics(data_dir)["parquet_path"]).set_index(
        ["Year", "congress", "cd_geoid", "metric_name"]
    )
    ny12 = m8.loc[(2024, 119, "3612", "mail_rejection_rate")]
    assert float(ny12["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.075)
    assert float(ny12["cvr_residual_vote_rate"]) == pytest.approx(0.015)
    ny09 = m8.loc[(2024, 119, "3609", "mail_rejection_rate")]
    assert int(ny09["cvr_undervotes"]) == 3_000
    assert int(ny09["cvr_overvotes"]) == 1_000
    assert float(ny09["cvr_residual_vote_rate"]) == pytest.approx(0.020)


def test_r4_p0_4_svra_summary_exclusion_al_monthly_and_pdf_precedence(tmp_path: Path) -> None:
    """P0-4: SVRA excludes 'Total'/'All' summary rows; AL county_ballots_cast never shadows race."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "AL", "county_fips_2022": "01001"},
            {"State_Abbr": "AL", "county_fips_2022": "01003"},
            {"State_Abbr": "SC", "county_fips_2022": "45079"},
        ],
    )
    t_a = data_dir / "external" / "companions"
    t_c = data_dir / "external" / "companions_local"

    # SC long-format race table containing a "Total" summary row that must be excluded!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "45079",
                    "race_group": "Black",
                    "registered_voters": 400,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "45079",
                    "race_group": "White",
                    "registered_voters": 600,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "45079",
                    "race_group": "Total",
                    "registered_voters": 1_000,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "45079",
                    "race_group": "All Races",
                    "registered_voters": 1_000,
                },
            ]
        ),
        t_a / "state_admin" / "race_sc" / "sc_vr_race_demographics.parquet",
        source_urls=["https://example.test/sc_demo"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # AL monthly table: active + inactive + total across 2 report_months
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Earlier month (must be superseded by 2024-11!)
                {
                    "Year": 2024,
                    "report_month": "2024-09",
                    "county_fips_2022": "01001",
                    "registration_status": "total",
                    "race_group": "Black",
                    "voter_count": 100,
                },
                {
                    "Year": 2024,
                    "report_month": "2024-09",
                    "county_fips_2022": "01001",
                    "registration_status": "total",
                    "race_group": "White",
                    "voter_count": 900,
                },
                # Latest month: active + inactive + total + Total race summary row
                {
                    "Year": 2024,
                    "report_month": "2024-11",
                    "county_fips_2022": "01001",
                    "registration_status": "active",
                    "race_group": "Black",
                    "voter_count": 250,
                },
                {
                    "Year": 2024,
                    "report_month": "2024-11",
                    "county_fips_2022": "01001",
                    "registration_status": "total",
                    "race_group": "Black",
                    "voter_count": 300,
                },
                {
                    "Year": 2024,
                    "report_month": "2024-11",
                    "county_fips_2022": "01001",
                    "registration_status": "total",
                    "race_group": "White",
                    "voter_count": 700,
                },
                {
                    "Year": 2024,
                    "report_month": "2024-11",
                    "county_fips_2022": "01001",
                    "registration_status": "total",
                    "race_group": "Grand Total",
                    "voter_count": 1_000,
                },
            ]
        ),
        t_a / "state_admin" / "race_al" / "al_vr_race_monthly.parquet",
        source_urls=["https://example.test/al_vr"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # AL PDF: county_ballots_cast (NULL race) for 01001 MUST NOT shadow al_vr_race_monthly!
    # participation_by_race for 01003 SHOULD populate cleanly.
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "01001",
                    "report_type": "county_ballots_cast",
                    "total_ballots_cast": 25_000.0,
                    "race_black": float("nan"),
                    "race_white": float("nan"),
                    "race_hispanic": float("nan"),
                    "race_asian": float("nan"),
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "01003",
                    "report_type": "participation_by_race",
                    "total_ballots_cast": 1_000.0,
                    "race_black": 150.0,
                    "race_white": 800.0,
                    "race_hispanic": 30.0,
                    "race_asian": 20.0,
                },
            ]
        ),
        t_c / "pdf_ingest" / "al_race_turnout_county.parquet",
        source_urls=["https://example.test/al_pdf"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # SC excludes "Total" & "All Races": Black = 400/1000 = 0.40 (NOT 400/3000!)
    assert float(m7.loc[(2024, "45079"), "svra_black_share"]) == pytest.approx(0.40)
    assert float(m7.loc[(2024, "45079"), "svra_white_share"]) == pytest.approx(0.60)
    # AL 01001 keeps al_vr_race_monthly latest total (0.30 Black, 0.70 White), NOT NULL from PDF!
    assert str(m7.loc[(2024, "01001"), "svra_source"]) == "al_vr_race"
    assert float(m7.loc[(2024, "01001"), "svra_black_share"]) == pytest.approx(0.30)
    assert float(m7.loc[(2024, "01001"), "svra_white_share"]) == pytest.approx(0.70)
    # AL 01003 gets participation_by_race from PDF!
    assert str(m7.loc[(2024, "01003"), "svra_source"]) == "al_race_pdf"
    assert float(m7.loc[(2024, "01003"), "svra_black_share"]) == pytest.approx(0.15)


def test_r4_p1_1_ct_bitemporal_2020_to_2022_mart6_and_mart8(tmp_path: Path) -> None:
    """P1-1: CT Planning Region spanning 2 legacy 2020 counties preserves BOTH in Mart 6 & 8."""
    data_dir = tmp_path / "data"
    # Two CT towns in the SAME 2022 Planning Region (09110 Capitol) from TWO 2020 counties:
    # Town A: county_fips_2020 = 09003 (Hartford), mail_ret=1000, mail_rej=10 (1%)
    # Town B: county_fips_2020 = 09013 (Tolland), mail_ret=500, mail_rej=25 (5%)
    _stage_minimal_counties(
        data_dir,
        [
            {
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "FIPSCode": "0900337000",
                "mail_ret": 1_000.0,
                "mail_rej_tot": 10,
            },
            {
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "county_fips_2020": "09013",
                "FIPSCode": "0901376500",
                "mail_ret": 500.0,
                "mail_rej_tot": 25,
            },
        ],
    )
    t_a = data_dir / "external" / "companions"
    t_c = data_dir / "external" / "companions_local"

    # FEMA & NOAA hit ONLY 09013 (the second 2020 county in 09110, which f20_vals[0] would drop!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2020": "09013",
                    "disaster_number": "4810",
                    "is_tribal_noncounty_declaration": False,
                }
            ]
        ),
        data_dir / "external" / "openfema_disasters.parquet",
        source_urls=["https://example.test/ct_fema"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2020": "09013",
                    "storm_event_count": 3,
                    "election_day_event_count": 1,
                    "severe_storm_event_count": 2,
                    "damage_property_usd": 75_000.0,
                }
            ]
        ),
        t_c / "shocks_polls" / "noaa_storms" / "noaa_storm_shocks_county.parquet",
        source_urls=["https://example.test/ct_noaa"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # CD118 crosswalk on legacy 2020 counties: 09003 -> 0901, 09013 -> 0902
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 118,
                    "cd_geoid": "0901",
                    "State_Abbr": "CT",
                    "county_fips_2020": "09003",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 118,
                    "cd_geoid": "0902",
                    "State_Abbr": "CT",
                    "county_fips_2020": "09013",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
            ]
        ),
        t_a / "crosswalks" / "cd_sld_manski" / "rel2020_cd118_county_2020.parquet",
        source_urls=["https://example.test/ct_cd118"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert int(m6.loc[(2024, "09110"), "fema_disaster_count"]) == 1
    assert int(m6.loc[(2024, "09110"), "noaa_storm_event_count"]) == 3

    m8 = pd.read_parquet(build_mart_8_cd_rollups_cvr_forensics(data_dir)["parquet_path"]).set_index(
        ["Year", "congress", "cd_geoid", "metric_name"]
    )
    # BOTH CT CDs present with their exact legacy-county mail rejection rates (1% vs 5%)!
    assert float(m8.loc[(2024, 118, "0901", "mail_rejection_rate"), "cd_metric_point_safe"]) == (
        pytest.approx(0.01)
    )
    assert float(m8.loc[(2024, 118, "0902", "mail_rejection_rate"), "cd_metric_point_safe"]) == (
        pytest.approx(0.05)
    )


def test_r4_p1_2_ut_mail_formula_and_primary_vs_general_dedup(tmp_path: Path) -> None:
    """P1-2: UT uses not_cured+non_curable (not sig_not_match); Primary+General never double."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "UT", "county_fips_2022": "49035"},
            {"State_Abbr": "FL", "county_fips_2022": "12086"},
            {"State_Abbr": "PA", "county_fips_2022": "42101"},
            {"State_Abbr": "WA", "county_fips_2022": "53033"},
        ],
    )
    t_a = data_dir / "external" / "companions"
    t_c = data_dir / "external" / "companions_local"

    # UT master with Primary + General rows and sig_not_match != rejected!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "49035",
                    "election_code": "2024PE",
                    "counted_mail_dropbox": 100_000,
                    "sig_not_match": 500,
                    "total_challenged_ballots": 600,
                    "total_not_cured": 200,
                    "total_rejected_non_curable": 50,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "49035",
                    "election_code": "2024GE",
                    "counted_mail_dropbox": 250_000,
                    "sig_not_match": 100,
                    "total_challenged_ballots": 120,
                    "total_not_cured": 30,
                    "total_rejected_non_curable": 15,
                },
            ]
        ),
        t_a / "state_admin" / "mail_ut" / "ut_master_aggregated.parquet",
        source_urls=["https://example.test/ut_master"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # PA DOS Primary + General
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "42101",
                    "election_type": "Primary",
                    "total_ballots": 10_000,
                    "returned_ballots": 8_000,
                    "recorded_ballots": 7_900,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "42101",
                    "election_type": "General",
                    "total_ballots": 50_000,
                    "returned_ballots": 45_000,
                    "recorded_ballots": 44_700,
                },
            ]
        ),
        t_a / "state_admin" / "mail_pa" / "pa_dos_mail_summary_county.parquet",
        source_urls=["https://example.test/pa_mail"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # WA SOS reconciliation Primary + General
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "53033",
                    "election_label": "2024 Primary",
                    "ballots_received_total": 30_000,
                    "ballots_counted_total": 29_500,
                    "ballots_rejected_total": 500,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "53033",
                    "election_label": "2024 General",
                    "ballots_received_total": 100_000,
                    "ballots_counted_total": 99_200,
                    "ballots_rejected_total": 800,
                },
            ]
        ),
        t_a / "state_admin" / "race_wa" / "wa_sos_reconciliation.parquet",
        source_urls=["https://example.test/wa_rec"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # FL PDF drop boxes Primary + General (must NOT double-count!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "12086",
                    "election_type": "Primary",
                    "has_drop_box": True,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "12086",
                    "election_type": "General",
                    "has_drop_box": True,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "12086",
                    "election_type": "General",
                    "has_drop_box": True,
                },
            ]
        ),
        t_c / "pdf_ingest" / "fl_ev_dropbox_locations.parquet",
        source_urls=["https://example.test/fl_db"],
        entity_grain="public_facility",
        tier="C",
    )

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # UT: General only -> rejected = 30 + 15 = 45 (NOT 100!), cured = 120 - 30 = 90!
    assert float(m2.loc[(2024, "49035"), "state_admin_mail_accepted"]) == pytest.approx(250_000.0)
    assert float(m2.loc[(2024, "49035"), "state_admin_mail_rejected"]) == pytest.approx(45.0)
    assert float(m2.loc[(2024, "49035"), "state_admin_mail_cured"]) == pytest.approx(90.0)
    # PA & WA: General only!
    assert float(m2.loc[(2024, "42101"), "state_admin_mail_sent"]) == pytest.approx(50_000.0)
    assert float(m2.loc[(2024, "42101"), "state_admin_mail_returned"]) == pytest.approx(45_000.0)
    assert float(m2.loc[(2024, "42101"), "state_admin_mail_accepted"]) == pytest.approx(44_700.0)
    assert float(m2.loc[(2024, "53033"), "state_admin_mail_rejected"]) == pytest.approx(800.0)

    m4 = pd.read_parquet(build_mart_4_polling_access_voter_exp(data_dir)["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert int(m4.loc[(2024, "12086"), "pdf_dropbox_site_count"]) == 2


def test_r4_p1_3_ky_statewide_nvra_no_county_broadcast(tmp_path: Path) -> None:
    """P1-3: KY statewide NVRA populates state_nvra_removals_statewide, NOT county total."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "KY", "county_fips_2022": "21001"},
            {"State_Abbr": "KY", "county_fips_2022": "21003"},
        ],
    )
    t_a = data_dir / "external" / "companions"
    write_parquet_with_receipt(
        pd.DataFrame([{"report_year": 2024, "State_Abbr": "KY", "total_removals": 50_000.0}]),
        t_a / "state_admin" / "admin_ky" / "ky_removals_monthly.parquet",
        source_urls=["https://example.test/ky_vr"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    m3 = pd.read_parquet(build_mart_3_list_maintenance_policy(data_dir)["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    for fips in ("21001", "21003"):
        assert pd.isna(m3.loc[(2024, fips), "state_nvra_removals_total"])
        assert float(m3.loc[(2024, fips), "state_nvra_removals_statewide"]) == pytest.approx(
            50_000.0
        )
        assert str(m3.loc[(2024, fips), "state_nvra_geo_level"]) == "state"


def test_r4_p2_1_odcs_verify_only_honors_manifest_include_tiers(tmp_path: Path) -> None:
    """P2-1: `companions.odcs --verify-only` honors manifest['include_tiers'] when --tiers unset."""
    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)
    odcs_dir = tmp_path / "odcs_core_a"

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


def test_r4_p2_2_pipeline_build_marts_without_local_isolates_tier_c(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P2-2: --build-marts without --with-local-connectors never sweeps companions_local/."""
    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)

    for mod in (
        eavs_download,
        eavs_clean_timeseries,
        eavs_cvap,
        eavs_geo_bridge,
        eavs_policy_survey,
        eavs_aggregate,
        eavs_export_tableau,
        eavs_modules,
    ):
        monkeypatch.setattr(mod, "main", lambda argv=None: None)
    monkeypatch.setattr(eavs_pipeline, "PROJ_ROOT", tmp_path)

    eavs_pipeline.run_pipeline(
        with_connectors=False,
        with_api_connectors=False,
        with_local_connectors=False,
        build_marts=True,
        emit_odcs=False,
        skip_downloads=True,
        data_dir=data_dir,
    )

    manifest = json.loads((data_dir / "processed" / "build_manifest.json").read_text("utf-8"))
    assert manifest["manifest_tiers"] == ["core", "tier_a"]
    out_names = {entry["name"] for entry in manifest["outputs"]}
    assert not any("companions_local" in name for name in out_names)
    assert not any("companions_api" in name for name in out_names)
    assert "enriched/companions/marts/mart_3_list_maintenance_policy.parquet" in out_names
    # Mart 3 must NOT have attached Tier C expected_churn when Tier C is disabled!
    m3_path = (
        data_dir / "enriched" / "companions" / "marts" / "mart_3_list_maintenance_policy.parquet"
    )
    m3_rec = verify_parquet_receipt(m3_path)
    assert m3_rec["tier"] == "A"
    assert "expected_churn" not in m3_rec["extra_meta"]["attached_sources"]


def test_r4_p2_3_medsl_stage_gen_eac_active_only_tx_ssvr_general(tmp_path: Path) -> None:
    """P2-3: MEDSL filters stage=='GEN'; EAC excludes decertified/rescinded; TX SSVR prefers Gen."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "VA", "county_fips_2022": "51059"},
            {"State_Abbr": "TX", "county_fips_2022": "48453"},
        ],
    )
    t_a = data_dir / "external" / "companions"

    # Mart 1: MEDSL state summary with Primary + General rows
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "office": "US PRESIDENT",
                    "stage": "PRI",
                    "special": False,
                    "total_votes": 100_000.0,
                    "residual_votes": 5_000.0,
                    "residual_vote_rate": 0.05,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "office": "US PRESIDENT",
                    "stage": "GEN",
                    "special": False,
                    "total_votes": 495_000.0,
                    "residual_votes": 4_950.0,
                    "residual_vote_rate": 0.01,
                },
            ]
        ),
        t_a / "benchmarks" / "medsl_state" / "medsl_state_summary.parquet",
        source_urls=["https://example.test/medsl_stage"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Mart 5: EAC systems with 1 active VVSG 2.0, 1 decertified VVSG 2.0, 1 rescinded VVSG 1.0
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "certification_date": "2023-05-01",
                    "testing_standard": "VVSG 2.0",
                    "certification_status": "Certified",
                    "rescinded_date": None,
                },
                {
                    "certification_date": "2023-01-01",
                    "testing_standard": "VVSG 2.0",
                    "certification_status": "Decertified",
                    "rescinded_date": None,
                },
                {
                    "certification_date": "2020-01-01",
                    "testing_standard": "VVSG 1.0",
                    "certification_status": "Certified",
                    "rescinded_date": "2022-06-01",
                },
            ]
        ),
        t_a / "federal" / "eac_jsonapi" / "eac_voting_systems.parquet",
        source_urls=["https://example.test/eac_active"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Mart 7: TX SSVR with Primary + General rows
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "48453",
                    "election_code": "2024p",
                    "ssvr_share": 0.11,
                    "ss_turnout_share_weighted": 0.09,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "48453",
                    "election_code": "2024g",
                    "ssvr_share": 0.21,
                    "ss_turnout_share_weighted": 0.17,
                },
            ]
        ),
        t_a / "protocols" / "tx_tlc_ckan" / "tx_ssvr_county_2024.parquet",
        source_urls=["https://example.test/tx_ssvr_gen"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    m1 = pd.read_parquet(build_mart_1_turnout_residual_votes(data_dir)["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert float(m1.loc[(2024, "VA"), "medsl_pres_total_votes"]) == pytest.approx(495_000.0)
    assert float(m1.loc[(2024, "VA"), "medsl_pres_residual_vote_rate"]) == pytest.approx(0.01)

    m5 = pd.read_parquet(
        build_mart_5_tech_audits_certification(data_dir)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert int(m5.loc[(2024, "VA"), "eac_certified_systems_total"]) == 1
    assert int(m5.loc[(2024, "VA"), "eac_vvsg_2_0_systems_total"]) == 1

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m7.loc[(2024, "48453"), "tx_ssvr_share"]) == pytest.approx(0.21)
    assert float(m7.loc[(2024, "48453"), "tx_ss_turnout_share"]) == pytest.approx(0.17)


def test_r4_live_smoke_hardening_string_bool_dot_root_and_at_large_ak(tmp_path: Path) -> None:
    """Real-data hardening: string Yes/No bools, dot-prefixed extra_roots, NJ dedup, AK at-large."""
    data_dir = tmp_path / "data"
    # Stage NJ county + AK statewide row (county_fips_2022=None, matching real EAVS bridge!)
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024:NJ:3401300000",
                "Year": 2024,
                "State_Abbr": "NJ",
                "FIPSCode": "3401300000",
                "Jurisdiction_Name": "ESSEX",
                "county_fips": "34013",
                "turnout_tot": 200_000.0,
                "regist_tot": 300_000.0,
                "regist_actv": 280_000.0,
                "mail_ret": 40_000.0,
                "mail_rej_tot": 400,
                "prov_tot": 2_000.0,
                "prov_rej": 200.0,
                "remov_tot": 5_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            },
            {
                "eavs_row_id": "2024:AK:0200000000",
                "Year": 2024,
                "State_Abbr": "AK",
                "FIPSCode": "0200000000",
                "Jurisdiction_Name": "ALASKA",
                "county_fips": None,
                "turnout_tot": 320_000.0,
                "regist_tot": 500_000.0,
                "regist_actv": 460_000.0,
                "mail_ret": 50_000.0,
                "mail_rej_tot": 1_000,
                "prov_tot": 3_000.0,
                "prov_rej": 300.0,
                "remov_tot": 10_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024:NJ:3401300000",
                    "Year": 2024,
                    "State_Abbr": "NJ",
                    "FIPSCode": "3401300000",
                    "county_fips_2022": "34013",
                    "county_fips_2020": "34013",
                },
                {
                    "eavs_row_id": "2024:AK:0200000000",
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "FIPSCode": "0200000000",
                    "county_fips_2022": None,
                    "county_fips_2020": None,
                },
            ]
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # 1. Verified Voting string Yes/No boolean column (`verifier_all_mail_ballot`)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "verifier_has_paperless_dre": False,
                    "verifier_has_standalone_paperless_dre": False,
                    "verifier_has_hybrid_paperless_dre": False,
                    "verifier_all_mail_ballot": "Yes",
                },
                {
                    "Year": 2024,
                    "State_Abbr": "NJ",
                    "verifier_has_paperless_dre": False,
                    "verifier_has_standalone_paperless_dre": False,
                    "verifier_has_hybrid_paperless_dre": False,
                    "verifier_all_mail_ballot": "No",
                },
            ]
        ),
        data_dir / "external" / "verified_voting" / "verified_voting_2024.parquet",
        source_urls=["https://example.test/vv_str_bool"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # 2. NJ pl2023_c131_periodic + vbm_historical_chart overlap MUST NOT double-count tallied!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "34013",
                    "election_type": "general",
                    "report_type": "pl2023_c131_periodic",
                    "vbm_ballots_issued": 50_000,
                    "vbm_received_svrs": 40_000,
                    "vbm_ballots_tallied": 39_500,
                    "ballots_rejected": float("nan"),
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "34013",
                    "election_type": "general",
                    "report_type": "vbm_historical_chart",
                    "vbm_ballots_issued": float("nan"),
                    "vbm_received_svrs": float("nan"),
                    "vbm_ballots_tallied": 39_400,
                    "ballots_rejected": float("nan"),
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "34013",
                    "election_type": "general",
                    "report_type": "official_turnout_rejected",
                    "vbm_ballots_issued": float("nan"),
                    "vbm_received_svrs": float("nan"),
                    "vbm_ballots_tallied": float("nan"),
                    "ballots_rejected": 500,
                },
            ]
        ),
        data_dir
        / "external"
        / "companions_local"
        / "pdf_extract"
        / "nj_periodic_nvra_county.parquet",
        source_urls=["https://example.test/nj_overlap"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # 3. Dot-prefixed extra_root with LegiScan real column names (biennial 2023-2024 -> Year=2024)
    #    plus CD119 AK at-large crosswalk & AK CVR RCV exhaustion!
    dot_extra = tmp_path / ".hidden_cache" / "harvest"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "state_abbr": "NJ",
                    "year_start": 2023,
                    "year_end": 2024,
                    "election_bills": 40,
                    "election_enacted_bills": 6,
                }
            ]
        ),
        dot_extra / "legiscan_session_summary_2007_2027.parquet",
        source_urls=["https://example.test/legiscan_real"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid_119": "0200",
                    "State_Abbr": "AK",
                    "county_fips_2022": "02020",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                }
            ]
        ),
        dot_extra / "rel2020_cd119_county_2022.parquet",
        source_urls=["https://example.test/cd119_ak"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "ballots_cast": 100_000,
                    "undervotes": 1_000,
                    "overvotes": 200,
                    "residual_votes": 1_200,
                    "rcv_exhausted_ballots": 3_000,
                }
            ]
        ),
        dot_extra / "ak_cvr_rcv_summary.parquet",
        source_urls=["https://example.test/ak_cvr_real"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # NJ tallied prefers pl2023_c131_periodic (39500) without summing vbm_historical_chart (39400)!
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_accepted"]) == pytest.approx(39_500.0)
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_rejected"]) == pytest.approx(500.0)

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, extra_roots=(dot_extra,))["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert int(m3.loc[(2024, "34013"), "legiscan_election_bills_count"]) == 40
    assert int(m3.loc[(2024, "34013"), "legiscan_enacted_election_bills"]) == 6

    m5_res = build_mart_5_tech_audits_certification(data_dir)
    assert "verified_voting_equipment" not in m5_res["missing_sources"]
    m5 = pd.read_parquet(m5_res["parquet_path"]).set_index(["Year", "State_Abbr"])
    assert int(m5.loc[(2024, "AK"), "vv_all_mail_count"]) == 1
    assert int(m5.loc[(2024, "NJ"), "vv_all_mail_count"]) == 0

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, extra_roots=(dot_extra,))["parquet_path"]
    ).set_index(["Year", "congress", "cd_geoid", "metric_name"])
    ak00 = m8.loc[(2024, 119, "0200", "mail_rejection_rate")]
    assert str(ak00["aggregation_mode"]) == "statewide_at_large"
    assert float(ak00["cd_metric_point_safe"]) == pytest.approx(1_000.0 / 50_000.0)
    assert float(ak00["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.03)


def test_mart_7_latest_snapshot_prefers_month_12_over_month_9(tmp_path: Path) -> None:
    """Numeric snapshot tokens (e.g. report_month=12 vs 9) sort chronologically, not lexically."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    al_dir = data_dir / "external" / "companions" / "state_admin" / "race_al"
    al_dir.mkdir(parents=True, exist_ok=True)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Month 9 (September) - would falsely beat "12" under plain lexical string sort!
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "report_month": 9,
                    "registration_status": "total",
                    "race_group": "white",
                    "voter_count": 100,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "report_month": 9,
                    "registration_status": "total",
                    "race_group": "black",
                    "voter_count": 100,
                },
                # Month 12 (December) - true latest snapshot: 80% white / 20% black
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "report_month": 12,
                    "registration_status": "total",
                    "race_group": "white",
                    "voter_count": 800,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "report_month": 12,
                    "registration_status": "total",
                    "race_group": "black",
                    "voter_count": 200,
                },
            ]
        ),
        al_dir / "al_vr_race_monthly.parquet",
        source_urls=["https://example.test/al_vr"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m7.loc[(2024, "01001"), "svra_white_share"]) == pytest.approx(0.8)
    assert float(m7.loc[(2024, "01001"), "svra_black_share"]) == pytest.approx(0.2)


def test_marts_all_null_int64_concept_columns_pass_odcs_parity(tmp_path: Path) -> None:
    """Mart 1/2/3/6/7 emit nullable pa.int64() when state_rates or EAVS counts are missing/null."""
    import pyarrow.parquet as pq

    data_dir = tmp_path / "data"
    ts_null = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024:VA:5101300000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5101300000",
                "Jurisdiction_Name": "ARLINGTON",
                "county_fips": "51013",
                "turnout_tot": 100_000,
                "regist_tot": 140_000,
                "regist_actv": 130_000,
                "mail_ret": 20_000,
                "mail_rej_tot": pd.NA,
                "remov_novote": pd.NA,
            }
        ]
    )
    ts_null["mail_rej_tot"] = ts_null["mail_rej_tot"].astype(pd.ArrowDtype(pa.int64()))
    ts_null["remov_novote"] = ts_null["remov_novote"].astype(pd.ArrowDtype(pa.int64()))
    write_parquet_atomic(ts_null, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024:VA:5101300000",
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "FIPSCode": "5101300000",
                    "county_fips_2022": "51013",
                    "county_fips_2020": "51013",
                    "canonical_geo_id": "51013",
                }
            ]
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )
    # Deliberately omit state_rates.parquet so Mart 1 eavs_cvap_est is all-null.
    res = build_all_marts(data_dir, tier="auto", allowed_tiers=("A",))
    for mart_key, col in (
        ("mart_1_turnout_residual_votes", "eavs_cvap_est"),
        ("mart_2_mail_rejection_lost_votes", "eavs_mail_rej_tot"),
        ("mart_3_list_maintenance_policy", "eavs_remov_novote_a12e"),
        ("mart_6_governance_finance_shocks", "eavs_mail_rej_tot"),
        ("mart_7_equity_disability_tribal_litigation", "eavs_mail_rej_tot"),
        ("mart_7_equity_disability_tribal_litigation", "tribal_total_cvap_est"),
    ):
        pq_path = res[mart_key]["parquet_path"]
        assert pq.read_schema(pq_path).field(col).type == pa.int64()
        contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[mart_key])
        assert_odcs_arrow_parity(pq_path, contract)
