"""Comprehensive offline tests for all 8 analytical marts, catalog ODCS, tiers, and CLI flags."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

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


def test_build_all_8_marts_with_companions_parity_and_invariants(tmp_path: Path) -> None:
    """All 9 marts build cleanly, satisfy kill-list invariants, PII guard, and ODCS parity."""
    from companions import vcu_mart

    data_dir = tmp_path / "data"
    extra_root = tmp_path / "harvest_corpus"
    _stage_core_eavs(data_dir)
    _stage_synthetic_companions(data_dir, extra_root)

    all_specs = {**DATASET_SPECS, **vcu_mart.DATASET_SPECS}
    results = build_all_marts(data_dir, extra_roots=(extra_root,), tier="C")
    assert len(results) == 9
    assert set(results.keys()) == set(all_specs.keys())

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
        contract = build_odcs_contract_from_parquet(pq_path, all_specs[key])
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
    assert float(al3["purge_vs_expected_churn_ratio"]) == pytest.approx(
        (3_000.0 / 40_000.0) / (0.025 * (2.0 - 0.025))
    )
    assert float(al3["excess_removals_above_churn"]) == pytest.approx(
        3_000.0 - (40_000.0 * (0.025 * (2.0 - 0.025)))
    )
    assert bool(al3["excess_purge_anomaly_flag"]) is False
    assert int(al3["jloffredo_ncsl_bill_count"]) == 12
    assert int(al3["legiscan_election_bills_count"]) == 25
    assert int(al3["openstates_election_bill_count"]) == 2

    va3 = m3.loc[(2024, "51059")]
    assert float(va3["purge_vs_expected_churn_ratio"]) == pytest.approx(
        (10_000.0 / 700_000.0) / (0.011 * (2.0 - 0.011))
    )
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
    # AL tribal 000 declaration sets state flag without inflating county disaster count
    # (covered 2024 cycle records observed 0 / False rather than ambiguous NULL)!
    assert bool(m6.loc[(2024, "01001"), "fema_state_has_tribal_decl"]) is True
    assert int(m6.loc[(2024, "01001"), "fema_disaster_count"]) == 0
    assert bool(m6.loc[(2024, "01001"), "fema_has_pre_election_dr"]) is False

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

    # Manski rows stay strictly CVR-free (zero 4x/12x duplication); CVR forensics live on
    # single-canonical-row metric_name='cvr_forensics_only' rows!
    assert bool(m8.loc[(2024, 119, "0200", "mail_rejection_rate"), "has_cvr_forensics"]) is False
    ak00 = m8.loc[(2024, 119, "0200", "cvr_forensics_only")]
    assert bool(ak00["has_cvr_forensics"]) is True
    assert float(ak00["cvr_residual_vote_rate"]) == pytest.approx(0.02)
    assert float(ak00["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.04)

    # NV-01 carries Clark NV county-bridged CVR forensics (50% land share allocation -> same rate)
    nv01 = m8.loc[(2024, 119, "3201", "cvr_forensics_only")]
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
    assert len(results) == 9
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

    emitted = emit_catalog_odcs_contracts(data_dir, strict_quality_columns=False)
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
        data_dir,
        out_dir=scoped_dir,
        include_tiers=("core", "tier_a"),
        strict_quality_columns=False,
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
        if not p.name.startswith("_")
        and p.name
        not in {
            "common.py",
            "ddk_descriptor.py",
            "ddk_quality.py",
            "odcs.py",
            "plain_language.py",
        }
    )
    reg_modules = [entry.module for entry in COMPANION_REGISTRY]
    assert len(reg_modules) == len(set(reg_modules)), "Duplicate module in COMPANION_REGISTRY"
    assert sorted(reg_modules) == disk_modules

    by_tier = companions_by_tier()
    assert set(by_tier.keys()) == {"A", "B", "C"}
    assert sum(len(v) for v in by_tier.values()) == len(COMPANION_REGISTRY)
    assert len(list_companion_modules(tier="B")) >= 8
    assert any(e.module == "companions.mart" for e in by_tier["C"])

    for target in ("companions.mart", "companions.odcs", "companions.ddk_descriptor"):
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
    # OpenFEMA canonical disasters: 3 rows across 2 distinct disaster_numbers (4801 x2, 4802 x1)
    # MUST count nunique=2 (NOT 3!) and preserve state_has_tribal_noncounty_declaration!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "disaster_number": 4801,
                    "state_has_tribal_noncounty_declaration": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "disaster_number": 4801,
                    "state_has_tribal_noncounty_declaration": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06001",
                    "disaster_number": 4802,
                    "state_has_tribal_noncounty_declaration": True,
                },
            ]
        ),
        data_dir / "external" / "openfema_disasters.parquet",
        source_urls=["https://example.test/openfema_disasters"],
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
                    "report_type": "pl2023_c131_periodic",
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "34013",
                    "election_type": "General",
                    "ballots_rejected": 150,
                    "report_type": "official_turnout_rejected",
                },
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
    # official_turnout_rejected pools VBM + provisional rejections; must remain NULL on Mart 2!
    assert pd.isna(m2.loc[(2024, "34013"), "state_admin_mail_rejected"])
    assert pd.isna(m2.loc[(2024, "34013"), "state_admin_mail_rejection_rate"])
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
    ny12 = m8.loc[(2024, 119, "3612", "cvr_forensics_only")]
    assert float(ny12["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.075)
    assert float(ny12["cvr_residual_vote_rate"]) == pytest.approx(0.015)
    ny09 = m8.loc[(2024, 119, "3609", "cvr_forensics_only")]
    assert pd.isna(ny09["cvr_undervotes"])
    assert pd.isna(ny09["cvr_overvotes"])
    assert float(ny09["cvr_residual_votes"]) == pytest.approx(4_000.0)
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
                    "disaster_number": 4810,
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
    # NJ tallied prefers pl2023_c131_periodic (39500) without summing vbm_historical_chart (39400),
    # and excludes official_turnout_rejected (all-mode VBM + provisional rejections)!
    assert float(m2.loc[(2024, "34013"), "state_admin_mail_accepted"]) == pytest.approx(39_500.0)
    assert pd.isna(m2.loc[(2024, "34013"), "state_admin_mail_rejected"])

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
    ak00_cvr = m8.loc[(2024, 119, "0200", "cvr_forensics_only")]
    assert float(ak00_cvr["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.03)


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


def test_mart_8_block_vap_vs_geocorr_vs_arealand_fallback_and_zz_exclusion(
    tmp_path: Path,
) -> None:
    """Mart 8 prefers block-VAP (CD118/119) + Geocorr (CD120), excludes ZZ, and falls back."""
    data_dir = tmp_path / "data"
    # Stage Sandoval NM (35043), CT Planning Region (09150), unsplit DE (10001), and IL (17031).
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024:NM:3504300000",
                "Year": 2024,
                "State_Abbr": "NM",
                "FIPSCode": "3504300000",
                "Jurisdiction_Name": "SANDOVAL COUNTY",
                "county_fips": "35043",
                "turnout_tot": 70_000.0,
                "regist_tot": 100_000.0,
                "mail_ret": 10_000.0,
                "mail_rej_tot": 200.0,
                "prov_tot": 100.0,
                "prov_rej": 10.0,
                "remov_tot": 2_000.0,
            },
            {
                "eavs_row_id": "2024:CT:0915000000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0915000000",
                "Jurisdiction_Name": "NORTHEASTERN CT",
                "county_fips": "09150",
                "turnout_tot": 45_000.0,
                "regist_tot": 60_000.0,
                "mail_ret": 5_000.0,
                "mail_rej_tot": 50.0,
                "prov_tot": 50.0,
                "prov_rej": 5.0,
                "remov_tot": 1_000.0,
            },
            {
                "eavs_row_id": "2024:DE:1000100000",
                "Year": 2024,
                "State_Abbr": "DE",
                "FIPSCode": "1000100000",
                "Jurisdiction_Name": "KENT COUNTY",
                "county_fips": "10001",
                "turnout_tot": 80_000.0,
                "regist_tot": 100_000.0,
                "mail_ret": 8_000.0,
                "mail_rej_tot": 80.0,
                "prov_tot": 200.0,
                "prov_rej": 20.0,
                "remov_tot": 1_500.0,
            },
            {
                "eavs_row_id": "2024:IL:1703100000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1703100000",
                "Jurisdiction_Name": "COOK COUNTY",
                "county_fips": "17031",
                "turnout_tot": 2_000_000.0,
                "regist_tot": 3_000_000.0,
                "mail_ret": 400_000.0,
                "mail_rej_tot": 4_000.0,
                "prov_tot": 5_000.0,
                "prov_rej": 500.0,
                "remov_tot": 50_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "county_fips_2022": ts_df["county_fips"],
                "county_fips_2020": ["35043", "09015", "10001", "17031"],
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # 1. Stage offline Tier A rel2020 land-area crosswalk (NM 35043 = 10% NM-01, 90% NM-03)
    t_a = data_dir / "external" / "companions"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid_119": "3501",
                    "State_Abbr": "NM",
                    "county_fips_2022": "35043",
                    "county_land_share_in_cd": 0.10,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid_119": "3503",
                    "State_Abbr": "NM",
                    "county_fips_2022": "35043",
                    "county_land_share_in_cd": 0.90,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid_119": "1000",
                    "State_Abbr": "DE",
                    "county_fips_2022": "10001",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # Water-only ZZ sliver must NEVER emit a 17ZZ district row!
                {
                    "congress": 119,
                    "cd_geoid_119": "17ZZ",
                    "State_Abbr": "IL",
                    "county_fips_2022": "17031",
                    "county_land_share_in_cd": 0.05,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid_119": "1701",
                    "State_Abbr": "IL",
                    "county_fips_2022": "17031",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
            ]
        ),
        t_a / "crosswalks" / "cd_sld_manski" / "rel2020_cd119_county_2022.parquet",
        source_urls=["https://example.test/rel2020_cd119"],
        entity_grain="voter_aggregate",
        tier="A",
    )

    # Run with ONLY Tier A rel2020 fallback (no VAP or Geocorr staged yet!)
    m8_fb = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, tier="A")["parquet_path"]
    ).set_index(["Year", "congress", "cd_geoid", "metric_name"])
    assert "17ZZ" not in set(m8_fb.index.get_level_values("cd_geoid"))
    nm01_fb = m8_fb.loc[(2024, 119, "3501", "turnout_rate_registered")]
    assert str(nm01_fb["weight_basis"]) == "arealand_2020_fallback"
    # At 10% share and 70% turnout, Manski bounds span [0.0, 1.0] -> width = 1.0!
    assert float(nm01_fb["manski_bound_width"]) == pytest.approx(1.0)
    de00_fb = m8_fb.loc[(2024, 119, "1000", "turnout_rate_registered")]
    assert float(de00_fb["exact_share"]) == pytest.approx(1.0)
    assert bool(de00_fb["requires_manski_bounds"]) is False

    # 2. Now stage Tier C Block-VAP weights (CD118 & CD119) + MCDC Geocorr (CD118, CD119, CD120)
    extra = tmp_path / "w5_crosswalks"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # CD119: Sandoval NM exact VAP = 87% NM-01, 13% NM-03 (vs 10%/90% land!)
                {
                    "congress": 119,
                    "cd_geoid": "3501",
                    "cd_code": "01",
                    "State_Abbr": "NM",
                    "county_fips_2022": "35043",
                    "county_name": "Sandoval County",
                    "vap20": 87_000,
                    "county_vap_share_in_cd": 0.87,
                    "county_land_share_in_cd": 0.10,
                    "is_zero_pop_sliver": False,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "3503",
                    "cd_code": "03",
                    "State_Abbr": "NM",
                    "county_fips_2022": "35043",
                    "county_name": "Sandoval County",
                    "vap20": 13_000,
                    "county_vap_share_in_cd": 0.13,
                    "county_land_share_in_cd": 0.90,
                    "is_zero_pop_sliver": False,
                    "is_split_county": True,
                },
                # CT Planning Region 09150 -> CT-02 unsplit
                {
                    "congress": 119,
                    "cd_geoid": "0902",
                    "cd_code": "02",
                    "State_Abbr": "CT",
                    "county_fips_2022": "09150",
                    "county_name": "Northeastern Connecticut Planning Region",
                    "vap20": 76_000,
                    "county_vap_share_in_cd": 1.0,
                    "county_land_share_in_cd": 1.0,
                    "is_zero_pop_sliver": False,
                    "is_split_county": False,
                },
                # DE at-large 1000
                {
                    "congress": 119,
                    "cd_geoid": "1000",
                    "cd_code": "00",
                    "State_Abbr": "DE",
                    "county_fips_2022": "10001",
                    "county_name": "Kent County",
                    "vap20": 140_000,
                    "county_vap_share_in_cd": 1.0,
                    "county_land_share_in_cd": 1.0,
                    "is_zero_pop_sliver": False,
                    "is_split_county": False,
                },
                # Water-only 17ZZ + zero-pop sliver in IL
                {
                    "congress": 119,
                    "cd_geoid": "17ZZ",
                    "cd_code": "ZZ",
                    "State_Abbr": "IL",
                    "county_fips_2022": "17031",
                    "county_name": "Cook County",
                    "vap20": 0,
                    "county_vap_share_in_cd": 0.0,
                    "county_land_share_in_cd": 0.0,
                    "is_zero_pop_sliver": True,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "cd_geoid": "1701",
                    "cd_code": "01",
                    "State_Abbr": "IL",
                    "county_fips_2022": "17031",
                    "county_name": "Cook County",
                    "vap20": 4_000_000,
                    "county_vap_share_in_cd": 1.0,
                    "county_land_share_in_cd": 1.0,
                    "is_zero_pop_sliver": False,
                    "is_split_county": False,
                },
                # CD118 row
                {
                    "congress": 118,
                    "cd_geoid": "0902",
                    "cd_code": "02",
                    "State_Abbr": "CT",
                    "county_fips_2022": "09150",
                    "county_name": "Northeastern Connecticut Planning Region",
                    "vap20": 76_000,
                    "county_vap_share_in_cd": 1.0,
                    "county_land_share_in_cd": 1.0,
                    "is_zero_pop_sliver": False,
                    "is_split_county": False,
                },
            ]
        ),
        extra / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/vap_weights"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 120,
                    "county_fips_2022": "35043",
                    "State_Abbr": "NM",
                    "cd_code": "01",
                    "county_name": "Sandoval NM",
                    "pop20": 128_705,
                    "afact_county_to_cd": 0.8648,
                    "cd_geoid": "3501",
                },
                {
                    "congress": 120,
                    "county_fips_2022": "35043",
                    "State_Abbr": "NM",
                    "cd_code": "03",
                    "county_name": "Sandoval NM",
                    "pop20": 20_129,
                    "afact_county_to_cd": 0.1352,
                    "cd_geoid": "3503",
                },
                {
                    "congress": 120,
                    "county_fips_2022": "10001",
                    "State_Abbr": "DE",
                    "cd_code": "00",
                    "county_name": "Kent DE",
                    "pop20": 181_851,
                    "afact_county_to_cd": 1.0,
                    "cd_geoid": "1000",
                },
            ]
        ),
        extra / "mcdc_geocorr2022_county_to_cd.parquet",
        source_urls=["https://example.test/geocorr"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m8_res = build_mart_8_cd_rollups_cvr_forensics(data_dir, extra_roots=(extra,), tier="C")
    m8_vap = pd.read_parquet(m8_res["parquet_path"]).set_index(
        ["Year", "congress", "cd_geoid", "metric_name"]
    )
    assert "17ZZ" not in set(m8_vap.index.get_level_values("cd_geoid"))

    # Under block_vap_2020 (87% share in NM-01), bounds sharpen from [0.0, 1.0] to [57/87, 70/87]!
    nm01_vap = m8_vap.loc[(2024, 119, "3501", "turnout_rate_registered")]
    assert str(nm01_vap["weight_basis"]) == "block_vap_2020"
    assert float(nm01_vap["cd_metric_lower"]) == pytest.approx(57_000.0 / 87_000.0)
    assert float(nm01_vap["cd_metric_weighted_est"]) == pytest.approx(0.70)
    assert float(nm01_vap["cd_metric_upper"]) == pytest.approx(70_000.0 / 87_000.0)
    assert float(nm01_vap["manski_bound_width"]) < 0.20

    # CT Planning Region 09150 populated cleanly in both CD118 and CD119 under block_vap_2020
    ct02_119 = m8_vap.loc[(2024, 119, "0902", "turnout_rate_registered")]
    assert str(ct02_119["weight_basis"]) == "block_vap_2020"
    assert float(ct02_119["cd_metric_point_safe"]) == pytest.approx(0.75)
    assert (2024, 118, "0902", "turnout_rate_registered") in m8_vap.index

    # CD120 populated cleanly via MCDC Geocorr with weight_basis == "pop_2020_geocorr"
    nm01_120 = m8_vap.loc[(2024, 120, "3501", "turnout_rate_registered")]
    assert str(nm01_120["weight_basis"]) == "pop_2020_geocorr"
    assert float(nm01_120["cd_metric_lower"]) <= float(nm01_120["cd_metric_weighted_est"])
    assert float(nm01_120["cd_metric_weighted_est"]) <= float(nm01_120["cd_metric_upper"])
    de00_120 = m8_vap.loc[(2024, 120, "1000", "turnout_rate_registered")]
    assert float(de00_120["exact_share"]) == pytest.approx(1.0)
    assert bool(de00_120["requires_manski_bounds"]) is False

    # Strict Manski ordering invariants across every row
    df_all = m8_vap.reset_index()
    assert (df_all["cd_metric_lower"] <= df_all["cd_metric_weighted_est"] + 1e-12).all()
    assert (df_all["cd_metric_weighted_est"] <= df_all["cd_metric_upper"] + 1e-12).all()
    assert ((df_all["exact_share"] >= 0.0) & (df_all["exact_share"] <= 1.0)).all()


def test_mart_8_wave5_cvrs_and_clark_nv_deduplication(tmp_path: Path) -> None:
    """Mart 8 deduplicates Clark NV vs NV statewide 2026G and wires Dane WI, Mpls RCV, Kuriwaki."""
    data_dir = tmp_path / "data"
    extra = tmp_path / "w5_cvrs"

    # Stage 2020 + 2024 EAVS rows for NV Clark/Washoe, WI Dane, MN Hennepin
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2020:MN:2705300000",
                "Year": 2020,
                "State_Abbr": "MN",
                "FIPSCode": "2705300000",
                "Jurisdiction_Name": "HENNEPIN",
                "county_fips": "27053",
                "turnout_tot": 700_000.0,
                "regist_tot": 850_000.0,
                "mail_ret": 300_000.0,
                "mail_rej_tot": 3_000.0,
                "prov_tot": 100.0,
                "prov_rej": 10.0,
                "remov_tot": 10_000.0,
            },
            {
                "eavs_row_id": "2020:AZ:0401300000",
                "Year": 2020,
                "State_Abbr": "AZ",
                "FIPSCode": "0401300000",
                "Jurisdiction_Name": "MARICOPA",
                "county_fips": "04013",
                "turnout_tot": 2_000_000.0,
                "regist_tot": 2_500_000.0,
                "mail_ret": 1_800_000.0,
                "mail_rej_tot": 18_000.0,
                "prov_tot": 10_000.0,
                "prov_rej": 2_000.0,
                "remov_tot": 40_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "county_fips_2022": ts_df["county_fips"],
                "county_fips_2020": ts_df["county_fips"],
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # NV Clark 32003 split 60% NV-01, 40% NV-04; NV Washoe 32031 100% NV-02;
                # NV Nye 32023 100% NV-04 (shares NV-04 with Clark!)
                {
                    "congress": 119,
                    "cd_geoid": "3201",
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "county_name": "Clark County",
                    "county_vap_share_in_cd": 0.60,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "3204",
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "county_name": "Clark County",
                    "county_vap_share_in_cd": 0.40,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "3202",
                    "State_Abbr": "NV",
                    "county_fips_2022": "32031",
                    "county_name": "Washoe County",
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "cd_geoid": "3204",
                    "State_Abbr": "NV",
                    "county_fips_2022": "32023",
                    "county_name": "Nye County",
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # WI Dane 55025 -> WI-02
                {
                    "congress": 119,
                    "cd_geoid": "5502",
                    "State_Abbr": "WI",
                    "county_fips_2022": "55025",
                    "county_name": "Dane County",
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # MN Hennepin 27053 -> MN-05
                {
                    "congress": 119,
                    "cd_geoid": "2705",
                    "State_Abbr": "MN",
                    "county_fips_2022": "27053",
                    "county_name": "Hennepin County",
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # AZ Maricopa 04013 -> AZ-03 (for Kuriwaki null-FIPS county_name resolution)
                {
                    "congress": 119,
                    "cd_geoid": "0403",
                    "State_Abbr": "AZ",
                    "county_fips_2022": "04013",
                    "county_name": "Maricopa County",
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
            ]
        ),
        extra / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/vap_cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Clark NV 2026G (100,000 ballots) vs NV statewide 2026G (Clark 99,999 MUST be deduped out!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "ballots_cast": 100_000,
                    "undervotes": 1_500,
                    "overvotes": 500,
                    "residual_votes": 2_000,
                }
            ]
        ),
        extra / "clark_nv_cvr_forensics.parquet",
        source_urls=["https://example.test/clark_2026"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Overlapping Clark 32003 row: MUST be excluded to prevent double-counting!
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "ballots_cast": 99_999,
                    "undervotes": 999,
                    "overvotes": 1,
                    "residual_votes": 1_000,
                },
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32031",
                    "ballots_cast": 50_000,
                    "undervotes": 500,
                    "overvotes": 0,
                    "residual_votes": 500,
                },
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32023",
                    "ballots_cast": 10_000,
                    "undervotes": 200,
                    "overvotes": 0,
                    "residual_votes": 200,
                },
            ]
        ),
        extra / "nv_2026g_cvr_statewide.parquet",
        source_urls=["https://example.test/nv_sw_2026"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Dane WI 2026G
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "WI",
                    "county_fips_2022": "55025",
                    "ballots_cast": 200_000,
                    "undervotes": 2_000,
                    "overvotes": 100,
                    "residual_votes": 2_100,
                }
            ]
        ),
        extra / "wi_dane_2026g_cvr_forensics.parquet",
        source_urls=["https://example.test/dane_wi"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Minneapolis RCV unified (2020 EAVS year + 2025 odd year, no State_Abbr column)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2020,
                    "county_fips_2022": "27053",
                    "ballots": 8_000,
                    "undervote_ballots": 240,
                    "overvote_ballots": 80,
                    "bullet_vote_ballots": 3_000,
                },
                {
                    "election_year": 2025,
                    "county_fips_2022": "27053",
                    "ballots": 100_000,
                    "undervote_ballots": 4_000,
                    "overvote_ballots": 1_000,
                    "bullet_vote_ballots": 30_000,
                },
            ]
        ),
        extra / "minneapolis_rcv_cvrs_2009_2025_unified.parquet",
        source_urls=["https://example.test/mpls_rcv"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Kuriwaki 2020 with null county_fips_2020 (must resolve via State_Abbr + county_name!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "AZ",
                    "county_fips_2020": None,
                    "county_name": "MARICOPA",
                    "ballots_cast": 500_000,
                    "undervotes": 3_000,
                    "overvotes": 1_000,
                    "residual_votes": 4_000,
                }
            ]
        ),
        extra / "kuriwaki_2020_cvr_county.parquet",
        source_urls=["https://example.test/kuriwaki"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, extra_roots=(extra,), tier="C")[
            "parquet_path"
        ]
    ).set_index(["Year", "congress", "cd_geoid", "metric_name"])

    # NV 2026G: total ballots across NV-01 (60k) + NV-02 (50k) + NV-04 (40k + 10k) = 160,000 exact!
    nv01 = m8.loc[(2026, 119, "3201", "cvr_forensics_only")]
    nv02 = m8.loc[(2026, 119, "3202", "cvr_forensics_only")]
    nv04 = m8.loc[(2026, 119, "3204", "cvr_forensics_only")]
    assert float(nv01["cvr_ballot_contest_evaluations"]) == pytest.approx(60_000.0)
    assert str(nv01["cvr_sources"]) == "clark_nv_cvr"
    assert float(nv02["cvr_ballot_contest_evaluations"]) == pytest.approx(50_000.0)
    assert str(nv02["cvr_sources"]) == "nv_2026g_cvr"
    assert float(nv04["cvr_ballot_contest_evaluations"]) == pytest.approx(50_000.0)
    assert str(nv04["cvr_sources"]) == "clark_nv_cvr;nv_2026g_cvr"

    # Dane WI 2026G
    wi02 = m8.loc[(2026, 119, "5502", "cvr_forensics_only")]
    assert float(wi02["cvr_residual_vote_rate"]) == pytest.approx(2_100.0 / 200_000.0)
    assert str(wi02["cvr_sources"]) == "wi_dane_2026g_cvr"

    # Minneapolis RCV: 2020 & 2025 emit strictly on cvr_forensics_only; exhaustion stays NA!
    mn05_20 = m8.loc[(2020, 119, "2705", "cvr_forensics_only")]
    assert float(mn05_20["cvr_ballot_contest_evaluations"]) == pytest.approx(8_000.0)
    assert float(mn05_20["cvr_residual_vote_rate"]) == pytest.approx(320.0 / 8_000.0)
    assert pd.isna(mn05_20["cvr_rcv_exhausted_ballots"])
    mn05_25 = m8.loc[(2025, 119, "2705", "cvr_forensics_only")]
    assert float(mn05_25["cvr_residual_vote_rate"]) == pytest.approx(5_000.0 / 100_000.0)
    assert str(mn05_25["cvr_sources"]) == "minneapolis_rcv_cvr"

    # Kuriwaki 2020 resolved cleanly via (AZ, MARICOPA) -> 04013 -> AZ-03 on cvr_forensics_only
    az03_20 = m8.loc[(2020, 119, "0403", "cvr_forensics_only")]
    assert float(az03_20["cvr_ballot_contest_evaluations"]) == pytest.approx(500_000.0)
    assert str(az03_20["cvr_sources"]) == "kuriwaki_2020"


def test_wave5_marts_1_4_6_7_attachments_and_zero_fanout(tmp_path: Path) -> None:
    """Wave 5 sources attach 1:1 into Marts 1, 4, 6, and 7 with zero fan-out and ODCS parity."""
    data_dir = tmp_path / "data"
    extra = tmp_path / "w5_sources"

    # Stage 2016 + 2024 rows across AL (01001), CO (08031), NY (36061)
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2016:AL:0100100000",
                "Year": 2016,
                "State_Abbr": "AL",
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "county_fips": "01001",
                "turnout_tot": 25_000.0,
                "regist_tot": 20_000.0,  # 5k_25k EVIC tier!
                "regist_actv": 19_000.0,
                "mail_ret": 1_000.0,
                "mail_rej_tot": 20.0,
                "prov_rej": 5.0,
                "remov_tot": 500.0,
            },
            {
                "eavs_row_id": "2024:AL:0100100000",
                "Year": 2024,
                "State_Abbr": "AL",
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "county_fips": "01001",
                "turnout_tot": 28_000.0,
                "regist_tot": 20_000.0,  # 5k_25k EVIC tier!
                "regist_actv": 19_000.0,
                "mail_ret": 2_000.0,
                "mail_rej_tot": 40.0,
                "prov_rej": 10.0,
                "remov_tot": 800.0,
            },
            {
                "eavs_row_id": "2024:CO:0803100000",
                "Year": 2024,
                "State_Abbr": "CO",
                "FIPSCode": "0803100000",
                "Jurisdiction_Name": "DENVER",
                "county_fips": "08031",
                "turnout_tot": 350_000.0,
                "regist_tot": 450_000.0,  # over_100k EVIC tier!
                "regist_actv": 420_000.0,
                "mail_ret": 320_000.0,
                "mail_rej_tot": 2_000.0,
                "prov_rej": 40.0,
                "remov_tot": 8_000.0,
            },
            {
                "eavs_row_id": "2024:NY:3606100000",
                "Year": 2024,
                "State_Abbr": "NY",
                "FIPSCode": "3606100000",
                "Jurisdiction_Name": "NEW YORK",
                "county_fips": "36061",
                "turnout_tot": 600_000.0,
                "regist_tot": 1_000_000.0,
                "regist_actv": 900_000.0,
                "mail_ret": 100_000.0,
                "mail_rej_tot": 1_500.0,
                "prov_rej": 500.0,
                "remov_tot": 20_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "county_fips_2022": ts_df["county_fips"],
                "county_fips_2020": ts_df["county_fips"],
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # Mart 1 & 7: Sentencing Project (total + black + latino + US aggregate row)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "year": 2024,
                    "demographic_group": "total",
                    "State_Abbr": "AL",
                    "disenfranchisement_category": "Prison, parole, probation & post-sentence",
                    "total_disenfranchised": 227_437.0,
                    "pct_disenfranchised": 5.95,
                },
                {
                    "year": 2024,
                    "demographic_group": "black_african_american",
                    "State_Abbr": "AL",
                    "disenfranchisement_category": "Prison, parole, probation & post-sentence",
                    "total_disenfranchised": 82_684.0,
                    "pct_disenfranchised": 8.28,
                },
                {
                    "year": 2024,
                    "demographic_group": "latino_latinx",
                    "State_Abbr": "AL",
                    "disenfranchisement_category": "Prison, parole, probation & post-sentence",
                    "total_disenfranchised": 2_462.0,
                    "pct_disenfranchised": 2.81,
                },
                {
                    "year": 2024,
                    "demographic_group": "total",
                    "State_Abbr": "US",
                    "disenfranchisement_category": "National",
                    "total_disenfranchised": 4_000_000.0,
                    "pct_disenfranchised": 1.70,
                },
            ]
        ),
        extra / "sentencing_project_locked_out.parquet",
        source_urls=["https://example.test/sp"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Mart 1: FVAP PEVS UOCAVA (national 2016/2024 + 2016 state LEO + Not Imputed duplicate!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "fvap_cycle_year": 2024,
                    "fvap_survey_series": "adm",
                    "fvap_source_table": "2024_adm.xls",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": 5_564,
                },
                {
                    "fvap_cycle_year": 2024,
                    "fvap_survey_series": "ocps",
                    "fvap_source_table": "2024_ocps.xlsx",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": 5_526,
                },
                {
                    "fvap_cycle_year": 2016,
                    "fvap_survey_series": "leo_state_jurisdiction",
                    "fvap_source_table": "PEV8.xlsx::PEV8_Jurisdictions",
                    "state_raw": "AL",
                    "record_count": 67,
                },
                # Must be ignored so AL 2016 is 67, NOT 134!
                {
                    "fvap_cycle_year": 2016,
                    "fvap_survey_series": "leo_state_jurisdiction",
                    "fvap_source_table": "PEV8.xlsx::PEV8_Jurisdictions Not Imputed",
                    "state_raw": "AL",
                    "record_count": 67,
                },
            ]
        ),
        extra / "fvap_pevs_uocava.parquet",
        source_urls=["https://example.test/fvap"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Mart 4: NOAA GHCN (with missing precip station on CO -> must stay <NA>, not False!) + LODES8
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "ed_station_count": 3,
                    "ed_prcp_mean_mm": 12.5,
                    "ed_rain_any_flag": True,
                    "ed_heavy_rain_flag": True,
                    "ed_snow_mean_mm": 0.0,
                    "ed_tmax_mean_c": 22.0,
                    "ed_tmin_mean_c": 11.0,
                    "ed_freeze_flag": False,
                    "ev_prcp_mean_daily_mm": 3.2,
                    "ev_rainy_day_share": 0.25,
                    "ev_snow_day_share": 0.0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "county_fips_2022": "08031",
                    "ed_station_count": 1,
                    "ed_prcp_mean_mm": float("nan"),
                    "ed_rain_any_flag": pd.NA,
                    "ed_heavy_rain_flag": pd.NA,
                    "ed_snow_mean_mm": float("nan"),
                    "ed_tmax_mean_c": 8.0,
                    "ed_tmin_mean_c": -2.0,
                    "ed_freeze_flag": True,
                    "ev_prcp_mean_daily_mm": 1.1,
                    "ev_rainy_day_share": 0.10,
                    "ev_snow_day_share": 0.05,
                },
            ]
        ),
        extra / "noaa_ghcn_election_day_county_2004_2026.parquet",
        source_urls=["https://example.test/ghcn"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "rac_total_jobs": 24_720,
                    "wac_total_jobs": 13_504,
                    "jobs_to_resident_workers_ratio": 0.546,
                    "od_res_cross_county_commute_share": 0.798,
                    "od_res_out_of_state_commute_share": 0.012,
                    "od_work_cross_county_inflow_share": 0.510,
                    "od_year": 2024,
                }
            ]
        ),
        extra / "census_lodes8_county_commuting.parquet",
        source_urls=["https://example.test/lodes"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Mart 6: EVIC (with raw_row_json bypassing shifted size_5k_25k_pct=None), ALARM, CO/NY CF
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "survey_year": 2024,
                    "variable_code": "RETIREMENTELIG",
                    "response_option": "Yes",
                    "overall_pct": 37.7,
                    "size_0_5k_pct": 34.1,  # Deliberately shifted like upstream Parquet!
                    "size_5k_25k_pct": None,
                    "size_25k_100k_pct": 43.1,
                    "size_over_100k_pct": 41.0,
                    "raw_row_json": json.dumps(
                        {
                            "RETIREMENTELIG": "Yes",
                            "Overall": "37.7%",
                            "0 to 5,000": "38.1%",
                            "5,001 to 25,000": "34.1%",
                            "25,001 to 100,000": "43.1%",
                            "> 100,000": "41.0%",
                        }
                    ),
                },
                {
                    "survey_year": 2024,
                    "variable_code": "HARASS_MYSELF",
                    "response_option": "Yes",
                    "overall_pct": 13.7,
                    "size_0_5k_pct": 15.0,
                    "size_5k_25k_pct": None,
                    "size_25k_100k_pct": 19.3,
                    "size_over_100k_pct": 27.3,
                    "raw_row_json": json.dumps(
                        {
                            "HARASS_MYSELF": "Yes",
                            "Overall": "13.7%",
                            "0 to 5,000": "10.6%",
                            "5,001 to 25,000": "15.0%",
                            "25,001 to 100,000": "19.3%",
                            "> 100,000": "27.3%",
                        }
                    ),
                },
            ]
        ),
        extra / "evic_leo_survey.parquet",
        source_urls=["https://example.test/evic"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "CO",
                    "n_districts": 8,
                    "enacted_e_dem": 4.714,
                    "sim_e_dem_mean": 4.317,
                    "enacted_egap": -0.013,
                    "sim_egap_mean": 0.043,
                    "enacted_pbias": 0.054,
                    "sim_pbias_mean": 0.033,
                    "enacted_county_splits": 9.0,
                    "sim_county_splits_mean": 6.819,
                }
            ]
        ),
        extra / "alarm_50states_cd2020_sim_benchmarks.parquet",
        source_urls=["https://example.test/alarm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "contrib_count": 100,
                    "contrib_net_dollars": 50_000.0,
                    "contrib_gross_positive_dollars": 55_000.0,
                    "small_donor_count_le200": 80,
                    "small_donor_dollars_le200": 4_000.0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CO",
                    "contrib_count": 200,
                    "contrib_net_dollars": 75_000.0,
                    "contrib_gross_positive_dollars": 80_000.0,
                    "small_donor_count_le200": 150,
                    "small_donor_dollars_le200": 7_500.0,
                },
            ]
        ),
        extra / "co_tracer_contributions_agg_2023_2026.parquet",
        source_urls=["https://example.test/co_tracer"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Schedule A contribution (included)
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "filing_sched_abbrev": "A",
                    "txn_count": 500,
                    "total_org_amt": 250_000.0,
                    "small_txn_count_le200": 400,
                    "small_txn_dollars_le200": 20_000.0,
                },
                # Schedule F expenditure (excluded from contribution summary!)
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "filing_sched_abbrev": "F",
                    "txn_count": 9_999,
                    "total_org_amt": 9_999_999.0,
                    "small_txn_count_le200": 0,
                    "small_txn_dollars_le200": 0.0,
                },
            ]
        ),
        extra / "ny_socrata_disclosures_agg_2020_2026.parquet",
        source_urls=["https://example.test/ny_socrata"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Mart 7: Urban Education county summary
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "year": 2023,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "n_leas": 1,
                    "number_of_schools": 15.0,
                    "ccd_total_enrollment": 8_977.0,
                    "saipe_child_poverty_rate": 0.164,
                    "enr_locale_rural_share": 0.42,
                    "enr_locale_city_share": 0.0,
                }
            ]
        ),
        extra / "urban_education_county_summary.parquet",
        source_urls=["https://example.test/urban_ed"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Build Marts 1, 4, 6, 7 and verify zero fan-out + exact values + ODCS parity
    m1_res = build_mart_1_turnout_residual_votes(data_dir, extra_roots=(extra,), tier="C")
    m1 = pd.read_parquet(m1_res["parquet_path"]).set_index(["Year", "State_Abbr"])
    assert len(m1) == 4  # Exact state-year count (zero fan-out!)
    assert float(m1.loc[(2024, "AL"), "felony_disenfranchised_total"]) == pytest.approx(227_437.0)
    assert float(m1.loc[(2024, "AL"), "felony_disenfranchised_pct_vep"]) == pytest.approx(5.95)
    assert float(m1.loc[(2024, "AL"), "felony_disenfranchised_black"]) == pytest.approx(82_684.0)
    assert int(m1.loc[(2024, "AL"), "fvap_pevs_national_uocava_records"]) == 11_090
    assert int(m1.loc[(2024, "AL"), "fvap_pevs_series_count"]) == 2
    assert int(m1.loc[(2016, "AL"), "fvap_pevs_state_leo_jurisdictions"]) == 67

    m4_res = build_mart_4_polling_access_voter_exp(data_dir, extra_roots=(extra,), tier="C")
    m4 = pd.read_parquet(m4_res["parquet_path"]).set_index(["Year", "county_fips_2022"])
    assert len(m4) == 4
    assert bool(m4.loc[(2024, "01001"), "ghcn_ed_rain_any_flag"]) is True
    assert float(m4.loc[(2024, "01001"), "ghcn_ed_prcp_mean_mm"]) == pytest.approx(12.5)
    assert pd.isna(m4.loc[(2024, "08031"), "ghcn_ed_rain_any_flag"])  # Missingness preserved!
    assert bool(m4.loc[(2024, "08031"), "ghcn_ed_freeze_flag"]) is True
    assert float(m4.loc[(2024, "01001"), "lodes_rac_total_jobs"]) == pytest.approx(24_720.0)
    assert float(m4.loc[(2024, "01001"), "lodes_res_cross_county_commute_share"]) == pytest.approx(
        0.798
    )
    assert int(m4.loc[(2024, "01001"), "lodes_od_year"]) == 2024

    m6_res = build_mart_6_governance_finance_shocks(data_dir, extra_roots=(extra,), tier="C")
    m6 = pd.read_parquet(m6_res["parquet_path"]).set_index(["Year", "county_fips_2022"])
    assert len(m6) == 4
    assert str(m6.loc[(2024, "01001"), "evic_jurisdiction_size_tier"]) == "5k_25k"
    assert float(m6.loc[(2024, "01001"), "evic_natl_tier_retire_elig_pct"]) == pytest.approx(34.1)
    assert float(m6.loc[(2024, "08031"), "evic_natl_tier_harass_myself_pct"]) == pytest.approx(27.3)
    assert float(m6.loc[(2024, "08031"), "alarm_cd2020_enacted_e_dem"]) == pytest.approx(4.714)
    assert float(m6.loc[(2024, "08031"), "alarm_cd2020_enacted_county_splits"]) == pytest.approx(
        9.0
    )
    assert int(m6.loc[(2024, "08031"), "state_cf_txn_count"]) == 300
    assert float(m6.loc[(2024, "08031"), "state_cf_total_dollars"]) == pytest.approx(125_000.0)
    assert int(m6.loc[(2024, "08031"), "state_cf_small_txn_count_le200"]) == 230
    assert float(m6.loc[(2024, "08031"), "state_cf_small_txn_dollars_le200"]) == pytest.approx(
        11_500.0
    )
    assert str(m6.loc[(2024, "08031"), "state_cf_source"]) == "co_tracer"
    assert int(m6.loc[(2024, "36061"), "state_cf_txn_count"]) == 500
    assert float(m6.loc[(2024, "36061"), "state_cf_total_dollars"]) == pytest.approx(250_000.0)
    assert int(m6.loc[(2024, "36061"), "state_cf_small_txn_count_le200"]) == 400
    assert str(m6.loc[(2024, "36061"), "state_cf_source"]) == "ny_socrata"

    m7_res = build_mart_7_equity_disability_tribal_litigation(
        data_dir, extra_roots=(extra,), tier="C"
    )
    m7 = pd.read_parquet(m7_res["parquet_path"]).set_index(["Year", "county_fips_2022"])
    assert len(m7) == 4
    assert int(m7.loc[(2024, "01001"), "urban_ed_n_leas"]) == 1
    assert float(m7.loc[(2024, "01001"), "urban_ed_ccd_total_enrollment"]) == pytest.approx(8_977.0)
    assert float(m7.loc[(2024, "01001"), "urban_ed_saipe_child_poverty_rate"]) == pytest.approx(
        0.164
    )
    assert float(m7.loc[(2024, "01001"), "state_felony_disenfranchised_black"]) == pytest.approx(
        82_684.0
    )
    assert float(m7.loc[(2024, "01001"), "state_felony_disenfranchised_latino"]) == pytest.approx(
        2_462.0
    )

    for res in (m1_res, m4_res, m6_res, m7_res):
        pq_path = res["parquet_path"]
        spec = DATASET_SPECS[res["mart_key"]]
        assert_odcs_arrow_parity(pq_path, build_odcs_contract_from_parquet(pq_path, spec))


def test_reviewer_a_defensive_guards_geocorr_lodes_fvap_and_partial_clark(tmp_path: Path) -> None:
    """Defensive guards: Geocorr afact renorm, LODES year mismatch, FVAP sentinel, partial Clark."""
    from companions.crosswalks.cd_sld_manski import resolve_cd_crosswalk_weights

    # 1. Geocorr 0.0001 rounding drift re-normalizes per county to exact 1.0
    geo_drift = pd.DataFrame(
        [
            {
                "congress": 120,
                "county_fips_2022": "35043",
                "State_Abbr": "NM",
                "cd_geoid": "3501",
                "pop20": 128_705,
                "afact_county_to_cd": 0.8649,
            },
            {
                "congress": 120,
                "county_fips_2022": "35043",
                "State_Abbr": "NM",
                "cd_geoid": "3503",
                "pop20": 20_129,
                "afact_county_to_cd": 0.1352,  # sums to 1.0001!
            },
        ]
    )
    cw_renorm, _, _, sh_col, basis = resolve_cd_crosswalk_weights(geo_drift, congress=120)
    assert basis == "pop_2020_geocorr"
    assert float(cw_renorm[sh_col].sum()) == pytest.approx(1.0, abs=1e-12)

    # 2. Mart 4 LODES rac_year != wac_year guard + Mart 1 FVAP negative sentinel/Data Dictionary
    #    + Mart 8 partial Mail-only Clark exclusion even when clark_nv_cvr is absent!
    data_dir = tmp_path / "data"
    extra = tmp_path / "guards_extra"
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024:MI:2616300000",
                "Year": 2024,
                "State_Abbr": "MI",
                "FIPSCode": "2616300000",
                "Jurisdiction_Name": "WAYNE",
                "county_fips": "26163",
                "turnout_tot": 800_000.0,
                "regist_tot": 1_200_000.0,
                "mail_ret": 300_000.0,
                "mail_rej_tot": 3_000.0,
                "prov_tot": 1_000.0,
                "prov_rej": 100.0,
                "remov_tot": 10_000.0,
            },
            {
                "eavs_row_id": "2024:NV:3200300000",
                "Year": 2024,
                "State_Abbr": "NV",
                "FIPSCode": "3200300000",
                "Jurisdiction_Name": "CLARK",
                "county_fips": "32003",
                "turnout_tot": 900_000.0,
                "regist_tot": 1_300_000.0,
                "mail_ret": 400_000.0,
                "mail_rej_tot": 8_000.0,
                "prov_tot": 5_000.0,
                "prov_rej": 500.0,
                "remov_tot": 25_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "county_fips_2022": ts_df["county_fips"],
                "county_fips_2020": ts_df["county_fips"],
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # LODES with mismatched MI rac_year=2024 vs wac_year=2021 -> RAC & ratio MUST be masked to NA!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "rac_total_jobs": 100,
                    "wac_total_jobs": 600_000,
                    "rac_year": 2024,
                    "wac_year": 2021,
                    "od_year": 2021,
                    "jobs_to_resident_workers_ratio": 6000.0,
                    "od_res_cross_county_commute_share": 0.35,
                    "od_res_out_of_state_commute_share": 0.02,
                    "od_work_cross_county_inflow_share": 0.40,
                },
                {
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "rac_total_jobs": 900_000,
                    "wac_total_jobs": 950_000,
                    "rac_year": 2024,
                    "wac_year": 2024,
                    "od_year": 2024,
                    "jobs_to_resident_workers_ratio": 1.055,
                    "od_res_cross_county_commute_share": 0.05,
                    "od_res_out_of_state_commute_share": 0.01,
                    "od_work_cross_county_inflow_share": 0.08,
                },
            ]
        ),
        extra / "census_lodes8_county_commuting.parquet",
        source_urls=["https://example.test/lodes_guard"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # FVAP with Data Dictionary row and negative DoD sentinel -99
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "fvap_cycle_year": 2024,
                    "fvap_survey_series": "adm",
                    "fvap_source_table": "2024_adm.xls",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": 5_000,
                },
                {
                    "fvap_cycle_year": 2024,
                    "fvap_survey_series": "meta",
                    "fvap_source_table": "PEV8.xlsx::Data Dictionary",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": 999,
                },
                {
                    "fvap_cycle_year": 2024,
                    "fvap_survey_series": "vao",
                    "fvap_source_table": "2024_vao.xls",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": -99,
                },
            ]
        ),
        extra / "fvap_pevs_uocava.parquet",
        source_urls=["https://example.test/fvap_guard"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # NV statewide 2026G with ONLY Mail-only partial Clark (NO clark_nv_cvr staged!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid": "3201",
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                }
            ]
        ),
        extra / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/vap_guard"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "ballot_type": "Mail",
                    "ballots_cast": 90_884,
                    "undervotes": 1_000,
                    "overvotes": 0,
                    "residual_votes": 1_000,
                }
            ]
        ),
        extra / "nv_2026g_cvr_statewide.parquet",
        source_urls=["https://example.test/nv_partial_clark"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, extra_roots=(extra,), tier="C")[
            "parquet_path"
        ]
    ).set_index(["Year", "county_fips_2022"])
    # MI (2024 RAC vs 2021 WAC) masked to NA; NV (matched 2024/2024) preserved!
    assert pd.isna(m4.loc[(2024, "26163"), "lodes_rac_total_jobs"])
    assert pd.isna(m4.loc[(2024, "26163"), "lodes_jobs_to_resident_workers_ratio"])
    assert float(m4.loc[(2024, "32003"), "lodes_rac_total_jobs"]) == pytest.approx(900_000.0)
    assert float(m4.loc[(2024, "32003"), "lodes_jobs_to_resident_workers_ratio"]) == pytest.approx(
        1.055
    )

    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(data_dir, extra_roots=(extra,), tier="C")[
            "parquet_path"
        ]
    ).set_index(["Year", "State_Abbr"])
    # Data Dictionary excluded and negative -99 sentinel masked -> exact 5,000!
    assert int(m1.loc[(2024, "MI"), "fvap_pevs_national_uocava_records"]) == 5_000

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, extra_roots=(extra,), tier="C")[
            "parquet_path"
        ]
    )
    # Truncated Mail-only Clark row excluded from 2026 Mart 8 even without clark_nv_cvr!
    assert len(m8[m8["Year"] == 2026]) == 0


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


def test_reviewer_b_nyc_overlap_ak_rcv_denom_noaa_mask_fvap_de_and_mpls(tmp_path: Path) -> None:
    """BLOCKER-3 + MAJOR-2/3 + MINOR-3/4/6 end-to-end regression suite."""
    data_dir = tmp_path / "data"
    extra = tmp_path / "rev_b_extra"

    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2014:DE:1000100000",
                "Year": 2014,
                "State_Abbr": "DE",
                "FIPSCode": "1000100000",
                "Jurisdiction_Name": "KENT",
                "county_fips": "10001",
                "turnout_tot": 50_000.0,
                "regist_tot": 100_000.0,
                "mail_ret": 5_000.0,
                "mail_rej_tot": 50.0,
                "prov_tot": 200.0,
                "prov_rej": 20.0,
                "remov_tot": 1_000.0,
            },
            {
                "eavs_row_id": "2020:DE:1000100000",
                "Year": 2020,
                "State_Abbr": "DE",
                "FIPSCode": "1000100000",
                "Jurisdiction_Name": "KENT",
                "county_fips": "10001",
                "turnout_tot": 80_000.0,
                "regist_tot": 120_000.0,
                "mail_ret": 20_000.0,
                "mail_rej_tot": 200.0,
                "prov_tot": 300.0,
                "prov_rej": 30.0,
                "remov_tot": 1_500.0,
            },
            {
                "eavs_row_id": "2024:NY:3606100000",
                "Year": 2024,
                "State_Abbr": "NY",
                "FIPSCode": "3606100000",
                "Jurisdiction_Name": "NEW YORK",
                "county_fips": "36061",
                "turnout_tot": 600_000.0,
                "regist_tot": 1_000_000.0,
                "mail_ret": 100_000.0,
                "mail_rej_tot": 1_000.0,
                "prov_tot": 5_000.0,
                "prov_rej": 500.0,
                "remov_tot": 10_000.0,
            },
            {
                "eavs_row_id": "2024:AK:0200000000",
                "Year": 2024,
                "State_Abbr": "AK",
                "FIPSCode": "0200000000",
                "Jurisdiction_Name": "STATEWIDE",
                "county_fips": None,
                "turnout_tot": 300_000.0,
                "regist_tot": 500_000.0,
                "mail_ret": 80_000.0,
                "mail_rej_tot": 800.0,
                "prov_tot": 2_000.0,
                "prov_rej": 200.0,
                "remov_tot": 5_000.0,
            },
            {
                "eavs_row_id": "2024:MN:2705300000",
                "Year": 2024,
                "State_Abbr": "MN",
                "FIPSCode": "2705300000",
                "Jurisdiction_Name": "HENNEPIN",
                "county_fips": "27053",
                "turnout_tot": 650_000.0,
                "regist_tot": 800_000.0,
                "mail_ret": 200_000.0,
                "mail_rej_tot": 1_000.0,
                "prov_tot": 100.0,
                "prov_rej": 10.0,
                "remov_tot": 8_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "county_fips_2022": ts_df["county_fips"],
                "county_fips_2020": ts_df["county_fips"],
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # Crosswalk: AK at-large 0200, DE at-large 1000, RI multi-CD 4401/4402, NY Manhattan 3612,
    # and MN Hennepin split 52% MN-05 (2705) / 48% MN-03 (2703).
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid": "0200",
                    "State_Abbr": "AK",
                    "county_fips_2022": "02020",
                    "vap20": 550_000,
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "cd_geoid": "1000",
                    "State_Abbr": "DE",
                    "county_fips_2022": "10001",
                    "vap20": 780_000,
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "cd_geoid": "4401",
                    "State_Abbr": "RI",
                    "county_fips_2022": "44007",
                    "vap20": 430_000,
                    "county_vap_share_in_cd": 0.50,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "4402",
                    "State_Abbr": "RI",
                    "county_fips_2022": "44007",
                    "vap20": 430_000,
                    "county_vap_share_in_cd": 0.50,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "3612",
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "vap20": 600_000,
                    "county_vap_share_in_cd": 0.50,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "3610",
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "vap20": 600_000,
                    "county_vap_share_in_cd": 0.50,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "2705",
                    "State_Abbr": "MN",
                    "county_fips_2022": "27053",
                    "vap20": 520_000,
                    "county_vap_share_in_cd": 0.52,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "cd_geoid": "2703",
                    "State_Abbr": "MN",
                    "county_fips_2022": "27053",
                    "vap20": 480_000,
                    "county_vap_share_in_cd": 0.48,
                    "is_split_county": True,
                },
            ]
        ),
        extra / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/vap_revb"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # BLOCKER-3: NYC 2026 Manhattan (36061) has BOTH 4.2M nyc_ed general AND 20k nyc_rcv primary!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "ballots_cast": 4_200_000,
                    "explicit_undervotes": 380_000,
                    "explicit_overvotes": 20_000,
                    "residual_votes": 400_000,
                }
            ]
        ),
        extra / "nyc_edlevel_residual_votes.parquet",
        source_urls=["https://example.test/nyc_ed_2026"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "rcv_rounds": 4,
                    "ballots_cast": 20_000,
                    "undervotes": 1_000,
                    "overvotes": 200,
                    "residual_votes": 1_200,
                    "rcv_exhausted_ballots": 1_000,
                }
            ]
        ),
        extra / "nyc_rcv_cvr_exhaustion.parquet",
        source_urls=["https://example.test/nyc_rcv_2026"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # MAJOR-2: AK 2024 mixed non-RCV (is_rcv=False), 1-round RCV (rcv_rounds=1), and multi-round
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "is_rcv": False,
                    "rcv_rounds": 0,
                    "ballots_cast": 4_000_000,
                    "undervotes": 400_000,
                    "overvotes": 0,
                    "residual_votes": 400_000,
                    "rcv_exhausted_ballots": 0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "is_rcv": True,
                    "rcv_rounds": 1,
                    "ballots_cast": 600_000,
                    "undervotes": 30_000,
                    "overvotes": 0,
                    "residual_votes": 30_000,
                    "rcv_exhausted_ballots": 0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "AK",
                    "is_rcv": True,
                    "rcv_rounds": 4,
                    "ballots_cast": 400_000,
                    "undervotes": 10_000,
                    "overvotes": 0,
                    "residual_votes": 10_000,
                    "rcv_exhausted_ballots": 20_000,
                },
            ]
        ),
        extra / "ak_cvr_rcv_summary.parquet",
        source_urls=["https://example.test/ak_mixed_rcv"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # MINOR-3: Kuriwaki 2020 STATEWIDE DE (at-large, keep!) vs RI (multi-CD, exclude!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "DE",
                    "county_fips_2020": None,
                    "county_name": "STATEWIDE",
                    "ballots_cast": 1_500_000,
                    "undervotes": 40_000,
                    "overvotes": 500,
                    "residual_votes": 40_500,
                },
                {
                    "Year": 2020,
                    "State_Abbr": "RI",
                    "county_fips_2020": None,
                    "county_name": "STATEWIDE",
                    "ballots_cast": 1_500_000,
                    "undervotes": 45_000,
                    "overvotes": 500,
                    "residual_votes": 45_500,
                },
            ]
        ),
        extra / "kuriwaki_2020_cvr_county.parquet",
        source_urls=["https://example.test/kur_sw"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # MINOR-6: Minneapolis 2025 RCV must route strictly to MN-05 (2705), NOT suburban MN-03 (2703)!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2025,
                    "county_fips_2022": "27053",
                    "ballots": 700_000,
                    "undervote_ballots": 100_000,
                    "overvote_ballots": 700,
                }
            ]
        ),
        extra / "minneapolis_rcv_cvrs_2009_2025_unified.parquet",
        source_urls=["https://example.test/mpls_direct"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # MAJOR-3: NOAA GHCN row with NaN precip & NaN tmin but upstream False booleans -> MUST be NA!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "36061",
                    "ed_station_count": 2,
                    "ed_prcp_mean_mm": None,
                    "ed_rain_any_flag": False,
                    "ed_heavy_rain_flag": False,
                    "ed_snow_mean_mm": None,
                    "ed_tmax_mean_c": None,
                    "ed_tmin_mean_c": None,
                    "ed_freeze_flag": False,
                    "ev_prcp_mean_daily_mm": 1.0,
                    "ev_rainy_day_share": 0.2,
                    "ev_snow_day_share": 0.0,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "27053",
                    "ed_station_count": 3,
                    "ed_prcp_mean_mm": 0.0,
                    "ed_rain_any_flag": False,
                    "ed_heavy_rain_flag": False,
                    "ed_snow_mean_mm": 0.0,
                    "ed_tmax_mean_c": 8.0,
                    "ed_tmin_mean_c": -2.0,
                    "ed_freeze_flag": True,
                    "ev_prcp_mean_daily_mm": 0.5,
                    "ev_rainy_day_share": 0.1,
                    "ev_snow_day_share": 0.0,
                },
            ]
        ),
        extra / "noaa_ghcn_election_day_county_2004_2026.parquet",
        source_urls=["https://example.test/noaa_mask"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # MINOR-4: FVAP 2014 administrative leo_* rows MUST NOT mix into national voter survey records!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "fvap_cycle_year": 2014,
                    "fvap_survey_series": "leo_jurisdiction",
                    "table_scope": "jurisdiction_imputed",
                    "fvap_source_table": "2014_leo.xlsx",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": 7_702,
                },
                {
                    "fvap_cycle_year": 2024,
                    "fvap_survey_series": "adm",
                    "table_scope": "survey_adm",
                    "fvap_source_table": "2024_adm.xlsx",
                    "state_raw": "NATIONAL_OR_UNSPECIFIED",
                    "record_count": 5_564,
                },
            ]
        ),
        extra / "fvap_pevs_uocava.parquet",
        source_urls=["https://example.test/fvap_scope"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Check Mart 1 (MINOR-4)
    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(data_dir, extra_roots=(extra,), tier="C")[
            "parquet_path"
        ]
    ).set_index(["Year", "State_Abbr"])
    assert pd.isna(m1.loc[(2014, "DE"), "fvap_pevs_national_uocava_records"])
    assert int(m1.loc[(2024, "NY"), "fvap_pevs_national_uocava_records"]) == 5_564

    # Check Mart 4 (MAJOR-3)
    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, extra_roots=(extra,), tier="C")[
            "parquet_path"
        ]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2024, "36061"), "ghcn_ed_rain_any_flag"])
    assert pd.isna(m4.loc[(2024, "36061"), "ghcn_ed_heavy_rain_flag"])
    assert pd.isna(m4.loc[(2024, "36061"), "ghcn_ed_freeze_flag"])
    assert bool(m4.loc[(2024, "27053"), "ghcn_ed_rain_any_flag"]) is False
    assert bool(m4.loc[(2024, "27053"), "ghcn_ed_freeze_flag"]) is True

    # Check Mart 8 (BLOCKER-3, MAJOR-2, MINOR-3, MINOR-6)
    m8_res = build_mart_8_cd_rollups_cvr_forensics(data_dir, extra_roots=(extra,), tier="C")
    m8 = pd.read_parquet(m8_res["parquet_path"]).set_index(
        ["Year", "congress", "cd_geoid", "metric_name"]
    )
    # BLOCKER-3: NY-12 (50% of Manhattan) keeps 2.1M general ballots & 10k RCV ballots separately!
    ny12_26 = m8.loc[(2026, 119, "3612", "cvr_forensics_only")]
    assert float(ny12_26["cvr_ballot_contest_evaluations"]) == pytest.approx(2_100_000.0)
    assert float(ny12_26["cvr_residual_votes"]) == pytest.approx(200_000.0)
    assert float(ny12_26["cvr_residual_vote_rate"]) == pytest.approx(400_000.0 / 4_200_000.0)
    assert float(ny12_26["cvr_rcv_ballots_cast"]) == pytest.approx(10_000.0)
    assert float(ny12_26["cvr_rcv_exhausted_ballots"]) == pytest.approx(500.0)
    assert float(ny12_26["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.05)
    assert str(ny12_26["cvr_sources"]) == "nyc_ed_cvr;nyc_rcv_cvr"

    # MAJOR-2: AK 2024 exhaustion rate = 20k / 400k = 5.0% (NOT diluted by 4.6M non-RCV/1-round!)
    ak24 = m8.loc[(2024, 119, "0200", "cvr_forensics_only")]
    assert float(ak24["cvr_ballot_contest_evaluations"]) == pytest.approx(5_000_000.0)
    assert float(ak24["cvr_rcv_ballots_cast"]) == pytest.approx(400_000.0)
    assert float(ak24["cvr_rcv_exhausted_ballots"]) == pytest.approx(20_000.0)
    assert float(ak24["cvr_rcv_exhaustion_rate"]) == pytest.approx(0.05)

    # MINOR-3: Kuriwaki 2020 DE STATEWIDE retained on 1000; RI multi-CD NOT attached!
    de20 = m8.loc[(2020, 119, "1000", "cvr_forensics_only")]
    assert float(de20["cvr_ballot_contest_evaluations"]) == pytest.approx(1_500_000.0)
    assert str(de20["cvr_sources"]) == "kuriwaki_2020"
    assert (2020, 119, "4401", "cvr_forensics_only") not in m8.index
    assert (2020, 119, "4402", "cvr_forensics_only") not in m8.index

    # MINOR-6: Minneapolis 2025 routed strictly to MN-05 (2705) with ZERO smear into MN-03 (2703)!
    mn05_25 = m8.loc[(2025, 119, "2705", "cvr_forensics_only")]
    assert float(mn05_25["cvr_ballot_contest_evaluations"]) == pytest.approx(700_000.0)
    assert str(mn05_25["weight_basis"]) == "direct_cd_city_scoped"
    assert float(mn05_25["exact_share"]) == pytest.approx(1.0)
    assert bool(mn05_25["requires_manski_bounds"]) is False
    assert (2025, 119, "2703", "cvr_forensics_only") not in m8.index

    # Verify ODCS Arrow parity on updated Mart 8 schema (with cvr_rcv_ballots_cast)
    assert_odcs_arrow_parity(
        m8_res["parquet_path"],
        build_odcs_contract_from_parquet(
            m8_res["parquet_path"], DATASET_SPECS["mart_8_cd_rollups_cvr_forensics"]
        ),
    )


def test_marts_p0_p1_invariants_block_vap_nullable_tribal_pairwise_rates_and_dim_fks(
    tmp_path: Path,
) -> None:
    """Verify all 4 live Mart fixes + Mart 1/spine/FK invariants end-to-end."""
    # 0. Zero non-PK eavs_geo_bridge FKs across all 8 Mart DatasetSpecs
    for mkey, mspec in DATASET_SPECS.items():
        for rel in mspec.relationships:
            assert rel.to_dataset != "eavs_geo_bridge", f"{mkey} still targets eavs_geo_bridge"

    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    # Stage multi-MCD partial-reporting county (CT 09180 spanning 09011 & 09015), WI dropped MCD,
    # SD 46102 Oglala Lakota, and CA 06037 across 2020 + 2024 for retrojected-boundary & VAP tests.
    ts_rows = [
        # CT 09180 town 1 (legacy 09011): reports both mail_trans_tot & mail_ret cleanly (100/200)
        {
            "eavs_row_id": "2024|CT|0901152280|NEW LONDON TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0901152280",
            "Jurisdiction_Name": "NEW LONDON TOWN",
            "turnout_tot": 10_000.0,
            "regist_tot": 20_000.0,
            "regist_actv": 19_000.0,
            "mail_trans_tot": 200.0,
            "mail_ret": 100.0,
            "mail_rej_tot": 10,
            "remov_tot": 1_000.0,
            "remov_novote": 200,
        },
        # CT 09180 town 2 (legacy 09015): reports mail_ret=500 with NULL mail_trans_tot ->
        # raw sum would give mail_return_rate = 600/200 = 3.0 (>1.0 leak)!
        {
            "eavs_row_id": "2024|CT|0901580000|VOLUNTOWN TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0901580000",
            "Jurisdiction_Name": "VOLUNTOWN TOWN",
            "turnout_tot": 5_000.0,
            "regist_tot": 10_000.0,
            "regist_actv": 9_500.0,
            "mail_trans_tot": float("nan"),
            "mail_ret": 500.0,
            "mail_rej_tot": 600,  # N > D anomaly on town 2!
            "remov_tot": 15_000.0,  # N > D purge anomaly on town 2!
            "remov_novote": 12_000,  # N > D A12e anomaly on town 2!
        },
        # WI single-county MCD + WI multi-county dropped MCD (county_fips_2022=None, 20% voters)
        {
            "eavs_row_id": "2024|WI|55025|MADISON - DANE COUNTY|1",
            "Year": 2024,
            "State_Abbr": "WI",
            "FIPSCode": "55025",
            "Jurisdiction_Name": "MADISON - DANE COUNTY",
            "turnout_tot": 60_000.0,
            "regist_tot": 80_000.0,
            "regist_actv": 78_000.0,
            "mail_trans_tot": 10_000.0,
            "mail_ret": 8_000.0,
            "mail_rej_tot": 80,
            "remov_tot": 2_000.0,
            "remov_novote": 400,
        },
        {
            "eavs_row_id": "2024|WI|55999|WHITEWATER - MULTIPLE COUNTIES|1",
            "Year": 2024,
            "State_Abbr": "WI",
            "FIPSCode": "55999",
            "Jurisdiction_Name": "WHITEWATER - MULTIPLE COUNTIES",
            "turnout_tot": 15_000.0,
            "regist_tot": 20_000.0,
            "regist_actv": 19_000.0,
            "mail_trans_tot": 2_000.0,
            "mail_ret": 1_500.0,
            "mail_rej_tot": 15,
            "remov_tot": 500.0,
            "remov_novote": 100,
        },
        # SD 46102 Oglala Lakota County (previously blinded by CDC WONDER 46113 mismatch!)
        {
            "eavs_row_id": "2024|SD|4610200000|OGLALA LAKOTA COUNTY|1",
            "Year": 2024,
            "State_Abbr": "SD",
            "FIPSCode": "4610200000",
            "Jurisdiction_Name": "OGLALA LAKOTA COUNTY",
            "turnout_tot": 3_000.0,
            "regist_tot": 8_000.0,
            "regist_actv": 7_000.0,
            "mail_trans_tot": 500.0,
            "mail_ret": 400.0,
            "mail_rej_tot": 4,
            "remov_tot": 900.0,
            "remov_novote": 100,
        },
        # CA 06037 Los Angeles County in BOTH 2020 (retrojected) and 2024 (in-decade)
        {
            "eavs_row_id": "2020|CA|0603700000|LOS ANGELES COUNTY|1",
            "Year": 2020,
            "State_Abbr": "CA",
            "FIPSCode": "0603700000",
            "Jurisdiction_Name": "LOS ANGELES COUNTY",
            "turnout_tot": 4_000_000.0,
            "regist_tot": 5_600_000.0,
            "regist_actv": 5_400_000.0,
            "mail_trans_tot": 5_000_000.0,
            "mail_ret": 3_000_000.0,
            "mail_rej_tot": 30_000,
            "remov_tot": 200_000.0,
            "remov_novote": 50_000,
        },
        {
            "eavs_row_id": "2024|CA|0603700000|LOS ANGELES COUNTY|1",
            "Year": 2024,
            "State_Abbr": "CA",
            "FIPSCode": "0603700000",
            "Jurisdiction_Name": "LOS ANGELES COUNTY",
            "turnout_tot": 3_800_000.0,
            "regist_tot": 5_700_000.0,
            "regist_actv": 5_500_000.0,
            "mail_trans_tot": 5_200_000.0,
            "mail_ret": 3_100_000.0,
            "mail_rej_tot": 31_000,
            "remov_tot": 210_000.0,
            "remov_novote": 55_000,
        },
    ]
    write_parquet_atomic(pd.DataFrame(ts_rows), data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024|CT|0901152280|NEW LONDON TOWN|1",
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "FIPSCode": "0901152280",
                    "county_fips_2020": "09011",
                    "county_fips_2022": "09180",
                },
                {
                    "eavs_row_id": "2024|CT|0901580000|VOLUNTOWN TOWN|1",
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "FIPSCode": "0901580000",
                    "county_fips_2020": "09015",
                    "county_fips_2022": "09180",
                },
                {
                    "eavs_row_id": "2024|WI|55025|MADISON - DANE COUNTY|1",
                    "Year": 2024,
                    "State_Abbr": "WI",
                    "FIPSCode": "55025",
                    "county_fips_2020": "55025",
                    "county_fips_2022": "55025",
                },
                {
                    "eavs_row_id": "2024|WI|55999|WHITEWATER - MULTIPLE COUNTIES|1",
                    "Year": 2024,
                    "State_Abbr": "WI",
                    "FIPSCode": "55999",
                    "county_fips_2020": None,
                    "county_fips_2022": None,
                },
                {
                    "eavs_row_id": "2024|SD|4610200000|OGLALA LAKOTA COUNTY|1",
                    "Year": 2024,
                    "State_Abbr": "SD",
                    "FIPSCode": "4610200000",
                    "county_fips_2020": "46102",
                    "county_fips_2022": "46102",
                },
                {
                    "eavs_row_id": "2020|CA|0603700000|LOS ANGELES COUNTY|1",
                    "Year": 2020,
                    "State_Abbr": "CA",
                    "FIPSCode": "0603700000",
                    "county_fips_2020": "06037",
                    "county_fips_2022": "06037",
                },
                {
                    "eavs_row_id": "2024|CA|0603700000|LOS ANGELES COUNTY|1",
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "FIPSCode": "0603700000",
                    "county_fips_2020": "06037",
                    "county_fips_2022": "06037",
                },
            ]
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "WI",
                    "cvap_est": 90_000,
                    "turnout_rate": 0.75,
                    "turnout_rate_cvap": 0.83,
                    "active_registration_rate": 1.08,  # > 1.0 flag trigger!
                },
                {
                    "Year": 2024,
                    "State_Abbr": "SD",
                    "cvap_est": 10_000,
                    "turnout_rate": 0.375,
                    "turnout_rate_cvap": 0.30,
                    "active_registration_rate": 0.70,
                },
            ]
        ),
        data_dir / "processed" / "state_rates.parquet",
    )

    # Stage legacy unbridged expected_churn (SD 46113 deaths separated from SD 46102 migration)
    t_c = data_dir / "external" / "companions_local"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "46102",
                    "migration_outflow_count": 200.0,
                    "adult_deaths_count": float("nan"),
                    "denominator_population": 8_000.0,
                    "expected_natural_churn_count": float("nan"),
                    "expected_natural_churn_rate": float("nan"),
                    "churn_components_complete": False,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "46113",
                    "migration_outflow_count": float("nan"),
                    "adult_deaths_count": 100.0,
                    "denominator_population": float("nan"),
                    "expected_natural_churn_count": float("nan"),
                    "expected_natural_churn_rate": float("nan"),
                    "churn_components_complete": False,
                },
            ]
        ),
        t_c / "equity_public" / "expected_churn" / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Stage tribal_aiannh with intentional NULL has_aiannh_overlap on CT 09180!
    tribal_df = pd.DataFrame(
        {
            "county_fips_2022": pd.Series(["09180", "46102"], dtype="string"),
            "state_fips": pd.Series(["09", "46"], dtype="string"),
            "State_Abbr": pd.Series(["CT", "SD"], dtype="string"),
            "has_aiannh_overlap": pd.Series([pd.NA, True], dtype="boolean"),
            "aiannh_land_area_share": pd.Series([float("nan"), 0.99], dtype="float64"),
            "aian_cvap_share": pd.Series([0.01, 0.92], dtype="float64"),
            "aiannh_tract_cvap_share": pd.Series([float("nan"), 0.99], dtype="float64"),
            "total_cvap_est": pd.Series([210_000, 9_000], dtype="Int64"),
            "race_schema_vintage": pd.Series(["spd15_1997", "spd15_1997"], dtype="string"),
        }
    )
    write_parquet_with_receipt(
        tribal_df,
        t_c / "equity_public" / "tribal_aiannh" / "tribal_aiannh_county_2024.parquet",
        source_urls=["https://example.test/tribal"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Stage block-VAP county_to_cd_vap_weights.parquet where VAP share (0.05) != land share (0.90)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid": "0623",
                    "State_Abbr": "CA",
                    "county_fips_2022": "06037",
                    "county_vap_share_in_cd": 0.05,
                    "county_land_share_in_cd": 0.90,
                    "vap20": 350_000,
                    "is_split_county": True,
                }
            ]
        ),
        extra_root / "5c_vap_polling_covars" / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/vap"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06037",
                    "ballots_cast": 1_000_000.0,
                    "undervotes": 10_000.0,
                    "overvotes": 2_000.0,
                    "residual_votes": 12_000.0,
                }
            ]
        ),
        extra_root / "cvr" / "ga_cvr_forensics.parquet",
        source_urls=["https://example.test/cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    res = build_all_marts(data_dir, extra_roots=(extra_root,), tier="C")

    # 1. Mart 1: >1.0 active registration rate flag
    m1 = pd.read_parquet(res["mart_1_turnout_residual_votes"]["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert bool(m1.loc[(2024, "WI"), "eavs_active_registration_rate_exceeds_one_flag"]) is True
    assert bool(m1.loc[(2024, "SD"), "eavs_active_registration_rate_exceeds_one_flag"]) is False

    # 2. Mart 2: pairwise strict-binomial rates block >1.0; CT 09180 county_fips_2020 is NULL;
    # WI dropped_muni_voter_share = 0.20 & is_partial_county_reporting = True!
    m2 = pd.read_parquet(res["mart_2_mail_rejection_lost_votes"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    ct2 = m2.loc[(2024, "09180")]
    assert pd.isna(ct2["county_fips_2020"]), "Multi-legacy-county CT PR must NOT use lossy .first()"
    assert bool(ct2["is_partial_county_reporting"]) is True
    assert str(ct2["county_rollup_completeness_tier"]) == "partial_intra_county"
    # Town 2 has N>D anomaly (mail_rej_tot > mail_ret), causing county mail_conservation_bad:
    # both mail_return_rate, mail_rejection_rate, and unreturned_mail_rate are masked to NA!
    assert pd.isna(ct2["eavs_mail_return_rate"])
    assert pd.isna(ct2["eavs_unreturned_mail_rate"])
    assert pd.isna(ct2["eavs_mail_rejection_rate"])
    assert (m2["eavs_mail_return_rate"].dropna() <= 1.0).all()
    assert (m2["eavs_mail_rejection_rate"].dropna() <= 1.0).all()
    wi2 = m2.loc[(2024, "55025")]
    assert float(wi2["dropped_muni_voter_share"]) == pytest.approx(0.20)
    assert bool(wi2["is_partial_county_reporting"]) is True

    # 3. Mart 3: pairwise strict-binomial purge/A12e rates block >1.0 AND SD 46113 -> 46102 bridged!
    m3 = pd.read_parquet(res["mart_3_list_maintenance_policy"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    ct3 = m3.loc[(2024, "09180")]
    # Town 2 has N>D anomalies (remov_tot & remov_novote > regist_tot) representing >= 20% of
    # county voters, so both rates are honestly suppressed to NA and flagged partial_intra_county!
    assert pd.isna(ct3["eavs_purge_rate_tot"])
    assert pd.isna(ct3["eavs_a12e_nonvoting_removal_rate"])
    assert bool(ct3["is_partial_county_reporting"]) is True
    assert str(ct3["county_rollup_completeness_tier"]) == "partial_intra_county"
    sd3 = m3.loc[(2024, "46102")]
    assert float(sd3["expected_adult_deaths_count"]) == pytest.approx(100.0)
    assert float(sd3["expected_natural_churn_count"]) == pytest.approx(300.0)
    assert bool(sd3["churn_components_complete"]) is True
    assert float(sd3["purge_vs_expected_churn_ratio"]) == pytest.approx(
        (900.0 / 8_000.0) / (0.0375 * (2.0 - 0.0375))
    )
    assert bool(sd3["excess_purge_anomaly_flag"]) is False

    # 4. Mart 7: CT 09180 has_aiannh_overlap stays NULL (never False!) + race_schema_vintage
    m7 = pd.read_parquet(
        res["mart_7_equity_disability_tribal_litigation"]["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m7.loc[(2024, "09180"), "has_aiannh_overlap"])
    assert bool(m7.loc[(2024, "46102"), "has_aiannh_overlap"]) is True
    assert str(m7.loc[(2024, "09180"), "race_schema_vintage"]) == "spd15_1997"

    # 5. Mart 8: block-VAP weights (0.05) beat land share (0.90) + is_retrojected_boundary!
    m8 = pd.read_parquet(res["mart_8_cd_rollups_cvr_forensics"]["parquet_path"]).set_index(
        ["Year", "congress", "cd_geoid", "metric_name"]
    )
    ca24 = m8.loc[(2024, 119, "0623", "mail_rejection_rate")]
    assert str(ca24["weight_basis"]) == "block_vap_2020"
    assert bool(ca24["is_retrojected_boundary"]) is False
    assert bool(ca24["is_active_congress_boundary"]) is True
    # Weighted denominator = 0.05 * 3_100_000 = 155_000 (NOT 0.90 * 3_100_000 = 2_790_000!)
    assert float(ca24["cd_denom_weighted_est"]) == pytest.approx(155_000.0)
    # CVR ballots allocated via 0.05 block VAP = 50_000 on dedicated cvr_forensics_only row!
    ca24_cvr = m8.loc[(2024, 119, "0623", "cvr_forensics_only")]
    assert float(ca24_cvr["cvr_ballot_contest_evaluations"]) == pytest.approx(50_000.0)
    ca20 = m8.loc[(2020, 119, "0623", "mail_rejection_rate")]
    assert bool(ca20["is_retrojected_boundary"]) is True
    assert bool(ca20["is_active_congress_boundary"]) is False


def test_reconcile_expected_churn_bedford_va_coalescing_and_suppressed_fail_closed(
    tmp_path: Path,
) -> None:
    """Coalescing VA 51515 -> 51019 refreshes churn count/rate and fails closed on suppression."""
    from companions.mart import _reconcile_expected_churn_bitemporal

    legacy = pd.DataFrame(
        [
            # 2018: BOTH 51019 and 51515 have mortality -> churn MUST recompute to 1350 (NOT 1300!)
            {
                "Year": 2018,
                "county_fips_2022": "51019",
                "migration_outflow_count": 500.0,
                "adult_deaths_count": 800.0,
                "denominator_population": 60_000.0,
                "expected_natural_churn_count": 1_300.0,
                "expected_natural_churn_rate": 1_300.0 / 60_000.0,
                "churn_components_complete": True,
                "is_mortality_suppressed": False,
            },
            {
                "Year": 2018,
                "county_fips_2022": "51515",
                "migration_outflow_count": float("nan"),
                "adult_deaths_count": 50.0,
                "denominator_population": float("nan"),
                "expected_natural_churn_count": float("nan"),
                "expected_natural_churn_rate": float("nan"),
                "churn_components_complete": False,
                "is_mortality_suppressed": False,
            },
            # 2020: 51515 mortality is suppressed -> MUST fail closed (NaN deaths/churn, False)
            {
                "Year": 2020,
                "county_fips_2022": "51019",
                "migration_outflow_count": 500.0,
                "adult_deaths_count": 800.0,
                "denominator_population": 60_000.0,
                "expected_natural_churn_count": 1_300.0,
                "expected_natural_churn_rate": 1_300.0 / 60_000.0,
                "churn_components_complete": True,
                "is_mortality_suppressed": False,
            },
            {
                "Year": 2020,
                "county_fips_2022": "51515",
                "migration_outflow_count": float("nan"),
                "adult_deaths_count": float("nan"),
                "denominator_population": float("nan"),
                "expected_natural_churn_count": float("nan"),
                "expected_natural_churn_rate": float("nan"),
                "churn_components_complete": False,
                "is_mortality_suppressed": True,
            },
        ]
    )
    out = _reconcile_expected_churn_bitemporal(legacy, data_dir=tmp_path).set_index(
        ["Year", "county_fips_2022"]
    )
    r18 = out.loc[(2018, "51019")]
    assert float(r18["adult_deaths_count"]) == pytest.approx(850.0)
    assert float(r18["expected_natural_churn_count"]) == pytest.approx(1_350.0)
    assert float(r18["expected_natural_churn_rate"]) == pytest.approx(1_350.0 / 60_000.0)
    assert bool(r18["churn_components_complete"]) is True

    r20 = out.loc[(2020, "51019")]
    assert pd.isna(r20["adult_deaths_count"])
    assert pd.isna(r20["expected_natural_churn_count"])
    assert pd.isna(r20["expected_natural_churn_rate"])
    assert bool(r20["churn_components_complete"]) is False


# ---------------------------------------------------------------------------
# Wave 3-A Dreams #2-#6 Mart Integration & KILL-Gate Regression Tests
# ---------------------------------------------------------------------------


def test_w3a_mart2_mail_funnel_usps_rollup_and_late_risk_kill_gate(tmp_path: Path) -> None:
    """Mart 2 filters domestic general funnel, prefers W41-W44 rollup, and enforces late KILL."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"Year": 2024, "State_Abbr": "NC", "county_fips_2022": "37001"},
            {"Year": 2024, "State_Abbr": "CA", "county_fips_2022": "06001"},
        ],
    )
    ext = data_dir / "external" / "companions_local" / "state_admin" / "mail_lifecycle"
    ext.mkdir(parents=True, exist_ok=True)

    # Funnel: primary, uocava, electronic, domestic_mail, mail_combined_unsplit
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "election_id": "2024_primary",
                    "State_Abbr": "NC",
                    "county_fips_2022": "37001",
                    "mail_channel": "domestic_mail",
                    "stage_1_requested": 9999,
                    "stage_3_mailed": 9999,
                    "stage_4_returned": 9000,
                    "stage_7_counted": 8900,
                    "rej_postal_late": 50,
                    "stage_6a_cured_accepted": 10,
                },
                {
                    "Year": 2024,
                    "election_id": "2024_general",
                    "State_Abbr": "NC",
                    "county_fips_2022": "37001",
                    "mail_channel": "uocava_mail",
                    "stage_1_requested": 300,
                    "stage_3_mailed": 300,
                    "stage_4_returned": 250,
                    "stage_7_counted": 248,
                    "rej_postal_late": 2,
                    "stage_6a_cured_accepted": 0,
                },
                {
                    "Year": 2024,
                    "election_id": "2024_general",
                    "State_Abbr": "NC",
                    "county_fips_2022": "37001",
                    "mail_channel": "domestic_mail",
                    "stage_1_requested": 6000,
                    "stage_3_mailed": 5000,
                    "stage_4_returned": 4000,
                    "stage_7_counted": 3900,
                    "rej_postal_late": 40,
                    "stage_6a_cured_accepted": 50,
                },
                {
                    "Year": 2024,
                    "election_id": "2024_general",
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "mail_channel": "electronic_accessible_other",
                    "stage_1_requested": 100,
                    "stage_3_mailed": 100,
                    "stage_4_returned": 90,
                    "stage_7_counted": 90,
                    "rej_postal_late": 0,
                    "stage_6a_cured_accepted": 0,
                },
                {
                    "Year": 2024,
                    "election_id": "2024_general",
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "mail_channel": "mail_combined_unsplit",
                    "stage_1_requested": 10000,
                    "stage_3_mailed": 10000,
                    "stage_4_returned": 7000,
                    "stage_7_counted": 6900,
                    "rej_postal_late": 70,
                    "stage_6a_cured_accepted": 20,
                },
            ]
        ),
        ext / "mail_lifecycle_funnel_7state.parquet",
    )

    # USPS SPM county rollup W41..W44 (plus out-of-window W30 that must be ignored)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "week": "2024-W30",
                    "county_fips_2022": "37001",
                    "mail_class": "election_mail",
                    "zcta3_count": 2,
                    "weighted_on_time_pct": 10.0,
                    "weighted_on_time_plus1_pct": 12.0,
                    "weighted_avg_days_to_deliver": 9.0,
                    "usps_mod_has_sdc_or_mpfr": False,
                },
                {
                    "Year": 2024,
                    "week": "2024-W41",
                    "county_fips_2022": "37001",
                    "mail_class": "election_mail",
                    "zcta3_count": 2,
                    "weighted_on_time_pct": 94.0,
                    "weighted_on_time_plus1_pct": 97.0,
                    "weighted_avg_days_to_deliver": 2.0,
                    "usps_mod_has_sdc_or_mpfr": True,
                },
                {
                    "Year": 2024,
                    "week": "2024-W42",
                    "county_fips_2022": "37001",
                    "mail_class": "election_mail",
                    "zcta3_count": 2,
                    "weighted_on_time_pct": 96.0,
                    "weighted_on_time_plus1_pct": 99.0,
                    "weighted_avg_days_to_deliver": 1.6,
                    "usps_mod_has_sdc_or_mpfr": False,
                },
            ]
        ),
        ext / "usps_spm_county_rollup.parquet",
    )

    # Mail late risk with KILL gate tripped on 37001 (even if raw predicted value injected!)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NC",
                    "county_fips_2022": "37001",
                    "return_channel_scope": "mail_only_excl_dropbox_uocava",
                    "postal_delay_risk_tier": "elevated",
                    "usps_sdc_active_flag": True,
                    "usps_mpfr_lpc_affected_flag": False,
                    "usps_suspended_po_count": 2,
                    "noaa_ev_storm_exposure_tier": "moderate",
                    "predicted_late_rejection_rate": 0.042,
                    "late_risk_model_kill_gate_passed": False,
                    "national_late_imputation_killed": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "return_channel_scope": "all_absentee_county_agg",
                    "postal_delay_risk_tier": "low",
                    "usps_sdc_active_flag": False,
                    "usps_mpfr_lpc_affected_flag": False,
                    "usps_suspended_po_count": 0,
                    "noaa_ev_storm_exposure_tier": "none",
                    "predicted_late_rejection_rate": None,
                    "late_risk_model_kill_gate_passed": False,
                    "national_late_imputation_killed": True,
                },
            ]
        ),
        ext / "mail_lifecycle_late_risk.parquet",
    )

    res = build_mart_2_mail_rejection_lost_votes(data_dir)
    m2 = pd.read_parquet(res["parquet_path"]).set_index("county_fips_2022")

    nc = m2.loc["37001"]
    assert nc["mail_funnel_channel"] == "domestic_mail"
    assert float(nc["mail_funnel_requested_count"]) == pytest.approx(6000.0)
    assert float(nc["mail_funnel_unreturned_rate"]) == pytest.approx(0.20)
    assert float(nc["mail_funnel_late_rejection_rate"]) == pytest.approx(0.01)
    assert float(nc["usps_spm_election_mail_ontime_pct"]) == pytest.approx(95.0)
    assert float(nc["usps_spm_election_mail_days_mean"]) == pytest.approx(1.8)
    assert bool(nc["usps_mod_has_sdc_or_mpfr"]) is True
    assert nc["postal_delay_risk_tier"] == "elevated"
    assert bool(nc["usps_sdc_active_flag"]) is True
    assert bool(nc["usps_mpfr_lpc_affected_flag"]) is False
    assert int(nc["usps_suspended_po_count"]) == 2
    assert nc["noaa_ev_storm_exposure_tier"] == "moderate"
    assert bool(nc["mail_late_risk_kill_gate_passed"]) is False
    # KILL gate honored: predicted late rate MUST be NULL!
    assert pd.isna(nc["mail_predicted_late_rate"])

    ca = m2.loc["06001"]
    assert ca["mail_funnel_channel"] == "mail_combined_unsplit"
    assert float(ca["mail_funnel_returned_count"]) == pytest.approx(7000.0)
    # Valid enum value "none" must be preserved, not coerced to NA.
    assert ca["noaa_ev_storm_exposure_tier"] == "none"


def test_w3a_mart3_sentinel_churn_and_self_reported_race_kill_gate(tmp_path: Path) -> None:
    """Mart 3 prefers sentinel_roll_panel, gates self-reported race gaps, and blocks BIRDiE."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"Year": 2024, "State_Abbr": "NC", "county_fips_2022": "37001"},
            {"Year": 2024, "State_Abbr": "NC", "county_fips_2022": "37003"},
            {"Year": 2024, "State_Abbr": "OH", "county_fips_2022": "39049"},
            {"Year": 2024, "State_Abbr": "AL", "county_fips_2022": "01001"},
        ],
    )
    ext = data_dir / "external" / "companions_local" / "state_admin" / "sentinel_churn"
    ext.mkdir(parents=True, exist_ok=True)

    # Anomaly scores: NC 37001 has BOTH eavs_a12_national and sentinel_roll_panel in 2024;
    # OH 39049 carries an unvalidated BIRDiE race gap that MUST be nulled!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "37001",
                    "State_Abbr": "NC",
                    "Year": 2024,
                    "data_source_tier": "eavs_a12_national",
                    "eric_status": "never_eric",
                    "window_days": 730.5,
                    "observed_removal_rate": 0.05,
                    "expected_demographic_churn_rate": 0.10,
                    "excess_churn_zscore": -0.5,
                    "eb_posterior_churn_rate": 0.051,
                    "nmf_reconstruction_residual": 0.01,
                    "is_churn_anomaly_flag": False,
                },
                {
                    "county_fips_2022": "37001",
                    "State_Abbr": "NC",
                    "Year": 2024,
                    "data_source_tier": "sentinel_roll_panel",
                    "eric_status": "never_eric",
                    "window_days": 769.0,
                    "observed_removal_rate": 0.08,
                    "expected_demographic_churn_rate": 0.11,
                    "excess_churn_zscore": 1.25,
                    "eb_posterior_churn_rate": 0.079,
                    "nmf_reconstruction_residual": 0.025,
                    "is_churn_anomaly_flag": False,
                },
                {
                    "county_fips_2022": "39049",
                    "State_Abbr": "OH",
                    "Year": 2024,
                    "data_source_tier": "eavs_a12_national",
                    "eric_status": "ex_eric",
                    "window_days": 730.5,
                    "observed_removal_rate": 0.12,
                    "expected_demographic_churn_rate": 0.09,
                    "excess_churn_zscore": 2.8,
                    "eb_posterior_churn_rate": 0.118,
                    "nmf_reconstruction_residual": 0.06,
                    "is_churn_anomaly_flag": True,
                    "black_vs_white_removal_gap_pp": 3.4,
                    "race_disparity_source": "birdie_unvalidated",
                    "birdie_gate_passed": False,
                },
                {
                    "county_fips_2022": "01001",
                    "State_Abbr": "AL",
                    "Year": 2024,
                    "data_source_tier": "eavs_a12_national",
                    "eric_status": "ex_eric",
                    "window_days": 730.5,
                    "observed_removal_rate": 0.06,
                    "expected_demographic_churn_rate": 0.07,
                    "excess_churn_zscore": -0.2,
                    "eb_posterior_churn_rate": 0.061,
                    "nmf_reconstruction_residual": 0.008,
                    "is_churn_anomaly_flag": False,
                },
            ]
        ),
        ext / "sentinel_churn_anomaly_scores.parquet",
    )

    # k >= 11 panel: NC 37001 unsuppressed WHITE (5%) & BLACK (8%) -> +3pp;
    # NC 37003 has a suppressed BLACK transition -> must fail closed to NULL!
    k11_rows = [
        # 37001 WHITE: 50 removed / 1000 total = 5.0%
        (
            "37001",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_active",
            "self_reported_race",
            "WHITE",
            950,
            False,
        ),
        (
            "37001",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_removed",
            "self_reported_race",
            "WHITE",
            50,
            False,
        ),
        # 37001 BLACK: 40 removed / 500 total = 8.0% -> gap = +3.0 pp
        (
            "37001",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_active",
            "self_reported_race",
            "BLACK",
            460,
            False,
        ),
        (
            "37001",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_removed",
            "self_reported_race",
            "BLACK",
            40,
            False,
        ),
        # 37003 WHITE unsuppressed, BLACK suppressed -> must stay NULL
        (
            "37003",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_active",
            "self_reported_race",
            "WHITE",
            900,
            False,
        ),
        (
            "37003",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_removed",
            "self_reported_race",
            "WHITE",
            30,
            False,
        ),
        (
            "37003",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_active",
            "self_reported_race",
            "BLACK",
            100,
            False,
        ),
        (
            "37003",
            "NC",
            "2022-11-08",
            "2024-11-05",
            "t0_panel",
            "active_to_removed",
            "self_reported_race",
            "BLACK",
            None,
            True,
        ),
    ]
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": c,
                    "State_Abbr": st,
                    "snapshot_t0_date": t0,
                    "snapshot_t1_date": t1,
                    "eric_status": "never_eric",
                    "cohort_group": cg,
                    "status_transition": tr,
                    "stratification_dim": sd,
                    "stratum_value": sv,
                    "voter_count": vc,
                    "county_t0_total": 1500,
                    "voter_churn_rate": (vc / 1500.0) if vc is not None else None,
                    "is_suppressed": sup,
                    "race_taxonomy_vintage": "state_voter_file_legacy",
                    "data_license": "CC0-1.0",
                }
                for c, st, t0, t1, cg, tr, sd, sv, vc, sup in k11_rows
            ]
        ),
        ext / "sentinel_voter_churn_k11.parquet",
    )

    res = build_mart_3_list_maintenance_policy(data_dir)
    m3 = pd.read_parquet(res["parquet_path"]).set_index("county_fips_2022")

    nc1 = m3.loc["37001"]
    assert nc1["sentinel_data_source_tier"] == "sentinel_roll_panel"
    assert float(nc1["voter_churn_rate"]) == pytest.approx(0.08)
    assert float(nc1["sentinel_churn_anomaly_z"]) == pytest.approx(1.25)
    assert float(nc1["sentinel_eb_posterior_churn_rate"]) == pytest.approx(0.079)
    assert float(nc1["sentinel_nmf_residual"]) == pytest.approx(0.025)
    assert int(nc1["sentinel_interval_days"]) == 769
    assert nc1["sentinel_race_disparity_source"] == "self_reported"
    assert float(nc1["sentinel_black_vs_white_removal_gap_pp"]) == pytest.approx(3.0)
    assert nc1["sentinel_source_license"] == "CC0-1.0"

    nc2 = m3.loc["37003"]
    assert pd.isna(nc2["sentinel_black_vs_white_removal_gap_pp"])

    oh = m3.loc["39049"]
    assert bool(oh["sentinel_churn_anomaly_flag"]) is True
    assert pd.isna(oh["sentinel_black_vs_white_removal_gap_pp"])
    assert oh["sentinel_race_disparity_source"] == "suppressed_kill_gate"

    # EAVS-only row with no race gap must keep sentinel_race_disparity_source strictly NULL.
    al = m3.loc["01001"]
    assert al["sentinel_data_source_tier"] == "eavs_a12_national"
    assert al["sentinel_source_license"] == "EAVS_PUBLIC_DOMAIN"
    assert pd.isna(al["sentinel_race_disparity_source"])
    assert pd.isna(al["sentinel_black_vs_white_removal_gap_pp"])


def test_w3a_mart4_ct_ces_bridge_shocks_telemetry_and_mrp_kill_gate(tmp_path: Path) -> None:
    """Mart 4 bridges CT CES, enforces MRP KILL gate, isolates LA coded scale & 2026 canary."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
            },
            {"Year": 2024, "State_Abbr": "CA", "county_fips_2022": "06037"},
            {"Year": 2024, "State_Abbr": "FL", "county_fips_2022": "12011"},
        ],
    )
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    ts_df["turnout_ed"] = 5_000.0
    ts_df.to_parquet(ts_p, index=False)
    ext = data_dir / "external" / "companions_local"
    (ext / "benchmarks" / "ces_stream").mkdir(parents=True, exist_ok=True)
    (ext / "shocks_polls" / "wait_times").mkdir(parents=True, exist_ok=True)

    # Legacy CT counties 09003 (Hartford) and 09013 (Tolland) in ces_county_year -> bridge to 09110!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09003",
                    "unweighted_n": 200,
                    "vv_turnout_rate": 0.70,
                    "self_turnout_rate": 0.80,
                    "mode_mail_absentee_share": 0.15,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09013",
                    "unweighted_n": 100,
                    "vv_turnout_rate": 0.76,
                    "self_turnout_rate": 0.85,
                    "mode_mail_absentee_share": 0.10,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12011",
                    "unweighted_n": 400,
                    "vv_turnout_rate": 0.65,
                    "self_turnout_rate": 0.75,
                    "mode_mail_absentee_share": 0.30,
                },
            ]
        ),
        ext / "benchmarks" / "ces_stream" / "ces_county_year.parquet",
    )

    # Shock features
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12011",
                    "consolidation_load_spike_gt100pct": True,
                    "distance_jump_gt025mi": True,
                    "catchment_radius_jump_miles": 0.45,
                    "site_load_spike_pct": 125.0,
                    "consolidation_shock_source": "eavs_2020_2024",
                    "density_calibrated_site_load": 1450.0,
                    "vote_center_indicator": False,
                    "ces_geo_bridged_ct_flag": False,
                },
            ]
        ),
        ext / "shocks_polls" / "wait_times" / "county_polling_shock_features.parquet",
    )

    # MRP with KILL gate tripped (must null synthetic mrp_wait_minutes_mean!)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12011",
                    "mrp_wait_mean_minutes": 24.5,
                    "mrp_point_estimates_killed": True,
                    "mrp_kill_gate_passed": False,
                },
            ]
        ),
        ext / "shocks_polls" / "wait_times" / "polling_wait_times_mrp_county.parquet",
    )

    # Telemetry: 2024 continuous FL 12011, 2024 coded LA 06037, AND 2026 off-cycle canary CT 09110
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "site_id": "fl:1",
                    "facility_name": "Broward Library",
                    "county_fips_2022": "12011",
                    "state_abbr": "FL",
                    "lat": 26.12,
                    "lon": -80.14,
                    "wait_minutes": 10.0,
                    "wait_category": None,
                    "wait_measurement_type": "continuous",
                    "people_in_line": 12,
                    "site_status": "Open",
                    "source_edit_utc": "2024-11-05T15:00:00Z",
                    "polled_utc": "2024-11-05T15:05:00Z",
                },
                {
                    "site_id": "fl:2",
                    "facility_name": "Broward Center",
                    "county_fips_2022": "12011",
                    "state_abbr": "FL",
                    "lat": 26.13,
                    "lon": -80.15,
                    "wait_minutes": 30.0,
                    "wait_category": None,
                    "wait_measurement_type": "continuous",
                    "people_in_line": 40,
                    "site_status": "Open",
                    "source_edit_utc": "2024-11-05T15:00:00Z",
                    "polled_utc": "2024-11-05T15:05:00Z",
                },
                {
                    "site_id": "la:1",
                    "facility_name": "LA Center 1",
                    "county_fips_2022": "06037",
                    "state_abbr": "CA",
                    "lat": 34.05,
                    "lon": -118.24,
                    "wait_minutes": 61.0,
                    "wait_category": "More than 1 hour",
                    "wait_measurement_type": "coded_interval_right_censored",
                    "people_in_line": 80,
                    "site_status": "Active",
                    "source_edit_utc": "2024-11-05T15:00:00Z",
                    "polled_utc": "2024-11-05T15:05:00Z",
                },
                {
                    "site_id": "la:2",
                    "facility_name": "LA Center 2",
                    "county_fips_2022": "06037",
                    "state_abbr": "CA",
                    "lat": 34.06,
                    "lon": -118.25,
                    "wait_minutes": 0.0,
                    "wait_category": "No wait time",
                    "wait_measurement_type": "coded_interval_right_censored",
                    "people_in_line": 0,
                    "site_status": "Active",
                    "source_edit_utc": "2024-11-05T15:00:00Z",
                    "polled_utc": "2024-11-05T15:05:00Z",
                },
                # Off-cycle 2026 canary with stale 2024 source_edit_utc -> MUST NOT leak into 2024!
                {
                    "site_id": "ct:1",
                    "facility_name": "Hartford Canary",
                    "county_fips_2022": "09110",
                    "state_abbr": "CT",
                    "lat": 41.76,
                    "lon": -72.68,
                    "wait_minutes": 99.0,
                    "wait_category": None,
                    "wait_measurement_type": "continuous",
                    "people_in_line": 99,
                    "site_status": "Open",
                    "source_edit_utc": "2024-11-05T12:00:00Z",
                    "polled_utc": "2026-12-19T09:11:27Z",
                },
            ]
        ),
        ext / "shocks_polls" / "wait_times" / "polling_wait_times_telemetry.parquet",
    )

    res = build_mart_4_polling_access_voter_exp(data_dir)
    m4 = pd.read_parquet(res["parquet_path"]).set_index("county_fips_2022")

    # CT 09110 bridged from legacy 09003/09013; 2026 canary did NOT contaminate 2024!
    ct = m4.loc["09110"]
    assert pd.notna(ct["ces_county_unweighted_n"]) and int(ct["ces_county_unweighted_n"]) > 0
    assert bool(ct["ces_geo_bridged_ct_flag"]) is True
    assert pd.isna(ct["polling_wait_minutes_live_mean"])
    assert pd.isna(ct["polling_wait_live_site_count"])

    # FL 12011: continuous telemetry + shocks attached; MRP KILL gate enforced!
    fl = m4.loc["12011"]
    assert float(fl["polling_wait_minutes_live_mean"]) == pytest.approx(20.0)
    assert int(fl["polling_wait_live_site_count"]) == 2
    assert fl["polling_wait_telemetry_scale_type"] == "continuous"
    assert bool(fl["consolidation_load_spike_gt100pct"]) is True
    assert bool(fl["distance_jump_gt025mi"]) is True
    assert pd.isna(fl["mrp_wait_minutes_mean"])
    assert bool(fl["mrp_kill_gate_passed"]) is False
    assert fl["wait_model_mode"] == "descriptive_shock_and_telemetry_only"

    # LA 06037: coded right-censored scale strictly excluded from continuous minutes!
    la = m4.loc["06037"]
    assert pd.isna(la["polling_wait_minutes_live_mean"])
    assert pd.isna(la["polling_wait_minutes_live_p90"])
    assert int(la["polling_wait_live_site_count"]) == 2
    assert float(la["polling_wait_coded_gt60min_share"]) == pytest.approx(0.50)
    assert la["polling_wait_telemetry_scale_type"] == "coded_interval_right_censored"


def test_w3a_mart6_harmonized_budgets_alfin_context_and_vendor_separation(tmp_path: Path) -> None:
    """Mart 6 enforces preferred budget source, zero ALFIN imputation, and NYC vendor exclusion."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"Year": 2024, "State_Abbr": "NY", "county_fips_2022": "36001"},
            {"Year": 2024, "State_Abbr": "NY", "county_fips_2022": "36061"},
            {"Year": 2024, "State_Abbr": "IL", "county_fips_2022": "17031"},
        ],
    )
    ext = data_dir / "external" / "companions_local" / "finance"
    ext.mkdir(parents=True, exist_ok=True)

    # Harmonized budgets: two rows for 36001 (only ny_osc_st3 has is_preferred_source=True)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36001",
                    "source_system": "mohr_general",
                    "coa_scope_grade": "election_only",
                    "spend_basis": "actual_expenditure",
                    "election_spend_operating_usd": None,
                    "election_spend_capital_usd": None,
                    "election_spend_total_usd": 999_999.0,
                    "cycle4_operating_spend_per_active_voter": None,
                    "cycle4_total_spend_per_active_voter": None,
                    "alfin_code89_general_gov_usd": 20_000_000.0,
                    "alfin_survey_kind": "annual_sample",
                    "election_share_of_county_budget": 0.005,
                    "is_headline_comparable": False,
                    "is_preferred_source": False,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36001",
                    "source_system": "ny_osc_st3",
                    "coa_scope_grade": "election_only",
                    "spend_basis": "actual_expenditure",
                    "election_spend_operating_usd": 2_000_000.0,
                    "election_spend_capital_usd": 500_000.0,
                    "election_spend_total_usd": 2_500_000.0,
                    "cycle4_operating_spend_per_active_voter": 12.5,
                    "cycle4_total_spend_per_active_voter": 15.0,
                    "alfin_code89_general_gov_usd": 25_000_000.0,
                    "alfin_survey_kind": "annual_sample",
                    "election_share_of_county_budget": 0.004,
                    "is_headline_comparable": True,
                    "is_preferred_source": True,
                },
            ]
        ),
        ext / "county_election_budgets_harmonized.parquet",
    )

    # ALFIN county units for 36061 (macro context ONLY -> ZERO imputed election_spend_*!)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "county_fips_2022": "36061",
                    "code_89_total_usd": 500_000_000.0,
                    "alfin_survey_kind": "annual_sample",
                }
            ]
        ),
        ext / "alfin_county_units.parquet",
    )

    # Vendor contracts: Cook 17031 has BOTH cash disbursement & ceiling award; NYC 3651000 is null
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "IL",
                    "county_fips_2022": "17031",
                    "jurisdiction_fips": "17031",
                    "jurisdiction_scope": "cook_county",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "DOMINION",
                    "award_or_paid_basis": "cash_disbursement",
                    "award_or_paid_usd": 1_200_000.0,
                    "rebrand_post_oct2025_flag": False,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "IL",
                    "county_fips_2022": "17031",
                    "jurisdiction_fips": "17031",
                    "jurisdiction_scope": "cook_county",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "RUNBECK",
                    "award_or_paid_basis": "contract_ceiling_award",
                    "award_or_paid_usd": 5_000_000.0,
                    "rebrand_post_oct2025_flag": False,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "NY",
                    "county_fips_2022": None,
                    "jurisdiction_fips": "3651000",
                    "jurisdiction_scope": "nyc_boe",
                    "is_multi_county_jurisdiction": True,
                    "vendor_canonical": "ES&S",
                    "award_or_paid_basis": "cash_disbursement",
                    "award_or_paid_usd": 115_520_000.0,
                    "rebrand_post_oct2025_flag": False,
                },
            ]
        ),
        ext / "election_vendor_checkbooks.parquet",
    )

    res = build_mart_6_governance_finance_shocks(data_dir)
    m6 = pd.read_parquet(res["parquet_path"]).set_index("county_fips_2022")

    alb = m6.loc["36001"]
    assert alb["finance_harmonized_source"] == "ny_osc_st3"
    assert float(alb["election_spend_operating_usd"]) == pytest.approx(2_000_000.0)
    assert float(alb["election_spend_capital_usd"]) == pytest.approx(500_000.0)
    assert float(alb["election_spend_total_usd"]) == pytest.approx(2_500_000.0)
    assert float(alb["cycle4_operating_spend_per_active_voter"]) == pytest.approx(12.5)
    assert bool(alb["is_headline_comparable"]) is True

    # Manhattan 36061: ALFIN macro context only, ZERO imputed spend, ZERO NYC vendor leak!
    nyc = m6.loc["36061"]
    assert float(nyc["alfin_code89_general_gov_usd"]) == pytest.approx(500_000_000.0)
    assert pd.isna(nyc["election_spend_total_usd"])
    assert pd.isna(nyc["election_spend_operating_usd"])
    assert pd.isna(nyc["vendor_contract_usd"])
    assert pd.isna(nyc["vendor_ceiling_award_usd"])

    # Cook 17031: cash disbursement strictly segregated from ceiling award!
    cook = m6.loc["17031"]
    assert float(cook["vendor_contract_usd"]) == pytest.approx(1_200_000.0)
    assert float(cook["vendor_ceiling_award_usd"]) == pytest.approx(5_000_000.0)
    assert int(cook["vendor_canonical_count"]) == 2


def test_w3a_mart8_precinct_spine_case_a_case_b_and_manski_helper(tmp_path: Path) -> None:
    """Verify build_county_cd_vap_from_precinct_weights, load_partitioned_dir, and Case A/B."""
    from companions.crosswalks.cd_sld_manski import (
        WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
        build_county_cd_vap_from_precinct_weights,
    )
    from companions.mart import _SourceTracker

    # 1. Pure-8-dep helper excludes ZZ slivers & zero-VAP rows and stamps NLCD weight basis.
    helper_in = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "cd_geoid_119": "0612",
                "block_vap_2020": 1000,
                "block_to_precinct_weight": 0.75,
            },
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "cd_geoid_119": "0614",
                "block_vap_2020": 500,
                "block_to_precinct_weight": 0.50,
            },
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "cd_geoid_119": "06ZZ",
                "block_vap_2020": 999,
                "block_to_precinct_weight": 1.0,
            },
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "cd_geoid_119": "0617",
                "block_vap_2020": 0,
                "block_to_precinct_weight": 1.0,
            },
        ]
    )
    cw_out = build_county_cd_vap_from_precinct_weights(helper_in, cd_col="cd_geoid_119")
    assert set(cw_out["cd_geoid_119"].tolist()) == {"0612", "0614"}
    assert cw_out["weight_basis"].unique().tolist() == [WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020]
    row12 = cw_out.loc[cw_out["cd_geoid_119"] == "0612"].iloc[0]
    assert float(row12["vap20"]) == pytest.approx(750.0)
    assert float(row12["county_vap_share_in_cd"]) == pytest.approx(0.75)

    # 2. Mart 8 Case B (no cd_geoid_119 in block weights): exact CD populated, split CD masked!
    data_b = tmp_path / "case_b"
    _stage_minimal_counties(
        data_b,
        [
            {"Year": 2024, "State_Abbr": "DE", "county_fips_2022": "10001"},
            {"Year": 2024, "State_Abbr": "CA", "county_fips_2022": "06001"},
        ],
    )
    ext_b = data_b / "external" / "companions_local"
    cw_dir_b = ext_b / "crosswalks" / "cd_vap"
    cw_dir_b.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        pd.DataFrame(
            [
                # DE 1000: unsplit exact CD (10001 -> 1000 with share 1.0)
                {
                    "congress": 119,
                    "State_Abbr": "DE",
                    "county_fips_2022": "10001",
                    "cd_geoid": "1000",
                    "vap20": 50_000.0,
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                # CA 0612 & 0614: split county 06001 (60% / 40%)
                {
                    "congress": 119,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "cd_geoid": "0612",
                    "vap20": 60_000.0,
                    "county_vap_share_in_cd": 0.60,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "cd_geoid": "0614",
                    "vap20": 40_000.0,
                    "county_vap_share_in_cd": 0.40,
                    "is_split_county": True,
                },
            ]
        ),
        cw_dir_b / "county_to_cd_vap_weights.parquet",
    )

    sp_b = ext_b / "crosswalks" / "precinct_block_spine"
    (sp_b / "precinct_crosswalk_2024").mkdir(parents=True, exist_ok=True)
    (sp_b / "precinct_block_weights_2024").mkdir(parents=True, exist_ok=True)
    for st, cfips, votes in (("DE", "10001", 8000.0), ("CA", "06001", 9000.0)):
        write_parquet_atomic(
            pd.DataFrame(
                [
                    {
                        "election_year": 2024,
                        "State_Abbr": st,
                        "county_fips_2022": cfips,
                        "precinct_id_canonical": f"2024:{st}:{cfips}:P1",
                        "qa_status": "PASS",
                        "is_geographic_precinct": True,
                        "votes_geographic_only": votes,
                        "votes_non_geo_quarantined": 0.0,
                        "votes_mode_reallocated": votes,
                        "das_small_area_risk_flag": False,
                        "race_taxonomy_vintage": "omb_1997",
                        "weight_basis": "block_vap_2020_exact_contain",
                    }
                ]
            ),
            sp_b / "precinct_crosswalk_2024" / f"state={st}.parquet",
        )
        write_parquet_atomic(
            pd.DataFrame(
                [
                    {
                        "election_year": 2024,
                        "State_Abbr": st,
                        "county_fips_2022": cfips,
                        "precinct_id_canonical": f"2024:{st}:{cfips}:P1",
                        "block_vap_2020": 5000,
                        "block_to_precinct_weight": 1.0,
                        "das_small_area_risk_flag": False,
                        "race_taxonomy_vintage": "omb_1997",
                    }
                ]
            ),
            sp_b / "precinct_block_weights_2024" / f"state={st}.parquet",
        )

    # Verify _SourceTracker.load_partitioned_dir isolates crosswalk vs block_weights strictly
    tr = _SourceTracker.discover(data_b)
    pcw_loaded = tr.load_partitioned_dir("pcw", "precinct_crosswalk_2024")
    pbw_loaded = tr.load_partitioned_dir("pbw", "precinct_block_weights_2024")
    assert "votes_geographic_only" in pcw_loaded.columns
    assert "block_to_precinct_weight" not in pcw_loaded.columns
    assert "block_to_precinct_weight" in pbw_loaded.columns
    assert "votes_geographic_only" not in pbw_loaded.columns

    res_b = build_mart_8_cd_rollups_cvr_forensics(data_b)
    m8_b = pd.read_parquet(res_b["parquet_path"])
    m8_b = m8_b[m8_b["metric_name"] == "turnout_rate_registered"].set_index("cd_geoid")
    assert m8_b.loc["1000", "precinct_spine_join_level"] == "county_exact_cd_only"
    assert float(m8_b.loc["1000", "precinct_spine_geographic_votes"]) == pytest.approx(8000.0)
    assert float(m8_b.loc["1000", "precinct_spine_block_vap_2020"]) == pytest.approx(5000.0)
    assert m8_b.loc["0612", "precinct_spine_join_level"] == "county_split_masked"
    assert pd.isna(m8_b.loc["0612", "precinct_spine_geographic_votes"])
    assert pd.isna(m8_b.loc["0612", "precinct_spine_block_vap_2020"])

    # 3. Mart 8 Case A (with cd_geoid_119 in block weights): direct block-to-CD weights!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "precinct_id_canonical": "2024:CA:06001:P1",
                    "cd_geoid_119": "0612",
                    "block_vap_2020": 3000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "precinct_id_canonical": "2024:CA:06001:P1",
                    "cd_geoid_119": "0614",
                    "block_vap_2020": 2000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                },
            ]
        ),
        sp_b / "precinct_block_weights_2024" / "state=CA.parquet",
    )
    res_a = build_mart_8_cd_rollups_cvr_forensics(data_b)
    m8_a = pd.read_parquet(res_a["parquet_path"])
    m8_a = m8_a[m8_a["metric_name"] == "turnout_rate_registered"].set_index("cd_geoid")
    # Case A coalesces over Case B by cd_geoid without dropping DE's Case B diagnostics!
    assert m8_a.loc["0612", "precinct_spine_join_level"] == "block_to_cd_direct"
    assert m8_a.loc["0612", "weight_basis"] == WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020
    assert m8_a.loc["0612", "precinct_spine_weight_basis"] == WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020
    assert float(m8_a.loc["0612", "precinct_spine_block_vap_2020"]) == pytest.approx(3000.0)
    assert float(m8_a.loc["0612", "precinct_spine_geographic_votes"]) == pytest.approx(5400.0)
    assert float(m8_a.loc["0614", "precinct_spine_geographic_votes"]) == pytest.approx(3600.0)
    assert m8_a.loc["1000", "precinct_spine_join_level"] == "county_exact_cd_only"
    assert float(m8_a.loc["1000", "precinct_spine_geographic_votes"]) == pytest.approx(8000.0)
    assert float(m8_a.loc["1000", "precinct_spine_block_vap_2020"]) == pytest.approx(5000.0)


def test_w3a_mart2_no_2026_mod_lookahead_and_kleene_three_valued_or(tmp_path: Path) -> None:
    """Mart 2 blocks Year<=2024 static-2026 rollup leakage and enforces strict Kleene OR."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"Year": 2024, "State_Abbr": "AZ", "county_fips_2022": "04013"},
            {"Year": 2024, "State_Abbr": "CA", "county_fips_2022": "06037"},
            {"Year": 2024, "State_Abbr": "NC", "county_fips_2022": "37183"},
            {"Year": 2024, "State_Abbr": "FL", "county_fips_2022": "12086"},
            {"Year": 2026, "State_Abbr": "AZ", "county_fips_2022": "04013"},
        ],
    )
    ext = data_dir / "external" / "companions_local" / "state_admin" / "mail_lifecycle"
    ext.mkdir(parents=True, exist_ok=True)

    # Static 2026 usps_spm_county_rollup claims True on Year=2024 04013 & 06037 -> MUST NOT LEAK!
    # Year=2026 04013 is eligible for Year >= 2026 rollup fallback.
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "week": "2024-W41",
                    "county_fips_2022": "04013",
                    "mail_class": "election_mail",
                    "zcta3_count": 3,
                    "weighted_on_time_pct": 93.0,
                    "weighted_on_time_plus1_pct": 97.0,
                    "weighted_avg_days_to_deliver": 2.1,
                    "usps_mod_has_sdc_or_mpfr": True,
                },
                {
                    "Year": 2024,
                    "week": "2024-W41",
                    "county_fips_2022": "06037",
                    "mail_class": "election_mail",
                    "zcta3_count": 4,
                    "weighted_on_time_pct": 92.0,
                    "weighted_on_time_plus1_pct": 96.0,
                    "weighted_avg_days_to_deliver": 2.3,
                    "usps_mod_has_sdc_or_mpfr": True,
                },
                {
                    "Year": 2026,
                    "week": "2026-W41",
                    "county_fips_2022": "04013",
                    "mail_class": "election_mail",
                    "zcta3_count": 3,
                    "weighted_on_time_pct": 91.0,
                    "weighted_on_time_plus1_pct": 95.0,
                    "weighted_avg_days_to_deliver": 2.4,
                    "usps_mod_has_sdc_or_mpfr": True,
                },
            ]
        ),
        ext / "usps_spm_county_rollup.parquet",
    )

    # Time-aligned mail_lifecycle_late_risk:
    # - 2024 04013: (sdc=NA, mpfr=False) -> Kleene NA | False == pd.NA (NOT True, NOT False!)
    # - 2024 06037: (sdc=NA, mpfr=NA)    -> Kleene NA | NA == pd.NA
    # - 2024 37183: (sdc=NA, mpfr=True)  -> Kleene NA | True == True
    # - 2024 12086: (sdc=False, mpfr=False) -> Kleene False | False == False
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AZ",
                    "county_fips_2022": "04013",
                    "postal_delay_risk_tier": "elevated",
                    "usps_sdc_active_flag": pd.NA,
                    "usps_mpfr_lpc_affected_flag": False,
                    "usps_suspended_po_count": 0,
                    "noaa_ev_storm_exposure_tier": "none",
                    "late_risk_model_kill_gate_passed": False,
                    "national_late_imputation_killed": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06037",
                    "postal_delay_risk_tier": "elevated",
                    "usps_sdc_active_flag": pd.NA,
                    "usps_mpfr_lpc_affected_flag": pd.NA,
                    "usps_suspended_po_count": 0,
                    "noaa_ev_storm_exposure_tier": "none",
                    "late_risk_model_kill_gate_passed": False,
                    "national_late_imputation_killed": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "NC",
                    "county_fips_2022": "37183",
                    "postal_delay_risk_tier": "high",
                    "usps_sdc_active_flag": pd.NA,
                    "usps_mpfr_lpc_affected_flag": True,
                    "usps_suspended_po_count": 1,
                    "noaa_ev_storm_exposure_tier": "moderate",
                    "late_risk_model_kill_gate_passed": False,
                    "national_late_imputation_killed": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "postal_delay_risk_tier": "low",
                    "usps_sdc_active_flag": False,
                    "usps_mpfr_lpc_affected_flag": False,
                    "usps_suspended_po_count": 0,
                    "noaa_ev_storm_exposure_tier": "none",
                    "late_risk_model_kill_gate_passed": False,
                    "national_late_imputation_killed": True,
                },
            ]
        ),
        ext / "mail_lifecycle_late_risk.parquet",
    )

    res = build_mart_2_mail_rejection_lost_votes(data_dir)
    m2 = pd.read_parquet(res["parquet_path"]).set_index(["Year", "county_fips_2022"])

    assert pd.isna(m2.loc[(2024, "04013"), "usps_mod_has_sdc_or_mpfr"])
    assert pd.isna(m2.loc[(2024, "06037"), "usps_mod_has_sdc_or_mpfr"])
    assert bool(m2.loc[(2024, "37183"), "usps_mod_has_sdc_or_mpfr"]) is True
    assert bool(m2.loc[(2024, "12086"), "usps_mod_has_sdc_or_mpfr"]) is False
    # Year >= 2026 static rollup fallback remains allowed when late_risk is absent.
    assert bool(m2.loc[(2026, "04013"), "usps_mod_has_sdc_or_mpfr"]) is True


def test_w3a_mart6_alfin_denominator_guards_zero_and_unsampled_county_gov(tmp_path: Path) -> None:
    """Mart 6 uses prepare_alfin_county_denominator: zero <=0, zero unsampled, county-gov grain."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"Year": 2022, "State_Abbr": "OH", "county_fips_2022": "39049"},
            {"Year": 2024, "State_Abbr": "OH", "county_fips_2022": "39049"},
            {"Year": 2022, "State_Abbr": "AL", "county_fips_2022": "01001"},
            {"Year": 2022, "State_Abbr": "CT", "county_fips_2022": "09110"},
        ],
    )
    ext = data_dir / "external" / "companions_local" / "finance"
    ext.mkdir(parents=True, exist_ok=True)

    write_parquet_atomic(
        pd.DataFrame(
            [
                # 2022 OH 39049: census_5yr with has_county_gov=True -> MUST pick county_gov grain
                # (120M), NOT all-local-units (450M)!
                {
                    "Year": 2022,
                    "State_Abbr": "OH",
                    "county_fips_2022": "39049",
                    "coa_scope_grade": "general_admin_proxy",
                    "has_county_gov": True,
                    "alfin_survey_kind": "census_5yr",
                    "county_gov_code_89_total_usd": 120_000_000.0,
                    "code_89_total_usd": 450_000_000.0,
                    "county_gov_general_expenditure_usd": 900_000_000.0,
                    "total_general_expenditure_usd": 3_000_000_000.0,
                },
                # 2024 OH 39049: annual_sample with has_county_gov=False (unsampled county gov!) ->
                # MUST emit NaN rather than leaking small sampled municipalities (code_89=15M)!
                {
                    "Year": 2024,
                    "State_Abbr": "OH",
                    "county_fips_2022": "39049",
                    "coa_scope_grade": "general_admin_proxy",
                    "has_county_gov": False,
                    "alfin_survey_kind": "annual_sample",
                    "county_gov_code_89_total_usd": None,
                    "code_89_total_usd": 15_000_000.0,
                    "county_gov_general_expenditure_usd": None,
                    "total_general_expenditure_usd": 120_000_000.0,
                },
                # 2022 AL 01001: $0.00 Code 89 non-report -> MUST become NaN!
                {
                    "Year": 2022,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "coa_scope_grade": "general_admin_proxy",
                    "has_county_gov": True,
                    "alfin_survey_kind": "census_5yr",
                    "county_gov_code_89_total_usd": 0.0,
                    "code_89_total_usd": 0.0,
                    "county_gov_general_expenditure_usd": 50_000_000.0,
                    "total_general_expenditure_usd": 50_000_000.0,
                },
                # 2022 CT 09110: no county government in census_5yr -> all-units fallback allowed!
                {
                    "Year": 2022,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "coa_scope_grade": "general_admin_proxy",
                    "has_county_gov": False,
                    "alfin_survey_kind": "census_5yr",
                    "county_gov_code_89_total_usd": None,
                    "code_89_total_usd": 85_000_000.0,
                    "county_gov_general_expenditure_usd": None,
                    "total_general_expenditure_usd": 600_000_000.0,
                },
            ]
        ),
        ext / "alfin_county_units.parquet",
    )

    res = build_mart_6_governance_finance_shocks(data_dir)
    m6 = pd.read_parquet(res["parquet_path"]).set_index(["Year", "county_fips_2022"])

    assert float(m6.loc[(2022, "39049"), "alfin_code89_general_gov_usd"]) == pytest.approx(
        120_000_000.0
    )
    assert pd.isna(m6.loc[(2024, "39049"), "alfin_code89_general_gov_usd"])
    assert pd.isna(m6.loc[(2022, "01001"), "alfin_code89_general_gov_usd"])
    assert float(m6.loc[(2022, "09110"), "alfin_code89_general_gov_usd"]) == pytest.approx(
        85_000_000.0
    )
    # Zero <= 0.0 ALFIN values anywhere in Mart 6.
    c89 = m6["alfin_code89_general_gov_usd"].dropna()
    assert (c89 > 0.0).all()


def test_w3a_mart8_case_b_unsplit_cd_not_masked_when_eavs_exact_share_below_one(
    tmp_path: Path,
) -> None:
    """Unsplit CD with full spine coverage stays county_exact_cd_only even if EAVS exact_share<1."""
    data_dir = tmp_path / "data"
    # Unsplit 2-county CD (WV-01 = 5401): county 54001 reports provisional ballots (prov_tot=100),
    # county 54003 reports prov_tot=0 (so provisional_rejection_rate has exact_share < 0.999!).
    _stage_minimal_counties(
        data_dir,
        [
            {"Year": 2024, "State_Abbr": "WV", "county_fips_2022": "54001"},
            {"Year": 2024, "State_Abbr": "WV", "county_fips_2022": "54003"},
        ],
    )
    # Override prov_tot/prov_rej on 54003 to 0 so provisional_rejection_rate drops 54003 from EAVS.
    ts_path = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_path)
    ts_df.loc[ts_df["county_fips"] == "54003", ["prov_tot", "prov_rej"]] = 0.0
    write_parquet_atomic(ts_df, ts_path)

    ext = data_dir / "external" / "companions_local"
    cw_dir = ext / "crosswalks" / "cd_vap"
    cw_dir.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "State_Abbr": "WV",
                    "county_fips_2022": "54001",
                    "cd_geoid": "5401",
                    "vap20": 40_000.0,
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "State_Abbr": "WV",
                    "county_fips_2022": "54003",
                    "cd_geoid": "5401",
                    "vap20": 60_000.0,
                    "county_vap_share_in_cd": 1.0,
                    "is_split_county": False,
                },
            ]
        ),
        cw_dir / "county_to_cd_vap_weights.parquet",
    )

    sp = ext / "crosswalks" / "precinct_block_spine"
    (sp / "precinct_crosswalk_2024").mkdir(parents=True, exist_ok=True)
    (sp / "precinct_block_weights_2024").mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "WV",
                    "county_fips_2022": "54001",
                    "precinct_id_canonical": "2024:WV:54001:P1",
                    "qa_status": "PASS",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 12_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                    "weight_basis": "block_vap_2020_exact_contain",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "WV",
                    "county_fips_2022": "54003",
                    "precinct_id_canonical": "2024:WV:54003:P1",
                    "qa_status": "PASS",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 18_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                    "weight_basis": "block_vap_2020_exact_contain",
                },
            ]
        ),
        sp / "precinct_crosswalk_2024" / "state=WV.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "WV",
                    "county_fips_2022": "54001",
                    "precinct_id_canonical": "2024:WV:54001:P1",
                    "block_vap_2020": 40_000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "WV",
                    "county_fips_2022": "54003",
                    "precinct_id_canonical": "2024:WV:54003:P1",
                    "block_vap_2020": 60_000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                },
            ]
        ),
        sp / "precinct_block_weights_2024" / "state=WV.parquet",
    )

    res = build_mart_8_cd_rollups_cvr_forensics(data_dir)
    m8 = pd.read_parquet(res["parquet_path"])
    prov_row = m8[(m8["cd_geoid"] == "5401") & (m8["metric_name"] == "provisional_rejection_rate")]
    assert len(prov_row) == 1
    r = prov_row.iloc[0]
    assert bool(r["has_split_counties"]) is False
    assert r["precinct_spine_join_level"] == "county_exact_cd_only"
    assert float(r["precinct_spine_geographic_votes"]) == pytest.approx(30_000.0)
    assert float(r["precinct_spine_block_vap_2020"]) == pytest.approx(100_000.0)


def test_w3a_mart3_k11_provenance_does_not_overwrite_eavs_tier_and_mart4_ct_sum_conservation(
    tmp_path: Path,
) -> None:
    """Verify MINOR-4 (k11 scoped to sentinel_roll_panel) & MINOR-3 (CT CES sum conservation)."""
    # 1. MINOR-4: EAVS-tier anomaly row in 2024 must NOT inherit k11 snapshot dates or CC0 license.
    data3 = tmp_path / "m3"
    _stage_minimal_counties(
        data3, [{"Year": 2024, "State_Abbr": "NC", "county_fips_2022": "37001"}]
    )
    ext3 = data3 / "external" / "companions_local" / "state_admin" / "sentinel_churn"
    ext3.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "37001",
                    "State_Abbr": "NC",
                    "Year": 2024,
                    "data_source_tier": "eavs_a12_national",
                    "eric_status": "never_eric",
                    "window_days": 730.5,
                    "observed_removal_rate": 0.05,
                    "expected_demographic_churn_rate": 0.06,
                    "excess_churn_zscore": -0.3,
                    "eb_posterior_churn_rate": 0.051,
                    "nmf_reconstruction_residual": 0.01,
                    "is_churn_anomaly_flag": False,
                }
            ]
        ),
        ext3 / "sentinel_churn_anomaly_scores.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "37001",
                    "State_Abbr": "NC",
                    "snapshot_t0_date": "2022-11-08",
                    "snapshot_t1_date": "2024-11-05",
                    "eric_status": "never_eric",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_removed",
                    "stratification_dim": "overall",
                    "stratum_value": "ALL",
                    "voter_count": 50,
                    "county_t0_total": 1000,
                    "voter_churn_rate": 0.05,
                    "is_suppressed": False,
                    "race_taxonomy_vintage": "state_voter_file_legacy",
                    "data_license": "CC0-1.0",
                }
            ]
        ),
        ext3 / "sentinel_voter_churn_k11.parquet",
    )
    res3 = build_mart_3_list_maintenance_policy(data3)
    m3 = pd.read_parquet(res3["parquet_path"]).set_index("county_fips_2022")
    r3 = m3.loc["37001"]
    assert r3["sentinel_data_source_tier"] == "eavs_a12_national"
    assert r3["sentinel_source_license"] == "EAVS_PUBLIC_DOMAIN"
    assert pd.isna(r3["sentinel_snapshot_t0_date"])
    assert pd.isna(r3["sentinel_snapshot_t1_date"])

    # 2. MINOR-3: Largest-remainder CT CES bridging conserves statewide unweighted_n to exact 0.
    from companions.mart import _bridge_ces_ct_to_planning_regions

    data4 = tmp_path / "m4"
    _stage_minimal_counties(
        data4,
        [
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
            }
        ],
    )
    # Build a synthetic 1-legacy-county -> 3-PR split (1/3, 1/3, 1/3) on N=100 where independent
    # round() yields 33+33+33=99 (drift=-1), whereas largest-remainder yields 34+33+33=100!
    ces_in = pd.DataFrame(
        [
            {
                "Year": 2024,
                "county_fips_2022": "09003",
                "unweighted_n": 100.0,
                "vv_turnout_rate": 0.70,
                "self_turnout_rate": 0.80,
                "mode_mail_absentee_share": 0.15,
            }
        ]
    )
    fake_bridge = pd.DataFrame(
        [
            {
                "county_fips_2020": "09003",
                "county_fips_2022": "09110",
                "voter_share_of_2020_county": 1.0 / 3.0,
            },
            {
                "county_fips_2020": "09003",
                "county_fips_2022": "09120",
                "voter_share_of_2020_county": 1.0 / 3.0,
            },
            {
                "county_fips_2020": "09003",
                "county_fips_2022": "09130",
                "voter_share_of_2020_county": 1.0 / 3.0,
            },
        ]
    )
    from unittest.mock import patch

    with patch(
        "companions.mart.build_county_dimensions_and_bridge",
        return_value=(pd.DataFrame(), pd.DataFrame(), fake_bridge),
    ):
        bridged = _bridge_ces_ct_to_planning_regions(ces_in, data_dir=data4)
    assert int(bridged["ces_county_unweighted_n"].sum()) == 100
    assert sorted(bridged["ces_county_unweighted_n"].astype(int).tolist()) == [33, 33, 34]


def test_w7f_marts_2_3_4_6_upgrades_zero_lookahead_and_no_double_counting(tmp_path: Path) -> None:
    """Wave 7-F Marts 2, 3, 4, 6 integrate W7A/C/D/E cleanly with strict honesty & zero leaks."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            # 2016 rows (VA normal + CT Planning Region 09120 carrying legacy 09001 -> must mask!)
            {
                "Year": 2016,
                "State_Abbr": "VA",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
            },
            {
                "Year": 2016,
                "State_Abbr": "CT",
                "county_fips_2022": "09120",
                "county_fips_2020": "09001",
            },
            # 2022 rows (NC polling exit + IRS 990 cycle 2021+2022)
            {
                "Year": 2022,
                "State_Abbr": "NC",
                "county_fips_2022": "37183",
                "county_fips_2020": "37183",
            },
            # 2024 rows across VA, FL, MD, MI, WA, IL (Cook 17031), NC, AZ (Pima 04019), IN
            {
                "Year": 2024,
                "State_Abbr": "VA",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "regist_tot": 100_000.0,
                "mail_cure_tot": 200.0,
                "mail_cure_count": 150.0,
                "mail_cure_rej": 50.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "county_fips_2022": "12115",
                "county_fips_2020": "12115",
                "regist_tot": 80_000.0,
                "mail_cure_tot": float("nan"),
                "mail_cure_count": 80.0,
                "mail_cure_rej": 20.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "IN",
                "county_fips_2022": "18097",
                "county_fips_2020": "18097",
                "mail_cure_tot": 100.0,
                "mail_cure_count": float("nan"),
                "mail_cure_rej": 30.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "MD",
                "county_fips_2022": "24031",
                "county_fips_2020": "24031",
            },
            {
                "Year": 2024,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "regist_tot": 500_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "county_fips_2020": "53033",
                "regist_tot": 400_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "WA",
                "county_fips_2022": "53071",
                "county_fips_2020": "53071",
                "regist_tot": 40_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "IL",
                "county_fips_2022": "17031",
                "county_fips_2020": "17031",
            },
            {
                "Year": 2024,
                "State_Abbr": "NY",
                "county_fips_2022": "36061",
                "county_fips_2020": "36061",
            },
            {
                "Year": 2024,
                "State_Abbr": "DC",
                "county_fips_2022": "11001",
                "county_fips_2020": "11001",
            },
            {
                "Year": 2024,
                "State_Abbr": "NC",
                "county_fips_2022": "37183",
                "county_fips_2020": "37183",
            },
            {
                "Year": 2024,
                "State_Abbr": "AZ",
                "county_fips_2022": "04019",
                "county_fips_2020": "04019",
            },
            # 2026 row for USPS RTO gating & Tenex 2026 verification
            {
                "Year": 2026,
                "State_Abbr": "VA",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
            },
        ],
    )
    ext = data_dir / "external" / "companions_local"

    # W7-A: law_in_force_master_panel
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "VA",
                    "Year": 2024,
                    "has_tpm_election_row": True,
                    "has_covi_covid_snapshot": False,
                    "tpm_mail_cure": "notice_and_cure",
                    "tpm_mail_receipt_deadline": "postmark_grace",
                    "tpm_mail_automatic": "none",
                    "tpm_mail_eligibility": "no_excuse",
                    "tpm_voter_identification": "non_strict_non_photo",
                    "tpm_same_day_registration": "yes",
                    "tpm_automatic_registration": "yes",
                    "pre_election_judicial_events_count": 3,
                    "pre_election_scotus_shadow_orders_count": 1,
                    "pre_election_dd_emergency_count": 2,
                    "post_election_90d_dd_cases_count": 99,
                },
                {
                    "State_Abbr": "IN",
                    "Year": 2024,
                    "has_tpm_election_row": True,
                    "has_covi_covid_snapshot": False,
                    "tpm_mail_cure": "no_notice",
                    "tpm_mail_receipt_deadline": "election_day",
                    "tpm_mail_automatic": "none",
                    "tpm_mail_eligibility": "excuse_required",
                    "tpm_voter_identification": "strict_photo",
                    "tpm_same_day_registration": "no",
                    "tpm_automatic_registration": "no",
                    "pre_election_judicial_events_count": 0,
                    "pre_election_scotus_shadow_orders_count": 0,
                    "pre_election_dd_emergency_count": 0,
                    "post_election_90d_dd_cases_count": 5,
                },
                # Pre-TPM COVI-only row: NULL tpm_mail_cure MUST stay NULL (never masked to True!),
                # and literal policy category "none" on voter_identification MUST be preserved!
                {
                    "State_Abbr": "VA",
                    "Year": 2016,
                    "has_tpm_election_row": False,
                    "has_covi_covid_snapshot": False,
                    "tpm_mail_cure": pd.NA,
                    "tpm_mail_receipt_deadline": pd.NA,
                    "tpm_mail_automatic": pd.NA,
                    "tpm_mail_eligibility": pd.NA,
                    "tpm_voter_identification": pd.NA,
                    "covi_voter_identification_tier": "none",
                    "covi_no_all_mail_voting": 1.0,
                    "covi_absentee_excuse_req": 1.0,
                    "tpm_same_day_registration": pd.NA,
                    "tpm_automatic_registration": pd.NA,
                    "pre_election_judicial_events_count": 0,
                    "pre_election_scotus_shadow_orders_count": 0,
                    "pre_election_dd_emergency_count": 0,
                    "post_election_90d_dd_cases_count": 0,
                },
            ]
        ),
        ext / "policy" / "law_in_force" / "law_in_force_master_panel.parquet",
    )

    # W7-E: USPS RTO 2026 exposure + Jansa DORI + ERIC multistate panel
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "51013",
                    "State_Abbr": "VA",
                    "rto_gt50mi_res_share": 0.65,
                    "is_rto_gt50mi_majority_county": True,
                    "res_weighted_dist_to_hub_miles": 61.2,
                    "imb_probe_sampling_stratum": "high_rto",
                }
            ]
        ),
        ext / "state_admin" / "usps_rto_routing" / "usps_rto_county_exposure_2026.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame([{"State_Abbr": "VA", "Year": 2024, "fdori": 0.82}]),
        ext / "state_admin" / "eric_exit_panel" / "jansa_dori_2004_2024.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                # FL county: monthly removals flow summed across months
                {
                    "State_Abbr": "FL",
                    "geo_level": "county",
                    "county_fips_2022": "12115",
                    "Year": 2024,
                    "Month": 10,
                    "active_registered": float("nan"),
                    "removed_total": 300.0,
                    "eric_membership_status": "ex_eric",
                },
                {
                    "State_Abbr": "FL",
                    "geo_level": "county",
                    "county_fips_2022": "12115",
                    "Year": 2024,
                    "Month": 11,
                    "active_registered": float("nan"),
                    "removed_total": 450.0,
                    "eric_membership_status": "ex_eric",
                },
                # MD county: active stock prefers Nov (11) over Oct (10) - NEVER summed!
                {
                    "State_Abbr": "MD",
                    "geo_level": "county",
                    "county_fips_2022": "24031",
                    "Year": 2024,
                    "Month": 10,
                    "active_registered": 600_000.0,
                    "removed_total": float("nan"),
                    "eric_membership_status": "active_eric",
                },
                {
                    "State_Abbr": "MD",
                    "geo_level": "county",
                    "county_fips_2022": "24031",
                    "Year": 2024,
                    "Month": 11,
                    "active_registered": 612_000.0,
                    "removed_total": float("nan"),
                    "eric_membership_status": "active_eric",
                },
                # MD state removals MUST NOT broadcast onto MD county rows!
                {
                    "State_Abbr": "MD",
                    "geo_level": "state",
                    "county_fips_2022": pd.NA,
                    "Year": 2024,
                    "Month": 11,
                    "active_registered": float("nan"),
                    "removed_total": 99_999.0,
                    "eric_membership_status": "active_eric",
                },
                # VA state-only: supplies status flag ONLY, NEVER invents VA county numbers!
                {
                    "State_Abbr": "VA",
                    "geo_level": "state",
                    "county_fips_2022": pd.NA,
                    "Year": 2024,
                    "Month": 8,
                    "active_registered": 5_000_000.0,
                    "removed_total": 120_000.0,
                    "eric_membership_status": "ex_eric",
                },
            ]
        ),
        ext / "state_admin" / "eric_exit_panel" / "eric_exit_multistate_panel_2009_2026.parquet",
    )

    # W7-D: Chen 2016 + Tenex 2024/2026 + NC 2020-2026 polling places
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2020": "51013",
                    "election_year": 2016,
                    "county_waittime_avg_ebayes": 14.5,
                    "county_coef_ebayes": 2.1,
                    "county_waittime_n": 320,
                },
                {
                    "county_fips_2020": "09001",
                    "election_year": 2016,
                    "county_waittime_avg_ebayes": 18.0,
                    "county_coef_ebayes": 3.5,
                    "county_waittime_n": 200,
                },
            ]
        ),
        ext / "shocks_polls" / "wait_calibration_archives" / "chen_2016_county_wait_times.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "12115",
                    "election_date": "2024-11-05",
                    "voting_phase": "election_day",
                    "checkins_count": 1000,
                },
                {
                    "county_fips_2022": "12115",
                    "election_date": "2024-11-05",
                    "voting_phase": "election_day",
                    "checkins_count": 500,
                },
                {
                    "county_fips_2022": "12115",
                    "election_date": "2024-11-05",
                    "voting_phase": "early_voting",
                    "checkins_count": 9000,
                },
                # Early-voting-only county (04019): flag=True, ed_checkins_total=NULL!
                {
                    "county_fips_2022": "04019",
                    "election_date": "2024-11-05",
                    "voting_phase": "early_voting",
                    "checkins_count": 4000,
                },
                # 2025 off-cycle row must be ignored
                {
                    "county_fips_2022": "51013",
                    "election_date": "2025-11-04",
                    "voting_phase": "election_day",
                    "checkins_count": 777,
                },
            ]
        ),
        ext / "shocks_polls" / "tenex_electionlink" / "tenex_hourly_checkins_2024_2026.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                # Two precincts sharing one physical site S1 (exited), plus S2 (retained)
                {
                    "election_year": 2022,
                    "county_fips_2022": "37183",
                    "polling_place_id": "P1",
                    "site_key_norm": "S1",
                    "site_present_next_cycle": False,
                },
                {
                    "election_year": 2022,
                    "county_fips_2022": "37183",
                    "polling_place_id": "P2",
                    "site_key_norm": "S1",
                    "site_present_next_cycle": False,
                },
                {
                    "election_year": 2022,
                    "county_fips_2022": "37183",
                    "polling_place_id": "P3",
                    "site_key_norm": "S2",
                    "site_present_next_cycle": True,
                },
                # 2024 row with NULL next_cycle -> exit rate must remain NULL
                {
                    "election_year": 2024,
                    "county_fips_2022": "37183",
                    "polling_place_id": "P3",
                    "site_key_norm": "S2",
                    "site_present_next_cycle": pd.NA,
                },
            ]
        ),
        ext / "shocks_polls" / "wait_calibration_archives" / "nc_2020_2026_polling_places.parquet",
    )

    # Unified county_election_budgets_harmonized + election_vendor_checkbooks + IRS 990 + ALFIN
    write_parquet_atomic(
        pd.DataFrame(
            [
                # MI county_gov_only has is_preferred_source=False (never double-counted!)
                {
                    "Year": 2024,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_only",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 1_000_000.0,
                    "election_spend_operating_usd": 1_000_000.0,
                    "election_spend_capital_usd": 0.0,
                    "is_headline_comparable": False,
                    "is_preferred_source": False,
                    "data_quality_flag": "mi_county_clerk_partial_authority_excludes_munis",
                },
                {
                    "Year": 2024,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_plus_muni_twp_total",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 5_000_000.0,
                    "election_spend_operating_usd": 4_500_000.0,
                    "election_spend_capital_usd": 500_000.0,
                    "is_headline_comparable": True,
                    "is_preferred_source": True,
                    "data_quality_flag": pd.NA,
                },
                # VA boe_unreported_or_bundled -> is_preferred_source=False -> NULL spend!
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2022": "51013",
                    "source_system": "va_apa_comparative",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_or_independent_city_full_authority",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 0.0,
                    "election_spend_operating_usd": 0.0,
                    "election_spend_capital_usd": 0.0,
                    "is_headline_comparable": False,
                    "is_preferred_source": False,
                    "data_quality_flag": "boe_unreported_or_bundled",
                },
                # WA non_filer_audit_missing -> is_preferred_source=False -> NULL spend!
                {
                    "Year": 2024,
                    "State_Abbr": "WA",
                    "county_fips_2022": "53033",
                    "source_system": "wa_sao_bars",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_full_authority",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": float("nan"),
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": float("nan"),
                    "is_headline_comparable": False,
                    "is_preferred_source": False,
                    "data_quality_flag": "non_filer_audit_missing",
                },
                # WA headline comparable (53071 Walla Walla): budget share MUST divide by
                # alfin_total_direct_exp_usd (100M -> 0.01), NOT Code 89 (5M -> 0.20)!
                {
                    "Year": 2024,
                    "State_Abbr": "WA",
                    "county_fips_2022": "53071",
                    "source_system": "wa_sao_fit",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_full_authority",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 1_000_000.0,
                    "election_spend_operating_usd": 900_000.0,
                    "election_spend_capital_usd": 100_000.0,
                    "is_headline_comparable": True,
                    "is_preferred_source": True,
                    "data_quality_flag": pd.NA,
                },
            ]
        ),
        ext / "finance" / "county_election_budgets_harmonized.parquet",
    )
    # Stage ALFIN county denominators for MI (26163) and WA (53071) to test BLOCKER-1 fix!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "26163",
                    "alfin_survey_kind": "census_5yr",
                    "has_county_gov": True,
                    "county_gov_general_expenditure_usd": 500_000_000.0,
                    "county_gov_code_89_total_usd": 10_000_000.0,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "53071",
                    "alfin_survey_kind": "census_5yr",
                    "has_county_gov": True,
                    "county_gov_general_expenditure_usd": 100_000_000.0,
                    "county_gov_code_89_total_usd": 5_000_000.0,
                },
            ]
        ),
        ext / "finance" / "alfin_county_units.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                # Statewide CT row with NULL county_fips_2022 MUST BE EXCLUDED!
                {
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "jurisdiction_fips": "09",
                    "county_fips_2022": pd.NA,
                    "jurisdiction_scope": "state_ct_checkbook",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "ES&S",
                    "award_or_paid_basis": "cash_disbursement",
                    "award_or_paid_usd": 999_999.0,
                    "rebrand_post_oct2025_flag": False,
                },
                # Cook County (1703100000) ceiling award vs Chicago BoEC (1714000000) cash!
                {
                    "Year": 2024,
                    "State_Abbr": "IL",
                    "jurisdiction_fips": "1703100000",
                    "county_fips_2022": "17031",
                    "jurisdiction_scope": "cook_county_awarded_contracts",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "DOMINION",
                    "award_or_paid_basis": "contract_ceiling_award",
                    "award_or_paid_usd": 2_500_000.0,
                    "rebrand_post_oct2025_flag": False,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "IL",
                    "jurisdiction_fips": "1714000000",
                    "county_fips_2022": "17031",
                    "jurisdiction_scope": "chicago_boec",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "DOMINION",
                    "award_or_paid_basis": "cash_disbursement",
                    "award_or_paid_usd": 400_000.0,
                    "rebrand_post_oct2025_flag": True,
                },
                # Normal county cash disbursement (VA 51013 in 2024 & 2026 to test Year>=2025 gate)
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "jurisdiction_fips": "51013",
                    "county_fips_2022": "51013",
                    "jurisdiction_scope": "county_checkbook",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "ES&S",
                    "award_or_paid_basis": "cash_disbursement",
                    "award_or_paid_usd": 125_000.0,
                    "rebrand_post_oct2025_flag": False,
                },
                {
                    "Year": 2026,
                    "State_Abbr": "VA",
                    "jurisdiction_fips": "51013",
                    "county_fips_2022": "51013",
                    "jurisdiction_scope": "county_checkbook",
                    "is_multi_county_jurisdiction": False,
                    "vendor_canonical": "LIBERTY_VOTE",
                    "award_or_paid_basis": "cash_disbursement",
                    "award_or_paid_usd": 150_000.0,
                    "rebrand_post_oct2025_flag": True,
                },
            ]
        ),
        ext / "finance" / "election_vendor_checkbooks.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                # Verified local government grantees: 2021+2022 -> cycle 2022, 2023+2024 -> 2024
                {
                    "tax_year": 2021,
                    "county_fips_2022": "37183",
                    "recipient_name": "WAKE COUNTY BOARD OF ELECTIONS",
                    "recipient_irc_section": "COUNTY GOVERNMENT",
                    "is_government_grantee": True,
                    "total_grant_usd": 10_000.0,
                },
                {
                    "tax_year": 2022,
                    "county_fips_2022": "37183",
                    "recipient_name": "WAKE COUNTY BOARD OF ELECTIONS",
                    "recipient_irc_section": "COUNTY GOVERNMENT",
                    "is_government_grantee": True,
                    "total_grant_usd": 15_000.0,
                },
                {
                    "tax_year": 2023,
                    "county_fips_2022": "37183",
                    "recipient_name": "WAKE COUNTY BOARD OF ELECTIONS",
                    "recipient_irc_section": "COUNTY GOVERNMENT",
                    "is_government_grantee": True,
                    "total_grant_usd": 20_000.0,
                },
                {
                    "tax_year": 2024,
                    "county_fips_2022": "37183",
                    "recipient_name": "WAKE COUNTY BOARD OF ELECTIONS",
                    "recipient_irc_section": "COUNTY GOVERNMENT",
                    "is_government_grantee": True,
                    "total_grant_usd": 30_000.0,
                },
                # Non-government nonprofit HQ grant -> MUST BE EXCLUDED!
                {
                    "tax_year": 2024,
                    "county_fips_2022": "11001",
                    "recipient_name": "NATIONAL NONPROFIT HQ",
                    "recipient_irc_section": "501(C)(3)",
                    "is_government_grantee": False,
                    "total_grant_usd": 41_600_000.0,
                },
                # POGO false-positive watchdog tagged gov=True -> MUST BE EXCLUDED!
                {
                    "tax_year": 2024,
                    "county_fips_2022": "11001",
                    "recipient_name": "The Project on Government Oversight Inc",
                    "recipient_irc_section": "No",
                    "is_government_grantee": True,
                    "total_grant_usd": 750_000.0,
                },
                # 5-borough NYC BoE on Manhattan 36061 -> MUST BE QUARANTINED!
                {
                    "tax_year": 2024,
                    "county_fips_2022": "36061",
                    "recipient_name": "THE BOARD OF ELECTIONS IN THE CITY OF NEW YORK",
                    "recipient_irc_section": "LOCAL GOVERNMENT",
                    "is_government_grantee": True,
                    "total_grant_usd": 19_294_627.0,
                },
            ]
        ),
        ext / "finance" / "irs_990_grants" / "irs_990_election_grants_2021_2025.parquet",
    )

    # --- Verify Mart 2 ---
    res2 = build_mart_2_mail_rejection_lost_votes(data_dir)
    m2 = pd.read_parquet(res2["parquet_path"]).set_index(["Year", "county_fips_2022"])
    # Pairwise mail cure rate: VA 150/200=0.75, FL fallback 80/(80+20)=0.80, IN NULL (never tot-rej)
    assert float(m2.loc[(2024, "51013"), "eavs_mail_cure_rate"]) == pytest.approx(0.75)
    assert float(m2.loc[(2024, "12115"), "eavs_mail_cure_rate"]) == pytest.approx(0.80)
    assert pd.isna(m2.loc[(2024, "18097"), "eavs_mail_cure_rate"])
    # USPS RTO 2026: ZERO look-ahead on 2024, populated on 2026!
    assert pd.isna(m2.loc[(2024, "51013"), "usps_rto_gt50mi_share"])
    assert pd.isna(m2.loc[(2024, "51013"), "usps_rto_majority_gt50mi_flag"])
    assert float(m2.loc[(2026, "51013"), "usps_rto_gt50mi_share"]) == pytest.approx(0.65)
    assert bool(m2.loc[(2026, "51013"), "usps_rto_majority_gt50mi_flag"]) is True
    assert m2.loc[(2026, "51013"), "usps_rto_imb_probe_stratum"] == "high_rto"
    # Law-in-Force mail rules
    assert bool(m2.loc[(2024, "51013"), "lif_mail_cure_flag"]) is True
    assert m2.loc[(2024, "51013"), "lif_mail_receipt_deadline_kind"] == "postmark_grace"
    assert bool(m2.loc[(2024, "51013"), "lif_mail_excuse_required_flag"]) is False
    assert bool(m2.loc[(2024, "18097"), "lif_mail_cure_flag"]) is False
    assert bool(m2.loc[(2024, "18097"), "lif_mail_excuse_required_flag"]) is True
    assert pd.isna(m2.loc[(2016, "51013"), "lif_mail_cure_flag"])
    assert bool(m2.loc[(2016, "51013"), "lif_all_mail_voting_flag"]) is False
    assert bool(m2.loc[(2016, "51013"), "lif_mail_excuse_required_flag"]) is True

    # --- Verify Mart 3 ---
    res3 = build_mart_3_list_maintenance_policy(data_dir)
    m3 = pd.read_parquet(res3["parquet_path"]).set_index(["Year", "county_fips_2022"])
    assert m3.loc[(2024, "51013"), "lif_voter_identification_tier"] == "non_strict_non_photo"
    assert m3.loc[(2016, "51013"), "lif_voter_identification_tier"] == "none"
    assert bool(m3.loc[(2024, "51013"), "lif_same_day_registration_flag"]) is True
    assert bool(m3.loc[(2024, "51013"), "lif_automatic_registration_flag"]) is True
    assert int(m3.loc[(2024, "51013"), "lif_pre_election_judicial_events_count"]) == 3
    assert int(m3.loc[(2024, "51013"), "lif_pre_election_scotus_shadow_orders_count"]) == 1
    assert int(m3.loc[(2024, "51013"), "lif_pre_election_dd_emergency_count"]) == 2
    assert float(m3.loc[(2024, "51013"), "jansa_dori_score"]) == pytest.approx(0.82)
    assert bool(m3.loc[(2024, "51013"), "has_jansa_dori"]) is True
    assert bool(m3.loc[(2026, "51013"), "has_jansa_dori"]) is False
    # ERIC panel: FL county flow summed (300+450=750), MD county stock Nov (612k, NOT summed) &
    # state removals NOT broadcast, VA state status fallback WITHOUT invented county numbers!
    assert float(m3.loc[(2024, "12115"), "eric_panel_removed_total"]) == pytest.approx(750.0)
    assert m3.loc[(2024, "12115"), "eric_panel_eric_membership_status"] == "ex_eric"
    assert float(m3.loc[(2024, "24031"), "eric_panel_active_registered"]) == pytest.approx(
        612_000.0
    )
    assert pd.isna(m3.loc[(2024, "24031"), "eric_panel_removed_total"])
    assert m3.loc[(2024, "51013"), "eric_panel_eric_membership_status"] == "ex_eric"
    assert pd.isna(m3.loc[(2024, "51013"), "eric_panel_active_registered"])
    assert pd.isna(m3.loc[(2024, "51013"), "eric_panel_removed_total"])

    # --- Verify Mart 4 ---
    res4 = build_mart_4_polling_access_voter_exp(data_dir)
    m4 = pd.read_parquet(res4["parquet_path"]).set_index(["Year", "county_fips_2022"])
    # Chen 2016: VA 2016 populated, VA 2024 NULL, CT Planning Region 09120 in 2016 MASKED NULL!
    assert float(m4.loc[(2016, "51013"), "chen_2016_wait_min_ebayes"]) == pytest.approx(14.5)
    assert float(m4.loc[(2016, "51013"), "chen_2016_wait_racial_gap_ebayes"]) == pytest.approx(2.1)
    assert int(m4.loc[(2016, "51013"), "chen_2016_wait_n"]) == 320
    assert bool(m4.loc[(2016, "51013"), "has_chen_2016_wait_times"]) is True
    assert bool(m4.loc[(2024, "51013"), "has_chen_2016_wait_times"]) is False
    assert pd.isna(m4.loc[(2024, "51013"), "chen_2016_wait_min_ebayes"])
    assert pd.isna(m4.loc[(2016, "09120"), "chen_2016_wait_min_ebayes"])
    assert bool(m4.loc[(2016, "09120"), "has_chen_2016_wait_times"]) is False
    # Tenex 2024: FL 12115 ED sum=1500 (excluding early_voting=9000), AZ 04019 flag=True & ED=NULL
    assert bool(m4.loc[(2024, "12115"), "tenex_hourly_telemetry_available_flag"]) is True
    assert int(m4.loc[(2024, "12115"), "tenex_ed_checkins_total"]) == 1500
    assert bool(m4.loc[(2024, "04019"), "tenex_hourly_telemetry_available_flag"]) is True
    assert pd.isna(m4.loc[(2024, "04019"), "tenex_ed_checkins_total"])
    assert bool(m4.loc[(2024, "51013"), "tenex_hourly_telemetry_available_flag"]) is False
    # NC polling places: 2022 has 2 distinct sites (S1 exited, S2 retained -> 0.5), 2024 exit NULL
    assert int(m4.loc[(2022, "37183"), "nc_polling_site_count"]) == 2
    assert float(m4.loc[(2022, "37183"), "nc_polling_site_exit_rate_next_cycle"]) == pytest.approx(
        0.5
    )
    assert int(m4.loc[(2024, "37183"), "nc_polling_site_count"]) == 1
    assert pd.isna(m4.loc[(2024, "37183"), "nc_polling_site_exit_rate_next_cycle"])

    # --- Verify Mart 6 ---
    res6 = build_mart_6_governance_finance_shocks(data_dir)
    m6 = pd.read_parquet(res6["parquet_path"]).set_index(["Year", "county_fips_2022"])
    # MI strictly county_plus_muni_twp_total (5M, NOT 6M!) via unified harmonized budgets;
    # BLOCKER-1: MI county_plus_muni_twp_total MUST leave election_share_of_county_budget NULL!
    assert m6.loc[(2024, "26163"), "coa_authority_tier"] == "county_plus_muni_twp_total"
    assert float(m6.loc[(2024, "26163"), "election_spend_total_usd"]) == pytest.approx(5_000_000.0)
    assert bool(m6.loc[(2024, "26163"), "is_headline_comparable"]) is True
    assert float(m6.loc[(2024, "26163"), "election_spend_per_reg_voter_usd"]) == pytest.approx(10.0)
    assert pd.isna(m6.loc[(2024, "26163"), "election_share_of_county_budget"])
    # BLOCKER-1: WA county-gov full authority divides by alfin_total_direct_exp_usd (1M/100M=0.01),
    # NEVER Code 89 (1M/5M=0.20)!
    assert float(m6.loc[(2024, "53071"), "election_share_of_county_budget"]) == pytest.approx(0.01)
    # VA boe_unreported_or_bundled & WA non_filer_audit_missing remain NULL!
    assert pd.isna(m6.loc[(2024, "51013"), "election_spend_total_usd"])
    assert pd.isna(m6.loc[(2024, "53033"), "election_spend_total_usd"])
    # Unified checkbooks: Cook 17031 separates Suburban ceiling (2.5M) vs Chicago BoEC cash (400k);
    # MINOR-2: Year==2024 MUST NOT emit liberty_vote_rebrand_flag=True (gated to Year>=2025)!
    assert pd.isna(m6.loc[(2024, "17031"), "vendor_contract_usd"])
    assert float(m6.loc[(2024, "17031"), "vendor_ceiling_award_usd"]) == pytest.approx(2_500_000.0)
    assert float(m6.loc[(2024, "17031"), "chicago_boec_vendor_cash_usd"]) == pytest.approx(
        400_000.0
    )
    assert bool(m6.loc[(2024, "17031"), "liberty_vote_rebrand_flag"]) is False
    assert float(m6.loc[(2024, "51013"), "vendor_contract_usd"]) == pytest.approx(125_000.0)
    assert bool(m6.loc[(2024, "51013"), "liberty_vote_rebrand_flag"]) is False
    assert bool(m6.loc[(2026, "51013"), "liberty_vote_rebrand_flag"]) is True
    # MAJOR-1: IRS 990 grants include verified county gov (Wake 37183) and EXCLUDE nonprofits,
    # POGO (DC 11001), and 5-borough NYC BoE (Manhattan 36061)!
    assert float(m6.loc[(2022, "37183"), "irs990_election_grants_usd"]) == pytest.approx(25_000.0)
    assert int(m6.loc[(2022, "37183"), "irs990_election_grants_count"]) == 2
    assert float(m6.loc[(2024, "37183"), "irs990_election_grants_usd"]) == pytest.approx(50_000.0)
    assert int(m6.loc[(2024, "37183"), "irs990_election_grants_count"]) == 2
    assert pd.isna(m6.loc[(2024, "11001"), "irs990_election_grants_usd"])
    assert pd.isna(m6.loc[(2024, "36061"), "irs990_election_grants_usd"])


def test_w7f_mart8_qa_gate_bef_cd120_fl_upgrade_and_completeness_guard(tmp_path: Path) -> None:
    """Mart 8 enforces W7-B PASS/WARN_DRIFT/GATED gates, FL override, BEF CD120, & completeness."""
    from companions.crosswalks.cd_sld_manski import (
        WEIGHT_BASIS_POP_2020_GEOCORR,
        WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
    )

    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            # FL (W7-B PASS superseding partial Wave 6 FL)
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "county_fips_2022": "12086",
                "county_fips_2020": "12086",
                "regist_tot": 20_000.0,
                "turnout_tot": 14_000.0,
            },
            # IN (W7-B WARN_DRIFT -> must be masked!)
            {
                "Year": 2024,
                "State_Abbr": "IN",
                "county_fips_2022": "18097",
                "county_fips_2020": "18097",
                "regist_tot": 10_000.0,
                "turnout_tot": 6_000.0,
            },
            # AZ CD 0409 with 2 counties in Geocorr (04012 missing from pbw -> completeness guard!)
            {
                "Year": 2024,
                "State_Abbr": "AZ",
                "county_fips_2022": "04012",
                "county_fips_2020": "04012",
                "regist_tot": 2_000.0,
                "turnout_tot": 1_200.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "AZ",
                "county_fips_2022": "04015",
                "county_fips_2020": "04015",
                "regist_tot": 8_000.0,
                "turnout_tot": 4_800.0,
            },
        ],
    )
    # Add AK statewide row so at-large CD 0200 tests GATED masking!
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    ts_df = pd.concat(
        [
            ts_df,
            pd.DataFrame(
                [
                    {
                        "eavs_row_id": "2024|AK|0200000000|ALASKA|1",
                        "Year": 2024,
                        "State_Abbr": "AK",
                        "FIPSCode": "0200000000",
                        "Jurisdiction_Name": "ALASKA",
                        "regist_tot": 10_000.0,
                        "turnout_tot": 6_000.0,
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    write_parquet_atomic(ts_df, ts_p)

    ext = data_dir / "external" / "companions_local"
    # MCDC Geocorr CD120 crosswalk
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "congress": 120,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "cd_geoid": "1227",
                    "afact_county_to_cd": 0.6,
                },
                {
                    "congress": 120,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "cd_geoid": "1228",
                    "afact_county_to_cd": 0.4,
                },
                {
                    "congress": 120,
                    "State_Abbr": "IN",
                    "county_fips_2022": "18097",
                    "cd_geoid": "1807",
                    "afact_county_to_cd": 1.0,
                },
                {
                    "congress": 120,
                    "State_Abbr": "AZ",
                    "county_fips_2022": "04012",
                    "cd_geoid": "0409",
                    "afact_county_to_cd": 1.0,
                },
                {
                    "congress": 120,
                    "State_Abbr": "AZ",
                    "county_fips_2022": "04015",
                    "cd_geoid": "0409",
                    "afact_county_to_cd": 1.0,
                },
                {
                    "congress": 120,
                    "State_Abbr": "AK",
                    "county_fips_2022": "02020",
                    "cd_geoid": "0200",
                    "afact_county_to_cd": 1.0,
                },
            ]
        ),
        ext / "crosswalks" / "mcdc_geocorr2022_county_to_cd.parquet",
    )

    # Unified 51-state precinct_crosswalk_2024 (embedded qa_status), precinct_block_weights_2024,
    # precinct_crosswalk_2024_qa, and Census RDO 2027 BEF CD120.
    sp = ext / "crosswalks" / "precinct_block_spine"
    write_parquet_atomic(
        pd.DataFrame(
            [
                {"election_year": 2024, "State_Abbr": "FL", "qa_status": "PASS"},
                {"election_year": 2024, "State_Abbr": "AZ", "qa_status": "PASS"},
                {"election_year": 2024, "State_Abbr": "IN", "qa_status": "WARN_DRIFT"},
                {"election_year": 2024, "State_Abbr": "AK", "qa_status": "GATED"},
            ]
        ),
        sp / "precinct_crosswalk_2024_qa.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "AZ",
                    "county_fips_2022": "04015",
                    "precinct_id_canonical": "2024:AZ:04015:P1",
                    "qa_status": "PASS",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 4000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                }
            ]
        ),
        sp / "precinct_crosswalk_2024" / "state=AZ.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "AZ",
                    "county_fips_2022": "04015",
                    "precinct_id_canonical": "2024:AZ:04015:P1",
                    "block_geoid_2020": "040150001001001",
                    "block_vap_2020": 5000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                }
            ]
        ),
        sp / "precinct_block_weights_2024" / "state=AZ.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "precinct_id_canonical": "2024:FL:12086:P1",
                    "qa_status": "PASS",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 10_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                }
            ]
        ),
        sp / "precinct_crosswalk_2024" / "state=FL.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "precinct_id_canonical": "2024:FL:12086:P1",
                    "block_geoid_2020": "120860001001001",
                    "block_vap_2020": 7000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "precinct_id_canonical": "2024:FL:12086:P1",
                    "block_geoid_2020": "120860001001002",
                    "block_vap_2020": 3000,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                },
            ]
        ),
        sp / "precinct_block_weights_2024" / "state=FL.parquet",
    )
    # Uncertified WARN_DRIFT IN & GATED AK files on disk MUST be masked by embedded qa_status!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "IN",
                    "county_fips_2022": "18097",
                    "precinct_id_canonical": "2024:IN:18097:BAD",
                    "qa_status": "WARN_DRIFT",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 9999.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                }
            ]
        ),
        sp / "precinct_crosswalk_2024" / "state=IN.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "AK",
                    "county_fips_2022": "02020",
                    "precinct_id_canonical": "2024:AK:02020:HD1",
                    "qa_status": "GATED",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 5555.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                }
            ]
        ),
        sp / "precinct_crosswalk_2024" / "state=AK.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "block_geoid_2020": "120860001001001",
                    "State_Abbr": "FL",
                    "cd120_geoid": "1227",
                },
                {
                    "block_geoid_2020": "120860001001002",
                    "State_Abbr": "FL",
                    "cd120_geoid": "1228",
                },
                {
                    "block_geoid_2020": "040150001001001",
                    "State_Abbr": "AZ",
                    "cd120_geoid": "0409",
                },
            ]
        ),
        sp / "census_rdo_2027_bef_cd120_sld26.parquet",
    )

    res8 = build_mart_8_cd_rollups_cvr_forensics(data_dir)
    m8 = pd.read_parquet(res8["parquet_path"])
    m8_t = m8.loc[m8["metric_name"] == "turnout_rate_registered"].set_index("cd_geoid")

    # 1. FL PASS uses unified 10,000 votes & Case A direct BEF CD120 (70/30 split!)
    assert m8_t.loc["1227", "precinct_spine_qa_status"] == "PASS"
    assert m8_t.loc["1227", "precinct_spine_join_level"] == "block_to_cd_direct"
    assert m8_t.loc["1227", "weight_basis"] == WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020
    assert float(m8_t.loc["1227", "precinct_spine_geographic_votes"]) == pytest.approx(7_000.0)
    assert float(m8_t.loc["1228", "precinct_spine_geographic_votes"]) == pytest.approx(3_000.0)

    # 2. IN WARN_DRIFT & AK GATED are masked cleanly with NULL numeric spine columns!
    assert m8_t.loc["1807", "precinct_spine_qa_status"] == "WARN_DRIFT"
    assert m8_t.loc["1807", "precinct_spine_join_level"] == "qa_warn_drift_masked"
    assert pd.isna(m8_t.loc["1807", "precinct_spine_geographic_votes"])
    assert m8_t.loc["0200", "precinct_spine_qa_status"] == "GATED"
    assert m8_t.loc["0200", "precinct_spine_join_level"] == "qa_gated_masked"
    assert pd.isna(m8_t.loc["0200", "precinct_spine_geographic_votes"])

    # 3. AZ 0409 completeness guard: keeps BOTH counties (04012+04015) on pop_2020_geocorr!
    assert int(m8_t.loc["0409", "n_counties_total"]) == 2
    assert m8_t.loc["0409", "weight_basis"] == WEIGHT_BASIS_POP_2020_GEOCORR
    assert m8_t.loc["0409", "precinct_spine_join_level"] == "county_split_masked"

    # 4. Fail-closed test: corrupt FL partition by dropping qa_status -> FL MUST NOT be admitted!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "FL",
                    "county_fips_2022": "12086",
                    "precinct_id_canonical": "2024:FL:12086:P1",
                    "is_geographic_precinct": True,
                    "votes_geographic_only": 10_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997",
                }
            ]
        ),
        sp / "precinct_crosswalk_2024" / "state=FL.parquet",
    )
    res8_noqa = build_mart_8_cd_rollups_cvr_forensics(data_dir)
    m8_noqa = pd.read_parquet(res8_noqa["parquet_path"])
    m8_noqa_t = m8_noqa.loc[m8_noqa["metric_name"] == "turnout_rate_registered"].set_index(
        "cd_geoid"
    )
    assert m8_noqa_t.loc["1227", "weight_basis"] == WEIGHT_BASIS_POP_2020_GEOCORR
    assert pd.isna(m8_noqa_t.loc["1227", "precinct_spine_join_level"])
    assert pd.isna(m8_noqa_t.loc["1227", "precinct_spine_geographic_votes"])


def test_wave2a_marts_1_to_5_in_memory_state_topic_ratios(tmp_path: Path) -> None:
    """Decision 2A: Marts 1-5 compute state topic and native county ratios in memory."""
    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|VA|5101300000|ARLINGTON|1",
                "Year": 2024,
                "State_Abbr": "VA",
                "State_Full": "Virginia",
                "FIPSCode": "5101300000",
                "Jurisdiction_Name": "ARLINGTON COUNTY",
                "county_fips": "51013",
                "regist_tot": 100_000.0,
                "regist_actv": 90_000.0,
                "turnout_tot": 70_000.0,
                "turnout_ed": 30_000.0,
                "turnout_ev": 20_000.0,
                "mail_tot": 25_000.0,
                "mail_ret": 20_000.0,
                "mail_count": 19_800.0,
                "mail_rej_tot": 200.0,
                "mail_cure_tot": 500.0,
                "mail_cure_count": 400.0,
                "mail_cure_rej": 100.0,
                "trans_tot": 2_000.0,
                "retrn_tot": 1_500.0,
                "count_tot": 1_450.0,
                "rej_tot": 50.0,
                "rej_late_tot": 30.0,
                "rej_sign_tot": 10.0,
                "fpca_tot": 1_000.0,
                "fpca_rej_tot": 20.0,
                "sdr_tot": 3_500.0,
                "sdr_ed": 2_100.0,
                "sdr_noed": 1_400.0,
                "confnotc_tot": 10_000.0,
                "confnotc_unret": 4_000.0,
                "confnotc_udeliv": 2_000.0,
                "confnotc_nochange": 2_500.0,
                "confnotc_update": 1_500.0,
                "confrsn_moved": 6_000.0,
                "confrsn_novote": 2_500.0,
                "dropbox_tot": 20.0,
                "mail_ret_dropbox_tot": 5_000.0,
                "pworker_tot": 1_000.0,
                "pworker_new": 250.0,
                "pworker_recruit": "Somewhat difficult",
                "epb_use": 1.0,
                "drenovvpat_use": 0.0,
            },
            {
                "eavs_row_id": "2018|VA|5101300000|ARLINGTON|1",
                "Year": 2018,
                "State_Abbr": "VA",
                "State_Full": "Virginia",
                "FIPSCode": "5101300000",
                "Jurisdiction_Name": "ARLINGTON COUNTY",
                "county_fips": "51013",
                "regist_tot": 95_000.0,
                "regist_actv": 85_000.0,
                "turnout_tot": 60_000.0,
                "turnout_ed": 45_000.0,
                "turnout_ev": 5_000.0,
                "mail_tot": 10_000.0,
                "mail_ret": 9_000.0,
                "mail_count": 8_900.0,
                "mail_rej_tot": 100.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 80.0,
                "mail_cure_rej": 20.0,
                "trans_tot": 1_000.0,
                "retrn_tot": 800.0,
                "count_tot": 780.0,
                "rej_tot": 20.0,
                "rej_late_tot": 10.0,
                "rej_sign_tot": 5.0,
                "fpca_tot": 500.0,
                "fpca_rej_tot": 10.0,
                "sdr_tot": 1_000.0,
                "sdr_ed": 600.0,
                "sdr_noed": 400.0,
                "confnotc_tot": 8_000.0,
                "confnotc_unret": 3_000.0,
                "confnotc_udeliv": 1_000.0,
                "confnotc_nochange": 2_000.0,
                "confnotc_update": 1_000.0,
                "confrsn_moved": 4_000.0,
                "confrsn_novote": 1_000.0,
                "dropbox_tot": 5.0,
                "mail_ret_dropbox_tot": 1_000.0,
                "pworker_tot": 800.0,
                "pworker_new": 200.0,
                "pworker_recruit": "Somewhat difficult",
                "epb_use": 1.0,
                "drenovvpat_use": 0.0,
            },
        ]
    )
    geo_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|VA|5101300000|ARLINGTON|1",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5101300000",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "canonical_geo_id": "VA:51013",
            },
            {
                "eavs_row_id": "2018|VA|5101300000|ARLINGTON|1",
                "Year": 2018,
                "State_Abbr": "VA",
                "FIPSCode": "5101300000",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "canonical_geo_id": "VA:51013",
            },
        ]
    )
    sr_df = pd.DataFrame(
        [
            {"Year": 2024, "State_Abbr": "VA", "turnout_rate_registered": 0.70},
            {"Year": 2018, "State_Abbr": "VA", "turnout_rate_registered": 0.63},
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(geo_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    write_parquet_atomic(sr_df, data_dir / "processed" / "state_rates.parquet")

    # Mart 1: UOCAVA & SDR gated to 2020+ (NULL on 2018)
    m1 = pd.read_parquet(build_mart_1_turnout_residual_votes(data_dir)["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert float(m1.loc[(2024, "VA"), "eavs_uocava_return_rate"]) == pytest.approx(0.75)
    assert float(m1.loc[(2024, "VA"), "eavs_uocava_rejection_rate"]) == pytest.approx(50.0 / 1500.0)
    assert float(m1.loc[(2024, "VA"), "eavs_sdr_share_of_turnout"]) == pytest.approx(0.05)
    assert float(m1.loc[(2024, "VA"), "eavs_sdr_election_day_share"]) == pytest.approx(0.60)
    assert pd.isna(m1.loc[(2018, "VA"), "eavs_uocava_return_rate"])
    assert pd.isna(m1.loc[(2018, "VA"), "eavs_sdr_share_of_turnout"])

    # Mart 2: county + state_* mail curing (rejection gated >=2024, cured share >=2022)
    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m2.loc[(2024, "51013"), "eavs_mail_cure_rejection_rate"]) == pytest.approx(0.20)
    assert float(m2.loc[(2024, "51013"), "eavs_cured_share_of_returned_mail"]) == pytest.approx(
        0.02
    )
    assert float(m2.loc[(2024, "51013"), "state_mail_cure_success_rate"]) == pytest.approx(0.80)
    assert pd.isna(m2.loc[(2018, "51013"), "eavs_mail_cure_rejection_rate"])
    assert pd.isna(m2.loc[(2018, "51013"), "state_mail_cure_success_rate"])

    # Mart 3: county + state_* confirmation notices + compact 2024 top reason
    m3 = pd.read_parquet(build_mart_3_list_maintenance_policy(data_dir)["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert float(m3.loc[(2024, "51013"), "eavs_confnotc_rate_of_registered"]) == pytest.approx(0.10)
    assert float(m3.loc[(2024, "51013"), "eavs_confnotc_update_share"]) == pytest.approx(0.15)
    assert float(m3.loc[(2024, "51013"), "eavs_active_share_of_registered"]) == pytest.approx(0.90)
    assert float(m3.loc[(2024, "51013"), "state_confnotc_unreturned_share"]) == pytest.approx(0.40)
    assert m3.loc[(2024, "51013"), "state_confnotc_top_reason_key"] == "confrsn_moved"
    assert float(m3.loc[(2024, "51013"), "state_confnotc_top_reason_share"]) == pytest.approx(0.60)
    assert pd.isna(m3.loc[(2018, "51013"), "eavs_confnotc_update_share"])
    assert pd.isna(m3.loc[(2018, "51013"), "state_confnotc_top_reason_key"])

    # Mart 4: county + state_* dropbox + new pollworker share (gated >=2022)
    m4 = pd.read_parquet(build_mart_4_polling_access_voter_exp(data_dir)["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert float(m4.loc[(2024, "51013"), "eavs_dropbox_mail_return_share"]) == pytest.approx(0.25)
    assert float(m4.loc[(2024, "51013"), "eavs_dropboxes_per_100k_registered"]) == pytest.approx(
        20.0
    )
    assert float(m4.loc[(2024, "51013"), "eavs_new_pollworker_share"]) == pytest.approx(0.25)
    assert float(m4.loc[(2024, "51013"), "state_dropbox_mail_return_share"]) == pytest.approx(0.25)
    assert pd.isna(m4.loc[(2018, "51013"), "eavs_dropbox_mail_return_share"])
    assert pd.isna(m4.loc[(2018, "51013"), "eavs_new_pollworker_share"])

    # Mart 5: equipment & pollworker ratios (gated >=2020/2022/2024)
    m5 = pd.read_parquet(
        build_mart_5_tech_audits_certification(data_dir)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert float(m5.loc[(2024, "VA"), "eavs_in_person_voters_per_pollworker"]) == pytest.approx(
        50.0
    )
    assert float(m5.loc[(2024, "VA"), "eavs_new_pollworker_share"]) == pytest.approx(0.25)
    assert float(m5.loc[(2024, "VA"), "eavs_epb_voter_share"]) == pytest.approx(1.0)
    assert float(m5.loc[(2024, "VA"), "eavs_paperless_dre_voter_share"]) == pytest.approx(0.0)
    assert pd.isna(m5.loc[(2018, "VA"), "eavs_epb_voter_share"])


def test_mart6_harmonized_budgets_fail_closed_when_zero_preferred_rows(tmp_path: Path) -> None:
    """P2-2: is_preferred_source all-False filters to empty rather than leaking non-preferred."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [{"Year": 2024, "State_Abbr": "MI", "county_fips_2022": "26163"}],
    )
    ext = data_dir / "external" / "companions_local" / "finance"
    ext.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_only",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 999_000.0,
                    "election_spend_operating_usd": 999_000.0,
                    "election_spend_capital_usd": 0.0,
                    "is_headline_comparable": False,
                    "is_preferred_source": False,
                }
            ]
        ),
        ext / "county_election_budgets_harmonized.parquet",
    )
    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m6.loc[(2024, "26163"), "election_spend_total_usd"])


def test_mart_1_3_5_has_state_rates_and_has_policy_survey_flags(tmp_path: Path) -> None:
    """Builders emit non-null has_state_rates / has_policy_survey matching real joins."""
    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024:VA:5101300000",
                "Year": 2024,
                "State_Abbr": "VA",
                "State_Full": "Virginia",
                "FIPSCode": "5101300000",
                "county_fips": "51013",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "Jurisdiction_Name": "Arlington County",
                "turnout_tot": 100.0,
                "regist_tot": 120.0,
                "regist_actv": 110.0,
            },
            {
                "eavs_row_id": "2018:VA:5101300000",
                "Year": 2018,
                "State_Abbr": "VA",
                "State_Full": "Virginia",
                "FIPSCode": "5101300000",
                "county_fips": "51013",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "Jurisdiction_Name": "Arlington County",
                "turnout_tot": 90.0,
                "regist_tot": 110.0,
                "regist_actv": 100.0,
            },
            {
                "eavs_row_id": "2022:PR:7200100000",
                "Year": 2022,
                "State_Abbr": "PR",
                "State_Full": "Puerto Rico",
                "FIPSCode": "7200100000",
                "county_fips": "72001",
                "county_fips_2022": "72001",
                "county_fips_2020": "72001",
                "Jurisdiction_Name": "Adjuntas",
                "turnout_tot": 50.0,
                "regist_tot": 80.0,
                "regist_actv": 75.0,
            },
            {
                "eavs_row_id": "2006:VA:5101300000",
                "Year": 2006,
                "State_Abbr": "VA",
                "State_Full": "Virginia",
                "FIPSCode": "5101300000",
                "county_fips": "51013",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "Jurisdiction_Name": "Arlington County",
                "turnout_tot": 70.0,
                "regist_tot": 100.0,
                "regist_actv": 90.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "has_cvap": True,
                    "cvap_est": 6_000_000,
                    "turnout_rate": 0.70,
                    "turnout_rate_cvap": 0.65,
                    "active_registration_rate": 0.80,
                }
            ]
        ),
        data_dir / "processed" / "state_rates.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "eric_member_election_day": True,
                    "eric_member_intercycle": "full_cycle_member",
                },
                {
                    "Year": 2018,
                    "State_Abbr": "VA",
                    "eric_member_election_day": True,
                    "eric_member_intercycle": "full_cycle_member",
                },
            ]
        ),
        data_dir / "cleaned" / "policy_survey.parquet",
    )

    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    m5 = pd.read_parquet(
        build_mart_5_tech_audits_certification(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr", "county_fips_2022"])

    assert not m1["has_state_rates"].isna().any()
    assert not m5["has_state_rates"].isna().any()
    assert not m3["has_policy_survey"].isna().any()
    assert bool(m1.loc[(2024, "VA"), "has_state_rates"]) is True
    assert bool(m1.loc[(2018, "VA"), "has_state_rates"]) is False
    assert bool(m1.loc[(2022, "PR"), "has_state_rates"]) is False
    assert bool(m5.loc[(2024, "VA"), "has_state_rates"]) is True
    assert bool(m5.loc[(2018, "VA"), "has_state_rates"]) is False
    assert bool(m5.loc[(2022, "PR"), "has_state_rates"]) is False
    assert bool(m3.loc[(2024, "VA", "51013"), "has_policy_survey"]) is True
    assert bool(m3.loc[(2018, "VA", "51013"), "has_policy_survey"]) is True
    assert bool(m3.loc[(2006, "VA", "51013"), "has_policy_survey"]) is False
    assert bool(m3.loc[(2022, "PR", "72001"), "has_policy_survey"]) is False

    # When state_rates.parquet / policy_survey.parquet are absent, flags stay non-null False.
    (data_dir / "processed" / "state_rates.parquet").unlink()
    (data_dir / "cleaned" / "policy_survey.parquet").unlink()
    m1_no = pd.read_parquet(build_mart_1_turnout_residual_votes(data_dir)["parquet_path"])
    m5_no = pd.read_parquet(build_mart_5_tech_audits_certification(data_dir)["parquet_path"])
    m3_no = pd.read_parquet(build_mart_3_list_maintenance_policy(data_dir)["parquet_path"])
    assert (m1_no["has_state_rates"] == False).all()  # noqa: E712
    assert (m5_no["has_state_rates"] == False).all()  # noqa: E712
    assert (m3_no["has_policy_survey"] == False).all()  # noqa: E712


def test_build_mart_8_cvr_only_dc_fallback_uses_delegate_1198(tmp_path: Path) -> None:
    """CVR-only mart_8 state fallback emits canonical CD GEOID '1198' for DC (not '1100')."""
    from eavs.io import write_parquet_atomic

    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2020:DC:1100100000",
                "Year": 2020,
                "State_Abbr": "DC",
                "State_Full": "District of Columbia",
                "FIPSCode": "1100100000",
                "county_fips": "11001",
                "county_fips_2022": "11001",
                "county_fips_2020": "11001",
                "Jurisdiction_Name": "District of Columbia",
                "turnout_tot": 340_000.0,
                "regist_tot": 500_000.0,
            }
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    cvr_dir = data_dir / "external" / "companions_local" / "cvr"
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "DC",
                    "county_fips_2020": pd.NA,
                    "county_name": "STATEWIDE",
                    "ballots_cast": 340_000,
                    "undervotes": 1_200,
                    "overvotes": 300,
                    "residual_votes": 1_500,
                },
                {
                    "Year": 2020,
                    "State_Abbr": "VA",
                    "county_fips_2020": pd.NA,
                    "county_name": "STATEWIDE",
                    "ballots_cast": 4_400_000,
                    "undervotes": 10_000,
                    "overvotes": 2_000,
                    "residual_votes": 12_000,
                },
            ]
        ),
        cvr_dir / "kuriwaki_2020_cvr_county.parquet",
    )

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert int(m8.loc[(2020, "DC"), "congress"]) == 0
    assert bool(m8.loc[(2020, "DC"), "is_retrojected_boundary"]) is False
    assert str(m8.loc[(2020, "DC"), "cd_geoid"]) == "1198"
    assert str(m8.loc[(2020, "DC"), "metric_name"]) == "cvr_state_summary"
    assert int(m8.loc[(2020, "VA"), "congress"]) == 0
    assert bool(m8.loc[(2020, "VA"), "is_retrojected_boundary"]) is False
    assert str(m8.loc[(2020, "VA"), "cd_geoid"]) == "5100"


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


def test_mart_8_honest_empty_skip_stale_cleanup_and_manifest_stamping(tmp_path: Path) -> None:
    """build_all_marts(skip_empty_marts=True) skips empty mart_8 and cleans stale 0-row files."""
    from companions.common import receipt_path_for
    from companions.mart import (
        build_all_marts,
        build_mart_8_cd_rollups_cvr_forensics,
    )
    from eavs.provenance import write_build_manifest

    data_dir = tmp_path / "data"
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024:VA:51013",
                    "Year": 2024,
                    "State_Full": "VIRGINIA",
                    "State_Abbr": "VA",
                    "FIPSCode": "5101300000",
                    "county_fips": "51013",
                    "Jurisdiction_Name": "ARLINGTON",
                    "turnout_tot": 100_000.0,
                    "regist_tot": 140_000.0,
                }
            ]
        ),
        data_dir / "cleaned" / "timeseries.parquet",
    )

    # Direct build_mart_8 remains backward-compatible (skip_if_empty=False writes 0-row Parquet).
    direct = build_mart_8_cd_rollups_cvr_forensics(data_dir, tier="A", verify_odcs=False)
    assert direct["skipped_empty"] is False
    assert direct["row_count"] == 0
    stale_pq = Path(direct["parquet_path"])
    stale_rec = receipt_path_for(stale_pq)
    assert stale_pq.is_file() and stale_rec.is_file()

    # build_all_marts(skip_empty_marts=True) skips empty mart_8 & mart_9 AND removes stale files!
    results = build_all_marts(data_dir, tier="A", skip_empty_marts=True, verify_odcs=False)
    m8_res = results["mart_8_cd_rollups_cvr_forensics"]
    m9_res = results["mart_9_vcu_jurisdictions"]
    assert m8_res["skipped_empty"] is True
    assert m8_res["parquet_path"] is None
    assert "crosswalk" in str(m8_res["skip_reason"]).lower()
    assert m9_res["skipped_empty"] is True
    assert m9_res["parquet_path"] is None
    assert not stale_pq.exists()
    assert not stale_rec.exists()

    # write_build_manifest records list-typed skipped_empty_marts and companion_tier_summary
    # matching eavs.pipeline.run_pipeline's real schema.
    manifest_out = data_dir / "processed" / "build_manifest.json"
    built_marts = sorted(k for k, r in results.items() if not r.get("skipped_empty"))
    skipped_marts = sorted(k for k, r in results.items() if r.get("skipped_empty"))
    write_build_manifest(
        inputs={},
        outputs={},
        data_dir=data_dir,
        out_path=manifest_out,
        executed_steps=["marts"],
        with_connectors=False,
        skipped_empty_marts=[
            {
                "mart_key": "mart_8_cd_rollups_cvr_forensics",
                "reason": str(m8_res["skip_reason"]),
                "tier": "A",
            },
            {
                "mart_key": "mart_9_vcu_jurisdictions",
                "reason": str(m9_res["skip_reason"]),
                "tier": "A",
            },
        ],
        companion_tier_summary={
            "active_tiers": ["core", "tier_a"],
            "extra_companion_root_count": 0,
            "mart_tier": "A",
            "marts_built": built_marts,
            "marts_skipped_empty": skipped_marts,
            "with_api_connectors": False,
            "with_connectors": False,
            "with_local_connectors": False,
        },
    )
    payload = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert payload["skipped_empty_marts"] == [
        {
            "mart_key": "mart_8_cd_rollups_cvr_forensics",
            "reason": str(m8_res["skip_reason"]),
            "tier": "A",
        },
        {
            "mart_key": "mart_9_vcu_jurisdictions",
            "reason": str(m9_res["skip_reason"]),
            "tier": "A",
        },
    ]
    assert payload["companion_tier_summary"]["marts_built"] == built_marts
    assert payload["companion_tier_summary"]["marts_skipped_empty"] == [
        "mart_8_cd_rollups_cvr_forensics",
        "mart_9_vcu_jurisdictions",
    ]
    assert payload["companion_tier_summary"]["mart_tier"] == "A"


def test_run_pipeline_stamps_list_typed_skipped_empty_marts_and_companion_tier_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fast unit test driving eavs.pipeline.run_pipeline manifest-stamping path directly."""
    import importlib

    from companions import dimensions as dims_mod
    from companions import mart as mart_mod
    import eavs.pipeline as pipeline_mod

    data_dir = tmp_path / "data"
    (data_dir / "cleaned").mkdir(parents=True, exist_ok=True)
    (data_dir / "processed").mkdir(parents=True, exist_ok=True)

    # Stub core stage entrypoints so run_pipeline exercises real orchestration & manifest stamping.
    for mod_name in (
        "download",
        "clean_timeseries",
        "cvap",
        "geo_bridge",
        "policy_survey",
        "aggregate",
        "modules",
    ):
        mod = importlib.import_module(f"eavs.{mod_name}")
        monkeypatch.setattr(mod, "main", lambda *_a, **_kw: 0)
    monkeypatch.setattr(dims_mod, "build_all_dimensions", lambda *_a, **_kw: {})

    def _fake_build_all_marts(
        _data_dir: Path,
        *,
        extra_roots: object = (),
        tier: str = "A",
        allowed_tiers: object = None,
        build_dimensions: bool = False,
        skip_empty_marts: bool = True,
    ) -> dict[str, dict[str, object]]:
        assert skip_empty_marts is True
        return {
            "mart_1_turnout_residual_votes": {"skipped_empty": False, "tier": tier, "row_count": 2},
            "mart_2_mail_rejection_lost_votes": {
                "skipped_empty": False,
                "tier": tier,
                "row_count": 2,
            },
            "mart_8_cd_rollups_cvr_forensics": {
                "skipped_empty": True,
                "tier": tier,
                "skip_reason": "No CD crosswalks or Open CVR inputs staged",
            },
        }

    monkeypatch.setattr(mart_mod, "build_all_marts", _fake_build_all_marts)

    pipeline_mod.run_pipeline(
        data_dir=data_dir,
        skip_downloads=True,
        build_marts=True,
        emit_odcs=False,
    )

    manifest_path = data_dir / "processed" / "build_manifest.json"
    assert manifest_path.is_file()
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert payload["skipped_empty_marts"] == [
        {
            "mart_key": "mart_8_cd_rollups_cvr_forensics",
            "reason": "No CD crosswalks or Open CVR inputs staged",
            "tier": "A",
        }
    ]
    summary = payload["companion_tier_summary"]
    assert summary["active_tiers"] == ["core", "tier_a"]
    assert summary["mart_tier"] == "A"
    assert summary["marts_built"] == [
        "mart_1_turnout_residual_votes",
        "mart_2_mail_rejection_lost_votes",
    ]
    assert summary["marts_skipped_empty"] == ["mart_8_cd_rollups_cvr_forensics"]
    assert summary["extra_companion_root_count"] == 0
    assert summary["with_connectors"] is False
    assert summary["with_api_connectors"] is False
    assert summary["with_local_connectors"] is False


def test_tier_a_connectors_wired_into_marts_4_6_7(tmp_path: Path) -> None:
    """VRA Sec203, County CVAP 5-yr (WI/VT suppression), and USDA ERS wire into marts 4, 6, 7."""
    from companions.mart import (
        build_mart_4_polling_access_voter_exp,
        build_mart_6_governance_finance_shocks,
        build_mart_7_equity_disability_tribal_litigation,
    )

    data_dir = tmp_path / "data"
    ts_rows = [
        # VA Arlington (2024 & 2018): covered Sec203 county (2021 det -> 2024 covered, 2018 NA)
        # + ACS 2023 CVAP vintage matches 2024 (gap=1) and NOT 2018 (gap=5)
        # + USDA ERS RUCC/UIC attaches on 2024 and stays NA on 2018 (<2020)
        {
            "eavs_row_id": "2024:VA:51013",
            "Year": 2024,
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "FIPSCode": "5101300000",
            "county_fips": "51013",
            "Jurisdiction_Name": "ARLINGTON COUNTY",
            "turnout_tot": 120_000.0,
            "regist_tot": 160_000.0,
            "regist_actv": 150_000.0,
        },
        {
            "eavs_row_id": "2018:VA:51013",
            "Year": 2018,
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "FIPSCode": "5101300000",
            "county_fips": "51013",
            "Jurisdiction_Name": "ARLINGTON COUNTY",
            "turnout_tot": 100_000.0,
            "regist_tot": 150_000.0,
            "regist_actv": 140_000.0,
        },
        # CT Capitol Planning Region (09110): Hartford (Sec203 MCD) + Avon (uncovered)
        {
            "eavs_row_id": "2024:CT:0900337000",
            "Year": 2024,
            "State_Full": "CONNECTICUT",
            "State_Abbr": "CT",
            "FIPSCode": "0900337000",
            "county_fips": "09003",
            "Jurisdiction_Name": "HARTFORD",
            "turnout_tot": 40_000.0,
            "regist_tot": 70_000.0,
            "regist_actv": 65_000.0,
        },
        {
            "eavs_row_id": "2024:CT:0900302060",
            "Year": 2024,
            "State_Full": "CONNECTICUT",
            "State_Abbr": "CT",
            "FIPSCode": "0900302060",
            "county_fips": "09003",
            "Jurisdiction_Name": "AVON",
            "turnout_tot": 10_000.0,
            "regist_tot": 14_000.0,
            "regist_actv": 13_000.0,
        },
        # WI Milwaukee (55079): WI MCD partial county suppression preserved!
        {
            "eavs_row_id": "2024:WI:5507953000",
            "Year": 2024,
            "State_Full": "WISCONSIN",
            "State_Abbr": "WI",
            "FIPSCode": "5507953000",
            "county_fips": "55079",
            "Jurisdiction_Name": "MILWAUKEE CITY",
            "turnout_tot": 200_000.0,
            "regist_tot": 300_000.0,
            "regist_actv": 280_000.0,
        },
    ]
    write_parquet_atomic(pd.DataFrame(ts_rows), data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024:VA:51013",
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "FIPSCode": "5101300000",
                    "canonical_geo_id": "5101300000",
                    "county_fips_2020": "51013",
                    "county_fips_2022": "51013",
                    "geo_resolution": "county",
                },
                {
                    "eavs_row_id": "2018:VA:51013",
                    "Year": 2018,
                    "State_Abbr": "VA",
                    "FIPSCode": "5101300000",
                    "canonical_geo_id": "5101300000",
                    "county_fips_2020": "51013",
                    "county_fips_2022": "51013",
                    "geo_resolution": "county",
                },
                {
                    "eavs_row_id": "2024:CT:0900337000",
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "FIPSCode": "0900337000",
                    "canonical_geo_id": "0900337000",
                    "county_fips_2020": "09003",
                    "county_fips_2022": "09110",
                    "geo_resolution": "mcd",
                },
                {
                    "eavs_row_id": "2024:CT:0900302060",
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "FIPSCode": "0900302060",
                    "canonical_geo_id": "0900302060",
                    "county_fips_2020": "09003",
                    "county_fips_2022": "09110",
                    "geo_resolution": "mcd",
                },
                {
                    "eavs_row_id": "2024:WI:5507953000",
                    "Year": 2024,
                    "State_Abbr": "WI",
                    "FIPSCode": "5507953000",
                    "canonical_geo_id": "5507953000",
                    "county_fips_2020": "55079",
                    "county_fips_2022": "55079",
                    "geo_resolution": "municipality_single_county",
                },
            ]
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # Stage Tier-A external/vra_sec203.parquet (2021 determination)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "SUMLVL": "050",
                    "LEVEL": "County",
                    "S203_GEOID": "05000US51013",
                    "ST": "51",
                    "CNTY": "013",
                    "MCD": "00000",
                    "NAMELSAD": "Arlington County",
                    "LANGUAGE": "Spanish",
                    "FLAG_COV": "1",
                    "VACIT": 20_000,
                    "VACLEP": 11_000,
                    "LEPPCT": 55.0,
                    "determination_year": 2021,
                },
                {
                    "SUMLVL": "050",
                    "LEVEL": "County",
                    "S203_GEOID": "05000US51013",
                    "ST": "51",
                    "CNTY": "013",
                    "MCD": "00000",
                    "NAMELSAD": "Arlington County",
                    "LANGUAGE": "Vietnamese",
                    "FLAG_COV": "1",
                    "VACIT": 12_000,
                    "VACLEP": 6_000,
                    "LEPPCT": 50.0,
                    "determination_year": 2021,
                },
                {
                    "SUMLVL": "060",
                    "LEVEL": "MCD",
                    "S203_GEOID": "06000US0900337000",
                    "ST": "09",
                    "CNTY": "000",
                    "MCD": "37000",
                    "NAMELSAD": "Hartford town",
                    "LANGUAGE": "Spanish",
                    "FLAG_COV": "1",
                    "VACIT": 25_000,
                    "VACLEP": 15_000,
                    "LEPPCT": 60.0,
                    "determination_year": 2021,
                },
            ]
        ),
        data_dir / "external" / "vra_sec203.parquet",
    )

    # Stage Tier-A external/county_cvap_5yr.parquet (2019-2023 vintage -> matches 2024, not 2018)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "51013",
                    "state_fips": "51",
                    "cvap_5yr_est": 175_000,
                    "cvap_5yr_moe": 1_200,
                    "cvap_5yr_rel_moe": 1_200 / 175_000,
                    "cvap_5yr_vintage": "2019-2023",
                    "race_schema_vintage": "omb_1997",
                    "cvap_rounding_grid": 5,
                },
                {
                    "county_fips_2022": "09110",
                    "state_fips": "09",
                    "cvap_5yr_est": 700_000,
                    "cvap_5yr_moe": 200_000,
                    "cvap_5yr_rel_moe": 200_000 / 700_000,
                    "cvap_5yr_vintage": "2019-2023",
                    "race_schema_vintage": "omb_1997",
                    "cvap_rounding_grid": 5,
                },
                {
                    "county_fips_2022": "55079",
                    "state_fips": "55",
                    "cvap_5yr_est": 680_000,
                    "cvap_5yr_moe": 3_000,
                    "cvap_5yr_rel_moe": 3_000 / 680_000,
                    "cvap_5yr_vintage": "2019-2023",
                    "race_schema_vintage": "omb_1997",
                    "cvap_rounding_grid": 5,
                },
            ]
        ),
        data_dir / "external" / "county_cvap_5yr.parquet",
    )

    # Stage Tier-A external/usda_ers/processed/{RUCC/2023,UIC/2024}.parquet
    write_parquet_atomic(
        pd.DataFrame(
            [
                {"county_fips_2022": "51013", "RUCC_2023": 1},
                {"county_fips_2022": "09110", "RUCC_2023": 6},
                {"county_fips_2022": "55079", "RUCC_2023": 1},
            ]
        ),
        data_dir / "external" / "usda_ers" / "processed" / "RUCC" / "2023.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {"county_fips_2022": "51013", "UIC_2024": 1},
                {"county_fips_2022": "09110", "UIC_2024": 5},
                {"county_fips_2022": "55079", "UIC_2024": 1},
            ]
        ),
        data_dir / "external" / "usda_ers" / "processed" / "UIC" / "2024.parquet",
    )

    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])

    # Mart 4 & 6 USDA ERS: 2024 populated (including CT 09110 rural=True); 2018 (<2020) stays NA!
    assert int(m4.loc[(2024, "51013"), "ers_rucc_2023"]) == 1
    assert int(m4.loc[(2024, "51013"), "ers_uic_2024"]) == 1
    assert bool(m4.loc[(2024, "51013"), "ers_rural_flag"]) is False
    assert int(m4.loc[(2024, "09110"), "ers_rucc_2023"]) == 6
    assert int(m4.loc[(2024, "09110"), "ers_uic_2024"]) == 5
    assert bool(m4.loc[(2024, "09110"), "ers_rural_flag"]) is True
    assert pd.isna(m4.loc[(2018, "51013"), "ers_rucc_2023"])
    assert pd.isna(m4.loc[(2018, "51013"), "ers_rural_flag"])

    assert int(m6.loc[(2024, "09110"), "ers_rucc_2023"]) == 6
    assert bool(m6.loc[(2024, "09110"), "ers_rural_flag"]) is True
    assert pd.isna(m6.loc[(2018, "51013"), "ers_rucc_2023"])

    # Mart 7 VRA Sec203: VA 51013 (2 langs), CT 09110 town rollup (1 lang), WI 55079 False
    assert bool(m7.loc[(2024, "51013"), "vra_sec203_covered"]) is True
    assert int(m7.loc[(2024, "51013"), "vra_sec203_language_count"]) == 2
    assert int(m7.loc[(2024, "51013"), "vra_sec203_determination_year"]) == 2021
    assert bool(m7.loc[(2024, "09110"), "vra_sec203_covered"]) is True
    assert int(m7.loc[(2024, "09110"), "vra_sec203_language_count"]) == 1
    assert bool(m7.loc[(2024, "55079"), "vra_sec203_covered"]) is False
    assert int(m7.loc[(2024, "55079"), "vra_sec203_language_count"]) == 0
    # 2018 precedes 2021 determination -> strictly <NA>!
    assert pd.isna(m7.loc[(2018, "51013"), "vra_sec203_covered"])
    assert pd.isna(m7.loc[(2018, "51013"), "vra_sec203_language_count"])

    # Mart 7 County CVAP: 2024 matches ACS 2023; 09110 high MOE; WI 55079 suppressed; 2018 NA!
    assert float(m7.loc[(2024, "51013"), "county_cvap_5yr_est"]) == pytest.approx(175_000.0)
    assert bool(m7.loc[(2024, "51013"), "county_cvap_high_moe_flag"]) is False
    assert pd.isna(m7.loc[(2024, "51013"), "county_cvap_suppression_reason"])
    assert bool(m7.loc[(2024, "09110"), "county_cvap_high_moe_flag"]) is True
    assert str(m7.loc[(2024, "55079"), "county_cvap_suppression_reason"]) == (
        "partial_wi_county_mcd_exclusion"
    )
    assert pd.isna(m7.loc[(2018, "51013"), "county_cvap_5yr_est"])


def test_mart_wave1_integrity_fema_a12e_confnotc_mart1_and_completeness_tiers(
    tmp_path: Path,
) -> None:
    """Verify OpenFEMA 0/False vs NA, mart_3 a12e/confnotc flags, mart_1 coverage, & 4 tiers."""
    import numpy as np

    from companions.mart import (
        build_mart_1_turnout_residual_votes,
        build_mart_3_list_maintenance_policy,
        build_mart_6_governance_finance_shocks,
    )

    data_dir = tmp_path / "data"
    ts_rows = [
        # 2018 VA (pre-2020 ungated sum, 1 of 2 jurisdictions missing turnout -> 0.5 coverage)
        {
            "eavs_row_id": "2018:VA:51013",
            "Year": 2018,
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "FIPSCode": "5101300000",
            "county_fips": "51013",
            "Jurisdiction_Name": "ARLINGTON",
            "regist_tot": 100_000.0,
            "turnout_tot": 60_000.0,
            "remov_novote": np.nan,
            "remov_convic": np.nan,
        },
        {
            "eavs_row_id": "2018:VA:51059",
            "Year": 2018,
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "FIPSCode": "5105900000",
            "county_fips": "51059",
            "Jurisdiction_Name": "FAIRFAX",
            "regist_tot": 500_000.0,
            "turnout_tot": np.nan,
            "remov_novote": 1_000.0,
            "remov_convic": 50.0,
        },
        # 2022 VA (uncovered by 2024 OpenFEMA -> FEMA cols stay NA; complete tier)
        {
            "eavs_row_id": "2022:VA:51013",
            "Year": 2022,
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "FIPSCode": "5101300000",
            "county_fips": "51013",
            "Jurisdiction_Name": "ARLINGTON",
            "regist_tot": 100_000.0,
            "turnout_tot": 70_000.0,
            "confnotc_tot": 150_000.0,
            "remov_novote": 200.0,
            "remov_convic": np.nan,
        },
        # 2024 VA (covered by 2024 OpenFEMA with 0 disasters -> 0/False; complete tier)
        {
            "eavs_row_id": "2024:VA:51013",
            "Year": 2024,
            "State_Full": "VIRGINIA",
            "State_Abbr": "VA",
            "FIPSCode": "5101300000",
            "county_fips": "51013",
            "Jurisdiction_Name": "ARLINGTON",
            "regist_tot": 100_000.0,
            "turnout_tot": 80_000.0,
            "confnotc_tot": 20_000.0,
            "remov_novote": np.nan,
            "remov_convic": np.nan,
        },
        # 2024 MA: intra-county partial reporting (2 towns in 25025, 1 missing turnout)
        {
            "eavs_row_id": "2024:MA:2502507000",
            "Year": 2024,
            "State_Full": "MASSACHUSETTS",
            "State_Abbr": "MA",
            "FIPSCode": "2502507000",
            "county_fips": "25025",
            "Jurisdiction_Name": "BOSTON",
            "regist_tot": 300_000.0,
            "turnout_tot": 200_000.0,
        },
        {
            "eavs_row_id": "2024:MA:2502513205",
            "Year": 2024,
            "State_Full": "MASSACHUSETTS",
            "State_Abbr": "MA",
            "FIPSCode": "2502513205",
            "county_fips": "25025",
            "Jurisdiction_Name": "CHELSEA",
            "regist_tot": 20_000.0,
            "turnout_tot": np.nan,
        },
        # 2024 ME: minor dropped MCD (2% of state voters with null county_fips_2022)
        {
            "eavs_row_id": "2024:ME:2300560545",
            "Year": 2024,
            "State_Full": "MAINE",
            "State_Abbr": "ME",
            "FIPSCode": "2300560545",
            "county_fips": "23005",
            "Jurisdiction_Name": "PORTLAND",
            "regist_tot": 98_000.0,
            "turnout_tot": 70_000.0,
        },
        {
            "eavs_row_id": "2024:ME:UOCAVA",
            "Year": 2024,
            "State_Full": "MAINE",
            "State_Abbr": "ME",
            "FIPSCode": "2300000000",
            "county_fips": None,
            "Jurisdiction_Name": "UOCAVA-ME",
            "regist_tot": 2_000.0,
            "turnout_tot": 1_500.0,
        },
        # 2024 WI: material dropped MCDs (10% of state voters with null county_fips_2022)
        {
            "eavs_row_id": "2024:WI:5507953000",
            "Year": 2024,
            "State_Full": "WISCONSIN",
            "State_Abbr": "WI",
            "FIPSCode": "5507953000",
            "county_fips": "55079",
            "Jurisdiction_Name": "MILWAUKEE",
            "regist_tot": 90_000.0,
            "turnout_tot": 70_000.0,
        },
        {
            "eavs_row_id": "2024:WI:MULTI",
            "Year": 2024,
            "State_Full": "WISCONSIN",
            "State_Abbr": "WI",
            "FIPSCode": "5500099999",
            "county_fips": None,
            "Jurisdiction_Name": "APPLETON MULTI",
            "regist_tot": 10_000.0,
            "turnout_tot": 8_000.0,
        },
    ]
    write_parquet_atomic(pd.DataFrame(ts_rows), data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "cvap_est": 125_000,
                    "registration_rate": 0.80,
                    "turnout_rate": 0.80,
                    "turnout_rate_coverage_share": 1.0,
                    "turnout_rate_cvap": 0.64,
                    "turnout_rate_cvap_coverage_share": 1.0,
                    "active_registration_rate": 0.75,
                }
            ]
        ),
        data_dir / "processed" / "state_rates.parquet",
    )
    # 2024-only OpenFEMA with a disaster in FL (not VA!) -> VA 2024 gets 0/False; VA 2022 stays NA!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "state_abbr": "FL",
                    "county_fips_2022": "12086",
                    "fema_disaster_number": "4828",
                    "is_tribal_declaration": False,
                }
            ]
        ),
        data_dir / "external" / "openfema_disasters.parquet",
    )

    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert bool(m1.loc[(2018, "VA"), "eavs_is_pre2020_ungated_sum"]) is True
    assert float(m1.loc[(2018, "VA"), "eavs_regist_jurisdiction_coverage_share"]) == pytest.approx(
        1.0
    )
    assert float(m1.loc[(2018, "VA"), "eavs_turnout_jurisdiction_coverage_share"]) == pytest.approx(
        0.5
    )
    assert bool(m1.loc[(2024, "VA"), "eavs_is_pre2020_ungated_sum"]) is False
    assert float(m1.loc[(2024, "VA"), "eavs_registration_rate"]) == pytest.approx(0.80)
    assert float(m1.loc[(2024, "VA"), "eavs_turnout_rate_coverage_share"]) == pytest.approx(1.0)
    assert float(m1.loc[(2024, "VA"), "eavs_turnout_rate_cvap_coverage_share"]) == pytest.approx(
        1.0
    )

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m3.loc[(2018, "51013"), "eavs_a12e_verified_not_a12d"]) is False
    assert bool(m3.loc[(2018, "51059"), "eavs_a12e_verified_not_a12d"]) is True
    assert bool(m3.loc[(2022, "51013"), "eavs_a12e_verified_not_a12d"]) is True
    assert bool(m3.loc[(2024, "51013"), "eavs_a12e_verified_not_a12d"]) is False
    assert bool(m3.loc[(2022, "51013"), "state_confnotc_rate_exceeds_one_flag"]) is True
    assert bool(m3.loc[(2024, "51013"), "state_confnotc_rate_exceeds_one_flag"]) is False
    assert pd.isna(m3.loc[(2018, "51013"), "state_confnotc_rate_exceeds_one_flag"])

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # OpenFEMA 2024 covered -> 0/False; 2022 uncovered -> <NA>!
    assert int(m6.loc[(2024, "51013"), "fema_disaster_count"]) == 0
    assert bool(m6.loc[(2024, "51013"), "fema_has_pre_election_dr"]) is False
    assert bool(m6.loc[(2024, "51013"), "fema_state_has_tribal_decl"]) is False
    assert pd.isna(m6.loc[(2022, "51013"), "fema_disaster_count"])
    assert pd.isna(m6.loc[(2022, "51013"), "fema_has_pre_election_dr"])
    assert pd.isna(m6.loc[(2022, "51013"), "fema_state_has_tribal_decl"])

    # All 4 county_rollup_completeness_tier enum values verified!
    assert str(m6.loc[(2024, "51013"), "county_rollup_completeness_tier"]) == "complete"
    assert str(m6.loc[(2024, "25025"), "county_rollup_completeness_tier"]) == "partial_intra_county"
    assert (
        str(m6.loc[(2024, "23005"), "county_rollup_completeness_tier"])
        == "partial_dropped_mcds_minor"
    )
    assert (
        str(m6.loc[(2024, "55079"), "county_rollup_completeness_tier"])
        == "partial_dropped_mcds_material"
    )


def test_parquet_column_projection_reduces_decoded_columns_with_exact_value_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """build_all_marts projects wide Parquet reads while keeping outputs 100% value-identical."""
    import numpy as np

    from companions import mart

    data_dir = tmp_path / "data"
    rng = np.random.default_rng(7)
    n = 60
    years = np.tile([2020, 2022, 2024], n // 3)
    states = np.repeat(["VA", "NC", "OH"], n // 3)
    co = [f"{51001 + (i % 10):05d}" for i in range(n)]
    ts_data: dict[str, object] = {
        "eavs_row_id": [f"{y}:{s}:{i}" for i, (y, s) in enumerate(zip(years, states, strict=True))],
        "Year": years.astype(np.int64),
        "State_Full": states,
        "State_Abbr": states,
        "FIPSCode": [f"{c}00000" for c in co],
        "county_fips": co,
        "Jurisdiction_Name": [f"County {i}" for i in range(n)],
        "turnout_tot": rng.integers(500, 10_000, size=n).astype(float),
        "turnout_ed": rng.integers(200, 5_000, size=n).astype(float),
        "turnout_ev": rng.integers(100, 3_000, size=n).astype(float),
        "turnout_mail": rng.integers(50, 2_000, size=n).astype(float),
        "regist_tot": rng.integers(1_000, 20_000, size=n).astype(float),
        "regist_actv": rng.integers(800, 18_000, size=n).astype(float),
        "mail_trans_tot": rng.integers(100, 3_000, size=n).astype(float),
        "mail_ret": rng.integers(80, 2_500, size=n).astype(float),
        "mail_rej_tot": rng.integers(0, 50, size=n).astype(float),
        "mail_cure_tot": rng.integers(2, 40, size=n).astype(float),
        "mail_cure_count": rng.integers(1, 30, size=n).astype(float),
        "mail_cure_rej": rng.integers(0, 10, size=n).astype(float),
        "remov_tot": rng.integers(5, 300, size=n).astype(float),
        "confnotc_tot": rng.integers(10, 500, size=n).astype(float),
        "dropbox_tot": rng.integers(1, 10, size=n).astype(float),
        "mail_ret_dropbox_tot": rng.integers(5, 200, size=n).astype(float),
        "pworker_tot": rng.integers(10, 100, size=n).astype(float),
        "pworker_new": rng.integers(1, 20, size=n).astype(float),
        "drenovvpat_use": rng.integers(0, 2, size=n).astype(float),
        "epb_use": rng.integers(0, 2, size=n).astype(float),
        "trans_tot": rng.integers(5, 100, size=n).astype(float),
        "retrn_tot": rng.integers(3, 80, size=n).astype(float),
        "count_tot": rng.integers(2, 70, size=n).astype(float),
        "rej_tot": rng.integers(0, 10, size=n).astype(float),
        "sdr_tot": rng.integers(5, 100, size=n).astype(float),
        "sdr_ed": rng.integers(2, 60, size=n).astype(float),
        "sdr_noed": rng.integers(2, 40, size=n).astype(float),
    }
    for k in range(150):
        ts_data[f"unused_eavs_col_{k:03d}"] = rng.random(n)
    write_parquet_atomic(pd.DataFrame(ts_data), data_dir / "cleaned" / "timeseries.parquet")

    sent_data: dict[str, object] = {
        "eavs_row_id": ts_data["eavs_row_id"],
        "Year": ts_data["Year"],
        "State_Abbr": ts_data["State_Abbr"],
        "FIPSCode": ts_data["FIPSCode"],
        "Jurisdiction_Name": ts_data["Jurisdiction_Name"],
        "regist_tot": pd.Series([0] * n, dtype="Int8"),
        "regist_actv": pd.Series([0] * n, dtype="Int8"),
        "turnout_tot": pd.Series([0] * n, dtype="Int8"),
        "mail_ret": pd.Series([0] * n, dtype="Int8"),
        "mail_cure_tot": pd.Series([0] * n, dtype="Int8"),
        "confnotc_tot": pd.Series([0] * n, dtype="Int8"),
        "dropbox_tot": pd.Series([0] * n, dtype="Int8"),
        "pworker_tot": pd.Series([0] * n, dtype="Int8"),
        "trans_tot": pd.Series([0] * n, dtype="Int8"),
        "sdr_tot": pd.Series([0] * n, dtype="Int8"),
    }
    for k in range(150):
        sent_data[f"unused_eavs_col_{k:03d}"] = pd.Series([pd.NA] * n, dtype="Int8")
    write_parquet_atomic(
        pd.DataFrame(sent_data), data_dir / "cleaned" / "timeseries_sentinels.parquet"
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_data["eavs_row_id"],
                "Year": ts_data["Year"],
                "State_Abbr": ts_data["State_Abbr"],
                "FIPSCode": ts_data["FIPSCode"],
                "county_fips_2022": co,
                "county_fips_2020": co,
                "unused_bridge_col": ["x"] * n,
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    real_read = pd.read_parquet
    proj_cols_decoded: list[int] = []
    proj_reads_by_name: dict[str, int] = {}

    def _counting_read(path, *args, **kwargs):
        df = real_read(path, *args, **kwargs)
        fname = Path(path).name
        if fname in {
            "timeseries.parquet",
            "timeseries_sentinels.parquet",
            "eavs_geo_bridge.parquet",
        }:
            proj_cols_decoded.append(len(df.columns))
            proj_reads_by_name[fname] = proj_reads_by_name.get(fname, 0) + 1
        return df

    monkeypatch.setattr(pd, "read_parquet", _counting_read)
    res_proj = mart.build_all_marts(
        data_dir, out_dir=tmp_path / "marts_proj", skip_empty_marts=True, verify_odcs=False
    )
    proj_total = sum(proj_cols_decoded)
    assert proj_reads_by_name == {
        "timeseries.parquet": 1,
        "timeseries_sentinels.parquet": 1,
        "eavs_geo_bridge.parquet": 1,
    }

    # Compare against unprojected full-table reads (bypassing _read_parquet_projected).
    full_cols_decoded: list[int] = []

    def _counting_full_read(path, *args, **kwargs):
        df = real_read(path, *args, **kwargs)
        if Path(path).name in {
            "timeseries.parquet",
            "timeseries_sentinels.parquet",
            "eavs_geo_bridge.parquet",
        }:
            full_cols_decoded.append(len(df.columns))
        return df

    monkeypatch.setattr(pd, "read_parquet", _counting_full_read)
    monkeypatch.setattr(mart, "_read_parquet_projected", lambda p, columns=None: pd.read_parquet(p))
    res_full = mart.build_all_marts(
        data_dir, out_dir=tmp_path / "marts_full", skip_empty_marts=True, verify_odcs=False
    )
    full_total = sum(full_cols_decoded)

    assert proj_total < full_total * 0.25, (proj_total, full_total)
    for k in sorted(res_proj.keys()):
        p1, p2 = res_proj[k]["parquet_path"], res_full[k]["parquet_path"]
        assert (p1 is None) == (p2 is None), k
        if p1 is not None:
            pd.testing.assert_frame_equal(
                real_read(p1), real_read(p2), check_exact=False, rtol=1e-12, atol=1e-12
            )


def test_wave2_mart_integrity_blockers_majors_vintage_gates_and_cook_2014(
    tmp_path: Path,
) -> None:
    """Wave 2 RCA regressions: CTCL 2020-only, Hall CA-only, EAC VVSG 2.0/VSTL gating, OpenFEMA
    incident_begin_date, ALFIN stub masking + coa_authority_tier fallback, Cook 2014 N>D
    suppression, Mart 8 single-row CVR + inseparable under/overvotes, and vintage gates."""
    from companions.common import receipt_path_for

    data_dir = tmp_path / "data"
    extra = tmp_path / "companions_c"

    # Multi-year EAVS spine spanning 2014, 2018, 2020, 2024 across:
    # - IL Cook (17031): 2014 Chicago (50.4% voters) reports mail_rej_tot > mail_ret (N>D!)
    # - CA Alameda (06001) & OR Multnomah (41051): Hall CA-only VBM scope + CTCL 2020-only
    # - MO St. Louis (29189): OpenFEMA 2024 incident_begin_date with 2025 declaration_date!
    # - FL Miami-Dade (12086): self-reported race state WITHOUT attached SVRA -> guard True!
    ts_rows = [
        # 2014 Cook County IL: Chicago (50.4% voters, N>D!) + Suburban Cook (49.6% voters, clean)
        {
            "eavs_row_id": "2014:IL:1714000000",
            "Year": 2014,
            "State_Full": "ILLINOIS",
            "State_Abbr": "IL",
            "FIPSCode": "1714000000",
            "county_fips": "17031",
            "Jurisdiction_Name": "CHICAGO CITY",
            "turnout_tot": 700_000.0,
            "regist_tot": 1_512_000.0,
            "regist_actv": 1_400_000.0,
            "mail_trans_tot": 60_000.0,
            "mail_ret": 40_000.0,
            "mail_rej_tot": 45_000.0,  # N > D anomaly!
            "remov_tot": 10_000.0,
        },
        {
            "eavs_row_id": "2014:IL:1703100000",
            "Year": 2014,
            "State_Full": "ILLINOIS",
            "State_Abbr": "IL",
            "FIPSCode": "1703100000",
            "county_fips": "17031",
            "Jurisdiction_Name": "COOK COUNTY",
            "turnout_tot": 680_000.0,
            "regist_tot": 1_488_000.0,
            "regist_actv": 1_380_000.0,
            "mail_trans_tot": 50_000.0,
            "mail_ret": 40_000.0,
            "mail_rej_tot": 400.0,
            "remov_tot": 9_000.0,
        },
        # 2018 + 2020 + 2024 CA Alameda (06001) and OR Multnomah (41051)
        *[
            {
                "eavs_row_id": f"{yr}:CA:0600100000",
                "Year": yr,
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "FIPSCode": "0600100000",
                "county_fips": "06001",
                "Jurisdiction_Name": "ALAMEDA COUNTY",
                "turnout_tot": 500_000.0,
                "regist_tot": 800_000.0,
                "regist_actv": 750_000.0,
                "mail_trans_tot": 600_000.0,
                "mail_ret": 450_000.0,
                "mail_rej_tot": 4_500.0,
                "remov_tot": 20_000.0,
            }
            for yr in (2018, 2020, 2024)
        ],
        *[
            {
                "eavs_row_id": f"{yr}:OR:4105100000",
                "Year": yr,
                "State_Full": "OREGON",
                "State_Abbr": "OR",
                "FIPSCode": "4105100000",
                "county_fips": "41051",
                "Jurisdiction_Name": "MULTNOMAH COUNTY",
                "turnout_tot": 400_000.0,
                "regist_tot": 550_000.0,
                "regist_actv": 520_000.0,
                "mail_trans_tot": 500_000.0,
                "mail_ret": 400_000.0,
                "mail_rej_tot": 2_000.0,
                "remov_tot": 10_000.0,
            }
            for yr in (2018, 2020, 2024)
        ],
        # 2024 MO St. Louis County (29189) & FL Miami-Dade (12086)
        {
            "eavs_row_id": "2024:MO:2918900000",
            "Year": 2024,
            "State_Full": "MISSOURI",
            "State_Abbr": "MO",
            "FIPSCode": "2918900000",
            "county_fips": "29189",
            "Jurisdiction_Name": "ST LOUIS COUNTY",
            "turnout_tot": 450_000.0,
            "regist_tot": 700_000.0,
            "regist_actv": 650_000.0,
            "mail_trans_tot": 100_000.0,
            "mail_ret": 90_000.0,
            "mail_rej_tot": 900.0,
            "remov_tot": 15_000.0,
        },
        {
            "eavs_row_id": "2024:FL:1208600000",
            "Year": 2024,
            "State_Full": "FLORIDA",
            "State_Abbr": "FL",
            "FIPSCode": "1208600000",
            "county_fips": "12086",
            "Jurisdiction_Name": "MIAMI-DADE COUNTY",
            "turnout_tot": 1_000_000.0,
            "regist_tot": 1_500_000.0,
            "regist_actv": 1_400_000.0,
            "mail_trans_tot": 400_000.0,
            "mail_ret": 350_000.0,
            "mail_rej_tot": 3_500.0,
            "remov_tot": 30_000.0,
        },
    ]
    ts_df = pd.DataFrame(ts_rows)
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "Jurisdiction_Name": ts_df["Jurisdiction_Name"],
                "regist_tot": pd.Series([0] * len(ts_df), dtype="Int8"),
                "regist_actv": pd.Series([0] * len(ts_df), dtype="Int8"),
                "turnout_tot": pd.Series([0] * len(ts_df), dtype="Int8"),
            }
        ),
        data_dir / "cleaned" / "timeseries_sentinels.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "Jurisdiction_Name": ts_df["Jurisdiction_Name"],
                "canonical_geo_id": [f"{r['State_Abbr']}:{r['county_fips']}" for r in ts_rows],
                "county_fips_2020": ts_df["county_fips"],
                "county_fips_2022": ts_df["county_fips"],
                "geo_resolution": "county",
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # Tier-A county_cvap_5yr (triggers timeseries_sentinels read in mart_7 -> receipt check!)
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "12086",
                    "county_fips_2020": "12086",
                    "State_Abbr": "FL",
                    "cvap_5yr_vintage": "2020-2024",
                    "cvap_5yr_est": 1_800_000.0,
                    "cvap_5yr_moe": 5_000.0,
                }
            ]
        ),
        data_dir / "external" / "county_cvap_5yr.parquet",
    )

    # [MAJOR-1] Real _OPENFEMA_SCHEMA without Year column: incident in 2024, declared in 2025!
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "disaster_number": 4862,
                    "fema_declaration_string": "DR-4862-MO",
                    "state_abbr": "MO",
                    "fips_state_code": "29",
                    "fips_county_code": "189",
                    "county_fips_2020": "29189",
                    "is_statewide_declaration": False,
                    "is_tribal_noncounty_declaration": False,
                    "declaration_type": "DR",
                    "incident_type": "Severe Storm",
                    "incident_begin_date": "2024-11-02",
                    "incident_end_date": "2024-11-06",
                    "declaration_date": "2025-03-18",
                    "designated_area": "St. Louis (County)",
                }
            ]
        ),
        data_dir / "external" / "openfema_disasters.parquet",
    )

    # [BLOCKER-1] CTCL panel repeating 2020 grant amounts across 2018 & 2020
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2018,
                    "county_fips_2022": "06001",
                    "grant_amount_usd": 1_200_000.0,
                    "grant_amount_per_capita": 0.72,
                    "received_ctcl_grant": True,
                },
                {
                    "Year": 2020,
                    "county_fips_2022": "06001",
                    "grant_amount_usd": 1_200_000.0,
                    "grant_amount_per_capita": 0.72,
                    "received_ctcl_grant": True,
                },
            ]
        ),
        extra / "finance" / "ctcl_grants_panel.parquet",
        source_urls=["https://example.test/ctcl"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # [BLOCKER-2] Hall CA VCA adoption (CA only -> OR must remain NULL, NOT False!)
    write_parquet_with_receipt(
        pd.DataFrame([{"county_fips_2022": "06001", "vca_first_year": 2022}]),
        extra / "governance" / "hall_ca_vbm_adoption.parquet",
        source_urls=["https://example.test/hall"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # [BLOCKER-3] EAC voting systems (undated VVSG 2.0 "In Testing" + dated 2024 VVSG 2.0) & VSTLs
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "certification_date": None,
                    "certification_status": "In Testing",
                    "testing_standard": "VVSG 2.0",
                },
                {
                    "certification_date": "2024-06-01",
                    "certification_status": "Certified",
                    "testing_standard": "VVSG 2.0",
                },
                {
                    "certification_date": "2016-04-01",
                    "certification_status": "Certified",
                    "testing_standard": "VVSG 1.0",
                },
            ]
        ),
        extra / "tech" / "eac_voting_systems.parquet",
        source_urls=["https://example.test/eac_sys"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"State_Abbr": "AL", "accreditation_status": "Accredited"},
                {"State_Abbr": "CO", "accreditation_status": "Accredited"},
                {"State_Abbr": "CA", "accreditation_status": "Expired Accreditation"},
            ]
        ),
        extra / "tech" / "eac_testing_labs.parquet",
        source_urls=["https://example.test/eac_labs"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # [MAJOR-3 & MINOR-4] Pre-built Tier-C harmonized budget with STUB ALFIN (Code 89 = 0/NA)
    # and missing authority_coverage_tier (must derive fallback + mask stub share to NA!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "is_preferred_source": True,
                    "coa_scope_grade": "election_only",
                    "spend_basis": "actual_expenditure",
                    "source_system": "ca_sco",
                    "election_spend_total_usd": 10_000_000.0,
                    "alfin_code89_general_gov_usd": float("nan"),  # stub ALFIN!
                    "alfin_total_direct_exp_usd": 15_000_000.0,  # would inflate to 66.7%!
                    "election_share_of_county_budget": 10_000_000.0 / 15_000_000.0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "OR",
                    "county_fips_2022": "41051",
                    "is_preferred_source": True,
                    "coa_scope_grade": "election_only",
                    "spend_basis": "actual_expenditure",
                    "source_system": "state_comptroller",
                    "election_spend_total_usd": 5_000_000.0,
                    "alfin_code89_general_gov_usd": 50_000_000.0,  # complete ALFIN!
                    "alfin_total_direct_exp_usd": 500_000_000.0,
                    "election_share_of_county_budget": 0.01,
                },
            ]
        ),
        extra / "finance" / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # [MAJOR-8] Static Tier-C snapshots that must be vintage-gated (NULL in 2018, active >=2020/24)
    write_parquet_with_receipt(
        pd.DataFrame(
            [{"State_Abbr": "CA", "overall_score": 45.0, "overall_score_pct": 80.0, "Year": 2026}]
        ),
        extra / "policy" / "map_scores_2026.parquet",
        source_urls=["https://example.test/map"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "06001",
                    "rac_total_jobs": 800_000.0,
                    "wac_total_jobs": 750_000.0,
                    "od_year": 2022,
                }
            ]
        ),
        extra / "polls" / "census_lodes8_county_commuting.parquet",
        source_urls=["https://example.test/lodes"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [{"county_fips_2022": "06001", "site_type": "polling_place", "ada_accessible": 1.0}]
        ),
        extra / "polls" / "polling_places_national_registry.parquet",
        source_urls=["https://example.test/reg"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame([{"State_Abbr": "CA", "n_districts": 52, "enacted_e_dem": 42.0}]),
        extra / "gov" / "alarm_50states_cd2020_sim_benchmarks.parquet",
        source_urls=["https://example.test/alarm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame([{"county_fips_2022": "06001", "rpl_themes": 0.42}]),
        extra / "equity" / "cdc_svi_2022_county.parquet",
        source_urls=["https://example.test/svi"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # [MAJOR-6] Mart 8 crosswalks (118 & 119) + CVR with inseparable 0/0 under/overvotes!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": cong,
                    "county_fips_2022": "06001",
                    "cd_geoid": "0612",
                    "State_Abbr": "CA",
                    "county_vap_share_in_cd": 1.0,
                    "vap20": 600_000.0,
                    "is_split_county": False,
                }
                for cong in (118, 119)
            ]
        ),
        extra / "cw" / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/cw"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "ballots_cast": 500_000.0,
                    "undervotes": 0.0,
                    "overvotes": 0.0,
                    "residual_votes": 7_500.0,  # inseparable 0/0 -> MUST emit NULL under/over!
                },
                {
                    "Year": 2026,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06001",
                    "ballots_cast": 400_000.0,
                    "undervotes": 3_000.0,
                    "overvotes": 1_000.0,
                    "residual_votes": 4_000.0,
                },
            ]
        ),
        extra / "cvr" / "ga_cvr_forensics.parquet",
        source_urls=["https://example.test/cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    res = build_all_marts(data_dir, extra_roots=(extra,), tier="C")

    # Mart 1: nullable eavs_active_registration_rate_exceeds_one_flag (NA when state_rates absent)
    m1 = pd.read_parquet(res["mart_1_turnout_residual_votes"]["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert pd.isna(m1.loc[(2018, "CA"), "eavs_active_registration_rate_exceeds_one_flag"])

    # Mart 2: 2014 Cook County IL N>D 50.4% voter share -> partial_intra_county & suppressed rate!
    m2 = pd.read_parquet(res["mart_2_mail_rejection_lost_votes"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    cook14 = m2.loc[(2014, "17031")]
    assert bool(cook14["is_partial_county_reporting"]) is True
    assert str(cook14["county_rollup_completeness_tier"]) == "partial_intra_county"
    assert pd.isna(cook14["eavs_mail_rejection_rate"])
    # Return rate (40k/60k + 40k/50k = 80k/110k) had zero N>D anomaly and still publishes!
    assert float(cook14["eavs_mail_return_rate"]) == pytest.approx(80_000.0 / 110_000.0)

    # Mart 3: excess_purge_anomaly_flag is NA when churn absent; MAP gated >= 2024
    m3 = pd.read_parquet(res["mart_3_list_maintenance_policy"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert pd.isna(m3.loc[(2018, "06001"), "excess_purge_anomaly_flag"])
    assert pd.isna(m3.loc[(2018, "06001"), "map_overall_score"])
    assert pd.isna(m3.loc[(2020, "06001"), "map_overall_score"])
    assert float(m3.loc[(2024, "06001"), "map_overall_score"]) == pytest.approx(45.0)

    # Mart 4: LODES gated >= 2020; polling registry gated >= 2024
    m4 = pd.read_parquet(res["mart_4_polling_access_voter_exp"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert pd.isna(m4.loc[(2018, "06001"), "lodes_rac_total_jobs"])
    assert float(m4.loc[(2020, "06001"), "lodes_rac_total_jobs"]) == pytest.approx(800_000.0)
    assert pd.isna(m4.loc[(2020, "06001"), "registry_polling_site_count"])
    assert int(m4.loc[(2024, "06001"), "registry_polling_site_count"]) == 1

    # Mart 5: undated "In Testing" VVSG 2.0 excluded; VVSG 2.0 == 0 pre-2022 & 1 in 2024;
    # snapshot VSTL count NULL in 2018/2020 and 2 in 2024!
    m5 = pd.read_parquet(res["mart_5_tech_audits_certification"]["parquet_path"]).set_index(
        ["Year", "State_Abbr"]
    )
    assert int(m5.loc[(2018, "CA"), "eac_vvsg_2_0_systems_total"]) == 0
    assert int(m5.loc[(2020, "CA"), "eac_vvsg_2_0_systems_total"]) == 0
    assert int(m5.loc[(2024, "CA"), "eac_vvsg_2_0_systems_total"]) == 1
    assert pd.isna(m5.loc[(2018, "CA"), "eac_accredited_vstls_total"])
    assert pd.isna(m5.loc[(2020, "CA"), "eac_accredited_vstls_total"])
    assert int(m5.loc[(2024, "CA"), "eac_accredited_vstls_total"]) == 2

    # Mart 6: CTCL 2020-only; Hall CA-only (OR is NULL!); OpenFEMA incident_begin_date=2024;
    # ALFIN stub masked on CA 06001 while complete OR 41051 preserved; coa_authority_tier derived;
    # ALARM gated >= 2020!
    m6 = pd.read_parquet(res["mart_6_governance_finance_shocks"]["parquet_path"]).set_index(
        ["Year", "county_fips_2022"]
    )
    assert pd.isna(m6.loc[(2018, "06001"), "ctcl_grant_amount_usd"])
    assert pd.isna(m6.loc[(2018, "06001"), "ctcl_received_grant"])
    assert float(m6.loc[(2020, "06001"), "ctcl_grant_amount_usd"]) == pytest.approx(1_200_000.0)
    assert bool(m6.loc[(2020, "06001"), "ctcl_received_grant"]) is True
    assert bool(m6.loc[(2020, "06001"), "hall_vbm_adopted_flag"]) is False
    assert bool(m6.loc[(2024, "06001"), "hall_vbm_adopted_flag"]) is True
    assert pd.isna(m6.loc[(2024, "41051"), "hall_vbm_adopted_flag"])  # OR is NOT False!
    assert int(m6.loc[(2024, "29189"), "fema_disaster_count"]) == 1
    assert bool(m6.loc[(2024, "29189"), "fema_has_pre_election_dr"]) is True
    assert pd.isna(m6.loc[(2024, "06001"), "election_share_of_county_budget"])  # ALFIN stub masked!
    assert float(m6.loc[(2024, "06001"), "alfin_total_direct_exp_usd"]) == pytest.approx(
        15_000_000.0
    )
    assert pd.notna(m6.loc[(2024, "06001"), "coa_authority_tier"])
    assert float(m6.loc[(2024, "41051"), "election_share_of_county_budget"]) == pytest.approx(0.01)
    assert pd.isna(m6.loc[(2018, "06001"), "alarm_cd2020_n_districts"])
    assert int(m6.loc[(2020, "06001"), "alarm_cd2020_n_districts"]) == 52

    # Mart 7: ecological_fallacy_guard_flag=True on FL when SVRA absent; cps flag=NA;
    # SVI gated >= 2020; timeseries_sentinels.parquet recorded in receipt!
    m7_path = res["mart_7_equity_disability_tribal_litigation"]["parquet_path"]
    m7 = pd.read_parquet(m7_path).set_index(["Year", "county_fips_2022"])
    assert bool(m7.loc[(2024, "12086"), "is_self_reported_race_state"]) is True
    assert bool(m7.loc[(2024, "12086"), "ecological_fallacy_guard_flag"]) is True
    assert pd.isna(m7.loc[(2024, "12086"), "cps_hur_achen_raked_flag"])
    assert pd.isna(m7.loc[(2018, "06001"), "svi_rpl_themes"])
    assert float(m7.loc[(2020, "06001"), "svi_rpl_themes"]) == pytest.approx(0.42)
    m7_receipt = json.loads(receipt_path_for(m7_path).read_text(encoding="utf-8"))
    assert any(
        "timeseries_sentinels.parquet" in str(k) for k in m7_receipt.get("raw_sha256", {}).keys()
    )

    # Mart 8: ZERO CVR duplication across metric_name & congress; NYC/Dominion 0/0 under/over -> NA;
    # Year=2026 on congress=119 has is_active_congress_boundary=False!
    m8 = pd.read_parquet(res["mart_8_cd_rollups_cvr_forensics"]["parquet_path"])
    cvr_rows = m8.loc[m8["has_cvr_forensics"]]
    assert len(cvr_rows) == 2  # strictly ONE row for 2024 and ONE row for 2026!
    assert set(cvr_rows["metric_name"].tolist()) == {"cvr_forensics_only"}
    assert float(m8["cvr_ballot_contest_evaluations"].sum()) == pytest.approx(900_000.0)
    m8_idx = m8.set_index(["Year", "congress", "cd_geoid", "metric_name"])
    r24 = m8_idx.loc[(2024, 119, "0612", "cvr_forensics_only")]
    assert pd.isna(r24["cvr_undervotes"])
    assert pd.isna(r24["cvr_overvotes"])
    assert float(r24["cvr_residual_votes"]) == pytest.approx(7_500.0)
    assert bool(r24["is_active_congress_boundary"]) is True
    r26 = m8_idx.loc[(2026, 119, "0612", "cvr_forensics_only")]
    assert bool(r26["is_active_congress_boundary"]) is False
    assert bool(r26["is_retrojected_boundary"]) is False


def test_wave3_il_swap_zero_turnout_mail_funnel_nonsep_cvr_hall_and_weights(
    tmp_path: Path,
) -> None:
    """Wave 3 RCA regressions: IL 2020 swap mask, MD 2006 zero-turnout flag, mail funnel flag,
    non-separable Dominion CVR mask, Hall CA-only filter, and per-county weight fallback."""
    import numpy as np

    from companions.common import write_parquet_with_receipt
    from companions.mart import (
        _ALL_MARTS_TS_UNION_COLS,
        _county_row_weights,
        build_mart_1_turnout_residual_votes,
        build_mart_2_mail_rejection_lost_votes,
        build_mart_3_list_maintenance_policy,
        build_mart_6_governance_finance_shocks,
        build_mart_8_cd_rollups_cvr_forensics,
    )

    # Dead bridge-only cols removed from _ALL_MARTS_TS_UNION_COLS
    assert "canonical_geo_id" not in _ALL_MARTS_TS_UNION_COLS
    assert "geo_resolution" not in _ALL_MARTS_TS_UNION_COLS

    # Per-county fallback in _county_row_weights (regist_tot -> turnout_tot -> 1.0)
    w_df = pd.DataFrame(
        {
            "Year": [2020, 2020, 2020, 2020, 2020, 2020],
            "State_Abbr": ["XX"] * 6,
            "county_fips_2022": ["01001", "01001", "01003", "01003", "01005", "01005"],
            "regist_tot": [100.0, 300.0, 0.0, 0.0, np.nan, np.nan],
            "turnout_tot": [10.0, 20.0, 25.0, 75.0, 0.0, np.nan],
        }
    )
    wts = _county_row_weights(w_df, group_keys=["Year", "State_Abbr", "county_fips_2022"])
    assert wts.tolist() == pytest.approx([100.0, 300.0, 25.0, 75.0, 1.0, 1.0])

    data_dir = tmp_path / "data"
    extra = tmp_path / "extra"
    out_dir = tmp_path / "out"
    (data_dir / "cleaned").mkdir(parents=True)

    # Core timeseries with:
    # - 2006 MD literal-zero turnout (coverage_share=1.0, turnout_tot=0.0)
    # - 2020 IL St. Clair (1716300000) and Stark (1717500000) Section A swap
    # - 2024 FL county for mail_funnel_accepted_gt_returned_flag
    # - 2024 CA + NV counties for Hall CA-only scope guard
    ts_df = pd.DataFrame(
        [
            {
                "Year": 2006,
                "State_Abbr": "MD",
                "FIPSCode": "2400100000",
                "Jurisdiction_Name": "Allegany County",
                "regist_tot": 45_000.0,
                "regist_actv": 42_000.0,
                "turnout_tot": 0.0,
                "remov_tot": np.nan,
                "remov_novote": np.nan,
                "remov_convic": np.nan,
                "confnotc_tot": np.nan,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "FIPSCode": "1716300000",
                "Jurisdiction_Name": "ST. CLAIR COUNTY",
                "regist_tot": 4_030.0,
                "regist_actv": 3_800.0,
                "turnout_tot": 120_617.0,
                "remov_tot": 440.0,
                "remov_novote": 100.0,
                "remov_convic": 10.0,
                "confnotc_tot": 200.0,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "FIPSCode": "1717500000",
                "Jurisdiction_Name": "STARK COUNTY",
                "regist_tot": 177_097.0,
                "regist_actv": 160_000.0,
                "turnout_tot": 2_882.0,
                "remov_tot": 20_392.0,
                "remov_novote": 5_000.0,
                "remov_convic": 200.0,
                "confnotc_tot": 9_000.0,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "FIPSCode": "1703100000",
                "Jurisdiction_Name": "COOK COUNTY",
                "regist_tot": 3_000_000.0,
                "regist_actv": 2_800_000.0,
                "turnout_tot": 2_200_000.0,
                "remov_tot": 150_000.0,
                "remov_novote": 30_000.0,
                "remov_convic": 1_000.0,
                "confnotc_tot": 50_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "FIPSCode": "1201100000",
                "Jurisdiction_Name": "Broward County",
                "regist_tot": 1_200_000.0,
                "regist_actv": 1_100_000.0,
                "turnout_tot": 900_000.0,
                "mail_trans_tot": 300_000.0,
                "mail_ret": 250_000.0,
                "mail_count": 251_000.0,
                "mail_rej_tot": 2_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "CA",
                "FIPSCode": "0600100000",
                "Jurisdiction_Name": "Alameda County",
                "regist_tot": 950_000.0,
                "regist_actv": 900_000.0,
                "turnout_tot": 700_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "NV",
                "FIPSCode": "3200300000",
                "Jurisdiction_Name": "Clark County",
                "regist_tot": 1_400_000.0,
                "regist_actv": 1_200_000.0,
                "turnout_tot": 1_000_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "GA",
                "FIPSCode": "1312100000",
                "Jurisdiction_Name": "Fulton County",
                "regist_tot": 800_000.0,
                "regist_actv": 750_000.0,
                "turnout_tot": 550_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    bridge_df = pd.DataFrame(
        [
            {
                "Year": int(r.Year),
                "State_Abbr": str(r.State_Abbr),
                "FIPSCode": str(r.FIPSCode),
                "canonical_geo_id": f"{r.State_Abbr}_{r.FIPSCode}",
                "geo_resolution": "county",
                "county_fips_2022": str(r.FIPSCode)[:5],
                "county_fips_2020": str(r.FIPSCode)[:5],
                "county_fips": str(r.FIPSCode)[:5],
            }
            for r in ts_df.itertuples(index=False)
        ]
    )
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    # Expected churn for 2020 IL counties (so Stark would flag excess purge if unmasked!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "county_fips_2022": "17163",
                    "migration_outflow_count": 10_000.0,
                    "adult_deaths_count": 2_000.0,
                    "expected_natural_churn_count": 12_000.0,
                    "expected_natural_churn_rate": 0.06,
                    "churn_components_complete": True,
                },
                {
                    "Year": 2020,
                    "county_fips_2022": "17175",
                    "migration_outflow_count": 250.0,
                    "adult_deaths_count": 60.0,
                    "expected_natural_churn_count": 310.0,
                    "expected_natural_churn_rate": 0.075,
                    "churn_components_complete": True,
                },
                {
                    "Year": 2020,
                    "county_fips_2022": "17031",
                    "migration_outflow_count": 100_000.0,
                    "adult_deaths_count": 40_000.0,
                    "expected_natural_churn_count": 140_000.0,
                    "expected_natural_churn_rate": 0.047,
                    "churn_components_complete": True,
                },
            ]
        ),
        extra / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Mail funnel with Broward FL accepted > returned
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "12011",
                    "return_channel_scope": "all_absentee",
                    "stage_1_requested": 300_000.0,
                    "stage_3_mailed": 295_000.0,
                    "stage_4_returned": 250_000.0,
                    "stage_7_counted": 251_000.0,
                }
            ]
        ),
        extra / "mail_lifecycle_funnel_7state.parquet",
        source_urls=["https://example.test/funnel"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Hall VBM with an extraneous non-CA row (must be filtered to preserve CA scope!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"county_fips_2022": "06001", "vca_first_year": 2022},
                {"county_fips_2022": "32003", "vca_first_year": 2020},
            ]
        ),
        extra / "hall_ca_vbm_adoption.parquet",
        source_urls=["https://example.test/hall"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    # Non-separable Dominion GA & Clark NV CVR exports (o==0 & u==r & r>0)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "GA",
                    "county_fips_2022": "13121",
                    "ballots_cast": 100_000.0,
                    "undervotes": 2_000.0,
                    "overvotes": 0.0,
                    "residual_votes": 2_000.0,
                }
            ]
        ),
        extra / "cvr" / "ga_cvr_forensics.parquet",
        source_urls=["https://example.test/ga_cvr"],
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
                    "ballots_cast": 80_000.0,
                    "undervotes": 1_500.0,
                    "overvotes": 0.0,
                    "residual_votes": 1_500.0,
                }
            ]
        ),
        extra / "cvr" / "clark_nv_cvr_forensics.parquet",
        source_urls=["https://example.test/clark_cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {"Year": 2024, "county_fips_2022": "13121", "cd_geoid": "1305", "vap_weight": 1.0},
                {"Year": 2024, "county_fips_2022": "32003", "cd_geoid": "3201", "vap_weight": 1.0},
            ]
        ),
        extra / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/cd_w"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(
            data_dir=data_dir,
            out_dir=out_dir,
            extra_roots=(extra,),
            verify_odcs=True,
        )["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert bool(m1.loc[(2006, "MD"), "eavs_turnout_all_zero_flag"]) is True
    assert float(m1.loc[(2006, "MD"), "eavs_turnout_jurisdiction_coverage_share"]) == pytest.approx(
        1.0
    )
    assert bool(m1.loc[(2024, "FL"), "eavs_turnout_all_zero_flag"]) is False

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(
            data_dir=data_dir,
            out_dir=out_dir,
            extra_roots=(extra,),
            verify_odcs=True,
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m2.loc[(2024, "12011"), "mail_funnel_accepted_gt_returned_flag"]) is True
    assert pd.isna(m2.loc[(2024, "06001"), "mail_funnel_accepted_gt_returned_flag"])

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(
            data_dir=data_dir,
            out_dir=out_dir,
            extra_roots=(extra,),
            verify_odcs=True,
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    for swap_fips in ("17163", "17175"):
        row = m3.loc[(2020, swap_fips)]
        assert pd.notna(row["eavs_regist_tot"])  # raw L1 preserved
        assert pd.notna(row["eavs_remov_tot"])  # raw L1 preserved
        for masked_col in (
            "purge_vs_expected_churn_ratio",
            "excess_removals_above_churn",
            "excess_purge_anomaly_flag",
            "eavs_purge_rate_tot",
            "eavs_a12e_nonvoting_removal_rate",
            "eavs_confnotc_rate_of_registered",
            "eavs_active_share_of_registered",
        ):
            assert pd.isna(row[masked_col]), (
                f"{swap_fips} {masked_col} not masked: {row[masked_col]}"
            )
    # Non-swapped sibling Cook County stays intact
    assert pd.notna(m3.loc[(2020, "17031"), "purge_vs_expected_churn_ratio"])
    assert pd.notna(m3.loc[(2020, "17031"), "excess_removals_above_churn"])

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(
            data_dir=data_dir,
            out_dir=out_dir,
            extra_roots=(extra,),
            verify_odcs=True,
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m6.loc[(2024, "06001"), "hall_vbm_adopted_flag"]) is True
    assert pd.isna(m6.loc[(2024, "32003"), "hall_vca_first_year"])
    assert pd.isna(m6.loc[(2024, "32003"), "hall_vbm_adopted_flag"])

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(
            data_dir=data_dir,
            out_dir=out_dir,
            extra_roots=(extra,),
            verify_odcs=True,
        )["parquet_path"]
    )
    cvr = m8.loc[m8["has_cvr_forensics"]].set_index("cvr_sources")
    for src, exp_res in (("ga_cvr", 2_000.0), ("clark_nv_cvr", 1_500.0)):
        assert pd.isna(cvr.loc[src, "cvr_undervotes"]), src
        assert pd.isna(cvr.loc[src, "cvr_overvotes"]), src
        assert float(cvr.loc[src, "cvr_residual_votes"]) == pytest.approx(exp_res)


def test_wave4_structural_mart_integrity_fixes(tmp_path: Path) -> None:
    """Verify Wave 4 structural fixes across mart_1..mart_8 end-to-end on synthetic inputs."""
    import numpy as np

    data_dir = tmp_path / "data"
    extra = tmp_path / "extra"
    out_dir = tmp_path / "marts"
    t_a = extra / "companions"
    t_c = extra / "companions_local"

    ts = pd.DataFrame(
        [
            # 2006 NY all-zero regist_tot/turnout_tot
            {
                "Year": 2006,
                "State_Abbr": "NY",
                "FIPSCode": "3600100000",
                "county_fips": "36001",
                "regist_tot": 0.0,
                "turnout_tot": 0.0,
                "turnout_ed": 0.0,
                "turnout_ev": 0.0,
                "turnout_mail": 0.0,
                "pworker_tot": np.nan,
                "drenovvpat_use": np.nan,
                "epb_use": np.nan,
            },
            # 2008 WI mail swap (rej > ret) + 2008 OH Knox fractional pworker
            {
                "Year": 2008,
                "State_Abbr": "WI",
                "FIPSCode": "5500100000",
                "county_fips": "55001",
                "regist_tot": 10_000.0,
                "turnout_tot": 7_000.0,
                "turnout_ed": 5_000.0,
                "turnout_ev": 0.0,
                "turnout_mail": 1_200.0,
                "mail_trans_tot": 1_300.0,
                "mail_ret": 1.0,
                "mail_count": 1_199.0,
                "mail_rej_tot": 1_218.0,
                "pworker_tot": 50.0,
                "drenovvpat_use": 0.0,
                "epb_use": np.nan,
            },
            {
                "Year": 2008,
                "State_Abbr": "OH",
                "FIPSCode": "3908300000",
                "county_fips": "39083",
                "regist_tot": 30_000.0,
                "turnout_tot": 20_000.0,
                "turnout_ed": 17_000.0,
                "turnout_ev": 0.0,
                "turnout_mail": 3_000.0,
                "mail_trans_tot": 3_500.0,
                "mail_ret": 3_000.0,
                "mail_count": 2_950.0,
                "mail_rej_tot": 50.0,
                "pworker_tot": 0.292,
                "drenovvpat_use": 1.0,
                "epb_use": np.nan,
            },
            # 2010 NJ extreme pollworker outlier (1 worker, 20k in-person voters)
            {
                "Year": 2010,
                "State_Abbr": "NJ",
                "FIPSCode": "3403100000",
                "county_fips": "34031",
                "regist_tot": 50_000.0,
                "turnout_tot": 25_000.0,
                "turnout_ed": 20_000.0,
                "turnout_ev": 0.0,
                "turnout_mail": 5_000.0,
                "pworker_tot": 1.0,
            },
            # 2020 KS Johnson null rej (must NOT coalesce to 0) + IL St. Clair swap
            {
                "Year": 2020,
                "State_Abbr": "KS",
                "FIPSCode": "2009100000",
                "county_fips": "20091",
                "regist_tot": 448_588.0,
                "turnout_tot": 350_750.0,
                "turnout_ed": 100_000.0,
                "turnout_ev": 100_000.0,
                "turnout_mail": 149_244.0,
                "mail_trans_tot": 0.0,
                "mail_ret": 0.0,
                "mail_rej_tot": np.nan,
                "pworker_tot": 1_000.0,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "FIPSCode": "1716300000",
                "county_fips": "17163",
                "regist_tot": 4_030.0,
                "remov_tot": 440.0,
                "turnout_tot": 120_617.0,
                "turnout_ed": 50_000.0,
                "turnout_ev": 30_000.0,
                "turnout_mail": 31_237.0,
                "pworker_tot": 29.0,
            },
            # 2024 AR (<95% CVAP cov), OH (all-NA mail flags), FL (acc > ret), IL Jefferson, NV
            {
                "Year": 2024,
                "State_Abbr": "AR",
                "FIPSCode": "0500100000",
                "county_fips": "05001",
                "regist_tot": 10_000.0,
                "turnout_tot": 6_000.0,
                "turnout_ed": 4_000.0,
                "turnout_ev": 1_000.0,
                "turnout_mail": 1_000.0,
                "mail_trans_tot": 1_000.0,
                "mail_ret": 900.0,
                "mail_count": 880.0,
                "mail_rej_tot": 20.0,
                "pworker_tot": 100.0,
                "epb_use": 1.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "OH",
                "FIPSCode": "3900100000",
                "county_fips": "39001",
                "regist_tot": 20_000.0,
                "turnout_tot": 12_000.0,
                "turnout_ed": 8_000.0,
                "turnout_ev": 2_000.0,
                "turnout_mail": 2_000.0,
                "pworker_tot": 100.0,
                "epb_use": 1.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "FIPSCode": "1201100000",
                "county_fips": "12011",
                "regist_tot": 100_000.0,
                "turnout_tot": 60_000.0,
                "turnout_ed": 20_000.0,
                "turnout_ev": 20_000.0,
                "turnout_mail": 20_000.0,
                "pworker_tot": 500.0,
                "epb_use": 1.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1708100000",
                "county_fips": "17081",
                "regist_tot": 25_340.0,
                "remov_tot": 30_600.0,
                "turnout_tot": 16_798.0,
                "turnout_ed": 10_000.0,
                "turnout_ev": 4_000.0,
                "turnout_mail": 2_798.0,
                "pworker_tot": 200.0,
                "epb_use": 0.0,
            },
            # 2024 TX for BPC + Mohr/headline + Ferrer odd-year test
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "FIPSCode": "4802100000",
                "county_fips": "48021",
                "regist_tot": 40_000.0,
                "turnout_tot": 25_000.0,
                "turnout_ed": 10_000.0,
                "turnout_ev": 14_000.0,
                "turnout_mail": 1_000.0,
                "pworker_tot": 200.0,
                "epb_use": 1.0,
            },
            # 2024 VA small county for low-N SPAE + clean CVR
            {
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5101300000",
                "county_fips": "51013",
                "regist_tot": 100_000.0,
                "turnout_tot": 70_000.0,
                "turnout_ed": 30_000.0,
                "turnout_ev": 25_000.0,
                "turnout_mail": 15_000.0,
                "pworker_tot": 500.0,
                "epb_use": 1.0,
            },
            # 2026 NV mixed Clark (inseparable) + Esmeralda (separable) into CD 3204
            {
                "Year": 2026,
                "State_Abbr": "NV",
                "FIPSCode": "3200300000",
                "county_fips": "32003",
                "regist_tot": 100_000.0,
                "turnout_tot": 70_000.0,
            },
            {
                "Year": 2026,
                "State_Abbr": "NV",
                "FIPSCode": "3200900000",
                "county_fips": "32009",
                "regist_tot": 1_000.0,
                "turnout_tot": 700.0,
            },
        ]
    )
    ts["eavs_row_id"] = [
        f"{int(r.Year)}:{r.State_Abbr}:{r.FIPSCode}" for r in ts.itertuples(index=False)
    ]
    write_parquet_atomic(ts, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AR",
                    "turnout_rate_cvap_coverage_share": 0.9496,
                    "has_cvap": True,
                }
            ]
        ),
        data_dir / "processed" / "state_rates.parquet",
    )

    # Companions
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AR",
                    "fec_house_total_votes": 6_500.0,
                    "fec_highest_office_votes": 6_500.0,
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
                    "State_Abbr": "OH",
                    "county_fips_2022": "39001",
                    "ballot_sent": pd.NA,
                    "ballot_returned": pd.NA,
                    "record_count": 100,
                }
            ]
        ),
        t_c / "state_admin" / "oh" / "oh_absentee_summary.parquet",
        source_urls=["https://example.test/oh"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_id": "2024_general",
                    "county_fips_2022": "12011",
                    "mail_channel": "domestic_mail",
                    "stage_3_mailed": 1_000.0,
                    "stage_4_returned": 800.0,
                    "stage_7_counted": 820.0,
                    "rej_postal_late": 5.0,
                }
            ]
        ),
        t_c / "mail" / "mail_lifecycle_funnel_7state.parquet",
        source_urls=["https://example.test/funnel"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "county_fips_2022": "17163",
                    "voter_churn_rate": 0.21,
                    "expected_churn_rate": 0.08,
                    "churn_anomaly_z": 3.4,
                    "is_churn_anomaly_flag": True,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "51013",
                    "voter_churn_rate": np.nan,
                    "expected_churn_rate": 0.08,
                    "churn_anomaly_z": np.nan,
                    "is_churn_anomaly_flag": False,
                },
            ]
        ),
        t_c / "sentinel" / "sentinel_churn_panel.parquet",
        source_urls=["https://example.test/sentinel"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "county_fips_2022": "17163",
                    "migration_outflow_count": 100.0,
                    "adult_deaths_count": 50.0,
                    "expected_natural_churn_count": 150.0,
                    "expected_natural_churn_rate": 0.04,
                    "churn_components_complete": True,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "17081",
                    "migration_outflow_count": 1_000.0,
                    "adult_deaths_count": 500.0,
                    "expected_natural_churn_count": 1_500.0,
                    "expected_natural_churn_rate": 0.06,
                    "churn_components_complete": True,
                },
            ]
        ),
        t_a / "churn" / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "51013",
                    "unweighted_n": 5,
                    "wait_mean_minutes": 19.0,
                    "wait_over_30m_share": 0.25,
                }
            ]
        ),
        t_a / "surveys" / "spae_2024_county_hud.parquet",
        source_urls=["https://example.test/spae"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "48021",
                    "consolidation_shock_source": "publici_2012_2020",
                    "site_load_spike_pct": 9_400.0,
                    "consolidation_load_spike_gt100pct": True,
                }
            ]
        ),
        t_c / "shocks" / "county_polling_shock_features.parquet",
        source_urls=["https://example.test/shocks"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "salary_mean": 60_000.0,
                    "is_duplicate_job": False,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "salary_mean": 20_819_999.2,
                    "is_duplicate_job": False,
                },
            ]
        ),
        t_a / "governance" / "bpc" / "bpc_job_descriptions.parquet",
        source_urls=["https://example.test/bpc"],
        entity_grain="election_office",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "job_posting_count": 3,
                    "mean_salary_mean": 10_439_999.6,
                }
            ]
        ),
        t_a / "governance" / "bpc" / "bpc_workforce_state_year.parquet",
        source_urls=["https://example.test/bpc_sy"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2023,
                    "policy_year": 2023,
                    "county_fips_2022": "48021",
                    "clerk_turnover": True,
                },
                {
                    "Year": 2024,
                    "policy_year": 2024,
                    "county_fips_2022": "48021",
                    "clerk_turnover": False,
                },
            ]
        ),
        t_a / "governance" / "ferrer" / "ferrer_elec_did.parquet",
        source_urls=["https://example.test/ferrer"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "48021",
                    "total_expenditure": 200.0,
                    "cost_per_registered_voter": 0.005,
                    "cost_per_ballot": 6_099.0,
                }
            ]
        ),
        t_a / "finance" / "mohr_general_finance.parquet",
        source_urls=["https://example.test/mohr"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "48021",
                    "election_spend_total_usd": 200.0,
                    "is_headline_comparable": True,
                    "coa_scope_grade": "election_only",
                }
            ]
        ),
        t_a / "finance" / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    # Crosswalk + mixed NV 2026 CVRs into CD 3204
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "cd_geoid_119": "3204",
                    "county_fips_2022": "32003",
                    "county_land_share_in_cd": 0.25,
                    "arealand_part": 1000.0,
                    "is_split_county": True,
                },
                {
                    "cd_geoid_119": "3204",
                    "county_fips_2022": "32009",
                    "county_land_share_in_cd": 1.0,
                    "arealand_part": 500.0,
                    "is_split_county": False,
                },
            ]
        ),
        t_a / "crosswalks" / "cd_sld_manski" / "rel2020_cd119_county_2022.parquet",
        source_urls=["https://example.test/cd120"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "ballots_cast": 1000,
                    "undervotes": 0,
                    "overvotes": 0,
                    "residual_votes": 200,
                }
            ]
        ),
        t_c / "cvr" / "clark_nv_cvr_forensics.parquet",
        source_urls=["https://example.test/clark"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32009",
                    "ballots_cast": 500,
                    "undervotes": 40,
                    "overvotes": 10,
                    "residual_votes": 50,
                }
            ]
        ),
        t_c / "cvr" / "nv_2026g_cvr_statewide.parquet",
        source_urls=["https://example.test/nv"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert bool(m1.loc[(2006, "NY"), "eavs_regist_all_zero_flag"]) is True
    assert int(m1.loc[(2006, "NY"), "sources_attached_count"]) == 0
    assert str(m1.loc[(2024, "AR"), "fec_highest_office_kind"]) == "house"
    assert pd.isna(m1.loc[(2024, "AR"), "implied_eavs_fec_residual_rate"])
    assert int(m1.loc[(2024, "AR"), "sources_attached_count"]) == 1

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m2.loc[(2008, "55001"), "has_upstream_errata_flag"]) is True
    assert pd.isna(m2.loc[(2008, "55001"), "estimated_unreturned_plus_rejected_mail"])
    assert pd.isna(m2.loc[(2008, "55001"), "lost_votes_understate_caveat_flag"])
    assert pd.isna(m2.loc[(2020, "20091"), "estimated_unreturned_plus_rejected_mail"])
    assert pd.isna(m2.loc[(2024, "39001"), "state_admin_mail_sent"])
    assert bool(m2.loc[(2024, "39001"), "has_state_admin_mail_detail"]) is False
    assert pd.isna(m2.loc[(2024, "12011"), "mail_funnel_unreturned_rate"])
    assert pd.isna(m2.loc[(2024, "12011"), "mail_funnel_late_rejection_rate"])

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    for sc_col in (
        "voter_churn_rate",
        "sentinel_expected_churn_rate",
        "sentinel_churn_anomaly_z",
        "sentinel_churn_anomaly_flag",
    ):
        assert pd.isna(m3.loc[(2020, "17163"), sc_col])
    assert pd.isna(m3.loc[(2024, "17081"), "purge_vs_expected_churn_ratio"])
    assert pd.isna(m3.loc[(2024, "51013"), "sentinel_churn_anomaly_flag"])

    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2008, "39083"), "eavs_voters_per_pollworker"])
    assert pd.isna(m4.loc[(2010, "34031"), "eavs_voters_per_pollworker"])
    assert pd.isna(m4.loc[(2020, "17163"), "eavs_voters_per_pollworker"])
    assert pd.isna(m4.loc[(2024, "48021"), "consolidation_shock_source"])
    assert pd.isna(m4.loc[(2024, "48021"), "site_load_spike_pct"])
    assert int(m4.loc[(2024, "51013"), "spae_county_unweighted_n"]) == 5
    assert pd.isna(m4.loc[(2024, "51013"), "spae_county_wait_mean_minutes"])

    m5 = pd.read_parquet(
        build_mart_5_tech_audits_certification(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert pd.isna(m5.loc[(2006, "NY"), "eavs_paperless_dre_jurisdictions"])
    assert pd.isna(m5.loc[(2006, "NY"), "eavs_epb_jurisdictions"])
    assert int(m5.loc[(2008, "OH"), "eavs_paperless_dre_jurisdictions"]) == 1
    assert pd.isna(m5.loc[(2008, "OH"), "eavs_epb_jurisdictions"])
    assert int(m5.loc[(2024, "TX"), "eavs_epb_jurisdictions"]) == 1

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m6.loc[(2024, "48021"), "bpc_state_mean_salary"]) == pytest.approx(60_000.0)
    assert pd.isna(m6.loc[(2024, "48021"), "ferrer_clerk_turnover"])
    assert pd.isna(m6.loc[(2024, "48021"), "mohr_cost_per_ballot"])
    assert bool(m6.loc[(2024, "48021"), "is_headline_comparable"]) is False

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m7.loc[(2020, "17163"), "has_upstream_errata_flag"]) is True
    assert bool(m7.loc[(2024, "51013"), "has_upstream_errata_flag"]) is False

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    )
    nv3204 = m8.loc[(m8["Year"] == 2026) & (m8["cd_geoid"] == "3204")].iloc[0]
    assert pd.isna(nv3204["cvr_undervotes"])
    assert pd.isna(nv3204["cvr_overvotes"])
    assert float(nv3204["cvr_residual_votes"]) == pytest.approx(100.0)

    assert str(nv3204["cvr_contest_scope"]) == "all_contests"


def test_wave5_errata_mail_svra_polling_finance_and_cvr_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Wave 5 end-to-end synthetic regression checks across errata and marts 2/3/4/6/7/8."""
    import json

    import numpy as np

    from companions import mart
    from companions.finance.budget_harmonizer import harmonize_mohr_mit_opcap

    # 1. Errata index: fail closed on scope=jurisdiction without FIPS10; no multi_juris escalation;
    #    CT town FIPS map onto CT PRs 09110/09120.
    bad_err = pd.DataFrame(
        [
            {
                "erratum_id": "BAD_JURIS",
                "state_abbr": "TX",
                "years": "2024",
                "scope": "jurisdiction",
                "affected_columns": "mail_ret",
                "severity": "high",
                "pipeline_handling": "mask",
                "evidence_summary": "No canonical token here",
                "source_reference": "EAVS",
            }
        ]
    )
    monkeypatch.setattr("eavs.known_errors.load_upstream_errata", lambda: bad_err)
    with pytest.raises(ValueError, match="YYYY\\|ST\\|FIPS10"):
        mart._load_errata_index()
    monkeypatch.undo()

    err_idx = mart._load_errata_index()
    assert (2024, "CT", "09110") not in err_idx.mart3_mask_counties
    assert (2024, "CT", "09120") not in err_idx.mart3_mask_counties
    assert (2024, "CT", "09110") in err_idx.mart3_sentinel_mask_counties
    assert (2024, "CT", "09120") in err_idx.mart3_sentinel_mask_counties
    assert (2024, "CT", "0900387000") in err_idx.mart3_mask_juris_fips10
    assert (2024, "CT", "0900174190") in err_idx.mart3_mask_juris_fips10
    assert (2024, "CT") not in err_idx.all_state_year_keys
    assert (2020, "AL", "01095") in err_idx.mart3_mask_counties
    assert (2020, "IL", "17053") in err_idx.mart3_mask_counties
    assert "WA" not in mart.SELF_REPORTED_RACE_STATES

    # 2. budget_harmonizer CA signed negative capital credit (-3,836) preserved.
    mohr_ca = pd.DataFrame(
        [
            {
                "Year": 2016,
                "State_Abbr": "CA",
                "county_fips_2022": "06081",
                "county_fips_2020": "06081",
                "county": "San Mateo",
                "operating_total": 2_522_907.0,
                "capital_total": -3_836.0,
                "elect_tot_expnd": 2_519_071.0,
            }
        ]
    )
    ca_out = harmonize_mohr_mit_opcap(mohr_ca)
    assert len(ca_out) == 1
    assert str(ca_out["cost_class"].iloc[0]) == "split_op_cap"
    assert float(ca_out["election_spend_capital_usd"].iloc[0]) == pytest.approx(-3_836.0)
    assert float(ca_out["election_spend_operating_usd"].iloc[0]) == pytest.approx(2_522_907.0)

    # 3. Synthetic end-to-end Tier-C build covering Marts 2, 3, 4, 6, 7, 8.
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "marts"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "NC", "county_fips_2022": "37183"},
            {"State_Abbr": "WA", "county_fips_2022": "53033"},
            {"State_Abbr": "VT", "county_fips_2022": "50001"},
            {"State_Abbr": "OR", "county_fips_2022": "41001"},
            {"State_Abbr": "CA", "county_fips_2022": "06063"},
            {"State_Abbr": "CA", "county_fips_2022": "06065"},
            {"State_Abbr": "OH", "county_fips_2022": "39001"},
            {"State_Abbr": "AL", "county_fips_2022": "01095"},
            {"State_Abbr": "TX", "county_fips_2022": "48021"},
            {"State_Abbr": "KS", "county_fips_2022": "20065"},
        ],
    )
    ts_rows = [
        # VT 2024 is quarantined under VT_S_TOWN_FIPS_SHIFT across county marts 2/3/4/6!
        {
            "eavs_row_id": "2024|VT|5000100000",
            "Year": 2024,
            "State_Abbr": "VT",
            "FIPSCode": "5000100000",
            "Jurisdiction_Name": "ADDISON",
            "regist_tot": 1000,
            "regist_actv": 950,
            "turnout_tot": 600,
            "mail_trans_tot": 200,
            "mail_ret": 102,
            "mail_count": 100,
            "mail_rej_tot": 5,
            "mail_cure_count": 6,
            "turnout_mail": 100,
            "turnout_ed": 400,
            "turnout_ev": 100,
            "pworker_tot": 10,
            "pollplace_ed_tot": 5,
            "remov_tot": 50,
            "remov_novote": 10,
        },
        # OR 2024 legitimate cured overlap: count(100) + rej(5) > ret(102) <= ret(102) + cure(6)
        {
            "eavs_row_id": "2024|OR|4100100000",
            "Year": 2024,
            "State_Abbr": "OR",
            "FIPSCode": "4100100000",
            "Jurisdiction_Name": "BAKER",
            "regist_tot": 1000,
            "regist_actv": 950,
            "turnout_tot": 600,
            "mail_trans_tot": 200,
            "mail_ret": 102,
            "mail_count": 100,
            "mail_rej_tot": 5,
            "mail_cure_count": 6,
            "turnout_mail": 100,
            "turnout_ed": 400,
            "turnout_ev": 100,
            "pworker_tot": 10,
            "pollplace_ed_tot": 5,
            "remov_tot": 50,
            "remov_novote": 10,
        },
        # NC 2024 baseline + ret > sent case checked via OH 2024
        {
            "eavs_row_id": "2024|NC|3718300000",
            "Year": 2024,
            "State_Abbr": "NC",
            "FIPSCode": "3718300000",
            "Jurisdiction_Name": "WAKE",
            "regist_tot": 10000,
            "regist_actv": 9000,
            "turnout_tot": 7000,
            "mail_trans_tot": 500,
            "mail_ret": 400,
            "mail_count": 390,
            "mail_rej_tot": 10,
            "turnout_ed": 3000,
            "turnout_ev": 3000,
            "pworker_tot": 50,
            "pollplace_ed_tot": 10,
            "remov_tot": 200,
            "remov_novote": 50,
        },
        # OH 2024 ret > sent AND empty state_admin_mail_source
        {
            "eavs_row_id": "2024|OH|3900100000",
            "Year": 2024,
            "State_Abbr": "OH",
            "FIPSCode": "3900100000",
            "Jurisdiction_Name": "ADAMS",
            "regist_tot": 1000,
            "regist_actv": 900,
            "turnout_tot": 500,
            "mail_trans_tot": 100,
            "mail_ret": 120,
            "mail_count": 110,
            "mail_rej_tot": 10,
            "turnout_ed": 400,
            "turnout_ev": 0,
            "pworker_tot": 4,
            "pollplace_ed_tot": 5,
            "remov_tot": 50,
            "remov_novote": 10,
        },
        # KS 2022 a12e > remov_tot
        {
            "eavs_row_id": "2022|KS|2006500000",
            "Year": 2022,
            "State_Abbr": "KS",
            "FIPSCode": "2006500000",
            "Jurisdiction_Name": "GRAHAM",
            "regist_tot": 1000,
            "regist_actv": 900,
            "turnout_tot": 500,
            "remov_tot": 100,
            "remov_novote": 250,
            "turnout_ed": 400,
            "turnout_ev": 0,
            "pworker_tot": 5,
        },
        # CA 2024 06063: turnout_ed=NULL (no -88 sentinel), turnout_ev=0 -> spurious 0.0 vpp masked
        {
            "eavs_row_id": "2024|CA|0606300000",
            "Year": 2024,
            "State_Abbr": "CA",
            "FIPSCode": "0606300000",
            "Jurisdiction_Name": "PLUMAS",
            "regist_tot": 1000,
            "regist_actv": 900,
            "turnout_tot": 500,
            "turnout_ed": np.nan,
            "turnout_ev": 0,
            "pworker_tot": 6,
        },
        # CA 2024 06065: turnout_ed=NULL WITH -88 sentinel, turnout_ev=0 -> 0.0 vpp preserved
        {
            "eavs_row_id": "2024|CA|0606500000",
            "Year": 2024,
            "State_Abbr": "CA",
            "FIPSCode": "0606500000",
            "Jurisdiction_Name": "RIVERSIDE",
            "regist_tot": 1000,
            "regist_actv": 900,
            "turnout_tot": 500,
            "turnout_ed": np.nan,
            "turnout_ev": 0,
            "pworker_tot": 6,
        },
        # WA 2024 (uwed excluded)
        {
            "eavs_row_id": "2024|WA|5303300000",
            "Year": 2024,
            "State_Abbr": "WA",
            "FIPSCode": "5303300000",
            "Jurisdiction_Name": "KING",
            "regist_tot": 10000,
            "regist_actv": 9000,
            "turnout_tot": 7000,
            "turnout_ed": 2000,
            "turnout_ev": 0,
            "pworker_tot": 50,
        },
        # AL 2020 Marshall (corrupt endpoint) + 2024 (site_load_spike_pct masked)
        {
            "eavs_row_id": "2020|AL|0109500000",
            "Year": 2020,
            "State_Abbr": "AL",
            "FIPSCode": "0109500000",
            "Jurisdiction_Name": "MARSHALL",
            "regist_tot": 64249,
            "regist_actv": 2537,
            "turnout_tot": 39751,
            "pollplace_ed_tot": 28,
            "remov_tot": 2744,
        },
        {
            "eavs_row_id": "2024|AL|0109500000",
            "Year": 2024,
            "State_Abbr": "AL",
            "FIPSCode": "0109500000",
            "Jurisdiction_Name": "MARSHALL",
            "regist_tot": 65000,
            "regist_actv": 62938,
            "turnout_tot": 40499,
            "pollplace_ed_tot": 30,
        },
        # TX 2020/2024 clean endpoints, flat site count -> gt100pct forced False
        {
            "eavs_row_id": "2020|TX|4802100000",
            "Year": 2020,
            "State_Abbr": "TX",
            "FIPSCode": "4802100000",
            "Jurisdiction_Name": "BASTROP",
            "regist_tot": 50000,
            "regist_actv": 45000,
            "turnout_tot": 30000,
            "pollplace_ed_tot": 10,
            "turnout_ed": 20000,
            "turnout_ev": 10000,
            "pworker_tot": 5,
        },
        {
            "eavs_row_id": "2024|TX|4802100000",
            "Year": 2024,
            "State_Abbr": "TX",
            "FIPSCode": "4802100000",
            "Jurisdiction_Name": "BASTROP",
            "regist_tot": 55000,
            "regist_actv": 50000,
            "turnout_tot": 35000,
            "pollplace_ed_tot": 10,
            "turnout_ed": 20000,
            "turnout_ev": 10000,
            "pworker_tot": 5,
        },
    ]
    ts_df = pd.DataFrame(ts_rows)
    ts_df["county_fips"] = ts_df["FIPSCode"].str.slice(0, 5)
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "Jurisdiction_Name": ts_df["Jurisdiction_Name"],
                "canonical_geo_id": ts_df["FIPSCode"],
                "county_fips_2020": ts_df["county_fips"],
                "county_fips_2022": ts_df["county_fips"],
                "geo_resolution": "county",
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024|CA|0606500000",
                    "Year": 2024,
                    "State_Abbr": "CA",
                    "FIPSCode": "0606500000",
                    "turnout_ed": -88,
                    "turnout_ev": 0,
                }
            ]
        ),
        data_dir / "cleaned" / "timeseries_sentinels.parquet",
    )

    extra = tmp_path / "extra"
    # NC absentee B1: MAIL + EARLY VOTING + non-returned + ACCEPTED - CURED + rejected
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "EARLY VOTING",
                    "ballot_rtn_status": "ACCEPTED",
                    "ballot_count": 50_000,
                },
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "MAIL",
                    "ballot_rtn_status": "UNKNOWN",
                    "ballot_count": 200,
                },
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "MAIL",
                    "ballot_rtn_status": "SPOILED-EV",
                    "ballot_count": 100,
                },
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "MAIL",
                    "ballot_rtn_status": "ACCEPTED",
                    "ballot_count": 900,
                },
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "MAIL",
                    "ballot_rtn_status": "ACCEPTED - CURED",
                    "ballot_count": 50,
                },
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "MAIL",
                    "ballot_rtn_status": "WITNESS INFO INCOMPLETE",
                    "ballot_count": 50,
                },
            ]
        ),
        extra / "nc_absentee_agg.parquet",
        source_urls=["https://example.test/nc_abs"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # OH absentee with NULL metrics -> state_admin_mail_source must be masked to NULL
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "39001",
                    "record_count": np.nan,
                    "ballot_sent": None,
                    "ballot_returned": None,
                }
            ]
        ),
        extra / "oh_absentee_summary.parquet",
        source_urls=["https://example.test/oh_abs"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # WA UWED B4 (must NOT attach to svra_* or clear ecological_fallacy_guard_flag)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "election_type": "General",
                    "county_fips_2022": "53033",
                    "total_voters": 1000,
                    "white_voters": 700,
                    "black_voters": 100,
                    "hispanic_voters": 100,
                    "asian_voters": 100,
                }
            ]
        ),
        extra / "wa_uwed_voter_county.parquet",
        source_urls=["https://example.test/wa_uwed"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # NC voter roll B3 with post-2024 sidecar (Dec 2026) -> must NOT leak onto 2024|NC!
    nc_roll_pq = extra / "nc_voter_roll_county_demo_agg.parquet"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "37183",
                    "status_cd": "A",
                    "race_code": "B",
                    "ethnic_code": "NL",
                    "voter_count": 200,
                },
                {
                    "county_fips_2022": "37183",
                    "status_cd": "I",
                    "race_code": "W",
                    "ethnic_code": "HL",
                    "voter_count": 100,
                },
            ]
        ),
        nc_roll_pq,
        source_urls=["https://example.test/nc_roll"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    sc_path = Path(f"{nc_roll_pq}.sha256.json")
    sc_data = json.loads(sc_path.read_text(encoding="utf-8"))
    sc_data["extra_meta"] = {"raw_last_modified": "Mon, 14 Dec 2026 01:14:56 GMT"}
    sc_path.write_text(json.dumps(sc_data), encoding="utf-8")
    # Shocks: AL 01095 corrupt endpoint + TX 48021 flat site count
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "01095",
                    "site_load_spike_pct": 2215.4,
                    "consolidation_load_spike_gt100pct": True,
                    "consolidation_shock_source": "eavs_2020_2024",
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "48021",
                    "site_load_spike_pct": 120.0,
                    "consolidation_load_spike_gt100pct": True,
                    "consolidation_shock_source": "eavs_2020_2024",
                },
            ]
        ),
        extra / "county_polling_shock_features.parquet",
        source_urls=["https://example.test/shocks"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # CES n < 10 suppression
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "48021",
                    "unweighted_n": 5,
                    "vv_turnout_rate": 0.60,
                    "self_turnout_rate": 0.95,
                }
            ]
        ),
        extra / "ces_county_year.parquet",
        source_urls=["https://example.test/ces"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # BPC n=2 suppression + Ferrer all-NaN has_inc
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "job_posting_count": 2,
                    "mean_salary_mean": 13_000.0,
                }
            ]
        ),
        extra / "bpc_workforce_state_year.parquet",
        source_urls=["https://example.test/bpc"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "policy_year": 2024,
                    "county_fips_2022": "48021",
                    "clerk_turnover": np.nan,
                    "has_inc": np.nan,
                }
            ]
        ),
        extra / "ferrer_clerk_turnover.parquet",
        source_urls=["https://example.test/ferrer"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # CVR scope: mixed (kuriwaki_2020 + ga_cvr on 48021 -> 4810)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "cd_geoid_119": "4810",
                    "State_Abbr": "TX",
                    "county_fips_2022": "48021",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
                {
                    "congress": 119,
                    "cd_geoid_119": "3702",
                    "State_Abbr": "NC",
                    "county_fips_2022": "37183",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                },
            ]
        ),
        extra / "rel2020_cd119_county_2022.parquet",
        source_urls=["https://example.test/cd119"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "county_fips_2020": "48021",
                    "ballots_cast": 100.0,
                    "undervotes": 1.0,
                    "overvotes": 0.0,
                    "residual_votes": 1.0,
                }
            ]
        ),
        extra / "kuriwaki_2020_cvr_county.parquet",
        source_urls=["https://example.test/kur"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "TX",
                    "county_fips_2022": "48021",
                    "ballots_cast": 200.0,
                    "residual_votes": 4.0,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "NC",
                    "county_fips_2022": "37183",
                    "ballots_cast": 300.0,
                    "residual_votes": 6.0,
                },
            ]
        ),
        extra / "ga_cvr_forensics.parquet",
        source_urls=["https://example.test/ga"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # B1 NC mail
    assert float(m2.loc[(2024, "37183"), "state_admin_mail_sent"]) == pytest.approx(1_300.0)
    assert float(m2.loc[(2024, "37183"), "state_admin_mail_returned"]) == pytest.approx(1_000.0)
    assert float(m2.loc[(2024, "37183"), "state_admin_mail_accepted"]) == pytest.approx(950.0)
    assert float(m2.loc[(2024, "37183"), "state_admin_mail_cured"]) == pytest.approx(50.0)
    assert float(m2.loc[(2024, "37183"), "state_admin_mail_rejected"]) == pytest.approx(50.0)
    # Sub-1% cure overlap with mcnt < ret keeps mail_return_rate/mail_rejection_rate
    # while masking estimated_unreturned_plus_rejected_mail (tested on clean OR 41001).
    assert float(m2.loc[(2024, "41001"), "eavs_mail_return_rate"]) == pytest.approx(102.0 / 200.0)
    assert float(m2.loc[(2024, "41001"), "eavs_mail_rejection_rate"]) == pytest.approx(5.0 / 102.0)
    assert pd.isna(m2.loc[(2024, "41001"), "estimated_unreturned_plus_rejected_mail"])
    # VT 2024 is quarantined under VT_S_TOWN_FIPS_SHIFT (all EAVS mail counts/rates NULL).
    assert bool(m2.loc[(2024, "50001"), "has_upstream_errata_flag"]) is True
    assert pd.isna(m2.loc[(2024, "50001"), "eavs_mail_ret"])
    assert pd.isna(m2.loc[(2024, "50001"), "eavs_mail_return_rate"])
    assert pd.isna(m2.loc[(2024, "50001"), "eavs_mail_rejection_rate"])
    assert pd.isna(m2.loc[(2024, "50001"), "estimated_unreturned_plus_rejected_mail"])
    # OH 2024 ret > sent masked AND empty state_admin_mail_source masked
    assert pd.isna(m2.loc[(2024, "39001"), "eavs_mail_return_rate"])
    assert pd.isna(m2.loc[(2024, "39001"), "eavs_unreturned_mail_rate"])
    assert pd.isna(m2.loc[(2024, "39001"), "state_admin_mail_source"])

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m3.loc[(2022, "20065"), "eavs_a12e_nonvoting_removal_rate"])
    assert float(m3.loc[(2022, "20065"), "eavs_purge_rate_tot"]) == pytest.approx(0.10)

    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2024, "06063"), "eavs_voters_per_pollworker"])
    assert pd.isna(m4.loc[(2024, "06065"), "eavs_voters_per_pollworker"])  # 0.0 in-person masked
    assert pd.isna(m4.loc[(2024, "48021"), "eavs_voters_per_pollworker"])  # 30000/5=6000 > 5000
    assert pd.isna(m4.loc[(2024, "01095"), "site_load_spike_pct"])
    assert pd.isna(m4.loc[(2024, "01095"), "consolidation_load_spike_gt100pct"])
    assert bool(m4.loc[(2024, "48021"), "consolidation_load_spike_gt100pct"]) is False
    assert int(m4.loc[(2024, "48021"), "ces_county_unweighted_n"]) == 5
    assert pd.isna(m4.loc[(2024, "48021"), "ces_county_vv_turnout_rate"])
    assert pd.isna(m4.loc[(2024, "48021"), "ces_county_self_turnout_rate"])

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert int(m6.loc[(2024, "48021"), "bpc_state_job_posting_count"]) == 2
    assert pd.isna(m6.loc[(2024, "48021"), "bpc_state_mean_salary"])
    assert pd.isna(m6.loc[(2024, "48021"), "ferrer_has_incumbent"])

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m7.loc[(2024, "53033"), "is_self_reported_race_state"]) is False
    assert bool(m7.loc[(2024, "53033"), "ecological_fallacy_guard_flag"]) is True
    assert bool(m7.loc[(2024, "37183"), "is_self_reported_race_state"]) is True
    assert bool(m7.loc[(2024, "37183"), "ecological_fallacy_guard_flag"]) is True
    assert pd.isna(m7.loc[(2024, "37183"), "svra_hispanic_share"])

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(
            data_dir=data_dir, out_dir=out_dir, extra_roots=(extra,), verify_odcs=True
        )["parquet_path"]
    )
    tx_cvr = m8.loc[(m8["cd_geoid"] == "4810") & m8["has_cvr_forensics"]].iloc[0]
    nc_cvr = m8.loc[(m8["cd_geoid"] == "3702") & m8["has_cvr_forensics"]].iloc[0]
    non_cvr = m8.loc[~m8["has_cvr_forensics"]]
    assert str(tx_cvr["cvr_contest_scope"]) == "mixed"
    assert str(nc_cvr["cvr_contest_scope"]) == "all_contests"
    assert non_cvr["cvr_contest_scope"].isna().all()


def test_wave0_c1_suppressed_kill_gate_not_overwritten_by_k11_race(tmp_path: Path) -> None:
    """C1: k11 race gaps must NEVER overwrite suppressed_kill_gate rows in mart_3."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ext = data_dir / "external" / "companions_local" / "state_admin" / "sentinel_churn"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "NV",
                    "county_fips_2022": "32003",
                    "data_source_tier": "sentinel_roll_panel",
                    "voter_churn_rate": 0.08,
                    "expected_churn_rate": 0.06,
                    "eb_posterior_churn_rate": 0.075,
                    "churn_anomaly_z": 1.1,
                    "is_churn_anomaly_flag": False,
                    "black_vs_white_removal_gap_pp": 4.2,
                    "hisp_vs_white_removal_gap_pp": 1.9,
                    "race_disparity_source": "birdie_validated",
                    "data_license": "CC0-1.0",
                }
            ]
        ),
        ext / "sentinel_churn_anomaly_scores.parquet",
        source_urls=["https://example.test/scores"],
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
                    "snapshot_t0_date": "2022-10-01",
                    "snapshot_t1_date": "2024-11-05",
                    "black_vs_white_removal_gap_pp": 4.2,
                    "hisp_vs_white_removal_gap_pp": 1.9,
                    "race_disparity_source": "self_reported",
                    "voter_churn_rate": 0.08,
                    "is_suppressed": False,
                    "data_license": "CC0-1.0",
                }
            ]
        ),
        ext / "sentinel_voter_churn_k11.parquet",
        source_urls=["https://example.test/k11"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    nv = m3.loc[(2024, "32003")]
    assert nv["sentinel_race_disparity_source"] == "suppressed_kill_gate"
    assert pd.isna(nv["sentinel_black_vs_white_removal_gap_pp"])
    assert pd.isna(nv["sentinel_hisp_vs_white_removal_gap_pp"])


def test_wave0_c2_source_tracker_explicit_tier_a_allowlist(tmp_path: Path) -> None:
    """C2: Unknown subdirs under external/ or enriched/ must classify as Tier C, never A."""
    from companions.mart import _SourceTracker

    data_dir = tmp_path / "data"
    dummy = pd.DataFrame([{"x": 1}])
    paths = {
        "top_ext": data_dir / "external" / "county_cvap_5yr.parquet",
        "top_enr": data_dir / "enriched" / "eavs_medsl_presidential.parquet",
        "medsl": data_dir / "external" / "medsl" / "pres.parquet",
        "ers": data_dir / "external" / "usda_ers" / "processed" / "RUCC" / "2023.parquet",
        "vv": data_dir / "external" / "verified_voting" / "eq.parquet",
        "comp_a": data_dir / "external" / "companions" / "foo.parquet",
        "comp_b": data_dir / "external" / "companions_api" / "bar.parquet",
        "comp_c": data_dir / "external" / "companions_local" / "baz.parquet",
        "unlisted_ext": data_dir / "external" / "unlisted_vendor" / "secret.parquet",
        "unlisted_enr": data_dir / "enriched" / "scratch_exports" / "leak.parquet",
    }
    for p in paths.values():
        p.parent.mkdir(parents=True, exist_ok=True)
        dummy.to_parquet(p, index=False)

    tr_a = _SourceTracker.discover(data_dir, allowed_tiers={"A"})
    found_a = set(tr_a.files)
    for k in ("top_ext", "top_enr", "medsl", "ers", "vv", "comp_a"):
        assert paths[k].resolve() in found_a
    for k in ("comp_b", "comp_c", "unlisted_ext", "unlisted_enr"):
        assert paths[k].resolve() not in found_a

    tr_all = _SourceTracker.discover(data_dir)
    assert tr_all._classify_path(paths["comp_b"].resolve()) == ("B", False)
    assert tr_all._classify_path(paths["unlisted_ext"].resolve()) == ("C", False)
    assert tr_all._classify_path(paths["unlisted_enr"].resolve()) == ("C", False)
    assert tr_all._classify_path(paths["medsl"].resolve()) == ("A", False)


def test_wave0_m1_mart8_fails_closed_on_duplicate_primary_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M1: mart_8 must raise ValueError instead of silently dropping duplicate PK rows."""
    import companions.mart as mart_mod

    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    t_a = data_dir / "external" / "companions" / "crosswalks" / "cd_sld_manski"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "cd_geoid_119": "5108",
                    "county_fips_2022": "51059",
                    "county_land_share_in_cd": 1.0,
                    "is_split_county": False,
                }
            ]
        ),
        t_a / "rel2020_cd119_county_2022.parquet",
        source_urls=["https://example.test/cd119"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    orig = mart_mod.aggregate_county_to_cd_manski

    def _dup_manski(*args: Any, **kwargs: Any) -> pd.DataFrame:
        out = orig(*args, **kwargs)
        return pd.concat([out, out.iloc[[0]]], ignore_index=True) if not out.empty else out

    monkeypatch.setattr(mart_mod, "aggregate_county_to_cd_manski", _dup_manski)
    with pytest.raises(ValueError, match="duplicate primary keys"):
        build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)


def test_wave0_m2_safe_county_col_rejects_overlong_fips() -> None:
    """M2: _safe_county_col must return NA for >5-digit FIPS instead of slicing [:5]."""
    from companions.mart import _safe_county_col

    df = pd.DataFrame({"county_fips": ["51059", "6037", "5105900000", "123456", "abc", None]})
    got = _safe_county_col(df)
    assert got.iloc[0] == "51059"
    assert got.iloc[1] == "06037"
    assert pd.isna(got.iloc[2])
    assert pd.isna(got.iloc[3])
    assert pd.isna(got.iloc[4])
    assert pd.isna(got.iloc[5])


def test_wave0_m8_mart6_budget_share_fails_closed_on_null_authority_tier(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M8: NULL or non-county coa_authority_tier must suppress election_share_of_county_budget."""
    import companions.mart as mart_mod

    monkeypatch.setattr(mart_mod, "_default_authority_coverage_tier", lambda *a, **kw: None)
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    fin = data_dir / "external" / "companions_local" / "finance"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2022": "51059",
                    "source_system": "unknown_custom_source",
                    "coa_scope_grade": "unknown_scope",
                    "authority_coverage_tier": None,
                    "election_spend_total_usd": 1_000_000.0,
                    "alfin_code89_general_gov_usd": 20_000_000.0,
                    "alfin_total_direct_exp_usd": 100_000_000.0,
                    "election_share_of_county_budget": 0.01,
                    "is_preferred_source": True,
                }
            ]
        ),
        fin / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m6.loc[(2024, "51059"), "election_share_of_county_budget"])


def test_round6_mart2_f1_strict_mail_conservation_no_cure_bypass(tmp_path: Path) -> None:
    """F1: eavs_mail_cure_count must NEVER bypass (mcnt + rej) <= ret conservation."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    # 2024|AL|0100100000 mimics 2022|KS|20143 (mail_count == mail_ret, rej > 0, cure_count == ret)
    mask = (ts_df["Year"] == 2024) & (ts_df["county_fips"] == "01001")
    ts_df.loc[mask, "mail_trans_tot"] = 177.0
    ts_df.loc[mask, "mail_ret"] = 159.0
    ts_df.loc[mask, "mail_count"] = 159.0
    ts_df.loc[mask, "mail_rej_tot"] = 2
    ts_df.loc[mask, "mail_cure_count"] = 159.0
    ts_df.to_parquet(ts_p, index=False)

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    row = m2.loc[(2024, "01001")]
    assert pd.isna(row["eavs_mail_return_rate"])
    assert pd.isna(row["eavs_mail_rejection_rate"])
    assert pd.isna(row["eavs_unreturned_mail_count"])
    assert pd.isna(row["estimated_unreturned_plus_rejected_mail"])


def test_round6_mart2_f6_usps_zcta3_tot_ratio_fallback_and_drop_zero_weights(
    tmp_path: Path,
) -> None:
    """F6: USPS ZCTA3 bridge falls back to tot_ratio when res_ratio sums to 0, drops NA/<=0."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ext = data_dir / "external" / "companions_local" / "usps"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "zcta3": "220",
                    "mail_class": "election_mail",
                    "on_time_pct": 0.90,
                    "on_time_plus1_pct": 0.95,
                    "avg_days_to_deliver": 2.0,
                },
                {
                    "Year": 2024,
                    "zcta3": "221",
                    "mail_class": "election_mail",
                    "on_time_pct": 0.70,
                    "on_time_plus1_pct": 0.80,
                    "avg_days_to_deliver": 4.0,
                },
            ]
        ),
        ext / "usps_spm_election_mail_2024.parquet",
        source_urls=["https://example.test/spm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # 51059: res_ratio sums to 0 -> must use tot_ratio (0.75 vs 0.25 -> 0.85 on-time!)
                {"zcta3": "220", "county_fips_2022": "51059", "res_ratio": 0.0, "tot_ratio": 0.75},
                {"zcta3": "221", "county_fips_2022": "51059", "res_ratio": 0.0, "tot_ratio": 0.25},
                # 01001: both res_ratio & tot_ratio NA/0 -> must be dropped, never filled with 1.0!
                {"zcta3": "220", "county_fips_2022": "01001", "res_ratio": None, "tot_ratio": 0.0},
            ]
        ),
        ext / "zcta3_to_county.parquet",
        source_urls=["https://example.test/zcta3"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m2.loc[(2024, "51059"), "usps_spm_on_time_pct"]) == pytest.approx(0.85)
    assert bool(m2.loc[(2024, "01001"), "usps_spm_bridged_flag"]) is False
    assert pd.isna(m2.loc[(2024, "01001"), "usps_spm_on_time_pct"])


def test_round6_mart2_m6_state_admin_mail_channel_and_cure_masked_on_bad_cons(
    tmp_path: Path,
) -> None:
    """M6: state_admin_mail_channel populated and cure success masked when acc + rej > ret."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ext = data_dir / "external" / "companions_local" / "state_admin"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "election_type": "General",
                    "county_fips_2022": "32003",
                    "sent_total": 1000.0,
                    "received_total": 800.0,
                    "accepted_total": 750.0,
                    "rejected_total": 100.0,  # 750 + 100 > 800 -> bad conservation!
                    "successfully_cured_total": 50.0,
                }
            ]
        ),
        ext / "nv_vivid_mail_cure.parquet",
        source_urls=["https://example.test/nv"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    nv = m2.loc[(2024, "32003")]
    assert nv["state_admin_mail_channel"] == "nv_vivid_mail_cure"
    assert bool(nv["state_admin_mail_conservation_bad_flag"]) is True
    assert pd.isna(nv["state_admin_mail_rejection_rate"])
    assert pd.isna(nv["state_admin_mail_cure_success_rate"])
    assert pd.isna(m2.loc[(2024, "01001"), "state_admin_mail_conservation_bad_flag"])


def test_round6_mart3_m3_biennial_churn_horizon_alignment(tmp_path: Path) -> None:
    """M3: purge_vs_expected_churn_ratio compares 2-yr removals against c*(2-r) compounded churn."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ext = data_dir / "external" / "companions_local" / "equity_public" / "expected_churn"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "migration_outflow_count": 700.0,
                    "adult_deaths_count": 300.0,
                    "expected_natural_churn_count": 1_000.0,
                    "expected_natural_churn_rate": 0.03,  # 2yr factor = 1.97 -> r2 = 0.0591
                    "churn_components_complete": True,
                },
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2022": "51059",
                    "migration_outflow_count": 6_000.0,
                    "adult_deaths_count": 2_000.0,
                    "expected_natural_churn_count": 8_000.0,
                    "expected_natural_churn_rate": float("nan"),  # missing rate -> fail closed!
                    "churn_components_complete": True,
                },
            ]
        ),
        ext / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    al = m3.loc[(2024, "01001")]
    # Registered-voter base: purge_rate = 0.075 vs 2yr compounded churn 0.03 * 1.97 = 0.0591
    # (1.269x <= 2.0, avoiding >2.0x 1yr false positive) and positive excess +636.0.
    r2_al = 0.03 * (2.0 - 0.03)
    assert float(al["purge_vs_expected_churn_ratio"]) == pytest.approx((3_000.0 / 40_000.0) / r2_al)
    assert float(al["excess_removals_above_churn"]) == pytest.approx(3_000.0 - 40_000.0 * r2_al)
    assert bool(al["excess_purge_anomaly_flag"]) is False
    assert pd.isna(m3.loc[(2024, "51059"), "purge_vs_expected_churn_ratio"])


def test_round6_mart3_m8_top_confnotc_reason_suppressed_below_50pct(tmp_path: Path) -> None:
    """M8: suppress state_confnotc_top_reason_* when accounted reason share < 0.50."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    rsn_cols = [
        "confrsn_undeliv",
        "confrsn_moved",
        "confrsn_novote",
        "confrsn_convic",
        "confrsn_voterreq",
        "confrsn_incomp",
        "confrsn_death",
        "confrsn_license",
        "confrsn_nocontct",
        "confrsn_routine",
        "confrsn_duplicate",
        "confrsn_oth1",
        "confrsn_oth2",
        "confrsn_oth3",
    ]
    for rc in rsn_cols:
        ts_df[rc] = 0.0
    # AL 2024 mimics 0.67% accounted share (must suppress top reason!)
    al_m = (ts_df["Year"] == 2024) & (ts_df["State_Abbr"] == "AL")
    ts_df.loc[al_m, "confnotc_tot"] = 10_000.0
    ts_df.loc[al_m, "confrsn_duplicate"] = 67.0
    # VA 2024 has 80% accounted share (must keep top reason!)
    va_m = (ts_df["Year"] == 2024) & (ts_df["State_Abbr"] == "VA")
    ts_df.loc[va_m, "confnotc_tot"] = 10_000.0
    ts_df.loc[va_m, "confrsn_moved"] = 5_500.0
    ts_df.loc[va_m, "confrsn_novote"] = 2_500.0
    ts_df.to_parquet(ts_p, index=False)

    sent_p = data_dir / "cleaned" / "timeseries_sentinels.parquet"
    if sent_p.is_file():
        s_df = pd.read_parquet(sent_p)
        for rc in rsn_cols:
            s_df[rc] = 0.0
        s_df.to_parquet(sent_p, index=False)

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(
        m3.loc[(2024, "01001"), "state_confnotc_reasons_accounted_share"]
    ) == pytest.approx(0.0067)
    assert pd.isna(m3.loc[(2024, "01001"), "state_confnotc_top_reason_key"])
    assert pd.isna(m3.loc[(2024, "01001"), "state_confnotc_top_reason_share"])
    assert float(
        m3.loc[(2024, "51059"), "state_confnotc_reasons_accounted_share"]
    ) == pytest.approx(0.80)
    assert m3.loc[(2024, "51059"), "state_confnotc_top_reason_key"] == "confrsn_moved"


def test_round6_mart3_f5_errata_va_ne_ct_and_multi_juris_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F5: verify CT/VA/NE errata registry & fail-closed multi_jurisdiction without FIPS10."""
    import companions.mart as mart_mod

    idx = mart_mod._load_errata_index()
    assert (2024, "CT", "09110") not in idx.mart3_mask_counties
    assert (2024, "CT", "09120") not in idx.mart3_mask_counties
    assert (2024, "CT", "09110") in idx.mart3_sentinel_mask_counties
    assert (2024, "CT", "09120") in idx.mart3_sentinel_mask_counties
    assert (2024, "CT", "0900387000") in idx.mart3_mask_juris_fips10
    assert (2024, "CT", "0900174190") in idx.mart3_mask_juris_fips10
    assert (2006, "VA", "51001") in idx.mart3_mask_counties
    assert (2008, "NE", "31119") in idx.mart3_mask_counties
    assert (2006, "SC") in idx.all_state_year_keys
    assert (2020, "WI") in idx.all_state_year_keys

    bad_errata = pd.DataFrame(
        [
            {
                "erratum_id": "FAKE_MULTI_JURIS_NO_FIPS10",
                "state_abbr": "TX",
                "years": "2024",
                "scope": "multi_jurisdiction",
                "affected_columns": "regist_tot;remov_tot",
                "severity": "high",
                "pipeline_handling": "test",
                "evidence_summary": "No canonical token here!",
                "source_reference": "test",
            }
        ]
    )
    monkeypatch.setattr("eavs.known_errors.load_upstream_errata", lambda: bad_errata)
    with pytest.raises(ValueError, match="no canonical"):
        mart_mod._load_errata_index()


def test_round6_mart3_m1_statewide_literal_zero_detector_masks_rates(tmp_path: Path) -> None:
    """M1: statewide >=95% literal-zero numerators mask county rates without clobbering 1-unit."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    extra_va = ts_df.loc[(ts_df["Year"] == 2024) & (ts_df["State_Abbr"] == "VA")].iloc[[0]].copy()
    extra_va["eavs_row_id"] = "2024:VA:5101300000"
    extra_va["FIPSCode"] = "5101300000"
    extra_va["county_fips"] = "51013"
    extra_va["Jurisdiction_Name"] = "ARLINGTON"
    ts_df = pd.concat([ts_df, extra_va], ignore_index=True)
    # VA now has 2 units with regist_tot > 0 and both literal 0 remov_tot & confnotc_tot!
    va_m = (ts_df["Year"] == 2024) & (ts_df["State_Abbr"] == "VA")
    ts_df.loc[va_m, "remov_tot"] = 0.0
    ts_df.loc[va_m, "confnotc_tot"] = 0.0
    # AL has 1 unit with literal 0 remov_tot -> must NOT be clobbered by >=2-unit detector!
    al_m = (ts_df["Year"] == 2024) & (ts_df["State_Abbr"] == "AL")
    ts_df.loc[al_m, "remov_tot"] = 0.0
    ts_df.to_parquet(ts_p, index=False)
    br_p = data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    br_df = pd.read_parquet(br_p)
    extra_br = br_df.loc[(br_df["Year"] == 2024) & (br_df["State_Abbr"] == "VA")].iloc[[0]].copy()
    extra_br["eavs_row_id"] = "2024:VA:5101300000"
    extra_br["FIPSCode"] = "5101300000"
    extra_br["county_fips_2022"] = "51013"
    extra_br["county_fips_2020"] = "51013"
    extra_br["canonical_geo_id"] = "51013"
    pd.concat([br_df, extra_br], ignore_index=True).to_parquet(br_p, index=False)

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m3.loc[(2024, "51059"), "eavs_purge_rate_tot"])
    assert pd.isna(m3.loc[(2024, "51059"), "eavs_confnotc_rate_of_registered"])
    assert float(m3.loc[(2024, "01001"), "eavs_purge_rate_tot"]) == pytest.approx(0.0)


def test_round6_mart4_m7_m8_load_spike_ed_gate_and_ces_caveat(tmp_path: Path) -> None:
    """M7/m8: mask EAVS load spike when turnout_ed < 100 or missing; drop stale CES medians."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    # Set AL 01001 turnout_ed = 22 (like all-mail UT 49055); keep VA 51059 turnout_ed high
    ts_df.loc[(ts_df["Year"] == 2024) & (ts_df["county_fips"] == "01001"), "turnout_ed"] = 22.0
    ts_df.to_parquet(ts_p, index=False)
    ext = data_dir / "external" / "companions_local" / "shocks"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "01001",
                    "site_load_spike_pct": 1165.0,
                    "consolidation_load_spike_gt100pct": True,
                    "consolidation_shock_source": "eavs_2020_2024",
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "51059",
                    "site_load_spike_pct": 150.0,
                    "consolidation_load_spike_gt100pct": True,
                    "consolidation_shock_source": "eavs_2020_2024",
                },
            ]
        ),
        ext / "county_polling_shock_features.parquet",
        source_urls=["https://example.test/shocks"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2024, "01001"), "site_load_spike_pct"])
    assert pd.isna(m4.loc[(2024, "01001"), "consolidation_load_spike_gt100pct"])
    assert bool(m4.loc[(2024, "51059"), "consolidation_load_spike_gt100pct"]) is True
    caveat_txt = " ".join(DATASET_SPECS["mart_4_polling_access_voter_exp"].caveats)
    assert "99.7%" not in caveat_txt
    assert "55.4%" not in caveat_txt


def test_round6_mart6_b1_b2_b3_m4_ferrer_mohr_and_debt(tmp_path: Path) -> None:
    """B1/B2/B3/M4: mask post-2020 Ferrer, Mohr ratio-of-sums + >=0.80 gate, op+cap, debt."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    # Add 2020 rows for AL 01001 so we verify 2019+2020 Ferrer rolls up while 2021-2024 stay NULL
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    al20 = ts_df.loc[(ts_df["Year"] == 2024) & (ts_df["county_fips"] == "01001")].iloc[[0]].copy()
    al20["eavs_row_id"] = "2020:AL:0100100000"
    al20["Year"] = 2020
    pd.concat([ts_df, al20], ignore_index=True).to_parquet(ts_p, index=False)
    br_p = data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    br_df = pd.read_parquet(br_p)
    br20 = (
        br_df.loc[(br_df["Year"] == 2024) & (br_df["county_fips_2022"] == "01001")].iloc[[0]].copy()
    )
    br20["eavs_row_id"] = "2020:AL:0100100000"
    br20["Year"] = 2020
    pd.concat([br_df, br20], ignore_index=True).to_parquet(br_p, index=False)

    ext = data_dir / "external" / "companions_local"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2019,
                    "policy_year": 2019,
                    "county_fips_2022": "01001",
                    "clerk_turnover": 1,
                    "party": "D",
                    "has_inc": 1,
                },
                {
                    "Year": 2022,
                    "policy_year": 2022,
                    "county_fips_2022": "01001",
                    "clerk_turnover": 0,
                    "party": "R",
                    "has_inc": 1,
                },
                {
                    "Year": 2024,
                    "policy_year": 2024,
                    "county_fips_2022": "01001",
                    "clerk_turnover": 0,
                    "party": "R",
                    "has_inc": 1,
                },
            ]
        ),
        ext / "governance" / "ferrer_elec_did.parquet",
        source_urls=["https://example.test/ferrer"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # AL 01001 (turnout=28000): 2 sub-units, matched ballots = 27000 (96% >= 80%)
                # ratio-of-sums = (100+400)/(10000+17000) = 500/27000 (NOT mean(0.01, 0.0235)!)
                {
                    "Year": 2024,
                    "county_fips_2022": "01001",
                    "total_expenditure": 100_000.0,
                    "ballots_cast": 10_000.0,
                    "registered_voters": 20_000.0,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "01001",
                    "total_expenditure": 400_000.0,
                    "ballots_cast": 17_000.0,
                    "registered_voters": 18_000.0,
                },
                # VA 51059 (turnout=500000): partial county (100000/500000 = 20% < 80%)!
                {
                    "Year": 2024,
                    "county_fips_2022": "51059",
                    "total_expenditure": 900_000.0,
                    "ballots_cast": 100_000.0,
                    "registered_voters": 150_000.0,
                },
            ]
        ),
        ext / "finance" / "mohr_general_finance.parquet",
        source_urls=["https://example.test/mohr"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # AL 01001: op + cap matches tot (500k)
                {
                    "Year": 2024,
                    "county_fips_2022": "01001",
                    "operating_total": 450_000.0,
                    "capital_total": 50_000.0,
                },
                # VA 51059: shifted subcolumns (op+cap = 400k != 900k tot) -> must mask!
                {
                    "Year": 2024,
                    "county_fips_2022": "51059",
                    "operating_total": 300_000.0,
                    "capital_total": 100_000.0,
                },
            ]
        ),
        ext / "finance" / "mohr_mit_opcap_finance.parquet",
        source_urls=["https://example.test/opcap"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "source_system": "mohr_mit_opcap",
                    "authority_coverage_tier": "county_gov_full_authority",
                    "election_spend_total_usd": 525_000.0,
                    "election_spend_operating_usd": 450_000.0,
                    "election_spend_capital_usd": 50_000.0,
                    "election_spend_debt_usd": 25_000.0,
                    "is_preferred_source": True,
                }
            ]
        ),
        ext / "finance" / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # B1: 2020 kept, 2024 strictly masked NULL
    assert float(m6.loc[(2020, "01001"), "ferrer_clerk_turnover"]) == pytest.approx(1.0)
    assert str(m6.loc[(2020, "01001"), "ferrer_clerk_party"]) == "D"
    assert bool(m6.loc[(2020, "01001"), "ferrer_has_incumbent"]) is True
    assert pd.isna(m6.loc[(2024, "01001"), "ferrer_clerk_turnover"])
    assert pd.isna(m6.loc[(2024, "01001"), "ferrer_clerk_party"])
    assert pd.isna(m6.loc[(2024, "01001"), "ferrer_has_incumbent"])
    # B2: ratio-of-sums on complete AL; partial VA masked NULL + flagged
    al24 = m6.loc[(2024, "01001")]
    assert int(al24["mohr_reporting_jurisdiction_count"]) == 2
    assert bool(al24["mohr_is_partial_county"]) is False
    assert float(al24["mohr_cost_per_ballot"]) == pytest.approx(500_000.0 / 27_000.0)
    assert float(al24["mohr_cost_per_registered_voter"]) == pytest.approx(500_000.0 / 38_000.0)
    va24 = m6.loc[(2024, "51059")]
    assert bool(va24["mohr_is_partial_county"]) is True
    assert pd.isna(va24["mohr_cost_per_ballot"])
    assert pd.isna(va24["mohr_cost_per_registered_voter"])
    # B3: reconciled AL kept, shifted VA op/cap masked NULL
    assert float(al24["mohr_operating_total"]) == pytest.approx(450_000.0)
    assert pd.isna(va24["mohr_operating_total"])
    assert pd.isna(va24["mohr_capital_total"])
    # M4: debt USD propagated from harmonized budgets
    assert float(al24["election_spend_debt_usd"]) == pytest.approx(25_000.0)


def test_round6_mart7_vintage_columns_and_svra_caveat(tmp_path: Path) -> None:
    """mart_7 attaches svi_vintage_year (gated >=2020) and county_cvap_5yr_vintage + caveats."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    # Add 2018 AL row to confirm svi_vintage_year stays NULL before 2020
    ts_p = data_dir / "cleaned" / "timeseries.parquet"
    ts_df = pd.read_parquet(ts_p)
    al18 = ts_df.loc[(ts_df["Year"] == 2024) & (ts_df["county_fips"] == "01001")].iloc[[0]].copy()
    al18["eavs_row_id"] = "2018:AL:0100100000"
    al18["Year"] = 2018
    pd.concat([ts_df, al18], ignore_index=True).to_parquet(ts_p, index=False)
    br_p = data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    br_df = pd.read_parquet(br_p)
    br18 = (
        br_df.loc[(br_df["Year"] == 2024) & (br_df["county_fips_2022"] == "01001")].iloc[[0]].copy()
    )
    br18["eavs_row_id"] = "2018:AL:0100100000"
    br18["Year"] = 2018
    pd.concat([br_df, br18], ignore_index=True).to_parquet(br_p, index=False)

    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "01001",
                    "svi_year": 2022,
                    "rpl_themes": 0.45,
                    "rpl_theme1": 0.40,
                    "rpl_theme3": 0.50,
                    "ep_disabl": 14.0,
                    "ep_limeng": 1.2,
                    "ep_noint": 8.0,
                }
            ]
        ),
        data_dir / "external" / "companions_local" / "equity" / "cdc_svi_2022_county.parquet",
        source_urls=["https://example.test/svi"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "01001",
                    "state_fips": "01",
                    "cvap_5yr_est": 45_000.0,
                    "cvap_5yr_moe": 500.0,
                    "cvap_5yr_vintage": "2020-2024",
                    "race_schema_vintage": "spd15_1997",
                    "cvap_rounding_grid": 5,
                }
            ]
        ),
        data_dir / "external" / "county_cvap_5yr.parquet",
        source_urls=["https://example.test/cvap"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m7.loc[(2018, "01001"), "svi_vintage_year"])
    assert int(m7.loc[(2024, "01001"), "svi_vintage_year"]) == 2022
    assert str(m7.loc[(2024, "01001"), "county_cvap_5yr_vintage"]) == "2020-2024"
    caveat_txt = " ".join(DATASET_SPECS["mart_7_equity_disability_tribal_litigation"].caveats)
    assert "WA UWED" not in caveat_txt
    assert "AL 2020/2024" in caveat_txt
    assert "county_cvap_5yr_vintage" in caveat_txt


def test_round6_mart8_kuriwaki_2020_never_spills_onto_cd120(tmp_path: Path) -> None:
    """mart_8: Year=2020 kuriwaki_2020 CVRs must NEVER route onto redrawn congress=120."""
    data_dir = tmp_path / "data"
    _stage_core_eavs(data_dir)
    ext = data_dir / "external" / "companions_local"
    # CA has CD118/CD119 (0607 -> 06067 only) AND redrawn CD120 (0606 -> 06113, which has CVR!).
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 118,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06067",
                    "cd_geoid": "0607",
                    "afact_county_to_cd": 1.0,
                },
                {
                    "congress": 119,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06067",
                    "cd_geoid": "0607",
                    "afact_county_to_cd": 1.0,
                },
                {
                    "congress": 120,
                    "State_Abbr": "CA",
                    "county_fips_2022": "06113",
                    "cd_geoid": "0606",
                    "afact_county_to_cd": 1.0,
                },
            ]
        ),
        ext / "crosswalks" / "mcdc_geocorr2022_county_to_cd.parquet",
        source_urls=["https://example.test/gc"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "CA",
                    "county_fips_2020": "06113",
                    "county_name": "YOLO",
                    "ballots_cast": 100_000.0,
                    "undervotes": 1_000.0,
                    "overvotes": 100.0,
                    "residual_votes": 1_100.0,
                }
            ]
        ),
        ext / "cvr" / "kuriwaki_2020_cvr_county.parquet",
        source_urls=["https://example.test/kur"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)["parquet_path"]
    )
    bad = m8.loc[(m8["Year"] <= 2020) & (m8["congress"] == 120) & m8["has_cvr_forensics"]]
    assert bad.empty


def test_wave7_round7_integrity_convergence_fixes(tmp_path: Path) -> None:
    """Verify Wave 7 integrity fixes across errata, mail, mart_4, mart_6, mart_7, and mart_8."""
    from companions.finance.budget_harmonizer import prepare_alfin_county_denominator
    from companions.mart import _canonical_cvr_congress, _load_errata_index
    from eavs.provenance import ECOLOGICAL_FALLACY_KURIWAKI_MCCARTAN_NOTE

    assert "WA" not in ECOLOGICAL_FALLACY_KURIWAKI_MCCARTAN_NOTE
    assert _canonical_cvr_congress(2020, [120]) is None
    assert _canonical_cvr_congress(2026, [120]) == 120

    err_idx = _load_errata_index()
    assert (2018, "IL", "17083") in err_idx.mart3_mask_counties
    assert (2006, "NJ", "34025") in err_idx.turnout_errata_counties
    assert (2014, "AL") in err_idx.turnout_errata_state_years

    # prepare_alfin_county_denominator drops survey_kind on $0/NULL dollar rows
    alfin_prep = prepare_alfin_county_denominator(
        pd.DataFrame(
            [
                {
                    "Year": 2014,
                    "county_fips_2022": "01001",
                    "has_county_gov": False,
                    "alfin_survey_kind": "annual_sample",
                    "code_89_total_usd": 0.0,
                    "total_general_expenditure_usd": 0.0,
                }
            ]
        )
    )
    assert pd.isna(alfin_prep["alfin_survey_kind"].iloc[0])

    data_dir = tmp_path / "data"
    t_a = data_dir / "external" / "companions"
    t_c = data_dir / "external" / "companions_local"

    ts = pd.DataFrame(
        [
            # 2024 VA missing turnout_ed WITHOUT -88 sentinel -> voters/pollworker masked NULL
            {
                "eavs_row_id": "2024|VA|5101300000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5101300000",
                "Jurisdiction_Name": "ARLINGTON",
                "county_fips": "51013",
                "regist_tot": 100_000,
                "turnout_tot": 60_000,
                "turnout_ed": float("nan"),
                "turnout_ev": 20_000,
                "pworker_tot": 100,
            },
            # 2024 WA missing turnout_ed WITH -88 sentinel & positive turnout_ev -> preserved
            {
                "eavs_row_id": "2024|WA|5303300000",
                "Year": 2024,
                "State_Abbr": "WA",
                "FIPSCode": "5303300000",
                "Jurisdiction_Name": "KING",
                "county_fips": "53033",
                "regist_tot": 200_000,
                "turnout_tot": 120_000,
                "turnout_ed": float("nan"),
                "turnout_ev": 30_000,
                "pworker_tot": 100,
            },
            # 2024 NC mail statuses & CVR
            {
                "eavs_row_id": "2024|NC|3718300000",
                "Year": 2024,
                "State_Abbr": "NC",
                "FIPSCode": "3718300000",
                "Jurisdiction_Name": "WAKE",
                "county_fips": "37183",
                "regist_tot": 100_000,
                "turnout_tot": 70_000,
                "turnout_ed": 40_000,
                "turnout_ev": 20_000,
                "pworker_tot": 200,
            },
            # 2014 AL turnout duplication errata + 2006 NJ missing turnout_ed errata
            {
                "eavs_row_id": "2014|AL|0100100000",
                "Year": 2014,
                "State_Abbr": "AL",
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "county_fips": "01001",
                "regist_tot": 33_806,
                "turnout_tot": 33_806,
            },
            {
                "eavs_row_id": "2006|NJ|3402500000",
                "Year": 2006,
                "State_Abbr": "NJ",
                "FIPSCode": "3402500000",
                "Jurisdiction_Name": "MONMOUTH",
                "county_fips": "34025",
                "regist_tot": 403_276,
                "turnout_tot": 9_877,
            },
            # 2018 IL Jersey anomaly
            {
                "eavs_row_id": "2018|IL|1708300000",
                "Year": 2018,
                "State_Abbr": "IL",
                "FIPSCode": "1708300000",
                "Jurisdiction_Name": "JERSEY",
                "county_fips": "17083",
                "regist_tot": 16_341,
                "remov_tot": 14_179,
                "turnout_tot": 8_955,
            },
            # 2020 AK for tribal CVAP Year>=2022 look-ahead gate & Year=2020 CD120-only CVR test
            {
                "eavs_row_id": "2020|AK|0202000000",
                "Year": 2020,
                "State_Abbr": "AK",
                "FIPSCode": "0202000000",
                "Jurisdiction_Name": "ANCHORAGE",
                "county_fips": "02020",
                "regist_tot": 100_000,
                "turnout_tot": 70_000,
            },
        ]
    )
    write_parquet_atomic(ts, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts["eavs_row_id"],
                "Year": ts["Year"],
                "State_Abbr": ts["State_Abbr"],
                "FIPSCode": ts["FIPSCode"],
                "Jurisdiction_Name": ts["Jurisdiction_Name"],
                "canonical_geo_id": ts["FIPSCode"],
                "county_fips_2020": ts["county_fips"],
                "county_fips_2022": ts["county_fips"],
                "geo_resolution": "county",
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "eavs_row_id": "2024|WA|5303300000",
                    "Year": 2024,
                    "State_Abbr": "WA",
                    "FIPSCode": "5303300000",
                    "turnout_ed": -88,
                }
            ]
        ),
        data_dir / "cleaned" / "timeseries_sentinels.parquet",
    )
    # NC absentee extended non_ret tokens
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "election_date": "11/05/2024",
                    "county_fips_2022": "37183",
                    "ballot_req_type": "MAIL",
                    "ballot_rtn_status": st,
                    "ballot_count": 10,
                }
                for st in (
                    "PENDING",
                    "NOT RETURNED",
                    "SPOILED - EV",
                    "UNDELIVERABLE",
                    "NOT VOTED",
                    "DUPLICATE",
                    "ACCEPTED",
                )
            ]
        ),
        t_c / "state_admin" / "nc_absentee_agg.parquet",
        source_urls=["https://example.test/nc_abs"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Expected churn for 2018 IL 17083 errata mask check
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2018,
                    "county_fips_2022": "17083",
                    "expected_natural_churn_count": 1_000.0,
                    "expected_natural_churn_rate": 0.08,
                    "churn_components_complete": True,
                }
            ]
        ),
        t_c / "equity" / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Mohr finance: one NULL-exp row + one valid row on 2024 NC; 2014 AL + 2006 NJ unit costs
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "37183",
                    "total_expenditure": 50_000.0,
                    "ballots_cast": 65_000.0,
                    "registered_voters": 95_000.0,
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "37183",
                    "total_expenditure": float("nan"),
                    "ballots_cast": 1_000.0,
                    "registered_voters": 1_000.0,
                },
                {
                    "Year": 2014,
                    "county_fips_2022": "01001",
                    "total_expenditure": 100_000.0,
                    "ballots_cast": 33_806.0,
                    "registered_voters": 33_806.0,
                },
                {
                    "Year": 2006,
                    "county_fips_2022": "34025",
                    "total_expenditure": 3_117_900.73,
                    "ballots_cast": 9_877.0,
                    "registered_voters": 403_276.0,
                },
            ]
        ),
        t_c / "finance" / "mohr_general_finance.parquet",
        source_urls=["https://example.test/mohr"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Pre-cached harmonized budgets carrying stale alfin_survey_kind with NULL dollars
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2014,
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "source_system": "mohr_general",
                    "election_spend_total_usd": 100_000.0,
                    "alfin_code89_general_gov_usd": float("nan"),
                    "alfin_total_direct_exp_usd": float("nan"),
                    "alfin_survey_kind": "annual_sample",
                }
            ]
        ),
        t_c / "finance" / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Tribal AIANNH (Year=2020 keeps overlap, masks CVAP until Year>=2022)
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
                }
            ]
        ),
        t_c / "equity" / "tribal_aiannh_county_2024.parquet",
        source_urls=["https://example.test/tribal"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Mart 8: CD119 split VA + partial CVR (< 0.50 VAP share and < 100 evals) vs AK CD120-only
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "State_Abbr": "VA",
                    "cd_geoid": "5108",
                    "county_fips_2022": "51013",
                    "county_vap_share_in_cd": 0.50,
                    "vap20": 1_000,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "State_Abbr": "VA",
                    "cd_geoid": "5108",
                    "county_fips_2022": "51999",
                    "county_vap_share_in_cd": 0.25,
                    "vap20": 9_000,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "State_Abbr": "WA",
                    "cd_geoid": "5307",
                    "county_fips_2022": "53033",
                    "county_vap_share_in_cd": 1.0,
                    "vap20": 500_000,
                    "is_split_county": False,
                },
                {
                    "congress": 120,
                    "State_Abbr": "AK",
                    "cd_geoid": "0200",
                    "county_fips_2022": "02020",
                    "county_vap_share_in_cd": 1.0,
                    "vap20": 500_000,
                    "is_split_county": False,
                },
            ]
        ),
        t_a / "crosswalks" / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/vap"],
        entity_grain="voter_aggregate",
        tier="A",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # VA 51013 -> 5108 has only 10% VAP share (< 0.50): rate must mask NULL
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "county_fips_2022": "51013",
                    "ballots_cast": 5_000.0,
                    "undervotes": 100.0,
                    "overvotes": 0.0,
                    "residual_votes": 100.0,
                },
                # WA 53033 -> 5307 has 100% VAP share but only 50 evals (< 100): rate must mask NULL
                {
                    "Year": 2024,
                    "State_Abbr": "WA",
                    "county_fips_2022": "53033",
                    "ballots_cast": 50.0,
                    "undervotes": 2.0,
                    "overvotes": 0.0,
                    "residual_votes": 2.0,
                },
                # AK 02020 has ONLY CD120 crosswalk in Year=2020 -> must NOT emit on CD120
                {
                    "Year": 2020,
                    "State_Abbr": "AK",
                    "county_fips_2022": "02020",
                    "ballots_cast": 100_000.0,
                    "undervotes": 1_000.0,
                    "overvotes": 100.0,
                    "residual_votes": 1_100.0,
                },
            ]
        ),
        t_c / "cvr" / "ga_cvr_forensics.parquet",
        source_urls=["https://example.test/cvr"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    nc24 = m2.loc[(2024, "37183")]
    assert float(nc24["state_admin_mail_sent"]) == pytest.approx(70.0)
    assert float(nc24["state_admin_mail_returned"]) == pytest.approx(10.0)
    assert float(nc24["state_admin_mail_accepted"]) == pytest.approx(10.0)
    assert float(nc24["state_admin_mail_rejected"]) == pytest.approx(0.0)

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m3.loc[(2018, "17083"), "purge_vs_expected_churn_ratio"])
    assert pd.isna(m3.loc[(2018, "17083"), "eavs_purge_rate_tot"])

    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2024, "51013"), "eavs_voters_per_pollworker"])
    assert float(m4.loc[(2024, "53033"), "eavs_voters_per_pollworker"]) == pytest.approx(300.0)

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert int(m6.loc[(2024, "37183"), "mohr_reporting_jurisdiction_count"]) == 1
    assert pd.isna(m6.loc[(2014, "01001"), "mohr_cost_per_ballot"])
    assert pd.isna(m6.loc[(2014, "01001"), "alfin_survey_kind"])
    assert pd.isna(m6.loc[(2006, "34025"), "mohr_cost_per_ballot"])

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m7.loc[(2020, "02020"), "has_aiannh_overlap"]) is True
    assert pd.isna(m7.loc[(2020, "02020"), "tribal_total_cvap_est"])
    assert pd.isna(m7.loc[(2020, "02020"), "aian_cvap_share"])

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "congress", "cd_geoid", "metric_name"])
    assert (2020, 120, "0200", "cvr_forensics_only") not in m8.index
    va08 = m8.loc[(2024, 119, "5108", "cvr_forensics_only")]
    assert float(va08["cvr_observed_vap_share"]) == pytest.approx(0.10)
    assert float(va08["cvr_ballot_contest_evaluations"]) == pytest.approx(2_500.0)
    assert pd.isna(va08["cvr_residual_vote_rate"])
    wa07 = m8.loc[(2024, 119, "5307", "cvr_forensics_only")]
    assert float(wa07["cvr_observed_vap_share"]) == pytest.approx(1.0)
    assert float(wa07["cvr_ballot_contest_evaluations"]) == pytest.approx(50.0)
    assert pd.isna(wa07["cvr_residual_vote_rate"])


def test_wave8_integrity_regressions_offline(tmp_path: Path) -> None:
    """Wave 8 regressions across mart_1, mart_3, mart_4, mart_6, mart_7, and mart_8."""
    from companions.mart import (
        build_mart_1_turnout_residual_votes,
        build_mart_3_list_maintenance_policy,
        build_mart_4_polling_access_voter_exp,
        build_mart_6_governance_finance_shocks,
        build_mart_7_equity_disability_tribal_litigation,
        build_mart_8_cd_rollups_cvr_forensics,
    )

    data_dir = tmp_path / "data"
    ext = data_dir / "external" / "companions_local"
    ts_df = pd.DataFrame(
        [
            # 2014 AL turnout == regist erratum -> mart_1 ratios masked
            {
                "eavs_row_id": "2014:AL:0100100000",
                "Year": 2014,
                "State_Abbr": "AL",
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "regist_tot": 40_000.0,
                "turnout_tot": 40_000.0,
            },
            # 2012 TX pollplace swap -> mart_4 voters_per_pollworker masked
            {
                "eavs_row_id": "2012:TX:4802900000",
                "Year": 2012,
                "State_Abbr": "TX",
                "FIPSCode": "4802900000",
                "Jurisdiction_Name": "BEXAR",
                "regist_tot": 900_000.0,
                "turnout_tot": 500_000.0,
                "turnout_ed": 300.0,
                "turnout_ev": 40.0,
                "pollplace_ed_tot": 300.0,
                "pworker_tot": 2_000.0,
            },
            # 2024 OR <2% in-person share -> mart_4 voters_per_pollworker masked
            {
                "eavs_row_id": "2024:OR:4105100000",
                "Year": 2024,
                "State_Abbr": "OR",
                "FIPSCode": "4105100000",
                "Jurisdiction_Name": "MULTNOMAH",
                "regist_tot": 550_000.0,
                "turnout_tot": 400_000.0,
                "turnout_ed": 100.0,
                "turnout_ev": 0.0,
                "pworker_tot": 500.0,
            },
            # Partial TX 48297 / 48479 & NV multi-source CVR test
            {
                "eavs_row_id": "2020:TX:4847900000",
                "Year": 2020,
                "State_Abbr": "TX",
                "FIPSCode": "4847900000",
                "Jurisdiction_Name": "WEBB",
                "regist_tot": 140_000.0,
                "remov_tot": 14_000.0,
                "turnout_tot": 70_000.0,
                "turnout_ed": 40_000.0,
                "turnout_ev": 20_000.0,
                "pworker_tot": 300.0,
            },
            {
                "eavs_row_id": "2020:TX:4829700000",
                "Year": 2020,
                "State_Abbr": "TX",
                "FIPSCode": "4829700000",
                "Jurisdiction_Name": "LIVE OAK",
                "regist_tot": 8_000.0,
                "remov_tot": 400.0,
                "turnout_tot": 5_000.0,
                "turnout_ed": 4_000.0,
                "turnout_ev": 500.0,
                "pworker_tot": 25.0,
            },
            # Multi-jurisdiction partial county (sub-unit 1 valid, sub-unit 2 N>D dropped but <20%)
            {
                "eavs_row_id": "2024:MI:2616300001",
                "Year": 2024,
                "State_Abbr": "MI",
                "FIPSCode": "2616300001",
                "Jurisdiction_Name": "WAYNE UNIT 1",
                "regist_tot": 90_000.0,
                "remov_tot": 9_000.0,
                "turnout_tot": 60_000.0,
            },
            {
                "eavs_row_id": "2024:MI:2616300002",
                "Year": 2024,
                "State_Abbr": "MI",
                "FIPSCode": "2616300002",
                "Jurisdiction_Name": "WAYNE UNIT 2",
                "regist_tot": 1_000.0,
                "remov_tot": 2_000.0,
                "turnout_tot": 500.0,
            },
        ]
    )
    ts_df["county_fips"] = ts_df["FIPSCode"].str.slice(0, 5)
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ts_df["eavs_row_id"],
                "Year": ts_df["Year"],
                "State_Abbr": ts_df["State_Abbr"],
                "FIPSCode": ts_df["FIPSCode"],
                "Jurisdiction_Name": ts_df["Jurisdiction_Name"],
                "canonical_geo_id": ts_df["FIPSCode"],
                "county_fips_2020": ts_df["county_fips"],
                "county_fips_2022": ts_df["county_fips"],
                "geo_resolution": "county",
            }
        ),
        data_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )

    # mart_1: 2014 AL ratios masked + has_upstream_errata_flag=True
    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    assert bool(m1.loc[(2014, "AL"), "has_upstream_errata_flag"]) is True
    assert pd.isna(m1.loc[(2014, "AL"), "eavs_turnout_rate_registered"])

    # mart_3: partial Wayne 26163 signs match between ratio > 1.0 and excess > 0.0
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "migration_outflow_count": 5_000.0,
                    "adult_deaths_count": 2_000.0,
                    "expected_natural_churn_count": 7_000.0,
                    "expected_natural_churn_rate": 0.04,  # r2 = 0.0784 < 0.10 purge rate
                    "churn_components_complete": True,
                }
            ]
        ),
        ext / "equity_public" / "expected_churn" / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    mi24 = m3.loc[(2024, "26163")]
    assert bool(mi24["is_partial_county_reporting"]) is True
    assert float(mi24["purge_vs_expected_churn_ratio"]) > 1.0
    assert float(mi24["excess_removals_above_churn"]) > 0.0

    # mart_4: 2012 TX & <2% OR masked, 2020 TX Webb (in-person) kept
    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2012, "48029"), "eavs_voters_per_pollworker"])
    assert pd.isna(m4.loc[(2024, "41051"), "eavs_voters_per_pollworker"])
    assert float(m4.loc[(2020, "48479"), "eavs_voters_per_pollworker"]) == pytest.approx(200.0)

    # mart_6: IRS 990 excludes POGO & overrides Webb 48297->48479
    from companions.dimensions import default_dimensions_dir

    dim_pq = default_dimensions_dir(data_dir) / "dim_county_2022.parquet"
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "TX",
                    "county_fips_2022": "48479",
                    "county_name": "Webb County",
                },
                {
                    "State_Abbr": "TX",
                    "county_fips_2022": "48297",
                    "county_name": "Live Oak County",
                },
            ]
        ),
        dim_pq,
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "tax_year": 2019,
                    "recipient_name": "WEBB COUNTY",
                    "recipient_state": "TX",
                    "recipient_zip5": "78022",
                    "recipient_irc_section": "Gov",
                    "county_fips_2022": "48297",
                    "county_match_method": "unique_zip_res_ratio_ge90",
                    "is_government_grantee": True,
                    "total_grant_usd": 2_435_169.0,
                },
                {
                    "tax_year": 2020,
                    "recipient_name": "The Project on Government Oversight Inc",
                    "recipient_state": "TX",
                    "recipient_zip5": "78022",
                    "recipient_irc_section": "N/A",
                    "county_fips_2022": "48297",
                    "county_match_method": "unique_zip_res_ratio_ge90",
                    "is_government_grantee": True,
                    "total_grant_usd": 800_000.0,
                },
            ]
        ),
        ext / "finance" / "irs_990_election_grants_2021_2025.parquet",
        source_urls=["https://example.test/irs990"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m6.loc[(2020, "48479"), "irs990_election_grants_usd"]) == pytest.approx(
        2_435_169.0
    )
    assert pd.isna(m6.loc[(2020, "48297"), "irs990_election_grants_usd"])

    # mart_7: state_vra_* & state_courtlistener_* column names
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "TX",
                    "vra_case_count": 3,
                    "vra_plaintiff_success_count": 1,
                    "vra_violation_found_count": 1,
                }
            ]
        ),
        ext / "litigation" / "umich_vra_state_year.parquet",
        source_urls=["https://example.test/vra"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert int(m7.loc[(2020, "48479"), "state_vra_case_count"]) == 3
    assert "vra_case_count" not in m7.columns
    assert "courtlistener_opinion_count" not in m7.columns

    # mart_8: state_fallback combines multiple sources + residual==0 with positive undervotes masked
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "TX",
                    "county_fips_2022": "48479",
                    "ballots_cast": 1_000.0,
                    "undervotes": 10.0,
                    "overvotes": 0.0,
                    "residual_votes": 0.0,
                }
            ]
        ),
        ext / "cvr" / "ga_cvr_forensics.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "TX",
                    "county_fips_2020": pd.NA,
                    "county_name": "STATEWIDE",
                    "ballots_cast": 500.0,
                    "undervotes": 0.0,
                    "overvotes": 0.0,
                    "residual_votes": 0.0,
                }
            ]
        ),
        ext / "cvr" / "kuriwaki_2020_cvr_county.parquet",
    )
    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    tx_fb = m8.loc[(2020, "TX")]
    assert int(tx_fb["congress"]) == 0
    assert float(tx_fb["cvr_ballot_contest_evaluations"]) == pytest.approx(1_500.0)
    assert "ga_cvr" in str(tx_fb["cvr_sources"])
    assert "kuriwaki_2020" in str(tx_fb["cvr_sources"])
    assert pd.isna(tx_fb["cvr_undervotes"])
    assert pd.isna(tx_fb["cvr_overvotes"])


# ---------------------------------------------------------------------------
# Wave 2A: New England & Sub-County VCU Remediation Tests (Seams 1-10)
# ---------------------------------------------------------------------------


def test_wave2a_source_tracker_prefers_data_dir_over_extra_roots(tmp_path: Path) -> None:
    """Seam 1: _SourceTracker.load_first prefers hits under data_dir over extra_roots."""
    from companions.mart import _SourceTracker

    data_dir = tmp_path / "a_data"
    extra_root = tmp_path / "z_extra"
    write_parquet_atomic(
        pd.DataFrame([{"src": "data_dir"}]),
        data_dir / "external" / "companions_local" / "finance" / "sample_table.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame([{"src": "extra_root"}]),
        extra_root / "z_archive" / "sample_table.parquet",
    )
    tracker = _SourceTracker.discover(data_dir, extra_roots=(extra_root,))
    loaded = tracker.load_first("sample_table", ("sample_table*.parquet",))
    assert loaded is not None
    assert str(loaded["src"].iloc[0]) == "data_dir"


def test_wave2a_errata_index_grain_and_vt_shift_quarantine(tmp_path: Path) -> None:
    """Seams 2 & 3: errata scoping, geo_reporting_grain, and VT_S_TOWN_FIPS_SHIFT quarantine."""
    from companions import mart

    idx = mart._load_errata_index()
    assert (2024, "MA") in idx.pollworker_floor_state_years
    assert (2024, "MA") in idx.pollworker_swap_state_years
    assert (2024, "MA") not in idx.all_state_year_keys
    assert (2020, "MA") in idx.medsl_blanks_folded_state_years
    assert (2020, "ME") in idx.medsl_blanks_folded_state_years
    assert (2020, "MA") not in idx.all_state_year_keys
    assert (2020, "ME") not in idx.all_state_year_keys
    assert {(2014, "VT"), (2016, "VT"), (2020, "VT"), (2024, "VT")}.issubset(
        idx.vt_shift_state_years
    )
    assert {(2014, "VT"), (2016, "VT"), (2020, "VT"), (2024, "VT")}.issubset(
        idx.all_state_year_keys
    )

    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "VT", "county_fips_2022": "50001"},
            {"State_Abbr": "IL", "county_fips_2022": "17031"},
            {"State_Abbr": "VA", "county_fips_2022": "51059"},
        ],
    )
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|VT|5000100100",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000100100",
                "Jurisdiction_Name": "ADDISON TOWN",
                "regist_tot": 1_000.0,
                "regist_actv": 900.0,
                "turnout_tot": 700.0,
                "turnout_ed": 400.0,
                "turnout_ev": 100.0,
                "mail_trans_tot": 250.0,
                "mail_ret": 200.0,
                "mail_count": 195.0,
                "mail_rej_tot": 5.0,
                "remov_tot": 50.0,
                "remov_novote": 10.0,
                "pworker_tot": 20.0,
                "precinct_tot": 2.0,
            },
            {
                "eavs_row_id": "2022|VT|5000100100",
                "Year": 2022,
                "State_Abbr": "VT",
                "FIPSCode": "5000100100",
                "Jurisdiction_Name": "ADDISON TOWN",
                "regist_tot": 1_000.0,
                "regist_actv": 900.0,
                "turnout_tot": 700.0,
                "turnout_ed": 400.0,
                "turnout_ev": 100.0,
                "mail_trans_tot": 250.0,
                "mail_ret": 200.0,
                "mail_count": 195.0,
                "mail_rej_tot": 5.0,
                "remov_tot": 50.0,
                "remov_novote": 10.0,
                "pworker_tot": 20.0,
                "precinct_tot": 2.0,
            },
            {
                "eavs_row_id": "2024|IL|1703100000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1703100000",
                "Jurisdiction_Name": "COOK COUNTY",
                "regist_tot": 10_000.0,
                "regist_actv": 9_000.0,
                "turnout_tot": 7_000.0,
                "turnout_ed": 4_000.0,
                "turnout_ev": 2_000.0,
                "mail_trans_tot": 1_500.0,
                "mail_ret": 1_000.0,
                "mail_count": 990.0,
                "mail_rej_tot": 10.0,
                "remov_tot": 200.0,
                "remov_novote": 50.0,
                "pworker_tot": 100.0,
                "precinct_tot": 20.0,
            },
            {
                "eavs_row_id": "2024|IL|1714000000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1714000000",
                "Jurisdiction_Name": "CHICAGO",
                "regist_tot": 8_000.0,
                "regist_actv": 7_000.0,
                "turnout_tot": 5_000.0,
                "turnout_ed": 3_000.0,
                "turnout_ev": 1_500.0,
                "mail_trans_tot": 800.0,
                "mail_ret": 500.0,
                "mail_count": 495.0,
                "mail_rej_tot": 5.0,
                "remov_tot": 150.0,
                "remov_novote": 30.0,
                "pworker_tot": 80.0,
                "precinct_tot": 15.0,
            },
            {
                "eavs_row_id": "2024|VA|5105900000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5105900000",
                "Jurisdiction_Name": "FAIRFAX COUNTY",
                "regist_tot": 5_000.0,
                "regist_actv": 4_500.0,
                "turnout_tot": 3_500.0,
                "turnout_ed": 2_000.0,
                "turnout_ev": 1_000.0,
                "mail_trans_tot": 600.0,
                "mail_ret": 500.0,
                "mail_count": 490.0,
                "mail_rej_tot": 10.0,
                "remov_tot": 100.0,
                "remov_novote": 20.0,
                "pworker_tot": 50.0,
                "precinct_tot": 10.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|VT|5000100100",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000100100",
                "Jurisdiction_Name": "ADDISON TOWN",
                "canonical_geo_id": "VT:5000100100",
                "county_fips_2022": "50001",
                "county_fips_2020": "50001",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|VT|5000100100",
                "Year": 2022,
                "State_Abbr": "VT",
                "FIPSCode": "5000100100",
                "Jurisdiction_Name": "ADDISON TOWN",
                "canonical_geo_id": "VT:5000100100",
                "county_fips_2022": "50001",
                "county_fips_2020": "50001",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|IL|1703100000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1703100000",
                "Jurisdiction_Name": "COOK COUNTY",
                "canonical_geo_id": "IL:1703100000",
                "county_fips_2022": "17031",
                "county_fips_2020": "17031",
                "geo_resolution": "county",
            },
            {
                "eavs_row_id": "2024|IL|1714000000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1714000000",
                "Jurisdiction_Name": "CHICAGO",
                "canonical_geo_id": "IL:1714000000",
                "county_fips_2022": "17031",
                "county_fips_2020": "17031",
                "geo_resolution": "municipal_board",
            },
            {
                "eavs_row_id": "2024|VA|5105900000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5105900000",
                "Jurisdiction_Name": "FAIRFAX COUNTY",
                "canonical_geo_id": "VA:5105900000",
                "county_fips_2022": "51059",
                "county_fips_2020": "51059",
                "geo_resolution": "county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert str(m2.loc[(2022, "50001"), "geo_reporting_grain"]) == "municipality"
    assert bool(m2.loc[(2022, "50001"), "is_statistical_county_rollup"]) is True
    assert float(m2.loc[(2022, "50001"), "eavs_mail_ret"]) == pytest.approx(200.0)
    assert str(m2.loc[(2024, "17031"), "geo_reporting_grain"]) == "county_and_board"
    assert bool(m2.loc[(2024, "17031"), "is_statistical_county_rollup"]) is False
    assert str(m2.loc[(2024, "51059"), "geo_reporting_grain"]) == "county"
    assert bool(m2.loc[(2024, "51059"), "is_statistical_county_rollup"]) is False
    # Shifted VT 2024 quarantined in mart_2/3/4/6/7 (while VT 2022 stays intact).
    assert pd.isna(m2.loc[(2024, "50001"), "eavs_mail_ret"])
    assert pd.isna(m2.loc[(2024, "50001"), "eavs_mail_rejection_rate"])
    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m3.loc[(2024, "50001"), "eavs_regist_tot"])
    assert pd.isna(m3.loc[(2024, "50001"), "eavs_purge_rate_tot"])
    assert float(m3.loc[(2022, "50001"), "eavs_purge_rate_tot"]) == pytest.approx(0.05)
    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m4.loc[(2024, "50001"), "eavs_turnout_tot"])
    assert pd.isna(m4.loc[(2024, "50001"), "eavs_voters_per_pollworker"])
    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m6.loc[(2024, "50001"), "eavs_regist_tot"])
    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert pd.isna(m7.loc[(2024, "50001"), "eavs_regist_tot"])
    assert float(m7.loc[(2022, "50001"), "eavs_regist_tot"]) == pytest.approx(1_000.0)


def test_wave2a_mart1_medsl_blanks_folded_masks_county_ratio_preserves_state_residual(
    tmp_path: Path,
) -> None:
    """Seam 4: Mart 1 flags 2020 MA/ME blank absorption and masks only county ratio."""
    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2020|MA|2502507000",
                "Year": 2020,
                "State_Full": "MASSACHUSETTS",
                "State_Abbr": "MA",
                "FIPSCode": "2502507000",
                "county_fips": "25025",
                "Jurisdiction_Name": "BOSTON",
                "regist_tot": 400_000.0,
                "regist_actv": 350_000.0,
                "turnout_tot": 300_000.0,
            },
            {
                "eavs_row_id": "2020|VA|5105900000",
                "Year": 2020,
                "State_Full": "VIRGINIA",
                "State_Abbr": "VA",
                "FIPSCode": "5105900000",
                "county_fips": "51059",
                "Jurisdiction_Name": "FAIRFAX COUNTY",
                "regist_tot": 700_000.0,
                "regist_actv": 650_000.0,
                "turnout_tot": 500_000.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    ext = data_dir / "external" / "companions"
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "MA",
                    "office": "US PRESIDENT",
                    "stage": "GEN",
                    "special": False,
                    "total_votes": 298_000.0,
                    "residual_votes": 2_000.0,
                    "residual_vote_rate": 2_000.0 / 300_000.0,
                    "margin_pct": 0.30,
                },
                {
                    "Year": 2020,
                    "State_Abbr": "VA",
                    "office": "US PRESIDENT",
                    "stage": "GEN",
                    "special": False,
                    "total_votes": 495_000.0,
                    "residual_votes": 5_000.0,
                    "residual_vote_rate": 5_000.0 / 500_000.0,
                    "margin_pct": 0.10,
                },
            ]
        ),
        ext / "medsl" / "medsl_state_summary.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "MA",
                    "medsl_matched": True,
                    "total_pres_votes": 300_000.0,
                    "medsl_blanks_folded_into_other_flag": True,
                },
                {
                    "Year": 2020,
                    "State_Abbr": "VA",
                    "medsl_matched": True,
                    "total_pres_votes": 495_000.0,
                    "medsl_blanks_folded_into_other_flag": False,
                },
            ]
        ),
        data_dir / "enriched" / "eavs_medsl_presidential.parquet",
    )
    m1 = pd.read_parquet(
        build_mart_1_turnout_residual_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])
    ma20 = m1.loc[(2020, "MA")]
    assert bool(ma20["medsl_blanks_folded_into_other_flag"]) is True
    assert bool(ma20["has_upstream_errata_flag"]) is False
    assert pd.isna(ma20["eavs_vs_medsl_county_ratio"])
    # medsl_state_summary exact residual votes must NOT be masked!
    assert float(ma20["medsl_pres_residual_votes"]) == pytest.approx(2_000.0)
    assert float(ma20["medsl_pres_residual_vote_rate"]) == pytest.approx(2_000.0 / 300_000.0)
    va20 = m1.loc[(2020, "VA")]
    assert bool(va20["medsl_blanks_folded_into_other_flag"]) is False
    assert float(va20["eavs_vs_medsl_county_ratio"]) == pytest.approx(500_000.0 / 495_000.0)


def test_wave2a_mart2_ri2020_split_and_me_absentee_footer_town_match(tmp_path: Path) -> None:
    """Seam 5: RI 2020 rejection rate split + Maine absentee footer strip, town map & CVR codes."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "RI", "county_fips_2022": "44007"},
            {"State_Abbr": "KS", "county_fips_2022": "20143"},
            {"State_Abbr": "ME", "county_fips_2022": "23005"},
        ],
    )
    ts_df = pd.DataFrame(
        [
            # RI 2020: mail_trans_tot == mail_count and mail_ret == mail_count + mail_rej_tot
            {
                "eavs_row_id": "2020|RI|4400759000",
                "Year": 2020,
                "State_Abbr": "RI",
                "FIPSCode": "4400759000",
                "Jurisdiction_Name": "PROVIDENCE",
                "regist_tot": 100_000.0,
                "turnout_tot": 60_000.0,
                "turnout_mail": 20_000.0,
                "mail_trans_tot": 19_900.0,
                "mail_ret": 20_000.0,
                "mail_count": 19_900.0,
                "mail_rej_tot": 100.0,
            },
            # KS 2022: mcnt == ret with rej > 0 MUST stay strictly masked!
            {
                "eavs_row_id": "2022|KS|2014300000",
                "Year": 2022,
                "State_Abbr": "KS",
                "FIPSCode": "2014300000",
                "Jurisdiction_Name": "OTTAWA COUNTY",
                "regist_tot": 5_000.0,
                "turnout_tot": 2_500.0,
                "turnout_mail": 500.0,
                "mail_trans_tot": 600.0,
                "mail_ret": 500.0,
                "mail_count": 500.0,
                "mail_rej_tot": 10.0,
            },
            # ME 2026: town Portland -> Cumberland County 23005
            {
                "eavs_row_id": "2026|ME|2300560545",
                "Year": 2026,
                "State_Abbr": "ME",
                "FIPSCode": "2300560545",
                "Jurisdiction_Name": "PORTLAND CITY",
                "regist_tot": 50_000.0,
                "turnout_tot": 35_000.0,
                "turnout_mail": 10_000.0,
                "mail_trans_tot": 11_000.0,
                "mail_ret": 10_000.0,
                "mail_count": 9_900.0,
                "mail_rej_tot": 100.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2020|RI|4400759000",
                "Year": 2020,
                "State_Abbr": "RI",
                "FIPSCode": "4400759000",
                "Jurisdiction_Name": "PROVIDENCE",
                "canonical_geo_id": "RI:4400759000",
                "county_fips_2022": "44007",
                "county_fips_2020": "44007",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|KS|2014300000",
                "Year": 2022,
                "State_Abbr": "KS",
                "FIPSCode": "2014300000",
                "Jurisdiction_Name": "OTTAWA COUNTY",
                "canonical_geo_id": "KS:2014300000",
                "county_fips_2022": "20143",
                "county_fips_2020": "20143",
                "geo_resolution": "county",
            },
            {
                "eavs_row_id": "2026|ME|2300560545",
                "Year": 2026,
                "State_Abbr": "ME",
                "FIPSCode": "2300560545",
                "Jurisdiction_Name": "PORTLAND CITY",
                "canonical_geo_id": "ME:2300560545",
                "county_fips_2022": "23005",
                "county_fips_2020": "23005",
                "geo_resolution": "municipality_single_county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local" / "state_admin" / "me_absentee"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                # Real ME codes (ACT/ACU/REJ/RNC) + numeric commissioner code '1' + NULL county_fips
                {
                    "Year": 2026,
                    "municipality": "PORTLAND",
                    "county_code": "1",
                    "county_fips_2022": pd.NA,
                    "ballot_status": "ACT",
                    "ballot_count": 900,
                },
                {
                    "Year": 2026,
                    "municipality": "PORTLAND",
                    "county_code": "1",
                    "county_fips_2022": pd.NA,
                    "ballot_status": "ACU",
                    "ballot_count": 50,
                },
                {
                    "Year": 2026,
                    "municipality": "PORTLAND",
                    "county_code": "1",
                    "county_fips_2022": pd.NA,
                    "ballot_status": "REJ",
                    "ballot_count": 30,
                },
                {
                    "Year": 2026,
                    "municipality": "PORTLAND",
                    "county_code": "1",
                    "county_fips_2022": pd.NA,
                    "ballot_status": "RNC",
                    "ballot_count": 20,
                },
                {
                    "Year": 2026,
                    "municipality": "PORTLAND",
                    "county_code": "1",
                    "county_fips_2022": pd.NA,
                    "ballot_status": "ISS",
                    "ballot_count": 100,
                },
                # Statewide footer row that MUST be stripped before summing!
                {
                    "Year": 2026,
                    "municipality": "Total Issued: 325586",
                    "county_code": "",
                    "county_fips_2022": pd.NA,
                    "ballot_status": "ACT",
                    "ballot_count": 325_586,
                },
            ]
        ),
        ext / "me_absentee_summary.parquet",
        source_urls=["https://example.test/me-ab"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # RI 2020: exact rejection rate emitted, return/unreturned/estimated_lost stay NULL
    ri20 = m2.loc[(2020, "44007")]
    assert float(ri20["eavs_mail_rejection_rate"]) == pytest.approx(100.0 / 20_000.0)
    assert pd.isna(ri20["eavs_mail_return_rate"])
    assert pd.isna(ri20["eavs_unreturned_mail_count"])
    assert pd.isna(ri20["eavs_unreturned_mail_rate"])
    assert pd.isna(ri20["estimated_unreturned_plus_rejected_mail"])
    # KS 2022: mcnt == ret & rej > 0 remains strictly masked
    ks22 = m2.loc[(2022, "20143")]
    assert pd.isna(ks22["eavs_mail_rejection_rate"])
    assert pd.isna(ks22["eavs_mail_return_rate"])
    # ME 2026: footer stripped, PORTLAND mapped to 23005, ACT+ACU=950, REJ+RNC=50, ret=1000
    me26 = m2.loc[(2026, "23005")]
    assert str(me26["state_admin_mail_source"]) == "me_absentee"
    assert float(me26["state_admin_mail_sent"]) == pytest.approx(1_100.0)
    assert float(me26["state_admin_mail_returned"]) == pytest.approx(1_000.0)
    assert float(me26["state_admin_mail_accepted"]) == pytest.approx(950.0)
    assert float(me26["state_admin_mail_rejected"]) == pytest.approx(50.0)
    assert float(me26["state_admin_mail_rejection_rate"]) == pytest.approx(50.0 / 1_000.0)
    assert bool(me26["state_admin_mail_conservation_bad_flag"]) is False


def test_wave2a_mart3_ct_town_exclusion_sentinel_mask_and_wi_2023_cycle_map(
    tmp_path: Path,
) -> None:
    """Seam 6: CT 2024 town exclusion (<10%), sentinel masking, and WI 2023->2024 cycle map."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "CT", "county_fips_2022": "09110"},
            {"State_Abbr": "WI", "county_fips_2022": "55025"},
            {"State_Abbr": "VT", "county_fips_2022": "50001"},
        ],
    )
    ts_df = pd.DataFrame(
        [
            # CT 2024 09110: Hartford (190k) + erratum Windsor 0900387000 (10k = 5% < 10%)
            {
                "eavs_row_id": "2024|CT|0900337000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD",
                "regist_tot": 190_000.0,
                "regist_actv": 171_000.0,
                "remov_tot": 19_000.0,
                "remov_novote": 3_800.0,
            },
            {
                "eavs_row_id": "2024|CT|0900387000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900387000",
                "Jurisdiction_Name": "WINDSOR",
                "regist_tot": 10_000.0,
                "regist_actv": 8_000.0,
                "remov_tot": 4_134.0,
                "remov_novote": 500.0,
            },
            # WI 2024 Dane County 55025
            {
                "eavs_row_id": "2024|WI|5502548000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "5502548000",
                "Jurisdiction_Name": "MADISON CITY",
                "regist_tot": 200_000.0,
                "regist_actv": 190_000.0,
                "remov_tot": 10_000.0,
                "remov_novote": 2_000.0,
            },
            # VT 2024 shifted cycle (sentinel_* must be masked too!)
            {
                "eavs_row_id": "2024|VT|5000100100",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000100100",
                "Jurisdiction_Name": "ADDISON",
                "regist_tot": 1_000.0,
                "regist_actv": 900.0,
                "remov_tot": 50.0,
                "remov_novote": 10.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|CT|0900337000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD",
                "canonical_geo_id": "CT:0900337000",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|CT|0900387000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900387000",
                "Jurisdiction_Name": "WINDSOR",
                "canonical_geo_id": "CT:0900387000",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|WI|5502548000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "5502548000",
                "Jurisdiction_Name": "MADISON CITY",
                "canonical_geo_id": "WI:5502548000",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|VT|5000100100",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000100100",
                "Jurisdiction_Name": "ADDISON",
                "canonical_geo_id": "VT:5000100100",
                "county_fips_2022": "50001",
                "county_fips_2020": "50001",
                "geo_resolution": "municipality_single_county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "report_year": 2023,
                    "county_fips_2022": "55025",
                    "total_deactivated": 4_200.0,
                    "no_response": 3_100.0,
                }
            ]
        ),
        ext / "state_admin" / "wi_list_maintenance_muni.parquet",
        source_urls=["https://example.test/wi-lm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "09110",
                    "migration_outflow_count": 4_000.0,
                    "adult_deaths_count": 1_000.0,
                    "expected_natural_churn_count": 5_000.0,
                    "expected_natural_churn_rate": 0.05,
                    "churn_components_complete": True,
                }
            ]
        ),
        ext / "expected_churn" / "expected_churn_county_year.parquet",
        source_urls=["https://example.test/churn"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "voter_churn_rate": 0.12,
                    "expected_churn_rate": 0.05,
                    "eb_posterior_churn_rate": 0.11,
                    "churn_anomaly_z": 3.01,
                    "nmf_residual": 0.04,
                    "churn_anomaly_flag": True,
                    "data_source_tier": "EAVS_BIENNIAL_AGGREGATE",
                    "eric_status": "MEMBER",
                    "source_license": "EAVS_PUBLIC_DOMAIN",
                },
                {
                    "Year": 2024,
                    "State_Abbr": "VT",
                    "county_fips_2022": "50001",
                    "voter_churn_rate": 0.09,
                    "expected_churn_rate": 0.04,
                    "eb_posterior_churn_rate": 0.08,
                    "churn_anomaly_z": 2.5,
                    "nmf_residual": 0.02,
                    "churn_anomaly_flag": True,
                    "data_source_tier": "EAVS_BIENNIAL_AGGREGATE",
                    "eric_status": "MEMBER",
                    "source_license": "EAVS_PUBLIC_DOMAIN",
                },
            ]
        ),
        ext / "sentinel" / "sentinel_churn_anomaly_scores.parquet",
        source_urls=["https://example.test/sentinel"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    ct = m3.loc[(2024, "09110")]
    assert bool(ct["has_upstream_errata_flag"]) is True
    assert bool(ct["is_partial_county_reporting"]) is True
    assert str(ct["county_rollup_completeness_tier"]) == "partial_intra_county"
    assert float(ct["excluded_errata_voter_share"]) == pytest.approx(10_000.0 / 200_000.0)
    # Clean town rate (19k / 190k = 0.10) emitted while Windsor (4,134/10k) is excluded!
    assert float(ct["eavs_purge_rate_tot"]) == pytest.approx(0.10)
    assert float(ct["purge_vs_expected_churn_ratio"]) == pytest.approx(0.10 / (0.05 * 1.95))
    # All 6 pre-baked sentinel_* columns MUST stay strictly NULL on CT 09110 AND VT 50001!
    for scol in (
        "voter_churn_rate",
        "sentinel_expected_churn_rate",
        "sentinel_eb_posterior_churn_rate",
        "sentinel_churn_anomaly_z",
        "sentinel_nmf_residual",
        "sentinel_churn_anomaly_flag",
    ):
        assert pd.isna(ct[scol]), f"CT 09110 {scol} should be NULL"
        assert pd.isna(m3.loc[(2024, "50001"), scol]), f"VT 50001 {scol} should be NULL"
    # WI 2023 list maintenance mapped cleanly onto Year=2024!
    wi = m3.loc[(2024, "55025")]
    assert float(wi["state_nvra_removals_total"]) == pytest.approx(4_200.0)
    assert float(wi["state_nvra_inactive_purge"]) == pytest.approx(3_100.0)
    assert str(wi["state_nvra_source"]) == "wi_list_maint"


def test_wave2a_mart4_ma_pworker_statutory_floor_and_partial_county_feeds(tmp_path: Path) -> None:
    """Seam 7: MA 2022/2024 statutory floor (mart_4-only errata), partial feeds, and VT shocks."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "MA", "county_fips_2022": "25017"},
            {"State_Abbr": "MA", "county_fips_2022": "25019"},
            {"State_Abbr": "MI", "county_fips_2022": "26163"},
            {"State_Abbr": "VA", "county_fips_2022": "51059"},
            {"State_Abbr": "VT", "county_fips_2022": "50001"},
        ],
    )
    ts_rows: list[dict[str, Any]] = []
    br_rows: list[dict[str, Any]] = []
    # 10 MA towns in 2022 (triggers heuristic >=10 units with pworker_tot == 4 * precinct_tot)
    # plus 2 MA towns in 2024 (triggers errata MA_2024_PWORKER_STATUTORY_FLOOR, incl. Nantucket!)
    for idx_t in range(10):
        fid = f"25017{10000 + idx_t:05d}"
        pcts = idx_t + 1
        ts_rows.append(
            {
                "eavs_row_id": f"2022|MA|{fid}",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": fid,
                "Jurisdiction_Name": f"TOWN_{idx_t}",
                "regist_tot": 2_000.0,
                "regist_actv": 1_800.0,
                "turnout_tot": 1_200.0,
                "turnout_ed": 700.0,
                "turnout_ev": 300.0,
                "turnout_mail": 200.0,
                "mail_trans_tot": 250.0,
                "mail_ret": 200.0,
                "mail_count": 195.0,
                "mail_rej_tot": 5.0,
                "remov_tot": 40.0,
                "remov_novote": 10.0,
                "precinct_tot": float(pcts),
                "pworker_tot": float(4 * pcts),
            }
        )
        br_rows.append(
            {
                "eavs_row_id": f"2022|MA|{fid}",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": fid,
                "Jurisdiction_Name": f"TOWN_{idx_t}",
                "canonical_geo_id": f"MA:{fid}",
                "county_fips_2022": "25017",
                "county_fips_2020": "25017",
                "geo_resolution": "municipality_single_county",
            }
        )
    for row_id, yr, st, fid, name, co22, res, pw, pct in (
        (
            "2024|MA|2501943790",
            2024,
            "MA",
            "2501943790",
            "NANTUCKET",
            "25019",
            "municipality_single_county",
            4.0,
            1.0,
        ),
        (
            "2024|MA|2501711000",
            2024,
            "MA",
            "2501711000",
            "CAMBRIDGE",
            "25017",
            "municipality_single_county",
            140.0,
            35.0,
        ),
        (
            "2024|MI|2616300000",
            2024,
            "MI",
            "2616300000",
            "WAYNE COUNTY",
            "26163",
            "county",
            3_000.0,
            500.0,
        ),
        (
            "2024|VA|5105900000",
            2024,
            "VA",
            "5105900000",
            "FAIRFAX COUNTY",
            "51059",
            "county",
            2_500.0,
            250.0,
        ),
        (
            "2024|VT|5000100100",
            2024,
            "VT",
            "5000100100",
            "ADDISON",
            "50001",
            "municipality_single_county",
            20.0,
            2.0,
        ),
    ):
        ts_rows.append(
            {
                "eavs_row_id": row_id,
                "Year": yr,
                "State_Abbr": st,
                "FIPSCode": fid,
                "Jurisdiction_Name": name,
                "regist_tot": 10_000.0,
                "regist_actv": 9_000.0,
                "turnout_tot": 6_000.0,
                "turnout_ed": 3_000.0,
                "turnout_ev": 2_186.0,
                "turnout_mail": 814.0,
                "mail_trans_tot": 900.0,
                "mail_ret": 814.0,
                "mail_count": 800.0,
                "mail_rej_tot": 14.0,
                "remov_tot": 200.0,
                "remov_novote": 40.0,
                "precinct_tot": pct,
                "pworker_tot": pw,
            }
        )
        br_rows.append(
            {
                "eavs_row_id": row_id,
                "Year": yr,
                "State_Abbr": st,
                "FIPSCode": fid,
                "Jurisdiction_Name": name,
                "canonical_geo_id": f"{st}:{fid}",
                "county_fips_2022": co22,
                "county_fips_2020": co22,
                "geo_resolution": res,
            }
        )
    write_parquet_atomic(pd.DataFrame(ts_rows), data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(pd.DataFrame(br_rows), data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "county_fips_2022": "25017",
                    "feed_id": "ma_cambridge_ed",
                    "site_type": "election_day",
                    "ada_accessible": True,
                },
                {
                    "county_fips_2022": "26163",
                    "feed_id": "mi_detroit_ed",
                    "site_type": "election_day",
                    "ada_accessible": True,
                },
                {
                    "county_fips_2022": "51059",
                    "feed_id": "va_state_gis_ed",
                    "site_type": "election_day",
                    "ada_accessible": True,
                },
            ]
        ),
        ext / "shocks_polls" / "polling_places_national_registry.parquet",
        source_urls=["https://example.test/reg"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "50001",
                    "site_load_spike_pct": 125.0,
                    "consolidation_load_spike_gt100pct": True,
                    "consolidation_shock_source": "eavs_2020_2024",
                }
            ]
        ),
        ext / "shocks_polls" / "county_polling_shock_features.parquet",
        source_urls=["https://example.test/shocks"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m4 = pd.read_parquet(
        build_mart_4_polling_access_voter_exp(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # Both MA 2022 (heuristic) and MA 2024 (erratum) masked + flagged on mart_4 ONLY!
    for key in ((2022, "25017"), (2024, "25019"), (2024, "25017")):
        assert bool(m4.loc[key, "eavs_pworker_statutory_floor_flag"]) is True
        assert bool(m4.loc[key, "has_upstream_errata_flag"]) is True
        assert pd.isna(m4.loc[key, "eavs_voters_per_pollworker"])
    assert bool(m4.loc[(2024, "51059"), "eavs_pworker_statutory_floor_flag"]) is False
    assert float(m4.loc[(2024, "51059"), "eavs_voters_per_pollworker"]) > 0.0
    # Clean MA 2024 rows in mart_2 & mart_3 MUST NOT inherit MA_2024_PWORKER_STATUTORY_FLOOR!
    m2 = pd.read_parquet(
        build_mart_2_mail_rejection_lost_votes(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert bool(m2.loc[(2024, "25019"), "has_upstream_errata_flag"]) is False
    # Single-city polling feeds flagged on Year >= 2024 and NULL on Year < 2024!
    assert bool(m4.loc[(2024, "25017"), "registry_is_partial_county_feed"]) is True
    assert str(m4.loc[(2024, "25017"), "registry_covered_jurisdiction_name"]) == "Cambridge"
    assert bool(m4.loc[(2024, "26163"), "registry_is_partial_county_feed"]) is True
    assert str(m4.loc[(2024, "26163"), "registry_covered_jurisdiction_name"]) == "Detroit"
    assert bool(m4.loc[(2024, "51059"), "registry_is_partial_county_feed"]) is False
    assert pd.isna(m4.loc[(2024, "51059"), "registry_covered_jurisdiction_name"])
    assert pd.isna(m4.loc[(2022, "25017"), "registry_is_partial_county_feed"])
    assert pd.isna(m4.loc[(2022, "25017"), "registry_covered_jurisdiction_name"])
    # VT 2024 EAVS consolidation shocks quarantined
    assert pd.isna(m4.loc[(2024, "50001"), "site_load_spike_pct"])
    assert pd.isna(m4.loc[(2024, "50001"), "consolidation_load_spike_gt100pct"])


def test_wave2a_mart6_mi_wa_va_rescue_alfin_scope_and_irs990_vcu_lookup(tmp_path: Path) -> None:
    """Seam 8: MI rollup rescue, CT/WI proxy fallback, ALFIN scope guard, and IRS 990 VCU match."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "MI", "county_fips_2022": "26163"},
            {"State_Abbr": "CT", "county_fips_2022": "09110"},
            {"State_Abbr": "MA", "county_fips_2022": "25003"},
            {"State_Abbr": "MA", "county_fips_2022": "25025"},
            {"State_Abbr": "WI", "county_fips_2022": "55059"},
        ],
    )
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2022|MI|2616300000",
                "Year": 2022,
                "State_Abbr": "MI",
                "FIPSCode": "2616300000",
                "Jurisdiction_Name": "WAYNE COUNTY",
                "regist_tot": 1_000_000.0,
                "turnout_tot": 600_000.0,
            },
            {
                "eavs_row_id": "2022|CT|0900337000",
                "Year": 2022,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD",
                "regist_tot": 100_000.0,
                "turnout_tot": 50_000.0,
            },
            {
                "eavs_row_id": "2022|MA|2500353960",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": "2500353960",
                "Jurisdiction_Name": "PITTSFIELD",
                "regist_tot": 30_000.0,
                "turnout_tot": 18_000.0,
            },
            {
                "eavs_row_id": "2022|MA|2502507000",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": "2502507000",
                "Jurisdiction_Name": "BOSTON",
                "regist_tot": 400_000.0,
                "turnout_tot": 200_000.0,
            },
            {
                "eavs_row_id": "2022|WI|5505939225",
                "Year": 2022,
                "State_Abbr": "WI",
                "FIPSCode": "5505939225",
                "Jurisdiction_Name": "KENOSHA CITY",
                "regist_tot": 60_000.0,
                "turnout_tot": 40_000.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2022|MI|2616300000",
                "Year": 2022,
                "State_Abbr": "MI",
                "FIPSCode": "2616300000",
                "Jurisdiction_Name": "WAYNE COUNTY",
                "canonical_geo_id": "MI:2616300000",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "geo_resolution": "county",
            },
            {
                "eavs_row_id": "2022|CT|0900337000",
                "Year": 2022,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD",
                "canonical_geo_id": "CT:0900337000",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|MA|2500353960",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": "2500353960",
                "Jurisdiction_Name": "PITTSFIELD",
                "canonical_geo_id": "MA:2500353960",
                "county_fips_2022": "25003",
                "county_fips_2020": "25003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|MA|2502507000",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": "2502507000",
                "Jurisdiction_Name": "BOSTON",
                "canonical_geo_id": "MA:2502507000",
                "county_fips_2022": "25025",
                "county_fips_2020": "25025",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|WI|5505939225",
                "Year": 2022,
                "State_Abbr": "WI",
                "FIPSCode": "5505939225",
                "Jurisdiction_Name": "KENOSHA CITY",
                "canonical_geo_id": "WI:5505939225",
                "county_fips_2022": "55059",
                "county_fips_2020": "55059",
                "geo_resolution": "municipality_single_county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local" / "finance"
    # Harmonized table has CT general_admin_proxy (is_preferred_source=False) and MA county_gov_only
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2022,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "source_system": "ct_opm_ucoa",
                    "coa_scope_grade": "general_admin_proxy",
                    "authority_coverage_tier": "planning_region_town_rollup",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 1_200_000.0,
                    "election_spend_operating_usd": 1_000_000.0,
                    "election_spend_capital_usd": 200_000.0,
                    "is_preferred_source": False,
                    "is_headline_comparable": False,
                },
                {
                    "Year": 2022,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25003",
                    "source_system": "mohr_general",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_only",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 500_000.0,
                    "is_preferred_source": True,
                    "is_headline_comparable": False,
                },
            ]
        ),
        ext / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # MI Wave 7-C rollup staged separately -> rescued by select_mart6_budget_rows!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2022,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_plus_muni_twp_total",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 9_500_000.0,
                    "election_spend_operating_usd": 8_500_000.0,
                    "election_spend_capital_usd": 1_000_000.0,
                    "is_headline_comparable": True,
                }
            ]
        ),
        ext / "mi_wa_va_county_rollup.parquet",
        source_urls=["https://example.test/mwv"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # ALFIN: Berkshire MA 25003 has_county_gov=False -> all_local_units_combined!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2022,
                    "county_fips_2022": "25003",
                    "has_county_gov": False,
                    "alfin_survey_kind": "census_5yr",
                    "coa_scope_grade": "general_admin_proxy",
                    "code_89_total_usd": 96_000_000.0,
                    "total_general_expenditure_usd": 576_000_000.0,
                    "county_gov_code_89_total_usd": float("nan"),
                    "county_gov_general_expenditure_usd": float("nan"),
                }
            ]
        ),
        ext / "alfin_county_units.parquet",
        source_urls=["https://example.test/alfin"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # IRS 990: Boston (NULL fips), Kenosha (zip typo 05314), plus statewide agencies to exclude!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "tax_year": 2021,
                    "recipient_name": "CITY OF BOSTON",
                    "recipient_state": "MA",
                    "recipient_zip5": "02201",
                    "recipient_irc_section": "GOVERNMENT",
                    "county_fips_2022": pd.NA,
                    "total_grant_usd": 691_110.0,
                },
                {
                    "tax_year": 2021,
                    "recipient_name": "CITY OF KENOSHA",
                    "recipient_state": "WI",
                    "recipient_zip5": "05314",
                    "recipient_irc_section": "GOVERNMENT",
                    "county_fips_2022": pd.NA,
                    "total_grant_usd": 862_779.0,
                },
                {
                    "tax_year": 2021,
                    "recipient_name": "OFFICE OF THE SECRETARY OF THE STATE",
                    "recipient_state": "CT",
                    "recipient_zip5": "06106",
                    "recipient_irc_section": "GOVERNMENT",
                    "county_fips_2022": "09110",
                    "total_grant_usd": 2_000_000.0,
                },
                {
                    "tax_year": 2021,
                    "recipient_name": "RHODE ISLAND DEPARTMENT OF STATE",
                    "recipient_state": "RI",
                    "recipient_zip5": "02903",
                    "recipient_irc_section": "GOVERNMENT",
                    "county_fips_2022": "25025",
                    "total_grant_usd": 1_000_000.0,
                },
            ]
        ),
        ext / "irs_990_election_grants_2021_2025.parquet",
        source_urls=["https://example.test/irs990"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # MI rescued from mi_wa_va_county_rollup
    assert float(m6.loc[(2022, "26163"), "election_spend_total_usd"]) == pytest.approx(9_500_000.0)
    assert bool(m6.loc[(2022, "26163"), "is_admissible_county_budget"]) is True
    # CT general_admin_proxy fallback kept attached with strict NULL op/cap/share/per-voter
    ct = m6.loc[(2022, "09110")]
    assert float(ct["election_spend_total_usd"]) == pytest.approx(1_200_000.0)
    assert bool(ct["is_admissible_county_budget"]) is False
    assert bool(ct["is_headline_comparable"]) is False
    assert pd.isna(ct["election_spend_operating_usd"])
    assert pd.isna(ct["election_spend_capital_usd"])
    assert pd.isna(ct["election_share_of_county_budget"])
    assert pd.isna(ct["election_spend_per_reg_voter_usd"])
    # ALFIN scope guard: MA 25003 all_local_units_combined x county_gov_only -> share NULL!
    ma_berk = m6.loc[(2022, "25003")]
    assert bool(ma_berk["alfin_has_county_gov"]) is False
    assert str(ma_berk["alfin_unit_scope"]) == "all_local_units_combined"
    assert pd.isna(ma_berk["election_share_of_county_budget"])
    # IRS 990 VCU lookup recovered Boston ($691k) & Kenosha ($863k); state agencies dropped!
    assert float(m6.loc[(2022, "25025"), "irs990_election_grants_usd"]) == pytest.approx(691_110.0)
    assert float(m6.loc[(2022, "55059"), "irs990_election_grants_usd"]) == pytest.approx(862_779.0)
    assert pd.isna(m6.loc[(2022, "09110"), "irs990_election_grants_usd"])


def test_wave2a_mart7_vra_sec203_scope_mcd_count_and_vap_share(tmp_path: Path) -> None:
    """Seam 9: VRA Sec 203 emits scope, covered_mcd_count, and regist_tot proxy share."""
    data_dir = tmp_path / "data"
    _stage_minimal_counties(
        data_dir,
        [
            {"State_Abbr": "CA", "county_fips_2022": "06001"},
            {"State_Abbr": "VA", "county_fips_2022": "51059"},
            {"State_Abbr": "CT", "county_fips_2022": "09110"},
            {"State_Abbr": "MI", "county_fips_2022": "26163"},
            {"State_Abbr": "OH", "county_fips_2022": "39049"},
        ],
    )
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|CA|0600100000",
                "Year": 2024,
                "State_Abbr": "CA",
                "FIPSCode": "0600100000",
                "Jurisdiction_Name": "ALAMEDA COUNTY",
                "regist_tot": 500_000.0,
            },
            {
                "eavs_row_id": "2024|VA|5105900000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5105900000",
                "Jurisdiction_Name": "FAIRFAX COUNTY",
                "regist_tot": 700_000.0,
            },
            {
                "eavs_row_id": "2024|CT|0900337000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD",
                "regist_tot": 60_000.0,
            },
            {
                "eavs_row_id": "2024|CT|0900302060",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900302060",
                "Jurisdiction_Name": "AVON",
                "regist_tot": 40_000.0,
            },
            {
                "eavs_row_id": "2024|MI|2616300000",
                "Year": 2024,
                "State_Abbr": "MI",
                "FIPSCode": "2616300000",
                "Jurisdiction_Name": "WAYNE COUNTY",
                "regist_tot": 1_000_000.0,
            },
            {
                "eavs_row_id": "2024|OH|3904900000",
                "Year": 2024,
                "State_Abbr": "OH",
                "FIPSCode": "3904900000",
                "Jurisdiction_Name": "FRANKLIN COUNTY",
                "regist_tot": 800_000.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|CA|0600100000",
                "Year": 2024,
                "State_Abbr": "CA",
                "FIPSCode": "0600100000",
                "Jurisdiction_Name": "ALAMEDA COUNTY",
                "canonical_geo_id": "CA:0600100000",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "geo_resolution": "county",
            },
            {
                "eavs_row_id": "2024|VA|5105900000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5105900000",
                "Jurisdiction_Name": "FAIRFAX COUNTY",
                "canonical_geo_id": "VA:5105900000",
                "county_fips_2022": "51059",
                "county_fips_2020": "51059",
                "geo_resolution": "county",
            },
            {
                "eavs_row_id": "2024|CT|0900337000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD",
                "canonical_geo_id": "CT:0900337000",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|CT|0900302060",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900302060",
                "Jurisdiction_Name": "AVON",
                "canonical_geo_id": "CT:0900302060",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|MI|2616300000",
                "Year": 2024,
                "State_Abbr": "MI",
                "FIPSCode": "2616300000",
                "Jurisdiction_Name": "WAYNE COUNTY",
                "canonical_geo_id": "MI:2616300000",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "geo_resolution": "county",
            },
            {
                "eavs_row_id": "2024|OH|3904900000",
                "Year": 2024,
                "State_Abbr": "OH",
                "FIPSCode": "3904900000",
                "Jurisdiction_Name": "FRANKLIN COUNTY",
                "canonical_geo_id": "OH:3904900000",
                "county_fips_2022": "39049",
                "county_fips_2020": "39049",
                "geo_resolution": "county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "LEVEL": "STATE",
                    "ST": "06",
                    "CNTY": "000",
                    "MCD": "00000",
                    "NAMELSAD": "California",
                    "LANGUAGE": "Spanish",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
                {
                    "LEVEL": "COUNTY",
                    "ST": "51",
                    "CNTY": "059",
                    "MCD": "00000",
                    "NAMELSAD": "Fairfax County",
                    "LANGUAGE": "Spanish",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
                {
                    "LEVEL": "MCD",
                    "ST": "09",
                    "CNTY": "000",
                    "MCD": "37000",
                    "NAMELSAD": "Hartford town",
                    "LANGUAGE": "Spanish",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
                {
                    "LEVEL": "MCD",
                    "ST": "26",
                    "CNTY": "000",
                    "MCD": "36280",
                    "NAMELSAD": "Hamtramck city",
                    "LANGUAGE": "Bengali",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
            ]
        ),
        data_dir / "external" / "vra_sec203_2021.parquet",
    )

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    # Statewide
    assert str(m7.loc[(2024, "06001"), "vra_sec203_scope"]) == "statewide"
    assert int(m7.loc[(2024, "06001"), "vra_sec203_covered_mcd_count"]) == 0
    assert float(m7.loc[(2024, "06001"), "vra_sec203_covered_vap_share"]) == pytest.approx(1.0)
    # County
    assert str(m7.loc[(2024, "51059"), "vra_sec203_scope"]) == "county"
    assert int(m7.loc[(2024, "51059"), "vra_sec203_covered_mcd_count"]) == 0
    assert float(m7.loc[(2024, "51059"), "vra_sec203_covered_vap_share"]) == pytest.approx(1.0)
    # MCD-grain CT: 1 covered town (60k of 100k = 0.60)
    assert str(m7.loc[(2024, "09110"), "vra_sec203_scope"]) == "mcd_subset"
    assert int(m7.loc[(2024, "09110"), "vra_sec203_covered_mcd_count"]) == 1
    assert float(m7.loc[(2024, "09110"), "vra_sec203_covered_vap_share"]) == pytest.approx(0.60)
    # County-grain MI partial_county_mcd: mcd_subset, count=1, vap_share=NULL
    assert str(m7.loc[(2024, "26163"), "vra_sec203_scope"]) == "mcd_subset"
    assert int(m7.loc[(2024, "26163"), "vra_sec203_covered_mcd_count"]) == 1
    assert pd.isna(m7.loc[(2024, "26163"), "vra_sec203_covered_vap_share"])
    # Uncovered OH: none, count=0, vap_share=0.0
    assert str(m7.loc[(2024, "39049"), "vra_sec203_scope"]) == "none"
    assert int(m7.loc[(2024, "39049"), "vra_sec203_covered_mcd_count"]) == 0
    assert float(m7.loc[(2024, "39049"), "vra_sec203_covered_vap_share"]) == pytest.approx(0.0)


def test_wave2a_mart8_direct_vcu_cd_aggregation_and_2006_county_fallback(tmp_path: Path) -> None:
    """Seam 10: Mart 8 uses direct VCU->CD block-VAP for MA 2024 and county grain for MA 2006."""
    data_dir = tmp_path / "data"
    # Middlesex County MA (25017) split across CD 2505 and CD 2503 at county level,
    # whereas town Arlington sits 100% in 2505 and town Lowell sits 100% in 2503!
    ts_df = pd.DataFrame(
        [
            # 2024 town-grain rows
            {
                "eavs_row_id": "2024|MA|2501701605",
                "Year": 2024,
                "State_Abbr": "MA",
                "FIPSCode": "2501701605",
                "Jurisdiction_Name": "ARLINGTON",
                "regist_tot": 30_000.0,
                "turnout_tot": 24_000.0,
                "mail_ret": 10_000.0,
                "mail_rej_tot": 100.0,
            },
            {
                "eavs_row_id": "2024|MA|2501737000",
                "Year": 2024,
                "State_Abbr": "MA",
                "FIPSCode": "2501737000",
                "Jurisdiction_Name": "LOWELL",
                "regist_tot": 50_000.0,
                "turnout_tot": 30_000.0,
                "mail_ret": 8_000.0,
                "mail_rej_tot": 200.0,
            },
            # 2006 county-only EAC row -> must cleanly fall back to county grain!
            {
                "eavs_row_id": "2006|MA|2501700000",
                "Year": 2006,
                "State_Abbr": "MA",
                "FIPSCode": "2501700000",
                "Jurisdiction_Name": "MIDDLESEX COUNTY",
                "regist_tot": 80_000.0,
                "turnout_tot": 40_000.0,
                "mail_ret": 4_000.0,
                "mail_rej_tot": 40.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|MA|2501701605",
                "Year": 2024,
                "State_Abbr": "MA",
                "FIPSCode": "2501701605",
                "Jurisdiction_Name": "ARLINGTON",
                "canonical_geo_id": "MA:2501701605",
                "county_fips_2022": "25017",
                "county_fips_2020": "25017",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|MA|2501737000",
                "Year": 2024,
                "State_Abbr": "MA",
                "FIPSCode": "2501737000",
                "Jurisdiction_Name": "LOWELL",
                "canonical_geo_id": "MA:2501737000",
                "county_fips_2022": "25017",
                "county_fips_2020": "25017",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2006|MA|2501700000",
                "Year": 2006,
                "State_Abbr": "MA",
                "FIPSCode": "2501700000",
                "Jurisdiction_Name": "MIDDLESEX COUNTY",
                "canonical_geo_id": "MA:2501700000",
                "county_fips_2022": "25017",
                "county_fips_2020": "25017",
                "geo_resolution": "county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local"
    # County-level CD119 crosswalk splits county 25017 50/50 across 2505 and 2503
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": 119,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25017",
                    "cd_geoid": "2505",
                    "county_vap_share_in_cd": 0.50,
                    "vap20": 35_000.0,
                    "is_split_county": True,
                },
                {
                    "congress": 119,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25017",
                    "cd_geoid": "2503",
                    "county_vap_share_in_cd": 0.50,
                    "vap20": 35_000.0,
                    "is_split_county": True,
                },
            ]
        ),
        ext / "crosswalks" / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/cw"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Certified PASS MA 2024 precinct crosswalk + block weights: Arlington->2505, Lowell->2503
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25017",
                    "precinct_id_canonical": "2024:MA:25017:ARLINGTON 1",
                    "is_geographic_precinct": True,
                    "qa_status": "PASS",
                    "votes_geographic_only": 24_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                    "weight_basis": "precinct_block_vap_nlcd_2020",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25017",
                    "precinct_id_canonical": "2024:MA:25017:LOWELL 1",
                    "is_geographic_precinct": True,
                    "qa_status": "PASS",
                    "votes_geographic_only": 30_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": True,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                    "weight_basis": "precinct_block_vap_nlcd_2020",
                },
            ]
        ),
        ext / "precinct_crosswalk_2024" / "state=MA.parquet",
        source_urls=["https://example.test/pcw"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25017",
                    "precinct_id_canonical": "2024:MA:25017:ARLINGTON 1",
                    "precinct_raw": "ARLINGTON 1",
                    "block_geoid_2020": "250173561001001",
                    "block_vap_2020": 35_000.0,
                    "block_to_precinct_weight": 1.0,
                    "block_vap20_allocated": 35_000.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                    "cd_geoid_119": "2505",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "MA",
                    "county_fips_2022": "25017",
                    "precinct_id_canonical": "2024:MA:25017:LOWELL 1",
                    "precinct_raw": "LOWELL 1",
                    "block_geoid_2020": "250173101001001",
                    "block_vap_2020": 35_000.0,
                    "block_to_precinct_weight": 1.0,
                    "block_vap20_allocated": 35_000.0,
                    "das_small_area_risk_flag": True,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                    "cd_geoid_119": "2503",
                },
            ]
        ),
        ext / "precinct_block_weights_2024" / "state=MA.parquet",
        source_urls=["https://example.test/pbw"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m8 = pd.read_parquet(
        build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)["parquet_path"]
    )
    # ZERO duplicate PKs!
    assert not m8.duplicated(subset=["Year", "congress", "cd_geoid", "metric_name"]).any()
    idx_m8 = m8.set_index(["Year", "congress", "cd_geoid", "metric_name"])
    # 2024 MA-05 & MA-03 ran natively on vcu_town grain with exact_share == 1.0!
    ma24_05 = idx_m8.loc[(2024, 119, "2505", "turnout_rate_registered")]
    assert str(ma24_05["cd_aggregation_grain"]) == "vcu_town"
    assert str(ma24_05["weight_basis"]) == "vcu_block_vap_2020"
    assert int(ma24_05["vcu_unit_count"]) == 1
    assert float(ma24_05["exact_share"]) == pytest.approx(1.0)
    assert float(ma24_05["cd_metric_point_safe"]) == pytest.approx(24_000.0 / 30_000.0)
    assert bool(ma24_05["das_small_area_risk_flag"]) is False
    ma24_03 = idx_m8.loc[(2024, 119, "2503", "turnout_rate_registered")]
    assert str(ma24_03["cd_aggregation_grain"]) == "vcu_town"
    assert float(ma24_03["cd_metric_point_safe"]) == pytest.approx(30_000.0 / 50_000.0)
    assert bool(ma24_03["das_small_area_risk_flag"]) is True
    # 2006 county-only MA fell back cleanly to county grain (vcu_unit_count == NULL)!
    ma06_05 = idx_m8.loc[(2006, 119, "2505", "turnout_rate_registered")]
    assert str(ma06_05["cd_aggregation_grain"]) == "county"
    assert pd.isna(ma06_05["vcu_unit_count"])
    assert float(ma06_05["exact_share"]) == pytest.approx(0.0)


def test_wave4_f1_mart7_vt_shift_and_wi_multicounty_sec203(tmp_path: Path) -> None:
    """F1 Tasks 1 & 3a: mart_7 quarantines VT shift years & allocates WI multi-county Sec 203."""
    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            # VT 2024 (shifted -> quarantined) vs VT 2022 (clean -> intact)
            {
                "eavs_row_id": "2024|VT|5000764300",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "regist_tot": 93.0,
                "regist_actv": 90.0,
                "turnout_tot": 60.0,
                "mail_rej_tot": 2.0,
                "remov_tot": 10.0,
            },
            {
                "eavs_row_id": "2022|VT|5000764300",
                "Year": 2022,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "regist_tot": 6_912.0,
                "regist_actv": 6_500.0,
                "turnout_tot": 3_461.0,
                "mail_rej_tot": 5.0,
                "remov_tot": 400.0,
            },
            # WI 2024: West Milwaukee (single-county 55079, covered) + Wauwatosa (55079, uncovered)
            # + City of Milwaukee (multi-county, county_fips_2022=NA, covered 55-53000!)
            # + City of Abbotsford (multi-county, county_fips_2022=NA, covered 55-00100!)
            # + single-county Clark 55019 & Marathon 55073 rows
            {
                "eavs_row_id": "2024|WI|85875",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "85875",
                "Jurisdiction_Name": "VILLAGE OF WEST MILWAUKEE - MILWAUKEE COUNTY",
                "regist_tot": 2_000.0,
                "regist_actv": 2_000.0,
                "turnout_tot": 1_500.0,
            },
            {
                "eavs_row_id": "2024|WI|84675",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "84675",
                "Jurisdiction_Name": "CITY OF WAUWATOSA - MILWAUKEE COUNTY",
                "regist_tot": 240_000.0,
                "regist_actv": 240_000.0,
                "turnout_tot": 200_000.0,
            },
            {
                "eavs_row_id": "2024|WI|53000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "53000",
                "Jurisdiction_Name": "CITY OF MILWAUKEE - MULTIPLE COUNTIES",
                "regist_tot": 320_000.0,
                "regist_actv": 320_000.0,
                "turnout_tot": 240_000.0,
            },
            {
                "eavs_row_id": "2024|WI|00100",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "00100",
                "Jurisdiction_Name": "CITY OF ABBOTSFORD - MULTIPLE COUNTIES",
                "regist_tot": 1_000.0,
                "regist_actv": 1_000.0,
                "turnout_tot": 700.0,
            },
            {
                "eavs_row_id": "2024|WI|14500",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "14500",
                "Jurisdiction_Name": "TOWN OF CLARK - CLARK COUNTY",
                "regist_tot": 9_000.0,
                "regist_actv": 9_000.0,
                "turnout_tot": 7_000.0,
            },
            {
                "eavs_row_id": "2024|WI|48000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "48000",
                "Jurisdiction_Name": "CITY OF WAUSAU - MARATHON COUNTY",
                "regist_tot": 19_000.0,
                "regist_actv": 19_000.0,
                "turnout_tot": 15_000.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|VT|5000764300",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "canonical_geo_id": "5000764300",
                "county_fips_2022": "50007",
                "county_fips_2020": "50007",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|VT|5000764300",
                "Year": 2022,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "canonical_geo_id": "5000764300",
                "county_fips_2022": "50007",
                "county_fips_2020": "50007",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|WI|85875",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "85875",
                "Jurisdiction_Name": "VILLAGE OF WEST MILWAUKEE - MILWAUKEE COUNTY",
                "canonical_geo_id": "WI_85875",
                "county_fips_2022": "55079",
                "county_fips_2020": "55079",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|WI|84675",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "84675",
                "Jurisdiction_Name": "CITY OF WAUWATOSA - MILWAUKEE COUNTY",
                "canonical_geo_id": "WI_84675",
                "county_fips_2022": "55079",
                "county_fips_2020": "55079",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|WI|53000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "53000",
                "Jurisdiction_Name": "CITY OF MILWAUKEE - MULTIPLE COUNTIES",
                "canonical_geo_id": "WI_53000",
                "county_fips_2022": pd.NA,
                "county_fips_2020": pd.NA,
                "geo_resolution": "multi_county",
            },
            {
                "eavs_row_id": "2024|WI|00100",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "00100",
                "Jurisdiction_Name": "CITY OF ABBOTSFORD - MULTIPLE COUNTIES",
                "canonical_geo_id": "WI_00100",
                "county_fips_2022": pd.NA,
                "county_fips_2020": pd.NA,
                "geo_resolution": "multi_county",
            },
            {
                "eavs_row_id": "2024|WI|14500",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "14500",
                "Jurisdiction_Name": "TOWN OF CLARK - CLARK COUNTY",
                "canonical_geo_id": "WI_14500",
                "county_fips_2022": "55019",
                "county_fips_2020": "55019",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|WI|48000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "48000",
                "Jurisdiction_Name": "CITY OF WAUSAU - MARATHON COUNTY",
                "canonical_geo_id": "WI_48000",
                "county_fips_2022": "55073",
                "county_fips_2020": "55073",
                "geo_resolution": "municipality_single_county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "SUMLVL": "060",
                    "LEVEL": "MCD",
                    "S203_GEOID": "0600000US5500053000",
                    "ST": "55",
                    "CNTY": "000",
                    "MCD": "53000",
                    "NAMELSAD": "Milwaukee city",
                    "LANGUAGE": "Hispanic",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
                {
                    "SUMLVL": "060",
                    "LEVEL": "MCD",
                    "S203_GEOID": "0600000US5500085875",
                    "ST": "55",
                    "CNTY": "000",
                    "MCD": "85875",
                    "NAMELSAD": "West Milwaukee village",
                    "LANGUAGE": "Hispanic",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
                {
                    "SUMLVL": "060",
                    "LEVEL": "MCD",
                    "S203_GEOID": "0600000US5500000100",
                    "ST": "55",
                    "CNTY": "000",
                    "MCD": "00100",
                    "NAMELSAD": "Abbotsford city",
                    "LANGUAGE": "Hispanic",
                    "FLAG_COV": "1",
                    "determination_year": 2021,
                },
            ]
        ),
        data_dir / "external" / "vra_sec203.parquet",
    )

    m7 = pd.read_parquet(
        build_mart_7_equity_disability_tribal_litigation(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])

    # Task 1: VT 2024 quarantined to NULL, VT 2022 stays intact!
    for col in (
        "eavs_regist_tot",
        "eavs_regist_actv",
        "eavs_turnout_tot",
        "eavs_mail_rej_tot",
        "eavs_remov_tot",
    ):
        assert pd.isna(m7.loc[(2024, "50007"), col]), f"VT 2024 {col} should be NULL"
        assert pd.notna(m7.loc[(2022, "50007"), col]), f"VT 2022 {col} should stay intact"

    # Task 3a: Offline Tier-A fallback allocates Milwaukee (55079) & Abbotsford (55019, 55073)!
    mke = m7.loc[(2024, "55079")]
    assert bool(mke["vra_sec203_covered"]) is True
    assert str(mke["vra_sec203_scope"]) == "mcd_subset"
    assert int(mke["vra_sec203_covered_mcd_count"]) == 2
    assert float(mke["vra_sec203_covered_vap_share"]) == pytest.approx(322_000.0 / 562_000.0)

    clark = m7.loc[(2024, "55019")]
    assert bool(clark["vra_sec203_covered"]) is True
    assert int(clark["vra_sec203_covered_mcd_count"]) == 1
    assert float(clark["vra_sec203_covered_vap_share"]) == pytest.approx(
        (1_000.0 * (1215.0 / 1665.0)) / (9_000.0 + 1_000.0 * (1215.0 / 1665.0))
    )

    marathon = m7.loc[(2024, "55073")]
    assert bool(marathon["vra_sec203_covered"]) is True
    assert int(marathon["vra_sec203_covered_mcd_count"]) == 1
    assert float(marathon["vra_sec203_covered_vap_share"]) == pytest.approx(
        (1_000.0 * (450.0 / 1665.0)) / (19_000.0 + 1_000.0 * (450.0 / 1665.0))
    )


def test_wave4_f1_mart5_ma_statutory_floor_and_errata_copy_parity(tmp_path: Path) -> None:
    """F1 Task 5: mart_5 masks MA 2022/2024 vpp while preserving pworker_tot; errata CSV parity."""
    repo_root = Path(__file__).resolve().parents[1]
    assert (repo_root / "eavs" / "assets" / "upstream_errata.csv").read_bytes() == (
        repo_root / "src" / "data" / "upstream_errata.csv"
    ).read_bytes()

    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            # MA 2020 (clean: 6x precincts) -> unmasked!
            {
                "eavs_row_id": "2020|MA|2501701605",
                "Year": 2020,
                "State_Abbr": "MA",
                "FIPSCode": "2501701605",
                "Jurisdiction_Name": "ARLINGTON",
                "regist_tot": 30_000.0,
                "turnout_tot": 25_000.0,
                "turnout_ed": 10_000.0,
                "turnout_ev": 5_000.0,
                "pworker_tot": 120.0,
                "precinct_tot": 20.0,
            },
            # MA 2022 & 2024 (statutory floor 4 * precinct_tot -> flag=True, vpp=NULL!)
            {
                "eavs_row_id": "2022|MA|2501701605",
                "Year": 2022,
                "State_Abbr": "MA",
                "FIPSCode": "2501701605",
                "Jurisdiction_Name": "ARLINGTON",
                "regist_tot": 30_000.0,
                "turnout_tot": 20_000.0,
                "turnout_ed": 8_000.0,
                "turnout_ev": 4_000.0,
                "pworker_tot": 80.0,
                "precinct_tot": 20.0,
            },
            {
                "eavs_row_id": "2024|MA|2501701605",
                "Year": 2024,
                "State_Abbr": "MA",
                "FIPSCode": "2501701605",
                "Jurisdiction_Name": "ARLINGTON",
                "regist_tot": 31_000.0,
                "turnout_tot": 26_000.0,
                "turnout_ed": 12_000.0,
                "turnout_ev": 6_000.0,
                "pworker_tot": 80.0,
                "precinct_tot": 20.0,
            },
            # VA 2024 (clean control -> flag=False, vpp populated)
            {
                "eavs_row_id": "2024|VA|5101300000",
                "Year": 2024,
                "State_Abbr": "VA",
                "FIPSCode": "5101300000",
                "Jurisdiction_Name": "ARLINGTON COUNTY",
                "regist_tot": 150_000.0,
                "turnout_tot": 120_000.0,
                "turnout_ed": 60_000.0,
                "turnout_ev": 30_000.0,
                "pworker_tot": 900.0,
                "precinct_tot": 54.0,
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")

    m5 = pd.read_parquet(
        build_mart_5_tech_audits_certification(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "State_Abbr"])

    assert bool(m5.loc[(2020, "MA"), "eavs_pworker_statutory_floor_flag"]) is False
    assert float(m5.loc[(2020, "MA"), "eavs_in_person_voters_per_pollworker"]) == pytest.approx(
        15_000.0 / 120.0
    )
    for yr in (2022, 2024):
        assert bool(m5.loc[(yr, "MA"), "eavs_pworker_statutory_floor_flag"]) is True
        assert pd.isna(m5.loc[(yr, "MA"), "eavs_in_person_voters_per_pollworker"])
        assert float(m5.loc[(yr, "MA"), "eavs_pworker_tot"]) == pytest.approx(80.0)
    assert bool(m5.loc[(2024, "VA"), "eavs_pworker_statutory_floor_flag"]) is False
    assert float(m5.loc[(2024, "VA"), "eavs_in_person_voters_per_pollworker"]) == pytest.approx(
        100.0
    )


def test_wave4_f1_mart3_wi_multicounty_excluded_and_mart6_spend_per_voter_guard(
    tmp_path: Path,
) -> None:
    """F1 Tasks 3b, 3c, 4: mart_3 excludes WI multi-county munis; mart_6 masks $/voter & ALFIN."""
    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            # Milwaukee County single-county town (55079) + multi-county Milwaukee (>5% drop)
            {
                "eavs_row_id": "2024|WI|84675",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "84675",
                "Jurisdiction_Name": "CITY OF WAUWATOSA - MILWAUKEE COUNTY",
                "regist_tot": 240_000.0,
                "turnout_tot": 200_000.0,
                "remov_tot": 18_000.0,
            },
            {
                "eavs_row_id": "2024|WI|53000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "53000",
                "Jurisdiction_Name": "CITY OF MILWAUKEE - MULTIPLE COUNTIES",
                "regist_tot": 320_000.0,
                "turnout_tot": 240_000.0,
                "remov_tot": 25_000.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|WI|84675",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "84675",
                "Jurisdiction_Name": "CITY OF WAUWATOSA - MILWAUKEE COUNTY",
                "canonical_geo_id": "WI_84675",
                "county_fips_2022": "55079",
                "county_fips_2020": "55079",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|WI|53000",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "53000",
                "Jurisdiction_Name": "CITY OF MILWAUKEE - MULTIPLE COUNTIES",
                "canonical_geo_id": "WI_53000",
                "county_fips_2022": pd.NA,
                "county_fips_2020": pd.NA,
                "geo_resolution": "multi_county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local"
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "report_year": 2023,
                    "county_fips_2022": "55079",
                    "municipality_name": "CITY OF WAUWATOSA - MILWAUKEE COUNTY",
                    "total_deactivated": 7_198.0,
                    "no_response": 5_202.0,
                },
                {
                    "report_year": 2023,
                    "county_fips_2022": "55079",
                    "municipality_name": "CITY OF MILWAUKEE - MULTIPLE COUNTIES",
                    "total_deactivated": 18_870.0,
                    "no_response": 13_443.0,
                },
            ]
        ),
        ext / "state_admin" / "wi_list_maintenance_muni.parquet",
        source_urls=["https://example.test/wi-lm"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    # Even an election_only comparable budget on a county with >5% dropped_muni_voter_share
    # MUST mask election_spend_per_reg_voter_usd to NULL!
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "WI",
                    "county_fips_2022": "55079",
                    "source_system": "mohr_general",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_only",
                    "spend_basis": "actual_expenditure",
                    "election_spend_total_usd": 4_800_000.0,
                    "is_preferred_source": True,
                    "is_headline_comparable": True,
                    "alfin_has_county_gov": False,
                    "alfin_code89_general_gov_usd": float("nan"),
                    "alfin_total_direct_exp_usd": float("nan"),
                }
            ]
        ),
        ext / "finance" / "county_election_budgets_harmonized.parquet",
        source_urls=["https://example.test/harm"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    m3 = pd.read_parquet(
        build_mart_3_list_maintenance_policy(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m3.loc[(2024, "55079"), "state_nvra_removals_total"]) == pytest.approx(7_198.0)
    assert float(m3.loc[(2024, "55079"), "state_nvra_inactive_purge"]) == pytest.approx(5_202.0)

    m6 = pd.read_parquet(
        build_mart_6_governance_finance_shocks(data_dir, verify_odcs=True)["parquet_path"]
    ).set_index(["Year", "county_fips_2022"])
    assert float(m6.loc[(2024, "55079"), "dropped_muni_voter_share"]) > 0.05
    assert pd.isna(m6.loc[(2024, "55079"), "election_spend_per_reg_voter_usd"])
    assert pd.isna(m6.loc[(2024, "55079"), "alfin_has_county_gov"])


def test_wave4_f1_mart8_bef_cd119_propagation_ct_errata_vt_at_large_no_warning(
    tmp_path: Path,
) -> None:
    """F1 Task 2: BEF CD120 propagates to CD118/CD119 for VCU states, CT errata, VT at-large."""
    import warnings

    data_dir = tmp_path / "data"
    ts_df = pd.DataFrame(
        [
            # CT 2024: Hartford (clean) + Windsor 0900387000 (excluded in purge_rate)
            {
                "eavs_row_id": "2024|CT|0900337000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD TOWN",
                "regist_tot": 60_000.0,
                "turnout_tot": 45_000.0,
                "remov_tot": 6_000.0,
                "prov_tot": 20.0,
                "prov_rej": 4.0,
            },
            {
                "eavs_row_id": "2024|CT|0900387000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900387000",
                "Jurisdiction_Name": "WINDSOR TOWN",
                "regist_tot": 10_509.0,
                "turnout_tot": 16_945.0,
                "remov_tot": 4_134.0,
                "prov_tot": 0.0,
                "prov_rej": 0.0,
            },
            # VT 2024 (shifted -> statewide_at_large) & VT 2022 (clean -> county)
            {
                "eavs_row_id": "2024|VT|5000764300",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "regist_tot": 10_000.0,
                "turnout_tot": 7_500.0,
                "remov_tot": 900.0,
            },
            {
                "eavs_row_id": "2022|VT|5000764300",
                "Year": 2022,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "regist_tot": 10_000.0,
                "turnout_tot": 6_000.0,
                "remov_tot": 800.0,
            },
        ]
    )
    bridge_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024|CT|0900337000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900337000",
                "Jurisdiction_Name": "HARTFORD TOWN",
                "canonical_geo_id": "0900337000",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|CT|0900387000",
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": "0900387000",
                "Jurisdiction_Name": "WINDSOR TOWN",
                "canonical_geo_id": "0900387000",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2024|VT|5000764300",
                "Year": 2024,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "canonical_geo_id": "5000764300",
                "county_fips_2022": "50007",
                "county_fips_2020": "50007",
                "geo_resolution": "municipality_single_county",
            },
            {
                "eavs_row_id": "2022|VT|5000764300",
                "Year": 2022,
                "State_Abbr": "VT",
                "FIPSCode": "5000764300",
                "Jurisdiction_Name": "SHELBURNE",
                "canonical_geo_id": "5000764300",
                "county_fips_2022": "50007",
                "county_fips_2020": "50007",
                "geo_resolution": "municipality_single_county",
            },
        ]
    )
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(bridge_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    ext = data_dir / "external" / "companions_local"
    # Stage CD118 & CD119 county crosswalks (pbw has NO cd_geoid_118/119; only BEF cd120_geoid!)
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "congress": c,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "cd_geoid": "0901",
                    "county_vap_share_in_cd": 0.50,
                    "vap20": 70_000.0,
                    "is_split_county": True,
                }
                for c in (118, 119)
            ]
            + [
                {
                    "congress": c,
                    "State_Abbr": "VT",
                    "county_fips_2022": "50007",
                    "cd_geoid": "5000",
                    "county_vap_share_in_cd": 1.0,
                    "vap20": 100_000.0,
                    "is_split_county": False,
                }
                for c in (118, 119)
            ]
        ),
        ext / "crosswalks" / "county_to_cd_vap_weights.parquet",
        source_urls=["https://example.test/cw"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "CT",
                    "block_geoid_2020": "090030001001001",
                    "cd120_geoid": "0901",
                },
                {
                    "State_Abbr": "CT",
                    "block_geoid_2020": "090030002001001",
                    "cd120_geoid": "0901",
                },
            ]
        ),
        ext / "crosswalks" / "census_rdo_2027_bef_cd120_sld26.parquet",
        source_urls=["https://example.test/bef"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "precinct_id_canonical": "2024:CT:09110:064-HARTFORD",
                    "is_geographic_precinct": True,
                    "qa_status": "PASS",
                    "votes_geographic_only": 45_000.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                    "weight_basis": "precinct_block_vap_nlcd_2020",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "precinct_id_canonical": "2024:CT:09110:164-WINDSOR",
                    "is_geographic_precinct": True,
                    "qa_status": "PASS",
                    "votes_geographic_only": 16_945.0,
                    "votes_non_geo_quarantined": 0.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                    "weight_basis": "precinct_block_vap_nlcd_2020",
                },
            ]
        ),
        ext / "precinct_crosswalk_2024" / "state=CT.parquet",
        source_urls=["https://example.test/pcw"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "precinct_id_canonical": "2024:CT:09110:064-HARTFORD",
                    "block_geoid_2020": "090030001001001",
                    "block_vap_2020": 60_000.0,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "CT",
                    "county_fips_2022": "09110",
                    "precinct_id_canonical": "2024:CT:09110:164-WINDSOR",
                    "block_geoid_2020": "090030002001001",
                    "block_vap_2020": 15_000.0,
                    "block_to_precinct_weight": 1.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": "omb_1997_census_2020_pl94",
                },
            ]
        ),
        ext / "precinct_block_weights_2024" / "state=CT.parquet",
        source_urls=["https://example.test/pbw"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        m8 = pd.read_parquet(
            build_mart_8_cd_rollups_cvr_forensics(data_dir, verify_odcs=True)["parquet_path"]
        )
    mart8_fw = [w for w in caught if issubclass(w.category, FutureWarning)]
    assert mart8_fw == [], (
        f"Unexpected FutureWarning in mart_8: {[str(w.message) for w in mart8_fw]}"
    )

    idx = m8.set_index(["Year", "congress", "cd_geoid", "metric_name"])
    # Active CD119 (2024) propagated from BEF cd120_geoid -> vcu_town grain!
    ct_purge = idx.loc[(2024, 119, "0901", "purge_rate")]
    assert str(ct_purge["cd_aggregation_grain"]) == "vcu_town"
    assert bool(ct_purge["is_active_congress_boundary"]) is True
    # Windsor (0900387000) excluded from purge_rate -> only Hartford 6,000 / 60,000 = 0.10!
    assert float(ct_purge["cd_denom_weighted_est"]) == pytest.approx(60_000.0)
    assert float(ct_purge["cd_metric_weighted_est"]) == pytest.approx(0.10)

    # Verified-zero provisional town Windsor (0/0) kept as observed -> exact_share == 1.0!
    ct_prov = idx.loc[(2024, 119, "0901", "provisional_rejection_rate")]
    assert float(ct_prov["exact_share"]) == pytest.approx(1.0)
    assert float(ct_prov["manski_bound_width"]) == pytest.approx(0.0)
    assert float(ct_prov["cd_metric_point_safe"]) == pytest.approx(4.0 / 20.0)

    # VT 2024 shifted year routes via statewide_at_large; VT 2022 stays county!
    vt24 = idx.loc[(2024, 119, "5000", "turnout_rate_registered")]
    assert str(vt24["cd_aggregation_grain"]) == "statewide_at_large"
    assert str(vt24["weight_basis"]) == "statewide_at_large"
    assert float(vt24["exact_share"]) == pytest.approx(1.0)
    assert float(vt24["cd_metric_point_safe"]) == pytest.approx(0.75)

    vt22 = idx.loc[(2022, 118, "5000", "turnout_rate_registered")]
    assert str(vt22["cd_aggregation_grain"]) == "county"
    assert float(vt22["cd_metric_point_safe"]) == pytest.approx(0.60)
