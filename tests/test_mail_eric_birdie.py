"""Unit, contract, disclosure, hygiene, and live-artifact tests for Wave 7-E.

Covers:
1. Pure 8-dep Tier C companion loaders & ODCS v3.2.0 specs:
   - ``companions.state_admin.usps_rto_routing``
   - ``companions.state_admin.mail_rejections_multistate``
   - ``companions.state_admin.eric_exit_panel``
2. Fail-closed validators (FIPS/Pacific ^00, monotonic USPS survival, TX SB 1 k >= 11 primary &
   complementary suppression, ERIC-exit status/geo bounds, PII column guards).
3. Repository hygiene (zero em-dashes, zero en-dashes, zero host home paths in Wave 7-E files).
4. Optional verification of live Wave 7-E harvest artifacts when present via ``EAVS_W7E_OUT_DIR``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from companions.common import write_parquet_with_receipt
from companions.state_admin import (
    eric_exit_panel as eric_mod,
)
from companions.state_admin import (
    mail_rejections_multistate as mail_mod,
)
from companions.state_admin import (
    usps_rto_routing as usps_mod,
)

PROJ_ROOT = Path(__file__).resolve().parents[1]

W7E_OWNED_FILES: tuple[Path, ...] = (
    PROJ_ROOT / "companions/state_admin/usps_rto_routing.py",
    PROJ_ROOT / "companions/state_admin/mail_rejections_multistate.py",
    PROJ_ROOT / "companions/state_admin/eric_exit_panel.py",
    PROJ_ROOT / "kits/voter_panel_partner_kit/state_schema_presets.py",
    PROJ_ROOT / "kits/voter_panel_partner_kit/splink_linkage.py",
    PROJ_ROOT / "kits/voter_panel_partner_kit/export_partner_churn.py",
    PROJ_ROOT / "kits/voter_panel_partner_kit/README.md",
    PROJ_ROOT / "kits/voter_panel_partner_kit/tests/test_reggie_splink_upgrade.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/__init__.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/common.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/build_usps_rto_routing.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/build_mail_rejections_multistate.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/build_eric_exit_panel.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/build_birdie_rescue_oracle.py",
    PROJ_ROOT / "scripts/dreams/mail_eric_birdie/run_all.py",
    PROJ_ROOT / "tests/test_mail_eric_birdie.py",
)


def _sample_usps_frames() -> dict[str, pd.DataFrame]:
    df_3d = pd.DataFrame(
        {
            "origin_zip3": ["283", "283"],
            "dest_zip3": ["283", "276"],
            "pri_service_standard": [2, 2],
            "fcm_service_standard": [2, 3],
            "pfc_service_standard": [1, 2],
            "mkt_service_standard": [4, 4],
            "per_service_standard": [3, 3],
            "pkg_service_standard": [4, 4],
            "gal_service_standard": [2, 3],
            "gah_service_standard": [2, 3],
            "is_same_zip3": [True, False],
            "effective_date": ["2026-11-01", "2026-11-01"],
        }
    )
    df_fast = pd.DataFrame(
        {
            "zip5": ["28301", "28607"],
            "zip3": ["283", "286"],
            "primary_county_fips_2022": ["37051", "37189"],
            "state_abbr": ["NC", "NC"],
            "zip_lat": [35.05, 36.21],
            "zip_lon": [-78.88, -81.67],
            "zip_centroid_source": ["census_2026_zcta5", "census_2026_zcta5"],
            "processing_locale_key": ["V10001", "V10002"],
            "processing_fdb_id": ["1001", "1002"],
            "processing_nass_code": ["283", "286"],
            "processing_facility_name": ["FAYETTEVILLE LPC", "GREENSBORO RPDC"],
            "processing_facility_type": ["Mail Process", "Network Facilities"],
            "processing_facility_subtype": [
                "Local Processing Center (LPC)",
                "Regional Processing and Distribution Center (RPDC)",
            ],
            "processing_facility_tier": ["LPC", "RPDC"],
            "processing_facility_city": ["FAYETTEVILLE", "GREENSBORO"],
            "processing_facility_state": ["NC", "NC"],
            "processing_facility_zip5": ["28302", "27495"],
            "processing_lat": [35.06, 36.08],
            "processing_lon": [-78.89, -79.82],
            "processing_label": ["SCF FAYETTEVILLE NC 283", "RPDC GREENSBORO NC 274"],
            "distance_to_processing_miles": [1.2, 104.5],
            "is_rto_gt50mi_corridor": [False, True],
            "is_cross_state_processing": [False, False],
            "ddu_locale_key": ["D10001", "D10002"],
            "ddu_facility_subtype": ["Main Post Office", "Sorting and Delivery Center (SDC)"],
            "is_sdc_delivery_unit": [False, True],
        }
    )
    df_cnty = pd.DataFrame(
        {
            "county_fips_2022": ["37051", "37189"],
            "State_Abbr": ["NC", "NC"],
            "county_name": ["Cumberland County", "Watauga County"],
            "is_ct_planning_region": [False, False],
            "zip5_count_mapped": [15, 8],
            "res_weighted_dist_to_hub_miles": [8.4, 98.2],
            "max_zip_dist_to_hub_miles": [21.0, 112.0],
            "min_zip_dist_to_hub_miles": [1.2, 85.0],
            "rto_gt50mi_res_share": [0.0, 1.0],
            "is_rto_gt50mi_majority_county": [False, True],
            "is_rto_gt50mi_any_corridor_county": [False, True],
            "cross_state_processing_res_share": [0.0, 0.0],
            "rpdc_served_res_share": [0.0, 1.0],
            "lpc_served_res_share": [1.0, 0.0],
            "sdc_delivery_res_share": [0.0, 0.45],
            "primary_processing_facility_name": ["FAYETTEVILLE LPC", "GREENSBORO RPDC"],
            "primary_processing_facility_state": ["NC", "NC"],
            "primary_processing_facility_tier": ["LPC", "RPDC"],
            "fcm_local_same_zip3_days": [2.0, 3.0],
            "fcm_instate_inbound_mean_days": [2.5, 3.4],
            "fcm_instate_inbound_max_days": [3.0, 4.0],
            "fcm_instate_inbound_gt3d_share": [0.0, 0.4],
            "fcm_national_inbound_mean_days": [4.1, 4.6],
            "imb_probe_sampling_stratum": ["metro_le25mi__rpdc_lpc", "rto_gt50mi__rpdc_lpc"],
            "rto_postmark_lag_risk_tier": ["low", "critical"],
        }
    )
    df_var = pd.DataFrame(
        {
            "fiscal_year": [2026, 2026],
            "fiscal_quarter": [4, 4],
            "quarter_code": ["fy2026-q4", "fy2026-q4"],
            "delivery_window_start": ["2026-07-01", "2026-07-01"],
            "delivery_window_end": ["2026-09-30", "2026-09-30"],
            "geo_level": ["national", "district"],
            "area_name": ["Nation", "Atlantic Area"],
            "district_name": ["Nation", "North Carolina"],
            "two_day_within_1d_pct": [96.2, 96.0],
            "two_day_within_2d_pct": [98.0, 97.9],
            "two_day_within_3d_pct": [98.7, 98.6],
            "two_day_beyond_3d_tail_pct": [1.3, 1.4],
            "three_to_five_day_within_1d_pct": [95.0, 94.3],
            "three_to_five_day_within_2d_pct": [97.4, 97.0],
            "three_to_five_day_within_3d_pct": [98.4, 98.1],
            "three_to_five_day_beyond_3d_tail_pct": [1.6, 1.9],
            "oig_unbarcoded_excl_pct": [40.1, 40.1],
            "oig_caveat_report_id": ["24-143-R25", "24-143-R25"],
            "source_pdf_filename": [
                "fy2026-q4-single-piece-first-class-mail-service-variance.pdf",
                "fy2026-q4-single-piece-first-class-mail-service-variance.pdf",
            ],
        }
    )
    return {
        "usps_3d_base_service_standards_202611": df_3d,
        "usps_fast_facility_routing_2026": df_fast,
        "usps_rto_county_exposure_2026": df_cnty,
        "usps_district_tail_variance_fy21_fy26": df_var,
    }


def _sample_mail_frames() -> dict[str, pd.DataFrame]:
    df_ucs = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["PA"],
            "county_fips_2022": ["42003"],
            "county_name": ["Allegheny"],
            "geoid": ["42003000010"],
            "precinct_id": ["000010"],
            "precinct_name": ["Aleppo"],
            "maj_race": ["White"],
            "votes_cast": [1128.0],
            "voter_reg": [1363.0],
            "ballots_cast": [1144.0],
            "pv_rej_count": [16.0],
            "rej_pct": [1.4],
            "rej_binned": ["Middle 3rd"],
            "tot_cvap": [1550.0],
            "voter_tnt_pct": [82.76],
            "voter_tnt_cvap_pct": [72.77],
            "white_pct": [98.0],
            "black_pct": [0.0],
            "hisp_pct": [0.0],
            "api_pct": [0.0],
            "native_pct": [0.0],
            "data_license": ["CC-BY-NC-4.0"],
            "source_file": ["full_2024.tab"],
        }
    )
    df_wa = pd.DataFrame(
        {
            "Year": [2020],
            "election_label": ["General Nov 3 2020"],
            "State_Abbr": ["WA"],
            "county_fips_2022": ["53033"],
            "county_name": ["King"],
            "name_race_category": ["White Surname"],
            "total_votes": [1000],
            "rejected_total": [12],
            "sig_mismatch_rej": [8],
            "too_late_rej": [4],
            "primary_no_party": [0],
            "rejected_rate": [0.012],
            "sig_mismatch_rate": [0.008],
            "too_late_rate": [0.004],
            "spanish_surname_flag": [0],
            "white_surname_flag": [1],
            "asian_surname_flag": [0],
            "black_surname_flag": [0],
            "data_license": ["CC0-1.0"],
        }
    )
    df_street = pd.DataFrame(
        {
            "Year": [2022],
            "State_Abbr": ["AZ"],
            "turnout_total": [2500000.0],
            "absmail_total": [1900000.0],
            "pct_absmail": [76.0],
            "sigrej_count": [3100.0],
            "sigrej_pct": [0.163],
            "nosig_count": [900.0],
            "primchange_2020_flag": [float("nan")],
            "all_cures_policy_flag": [1.0],
            "data_license": ["CC0-1.0"],
        }
    )
    df_tx = pd.DataFrame(
        {
            "Year": [2022, 2022, 2022],
            "State_Abbr": ["TX", "TX", "TX"],
            "county_fips_2022": ["48201", "48201", "48201"],
            "county_name": ["HARRIS", "HARRIS", "HARRIS"],
            "election_label": ["2022 PRIMARY", "2022 PRIMARY", "2022 PRIMARY"],
            "record_stage": ["ballot_rejected", "ballot_rejected", "ballot_rejected"],
            "reject_category": [
                "Incorrect or Missing Number",
                "Received Late",
                "No Signature",
            ],
            "reject_reason": [
                "INCORRECT OR MISSING SSN / TDL",
                "BALLOT RECEIVED AFTER DEADLINE",
                "SIGNATURES DO NOT MATCH",
            ],
            "record_count": pd.Series([120, pd.NA, pd.NA], dtype="Int64"),
            "county_stage_total": pd.Series([135, 135, 135], dtype="Int64"),
            "share_of_stage_total": [120 / 135, float("nan"), float("nan")],
            "is_k11_suppressed": [False, True, True],
            "suppression_reason": ["none", "k11_suppressed", "k11_suppressed"],
            "data_license": ["CC0-1.0", "CC0-1.0", "CC0-1.0"],
        }
    )
    df_live = pd.DataFrame(
        {
            "State_Abbr": ["WI", "MD", "AZ", "OR"],
            "Year": [2026, 2026, 2026, 2024],
            "election_label": ["2026 General", "2026 General", "2026 Primary", "2024 General"],
            "geo_level": ["county", "county", "county", "state_daily_cumulative"],
            "county_fips_2022": ["55025", "24031", "04013", None],
            "geo_id": ["55025", "24031", "04013", "OR"],
            "geo_name": ["DANE COUNTY", "MONTGOMERY", "MARICOPA", "OREGON STATEWIDE"],
            "report_date": ["2026-11-04", "2026-12-01", None, "2024-11-05"],
            "party_group": ["ALL", "ALL", "ALL", "ALL"],
            "ballots_requested": pd.Series([10000, pd.NA, 500000, pd.NA], dtype="Int64"),
            "ballots_sent": pd.Series([9900, 120000, 500000, pd.NA], dtype="Int64"),
            "ballots_returned": pd.Series([9100, 108000, 320000, 2137613], dtype="Int64"),
            "ballots_accepted": pd.Series([pd.NA, 107200, pd.NA, pd.NA], dtype="Int64"),
            "in_person_absentee": pd.Series([4200, pd.NA, pd.NA, pd.NA], dtype="Int64"),
            "return_rate": [0.919, 0.9, 0.64, 0.694],
            "acceptance_rate": [float("nan"), 0.9926, float("nan"), float("nan")],
            "source_feed": [
                "wi_wec_2026_county",
                "md_sbe_2026_gg26",
                "az_maricopa_arcgis_ev_returns",
                "or_socrata_rxzj_n3di",
            ],
        }
    )
    return {
        "ucs_7county_precinct_rejections": df_ucs,
        "wa_signature_late_rejections": df_wa,
        "street_50state_sigrej_2010_2022": df_street,
        "tx_sb1_mail_rejections_county": df_tx,
        "wi_md_or_az_mail_returns_2024_2026": df_live,
    }


def _sample_eric_frames() -> dict[str, pd.DataFrame]:
    df_panel = pd.DataFrame(
        {
            "State_Abbr": ["FL", "VA", "MD"],
            "geo_level": ["county", "state", "state"],
            "county_fips_2022": ["12086", None, None],
            "geo_name": ["MIAMI-DADE", "VIRGINIA STATEWIDE", "MARYLAND STATEWIDE"],
            "Year": [2024, 2025, 2025],
            "Month": pd.Series([1, pd.NA, 12], dtype="Int64"),
            "period_granularity": ["monthly", "annual_sep_aug", "monthly"],
            "period_start_date": ["2024-01-01", "2024-09-01", "2025-12-01"],
            "period_end_date": ["2024-01-31", "2025-08-31", "2025-12-31"],
            "eric_treatment_group": ["eric_exit_2023", "eric_exit_2023", "eric_active_control"],
            "eric_membership_status": ["ex_eric", "ex_eric", "active_eric"],
            "eric_exit_date": ["2023-03-06", "2023-05-11", None],
            "post_eric_exit_flag": [True, True, False],
            "active_registered": pd.Series([pd.NA, pd.NA, 4200000], dtype="Int64"),
            "inactive_registered": pd.Series([pd.NA, pd.NA, pd.NA], dtype="Int64"),
            "total_registered": pd.Series([pd.NA, 6304140, pd.NA], dtype="Int64"),
            "new_registrations": pd.Series([1200, 366494, 20020], dtype="Int64"),
            "eric_report_new_registrations": pd.Series([pd.NA, pd.NA, 4643], dtype="Int64"),
            "avr_registrations": pd.Series([pd.NA, pd.NA, pd.NA], dtype="Int64"),
            "address_changes": pd.Series([pd.NA, pd.NA, pd.NA], dtype="Int64"),
            "removed_active": pd.Series([900, pd.NA, pd.NA], dtype="Int64"),
            "removed_inactive": pd.Series([150, pd.NA, pd.NA], dtype="Int64"),
            "removed_total": pd.Series([1050, 340427, 40841], dtype="Int64"),
            "removed_deceased": pd.Series([pd.NA, 60139, 3927], dtype="Int64"),
            "removed_felony": pd.Series([pd.NA, 6873, 3], dtype="Int64"),
            "removed_mental": pd.Series([pd.NA, 754, 2], dtype="Int64"),
            "removed_noncitizen": pd.Series([pd.NA, 4531, pd.NA], dtype="Int64"),
            "removed_moved_oos": pd.Series([pd.NA, pd.NA, 1572], dtype="Int64"),
            "removed_nvra_mail_verif": pd.Series([pd.NA, 221072, 25068], dtype="Int64"),
            "removed_duplicate": pd.Series([pd.NA, pd.NA, 67], dtype="Int64"),
            "removed_voter_request": pd.Series([pd.NA, pd.NA, 173], dtype="Int64"),
            "removed_other": pd.Series([pd.NA, pd.NA, 42], dtype="Int64"),
            "marked_inactive": pd.Series([pd.NA, 45411, pd.NA], dtype="Int64"),
            "source_artifact": ["fl_2024.xlsx", "va_2025.pdf", "MSR-2025_12.pdf"],
        }
    )
    df_dori = pd.DataFrame(
        {
            "State_Abbr": ["FL", "MD"],
            "Year": [2024, 2024],
            "online_reg": [1, 1],
            "edr": [0, 1],
            "prereg": [1, 1],
            "portability": [1, 1],
            "deadline_days": [29.0, 0.0],
            "avr": [0, 1],
            "opt_out_avr": [0, 0],
            "eric_member": [0, 1],
            "ord_deadline": [2.0, 5.0],
            "fdori": [-0.3, 1.2],
            "odori": [4.0, 8.0],
            "data_license": ["CC0-1.0", "CC0-1.0"],
        }
    )
    df_rct = pd.DataFrame(
        {
            "State_Abbr": ["NV", "NV"],
            "stratum_name": ["statewide", "statewide"],
            "treatment_arm": ["control", "treatment"],
            "eligible_n": [10000, 90000],
            "registered_n": [1100, 11700],
            "registration_rate": [0.11, 0.13],
            "turnout_n": [700, 7400],
            "turnout_rate_all": [0.07, 0.082222],
            "turnout_among_registered_n": [700, 7400],
            "turnout_among_registered_rate": [0.636364, 0.632479],
            "dem_registered_n": [450, 4800],
            "rep_registered_n": [420, 4500],
            "other_registered_n": [230, 2400],
            "rep_two_party_reg_share": [0.482759, 0.483871],
            "is_k11_suppressed": [False, False],
            "data_license": ["CC0-1.0", "CC0-1.0"],
        }
    )
    return {
        "eric_exit_multistate_panel_2009_2026": df_panel,
        "jansa_dori_2004_2024": df_dori,
        "mcdonald_eric_ebu_rct_summary": df_rct,
    }


def test_usps_rto_ingest_and_odcs_parity(tmp_path: Path) -> None:
    src = tmp_path / "src_usps"
    frames = _sample_usps_frames()
    grains = {
        "usps_3d_base_service_standards_202611": "public_facility",
        "usps_fast_facility_routing_2026": "public_facility",
        "usps_rto_county_exposure_2026": "voter_aggregate",
        "usps_district_tail_variance_fy21_fy26": "public_facility",
    }
    for name, df in frames.items():
        write_parquet_with_receipt(
            df,
            src / usps_mod.TABLE_FILENAMES[name],
            source_urls=["test://usps"],
            entity_grain=grains[name],
            tier="C",
        )
    res = usps_mod.ingest_usps_rto_routing(src, data_dir=tmp_path / "data", emit_odcs=True)
    assert set(res.artifacts.keys()) == set(usps_mod.DATASET_SPECS.keys())
    assert len(res.odcs_contracts) == 4
    assert all(p.is_file() for p in res.odcs_contracts.values())


def test_usps_validators_fail_closed() -> None:
    frames = _sample_usps_frames()
    bad_cnty = frames["usps_rto_county_exposure_2026"].copy()
    bad_cnty.loc[0, "county_fips_2022"] = "00010"
    with pytest.raises(ValueError, match="Pacific"):
        usps_mod.validate_rto_county_exposure_frame(bad_cnty)

    bad_var = frames["usps_district_tail_variance_fy21_fy26"].copy()
    bad_var.loc[0, "two_day_within_1d_pct"] = 99.0
    bad_var.loc[0, "two_day_within_2d_pct"] = 95.0
    with pytest.raises(ValueError, match="Monotonic survival"):
        usps_mod.validate_district_tail_variance_frame(bad_var)


def test_mail_rejections_ingest_and_tx_k11_fail_closed(tmp_path: Path) -> None:
    src = tmp_path / "src_mail"
    frames = _sample_mail_frames()
    for name, df in frames.items():
        write_parquet_with_receipt(
            df,
            src / mail_mod.TABLE_FILENAMES[name],
            source_urls=["test://mail"],
            entity_grain="voter_aggregate",
            tier="C",
        )
    res = mail_mod.ingest_mail_rejections_multistate(
        src, data_dir=tmp_path / "data", emit_odcs=True
    )
    assert set(res.artifacts.keys()) == set(mail_mod.DATASET_SPECS.keys())
    assert len(res.odcs_contracts) == 5

    # Fail closed on unsuppressed k < 11 cell in TX SB 1
    bad_tx = frames["tx_sb1_mail_rejections_county"].copy()
    bad_tx.loc[1, "record_count"] = 5
    bad_tx.loc[1, "is_k11_suppressed"] = False
    bad_tx.loc[1, "suppression_reason"] = "none"
    with pytest.raises(ValueError, match="disclosure audit failed"):
        mail_mod.validate_tx_sb1_frame(bad_tx)

    # Fail closed on single-cell complementary subtraction leak
    bad_comp = frames["tx_sb1_mail_rejections_county"].copy()
    bad_comp.loc[1, "record_count"] = 12
    bad_comp.loc[1, "is_k11_suppressed"] = False
    bad_comp.loc[1, "suppression_reason"] = "none"
    with pytest.raises(ValueError, match="single_cell_stratum_leaks"):
        mail_mod.validate_tx_sb1_frame(bad_comp)


def test_eric_exit_ingest_and_fail_closed(tmp_path: Path) -> None:
    src = tmp_path / "src_eric"
    frames = _sample_eric_frames()
    for name, df in frames.items():
        write_parquet_with_receipt(
            df,
            src / eric_mod.TABLE_FILENAMES[name],
            source_urls=["test://eric"],
            entity_grain="voter_aggregate",
            tier="C",
        )
    res = eric_mod.ingest_eric_exit_panel(src, data_dir=tmp_path / "data", emit_odcs=True)
    assert set(res.artifacts.keys()) == set(eric_mod.DATASET_SPECS.keys())
    assert len(res.odcs_contracts) == 3

    bad_panel = frames["eric_exit_multistate_panel_2009_2026"].copy()
    bad_panel.loc[1, "county_fips_2022"] = "51001"
    with pytest.raises(ValueError, match="State-level rows"):
        eric_mod.validate_eric_exit_panel_frame(bad_panel)

    bad_rct = frames["mcdonald_eric_ebu_rct_summary"].copy()
    bad_rct.loc[0, "eligible_n"] = 7
    with pytest.raises(ValueError, match="Unsuppressed eligible_n"):
        eric_mod.validate_mcdonald_rct_frame(bad_rct)


def test_wave7e_hygiene_zero_em_en_dashes_and_zero_host_paths() -> None:
    """Zero Unicode em/en-dashes and zero host home paths in all Wave 7-E committed files."""
    home_markers = ("/" + "Users" + "/", "/" + "home" + "/")
    violations: list[str] = []
    for path in W7E_OWNED_FILES:
        assert path.is_file(), f"Missing owned Wave 7-E file: {path}"
        txt = path.read_text(encoding="utf-8")
        rel = path.relative_to(PROJ_ROOT).as_posix()
        if "\u2014" in txt:
            violations.append(f"{rel}: contains Unicode em-dash")
        if "\u2013" in txt:
            violations.append(f"{rel}: contains Unicode en-dash")
        if any(m in txt for m in home_markers):
            violations.append(f"{rel}: contains host home path")
    assert not violations, "Wave 7-E hygiene violations:\n" + "\n".join(violations)


@pytest.mark.skipif(
    not os.environ.get("EAVS_W7E_OUT_DIR"),
    reason="Set EAVS_W7E_OUT_DIR to validate live Wave 7-E harvest Parquets and receipts.",
)
def test_live_wave7e_harvest_artifacts_and_receipts(tmp_path: Path) -> None:
    """Validate all 12 loader-governed live Parquets, receipts, oracle JSON, and build receipt."""
    live_dir = Path(os.environ["EAVS_W7E_OUT_DIR"]).resolve()
    assert live_dir.is_dir()

    usps_res = usps_mod.ingest_usps_rto_routing(
        live_dir, data_dir=tmp_path / "stage_usps", verify_receipts=True, emit_odcs=True
    )
    assert usps_res.row_counts["usps_3d_base_service_standards_202611"] > 800_000
    assert usps_res.row_counts["usps_fast_facility_routing_2026"] > 35_000
    assert usps_res.row_counts["usps_rto_county_exposure_2026"] >= 3_144
    assert usps_res.row_counts["usps_district_tail_variance_fy21_fy26"] >= 250

    mail_res = mail_mod.ingest_mail_rejections_multistate(
        live_dir, data_dir=tmp_path / "stage_mail", verify_receipts=True, emit_odcs=True
    )
    assert mail_res.row_counts["ucs_7county_precinct_rejections"] > 20_000
    assert mail_res.row_counts["wa_signature_late_rejections"] > 20_000
    assert mail_res.row_counts["street_50state_sigrej_2010_2022"] >= 180
    assert mail_res.row_counts["tx_sb1_mail_rejections_county"] > 2_000
    assert mail_res.row_counts["wi_md_or_az_mail_returns_2024_2026"] > 4_000

    eric_res = eric_mod.ingest_eric_exit_panel(
        live_dir, data_dir=tmp_path / "stage_eric", verify_receipts=True, emit_odcs=True
    )
    assert eric_res.row_counts["eric_exit_multistate_panel_2009_2026"] > 10_000
    assert eric_res.row_counts["jansa_dori_2004_2024"] >= 500
    assert eric_res.row_counts["mcdonald_eric_ebu_rct_summary"] >= 12

    # Check oracle JSON + build receipt + every .sha256.json for zero host paths & zero dashes
    home_markers = ("/" + "Users" + "/", "/" + "home" + "/")
    for json_path in sorted(live_dir.glob("*.json")):
        raw_txt = json_path.read_text(encoding="utf-8")
        assert "\u2014" not in raw_txt and "\u2013" not in raw_txt, f"Dash in {json_path.name}"
        assert not any(m in raw_txt for m in home_markers), f"Path in {json_path.name}"

    oracle = json.loads((live_dir / "w7e_birdie_rescue_oracle.json").read_text(encoding="utf-8"))
    assert oracle["zero_true_race_prior_leakage"] is True
    assert oracle["pii_and_disk_safety"]["raw_files_retained"] == 0
    assert oracle["honest_scientific_verdict"]["verdict"] in {"RESCUED_PASS", "STILL_KILLED"}

    receipt = json.loads(
        (live_dir / "w7e_mail_eric_birdie_receipt.json").read_text(encoding="utf-8")
    )
    assert receipt["artifact_count"] == 14
    assert receipt["disk_free_remaining_gib"] >= 21.5
