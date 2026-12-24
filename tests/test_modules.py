"""Tests for untapped EAVS domain modules (PR-6a + PR-6b)."""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eavs.fips import assign_eavs_row_id
from eavs.io import extract_value
import eavs.modules as modules_mod
from eavs.modules import (
    build_all_modules,
    build_jurisdiction_transparency_scorecard,
    build_state_transparency_scorecard,
)
from eavs.modules import main as modules_main
from eavs.policy_survey import ERIC_DERIVED_COLUMNS
from eavs.provenance import (
    LIST_MAINTENANCE_METHODOLOGY_NOTE,
    UOCAVA_QUARANTINE_REASON,
    UPSTREAM_ERRATA_COLUMNS,
    UPSTREAM_ERRATA_PATH,
    collect_manifest_files,
    load_upstream_errata,
    write_build_manifest,
)
from eavs.sentinels import (
    CORE_RATE_COLUMNS,
    clean_sentinels_and_summarize,
)
import eavs.state_topic_metrics as topic_metrics_mod
from eavs.state_topic_metrics import (
    CONFIRMATION_NOTICE_REASON_COLUMNS,
    CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS,
    CONFRSN_SPECS,
    DROPBOX_STATE_RATIO_COLUMNS,
    EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS,
    MAIL_CURING_STATE_RATIO_COLUMNS,
    SDR_STATE_RATIO_COLUMNS,
    UOCAVA_STATE_RATIO_COLUMNS,
    compute_all_state_topic_ratios,
    compute_confirmation_notice_metrics,
    compute_confirmation_notice_reason_shares,
    compute_confirmation_notice_state_ratios,
    compute_dropbox_metrics,
    compute_dropbox_state_ratios,
    compute_equipment_and_pollworker_metrics,
    compute_equipment_pollworker_state_ratios,
    compute_mail_curing_metrics,
    compute_mail_curing_state_ratios,
    compute_sdr_metrics,
    compute_sdr_state_ratios,
    compute_uocava_metrics,
    compute_uocava_state_ratios,
    detect_uocava_cross_item_anomalies,
    detect_uocava_structural_quarantine,
)


def _uocava_row(
    state_full: str,
    state_abbr: str,
    year: int,
    jname: str,
    fips: str,
    **overrides: object,
) -> dict[str, object]:
    base: dict[str, object] = {
        "eavs_row_id": f"{year}|{state_abbr}|{fips}|{jname}|1",
        "State_Full": state_full,
        "State_Abbr": state_abbr,
        "Year": year,
        "FIPSCode": fips,
        "Jurisdiction_Name": jname,
        "regist_tot": 10_000.0,
        "turnout_tot": 7_000.0,
        "mail_trans_tot": 1_000.0,
        "mail_ret": 900.0,
        "turnout_mail": 850.0,
        "trans_tot": 100.0,
        "retrn_tot": 80.0,
        "count_tot": 75.0,
        "rej_tot": 5.0,
        "rej_late_tot": 3.0,
        "rej_sign_tot": 1.0,
        "rej_postmark_tot": 1.0,
        "rej_oth_tot": 0.0,
        "fpca_tot": 120.0,
        "fpca_rej_tot": 6.0,
        "fwab_rec_tot": 4.0,
        "fwab_count_tot": 4.0,
        "fwab_rej_tot": 0.0,
    }
    base.update(overrides)
    return base


def test_uocava_structural_quarantine_catches_al2024_and_preserves_healthy_states() -> None:
    ts = pd.DataFrame(
        [
            # AL 2024: 2/2 (100% >= 50%) have trans_tot == mail_trans_tot > 0 & retrn_tot NA.
            _uocava_row(
                "ALABAMA",
                "AL",
                2024,
                "AUTAUGA",
                "0100100000",
                mail_trans_tot=2_000.0,
                trans_tot=2_000.0,
                retrn_tot=np.nan,
                count_tot=1_500.0,
                rej_tot=20.0,
                fpca_tot=50.0,
                fpca_rej_tot=2.0,
            ),
            _uocava_row(
                "ALABAMA",
                "AL",
                2024,
                "BALDWIN",
                "0100300000",
                mail_trans_tot=8_000.0,
                trans_tot=8_000.0,
                retrn_tot=np.nan,
                count_tot=6_000.0,
                rej_tot=80.0,
                fpca_tot=200.0,
                fpca_rej_tot=4.0,
            ),
            # AL 2022: healthy reporting -> must NOT be quarantined.
            _uocava_row(
                "ALABAMA",
                "AL",
                2022,
                "AUTAUGA",
                "0100100000",
                mail_trans_tot=1_500.0,
                trans_tot=100.0,
                retrn_tot=80.0,
                count_tot=76.0,
                rej_tot=4.0,
            ),
            # CA 2024: 1 of 3 (33% < 50%) matches pattern -> must NOT trigger state quarantine.
            _uocava_row(
                "CALIFORNIA",
                "CA",
                2024,
                "COUNTY_A",
                "0600100000",
                mail_trans_tot=500.0,
                trans_tot=500.0,
                retrn_tot=np.nan,
                count_tot=np.nan,
                rej_tot=np.nan,
                regist_tot=1_000.0,
                turnout_tot=700.0,
            ),
            _uocava_row(
                "CALIFORNIA",
                "CA",
                2024,
                "COUNTY_B",
                "0600300000",
                mail_trans_tot=50_000.0,
                trans_tot=500.0,
                retrn_tot=400.0,
                count_tot=380.0,
                rej_tot=20.0,
                regist_tot=50_000.0,
                turnout_tot=35_000.0,
            ),
            _uocava_row(
                "CALIFORNIA",
                "CA",
                2024,
                "COUNTY_C",
                "0600500000",
                mail_trans_tot=50_000.0,
                trans_tot=500.0,
                retrn_tot=400.0,
                count_tot=380.0,
                rej_tot=20.0,
                regist_tot=50_000.0,
                turnout_tot=35_000.0,
            ),
        ]
    )

    q = detect_uocava_structural_quarantine(ts).set_index(["State_Abbr", "Year"])
    assert bool(q.loc[("AL", 2024), "uocava_structural_quarantine_flag"]) is True
    assert q.loc[("AL", 2024), "uocava_quarantine_reason"] == UOCAVA_QUARANTINE_REASON
    assert q.loc[("AL", 2024), "uocava_eq_mail_missing_retrn_share"] == pytest.approx(1.0)
    assert bool(q.loc[("AL", 2022), "uocava_structural_quarantine_flag"]) is False
    assert pd.isna(q.loc[("AL", 2022), "uocava_quarantine_reason"])
    assert bool(q.loc[("CA", 2024), "uocava_structural_quarantine_flag"]) is False

    state_df, _ = compute_uocava_metrics(ts, years=(2022, 2024))
    by_sy = state_df.set_index(["State_Abbr", "Year"])

    # Quarantined AL 2024 keeps *_raw for auditability, nulls *_clean & all derived rates.
    al24 = by_sy.loc[("AL", 2024)]
    assert bool(al24["uocava_structural_quarantine_flag"]) is True
    assert al24["trans_tot_raw"] == pytest.approx(10_000.0)
    assert al24["count_tot_raw"] == pytest.approx(7_500.0)
    assert pd.isna(al24["trans_tot_clean"])
    assert pd.isna(al24["count_tot_clean"])
    assert pd.isna(al24["rej_tot_clean"])
    for rate_col in (
        "uocava_return_rate",
        "uocava_count_rate",
        "uocava_rejection_rate",
        "uocava_late_rejection_share",
        "uocava_signature_rejection_share",
        "fpca_rejection_rate",
    ):
        assert pd.isna(al24[rate_col])

    # Healthy AL 2022 keeps clean sums and exact rates.
    al22 = by_sy.loc[("AL", 2022)]
    assert bool(al22["uocava_structural_quarantine_flag"]) is False
    assert al22["trans_tot_clean"] == pytest.approx(100.0)
    assert al22["uocava_return_rate"] == pytest.approx(0.80)
    assert al22["uocava_count_rate"] == pytest.approx(76.0 / 80.0)
    assert al22["uocava_rejection_rate"] == pytest.approx(4.0 / 80.0)
    assert al22["fpca_rejection_rate"] == pytest.approx(6.0 / 120.0)
    # fwab_rej_tot is active in 2022, masked (-66) in 2024.
    assert al22["fwab_rej_tot_raw"] == pytest.approx(0.0)
    assert pd.isna(by_sy.loc[("CA", 2024), "fwab_rej_tot_raw"])


def test_uocava_valid_skip_exemption_and_cross_item_anomalies() -> None:
    ts = pd.DataFrame(
        [
            # VT 2022: small town with trans_tot=0 & -77 valid skip must NOT drop voter-base cov!
            _uocava_row(
                "VERMONT",
                "VT",
                2022,
                "LARGE_TOWN",
                "5000700001",
                regist_tot=6_000.0,
                turnout_tot=4_000.0,
                trans_tot=50.0,
                retrn_tot=40.0,
                count_tot=38.0,
                rej_tot=2.0,
                rej_late_tot=2.0,
                rej_sign_tot=0.0,
                rej_postmark_tot=0.0,
                rej_oth_tot=0.0,
            ),
            _uocava_row(
                "VERMONT",
                "VT",
                2022,
                "ZERO_TRANS_TOWN",
                "5000700002",
                regist_tot=4_000.0,
                turnout_tot=3_000.0,
                trans_tot=0.0,
                retrn_tot=-77.0,
                count_tot=-77.0,
                rej_tot=-77.0,
                rej_late_tot=-77.0,
                rej_sign_tot=-77.0,
                rej_postmark_tot=-77.0,
                rej_oth_tot=-77.0,
            ),
            # TX 2024: Harris County cross-item contradiction rej_late_tot=585 > rej_tot=359,
            # plus a county with count_tot > retrn_tot and retrn_tot > trans_tot.
            _uocava_row(
                "TEXAS",
                "TX",
                2024,
                "HARRIS COUNTY",
                "4820100000",
                trans_tot=5_000.0,
                retrn_tot=3_000.0,
                count_tot=2_600.0,
                rej_tot=359.0,
                rej_late_tot=585.0,
                rej_sign_tot=20.0,
                rej_postmark_tot=0.0,
                rej_oth_tot=10.0,
            ),
            _uocava_row(
                "TEXAS",
                "TX",
                2024,
                "CONFLICT COUNTY",
                "4800100000",
                trans_tot=10.0,
                retrn_tot=15.0,
                count_tot=18.0,
                rej_tot=20.0,
                rej_late_tot=5.0,
                rej_sign_tot=10.0,
                rej_postmark_tot=6.0,
                rej_oth_tot=4.0,
            ),
        ]
    )

    state_df, anomalies = compute_uocava_metrics(ts, years=(2022, 2024))
    by_sy = state_df.set_index(["State_Abbr", "Year"])

    # VT 2022 achieves 100% voter-base coverage via -77 / trans_tot==0 exemption!
    vt22 = by_sy.loc[("VT", 2022)]
    assert vt22["uocava_return_rate_coverage_share"] == pytest.approx(1.0)
    assert vt22["uocava_count_rate_coverage_share"] == pytest.approx(1.0)
    assert vt22["uocava_rejection_rate_coverage_share"] == pytest.approx(1.0)
    assert vt22["uocava_return_rate"] == pytest.approx(40.0 / 50.0)
    assert vt22["uocava_count_rate"] == pytest.approx(38.0 / 40.0)
    assert vt22["uocava_rejection_rate"] == pytest.approx(2.0 / 40.0)

    # Harris TX caught for rej_late_gt_rej_tot and rej_subitems_sum_gt_rej_tot.
    harris = anomalies[anomalies["Jurisdiction_Name"] == "HARRIS COUNTY"]
    assert set(harris["anomaly_type"]) == {
        "rej_late_gt_rej_tot",
        "rej_subitems_sum_gt_rej_tot",
    }
    late_row = harris[harris["anomaly_type"] == "rej_late_gt_rej_tot"].iloc[0]
    assert late_row["subitem_value"] == pytest.approx(585.0)
    assert late_row["total_value"] == pytest.approx(359.0)
    assert late_row["eavs_row_id"] == "2024|TX|4820100000|HARRIS COUNTY|1"

    conflict = anomalies[anomalies["Jurisdiction_Name"] == "CONFLICT COUNTY"]
    assert {
        "rej_subitems_sum_gt_rej_tot",
        "count_gt_retrn_tot",
        "rej_gt_retrn_tot",
        "retrn_gt_trans_tot",
    }.issubset(set(conflict["anomaly_type"]))

    tx24 = by_sy.loc[("TX", 2024)]
    assert int(tx24["uocava_cross_item_anomaly_count"]) == len(anomalies)
    assert int(tx24["uocava_cross_item_anomaly_jurisdictions"]) == 2
    assert int(vt22["uocava_cross_item_anomaly_count"]) == 0
    assert detect_uocava_cross_item_anomalies(pd.DataFrame()).empty


def test_detect_uocava_cross_item_anomalies_fpca_fwab_and_cycle_mask() -> None:
    ts = pd.DataFrame(
        [
            # 2020: FPCA rej > tot AND FWAB count + rej > rec (active fwab_rej_tot cycle).
            {
                "eavs_row_id": "2020|OH|3914300000|SANDUSKY COUNTY|1",
                "Year": 2020,
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "FIPSCode": "3914300000",
                "Jurisdiction_Name": "SANDUSKY COUNTY",
                "fpca_tot": 2.0,
                "fpca_rej_tot": 4.0,
                "fwab_rec_tot": 5.0,
                "fwab_count_tot": 3.0,
                "fwab_rej_tot": 4.0,
            },
            # 2022: FWAB count > rec and FWAB rej > rec (active fwab_rej_tot cycle).
            {
                "eavs_row_id": "2022|NY|3611900000|WESTCHESTER COUNTY|1",
                "Year": 2022,
                "State_Full": "NEW YORK",
                "State_Abbr": "NY",
                "FIPSCode": "3611900000",
                "Jurisdiction_Name": "WESTCHESTER COUNTY",
                "fpca_tot": 10.0,
                "fpca_rej_tot": 1.0,
                "fwab_rec_tot": 2.0,
                "fwab_count_tot": 7.0,
                "fwab_rej_tot": 7.0,
            },
            # 2018 & 2024: fwab_rej_tot is -66 (not asked) -> stray raw value must NOT fire!
            {
                "eavs_row_id": "2018|ME|2300100000|TEST TOWN|1",
                "Year": 2018,
                "State_Full": "MAINE",
                "State_Abbr": "ME",
                "FIPSCode": "2300100000",
                "Jurisdiction_Name": "TEST TOWN",
                "fpca_tot": 5.0,
                "fpca_rej_tot": 0.0,
                "fwab_rec_tot": 1.0,
                "fwab_count_tot": 1.0,
                "fwab_rej_tot": 9.0,
            },
            {
                "eavs_row_id": "2024|IN|1806300000|HENDRICKS COUNTY|1",
                "Year": 2024,
                "State_Full": "INDIANA",
                "State_Abbr": "IN",
                "FIPSCode": "1806300000",
                "Jurisdiction_Name": "HENDRICKS COUNTY",
                "fpca_tot": 5.0,
                "fpca_rej_tot": 0.0,
                "fwab_rec_tot": 0.0,
                "fwab_count_tot": 4.0,
                "fwab_rej_tot": 9.0,
            },
        ]
    )
    anoms = detect_uocava_cross_item_anomalies(ts)
    by_j = {
        name: set(grp["anomaly_type"].tolist()) for name, grp in anoms.groupby("Jurisdiction_Name")
    }
    assert by_j["SANDUSKY COUNTY"] == {"fpca_rej_gt_fpca_tot", "fwab_count_plus_rej_gt_fwab_rec"}
    assert by_j["WESTCHESTER COUNTY"] == {
        "fwab_count_gt_fwab_rec",
        "fwab_rej_gt_fwab_rec",
        "fwab_count_plus_rej_gt_fwab_rec",
    }
    assert "TEST TOWN" not in by_j
    # 2024 HENDRICKS fires fwab_count_gt_fwab_rec, NOT the -66-masked fwab_rej_* checks!
    assert by_j["HENDRICKS COUNTY"] == {"fwab_count_gt_fwab_rec"}

    # Defensive check: minimal frame without Year column still works without KeyError.
    no_year = pd.DataFrame([{"Jurisdiction_Name": "MINIMAL", "fpca_tot": 1.0, "fpca_rej_tot": 3.0}])
    min_anoms = detect_uocava_cross_item_anomalies(no_year)
    assert min_anoms["anomaly_type"].tolist() == ["fpca_rej_gt_fpca_tot"]


def test_mail_curing_cycle_guards_verified_zero_and_sentinel_distinction() -> None:
    ts = pd.DataFrame(
        [
            # 2022 KY: mail_cure_tot & mail_cure_rej are -66 (masked even if fixture has 0!),
            # while mail_cure_count is active for cured_share_of_returned_mail.
            {
                "State_Full": "KENTUCKY",
                "State_Abbr": "KY",
                "Year": 2022,
                "regist_tot": 50_000.0,
                "turnout_tot": 30_000.0,
                "mail_ret": 5_000.0,
                "turnout_mail": 4_900.0,
                "mail_cure_tot": 0.0,
                "mail_cure_count": 250.0,
                "mail_cure_rej": 0.0,
            },
            # 2024 KY: one reporting county + one verified-zero county (mail_cure_tot=0).
            {
                "State_Full": "KENTUCKY",
                "State_Abbr": "KY",
                "Year": 2024,
                "regist_tot": 60_000.0,
                "turnout_tot": 40_000.0,
                "mail_ret": 4_000.0,
                "turnout_mail": 3_900.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 75.0,
                "mail_cure_rej": 25.0,
            },
            {
                "State_Full": "KENTUCKY",
                "State_Abbr": "KY",
                "Year": 2024,
                "regist_tot": 40_000.0,
                "turnout_tot": 25_000.0,
                "mail_ret": 1_000.0,
                "turnout_mail": 990.0,
                "mail_cure_tot": 0.0,
                "mail_cure_count": 0.0,
                "mail_cure_rej": 0.0,
            },
            # 2024 NH: statutory non-applicability (-88 on tot, -77 on sub-items).
            {
                "State_Full": "NEW HAMPSHIRE",
                "State_Abbr": "NH",
                "Year": 2024,
                "regist_tot": 30_000.0,
                "turnout_tot": 20_000.0,
                "mail_ret": 2_000.0,
                "turnout_mail": 1_950.0,
                "mail_cure_tot": -88.0,
                "mail_cure_count": -77.0,
                "mail_cure_rej": -77.0,
            },
            # 2024 NY: data not available (-99).
            {
                "State_Full": "NEW YORK",
                "State_Abbr": "NY",
                "Year": 2024,
                "regist_tot": 30_000.0,
                "turnout_tot": 20_000.0,
                "mail_ret": 2_000.0,
                "turnout_mail": 1_950.0,
                "mail_cure_tot": -99.0,
                "mail_cure_count": -99.0,
                "mail_cure_rej": -99.0,
            },
        ]
    )

    out = compute_mail_curing_metrics(ts, years=(2022, 2024)).set_index(["State_Abbr", "Year"])

    ky22 = out.loc[("KY", 2022)]
    assert pd.isna(ky22["mail_cure_tot"])
    assert pd.isna(ky22["mail_cure_rej"])
    assert pd.isna(ky22["mail_cure_success_rate"])
    assert pd.isna(ky22["mail_cure_rejection_rate"])
    assert ky22["cured_share_of_returned_mail"] == pytest.approx(250.0 / 5_000.0)

    ky24 = out.loc[("KY", 2024)]
    assert ky24["mail_cure_success_rate_coverage_share"] == pytest.approx(1.0)
    assert ky24["mail_cure_success_rate"] == pytest.approx(0.75)
    assert ky24["mail_cure_rejection_rate"] == pytest.approx(0.25)
    assert ky24["cured_share_of_returned_mail"] == pytest.approx(75.0 / 5_000.0)

    nh24 = out.loc[("NH", 2024)]
    assert pd.isna(nh24["mail_cure_success_rate"])
    assert nh24["mail_cure_not_applicable_share"] == pytest.approx(1.0)
    assert nh24["mail_cure_not_available_share"] == pytest.approx(0.0)
    assert nh24["mail_cure_success_rate_not_applicable_share"] == pytest.approx(1.0)
    assert nh24["cured_share_of_returned_mail_not_applicable_share"] == pytest.approx(1.0)

    ny24 = out.loc[("NY", 2024)]
    assert pd.isna(ny24["mail_cure_success_rate"])
    assert ny24["mail_cure_not_available_share"] == pytest.approx(1.0)
    assert ny24["mail_cure_not_applicable_share"] == pytest.approx(0.0)
    assert ny24["mail_cure_success_rate_not_available_share"] == pytest.approx(1.0)


def test_dropbox_metrics_cycle_guard_and_density() -> None:
    ts = pd.DataFrame(
        [
            # 2020 must be masked (-66) even if synthetic values are present.
            {
                "State_Full": "OREGON",
                "State_Abbr": "OR",
                "Year": 2020,
                "regist_tot": 1_000_000.0,
                "turnout_tot": 800_000.0,
                "mail_ret": 800_000.0,
                "turnout_mail": 800_000.0,
                "dropbox_tot": 200.0,
                "dropbox_ed_tot": 200.0,
                "dropbox_ev_tot": 200.0,
                "mail_ret_dropbox_tot": 400_000.0,
            },
            # 2024 OR: full reporting -> 50% dropbox return share, 20 dropboxes per 100k registered.
            {
                "State_Full": "OREGON",
                "State_Abbr": "OR",
                "Year": 2024,
                "regist_tot": 1_000_000.0,
                "turnout_tot": 800_000.0,
                "mail_ret": 800_000.0,
                "turnout_mail": 800_000.0,
                "dropbox_tot": 200.0,
                "dropbox_ed_tot": 190.0,
                "dropbox_ev_tot": 180.0,
                "mail_ret_dropbox_tot": 400_000.0,
            },
            # 2024 TX: statutory -88 (no drop boxes) vs -99 tracking.
            {
                "State_Full": "TEXAS",
                "State_Abbr": "TX",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 300_000.0,
                "mail_ret": 20_000.0,
                "turnout_mail": 19_500.0,
                "dropbox_tot": -88.0,
                "dropbox_ed_tot": -88.0,
                "dropbox_ev_tot": -88.0,
                "mail_ret_dropbox_tot": -88.0,
            },
        ]
    )

    out = compute_dropbox_metrics(ts, years=(2020, 2024)).set_index(["State_Abbr", "Year"])
    or20 = out.loc[("OR", 2020)]
    assert pd.isna(or20["dropbox_tot"])
    assert pd.isna(or20["dropbox_mail_return_share"])
    assert pd.isna(or20["dropboxes_per_100k_registered"])

    or24 = out.loc[("OR", 2024)]
    assert or24["dropbox_tot"] == pytest.approx(200.0)
    assert or24["dropbox_ed_tot"] == pytest.approx(190.0)
    assert or24["dropbox_ev_tot"] == pytest.approx(180.0)
    assert or24["mail_ret_dropbox_tot"] == pytest.approx(400_000.0)
    assert or24["dropbox_mail_return_share"] == pytest.approx(0.50)
    assert or24["dropboxes_per_100k_registered"] == pytest.approx(20.0)

    tx24 = out.loc[("TX", 2024)]
    assert pd.isna(tx24["dropbox_mail_return_share"])
    assert tx24["dropbox_mail_return_share_not_applicable_share"] == pytest.approx(1.0)
    assert tx24["dropboxes_per_100k_registered_not_applicable_share"] == pytest.approx(1.0)


def test_every_sentinel_queried_column_across_analytics_modules_is_in_ledger() -> None:
    """Every sentinel-queried column across analytics modules is captured losslessly by cleaning."""
    eavs_dir = Path(__file__).resolve().parents[1] / "eavs"
    target_files = ("aggregate.py", "modules.py", "state_topic_metrics.py")
    queried_by_file: dict[str, set[str]] = {}
    unresolved: list[str] = []

    def _str_literals(node: ast.AST) -> set[str]:
        if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
            out: set[str] = set()
            for elt in node.elts:
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                    out.add(elt.value)
            return out
        return set()

    for fname in target_files:
        tree = ast.parse((eavs_dir / fname).read_text(encoding="utf-8"))
        # Build parent pointers and local tuple-literal bindings.
        parents: dict[ast.AST, ast.AST] = {}
        tuple_vars: dict[str, set[str]] = {}
        for parent in ast.walk(tree):
            for child in ast.iter_child_nodes(parent):
                parents[child] = parent
            if isinstance(parent, ast.Assign):
                lits = _str_literals(parent.value)
                if lits:
                    for tgt in parent.targets:
                        if isinstance(tgt, ast.Name):
                            tuple_vars[tgt.id] = lits

        found: set[str] = set()
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)):
                continue
            if node.func.id not in {"_col_sentinel", "sentinel_series_for_column"}:
                continue
            if len(node.args) < 2:
                unresolved.append(f"{fname}:{node.lineno} missing column arg")
                continue

            arg = node.args[1]
            # 1. Direct string literal column name.
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                found.add(arg.value)
                continue

            # 2. Helper forwarding `col` (`_col_sentinel` -> `sentinel_series_for_column`).
            if isinstance(arg, ast.Name) and arg.id == "col":
                cur: ast.AST | None = node
                in_helper = False
                while cur is not None:
                    if isinstance(cur, ast.FunctionDef) and cur.name == "_col_sentinel":
                        in_helper = True
                        break
                    cur = parents.get(cur)
                if in_helper:
                    continue

            # 3. Comprehension / loop variable bound to literal tuple or spec table.
            if isinstance(arg, ast.Name):
                resolved_var = False
                cur = node
                while cur is not None:
                    if isinstance(cur, (ast.DictComp, ast.ListComp, ast.SetComp, ast.GeneratorExp)):
                        for gen in cur.generators:
                            if isinstance(gen.target, ast.Name) and gen.target.id == arg.id:
                                if lits := _str_literals(gen.iter):
                                    found.update(lits)
                                    resolved_var = True
                                elif isinstance(gen.iter, ast.Name) and gen.iter.id in tuple_vars:
                                    found.update(tuple_vars[gen.iter.id])
                                    resolved_var = True
                    elif isinstance(cur, ast.FunctionDef):
                        if (
                            fname == "state_topic_metrics.py"
                            and cur.name == "_build_confirmation_notice_reasons"
                            and arg.id in {"src", "c"}
                        ):
                            for _, _, src in CONFRSN_SPECS:
                                if isinstance(src, str):
                                    found.add(src)
                                else:
                                    found.update(src)
                            resolved_var = True
                        elif (
                            fname == "modules.py"
                            and cur.name == "build_jurisdiction_transparency_scorecard"
                            and arg.id == "var"
                        ):
                            found.update(CORE_RATE_COLUMNS)
                            resolved_var = True
                    if resolved_var:
                        break
                    cur = parents.get(cur)
                if resolved_var:
                    continue

            unresolved.append(f"{fname}:{node.lineno} unresolved arg {ast.dump(arg)}")

        assert found, f"Expected to discover sentinel-queried columns in eavs/{fname}"
        queried_by_file[fname] = found

    assert not unresolved, f"Unresolved sentinel_series_for_column call(s): {unresolved}"
    all_queried = set().union(*queried_by_file.values())
    assert {
        "turnout_ed",
        "turnout_ev",
        "fpca_tot",
        "confrsn_undeliv",
        "confrsn_oth1",
        "mail_ret",
        "mail_rej_tot",
    }.issubset(all_queried)

    # Lossless single-pass matrix captures EVERY queried column plus unlisted columns.
    row_data: dict[str, object] = {
        "eavs_row_id": "2024|AL|0100100000|AUTAUGA|1",
        "Year": 2024,
        "State_Abbr": "AL",
        "FIPSCode": "0100100000",
        "Jurisdiction_Name": "AUTAUGA",
        "unlisted_future_col": -99,
    }
    for col in sorted(all_queried):
        row_data[col] = -99
    raw_df = pd.DataFrame([row_data])
    cleaned, _, _, sent_matrix = clean_sentinels_and_summarize(raw_df)
    missing = sorted((all_queried | {"unlisted_future_col"}) - set(sent_matrix.columns))
    assert not missing, f"Columns missed by lossless wide sentinel matrix: {missing}"
    for col in sorted(all_queried):
        assert pd.isna(cleaned.loc[0, col])
        assert int(sent_matrix.loc[0, col]) == -99
        assert sent_matrix[col].dtype == pd.ArrowDtype(pa.int8())


def test_uocava_maine_statewide_unit_publishes_while_il2022_and_nan_77_stay_suppressed() -> None:
    ts = pd.DataFrame(
        [
            # ME 2024: dedicated statewide UOCAVA-ME unit + municipal rows with trans_tot=-99.
            _uocava_row(
                "MAINE",
                "ME",
                2024,
                "UOCAVA-ME",
                "00023",
                regist_tot=-99.0,
                turnout_tot=6_589.0,
                trans_tot=6_745.0,
                retrn_tot=6_321.0,
                count_tot=6_309.0,
                rej_tot=12.0,
                rej_late_tot=10.0,
                rej_sign_tot=2.0,
                rej_postmark_tot=0.0,
                rej_oth_tot=0.0,
                fpca_tot=7_000.0,
                fpca_rej_tot=70.0,
            ),
            _uocava_row(
                "MAINE",
                "ME",
                2024,
                "PORTLAND",
                "2300560545",
                regist_tot=50_000.0,
                turnout_tot=40_000.0,
                trans_tot=-99.0,
                retrn_tot=-99.0,
                count_tot=-99.0,
                rej_tot=-99.0,
                rej_late_tot=-99.0,
                rej_sign_tot=-99.0,
                rej_postmark_tot=-99.0,
                rej_oth_tot=-99.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-99.0,
            ),
            # ME 2020: 2-digit FIPS "23", regist_tot=-88, turnout_tot=-88 on UOCAVA-ME.
            _uocava_row(
                "MAINE",
                "ME",
                2020,
                "UOCAVA-ME",
                "23",
                regist_tot=-88.0,
                turnout_tot=-88.0,
                trans_tot=6_421.0,
                retrn_tot=5_701.0,
                count_tot=5_674.0,
                rej_tot=27.0,
                rej_late_tot=20.0,
                rej_sign_tot=7.0,
                rej_postmark_tot=0.0,
                rej_oth_tot=0.0,
            ),
            _uocava_row(
                "MAINE",
                "ME",
                2020,
                "PORTLAND",
                "2300560545",
                regist_tot=48_000.0,
                turnout_tot=38_000.0,
                trans_tot=-88.0,
                retrn_tot=-88.0,
                count_tot=-88.0,
                rej_tot=-88.0,
            ),
            # IL 2022: genuine partial reporting (only 50% voter-base covered) MUST stay suppressed.
            _uocava_row(
                "ILLINOIS",
                "IL",
                2022,
                "COOK COUNTY",
                "1703100000",
                regist_tot=500_000.0,
                turnout_tot=300_000.0,
                trans_tot=1_000.0,
                retrn_tot=800.0,
                count_tot=780.0,
                rej_tot=20.0,
            ),
            _uocava_row(
                "ILLINOIS",
                "IL",
                2022,
                "CHICAGO CITY",
                "1714000000",
                regist_tot=500_000.0,
                turnout_tot=300_000.0,
                trans_tot=-99.0,
                retrn_tot=-99.0,
                count_tot=-99.0,
                rej_tot=-99.0,
            ),
            # P1-4 fail-closed on NaN + -77: (trans=-99, retrn=-77) and
            # (trans=2, retrn=-77, count=-77) must NOT receive verified_zero=True.
            _uocava_row(
                "NEVADA",
                "NV",
                2022,
                "REPORTING_COUNTY",
                "3200300000",
                regist_tot=50_000.0,
                turnout_tot=30_000.0,
                trans_tot=100.0,
                retrn_tot=80.0,
                count_tot=75.0,
                rej_tot=5.0,
            ),
            _uocava_row(
                "NEVADA",
                "NV",
                2022,
                "MISSING_TRANS_WITH_77",
                "3203100000",
                regist_tot=30_000.0,
                turnout_tot=20_000.0,
                trans_tot=-99.0,
                retrn_tot=-77.0,
                count_tot=-77.0,
                rej_tot=-77.0,
            ),
            _uocava_row(
                "NEVADA",
                "NV",
                2022,
                "POS_TRANS_WITH_77_RETRN",
                "3200100000",
                regist_tot=20_000.0,
                turnout_tot=10_000.0,
                trans_tot=2.0,
                retrn_tot=-77.0,
                count_tot=-77.0,
                rej_tot=-77.0,
            ),
            # P2-3: fwab_rej_tot is -66 in 2018 (must be masked even if 0 present).
            _uocava_row(
                "MAINE",
                "ME",
                2018,
                "UOCAVA-ME",
                "00023",
                fwab_rej_tot=0.0,
            ),
        ]
    )

    state_df, _ = compute_uocava_metrics(ts, years=(2018, 2020, 2022, 2024))
    by_sy = state_df.set_index(["State_Abbr", "Year"])

    # ME 2020 and ME 2024 publish cleanly with 100% effective coverage.
    me24 = by_sy.loc[("ME", 2024)]
    assert me24["uocava_return_rate"] == pytest.approx(6_321.0 / 6_745.0)
    assert me24["uocava_count_rate"] == pytest.approx(6_309.0 / 6_321.0)
    assert me24["uocava_rejection_rate"] == pytest.approx(12.0 / 6_321.0)
    assert me24["fpca_rejection_rate"] == pytest.approx(70.0 / 7_000.0)
    assert me24["uocava_return_rate_coverage_share"] == pytest.approx(1.0)

    me20 = by_sy.loc[("ME", 2020)]
    assert me20["uocava_return_rate"] == pytest.approx(5_701.0 / 6_421.0)
    assert me20["uocava_count_rate"] == pytest.approx(5_674.0 / 5_701.0)

    # IL 2022 stays suppressed (50% < 80%).
    il22 = by_sy.loc[("IL", 2022)]
    assert il22["uocava_return_rate_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(il22["uocava_return_rate"])

    # NV 2022 stays suppressed (50% voter-base coverage; neither -99/-77 nor trans=2/-77 exempted).
    nv22 = by_sy.loc[("NV", 2022)]
    assert nv22["uocava_return_rate_voter_base_coverage_share"] == pytest.approx(0.50)
    assert nv22["uocava_count_rate_voter_base_coverage_share"] == pytest.approx(0.50)
    assert nv22["uocava_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.50)
    assert pd.isna(nv22["uocava_return_rate"])
    assert pd.isna(nv22["uocava_count_rate"])

    # P2-3: fwab_rej_tot masked in 2018.
    assert pd.isna(by_sy.loc[("ME", 2018), "fwab_rej_tot_raw"])


def test_per_state_year_fallback_weight_and_cleaned_arrow_ledger_parity() -> None:
    """P0-1 + P1-1: per-state-year fallback weights (AL/MS missing mail_ret) & Arrow parity."""
    raw = pd.DataFrame(
        [
            # CA 2024: has mail_ret > 0 and active curing + dropboxes + UOCAVA.
            {
                **_uocava_row(
                    "CALIFORNIA",
                    "CA",
                    2024,
                    "ALAMEDA",
                    "0600100000",
                    regist_tot=100_000.0,
                    turnout_tot=70_000.0,
                    mail_ret=50_000.0,
                    turnout_mail=49_000.0,
                ),
                "mail_cure_tot": 200.0,
                "mail_cure_count": 150.0,
                "mail_cure_rej": 50.0,
                "dropbox_tot": 40.0,
                "dropbox_ed_tot": 40.0,
                "dropbox_ev_tot": 35.0,
                "mail_ret_dropbox_tot": 10_000.0,
            },
            # AL 2024: mail_ret is -99 (all missing), regist_tot > 0, mail_cure_tot=-88 / -77.
            # Per-state-year fallback must use regist_tot so AL gets 1.0 not_applicable_share!
            {
                **_uocava_row(
                    "ALABAMA",
                    "AL",
                    2024,
                    "AUTAUGA",
                    "0100100000",
                    regist_tot=40_000.0,
                    turnout_tot=25_000.0,
                    mail_trans_tot=2_000.0,
                    mail_ret=-99.0,
                    turnout_mail=-99.0,
                    trans_tot=2_000.0,
                    retrn_tot=-99.0,
                    count_tot=-99.0,
                    rej_tot=-99.0,
                ),
                "mail_cure_tot": -88.0,
                "mail_cure_count": -77.0,
                "mail_cure_rej": -77.0,
                "dropbox_tot": -88.0,
                "dropbox_ed_tot": -88.0,
                "dropbox_ev_tot": -88.0,
                "mail_ret_dropbox_tot": -88.0,
            },
            # MS 2024: mail_ret=-99, regist_tot > 0, mail_cure_tot=-99 -> 1.0 not_available.
            {
                **_uocava_row(
                    "MISSISSIPPI",
                    "MS",
                    2024,
                    "HINDS",
                    "2804900000",
                    regist_tot=80_000.0,
                    turnout_tot=50_000.0,
                    mail_ret=-99.0,
                    turnout_mail=-99.0,
                    trans_tot=0.0,
                    retrn_tot=-77.0,
                    count_tot=-77.0,
                    rej_tot=-77.0,
                ),
                "mail_cure_tot": -99.0,
                "mail_cure_count": -99.0,
                "mail_cure_rej": -99.0,
                "dropbox_tot": -88.0,
                "dropbox_ed_tot": -88.0,
                "dropbox_ev_tot": -88.0,
                "mail_ret_dropbox_tot": -88.0,
            },
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)
    # Convert to Arrow dtypes to mimic cleaned timeseries.parquet exactly.
    arrow_raw = raw.copy()
    for col in arrow_raw.columns:
        if pd.api.types.is_float_dtype(arrow_raw[col].dtype):
            arrow_raw[col] = arrow_raw[col].astype(pd.ArrowDtype(pa.float64()))
        elif pd.api.types.is_integer_dtype(arrow_raw[col].dtype):
            arrow_raw[col] = arrow_raw[col].astype(pd.ArrowDtype(pa.int64()))
        else:
            arrow_raw[col] = arrow_raw[col].astype(pd.ArrowDtype(pa.string()))

    cleaned, _, _, ledger = clean_sentinels_and_summarize(arrow_raw)

    # Raw vs cleaned-Arrow + ledger must have ZERO drift across all PR-6a modules!
    u_raw, ua_raw = compute_uocava_metrics(raw, years=(2024,))
    u_cln, ua_cln = compute_uocava_metrics(cleaned, sentinels=ledger, years=(2024,))
    pd.testing.assert_frame_equal(u_raw, u_cln, check_dtype=False)
    pd.testing.assert_frame_equal(ua_raw, ua_cln, check_dtype=False)

    mc_raw = compute_mail_curing_metrics(raw, years=(2024,))
    mc_cln = compute_mail_curing_metrics(cleaned, sentinels=ledger, years=(2024,))
    pd.testing.assert_frame_equal(mc_raw, mc_cln, check_dtype=False)

    # Per-state-year fallback ensures AL gets 1.0 not_applicable and MS gets 1.0 not_available!
    mc_by_st = mc_cln.set_index("State_Abbr")
    assert mc_by_st.loc["AL", "mail_cure_not_applicable_share"] == pytest.approx(1.0)
    assert mc_by_st.loc["AL", "mail_cure_success_rate_not_applicable_share"] == pytest.approx(1.0)
    assert mc_by_st.loc["AL", "cured_share_of_returned_mail_not_applicable_share"] == pytest.approx(
        1.0
    )
    assert mc_by_st.loc["MS", "mail_cure_not_available_share"] == pytest.approx(1.0)
    assert mc_by_st.loc["MS", "mail_cure_success_rate_not_available_share"] == pytest.approx(1.0)

    db_raw = compute_dropbox_metrics(raw, years=(2024,))
    db_cln = compute_dropbox_metrics(cleaned, sentinels=ledger, years=(2024,))
    pd.testing.assert_frame_equal(db_raw, db_cln, check_dtype=False)
    assert db_cln.set_index("State_Abbr").loc[
        "AL", "dropbox_mail_return_share_not_applicable_share"
    ] == pytest.approx(1.0)


def test_confirmation_notices_rates_cycle_guards_and_huber_methodology_note() -> None:
    assert "Huber" in LIST_MAINTENANCE_METHODOLOGY_NOTE
    assert "10.1126/sciadv.abe4498" in LIST_MAINTENANCE_METHODOLOGY_NOTE
    assert "Stewart" in LIST_MAINTENANCE_METHODOLOGY_NOTE

    ts = pd.DataFrame(
        [
            {
                "State_Full": "GEORGIA",
                "State_Abbr": "GA",
                "Year": 2022,
                "regist_tot": 1_000_000.0,
                "regist_actv": 900_000.0,
                "turnout_tot": 600_000.0,
                "confnotc_tot": 100_000.0,
                "confnotc_unret": 60_000.0,
                "confnotc_udeliv": 10_000.0,
                "confnotc_nochange": 5_000.0,
                "confnotc_update": 1_000.0,
                "confnotc_invalid": 500.0,
                "confrsn_moved": 50_000.0,
            },
            {
                "State_Full": "GEORGIA",
                "State_Abbr": "GA",
                "Year": 2024,
                "regist_tot": 1_000_000.0,
                "regist_actv": 920_000.0,
                "turnout_tot": 700_000.0,
                "confnotc_tot": 200_000.0,
                "confnotc_unret": 120_000.0,
                "confnotc_udeliv": 20_000.0,
                "confnotc_nochange": 10_000.0,
                "confnotc_update": 30_000.0,
                "confnotc_invalid": 2_000.0,
                "confrsn_moved": 80_000.0,
                "confrsn_novote": 40_000.0,
                "confrsn_undeliv": 20_000.0,
                "confrsn_routine": 10_000.0,
                "confrsn_duplicate": 5_000.0,
                "confrsn_oth1": 3_000.0,
                "confrsn_oth2": 2_000.0,
            },
            # ND 2024: regist_tot=-88, turnout_tot>0 -> per-state-year fallback yields 1.0 -88!
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2024,
                "regist_tot": -88.0,
                "regist_actv": -88.0,
                "turnout_tot": 371_974.0,
                "confnotc_tot": -88.0,
                "confnotc_unret": -77.0,
                "confnotc_udeliv": -77.0,
                "confnotc_nochange": -77.0,
                "confnotc_update": -77.0,
                "confnotc_invalid": -77.0,
            },
        ]
    )

    notices, reasons = compute_confirmation_notice_metrics(ts, years=(2022, 2024))
    assert notices.attrs["methodology_note"] == LIST_MAINTENANCE_METHODOLOGY_NOTE
    assert reasons.attrs["methodology_note"] == LIST_MAINTENANCE_METHODOLOGY_NOTE
    # Slim notices_state drops all 60+ sparse 2024-only confrsn_* wide columns while always
    # attaching the 7 audited ERIC timeline columns even when policy_survey=None.
    assert not [c for c in notices.columns if c.startswith("confrsn_")]
    assert set(ERIC_DERIVED_COLUMNS).issubset(set(notices.columns))
    assert len(notices.columns) <= 65

    by_sy = notices.set_index(["State_Abbr", "Year"])

    ga22 = by_sy.loc[("GA", 2022)]
    assert ga22["confnotc_rate_of_registered"] == pytest.approx(0.10)
    assert ga22["confnotc_unreturned_share"] == pytest.approx(0.60)
    assert ga22["confnotc_undeliverable_share"] == pytest.approx(0.10)
    assert ga22["confnotc_nochange_share"] == pytest.approx(0.05)
    assert ga22["active_share_of_registered"] == pytest.approx(0.90)
    assert pd.isna(ga22["confnotc_update"])
    assert pd.isna(ga22["confnotc_update_share"])

    ga24 = by_sy.loc[("GA", 2024)]
    assert ga24["confnotc_rate_of_registered"] == pytest.approx(0.20)
    assert ga24["confnotc_update_share"] == pytest.approx(0.15)

    nd24 = by_sy.loc[("ND", 2024)]
    assert nd24["confnotc_rate_of_registered_not_applicable_share"] == pytest.approx(1.0)
    assert nd24["confnotc_unreturned_share_not_applicable_share"] == pytest.approx(1.0)

    # Long notice_reasons_state emits 12 2024+ reasons only (2022 excluded by -66 cycle guard!).
    assert (reasons["Year"] >= 2024).all()
    assert len(reasons) == 2 * len(CONFRSN_SPECS)  # GA 2024 + ND 2024
    ga24_r = reasons[(reasons["State_Abbr"] == "GA") & (reasons["Year"] == 2024)].set_index(
        "reason_key"
    )
    assert len(ga24_r) == 12
    assert ga24_r.loc["confrsn_moved", "count"] == pytest.approx(80_000.0)
    assert ga24_r.loc["confrsn_moved", "share_of_notices"] == pytest.approx(0.40)
    assert bool(ga24_r.loc["confrsn_moved", "meets_coverage_threshold"]) is True
    assert ga24_r.loc["confrsn_novote", "share_of_notices"] == pytest.approx(0.20)
    assert ga24_r.loc["confrsn_undeliv", "share_of_notices"] == pytest.approx(0.10)
    assert ga24_r.loc["confrsn_routine", "share_of_notices"] == pytest.approx(0.05)
    assert ga24_r.loc["confrsn_duplicate", "share_of_notices"] == pytest.approx(0.025)
    assert ga24_r.loc["confrsn_other", "count"] == pytest.approx(5_000.0)
    assert ga24_r.loc["confrsn_other", "share_of_notices"] == pytest.approx(0.025)

    # Optional policy_survey ERIC join aligns strictly with eavs.policy_survey.ERIC_DERIVED_COLUMNS.
    ps_canonical = pd.DataFrame(
        {
            "Year": [2022, 2024, 2024],
            "State_Abbr": ["GA", "GA", "ND"],
            "eric_member_election_day": [True, True, False],
            "eric_member_intercycle": ["full_cycle_member", "full_cycle_member", "non_member"],
            "eric_membership_spell": [1, 1, pd.NA],
            "eric_join_date": ["2019-06-01", "2019-06-01", pd.NA],
        }
    )
    n_eric, _ = compute_confirmation_notice_metrics(
        ts, policy_survey=ps_canonical, years=(2022, 2024)
    )
    n_eric_sy = n_eric.set_index(["State_Abbr", "Year"])
    assert bool(n_eric_sy.loc[("GA", 2024), "eric_member_election_day"]) is True
    assert n_eric_sy.loc[("GA", 2024), "eric_member_intercycle"] == "full_cycle_member"
    assert int(n_eric_sy.loc[("GA", 2024), "eric_membership_spell"]) == 1
    assert n_eric_sy.loc[("GA", 2024), "eric_join_date"] == "2019-06-01"
    assert bool(n_eric_sy.loc[("ND", 2024), "eric_member_election_day"]) is False

    # Phantom non-canonical ERIC columns must be rejected.
    ps_phantom = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["GA", "ND"],
            "eric_member_audited": [True, False],
            "eric_event_type": ["member", "never_joined"],
        }
    )
    with pytest.raises(ValueError, match="ERIC column"):
        compute_confirmation_notice_metrics(ts, policy_survey=ps_phantom, years=(2024,))

    dup_ps = pd.concat([ps_canonical.iloc[[1]], ps_canonical.iloc[[1]]], ignore_index=True)
    with pytest.raises(ValueError, match="duplicate"):
        compute_confirmation_notice_metrics(ts, policy_survey=dup_ps, years=(2024,))


def test_sdr_metrics_rates_cycle_guard_and_99_vs_88_separation() -> None:
    ts = pd.DataFrame(
        [
            # 2018: sdr_noed is -66 (min_year=2020 guard must null even if 0 present).
            {
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2018,
                "regist_tot": 100_000.0,
                "turnout_tot": 70_000.0,
                "sdr_tot": 5_000.0,
                "sdr_ed": 5_000.0,
                "sdr_noed": 0.0,
            },
            {
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "turnout_tot": 80_000.0,
                "sdr_tot": 8_000.0,
                "sdr_ed": 6_000.0,
                "sdr_noed": 2_000.0,
            },
            {
                "State_Full": "TEXAS",
                "State_Abbr": "TX",
                "Year": 2024,
                "regist_tot": 200_000.0,
                "turnout_tot": 120_000.0,
                "sdr_tot": -88.0,
                "sdr_ed": -77.0,
                "sdr_noed": -77.0,
            },
            {
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2024,
                "regist_tot": 200_000.0,
                "turnout_tot": 150_000.0,
                "sdr_tot": -99.0,
                "sdr_ed": -99.0,
                "sdr_noed": -99.0,
            },
        ]
    )

    out = compute_sdr_metrics(ts, years=(2018, 2024)).set_index(["State_Abbr", "Year"])
    assert pd.isna(out.loc[("WI", 2018), "sdr_noed"])
    assert pd.isna(out.loc[("WI", 2018), "sdr_non_election_day_share"])

    wi = out.loc[("WI", 2024)]
    assert wi["sdr_share_of_turnout"] == pytest.approx(0.10)
    assert wi["sdr_election_day_share"] == pytest.approx(0.75)
    assert wi["sdr_non_election_day_share"] == pytest.approx(0.25)

    tx = out.loc[("TX", 2024)]
    assert pd.isna(tx["sdr_share_of_turnout"])
    assert tx["sdr_not_applicable_share"] == pytest.approx(1.0)
    assert tx["sdr_not_available_share"] == pytest.approx(0.0)
    assert tx["sdr_election_day_share_not_applicable_share"] == pytest.approx(1.0)

    ca = out.loc[("CA", 2024)]
    assert pd.isna(ca["sdr_share_of_turnout"])
    assert ca["sdr_not_available_share"] == pytest.approx(1.0)
    assert ca["sdr_not_applicable_share"] == pytest.approx(0.0)


def test_equipment_and_pollworker_metrics_dre_epb_and_ambiguous_recruit() -> None:
    ts = pd.DataFrame(
        [
            {
                "State_Full": "LOUISIANA",
                "State_Abbr": "LA",
                "Year": 2020,
                "regist_tot": 100_000.0,
                "turnout_tot": 60_000.0,
                "turnout_ed": 40_000.0,
                "turnout_ev": 14_000.0,
                "pworker_tot": 300.0,
                "pworker_ed": 250.0,
                "pworker_ev": 50.0,
                "pworker_new": 60.0,
                "pworker_recruit": "Very difficult",
                "drenovvpat_use": 1,
                "epb_use": 1,
            },
            {
                "State_Full": "LOUISIANA",
                "State_Abbr": "LA",
                "Year": 2024,
                "regist_tot": 60_000.0,
                "turnout_tot": 40_000.0,
                "turnout_ed": 24_000.0,
                "turnout_ev": 12_000.0,
                "pworker_tot": 200.0,
                "pworker_ed": 160.0,
                "pworker_ev": 40.0,
                "pworker_new": 50.0,
                "pworker_recruit": "Somewhat difficult",
                "drenovvpat_use": 1,
                "epb_use": 1,
            },
            {
                "State_Full": "LOUISIANA",
                "State_Abbr": "LA",
                "Year": 2024,
                "regist_tot": 40_000.0,
                "turnout_tot": 20_000.0,
                "turnout_ed": 12_000.0,
                "turnout_ev": 6_000.0,
                "pworker_tot": 100.0,
                "pworker_ed": 80.0,
                "pworker_ev": 20.0,
                "pworker_new": 10.0,
                "pworker_recruit": "Somewhat easy",
                "drenovvpat_use": 1,
                "epb_use": 0,
            },
            {
                "State_Full": "LOUISIANA",
                "State_Abbr": "LA",
                "Year": 2024,
                "regist_tot": 10_000.0,
                "turnout_tot": 5_000.0,
                "turnout_ed": 3_000.0,
                "turnout_ev": 1_500.0,
                "pworker_tot": 25.0,
                "pworker_ed": 20.0,
                "pworker_ev": 5.0,
                "pworker_new": 5.0,
                "pworker_recruit": "Not enough information to answer",
                "drenovvpat_use": 0,
                "epb_use": 0,
            },
            {
                "State_Full": "LOUISIANA",
                "State_Abbr": "LA",
                "Year": 2024,
                "regist_tot": 10_000.0,
                "turnout_tot": 5_000.0,
                "turnout_ed": 3_000.0,
                "turnout_ev": 1_500.0,
                "pworker_tot": 25.0,
                "pworker_ed": 20.0,
                "pworker_ev": 5.0,
                "pworker_new": 5.0,
                "pworker_recruit": "Somewhat difficult; Very difficult",
                "drenovvpat_use": 0,
                "epb_use": 0,
            },
        ]
    )

    out = compute_equipment_and_pollworker_metrics(ts, years=(2020, 2024)).set_index(
        ["State_Abbr", "Year"]
    )
    assert "voters_per_pollworker" not in out.columns
    assert "pworker_recruit_difficult_share" not in out.columns
    la20 = out.loc[("LA", 2020)]
    assert la20["in_person_voters_per_pollworker"] == pytest.approx(54_000.0 / 300.0)
    assert la20["pworker_recruit_response_share"] == pytest.approx(1.0)
    assert la20["pworker_recruit_voter_response_share"] == pytest.approx(1.0)
    assert la20["pworker_recruit_difficult_jurisdiction_share"] == pytest.approx(1.0)
    assert la20["pworker_recruit_difficult_voter_share"] == pytest.approx(1.0)
    assert pd.isna(la20["pworker_new"])
    assert pd.isna(la20["new_pollworker_share"])
    assert pd.isna(la20["epb_jurisdictions"])
    assert pd.isna(la20["epb_voter_share"])
    assert int(la20["paperless_dre_jurisdictions"]) == 1

    la24 = out.loc[("LA", 2024)]
    assert la24["in_person_voters_per_pollworker"] == pytest.approx(63_000.0 / 350.0)
    assert la24["new_pollworker_share"] == pytest.approx(70.0 / 350.0)
    assert int(la24["pworker_recruit_responding_jurisdictions"]) == 2
    assert int(la24["pworker_recruit_ambiguous_count"]) == 1
    # 2/4 = 50% response share < 80% threshold -> both difficulty shares suppressed!
    assert la24["pworker_recruit_response_share"] == pytest.approx(0.50)
    assert la24["pworker_recruit_voter_response_share"] == pytest.approx(100_000.0 / 120_000.0)
    assert pd.isna(la24["pworker_recruit_difficult_jurisdiction_share"])
    assert pd.isna(la24["pworker_recruit_difficult_voter_share"])
    assert int(la24["paperless_dre_jurisdictions"]) == 2
    assert la24["paperless_dre_registered_voters"] == pytest.approx(100_000.0)
    assert la24["paperless_dre_voter_share"] == pytest.approx(100_000.0 / 120_000.0)
    assert int(la24["epb_jurisdictions"]) == 1
    assert la24["epb_voter_share"] == pytest.approx(60_000.0 / 120_000.0)


def test_transparency_scorecards_closed_1_partitions_and_jurisdictions_vs_cells() -> None:
    """P1-5: multi-variable state & jurisdiction scorecards with closed 1.0 share partitions."""
    missingness = pd.DataFrame(
        [
            # HI 2024 across 2 core vars (10 jurisdictions each -> 20 cells, 10 jurisdictions).
            {
                "Year": 2024,
                "State_Abbr": "HI",
                "variable": "turnout_tot",
                "total_jurisdictions": 10,
                "reported": 9,
                "not_available": 1,
                "not_applicable": 0,
                "valid_skip": 0,
                "not_asked": 0,
                "negative_anomaly": 0,
                "blank": 0,
            },
            {
                "Year": 2024,
                "State_Abbr": "HI",
                "variable": "sdr_tot",
                "total_jurisdictions": 10,
                "reported": 4,
                "not_available": 1,
                "not_applicable": 1,
                "valid_skip": 1,
                "not_asked": 2,
                "negative_anomaly": 0,
                "blank": 1,
            },
            # MD 2024: moderate tier (75%), includes blank + negative_anomaly + valid_skip.
            {
                "Year": 2024,
                "State_Abbr": "MD",
                "variable": "turnout_tot",
                "total_jurisdictions": 12,
                "reported": 6,
                "not_available": 1,
                "not_applicable": 2,
                "valid_skip": 2,
                "not_asked": 0,
                "negative_anomaly": 1,
                "blank": 0,
            },
            # NY 2024: low tier (50%).
            {
                "Year": 2024,
                "State_Abbr": "NY",
                "variable": "turnout_tot",
                "total_jurisdictions": 10,
                "reported": 5,
                "not_available": 4,
                "not_applicable": 0,
                "valid_skip": 0,
                "not_asked": 0,
                "negative_anomaly": 0,
                "blank": 1,
            },
            # Non-core variable ignored.
            {
                "Year": 2024,
                "State_Abbr": "HI",
                "variable": "not_a_core_column",
                "total_jurisdictions": 100,
                "reported": 0,
                "not_available": 100,
                "not_applicable": 0,
                "valid_skip": 0,
                "not_asked": 0,
                "negative_anomaly": 0,
                "blank": 0,
            },
        ]
    )
    st_sc = build_state_transparency_scorecard(
        missingness, core_variables=("turnout_tot", "sdr_tot"), years=(2024,)
    ).set_index("State_Abbr")
    assert "total_cells" in st_sc.columns and "jurisdictions" in st_sc.columns
    assert "total_jurisdictions" not in st_sc.columns

    hi = st_sc.loc["HI"]
    assert int(hi["jurisdictions"]) == 10
    assert int(hi["total_cells"]) == 20
    assert int(hi["asked_cells"]) == 18
    assert int(hi["applicable_cells"]) == 16
    assert hi["reported_of_applicable_share"] == pytest.approx(13.0 / 16.0)
    assert hi["completeness_tier"] == "moderate"
    assert st_sc.loc["MD", "completeness_tier"] == "moderate"
    assert st_sc.loc["NY", "completeness_tier"] == "low"

    # Both partitions MUST sum to exactly 1.0 across every state-year with asked/applicable > 0.
    asked_sum = (
        st_sc["reported_share"]
        + st_sc["not_available_share"]
        + st_sc["not_applicable_share"]
        + st_sc["valid_skip_share"]
        + st_sc["blank_and_anomaly_share"]
    )
    appl_sum = (
        st_sc["reported_of_applicable_share"]
        + st_sc["not_available_of_applicable_share"]
        + st_sc["blank_and_anomaly_of_applicable_share"]
    )
    assert np.allclose(asked_sum, 1.0)
    assert np.allclose(appl_sum, 1.0)

    # Jurisdiction scorecard: 6 core vars covering reported, -99, -88, -77, -66, and blank.
    ts = pd.DataFrame(
        {
            "eavs_row_id": ["2024|WI|NA|DUP|1", "2024|WI|NA|DUP|2"],
            "Year": [2024, 2024],
            "State_Full": ["WISCONSIN", "WISCONSIN"],
            "State_Abbr": ["WI", "WI"],
            "FIPSCode": [pd.NA, pd.NA],
            "Jurisdiction_Name": ["DUP", "DUP"],
            "turnout_tot": [100.0, 200.0],
            "sdr_tot": [np.nan, 50.0],
            "mail_cure_tot": [np.nan, np.nan],
            "epb_use": [np.nan, 1.0],
            "dropbox_tot": [np.nan, 5.0],
            "pworker_tot": [np.nan, 20.0],
        }
    )
    sentinels = pd.DataFrame(
        {
            "eavs_row_id": ["2024|WI|NA|DUP|1", "2024|WI|NA|DUP|2"],
            "Year": [2024, 2024],
            "State_Abbr": ["WI", "WI"],
            "FIPSCode": [pd.NA, pd.NA],
            "Jurisdiction_Name": ["DUP", "DUP"],
            "sdr_tot": [-99, pd.NA],
            "mail_cure_tot": [-88, -77],
            "epb_use": [-66, pd.NA],
            "dropbox_tot": [-77, pd.NA],
        }
    )
    j_sc = build_jurisdiction_transparency_scorecard(
        ts,
        sentinels,
        core_variables=(
            "turnout_tot",
            "sdr_tot",
            "mail_cure_tot",
            "epb_use",
            "dropbox_tot",
            "pworker_tot",
        ),
        years=(2024,),
    ).set_index("eavs_row_id")

    r1 = j_sc.loc["2024|WI|NA|DUP|1"]
    assert int(r1["n_asked"]) == 5  # 6 - 1 (-66)
    assert int(r1["n_applicable"]) == 3  # 5 - 1 (-88) - 1 (-77)
    assert int(r1["n_reported"]) == 1
    assert int(r1["n_not_available"]) == 1
    assert int(r1["n_blank"]) == 1  # pworker_tot blank
    assert r1["blank_and_anomaly_share"] == pytest.approx(1.0 / 5.0)
    assert r1["valid_skip_share"] == pytest.approx(1.0 / 5.0)
    assert r1["completeness_tier"] == "low"

    r2 = j_sc.loc["2024|WI|NA|DUP|2"]
    assert r2["reported_of_applicable_share"] == pytest.approx(1.0)
    assert r2["completeness_tier"] == "high"

    j_asked_sum = (
        j_sc["reported_share"]
        + j_sc["not_available_share"]
        + j_sc["not_applicable_share"]
        + j_sc["valid_skip_share"]
        + j_sc["blank_and_anomaly_share"]
    )
    j_appl_sum = (
        j_sc["reported_of_applicable_share"]
        + j_sc["not_available_of_applicable_share"]
        + j_sc["blank_and_anomaly_of_applicable_share"]
    )
    assert np.allclose(j_asked_sum, 1.0)
    assert np.allclose(j_appl_sum, 1.0)


def test_write_build_manifest_deterministic_relative_paths_and_git_guard(tmp_path: Path) -> None:
    inp = tmp_path / "data" / "raw_input.csv"
    inp.parent.mkdir(parents=True, exist_ok=True)
    inp.write_text("a,b\n1,2\n", encoding="utf-8")
    out_pq = tmp_path / "data" / "out_table.parquet"
    pd.DataFrame({"x": [1, 2, 3], "y": ["a", "b", "c"], "z": [0.1, 0.2, 0.3]}).to_parquet(
        out_pq, index=False
    )
    manifest_path = tmp_path / "nested" / "build_manifest.json"
    fixed_ts = "2026-12-18T00:00:00+00:00"

    manifest = write_build_manifest(
        inputs={"raw_eavs": inp},
        outputs={"module_table": out_pq},
        out_path=manifest_path,
        repo_root=tmp_path,
        generated_at=fixed_ts,
    )
    assert manifest_path.is_file()
    loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert loaded == manifest
    assert loaded["schema_version"] == "1.0"
    assert loaded["generated_at_utc"] == fixed_ts
    assert loaded["git_sha"] == "unknown"
    assert "10.1126/sciadv.abe4498" in loaded["methodology_notes"]["list_maintenance"]

    # Paths inside repo_root are recorded as portable POSIX relative paths.
    assert loaded["inputs"][0]["path"] == "data/raw_input.csv"
    assert loaded["inputs"][0]["sha256"] == hashlib.sha256(inp.read_bytes()).hexdigest()
    assert loaded["outputs"][0]["path"] == "data/out_table.parquet"
    assert loaded["outputs"][0]["row_count"] == 3
    assert loaded["outputs"][0]["col_count"] == 3

    # A non-git subdirectory inside the real repo must NOT inherit the ancestor repo's git_sha!
    repo_root = Path(__file__).resolve().parents[1]
    nested_non_git = repo_root / "tests"
    nested_manifest = write_build_manifest(
        inputs={"raw_eavs": inp},
        outputs={"module_table": out_pq},
        out_path=tmp_path / "nested_manifest.json",
        repo_root=nested_non_git,
        generated_at=fixed_ts,
    )
    assert nested_manifest["git_sha"] == "unknown"

    # Real repo root (worktree with .git file or repo with .git dir) resolves 40-hex SHA
    # and portable relative upstream_errata path.
    repo_manifest = write_build_manifest(
        inputs={"raw_eavs": inp},
        outputs={"module_table": out_pq},
        out_path=tmp_path / "repo_manifest.json",
        generated_at=fixed_ts,
    )
    assert len(str(repo_manifest["git_sha"])) == 40
    curated_errata = load_upstream_errata()
    assert repo_manifest["upstream_errata"] == {
        "entry_count": len(curated_errata),
        "path": "eavs/assets/upstream_errata.csv",
        "sha256": hashlib.sha256(UPSTREAM_ERRATA_PATH.read_bytes()).hexdigest(),
        "states": sorted(curated_errata["state_abbr"].astype(str).unique().tolist()),
    }

    with pytest.raises(FileNotFoundError):
        write_build_manifest(
            inputs={"missing": tmp_path / "does_not_exist.csv"},
            outputs={},
            out_path=tmp_path / "bad.json",
        )


def test_load_upstream_errata_curated_asset_and_schema_validation(tmp_path: Path) -> None:
    df = load_upstream_errata()
    assert tuple(df.columns) == UPSTREAM_ERRATA_COLUMNS
    assert len(df) >= 10
    assert df["erratum_id"].is_unique

    by_id = df.set_index("erratum_id")
    for expected_id in (
        "VT_S_TOWN_FIPS_SHIFT",
        "AL_2024_UOCAVA_MAIL_DUPLICATION",
        "KS_2020_JOHNSON_MAIL_RET_ZERO",
        "TX_2022_BELL_PROVISIONAL_ZERO_ARTIFACT",
        "CA_2022_SAN_BERNARDINO_PROVISIONAL_INCOMPLETE",
        "UT_2022_MISSING_REGIST_TOT_INVERSION",
        "AR_2024_MISSING_TURNOUT_CVAP_BIAS",
        "NY_2020_UOCAVA_RETURN_EXCEEDS_ONE",
        "WV_2022_UOCAVA_RETURN_EXCEEDS_ONE",
        "VT_2024_UOCAVA_COUNT_EXCEEDS_ONE",
        "VT_2024_SDR_ED_EXCEEDS_ONE",
        "CT_2024_TURNOUT_ANOMALY",
        "AR_2020_CRAWFORD_LAWRENCE_MAIL_REJ_EXCEEDS_RET",
        "UT_2022_WASHINGTON_MAIL_RET_MISENTRY",
        "UT_2024_UTAH_COUNTY_DROPBOX_EXCEEDS_MAIL_RET",
        "IL_2020_SDR_ED_ROW_SHIFT",
    ):
        assert expected_id in by_id.index
    assert len(df) >= 20

    assert by_id.loc["VT_S_TOWN_FIPS_SHIFT", "years"] == "2014;2016;2020;2024"
    assert by_id.loc["AL_2024_UOCAVA_MAIL_DUPLICATION", "affected_columns"] == (
        "trans_tot;mail_trans_tot;retrn_tot"
    )

    # Missing file fails closed.
    with pytest.raises(FileNotFoundError):
        load_upstream_errata(tmp_path / "missing_errata.csv")

    valid_header = ",".join(UPSTREAM_ERRATA_COLUMNS)
    valid_row = (
        "TEST_ERR_1,VT,2020;2024,statewide,,trans_tot;retrn_tot,,high,"
        "Flagged in QA,Observed anomaly,EAVS v2.0"
    )

    bad_cases: list[tuple[str, str, str]] = [
        ("missing_col.csv", "erratum_id,state_abbr\nA,VT\n", "missing column"),
        (
            "extra_col.csv",
            f"{valid_header},extra_col\n{valid_row},boom\n",
            "unexpected column",
        ),
        ("empty.csv", f"{valid_header}\n", "is empty"),
        (
            "blank_val.csv",
            f"{valid_header}\nTEST_ERR_1,VT,2024,statewide,,trans_tot,,high,,ev,ref\n",
            "empty or null",
        ),
        (
            "dup_id.csv",
            f"{valid_header}\n{valid_row}\n{valid_row}\n",
            "duplicate erratum_id",
        ),
        (
            "bad_state.csv",
            f"{valid_header}\nTEST_1,VERMONT,2024,statewide,,trans_tot,,high,h,e,r\n",
            "invalid state_abbr",
        ),
        (
            "bad_years_fmt.csv",
            f"{valid_header}\nTEST_1,VT,2024-2025,statewide,,trans_tot,,high,h,e,r\n",
            "malformed years",
        ),
        (
            "unsorted_years.csv",
            f"{valid_header}\nTEST_1,VT,2024;2020,statewide,,trans_tot,,high,h,e,r\n",
            "sorted unique years",
        ),
        (
            "bad_scope.csv",
            f"{valid_header}\nTEST_1,VT,2024,county_typo,,trans_tot,,high,h,e,r\n",
            "invalid scope",
        ),
        (
            "empty_col_tok.csv",
            f"{valid_header}\nTEST_1,VT,2024,statewide,,trans_tot;;retrn_tot,,high,h,e,r\n",
            "empty token",
        ),
        (
            "bad_severity.csv",
            f"{valid_header}\nTEST_1,VT,2024,statewide,,trans_tot,,extreme,h,e,r\n",
            "invalid severity",
        ),
        (
            "bad_places.csv",
            f"{valid_header}\nTEST_1,VT,2024,jurisdiction,50003,trans_tot,,high,h,e,r\n",
            "malformed places",
        ),
        (
            "no_places.csv",
            f"{valid_header}\nTEST_1,VT,2024,jurisdiction,,trans_tot,,high,h,e,r\n",
            "but no places",
        ),
        (
            "bad_marks.csv",
            f"{valid_header}\nTEST_1,VT,2024,statewide,,trans_tot,typo,high,h,e,r\n",
            "unknown marks",
        ),
    ]
    for fname, content, match in bad_cases:
        bad_path = tmp_path / fname
        bad_path.write_text(content, encoding="utf-8")
        with pytest.raises(ValueError, match=match):
            load_upstream_errata(bad_path)


def test_write_build_manifest_custom_errata_relative_path_and_determinism(tmp_path: Path) -> None:
    inp = tmp_path / "data" / "in.csv"
    inp.parent.mkdir(parents=True, exist_ok=True)
    inp.write_text("a\n1\n", encoding="utf-8")
    out_pq = tmp_path / "data" / "out.parquet"
    pd.DataFrame({"x": [1]}).to_parquet(out_pq, index=False)

    errata_csv = tmp_path / "assets" / "upstream_errata.csv"
    errata_csv.parent.mkdir(parents=True, exist_ok=True)
    header = ",".join(UPSTREAM_ERRATA_COLUMNS)
    errata_csv.write_text(
        f"{header}\n"
        "E_VT,VT,2020;2024,multi_jurisdiction,,FIPSCode,error,critical,Rollup,Shifted,EAVS\n"
        "E_AL,AL,2024,statewide,,trans_tot;mail_trans_tot,error,critical,Quarantine,Dup,EAVS\n",
        encoding="utf-8",
    )

    m1_path = tmp_path / "m1.json"
    m2_path = tmp_path / "m2.json"
    fixed_ts = "2026-12-18T00:00:00+00:00"
    m1 = write_build_manifest(
        inputs={"raw": inp},
        outputs={"out": out_pq},
        out_path=m1_path,
        repo_root=tmp_path,
        generated_at=fixed_ts,
        upstream_errata_path=errata_csv,
    )
    m2 = write_build_manifest(
        inputs={"raw": inp},
        outputs={"out": out_pq},
        out_path=m2_path,
        repo_root=tmp_path,
        generated_at=fixed_ts,
        upstream_errata_path=errata_csv,
    )
    assert m1 == m2
    assert m1_path.read_text(encoding="utf-8") == m2_path.read_text(encoding="utf-8")
    assert m1["upstream_errata"] == {
        "entry_count": 2,
        "path": "assets/upstream_errata.csv",
        "sha256": hashlib.sha256(errata_csv.read_bytes()).hexdigest(),
        "states": ["AL", "VT"],
    }


def test_uocava_and_sdr_rate_exceeds_one_flags_are_non_destructive() -> None:
    uocava_ts = pd.DataFrame(
        [
            # NY 2020 pattern: retrn_tot > trans_tot -> uocava_return_rate=1.1917, flagged.
            _uocava_row(
                "NEW YORK",
                "NY",
                2020,
                "ALBANY COUNTY",
                "3600100000",
                trans_tot=58_393.0,
                retrn_tot=69_585.0,
                count_tot=66_706.0,
                rej_tot=2_936.0,
                rej_late_tot=1_000.0,
                rej_sign_tot=500.0,
            ),
            # WV 2022 pattern: Berkeley retrn_tot > trans_tot -> uocava_return_rate=1.1868.
            _uocava_row(
                "WEST VIRGINIA",
                "WV",
                2022,
                "BERKELEY COUNTY",
                "5400300000",
                trans_tot=364.0,
                retrn_tot=432.0,
                count_tot=431.0,
                rej_tot=6.0,
                rej_late_tot=4.0,
                rej_sign_tot=2.0,
            ),
            # VT 2024 pattern: count_tot > retrn_tot -> uocava_count_rate=1.0085, flagged.
            _uocava_row(
                "VERMONT",
                "VT",
                2024,
                "BURLINGTON",
                "5000710675",
                trans_tot=2_761.0,
                retrn_tot=2_114.0,
                count_tot=2_132.0,
                rej_tot=8.0,
                rej_late_tot=5.0,
                rej_sign_tot=3.0,
            ),
            # Healthy state at exact 1.0 boundary -> NOT flagged.
            _uocava_row(
                "COLORADO",
                "CO",
                2024,
                "DENVER COUNTY",
                "0803100000",
                trans_tot=1_000.0,
                retrn_tot=1_000.0,
                count_tot=1_000.0,
                rej_tot=0.0,
                rej_late_tot=0.0,
                rej_sign_tot=0.0,
                fpca_tot=500.0,
                fpca_rej_tot=0.0,
            ),
            # AL 2024 quarantined state -> rates nulled, flag must be False (not True!).
            _uocava_row(
                "ALABAMA",
                "AL",
                2024,
                "AUTAUGA",
                "0100100000",
                mail_trans_tot=2_000.0,
                trans_tot=2_000.0,
                retrn_tot=np.nan,
                count_tot=1_500.0,
                rej_tot=20.0,
            ),
        ]
    )
    u_df, _ = compute_uocava_metrics(uocava_ts, years=(2020, 2022, 2024))
    u_sy = u_df.set_index(["State_Abbr", "Year"])

    assert bool(u_sy.loc[("NY", 2020), "uocava_rate_exceeds_one_flag"]) is True
    assert u_sy.loc[("NY", 2020), "uocava_return_rate"] == pytest.approx(69_585.0 / 58_393.0)
    assert bool(u_sy.loc[("WV", 2022), "uocava_rate_exceeds_one_flag"]) is True
    assert u_sy.loc[("WV", 2022), "uocava_return_rate"] == pytest.approx(432.0 / 364.0)
    assert bool(u_sy.loc[("VT", 2024), "uocava_rate_exceeds_one_flag"]) is True
    assert u_sy.loc[("VT", 2024), "uocava_count_rate"] == pytest.approx(2_132.0 / 2_114.0)
    assert bool(u_sy.loc[("CO", 2024), "uocava_rate_exceeds_one_flag"]) is False
    assert u_sy.loc[("CO", 2024), "uocava_return_rate"] == pytest.approx(1.0)
    assert bool(u_sy.loc[("AL", 2024), "uocava_structural_quarantine_flag"]) is True
    assert pd.isna(u_sy.loc[("AL", 2024), "uocava_rate_exceeds_one_flag"])

    sdr_ts = pd.DataFrame(
        [
            # VT 2024 pattern: Grafton town sdr_ed=5 > sdr_tot=4 -> sdr_election_day_share=1.0002.
            {
                "State_Full": "VERMONT",
                "State_Abbr": "VT",
                "Year": 2024,
                "regist_tot": 400_000.0,
                "turnout_tot": 360_000.0,
                "sdr_tot": 5_527.0,
                "sdr_ed": 5_527.0,
                "sdr_noed": 0.0,
            },
            {
                "State_Full": "VERMONT",
                "State_Abbr": "VT",
                "Year": 2024,
                "regist_tot": 500.0,
                "turnout_tot": 400.0,
                "sdr_tot": 4.0,
                "sdr_ed": 5.0,
                "sdr_noed": 0.0,
            },
            # Exact 1.0 boundary -> NOT flagged.
            {
                "State_Full": "MINNESOTA",
                "State_Abbr": "MN",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 400_000.0,
                "sdr_tot": 20_000.0,
                "sdr_ed": 20_000.0,
                "sdr_noed": 0.0,
            },
            # Statutory -88 (all NA rates) -> NOT flagged.
            {
                "State_Full": "TEXAS",
                "State_Abbr": "TX",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 300_000.0,
                "sdr_tot": -88.0,
                "sdr_ed": -77.0,
                "sdr_noed": -77.0,
            },
        ]
    )
    sdr_df = compute_sdr_metrics(sdr_ts, years=(2024,)).set_index(["State_Abbr", "Year"])
    assert bool(sdr_df.loc[("VT", 2024), "sdr_rate_exceeds_one_flag"]) is True
    assert sdr_df.loc[("VT", 2024), "sdr_election_day_share"] == pytest.approx(5_532.0 / 5_531.0)
    assert bool(sdr_df.loc[("MN", 2024), "sdr_rate_exceeds_one_flag"]) is False
    assert sdr_df.loc[("MN", 2024), "sdr_election_day_share"] == pytest.approx(1.0)
    assert pd.isna(sdr_df.loc[("TX", 2024), "sdr_rate_exceeds_one_flag"])


def test_module_rate_integrity_fixes_mail_cure_sdr_inperson_recruit_and_null_jkey() -> None:
    # 1. Mail curing: non-destructive mail_cure_share_sum_exceeds_one_flag (HI 2024 pattern).
    mc_ts = pd.DataFrame(
        [
            {
                "State_Full": "HAWAII",
                "State_Abbr": "HI",
                "Year": 2024,
                "regist_tot": 800_000.0,
                "turnout_tot": 500_000.0,
                "mail_ret": 480_000.0,
                "turnout_mail": 470_000.0,
                "mail_cure_tot": 1_000.0,
                "mail_cure_count": 416.0,
                "mail_cure_rej": 597.0,  # 0.416 + 0.597 = 1.013 > 1.0!
            },
            {
                "State_Full": "KENTUCKY",
                "State_Abbr": "KY",
                "Year": 2024,
                "regist_tot": 800_000.0,
                "turnout_tot": 500_000.0,
                "mail_ret": 50_000.0,
                "turnout_mail": 49_000.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 75.0,
                "mail_cure_rej": 25.0,  # Exact 1.0 -> NOT flagged.
            },
        ]
    )
    mc = compute_mail_curing_metrics(mc_ts, years=(2024,)).set_index("State_Abbr")
    assert bool(mc.loc["HI", "mail_cure_share_sum_exceeds_one_flag"]) is True
    assert mc.loc["HI", "mail_cure_success_rate"] == pytest.approx(0.416)
    assert mc.loc["HI", "mail_cure_rejection_rate"] == pytest.approx(0.597)
    assert bool(mc.loc["KY", "mail_cure_share_sum_exceeds_one_flag"]) is False

    # 2. SDR partition sum > 1.0 when each individual share < 1.0 (IL 2024 pattern).
    sdr_ts = pd.DataFrame(
        [
            {
                "State_Full": "ILLINOIS",
                "State_Abbr": "IL",
                "Year": 2024,
                "regist_tot": 1_000_000.0,
                "turnout_tot": 800_000.0,
                "sdr_tot": 1_000.0,
                "sdr_ed": 470.0,
                "sdr_noed": 591.0,  # 0.470 + 0.591 = 1.061 > 1.0!
            },
            {
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2024,
                "regist_tot": 1_000_000.0,
                "turnout_tot": 800_000.0,
                "sdr_tot": 1_000.0,
                "sdr_ed": 750.0,
                "sdr_noed": 250.0,  # Exact 1.0 -> NOT flagged.
            },
        ]
    )
    sdr = compute_sdr_metrics(sdr_ts, years=(2024,)).set_index("State_Abbr")
    assert bool(sdr.loc["IL", "sdr_rate_exceeds_one_flag"]) is True
    assert sdr.loc["IL", "sdr_election_day_share"] == pytest.approx(0.470)
    assert sdr.loc["IL", "sdr_non_election_day_share"] == pytest.approx(0.591)
    assert bool(sdr.loc["WI", "sdr_rate_exceeds_one_flag"]) is False

    # 3. In-person voters per pollworker + 80% pworker_recruit response gate.
    ep_ts = pd.DataFrame(
        [
            # HI 2024 all-mail state: turnout_tot=520k, in-person (0 + 39k) / 300 = 130 (no 7,944!).
            # 4/5 counties respond (exact 80% boundary) -> difficult share publishes!
            *[
                {
                    "State_Full": "HAWAII",
                    "State_Abbr": "HI",
                    "Year": 2024,
                    "regist_tot": 150_000.0,
                    "turnout_tot": 130_000.0,
                    "turnout_ed": 0.0,
                    "turnout_ev": 9_750.0,
                    "pworker_tot": 75.0,
                    "pworker_recruit": "Very difficult" if i < 3 else "Somewhat easy",
                }
                for i in range(4)
            ],
            {
                "State_Full": "HAWAII",
                "State_Abbr": "HI",
                "Year": 2024,
                "regist_tot": np.nan,
                "turnout_tot": np.nan,
                "turnout_ed": np.nan,
                "turnout_ev": np.nan,
                "pworker_tot": np.nan,
                "pworker_recruit": "Not enough information to answer",
            },
            # PA 2022: no early voting (turnout_ev == -88) -> uses turnout_ed cleanly!
            {
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "Year": 2022,
                "regist_tot": 100_000.0,
                "turnout_tot": 80_000.0,
                "turnout_ed": 50_000.0,
                "turnout_ev": -88.0,
                "pworker_tot": 500.0,
                "pworker_recruit": "Very easy",
            },
            # NJ 2024: raw -99 missing turnout_ev -> MUST fail closed (NOT fabricate 0!).
            {
                "State_Full": "NEW JERSEY",
                "State_Abbr": "NJ",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "turnout_tot": 80_000.0,
                "turnout_ed": 50_000.0,
                "turnout_ev": -99.0,
                "pworker_tot": 500.0,
                "pworker_recruit": "Very easy",
            },
            # CT 2024: cleaned missing turnout_ed with turnout_ev > 0 -> MUST fail closed!
            {
                "State_Full": "CONNECTICUT",
                "State_Abbr": "CT",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "turnout_tot": 80_000.0,
                "turnout_ed": np.nan,
                "turnout_ev": 30_000.0,
                "pworker_tot": 300.0,
                "pworker_recruit": "Somewhat easy",
            },
        ]
    )
    ep = compute_equipment_and_pollworker_metrics(ep_ts, years=(2022, 2024)).set_index(
        ["State_Abbr", "Year"]
    )
    assert ep.loc[("HI", 2024), "in_person_voters_per_pollworker"] == pytest.approx(130.0)
    assert ep.loc[("HI", 2024), "pworker_recruit_response_share"] == pytest.approx(0.80)
    assert ep.loc[("HI", 2024), "pworker_recruit_voter_response_share"] == pytest.approx(1.0)
    assert ep.loc[("HI", 2024), "pworker_recruit_difficult_jurisdiction_share"] == pytest.approx(
        0.75
    )
    assert ep.loc[("HI", 2024), "pworker_recruit_difficult_voter_share"] == pytest.approx(0.75)
    assert ep.loc[("PA", 2022), "in_person_voters_per_pollworker"] == pytest.approx(100.0)
    assert pd.isna(ep.loc[("NJ", 2024), "in_person_voters_per_pollworker"])
    assert pd.isna(ep.loc[("CT", 2024), "in_person_voters_per_pollworker"])

    # 4. Null j_key guard: absent eavs_row_id + null FIPSCode/Jurisdiction_Name never yields 0!
    null_uocava = pd.DataFrame(
        [
            {
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2024,
                "FIPSCode": None,
                "Jurisdiction_Name": None,
                "regist_tot": 10_000.0,
                "turnout_tot": 7_000.0,
                "trans_tot": 100.0,
                "retrn_tot": 80.0,
                "count_tot": 70.0,
                "rej_tot": 5.0,
                "rej_late_tot": 12.0,  # cross-item anomaly!
            }
        ]
    )
    u_state, u_anom = compute_uocava_metrics(null_uocava, years=(2024,))
    assert len(u_anom) >= 1
    assert int(u_state["uocava_cross_item_anomaly_count"].iloc[0]) == len(u_anom)
    assert int(u_state["uocava_cross_item_anomaly_jurisdictions"].iloc[0]) >= 1


def test_modules_cli_writes_3_surviving_parquets_and_complete_build_manifest(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    raw_file = data_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx"
    raw_file.parent.mkdir(parents=True, exist_ok=True)
    raw_file.write_bytes(b"synthetic-eavs-raw")
    ers_raw = data_dir / "external" / "usda_ers" / "raw" / "RUCC" / "2023.xlsx"
    ers_raw.parent.mkdir(parents=True, exist_ok=True)
    ers_raw.write_bytes(b"synthetic-ers-raw")

    ext_pq = data_dir / "external" / "state_cvap_1yr.parquet"
    ext_pq.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024], "State_Abbr": ["GA"], "cvap_est": [8_000_000]}).to_parquet(
        ext_pq, index=False
    )
    rucc_pq = data_dir / "external" / "usda_ers" / "processed" / "RUCC" / "2023.parquet"
    rucc_pq.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"county_fips": ["13121"], "rural_urban_continuum_code_2023": [1]}).to_parquet(
        rucc_pq, index=False
    )
    sr_pq = data_dir / "processed" / "state_rates.parquet"
    sr_pq.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Year": [2024], "State_Abbr": ["GA"]}).to_parquet(sr_pq, index=False)

    cleaned_dir = data_dir / "cleaned"
    cleaned_dir.mkdir(parents=True, exist_ok=True)
    raw_ts = pd.DataFrame(
        [
            {
                **_uocava_row("GEORGIA", "GA", 2024, "FULTON", "1312100000"),
                "turnout_ed": 3_000.0,
                "turnout_ev": 3_000.0,
                "regist_actv": 9_000.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 80.0,
                "mail_cure_rej": 20.0,
                "dropbox_tot": 10.0,
                "dropbox_ed_tot": 10.0,
                "dropbox_ev_tot": 8.0,
                "mail_ret_dropbox_tot": 300.0,
                "confnotc_tot": 1_000.0,
                "confnotc_udeliv": 100.0,
                "confnotc_unret": 500.0,
                "confnotc_nochange": 50.0,
                "confnotc_update": 150.0,
                "confnotc_invalid": 10.0,
                "confrsn_moved": 400.0,
                "sdr_tot": -88.0,
                "sdr_ed": -77.0,
                "sdr_noed": -77.0,
                "pworker_tot": 100.0,
                "pworker_ed": 80.0,
                "pworker_ev": 20.0,
                "pworker_new": 25.0,
                "pworker_recruit": "Very easy",
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            }
        ]
    )
    raw_ts["eavs_row_id"] = assign_eavs_row_id(raw_ts)
    cleaned_ts, miss_df, _, ledger = clean_sentinels_and_summarize(raw_ts)
    ts_path = cleaned_dir / "timeseries.parquet"
    cleaned_ts.to_parquet(ts_path, index=False)
    ledger.to_parquet(cleaned_dir / "timeseries_sentinels.parquet", index=False)
    miss_df.to_parquet(cleaned_dir / "timeseries_missingness.parquet", index=False)

    ps_path = cleaned_dir / "policy_survey.parquet"
    pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["GA"],
            "eric_member_election_day": [True],
            "eric_member_intercycle": ["full_cycle_member"],
        }
    ).to_parquet(ps_path, index=False)

    out_dir = data_dir / "processed" / "modules"
    modules_main(
        [
            "--input",
            str(ts_path),
            "--out-dir",
            str(out_dir),
            "--years",
            "2024",
        ]
    )

    expected_parquets = {
        "uocava_anomalies.parquet",
        "transparency_scorecard_state.parquet",
        "transparency_scorecard_jurisdiction.parquet",
    }
    assert {p.name for p in out_dir.glob("*.parquet")} == expected_parquets
    for p in out_dir.glob("*.parquet"):
        assert pq.ParquetFile(p).metadata.num_row_groups <= 1
    # eavs.modules owns ONLY the 3 surviving Parquets (build_manifest.json is owned by provenance).
    assert not (data_dir / "processed" / "build_manifest.json").exists()

    # In-memory state_topic_metrics computes confirmation notices + ERIC & 12 notice reasons.
    ps_df = pd.read_parquet(ps_path)
    notices, reasons = compute_confirmation_notice_metrics(
        cleaned_ts, sentinels=ledger, policy_survey=ps_df, years=(2024,)
    )
    assert bool(notices["eric_member_election_day"].iloc[0]) is True
    assert notices["eric_member_intercycle"].iloc[0] == "full_cycle_member"
    assert not [c for c in notices.columns if c.startswith("confrsn_")]
    assert len(reasons) == 12

    # eavs.provenance catalogs ALL raw inputs and ALL cleaned/external/processed outputs
    # without self-referencing build_manifest.json.
    manifest_out = data_dir / "processed" / "build_manifest.json"
    inps, outs = collect_manifest_files(data_dir, exclude_paths=(manifest_out,))
    write_build_manifest(inputs=inps, outputs=outs, out_path=manifest_out, repo_root=tmp_path)
    manifest = json.loads(manifest_out.read_text(encoding="utf-8"))
    inp_names = {entry["name"] for entry in manifest["inputs"]}
    out_names = {entry["name"] for entry in manifest["outputs"]}
    assert "raw/timeseries/2.0/EAVS.xlsx" in inp_names
    assert "external/usda_ers/raw/RUCC/2023.xlsx" in inp_names
    assert "cleaned/timeseries.parquet" in out_names
    assert "cleaned/policy_survey.parquet" in out_names
    assert "external/state_cvap_1yr.parquet" in out_names
    assert "external/usda_ers/processed/RUCC/2023.parquet" in out_names
    assert "processed/state_rates.parquet" in out_names
    for fname in expected_parquets:
        assert f"processed/modules/{fname}" in out_names
    assert "processed/build_manifest.json" not in out_names

    # Direct fail-closed missing timeseries check & transitional --no-manifest flag removed.
    with pytest.raises(FileNotFoundError, match="timeseries"):
        build_all_modules(timeseries_path=tmp_path / "missing.parquet", out_dir=out_dir)

    with pytest.raises(SystemExit) as exc_info:
        modules_main(["--no-manifest"])
    assert exc_info.value.code == 2


def test_in_person_turnout_cleaned_and_ledger_sentinel_end_to_end() -> None:
    """BLOCKER B1 regression: raw -> extract_sentinel_ledger + clean -> equipment metrics."""
    raw = pd.DataFrame(
        [
            # (a) NJ 2024: statewide -99 turnout_ev -> MUST fail closed (NaN), NEVER 0!
            {
                "Year": 2024,
                "State_Full": "NEW JERSEY",
                "State_Abbr": "NJ",
                "FIPSCode": "3400300000",
                "Jurisdiction_Name": "BERGEN",
                "regist_tot": 600_000.0,
                "turnout_tot": 450_000.0,
                "turnout_ed": 250_000.0,
                "turnout_ev": -99.0,
                "pworker_tot": 2_000.0,
                "pworker_recruit": "Somewhat difficult",
            },
            # (b) PA 2022: statewide -88 turnout_ev (no early voting) -> publishes cleanly!
            {
                "Year": 2022,
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "FIPSCode": "4200300000",
                "Jurisdiction_Name": "ALLEGHENY",
                "regist_tot": 900_000.0,
                "turnout_tot": 600_000.0,
                "turnout_ed": 400_000.0,
                "turnout_ev": -88.0,
                "pworker_tot": 4_000.0,
                "pworker_recruit": "Somewhat easy",
            },
            # (c) WA 2024: all-mail with turnout_ed = -88, turnout_ev > 0 -> publishes cleanly!
            {
                "Year": 2024,
                "State_Full": "WASHINGTON",
                "State_Abbr": "WA",
                "FIPSCode": "5303300000",
                "Jurisdiction_Name": "KING",
                "regist_tot": 1_400_000.0,
                "turnout_tot": 1_100_000.0,
                "turnout_ed": -88.0,
                "turnout_ev": 25_000.0,
                "pworker_tot": 250.0,
                "pworker_recruit": "Very easy",
            },
            # (d) Blank/unreported turnout_ev (no -88/-77 sentinel) -> fails closed!
            {
                "Year": 2024,
                "State_Full": "DELAWARE",
                "State_Abbr": "DE",
                "FIPSCode": "1000300000",
                "Jurisdiction_Name": "NEW CASTLE",
                "regist_tot": 400_000.0,
                "turnout_tot": 300_000.0,
                "turnout_ed": 200_000.0,
                "turnout_ev": np.nan,
                "pworker_tot": 1_000.0,
                "pworker_recruit": "Very easy",
            },
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)
    cleaned, _, _, ledger = clean_sentinels_and_summarize(raw)

    assert {"turnout_ed", "turnout_ev"}.issubset(set(ledger.columns))
    ep = compute_equipment_and_pollworker_metrics(
        cleaned, sentinels=ledger, years=(2022, 2024)
    ).set_index(["State_Abbr", "Year"])

    assert pd.isna(ep.loc[("NJ", 2024), "in_person_turnout"])
    assert pd.isna(ep.loc[("NJ", 2024), "in_person_voters_per_pollworker"])
    assert ep.loc[("PA", 2022), "in_person_turnout"] == pytest.approx(400_000.0)
    assert ep.loc[("PA", 2022), "in_person_voters_per_pollworker"] == pytest.approx(100.0)
    assert ep.loc[("WA", 2024), "in_person_turnout"] == pytest.approx(25_000.0)
    assert ep.loc[("WA", 2024), "in_person_voters_per_pollworker"] == pytest.approx(100.0)
    assert pd.isna(ep.loc[("DE", 2024), "in_person_turnout"])
    assert pd.isna(ep.loc[("DE", 2024), "in_person_voters_per_pollworker"])


def test_pworker_recruit_voter_weighted_gate_and_urban_weighting() -> None:
    """MAJOR M1: voter-weighted coverage gate (CA 2022) and urban weighting (NV 2024 / ND 2024)."""
    ts = pd.DataFrame(
        [
            # CA 2022 pattern: 4/5 counties respond (80% unweighted) but 1 large county with 30% of
            # registered voters does not -> 70% voter-weighted (< 80%) suppresses BOTH shares!
            *[
                {
                    "State_Full": "CALIFORNIA",
                    "State_Abbr": "CA",
                    "Year": 2022,
                    "regist_tot": 175_000.0,
                    "turnout_tot": 100_000.0,
                    "pworker_recruit": "Somewhat difficult" if i < 2 else "Very easy",
                }
                for i in range(4)
            ],
            {
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2022,
                "regist_tot": 300_000.0,
                "turnout_tot": 180_000.0,
                "pworker_recruit": "Not enough information to answer",
            },
            # NV 2024 pattern: 100% response, metro Clark (75% voters) difficult, 2 rural easy.
            {
                "State_Full": "NEVADA",
                "State_Abbr": "NV",
                "Year": 2024,
                "regist_tot": 750_000.0,
                "turnout_tot": 500_000.0,
                "pworker_recruit": "Very difficult",
            },
            {
                "State_Full": "NEVADA",
                "State_Abbr": "NV",
                "Year": 2024,
                "regist_tot": 150_000.0,
                "turnout_tot": 100_000.0,
                "pworker_recruit": "Very easy",
            },
            {
                "State_Full": "NEVADA",
                "State_Abbr": "NV",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "turnout_tot": 60_000.0,
                "pworker_recruit": "Somewhat easy",
            },
            # ND 2024 pattern: regist_tot=-88 (unavailable) -> falls back to turnout_tot weight!
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2024,
                "regist_tot": -88.0,
                "turnout_tot": 80_000.0,
                "pworker_recruit": "Very difficult",
            },
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2024,
                "regist_tot": -88.0,
                "turnout_tot": 20_000.0,
                "pworker_recruit": "Very easy",
            },
        ]
    )
    ep = compute_equipment_and_pollworker_metrics(ts, years=(2022, 2024)).set_index(
        ["State_Abbr", "Year"]
    )

    ca22 = ep.loc[("CA", 2022)]
    assert ca22["pworker_recruit_response_share"] == pytest.approx(0.80)
    # Dual voter response share takes min(cov_rt=0.70, cov_tt=400k/580k).
    assert ca22["pworker_recruit_voter_response_share"] == pytest.approx(400_000.0 / 580_000.0)
    assert pd.isna(ca22["pworker_recruit_difficult_jurisdiction_share"])
    assert pd.isna(ca22["pworker_recruit_difficult_voter_share"])

    nv24 = ep.loc[("NV", 2024)]
    assert nv24["pworker_recruit_response_share"] == pytest.approx(1.0)
    assert nv24["pworker_recruit_voter_response_share"] == pytest.approx(1.0)
    assert nv24["pworker_recruit_difficult_jurisdiction_share"] == pytest.approx(1.0 / 3.0)
    assert nv24["pworker_recruit_difficult_voter_share"] == pytest.approx(0.75)

    nd24 = ep.loc[("ND", 2024)]
    assert nd24["pworker_recruit_voter_response_share"] == pytest.approx(1.0)
    assert nd24["pworker_recruit_difficult_jurisdiction_share"] == pytest.approx(0.50)
    assert nd24["pworker_recruit_difficult_voter_share"] == pytest.approx(0.80)


def test_common_denominator_partitions_and_uocava_sum_exceeds_one() -> None:
    """MAJOR M3: common-subset cure/SDR partitions and UOCAVA sum > 1.0 QA checks."""
    # 1. Mail curing HI 2024 pattern: Kauai reports mail_cure_rej=219 but mail_cure_count=NA.
    # Jointly complete subset keeps sum <= 1.0 (exact 1.0) and flag=False.
    mc_ts = pd.DataFrame(
        [
            {
                "State_Full": "HAWAII",
                "State_Abbr": "HI",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 350_000.0,
                "mail_ret": 300_000.0,
                "mail_cure_tot": 4_010.0,
                "mail_cure_count": 1_741.0,
                "mail_cure_rej": 2_269.0,
            },
            {
                "State_Full": "HAWAII",
                "State_Abbr": "HI",
                "Year": 2024,
                "regist_tot": 250_000.0,
                "turnout_tot": 175_000.0,
                "mail_ret": 150_000.0,
                "mail_cure_tot": 2_750.0,
                "mail_cure_count": 1_068.0,
                "mail_cure_rej": 1_682.0,
            },
            {
                "State_Full": "HAWAII",
                "State_Abbr": "HI",
                "Year": 2024,
                "regist_tot": 40_000.0,
                "turnout_tot": 25_000.0,
                "mail_ret": 20_000.0,
                "mail_cure_tot": 219.0,
                "mail_cure_count": np.nan,
                "mail_cure_rej": 219.0,
            },
        ]
    )
    mc = compute_mail_curing_metrics(mc_ts, years=(2024,)).set_index("State_Abbr")
    hi = mc.loc["HI"]
    assert hi["mail_cure_success_rate"] == pytest.approx(2_809.0 / 6_760.0)
    assert hi["mail_cure_rejection_rate"] == pytest.approx(3_951.0 / 6_760.0)
    assert hi["mail_cure_success_rate"] + hi["mail_cure_rejection_rate"] == pytest.approx(1.0)
    assert int(hi["mail_cure_success_rate_reporting_jurisdictions"]) == 2
    assert int(hi["mail_cure_rejection_rate_reporting_jurisdictions"]) == 2
    assert bool(hi["mail_cure_share_sum_exceeds_one_flag"]) is False

    # 2. SDR WY 2020 / CA 2022 pattern: 2 complete counties + 1 partial county (sdr_noed=NA).
    sdr_ts = pd.DataFrame(
        [
            {
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2022,
                "regist_tot": 500_000.0,
                "turnout_tot": 350_000.0,
                "sdr_tot": 8_000.0,
                "sdr_ed": 6_000.0,
                "sdr_noed": 2_000.0,
            },
            {
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2022,
                "regist_tot": 400_000.0,
                "turnout_tot": 280_000.0,
                "sdr_tot": 2_000.0,
                "sdr_ed": 1_800.0,
                "sdr_noed": 200.0,
            },
            {
                "State_Full": "CALIFORNIA",
                "State_Abbr": "CA",
                "Year": 2022,
                "regist_tot": 50_000.0,
                "turnout_tot": 30_000.0,
                "sdr_tot": 500.0,
                "sdr_ed": 500.0,
                "sdr_noed": np.nan,
            },
        ]
    )
    sdr = compute_sdr_metrics(sdr_ts, years=(2022,)).set_index("State_Abbr")
    ca = sdr.loc["CA"]
    assert ca["sdr_election_day_share"] == pytest.approx(7_800.0 / 10_000.0)
    assert ca["sdr_non_election_day_share"] == pytest.approx(2_200.0 / 10_000.0)
    assert ca["sdr_election_day_share"] + ca["sdr_non_election_day_share"] == pytest.approx(1.0)
    assert int(ca["sdr_election_day_share_reporting_jurisdictions"]) == 2
    assert int(ca["sdr_non_election_day_share_reporting_jurisdictions"]) == 2
    assert bool(ca["sdr_rate_exceeds_one_flag"]) is False

    # 3. UOCAVA cross-item count_plus_rej_gt_retrn_tot & sum-exceeds-one flag (AR 2020 & AZ 2022).
    u_ts = pd.DataFrame(
        [
            # AR 2020 pattern: count (97) <= retrn (100) and rej (21) <= retrn (100),
            # YET count + rej = 118 > 100 -> anomaly AND uocava_rate_exceeds_one_flag=True!
            _uocava_row(
                "ARKANSAS",
                "AR",
                2020,
                "PULASKI",
                "0511900000",
                trans_tot=150.0,
                retrn_tot=100.0,
                count_tot=97.0,
                rej_tot=21.0,
                rej_late_tot=10.0,
                rej_sign_tot=5.0,
                rej_postmark_tot=0.0,
                rej_oth_tot=0.0,
            ),
            # AZ 2022 pattern: count+rej==retrn, YET late (62) + sign (9) = 71 > rej (66) -> True!
            _uocava_row(
                "ARIZONA",
                "AZ",
                2022,
                "MARICOPA",
                "0401300000",
                trans_tot=2_000.0,
                retrn_tot=1_500.0,
                count_tot=1_434.0,
                rej_tot=66.0,
                rej_late_tot=62.0,
                rej_sign_tot=9.0,
                rej_postmark_tot=0.0,
                rej_oth_tot=0.0,
            ),
        ]
    )
    u_df, u_anom = compute_uocava_metrics(u_ts, years=(2020, 2022))
    u_sy = u_df.set_index(["State_Abbr", "Year"])

    ar_anom = u_anom[u_anom["State_Abbr"] == "AR"]
    assert set(ar_anom["anomaly_type"]) == {"count_plus_rej_gt_retrn_tot"}
    assert ar_anom.iloc[0]["subitem_value"] == pytest.approx(118.0)
    assert ar_anom.iloc[0]["total_value"] == pytest.approx(100.0)
    assert bool(u_sy.loc[("AR", 2020), "uocava_rate_exceeds_one_flag"]) is True
    assert bool(u_sy.loc[("AZ", 2022), "uocava_rate_exceeds_one_flag"]) is True


def test_r3_uocava_sentinel_fallback_and_ca2020_joint_count_rejection_partition() -> None:
    """R3-1 MAJOR-1 & MAJOR-3: 0 NaN sentinel shares in UOCAVA + CA 2020 joint count/rej subset."""
    ts = pd.DataFrame(
        [
            # CA 2020: 2 complete counties (90% of voters) + 1 partial county missing rej_tot.
            # Jointly complete subset keeps count_rate + rejection_rate <= 1.0 and flag=False!
            _uocava_row(
                "CALIFORNIA",
                "CA",
                2020,
                "LOS ANGELES",
                "0603700000",
                regist_tot=5_000_000.0,
                turnout_tot=4_000_000.0,
                trans_tot=60_000.0,
                retrn_tot=50_000.0,
                count_tot=49_000.0,
                rej_tot=990.0,
            ),
            _uocava_row(
                "CALIFORNIA",
                "CA",
                2020,
                "ORANGE",
                "0605900000",
                regist_tot=4_000_000.0,
                turnout_tot=3_200_000.0,
                trans_tot=40_000.0,
                retrn_tot=30_000.0,
                count_tot=29_400.0,
                rej_tot=590.0,
            ),
            _uocava_row(
                "CALIFORNIA",
                "CA",
                2020,
                "PARTIAL COUNTY",
                "0600100000",
                regist_tot=500_000.0,
                turnout_tot=400_000.0,
                trans_tot=2_000.0,
                retrn_tot=1_500.0,
                count_tot=1_500.0,
                rej_tot=-99.0,  # Without joint subset, count_rate uses 81.5k & rej_rate uses 80k!
            ),
            # IA 2024: all UOCAVA counts -99 -> voter-base fallback gives 1.0 -99 (no NaN!).
            _uocava_row(
                "IOWA",
                "IA",
                2024,
                "POLK",
                "1915300000",
                regist_tot=300_000.0,
                turnout_tot=220_000.0,
                trans_tot=-99.0,
                retrn_tot=-99.0,
                count_tot=-99.0,
                rej_tot=-99.0,
                rej_late_tot=-99.0,
                rej_sign_tot=-99.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-99.0,
            ),
            # AL 2024: retrn_tot=-99 while count_tot is reported -> denom_sent catches -99 = 1.0!
            _uocava_row(
                "ALABAMA",
                "AL",
                2024,
                "AUTAUGA",
                "0100100000",
                regist_tot=40_000.0,
                turnout_tot=28_000.0,
                mail_trans_tot=2_000.0,
                trans_tot=2_000.0,
                retrn_tot=-99.0,
                count_tot=1_500.0,
                rej_tot=-99.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-99.0,
            ),
        ]
    )
    u_df, _ = compute_uocava_metrics(ts, years=(2020, 2024))
    u_sy = u_df.set_index(["State_Abbr", "Year"])

    # Zero NaN sentinel cells anywhere in UOCAVA state metrics.
    for col in u_df.columns:
        if col.endswith("_not_available_share") or col.endswith("_not_applicable_share"):
            assert u_df[col].notna().all(), f"Unexpected NaN in {col}"

    ca20 = u_sy.loc[("CA", 2020)]
    assert int(ca20["uocava_count_rate_reporting_jurisdictions"]) == 2
    assert int(ca20["uocava_rejection_rate_reporting_jurisdictions"]) == 2
    assert ca20["uocava_count_rate"] == pytest.approx(78_400.0 / 80_000.0)
    assert ca20["uocava_rejection_rate"] == pytest.approx(1_580.0 / 80_000.0)
    assert ca20["uocava_count_rate"] + ca20["uocava_rejection_rate"] <= 1.0
    assert bool(ca20["uocava_rate_exceeds_one_flag"]) is False

    ia24 = u_sy.loc[("IA", 2024)]
    assert ia24["uocava_return_rate_not_available_share"] == pytest.approx(1.0)
    assert ia24["fpca_rejection_rate_not_available_share"] == pytest.approx(1.0)

    al24 = u_sy.loc[("AL", 2024)]
    assert al24["uocava_count_rate_not_available_share"] == pytest.approx(1.0)
    assert al24["uocava_rejection_rate_not_available_share"] == pytest.approx(1.0)


def test_r3_confirmation_notices_oh2024_joint_subset_flag_and_minus66_guards() -> None:
    """R3-1 MAJOR-2 & MAJOR-3: OH 2024 joint subset, overflow flag, and -66 pre-2024 masking."""
    ts = pd.DataFrame(
        [
            # OH 2024 pattern: County A complete (90% weight, sum=0.90); County B missing update
            # (10% weight, unret=100%) -> without joint subset, unret+udel+nochg+upd > 1.0!
            {
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "Year": 2024,
                "regist_tot": 900_000.0,
                "turnout_tot": 600_000.0,
                "confnotc_tot": 90_000.0,
                "confnotc_unret": 45_000.0,
                "confnotc_udeliv": 18_000.0,
                "confnotc_nochange": 9_000.0,
                "confnotc_update": 9_000.0,
            },
            {
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "turnout_tot": 65_000.0,
                "confnotc_tot": 10_000.0,
                "confnotc_unret": 10_000.0,
                "confnotc_udeliv": 0.0,
                "confnotc_nochange": 0.0,
                "confnotc_update": -99.0,
            },
            # Genuine upstream overflow within a complete county -> non-destructive flag=True!
            {
                "State_Full": "TEXAS",
                "State_Abbr": "TX",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 350_000.0,
                "confnotc_tot": 1_000.0,
                "confnotc_unret": 600.0,
                "confnotc_udeliv": 300.0,
                "confnotc_nochange": 150.0,
                "confnotc_update": 50.0,  # sum = 1.10 > 1.0!
            },
            # Pre-2024 (-66) cycle for confnotc_update_share -> coverage & sentinels strictly NaN!
            {
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "Year": 2022,
                "regist_tot": 900_000.0,
                "turnout_tot": 500_000.0,
                "confnotc_tot": 50_000.0,
                "confnotc_unret": 30_000.0,
                "confnotc_udeliv": 10_000.0,
                "confnotc_nochange": 5_000.0,
                "confnotc_update": 2_000.0,  # Synthetic noise in 2022 MUST be masked (-66)!
            },
        ]
    )
    notices, _ = compute_confirmation_notice_metrics(ts, years=(2022, 2024))
    by_sy = notices.set_index(["State_Abbr", "Year"])

    oh24 = by_sy.loc[("OH", 2024)]
    assert int(oh24["confnotc_unreturned_share_reporting_jurisdictions"]) == 1
    assert int(oh24["confnotc_update_share_reporting_jurisdictions"]) == 1
    assert oh24["confnotc_unreturned_share"] == pytest.approx(0.50)
    assert oh24["confnotc_undeliverable_share"] == pytest.approx(0.20)
    assert oh24["confnotc_nochange_share"] == pytest.approx(0.10)
    assert oh24["confnotc_update_share"] == pytest.approx(0.10)
    assert bool(oh24["confnotc_share_sum_exceeds_one_flag"]) is False

    tx24 = by_sy.loc[("TX", 2024)]
    assert bool(tx24["confnotc_share_sum_exceeds_one_flag"]) is True
    assert tx24["confnotc_unreturned_share"] == pytest.approx(0.60)

    oh22 = by_sy.loc[("OH", 2022)]
    assert oh22["confnotc_unreturned_share"] == pytest.approx(0.60)
    assert bool(oh22["confnotc_share_sum_exceeds_one_flag"]) is False
    for suf in (
        "",
        "_coverage_share",
        "_metric_coverage_share",
        "_voter_base_coverage_share",
        "_not_available_share",
        "_not_applicable_share",
    ):
        assert pd.isna(oh22[f"confnotc_update_share{suf}"])
    assert int(oh22["confnotc_update_share_reporting_jurisdictions"]) == 0


def test_r3_equipment_inperson_sentinels_ut2022_dual_recruit_gate_and_nd_dre_epb() -> None:
    """R3-1 MAJOR-1/MAJOR-2/MINOR-3 & R3-3 Finding 1 in equipment/pollworker & dropbox modules."""
    ts = pd.DataFrame(
        [
            # UT 2022 pattern: 9 small responding counties (regist_tot=100, turnout_tot=100) +
            # 1 huge non-responding county with regist_tot=NA & turnout_tot=125_335!
            # Dual cov_tt = 900 / 126_235 < 0.80 MUST suppress BOTH difficulty shares!
            *[
                {
                    "State_Full": "UTAH",
                    "State_Abbr": "UT",
                    "Year": 2022,
                    "regist_tot": 100.0,
                    "turnout_tot": 100.0,
                    "pworker_recruit": "Very difficult",
                }
                for _ in range(9)
            ],
            {
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "Year": 2022,
                "regist_tot": np.nan,
                "turnout_tot": 125_335.0,
                "pworker_recruit": "Not enough information to answer",
            },
            # CT 2024: turnout_ed=-99, turnout_ev reported, pworker_tot reported -> -99 share = 1.0!
            {
                "State_Full": "CONNECTICUT",
                "State_Abbr": "CT",
                "Year": 2024,
                "regist_tot": 200_000.0,
                "turnout_tot": 150_000.0,
                "turnout_ed": -99.0,
                "turnout_ev": 60_000.0,
                "pworker_tot": 1_000.0,
                "pworker_new": 200.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            },
            # MT 2024: both turnout_ed & turnout_ev = -99, pworker_tot reported -> -99 share = 1.0!
            {
                "State_Full": "MONTANA",
                "State_Abbr": "MT",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "turnout_tot": 80_000.0,
                "turnout_ed": -99.0,
                "turnout_ev": -99.0,
                "pworker_tot": 500.0,
            },
            # PA 2022: valid turnout_ed + -88 turnout_ev + -99 pworker_tot -> -99 (NOT -88)!
            {
                "State_Full": "PENNSYLVANIA",
                "State_Abbr": "PA",
                "Year": 2022,
                "regist_tot": 100_000.0,
                "turnout_tot": 80_000.0,
                "turnout_ed": 50_000.0,
                "turnout_ev": -88.0,
                "pworker_tot": -99.0,
            },
            # ND 2020 & 2024: regist_tot=-88, turnout_tot>0 -> publishes voter-weighted DRE & EPB!
            # Also 2020 new_pollworker_share & 2020 epb_voter_share strictly NaN (-66)!
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2020,
                "regist_tot": -88.0,
                "turnout_tot": 360_000.0,
                "turnout_ed": 100_000.0,
                "turnout_ev": 100_000.0,
                "pworker_tot": 2_000.0,
                "pworker_new": 500.0,  # -66 in 2020
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,  # -66 in 2020
            },
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2024,
                "regist_tot": -88.0,
                "turnout_tot": 300_000.0,
                "turnout_ed": 100_000.0,
                "turnout_ev": 100_000.0,
                "pworker_tot": 2_000.0,
                "pworker_new": 400.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
                "dropbox_tot": 30.0,
                "mail_ret": 100_000.0,
                "mail_ret_dropbox_tot": 20_000.0,
            },
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2024,
                "regist_tot": -88.0,
                "turnout_tot": 100_000.0,
                "turnout_ed": 40_000.0,
                "turnout_ev": 30_000.0,
                "pworker_tot": 500.0,
                "pworker_new": 100.0,
                "drenovvpat_use": 1.0,
                "epb_use": 0.0,
                "dropbox_tot": 10.0,
                "mail_ret": 25_000.0,
                "mail_ret_dropbox_tot": 5_000.0,
            },
        ]
    )

    ep = compute_equipment_and_pollworker_metrics(ts, years=(2020, 2022, 2024)).set_index(
        ["State_Abbr", "Year"]
    )

    ut22 = ep.loc[("UT", 2022)]
    assert ut22["pworker_recruit_response_share"] == pytest.approx(0.90)
    assert ut22["pworker_recruit_voter_response_share"] == pytest.approx(900.0 / 126_235.0)
    assert pd.isna(ut22["pworker_recruit_difficult_jurisdiction_share"])
    assert pd.isna(ut22["pworker_recruit_difficult_voter_share"])

    for st in ("CT", "MT"):
        row = ep.loc[(st, 2024)]
        assert pd.isna(row["in_person_voters_per_pollworker"])
        assert row["in_person_voters_per_pollworker_not_available_share"] == pytest.approx(1.0)
        assert row["in_person_voters_per_pollworker_not_applicable_share"] == pytest.approx(0.0)

    pa22 = ep.loc[("PA", 2022)]
    assert pa22["in_person_voters_per_pollworker_not_available_share"] == pytest.approx(1.0)
    assert pa22["in_person_voters_per_pollworker_not_applicable_share"] == pytest.approx(0.0)

    # ND 2024: turnout-weighted DRE (100k/400k=0.25) & EPB (300k/400k=0.75) publish cleanly!
    nd24 = ep.loc[("ND", 2024)]
    assert nd24["paperless_dre_voter_share"] == pytest.approx(0.25)
    assert nd24["epb_voter_share"] == pytest.approx(0.75)
    assert pd.isna(nd24["paperless_dre_registered_voters"])
    assert pd.isna(nd24["epb_registered_voters"])

    # ND 2020: -66 guards keep new_pollworker_share and epb_voter_share completely NaN!
    nd20 = ep.loc[("ND", 2020)]
    for base in ("new_pollworker_share", "epb_voter_share"):
        for suf in (
            "",
            "_coverage_share",
            "_metric_coverage_share",
            "_voter_base_coverage_share",
            "_not_available_share",
            "_not_applicable_share",
        ):
            assert pd.isna(nd20[f"{base}{suf}"])
        assert int(nd20[f"{base}_reporting_jurisdictions"]) == 0

    # ND 2024 dropbox metrics: dropboxes_per_100k_registered gets not_applicable_share == 1.0!
    db = compute_dropbox_metrics(ts, years=(2024,)).set_index(["State_Abbr", "Year"])
    assert pd.isna(db.loc[("ND", 2024), "dropboxes_per_100k_registered"])
    assert db.loc[("ND", 2024), "dropboxes_per_100k_registered_not_applicable_share"] == (
        pytest.approx(1.0)
    )


def test_r3_mail_curing_2022_and_sdr_2018_minus66_guards_never_leak_false_not_available() -> None:
    """R3-1 MAJOR-2: 2022 mail_curing (mail_cure_tot=-66) and 2018 sdr_noed (-66) emit NaN."""
    ts = pd.DataFrame(
        [
            {
                "State_Full": "NEW YORK",
                "State_Abbr": "NY",
                "Year": 2022,
                "regist_tot": 500_000.0,
                "turnout_tot": 300_000.0,
                "mail_ret": 50_000.0,
                "turnout_mail": 49_000.0,
                "mail_cure_tot": -66.0,
                "mail_cure_count": -99.0,  # Active -99 in 2022 must NOT leak into 2024-only rates!
                "mail_cure_rej": -66.0,
            },
            {
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2018,
                "regist_tot": 500_000.0,
                "turnout_tot": 350_000.0,
                "sdr_tot": 10_000.0,
                "sdr_ed": 10_000.0,
                "sdr_noed": -66.0,
            },
        ]
    )
    mc = compute_mail_curing_metrics(ts, years=(2022,)).set_index(["State_Abbr", "Year"])
    ny22 = mc.loc[("NY", 2022)]
    for base in ("mail_cure_success_rate", "mail_cure_rejection_rate"):
        for suf in (
            "",
            "_coverage_share",
            "_metric_coverage_share",
            "_voter_base_coverage_share",
            "_not_available_share",
            "_not_applicable_share",
        ):
            assert pd.isna(ny22[f"{base}{suf}"])
        assert int(ny22[f"{base}_reporting_jurisdictions"]) == 0
    # Active 2022 metric cured_share_of_returned_mail DOES report -99 = 1.0!
    assert ny22["cured_share_of_returned_mail_not_available_share"] == pytest.approx(1.0)

    sdr = compute_sdr_metrics(ts, years=(2018,)).set_index(["State_Abbr", "Year"])
    wi18 = sdr.loc[("WI", 2018)]
    for suf in (
        "",
        "_coverage_share",
        "_metric_coverage_share",
        "_voter_base_coverage_share",
        "_not_available_share",
        "_not_applicable_share",
    ):
        assert pd.isna(wi18[f"sdr_non_election_day_share{suf}"])
    assert int(wi18["sdr_non_election_day_share_reporting_jurisdictions"]) == 0
    assert wi18["sdr_election_day_share"] == pytest.approx(1.0)


def test_r4_active_sibling_partitions_inperson_weight_fpca_denom_and_standalone_eric(
    tmp_path: Path,
) -> None:
    """R4-1/R4-2/R4-3/R4-4: active-sibling partitions, -99 propagation, weights, fpca_tot, ERIC."""
    # DRY cleanup checks (R4-3 Finding 5).
    assert not hasattr(topic_metrics_mod, "_pair_sum_exceeds_one")
    assert "zd0" not in topic_metrics_mod._RateSpec.__dataclass_fields__
    assert not hasattr(modules_mod, "_pair_sum_exceeds_one")

    # 1. SDR: NH/CT Election-Day-only (-88 noed) & NE/NC early-voting-only (-88 ed) publish cleanly,
    # while WY 2020 dual-publishable intersects cleanly AND propagates sibling -99 sentinel!
    sdr_ts = pd.DataFrame(
        [
            {
                "State_Full": "NEW HAMPSHIRE",
                "State_Abbr": "NH",
                "Year": 2024,
                "regist_tot": 900_000.0,
                "turnout_tot": 700_000.0,
                "sdr_tot": 50_000.0,
                "sdr_ed": 50_000.0,
                "sdr_noed": -88.0,
            },
            {
                "State_Full": "NORTH CAROLINA",
                "State_Abbr": "NC",
                "Year": 2024,
                "regist_tot": 7_000_000.0,
                "turnout_tot": 5_000_000.0,
                "sdr_tot": 100_000.0,
                "sdr_ed": -88.0,
                "sdr_noed": 100_000.0,
            },
            {
                "State_Full": "WYOMING",
                "State_Abbr": "WY",
                "Year": 2020,
                "regist_tot": 250_000.0,
                "turnout_tot": 200_000.0,
                "sdr_tot": 8_500.0,
                "sdr_ed": 6_000.0,
                "sdr_noed": 2_500.0,
            },
            {
                "State_Full": "WYOMING",
                "State_Abbr": "WY",
                "Year": 2020,
                "regist_tot": 30_000.0,
                "turnout_tot": 24_000.0,
                "sdr_tot": 1_500.0,
                "sdr_ed": 1_500.0,
                "sdr_noed": -99.0,
            },
        ]
    )
    sdr = compute_sdr_metrics(sdr_ts, years=(2020, 2024)).set_index(["State_Abbr", "Year"])
    assert sdr.loc[("NH", 2024), "sdr_election_day_share"] == pytest.approx(1.0)
    assert pd.isna(sdr.loc[("NH", 2024), "sdr_non_election_day_share"])
    assert sdr.loc[("NC", 2024), "sdr_non_election_day_share"] == pytest.approx(1.0)
    assert pd.isna(sdr.loc[("NC", 2024), "sdr_election_day_share"])
    wy20 = sdr.loc[("WY", 2020)]
    assert wy20["sdr_election_day_share"] + wy20["sdr_non_election_day_share"] == pytest.approx(1.0)
    assert bool(wy20["sdr_rate_exceeds_one_flag"]) is False
    assert wy20["sdr_election_day_share_not_available_share"] == pytest.approx(0.15)
    assert wy20["sdr_non_election_day_share_not_available_share"] == pytest.approx(0.15)

    # 2. Confirmation notices: partial-outcome state publishes active siblings; OH 2024 propagates
    # -99 across all 4 publishable outcomes; standalone build_all_modules attaches ERIC without PS.
    cn_ts = pd.DataFrame(
        [
            {
                "State_Full": "MARYLAND",
                "State_Abbr": "MD",
                "Year": 2024,
                "regist_tot": 4_000_000.0,
                "regist_actv": 3_800_000.0,
                "turnout_tot": 3_000_000.0,
                "confnotc_tot": 100_000.0,
                "confnotc_unret": 60_000.0,
                "confnotc_udeliv": 15_000.0,
                "confnotc_nochange": -99.0,
                "confnotc_update": -99.0,
            },
            {
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "Year": 2024,
                "regist_tot": 900_000.0,
                "regist_actv": 800_000.0,
                "turnout_tot": 600_000.0,
                "confnotc_tot": 90_000.0,
                "confnotc_unret": 54_000.0,
                "confnotc_udeliv": 9_000.0,
                "confnotc_nochange": 9_000.0,
                "confnotc_update": 9_000.0,
            },
            {
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "Year": 2024,
                "regist_tot": 100_000.0,
                "regist_actv": 90_000.0,
                "turnout_tot": 65_000.0,
                "confnotc_tot": 10_000.0,
                "confnotc_unret": 10_000.0,
                "confnotc_udeliv": 0.0,
                "confnotc_nochange": 0.0,
                "confnotc_update": -99.0,
            },
        ]
    )
    notices, _ = compute_confirmation_notice_metrics(cn_ts, years=(2024,))
    by_st = notices.set_index("State_Abbr")
    assert by_st.loc["MD", "confnotc_unreturned_share"] == pytest.approx(0.60)
    assert by_st.loc["MD", "confnotc_undeliverable_share"] == pytest.approx(0.15)
    assert pd.isna(by_st.loc["MD", "confnotc_nochange_share"])
    assert pd.isna(by_st.loc["MD", "confnotc_update_share"])
    assert bool(by_st.loc["MD", "eric_member_election_day"]) is True
    assert by_st.loc["OH", "eric_member_intercycle"] == "exited_mid_cycle"
    for col in (
        "confnotc_unreturned_share",
        "confnotc_undeliverable_share",
        "confnotc_nochange_share",
        "confnotc_update_share",
    ):
        assert by_st.loc["OH", f"{col}_not_available_share"] == pytest.approx(0.10)

    # Standalone compute_confirmation_notice_metrics without policy_survey still emits all 7 ERIC
    # columns, while build_all_modules writes only the 3 surviving module Parquets.
    assert set(ERIC_DERIVED_COLUMNS).issubset(set(notices.columns))
    standalone_ts = tmp_path / "timeseries.parquet"
    cn_ts.assign(
        FIPSCode=["2403100000", "3904900000", "3903500000"],
        Jurisdiction_Name=["MONTGOMERY", "FRANKLIN", "CUYAHOGA"],
    ).to_parquet(standalone_ts, index=False)
    mod_out = build_all_modules(
        timeseries_path=standalone_ts, out_dir=tmp_path / "mods", years=(2024,)
    )
    assert set(mod_out.keys()) == {
        "uocava_anomalies",
        "transparency_scorecard_state",
        "transparency_scorecard_jurisdiction",
    }

    # 3. UOCAVA: single-sibling ID 2022 publishes count_rate; partial fpca_tot=-99 reports -99!
    u_ts = pd.DataFrame(
        [
            _uocava_row(
                "IDAHO",
                "ID",
                2022,
                "ADA",
                "1600100000",
                regist_tot=300_000.0,
                turnout_tot=200_000.0,
                trans_tot=1_000.0,
                retrn_tot=800.0,
                count_tot=790.0,
                rej_tot=-99.0,
                fpca_tot=500.0,
                fpca_rej_tot=5.0,
            ),
            _uocava_row(
                "MONTANA",
                "MT",
                2022,
                "YELLOWSTONE",
                "3011100000",
                regist_tot=70_000.0,
                turnout_tot=50_000.0,
                fpca_tot=200.0,
                fpca_rej_tot=2.0,
            ),
            _uocava_row(
                "MONTANA",
                "MT",
                2022,
                "CASCADE",
                "3001300000",
                regist_tot=30_000.0,
                turnout_tot=20_000.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-77.0,
            ),
        ]
    )
    u_df, _ = compute_uocava_metrics(u_ts, years=(2022,))
    u_by_st = u_df.set_index("State_Abbr")
    assert u_by_st.loc["ID", "uocava_count_rate"] == pytest.approx(790.0 / 800.0)
    assert pd.isna(u_by_st.loc["ID", "uocava_rejection_rate"])
    assert u_by_st.loc["MT", "fpca_rejection_rate_not_available_share"] == pytest.approx(0.30)

    # 4. Mail curing: IN 2024 single-sibling rej publishes; AR 2024 partial cure_tot=-99 != 0.0!
    mc_ts = pd.DataFrame(
        [
            {
                "State_Full": "INDIANA",
                "State_Abbr": "IN",
                "Year": 2024,
                "regist_tot": 4_000_000.0,
                "turnout_tot": 2_800_000.0,
                "mail_ret": 200_000.0,
                "mail_cure_tot": 1_000.0,
                "mail_cure_count": -99.0,
                "mail_cure_rej": 8.0,
            },
            {
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2024,
                "regist_tot": 200_000.0,
                "turnout_tot": 120_000.0,
                "mail_ret": 20_000.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 60.0,
                "mail_cure_rej": 40.0,
            },
            {
                "State_Full": "ARKANSAS",
                "State_Abbr": "AR",
                "Year": 2024,
                "regist_tot": 800_000.0,
                "turnout_tot": 480_000.0,
                "mail_ret": 80_000.0,
                "mail_cure_tot": -99.0,
                "mail_cure_count": -99.0,
                "mail_cure_rej": -99.0,
            },
        ]
    )
    mc = compute_mail_curing_metrics(mc_ts, years=(2024,)).set_index("State_Abbr")
    assert pd.isna(mc.loc["IN", "mail_cure_success_rate"])
    assert mc.loc["IN", "mail_cure_rejection_rate"] == pytest.approx(8.0 / 1_000.0)
    assert mc.loc["AR", "mail_cure_success_rate_not_available_share"] == pytest.approx(0.80)
    assert mc.loc["AR", "mail_cure_rejection_rate_not_available_share"] == pytest.approx(0.80)

    # 5. Equipment: in_person_voters_per_pollworker uses non-circular fb_turn (AZ/CA pattern)
    # and partial pworker_tot=-99 reports voter-base -99 share (AL/GA pattern).
    ep_ts = pd.DataFrame(
        [
            {
                "State_Full": "ARIZONA",
                "State_Abbr": "AZ",
                "Year": 2022,
                "regist_tot": 700_000.0,
                "turnout_tot": 400_000.0,
                "turnout_ed": 70_000.0,
                "turnout_ev": 10_000.0,
                "pworker_tot": 1_600.0,
                "pworker_new": 400.0,
            },
            {
                "State_Full": "ARIZONA",
                "State_Abbr": "AZ",
                "Year": 2022,
                "regist_tot": 2_900_000.0,
                "turnout_tot": 1_600_000.0,
                "turnout_ed": 248_000.0,
                "turnout_ev": -99.0,
                "pworker_tot": 2_200.0,
                "pworker_new": 700.0,
            },
            {
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "regist_tot": 600_000.0,
                "turnout_tot": 400_000.0,
                "turnout_ed": 350_000.0,
                "turnout_ev": -88.0,
                "pworker_tot": 2_000.0,
                "pworker_new": 500.0,
            },
            {
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
                "regist_tot": 900_000.0,
                "turnout_tot": 600_000.0,
                "turnout_ed": 500_000.0,
                "turnout_ev": -88.0,
                "pworker_tot": -99.0,
                "pworker_new": -99.0,
            },
        ]
    )
    ep = compute_equipment_and_pollworker_metrics(ep_ts, years=(2022, 2024)).set_index(
        ["State_Abbr", "Year"]
    )
    az22 = ep.loc[("AZ", 2022)]
    assert pd.isna(az22["in_person_voters_per_pollworker"])
    assert az22["in_person_voters_per_pollworker_metric_coverage_share"] == pytest.approx(0.20)
    assert az22["in_person_voters_per_pollworker_not_available_share"] == pytest.approx(0.80)

    al24 = ep.loc[("AL", 2024)]
    assert pd.isna(al24["new_pollworker_share"])
    assert al24["new_pollworker_share_not_available_share"] == pytest.approx(0.60)


def test_r5_uocava_me_fpca_sentinels_rej_subitem_joint_mask_cycle_and_confrsn_qa() -> None:
    """R5-1 MAJOR-3/MINOR-3 & R5-3 WARNING [1]/NIT: ME FPCA, rej subitems, _mask_cycle, confrsn."""
    # 1. Maine UOCAVA-ME FPCA -88 (2020) and -99 (2022/2024) emit 1.0 without municipal dilution,
    #    while non-exempt AR 2024 stays on voter-base fallback!
    u_ts = pd.DataFrame(
        [
            _uocava_row(
                "MAINE",
                "ME",
                2020,
                "UOCAVA-ME",
                "23",
                regist_tot=-88.0,
                turnout_tot=-88.0,
                trans_tot=6_421.0,
                retrn_tot=5_701.0,
                count_tot=5_674.0,
                rej_tot=27.0,
                fpca_tot=-88.0,
                fpca_rej_tot=-88.0,
            ),
            _uocava_row(
                "MAINE",
                "ME",
                2020,
                "PORTLAND",
                "2300560545",
                regist_tot=50_000.0,
                turnout_tot=40_000.0,
                trans_tot=-88.0,
                retrn_tot=-88.0,
                count_tot=-88.0,
                rej_tot=-88.0,
                fpca_tot=-88.0,
                fpca_rej_tot=-88.0,
            ),
            _uocava_row(
                "MAINE",
                "ME",
                2024,
                "UOCAVA-ME",
                "23",
                regist_tot=-99.0,
                turnout_tot=6_589.0,
                trans_tot=6_745.0,
                retrn_tot=6_321.0,
                count_tot=6_309.0,
                rej_tot=12.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-99.0,
            ),
            _uocava_row(
                "MAINE",
                "ME",
                2024,
                "PORTLAND",
                "2300560545",
                regist_tot=50_000.0,
                turnout_tot=40_000.0,
                trans_tot=-99.0,
                retrn_tot=-99.0,
                count_tot=-99.0,
                rej_tot=-99.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-99.0,
            ),
            # 2. UOCAVA rej_late / rej_sign active-sibling joint subset (FL 2024 pattern):
            #    County A complete (90% of rej_tot); County B reports rej_sign but rej_late=-99.
            _uocava_row(
                "FLORIDA",
                "FL",
                2024,
                "MIAMI-DADE",
                "1208600000",
                regist_tot=900_000.0,
                turnout_tot=600_000.0,
                trans_tot=20_000.0,
                retrn_tot=15_000.0,
                count_tot=14_100.0,
                rej_tot=900.0,
                rej_late_tot=540.0,
                rej_sign_tot=180.0,
            ),
            _uocava_row(
                "FLORIDA",
                "FL",
                2024,
                "PARTIAL_COUNTY",
                "1200100000",
                regist_tot=100_000.0,
                turnout_tot=65_000.0,
                trans_tot=2_000.0,
                retrn_tot=1_500.0,
                count_tot=1_400.0,
                rej_tot=100.0,
                rej_late_tot=-99.0,
                rej_sign_tot=90.0,
            ),
            # Non-exempt state with partial fpca_tot=-99 stays on voter-base fallback (40%).
            _uocava_row(
                "ARKANSAS",
                "AR",
                2024,
                "PULASKI",
                "0511900000",
                regist_tot=600_000.0,
                turnout_tot=400_000.0,
                fpca_tot=500.0,
                fpca_rej_tot=5.0,
            ),
            _uocava_row(
                "ARKANSAS",
                "AR",
                2024,
                "BENTON",
                "0500700000",
                regist_tot=400_000.0,
                turnout_tot=260_000.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-77.0,
            ),
        ]
    )
    u_df, _ = compute_uocava_metrics(u_ts, years=(2020, 2024))
    u_sy = u_df.set_index(["State_Abbr", "Year"])

    assert u_sy.loc[("ME", 2020), "fpca_rejection_rate_not_applicable_share"] == pytest.approx(1.0)
    assert u_sy.loc[("ME", 2020), "fpca_rejection_rate_not_available_share"] == pytest.approx(0.0)
    assert u_sy.loc[("ME", 2024), "fpca_rejection_rate_not_available_share"] == pytest.approx(1.0)
    assert u_sy.loc[("ME", 2024), "fpca_rejection_rate_not_applicable_share"] == pytest.approx(0.0)
    assert u_sy.loc[("AR", 2024), "fpca_rejection_rate_not_available_share"] == pytest.approx(0.40)

    fl24 = u_sy.loc[("FL", 2024)]
    assert int(fl24["uocava_late_rejection_share_reporting_jurisdictions"]) == 1
    assert int(fl24["uocava_signature_rejection_share_reporting_jurisdictions"]) == 1
    assert fl24["uocava_late_rejection_share"] == pytest.approx(540.0 / 900.0)
    assert fl24["uocava_signature_rejection_share"] == pytest.approx(180.0 / 900.0)
    assert fl24["uocava_signature_rejection_share_not_available_share"] == pytest.approx(
        100.0 / 1_000.0
    )

    # 3. _mask_cycle masks null-year rows even when ONLY exclude_years is provided.
    vals = pd.Series([1.0, 2.0, 3.0], dtype="float64")
    yrs = pd.Series([2018, 2020, pd.NA], dtype=pd.ArrowDtype(pa.int64()))
    masked = topic_metrics_mod._mask_cycle(vals, yrs, exclude_years=(2018,))
    assert pd.isna(masked.iloc[0])
    assert masked.iloc[1] == pytest.approx(2.0)
    assert pd.isna(masked.iloc[2])

    # 4. Confirmation-notice reason breakdown emits sentinels + confrsn_sum_gt_one_flag.
    cn_ts = pd.DataFrame(
        [
            {
                "State_Full": "OHIO",
                "State_Abbr": "OH",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 350_000.0,
                "confnotc_tot": 1_000.0,
                "confrsn_moved": 700.0,
                "confrsn_novote": 400.0,  # sum = 1.10 > 1.0!
            },
            {
                "State_Full": "GEORGIA",
                "State_Abbr": "GA",
                "Year": 2024,
                "regist_tot": 500_000.0,
                "turnout_tot": 350_000.0,
                "confnotc_tot": 1_000.0,
                "confrsn_moved": 600.0,
                "confrsn_novote": 300.0,  # sum = 0.90 <= 1.0
            },
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "Year": 2024,
                "regist_tot": -88.0,
                "turnout_tot": 371_974.0,
                "confnotc_tot": -88.0,
            },
        ]
    )
    _, reasons = compute_confirmation_notice_metrics(cn_ts, years=(2024,))
    assert {
        "not_available_share",
        "not_applicable_share",
        "confrsn_sum_gt_one_flag",
    }.issubset(set(reasons.columns))
    assert reasons[reasons["State_Abbr"] == "OH"]["confrsn_sum_gt_one_flag"].all()
    assert (~reasons[reasons["State_Abbr"] == "GA"]["confrsn_sum_gt_one_flag"]).all()
    nd_r = reasons[reasons["State_Abbr"] == "ND"]
    assert np.allclose(nd_r["not_applicable_share"], 1.0)
    assert np.allclose(nd_r["not_available_share"], 0.0)


def test_r6_confrsn_cleaned_ledger_and_centralized_vzd_exclusion_across_modules() -> None:
    """R6 Root Causes 1 & 2: cleaned confrsn_* + wide ledger, and -88/-99 VZD exclusion."""
    # 1. Cleaned timeseries + wide sentinel matrix for confirmation-notice reason breakdowns:
    #    - AL 2024: confnotc_tot > 0, confrsn_undeliv=-99 -> not_available_share==1.0
    #    - NH 2024: confnotc_tot == 0, confrsn_moved=-88, confrsn_oth1..3=(-88,-77,-77) ->
    #      NOT verified zero, voter_base_coverage_share==0.0, not_applicable_share==1.0
    #    - AR 2024: mixed -99 / -88 on confrsn_oth1..3 & confrsn_undeliv, plus valid-skip -77 on
    #      confnotc_tot==0 (which IS credited as verified zero!).
    raw_cn = pd.DataFrame(
        [
            {
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "FIPSCode": "0100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "Year": 2024,
                "regist_tot": 50_000.0,
                "turnout_tot": 35_000.0,
                "confnotc_tot": 500.0,
                "confrsn_undeliv": -99.0,
                "confrsn_moved": -99.0,
                "confrsn_oth1": -99.0,
                "confrsn_oth2": -88.0,
                "confrsn_oth3": -77.0,
            },
            {
                "State_Full": "NEW HAMPSHIRE",
                "State_Abbr": "NH",
                "FIPSCode": "3300100000",
                "Jurisdiction_Name": "BELKNAP",
                "Year": 2024,
                "regist_tot": 40_000.0,
                "turnout_tot": 30_000.0,
                "confnotc_tot": 0.0,
                "confrsn_undeliv": -77.0,  # Valid skip on 0 notices -> verified zero!
                "confrsn_moved": -88.0,  # Statutory -88 on 0 notices -> NOT verified zero!
                "confrsn_oth1": -88.0,
                "confrsn_oth2": -77.0,
                "confrsn_oth3": -77.0,
            },
            # ME 2020 confnotc_undeliverable_share: confnotc_tot=0, confnotc_udeliv=-88 ->
            # voter_base_coverage_share==0.0, not_applicable_share==1.0 (NOT verified zero!).
            {
                "State_Full": "MAINE",
                "State_Abbr": "ME",
                "FIPSCode": "2300560545",
                "Jurisdiction_Name": "PORTLAND",
                "Year": 2020,
                "regist_tot": 50_000.0,
                "turnout_tot": 40_000.0,
                "confnotc_tot": 0.0,
                "confnotc_udeliv": -88.0,
                "confnotc_unret": 0.0,
                "confnotc_nochange": 0.0,
            },
        ]
    )
    raw_cn["eavs_row_id"] = assign_eavs_row_id(raw_cn)
    cleaned_cn, _, _, sent_cn = clean_sentinels_and_summarize(raw_cn)
    assert pd.isna(cleaned_cn.loc[0, "confrsn_undeliv"])
    assert pd.isna(cleaned_cn.loc[1, "confrsn_moved"])

    notices_cln, reasons_cln = compute_confirmation_notice_metrics(
        cleaned_cn, sentinels=sent_cn, years=(2020, 2024)
    )
    notices_raw, reasons_raw = compute_confirmation_notice_metrics(raw_cn, years=(2020, 2024))
    pd.testing.assert_frame_equal(notices_raw, notices_cln, check_dtype=False)
    pd.testing.assert_frame_equal(reasons_raw, reasons_cln, check_dtype=False)

    r_idx = reasons_cln.set_index(["State_Abbr", "reason_key"])
    assert r_idx.loc[("AL", "confrsn_undeliv"), "not_available_share"] == pytest.approx(1.0)
    assert r_idx.loc[("AL", "confrsn_other"), "not_available_share"] == pytest.approx(1.0)
    assert r_idx.loc[("NH", "confrsn_moved"), "voter_base_coverage_share"] == pytest.approx(0.0)
    assert r_idx.loc[("NH", "confrsn_moved"), "not_applicable_share"] == pytest.approx(1.0)
    assert r_idx.loc[("NH", "confrsn_other"), "voter_base_coverage_share"] == pytest.approx(0.0)
    assert r_idx.loc[("NH", "confrsn_other"), "not_applicable_share"] == pytest.approx(1.0)
    assert r_idx.loc[("NH", "confrsn_undeliv"), "voter_base_coverage_share"] == pytest.approx(1.0)

    me20_n = notices_cln.set_index(["State_Abbr", "Year"]).loc[("ME", 2020)]
    assert me20_n["confnotc_undeliverable_share_voter_base_coverage_share"] == pytest.approx(0.0)
    assert me20_n["confnotc_undeliverable_share_not_applicable_share"] == pytest.approx(1.0)

    # 2. Mail curing KS 2024 pattern: mail_cure_tot==0 & mail_cure_count/rej==-99 -> NOT VZD!
    raw_mc = pd.DataFrame(
        [
            {
                "State_Full": "KANSAS",
                "State_Abbr": "KS",
                "FIPSCode": "2009100000",
                "Jurisdiction_Name": "JOHNSON",
                "Year": 2024,
                "regist_tot": 450_000.0,
                "turnout_tot": 350_000.0,
                "mail_ret": 100_000.0,
                "turnout_mail": 99_000.0,
                "mail_cure_tot": 0.0,
                "mail_cure_count": -99.0,
                "mail_cure_rej": -99.0,
            }
        ]
    )
    raw_mc["eavs_row_id"] = assign_eavs_row_id(raw_mc)
    cleaned_mc, _, _, sent_mc = clean_sentinels_and_summarize(raw_mc)
    mc_out = compute_mail_curing_metrics(cleaned_mc, sentinels=sent_mc, years=(2024,)).iloc[0]
    assert mc_out["mail_cure_success_rate_voter_base_coverage_share"] == pytest.approx(0.0)
    assert mc_out["mail_cure_success_rate_not_available_share"] == pytest.approx(1.0)
    assert mc_out["mail_cure_rejection_rate_voter_base_coverage_share"] == pytest.approx(0.0)
    assert mc_out["mail_cure_rejection_rate_not_available_share"] == pytest.approx(1.0)

    # 3. UOCAVA AR 2024 pattern: rej_tot==0 & rej_sign==-99 -> excluded from VZD (cov=0.75 < 0.80,
    #    suppressed), while sibling rej_late (cov=1.0 via -77/0) stays publishable!
    raw_uoc = pd.DataFrame(
        [
            _uocava_row(
                "ARKANSAS",
                "AR",
                2024,
                "PULASKI",
                "0511900000",
                regist_tot=75_000.0,
                turnout_tot=50_000.0,
                trans_tot=1_000.0,
                retrn_tot=800.0,
                count_tot=700.0,
                rej_tot=100.0,
                rej_late_tot=40.0,
                rej_sign_tot=20.0,
            ),
            _uocava_row(
                "ARKANSAS",
                "AR",
                2024,
                "ZERO_REJ_DNA",
                "0500100000",
                regist_tot=25_000.0,
                turnout_tot=15_000.0,
                trans_tot=100.0,
                retrn_tot=80.0,
                count_tot=80.0,
                rej_tot=0.0,
                rej_late_tot=0.0,
                rej_sign_tot=-99.0,
            ),
        ]
    )
    raw_uoc["eavs_row_id"] = assign_eavs_row_id(raw_uoc)
    cleaned_uoc, _, _, sent_uoc = clean_sentinels_and_summarize(raw_uoc)
    u_out, _ = compute_uocava_metrics(cleaned_uoc, sentinels=sent_uoc, years=(2024,))
    ar24 = u_out.iloc[0]
    assert ar24["uocava_late_rejection_share"] == pytest.approx(0.40)
    assert pd.isna(ar24["uocava_signature_rejection_share"])
    assert ar24["uocava_signature_rejection_share_voter_base_coverage_share"] == pytest.approx(0.75)
    assert ar24["uocava_signature_rejection_share_not_available_share"] == pytest.approx(0.25)


def test_r7_strict_binomial_modules_vs_raw_retained_modules() -> None:
    """R7: strict-binomial N>D excluded on dropbox/curing/pollworkers; kept on SDR/UOCAVA/CN."""
    # 1. Dropbox: UT 2022/2024 large-county N>D suppresses state; KS 2022 tiny N>D stays live.
    ts_db = pd.DataFrame(
        [
            # UT 2022: Salt Lake valid (79% voter base), Washington misentry 42802 > 943 (21%)
            {
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "FIPSCode": "4903500000",
                "Jurisdiction_Name": "SALT LAKE COUNTY",
                "Year": 2022,
                "regist_tot": 790_000.0,
                "turnout_tot": 400_000.0,
                "turnout_mail": 350_000.0,
                "mail_ret": 350_000.0,
                "mail_ret_dropbox_tot": 175_000.0,
                "dropbox_tot": 25.0,
            },
            {
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "FIPSCode": "4905300000",
                "Jurisdiction_Name": "WASHINGTON COUNTY",
                "Year": 2022,
                "regist_tot": 210_000.0,
                "turnout_tot": 100_000.0,
                "turnout_mail": 90_000.0,
                "mail_ret": 943.0,
                "mail_ret_dropbox_tot": 42_802.0,
                "dropbox_tot": 17.0,
            },
            # KS 2022: Johnson valid (95% base), tiny Wallace 17 > 10 (5% base) -> stays published
            {
                "State_Full": "KANSAS",
                "State_Abbr": "KS",
                "FIPSCode": "2009100000",
                "Jurisdiction_Name": "JOHNSON COUNTY",
                "Year": 2022,
                "regist_tot": 95_000.0,
                "turnout_tot": 60_000.0,
                "turnout_mail": 10_000.0,
                "mail_ret": 10_000.0,
                "mail_ret_dropbox_tot": 2_855.0,
                "dropbox_tot": 10.0,
            },
            {
                "State_Full": "KANSAS",
                "State_Abbr": "KS",
                "FIPSCode": "2019900000",
                "Jurisdiction_Name": "WALLACE COUNTY",
                "Year": 2022,
                "regist_tot": 5_000.0,
                "turnout_tot": 3_000.0,
                "turnout_mail": 10.0,
                "mail_ret": 10.0,
                "mail_ret_dropbox_tot": 17.0,
                "dropbox_tot": 1.0,
            },
        ]
    )
    db = compute_dropbox_metrics(ts_db, years=(2022,)).set_index("State_Abbr")
    assert pd.isna(db.loc["UT", "dropbox_mail_return_share"])
    assert db.loc["UT", "dropbox_mail_return_share_coverage_share"] == pytest.approx(0.79)
    assert db.loc["KS", "dropbox_mail_return_share"] == pytest.approx(0.2855)
    assert db.loc["KS", "dropbox_mail_return_share_coverage_share"] == pytest.approx(0.95)

    # 2. Mail curing & new_pollworker_share exclude N>D rows.
    ts_strict = pd.DataFrame(
        [
            {
                "State_Full": "TEST",
                "State_Abbr": "TS",
                "FIPSCode": "9900100000",
                "Jurisdiction_Name": "GOOD",
                "Year": 2024,
                "regist_tot": 90_000.0,
                "turnout_tot": 60_000.0,
                "turnout_mail": 10_000.0,
                "mail_ret": 10_000.0,
                "mail_cure_tot": 1_000.0,
                "mail_cure_count": 700.0,
                "mail_cure_rej": 300.0,
                "pworker_tot": 200.0,
                "pworker_new": 40.0,
                "turnout_ed": 20_000.0,
                "turnout_ev": 10_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            },
            {
                "State_Full": "TEST",
                "State_Abbr": "TS",
                "FIPSCode": "9900300000",
                "Jurisdiction_Name": "BAD_GT",
                "Year": 2024,
                "regist_tot": 10_000.0,
                "turnout_tot": 6_000.0,
                "turnout_mail": 100.0,
                "mail_ret": 100.0,
                "mail_cure_tot": 50.0,
                "mail_cure_count": 150.0,
                "mail_cure_rej": 80.0,
                "pworker_tot": 20.0,
                "pworker_new": 50.0,
                "turnout_ed": 2_000.0,
                "turnout_ev": 1_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            },
        ]
    )
    mc = compute_mail_curing_metrics(ts_strict, years=(2024,)).iloc[0]
    assert mc["mail_cure_success_rate"] == pytest.approx(0.70)
    assert mc["mail_cure_rejection_rate"] == pytest.approx(0.30)
    assert mc["cured_share_of_returned_mail"] == pytest.approx(700.0 / 10_000.0)
    eq = compute_equipment_and_pollworker_metrics(ts_strict, years=(2024,)).iloc[0]
    assert eq["new_pollworker_share"] == pytest.approx(40.0 / 200.0)

    # 3. SDR (IL 2020 row shift), UOCAVA, and Confirmation Notices retain raw N>D rows.
    ts_raw = pd.DataFrame(
        [
            {
                "State_Full": "ILLINOIS",
                "State_Abbr": "IL",
                "FIPSCode": "1713700000",
                "Jurisdiction_Name": "MORGAN",
                "Year": 2020,
                "regist_tot": 50_000.0,
                "turnout_tot": 30_000.0,
                "sdr_tot": 993.0,
                "sdr_ed": 56.0,
                "sdr_noed": np.nan,
                "trans_tot": 100.0,
                "retrn_tot": 120.0,
                "count_tot": 100.0,
                "rej_tot": 10.0,
                "confnotc_tot": 100.0,
                "confnotc_unret": 120.0,
                "confnotc_udeliv": 10.0,
                "confnotc_nochange": 10.0,
                "confnotc_update": np.nan,
                "regist_actv": 45_000.0,
            },
            {
                "State_Full": "ILLINOIS",
                "State_Abbr": "IL",
                "FIPSCode": "1713900000",
                "Jurisdiction_Name": "MOULTRIE",
                "Year": 2020,
                "regist_tot": 50_000.0,
                "turnout_tot": 30_000.0,
                "sdr_tot": 130.0,
                "sdr_ed": 993.0,
                "sdr_noed": np.nan,
                "trans_tot": 100.0,
                "retrn_tot": 90.0,
                "count_tot": 80.0,
                "rej_tot": 5.0,
                "confnotc_tot": 100.0,
                "confnotc_unret": 50.0,
                "confnotc_udeliv": 10.0,
                "confnotc_nochange": 10.0,
                "confnotc_update": np.nan,
                "regist_actv": 45_000.0,
            },
        ]
    )
    sdr_out = compute_sdr_metrics(ts_raw, years=(2020,)).iloc[0]
    assert sdr_out["sdr_election_day_share"] == pytest.approx((56.0 + 993.0) / (993.0 + 130.0))
    uoc_out, _ = compute_uocava_metrics(ts_raw, years=(2020,))
    assert uoc_out.iloc[0]["uocava_return_rate"] == pytest.approx(210.0 / 200.0)
    assert bool(uoc_out.iloc[0]["uocava_rate_exceeds_one_flag"]) is True
    cn_out, _ = compute_confirmation_notice_metrics(ts_raw, years=(2020,))
    assert cn_out.iloc[0]["confnotc_unreturned_share"] == pytest.approx(170.0 / 200.0)


def test_r7_equipment_denom_sent_uocava_default_fb_and_active_sibling_88() -> None:
    """R7: DRE/EPB group-aligned denom_sent, UOCAVA default_fb, and active-sibling -88 alignment."""
    # 1. Equipment DRE/EPB: UT missing regist_tot=-99 reports non-zero DNA share; ND fallback
    #    to turnout_tot keeps not_applicable_share=0.0 (does NOT leak regist_tot=-88).
    raw_eq = pd.DataFrame(
        [
            {
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "FIPSCode": "4903500000",
                "Jurisdiction_Name": "SALT LAKE",
                "Year": 2024,
                "regist_tot": 800_000.0,
                "turnout_tot": 440_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
                "pworker_tot": 1_000.0,
                "pworker_new": 200.0,
                "turnout_ed": 50_000.0,
                "turnout_ev": 50_000.0,
            },
            {
                "State_Full": "UTAH",
                "State_Abbr": "UT",
                "FIPSCode": "4901100000",
                "Jurisdiction_Name": "DAVIS",
                "Year": 2024,
                "regist_tot": -99.0,
                "turnout_tot": 60_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
                "pworker_tot": 100.0,
                "pworker_new": 20.0,
                "turnout_ed": 5_000.0,
                "turnout_ev": 5_000.0,
            },
            {
                "State_Full": "NORTH DAKOTA",
                "State_Abbr": "ND",
                "FIPSCode": "3801700000",
                "Jurisdiction_Name": "CASS",
                "Year": 2024,
                "regist_tot": -88.0,
                "turnout_tot": 100_000.0,
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
                "pworker_tot": 500.0,
                "pworker_new": 100.0,
                "turnout_ed": 40_000.0,
                "turnout_ev": 30_000.0,
            },
        ]
    )
    raw_eq["eavs_row_id"] = assign_eavs_row_id(raw_eq)
    cln_eq, _, _, sent_eq = clean_sentinels_and_summarize(raw_eq)
    eq = compute_equipment_and_pollworker_metrics(
        cln_eq, sentinels=sent_eq, years=(2024,)
    ).set_index("State_Abbr")
    assert eq.loc["UT", "paperless_dre_voter_share_not_available_share"] == pytest.approx(
        60_000.0 / 500_000.0
    )
    assert eq.loc["UT", "epb_voter_share_not_available_share"] == pytest.approx(
        60_000.0 / 500_000.0
    )
    assert eq.loc["ND", "paperless_dre_voter_share_not_applicable_share"] == pytest.approx(0.0)
    assert eq.loc["ND", "epb_voter_share_not_applicable_share"] == pytest.approx(0.0)

    # 2. UOCAVA default_fb=trans.where(has_exempt, np.nan) applies to all 6 UOCAVA specs (Maine).
    raw_me = pd.DataFrame(
        [
            _uocava_row(
                "MAINE",
                "ME",
                2024,
                "UOCAVA-ME",
                "23",
                regist_tot=np.nan,
                turnout_tot=np.nan,
                trans_tot=5_000.0,
                retrn_tot=-99.0,
                count_tot=-99.0,
                rej_tot=-99.0,
                fpca_tot=-99.0,
                fpca_rej_tot=-99.0,
            ),
            _uocava_row(
                "MAINE",
                "ME",
                2024,
                "PORTLAND",
                "2300560545",
                regist_tot=50_000.0,
                turnout_tot=35_000.0,
                trans_tot=0.0,
                retrn_tot=-77.0,
                count_tot=-77.0,
                rej_tot=-77.0,
                fpca_tot=-77.0,
                fpca_rej_tot=-77.0,
            ),
        ]
    )
    raw_me["eavs_row_id"] = assign_eavs_row_id(raw_me)
    cln_me, _, _, sent_me = clean_sentinels_and_summarize(raw_me)
    me_uoc, _ = compute_uocava_metrics(cln_me, sentinels=sent_me, years=(2024,))
    assert me_uoc.iloc[0]["uocava_return_rate_not_available_share"] == pytest.approx(1.0)
    assert me_uoc.iloc[0]["uocava_count_rate_not_available_share"] == pytest.approx(1.0)

    # 3. Active-sibling -88 alignment: dual-publishable AR-like state excludes isolated -88 county
    #    from BOTH siblings & propagates -88, while NH-like statutory -88 SDR stays 100% live.
    raw_sib = pd.DataFrame(
        [
            _uocava_row(
                "ARKANSAS",
                "AR",
                2022,
                "PULASKI",
                "0511900000",
                regist_tot=90_000.0,
                turnout_tot=60_000.0,
                trans_tot=1_000.0,
                retrn_tot=900.0,
                count_tot=810.0,
                rej_tot=90.0,
            ),
            _uocava_row(
                "ARKANSAS",
                "AR",
                2022,
                "BAXTER",
                "0500500000",
                regist_tot=10_000.0,
                turnout_tot=6_000.0,
                trans_tot=120.0,
                retrn_tot=100.0,
                count_tot=100.0,
                rej_tot=-88.0,
            ),
        ]
    )
    raw_sib["eavs_row_id"] = assign_eavs_row_id(raw_sib)
    cln_sib, _, _, sent_sib = clean_sentinels_and_summarize(raw_sib)
    sib_uoc, _ = compute_uocava_metrics(cln_sib, sentinels=sent_sib, years=(2022,))
    ar22 = sib_uoc.iloc[0]
    assert int(ar22["uocava_count_rate_reporting_jurisdictions"]) == 1
    assert int(ar22["uocava_rejection_rate_reporting_jurisdictions"]) == 1
    assert ar22["uocava_count_rate"] == pytest.approx(810.0 / 900.0)
    assert ar22["uocava_rejection_rate"] == pytest.approx(90.0 / 900.0)
    assert ar22["uocava_count_rate_not_applicable_share"] == pytest.approx(100.0 / 1_000.0)
    assert ar22["uocava_rejection_rate_not_applicable_share"] == pytest.approx(100.0 / 1_000.0)

    # Single-publishable statutory -88 SDR (NH pattern) stays 100% published.
    raw_nh = pd.DataFrame(
        [
            {
                "State_Full": "NEW HAMPSHIRE",
                "State_Abbr": "NH",
                "FIPSCode": "3301100000",
                "Jurisdiction_Name": "MANCHESTER",
                "Year": 2024,
                "regist_tot": 70_000.0,
                "turnout_tot": 50_000.0,
                "sdr_tot": 4_000.0,
                "sdr_ed": 4_000.0,
                "sdr_noed": -88.0,
            }
        ]
    )
    raw_nh["eavs_row_id"] = assign_eavs_row_id(raw_nh)
    cln_nh, _, _, sent_nh = clean_sentinels_and_summarize(raw_nh)
    nh_sdr = compute_sdr_metrics(cln_nh, sentinels=sent_nh, years=(2024,)).iloc[0]
    assert nh_sdr["sdr_election_day_share"] == pytest.approx(1.0)
    assert pd.isna(nh_sdr["sdr_non_election_day_share"])


def test_r8_mail_curing_active_sibling_strict_binomial_parity_and_ghost_suppression() -> None:
    """R8 Finding 1: strict-binomial sibling intersection excludes asymmetric N>D rows & ghosts."""
    # 1. Asymmetric N>D row (10% weight: cure_count=15 > cure_tot=10, cure_rej=10 <= 10) must be
    #    excluded from BOTH siblings so reporting_jurisdictions match and sum <= 1.0.
    raw_asym = pd.DataFrame(
        [
            {
                "State_Full": "TEST",
                "State_Abbr": "TS",
                "FIPSCode": "9900100000",
                "Jurisdiction_Name": "BAD COUNTY",
                "Year": 2024,
                "regist_tot": 10_000.0,
                "turnout_tot": 5_000.0,
                "mail_ret": 500.0,
                "mail_cure_tot": 10.0,
                "mail_cure_count": 15.0,
                "mail_cure_rej": 10.0,
            },
            {
                "State_Full": "TEST",
                "State_Abbr": "TS",
                "FIPSCode": "9900300000",
                "Jurisdiction_Name": "GOOD A",
                "Year": 2024,
                "regist_tot": 45_000.0,
                "turnout_tot": 22_500.0,
                "mail_ret": 4_500.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 80.0,
                "mail_cure_rej": 20.0,
            },
            {
                "State_Full": "TEST",
                "State_Abbr": "TS",
                "FIPSCode": "9900500000",
                "Jurisdiction_Name": "GOOD B",
                "Year": 2024,
                "regist_tot": 45_000.0,
                "turnout_tot": 22_500.0,
                "mail_ret": 4_500.0,
                "mail_cure_tot": 100.0,
                "mail_cure_count": 80.0,
                "mail_cure_rej": 20.0,
            },
        ]
    )
    raw_asym["eavs_row_id"] = assign_eavs_row_id(raw_asym)
    cln_a, _, _, sent_a = clean_sentinels_and_summarize(raw_asym)
    res_a = compute_mail_curing_metrics(cln_a, sentinels=sent_a, years=(2024,)).iloc[0]
    assert int(res_a["mail_cure_success_rate_reporting_jurisdictions"]) == 2
    assert int(res_a["mail_cure_rejection_rate_reporting_jurisdictions"]) == 2
    assert res_a["mail_cure_success_rate"] == pytest.approx(0.80)
    assert res_a["mail_cure_rejection_rate"] == pytest.approx(0.20)
    assert bool(res_a["mail_cure_share_sum_exceeds_one_flag"]) is False

    # 2. Ghost-publishable sibling: cure_count has 85% naive cov but 60% strict cov (25% N>D),
    #    while cure_rej has 90% strict cov -> cure_count must NOT intersect and suppress cure_rej.
    raw_ghost = pd.DataFrame(
        [
            {
                "State_Full": "TEST",
                "State_Abbr": "TG",
                "FIPSCode": "9800100000",
                "Jurisdiction_Name": "CORE",
                "Year": 2024,
                "regist_tot": 60_000.0,
                "turnout_tot": 30_000.0,
                "mail_ret": 6_000.0,
                "mail_cure_tot": 60.0,
                "mail_cure_count": 48.0,
                "mail_cure_rej": 12.0,
            },
            {
                "State_Full": "TEST",
                "State_Abbr": "TG",
                "FIPSCode": "9800300000",
                "Jurisdiction_Name": "ND VIOLATOR",
                "Year": 2024,
                "regist_tot": 25_000.0,
                "turnout_tot": 12_500.0,
                "mail_ret": 2_500.0,
                "mail_cure_tot": 25.0,
                "mail_cure_count": 40.0,
                "mail_cure_rej": 5.0,
            },
            {
                "State_Full": "TEST",
                "State_Abbr": "TG",
                "FIPSCode": "9800500000",
                "Jurisdiction_Name": "REJ ONLY",
                "Year": 2024,
                "regist_tot": 15_000.0,
                "turnout_tot": 7_500.0,
                "mail_ret": 1_500.0,
                "mail_cure_tot": 15.0,
                "mail_cure_count": -99.0,
                "mail_cure_rej": 3.0,
            },
        ]
    )
    raw_ghost["eavs_row_id"] = assign_eavs_row_id(raw_ghost)
    cln_g, _, _, sent_g = clean_sentinels_and_summarize(raw_ghost)
    res_g = compute_mail_curing_metrics(cln_g, sentinels=sent_g, years=(2024,)).iloc[0]
    assert pd.isna(res_g["mail_cure_success_rate"])
    assert res_g["mail_cure_rejection_rate"] == pytest.approx(20.0 / 100.0)
    assert int(res_g["mail_cure_rejection_rate_reporting_jurisdictions"]) == 3


def test_state_topic_metrics_indexed_ratio_api_and_extract_value() -> None:
    """Verify all 6 (Year, State_Abbr)-indexed state-cycle ratio functions for mart_1..mart_5."""
    # 1. eavs.io.extract_value handles single column and multi-slot tuples with min_count=1.
    df_ev = pd.DataFrame({"a": [10.0, -99.0, np.nan], "b": [5.0, np.nan, np.nan]})
    s_single = extract_value(df_ev, "a")
    assert s_single.iloc[0] == pytest.approx(10.0)
    assert pd.isna(s_single.iloc[1]) and pd.isna(s_single.iloc[2])
    s_multi = extract_value(df_ev, ("a", "b"))
    assert s_multi.iloc[0] == pytest.approx(15.0)
    assert pd.isna(s_multi.iloc[1]) and pd.isna(s_multi.iloc[2])

    # 2. Multi-year synthetic timeseries (2020/2022/2024) exercising all 6 topics.
    raw = pd.DataFrame(
        [
            {
                **_uocava_row("GEORGIA", "GA", 2020, "FULTON", "1312100000"),
                "regist_tot": 90_000.0,
                "regist_actv": 82_000.0,
                "turnout_tot": 60_000.0,
                "turnout_ed": 20_000.0,
                "turnout_ev": 30_000.0,
                "mail_ret": 10_000.0,
                "mail_cure_tot": -66.0,
                "mail_cure_count": -66.0,
                "mail_cure_rej": -66.0,
                "dropbox_tot": -66.0,
                "mail_ret_dropbox_tot": -66.0,
                "confnotc_tot": 1_200.0,
                "confnotc_unret": 600.0,
                "confnotc_udeliv": 120.0,
                "confnotc_nochange": 240.0,
                "confnotc_update": -66.0,
                "sdr_tot": -88.0,
                "sdr_ed": -77.0,
                "sdr_noed": -77.0,
                "pworker_tot": 450.0,
                "pworker_new": -66.0,
                "pworker_recruit": "Somewhat difficult",
                "drenovvpat_use": 0.0,
                "epb_use": -66.0,
            },
            {
                **_uocava_row("GEORGIA", "GA", 2022, "FULTON", "1312100000"),
                "regist_tot": 100_000.0,
                "regist_actv": 90_000.0,
                "turnout_tot": 60_000.0,
                "turnout_ed": 20_000.0,
                "turnout_ev": 30_000.0,
                "mail_ret": 10_000.0,
                "mail_cure_tot": -66.0,
                "mail_cure_count": 200.0,
                "mail_cure_rej": -66.0,
                "dropbox_tot": 10.0,
                "mail_ret_dropbox_tot": 2_500.0,
                "confnotc_tot": 2_000.0,
                "confnotc_unret": 1_000.0,
                "confnotc_udeliv": 200.0,
                "confnotc_nochange": 300.0,
                "confnotc_update": -66.0,
                "sdr_tot": -88.0,
                "sdr_ed": -77.0,
                "sdr_noed": -77.0,
                "pworker_tot": 500.0,
                "pworker_new": 100.0,
                "pworker_recruit": "Very difficult",
                "drenovvpat_use": 0.0,
                "epb_use": -66.0,
            },
            {
                **_uocava_row("GEORGIA", "GA", 2024, "FULTON", "1312100000"),
                "regist_tot": 100_000.0,
                "regist_actv": 92_000.0,
                "turnout_tot": 70_000.0,
                "turnout_ed": 25_000.0,
                "turnout_ev": 35_000.0,
                "mail_ret": 10_000.0,
                "mail_cure_tot": 400.0,
                "mail_cure_count": 300.0,
                "mail_cure_rej": 100.0,
                "dropbox_tot": 20.0,
                "mail_ret_dropbox_tot": 3_000.0,
                "confnotc_tot": 2_000.0,
                "confnotc_unret": 1_000.0,
                "confnotc_udeliv": 200.0,
                "confnotc_nochange": 300.0,
                "confnotc_update": 100.0,
                "confrsn_moved": 1_200.0,
                "sdr_tot": 7_000.0,
                "sdr_ed": 4_200.0,
                "sdr_noed": 2_800.0,
                "pworker_tot": 600.0,
                "pworker_new": 150.0,
                "pworker_recruit": "Somewhat difficult",
                "drenovvpat_use": 0.0,
                "epb_use": 1.0,
            },
        ]
    )
    raw["eavs_row_id"] = assign_eavs_row_id(raw)
    cleaned, _, _, sent = clean_sentinels_and_summarize(raw)

    db = compute_dropbox_state_ratios(cleaned, sentinels=sent, years=(2022, 2024))
    mc = compute_mail_curing_state_ratios(cleaned, sentinels=sent, years=(2022, 2024))
    sdr = compute_sdr_state_ratios(cleaned, sentinels=sent, years=(2020, 2022, 2024))
    cn = compute_confirmation_notice_state_ratios(cleaned, sentinels=sent, years=(2020, 2022, 2024))
    cnr = compute_confirmation_notice_reason_shares(
        cleaned, sentinels=sent, years=(2020, 2022, 2024)
    )
    uoc = compute_uocava_state_ratios(cleaned, sentinels=sent, years=(2020, 2022, 2024))
    eq = compute_equipment_pollworker_state_ratios(
        cleaned, sentinels=sent, years=(2020, 2022, 2024)
    )

    expected_specs = (
        (db, DROPBOX_STATE_RATIO_COLUMNS, {(2022, "GA"), (2024, "GA")}),
        (mc, MAIL_CURING_STATE_RATIO_COLUMNS, {(2022, "GA"), (2024, "GA")}),
        (sdr, SDR_STATE_RATIO_COLUMNS, {(2020, "GA"), (2022, "GA"), (2024, "GA")}),
        (cn, CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS, {(2020, "GA"), (2022, "GA"), (2024, "GA")}),
        (uoc, UOCAVA_STATE_RATIO_COLUMNS, {(2020, "GA"), (2022, "GA"), (2024, "GA")}),
        (
            eq,
            EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS,
            {(2020, "GA"), (2022, "GA"), (2024, "GA")},
        ),
    )
    for frame, cols, expected_keys in expected_specs:
        assert frame.index.names == ["Year", "State_Abbr"]
        assert frame.index.is_unique
        assert tuple(frame.columns) == cols
        assert set(frame.index.tolist()) == expected_keys

    # Exact ratio spot-checks matching underlying domain formulas.
    assert db.loc[(2024, "GA"), "dropbox_mail_return_share"] == pytest.approx(0.30)
    assert db.loc[(2024, "GA"), "dropboxes_per_100k_registered"] == pytest.approx(20.0)
    assert mc.loc[(2024, "GA"), "mail_cure_success_rate"] == pytest.approx(0.75)
    assert mc.loc[(2024, "GA"), "mail_cure_rejection_rate"] == pytest.approx(0.25)
    assert mc.loc[(2022, "GA"), "cured_share_of_returned_mail"] == pytest.approx(0.02)
    assert pd.isna(mc.loc[(2022, "GA"), "mail_cure_success_rate"])
    assert pd.isna(sdr.loc[(2022, "GA"), "sdr_share_of_turnout"])
    assert sdr.loc[(2022, "GA"), "sdr_not_applicable_share"] == pytest.approx(1.0)
    assert sdr.loc[(2024, "GA"), "sdr_share_of_turnout"] == pytest.approx(0.10)
    assert sdr.loc[(2024, "GA"), "sdr_election_day_share"] == pytest.approx(0.60)
    assert sdr.loc[(2024, "GA"), "sdr_non_election_day_share"] == pytest.approx(0.40)
    assert cn.loc[(2024, "GA"), "confnotc_rate_of_registered"] == pytest.approx(0.02)
    assert cn.loc[(2024, "GA"), "confnotc_update_share"] == pytest.approx(0.05)
    assert pd.isna(cn.loc[(2022, "GA"), "confnotc_update_share"])
    assert cn.attrs["methodology_note"] == LIST_MAINTENANCE_METHODOLOGY_NOTE
    assert cnr.attrs["methodology_note"] == LIST_MAINTENANCE_METHODOLOGY_NOTE
    assert cnr.index.names == ["Year", "State_Abbr", "reason_key"]
    assert cnr.index.is_unique
    assert tuple(cnr.columns) == CONFIRMATION_NOTICE_REASON_COLUMNS
    assert cnr.loc[(2024, "GA", "confrsn_moved"), "share_of_notices"] == pytest.approx(0.60)
    assert uoc.loc[(2024, "GA"), "uocava_return_rate"] == pytest.approx(0.80)
    assert uoc.loc[(2024, "GA"), "uocava_count_rate"] == pytest.approx(75.0 / 80.0)
    assert eq.loc[(2024, "GA"), "in_person_voters_per_pollworker"] == pytest.approx(100.0)
    assert eq.loc[(2024, "GA"), "new_pollworker_share"] == pytest.approx(0.25)
    assert eq.loc[(2024, "GA"), "pworker_recruit_difficult_voter_share"] == pytest.approx(1.0)
    assert eq.loc[(2024, "GA"), "epb_voter_share"] == pytest.approx(1.0)
    assert pd.isna(eq.loc[(2022, "GA"), "epb_voter_share"])

    # Duplicate (Year, State_Abbr, reason_key) guard when conflicting State_Full labels exist.
    dup_ts = pd.concat(
        [
            cleaned[cleaned["Year"] == 2024],
            cleaned[cleaned["Year"] == 2024].assign(State_Full="GEORGIA_DUP"),
        ],
        ignore_index=True,
    )
    with pytest.raises(ValueError, match="duplicate.*reason_key"):
        compute_confirmation_notice_reason_shares(dup_ts, years=(2024,))

    # One-call convenience aggregator + years=None excludes pre-2022 from dropbox/mail_curing.
    bundle = compute_all_state_topic_ratios(cleaned, sentinels=sent, years=None)
    assert set(bundle.keys()) == {
        "dropbox",
        "mail_curing",
        "sdr",
        "confirmation_notices",
        "uocava",
        "equipment_pollworkers",
    }
    assert set(bundle["dropbox"].index.tolist()) == {(2022, "GA"), (2024, "GA")}
    assert set(bundle["mail_curing"].index.tolist()) == {(2022, "GA"), (2024, "GA")}
    pd.testing.assert_frame_equal(bundle["dropbox"], db)
    pd.testing.assert_frame_equal(bundle["mail_curing"], mc)
    pd.testing.assert_frame_equal(bundle["sdr"], sdr)
    pd.testing.assert_frame_equal(bundle["confirmation_notices"], cn)
    pd.testing.assert_frame_equal(bundle["uocava"], uoc)
    pd.testing.assert_frame_equal(bundle["equipment_pollworkers"], eq)

    # Pre-2022-only subset emits properly typed empty frames for dropbox/mail_curing.
    bundle_2020 = compute_all_state_topic_ratios(cleaned, sentinels=sent, years=(2020,))
    assert bundle_2020["dropbox"].empty
    assert tuple(bundle_2020["dropbox"].columns) == DROPBOX_STATE_RATIO_COLUMNS
    assert bundle_2020["mail_curing"].empty
    assert tuple(bundle_2020["mail_curing"].columns) == MAIL_CURING_STATE_RATIO_COLUMNS
    assert set(bundle_2020["sdr"].index.tolist()) == {(2020, "GA")}

    empty_ts = cleaned.iloc[0:0].copy()
    empty_bundle = compute_all_state_topic_ratios(empty_ts, years=(2024,))
    for key, cols in (
        ("dropbox", DROPBOX_STATE_RATIO_COLUMNS),
        ("mail_curing", MAIL_CURING_STATE_RATIO_COLUMNS),
        ("sdr", SDR_STATE_RATIO_COLUMNS),
        ("confirmation_notices", CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS),
        ("uocava", UOCAVA_STATE_RATIO_COLUMNS),
        ("equipment_pollworkers", EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS),
    ):
        assert empty_bundle[key].empty
        assert empty_bundle[key].index.names == ["Year", "State_Abbr"]
        assert tuple(empty_bundle[key].columns) == cols
    empty_cnr = compute_confirmation_notice_reason_shares(empty_ts, years=(2024,))
    assert empty_cnr.empty
    assert empty_cnr.attrs["methodology_note"] == LIST_MAINTENANCE_METHODOLOGY_NOTE
    assert empty_cnr.index.names == ["Year", "State_Abbr", "reason_key"]
    assert tuple(empty_cnr.columns) == CONFIRMATION_NOTICE_REASON_COLUMNS
