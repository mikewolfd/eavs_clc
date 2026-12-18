"""Tests for untapped EAVS domain modules (PR-6a + PR-6b)."""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from eavs.fips import assign_eavs_row_id
from eavs.modules import (
    LIST_MAINTENANCE_METHODOLOGY_NOTE,
    UOCAVA_QUARANTINE_REASON,
    build_jurisdiction_transparency_scorecard,
    build_state_transparency_scorecard,
    compute_confirmation_notice_metrics,
    compute_dropbox_metrics,
    compute_equipment_and_pollworker_metrics,
    compute_mail_curing_metrics,
    compute_sdr_metrics,
    compute_uocava_metrics,
    detect_uocava_cross_item_anomalies,
    detect_uocava_structural_quarantine,
    write_build_manifest,
)
from eavs.sentinels import CORE_RATE_COLUMNS, clean_sentinels_and_summarize, extract_sentinel_ledger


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


def test_every_sentinel_queried_column_in_modules_is_in_core_rate_columns() -> None:
    """P0-2 invariant: every column queried via sentinel helpers is extracted in ledger."""
    src_path = Path(__file__).resolve().parents[1] / "eavs" / "modules.py"
    tree = ast.parse(src_path.read_text(encoding="utf-8"))
    queried: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if (
                node.func.id in {"_col_sentinel", "sentinel_series_for_column"}
                and len(node.args) >= 2
            ):
                arg = node.args[1]
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    queried.add(arg.value)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "sent_cols":
                    if isinstance(node.value, (ast.Tuple, ast.List)):
                        for elt in node.value.elts:
                            if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                                queried.add(elt.value)
    assert queried, "Expected to discover sentinel-queried columns in eavs/modules.py"
    missing = sorted(queried - set(CORE_RATE_COLUMNS))
    assert not missing, (
        f"Columns queried for sentinels but absent from CORE_RATE_COLUMNS: {missing}"
    )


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

    ledger = extract_sentinel_ledger(arrow_raw)
    cleaned, _, _ = clean_sentinels_and_summarize(arrow_raw)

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

    out = compute_confirmation_notice_metrics(ts, years=(2022, 2024))
    assert out.attrs["methodology_note"] == LIST_MAINTENANCE_METHODOLOGY_NOTE
    by_sy = out.set_index(["State_Abbr", "Year"])

    ga22 = by_sy.loc[("GA", 2022)]
    assert ga22["confnotc_rate_of_registered"] == pytest.approx(0.10)
    assert ga22["confnotc_unreturned_share"] == pytest.approx(0.60)
    assert ga22["confnotc_undeliverable_share"] == pytest.approx(0.10)
    assert ga22["confnotc_nochange_share"] == pytest.approx(0.05)
    assert ga22["active_share_of_registered"] == pytest.approx(0.90)
    assert pd.isna(ga22["confnotc_update"])
    assert pd.isna(ga22["confnotc_update_share"])
    assert pd.isna(ga22["confrsn_moved_share"])

    ga24 = by_sy.loc[("GA", 2024)]
    assert ga24["confnotc_rate_of_registered"] == pytest.approx(0.20)
    assert ga24["confnotc_update_share"] == pytest.approx(0.15)
    assert ga24["confrsn_moved_share"] == pytest.approx(0.40)
    assert ga24["confrsn_novote_share"] == pytest.approx(0.20)
    assert ga24["confrsn_undeliv_share"] == pytest.approx(0.10)
    assert ga24["confrsn_routine_share"] == pytest.approx(0.05)
    assert ga24["confrsn_duplicate_share"] == pytest.approx(0.025)
    assert ga24["confrsn_other_share"] == pytest.approx(0.025)

    nd24 = by_sy.loc[("ND", 2024)]
    assert nd24["confnotc_rate_of_registered_not_applicable_share"] == pytest.approx(1.0)
    assert nd24["confnotc_unreturned_share_not_applicable_share"] == pytest.approx(1.0)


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
    la20 = out.loc[("LA", 2020)]
    assert la20["voters_per_pollworker"] == pytest.approx(200.0)
    assert pd.isna(la20["pworker_new"])
    assert pd.isna(la20["new_pollworker_share"])
    assert pd.isna(la20["epb_jurisdictions"])
    assert pd.isna(la20["epb_voter_share"])
    assert int(la20["paperless_dre_jurisdictions"]) == 1

    la24 = out.loc[("LA", 2024)]
    assert la24["voters_per_pollworker"] == pytest.approx(70_000.0 / 350.0)
    assert la24["new_pollworker_share"] == pytest.approx(70.0 / 350.0)
    assert int(la24["pworker_recruit_responding_jurisdictions"]) == 2
    assert int(la24["pworker_recruit_ambiguous_count"]) == 1
    assert la24["pworker_recruit_difficult_share"] == pytest.approx(0.50)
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
            "eavs_row_id": [
                "2024|WI|NA|DUP|1",
                "2024|WI|NA|DUP|1",
                "2024|WI|NA|DUP|1",
                "2024|WI|NA|DUP|1",
                "2024|WI|NA|DUP|2",
            ],
            "Year": [2024, 2024, 2024, 2024, 2024],
            "State_Abbr": ["WI", "WI", "WI", "WI", "WI"],
            "FIPSCode": [pd.NA, pd.NA, pd.NA, pd.NA, pd.NA],
            "Jurisdiction_Name": ["DUP", "DUP", "DUP", "DUP", "DUP"],
            "variable": ["sdr_tot", "mail_cure_tot", "epb_use", "dropbox_tot", "mail_cure_tot"],
            "sentinel_code": [-99, -88, -66, -77, -77],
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

    # Real repo root (worktree with .git file or repo with .git dir) resolves 40-hex SHA.
    repo_manifest = write_build_manifest(
        inputs={"raw_eavs": inp},
        outputs={"module_table": out_pq},
        out_path=tmp_path / "repo_manifest.json",
        generated_at=fixed_ts,
    )
    assert len(str(repo_manifest["git_sha"])) == 40

    with pytest.raises(FileNotFoundError):
        write_build_manifest(
            inputs={"missing": tmp_path / "does_not_exist.csv"},
            outputs={},
            out_path=tmp_path / "bad.json",
        )
