"""Tests for untapped EAVS domain modules (PR-6a: UOCAVA, Mail Curing, Drop Boxes)."""

from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from eavs.fips import assign_eavs_row_id
from eavs.modules import (
    UOCAVA_QUARANTINE_REASON,
    compute_dropbox_metrics,
    compute_mail_curing_metrics,
    compute_uocava_metrics,
    detect_uocava_cross_item_anomalies,
    detect_uocava_structural_quarantine,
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
