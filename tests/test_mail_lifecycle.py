"""Offline unit tests for Dream #4: 7-state mail lifecycle funnel, NC re-ingest, USPS SPM, & IMb."""

from __future__ import annotations

from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import sys
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
)
from companions.state_admin.mail_lifecycle_funnel import (
    DATASET_SPECS,
    MAIL_LIFECYCLE_FUNNEL_SCHEMA,
    MEREDITH_UNDERSTATEMENT_NOTE,
    _check_funnel_identity,
    build_nv_washoe_funnel_rows,
    build_seven_state_mail_funnel,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts" / "dreams" / "mail_lifecycle"


def _load_script_module(filename: str) -> Any:
    mod_path = SCRIPTS_DIR / filename
    mod_name = f"test_d4_{mod_path.stem}"
    spec = importlib.util.spec_from_file_location(mod_name, mod_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# 1. 8-Stage Funnel Accounting Identities & Meredith Caveats
# ---------------------------------------------------------------------------


def test_funnel_accounting_identities_and_violation_detection() -> None:
    """Accounting identity guard catches over-count, defect mismatch, and non-monotonicity."""
    valid_row = {
        "stage_1_requested": 1000,
        "stage_2_issued": 980,
        "stage_3_mailed": 980,
        "stage_4_returned": 800,
        "stage_5_flagged_defect": 50,
        "stage_6_cured_or_substituted": 20,
        "stage_6a_cured_accepted": 20,
        "stage_6b_substituted_in_person": 0,
        "stage_7_counted": 770,
        "stage_8_rejected_total": 30,
        "rej_postal_late": 12,
        "rej_signature_mismatch": 8,
        "rej_signature_missing": 4,
        "rej_envelope_objective": 5,
        "rej_other_admin": 1,
        "arrival_share_by_t7": 0.60,
        "arrival_share_by_t3": 0.85,
        "arrival_share_by_t1": 0.94,
        "arrival_share_by_t0": 0.99,
    }
    assert _check_funnel_identity(valid_row) is True

    # Counted + rejected > returned -> FAIL
    bad_over = dict(valid_row, stage_7_counted=780, stage_8_rejected_total=30)
    assert _check_funnel_identity(bad_over) is False

    # Defect sub-buckets do not sum to stage_8_rejected_total -> FAIL
    bad_defect_sum = dict(valid_row, rej_postal_late=15)
    assert _check_funnel_identity(bad_defect_sum) is False

    # Non-monotonic arrival curve (T-7 > T-3) -> FAIL
    bad_curve = dict(valid_row, arrival_share_by_t7=0.90, arrival_share_by_t3=0.80)
    assert _check_funnel_identity(bad_curve) is False

    # Negative count -> FAIL
    bad_neg = dict(valid_row, rej_other_admin=-1, stage_8_rejected_total=28)
    assert _check_funnel_identity(bad_neg) is False


# ---------------------------------------------------------------------------
# 2. Washoe NV Mail-Only vs Drop Box & UOCAVA Separation
# ---------------------------------------------------------------------------


def test_washoe_nv_mail_only_excludes_dropbox_and_uocava_and_deduplicates() -> None:
    """Washoe domestic_mail strictly keeps voting_method=='Mail' and isolates Drop Box & UOCAVA."""
    washoe_rows = [
        # Voter 1: Domestic Mail, multi-snapshot Mailed -> Cure Needed -> Accepted CURED (T-8)
        {
            "voter_hmac": "v1",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-10-20",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Mailed",
            "cure_status": "NONE",
            "status_reason": "",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": None,
        },
        {
            "voter_hmac": "v1",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-10-27",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Signature Cure Needed",
            "cure_status": "CURE_NEEDED",
            "status_reason": "SIGNATURE DOES NOT MATCH",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-10-26",
        },
        {
            "voter_hmac": "v1",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-01",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Accepted",
            "cure_status": "CURED",
            "status_reason": "CURED - PHONE CALL",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-10-26",
        },
        # Overlapping signature_cure row for Voter 1 MUST NOT double-count!
        {
            "voter_hmac": "v1",
            "election": "2026_general",
            "report_type": "signature_cure",
            "last_snapshot_date": "2026-10-27",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Signature Cure Needed",
            "cure_status": "CURE_NEEDED",
            "status_reason": "SIGNATURE DOES NOT MATCH",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-10-26",
        },
        # Voter 2: Domestic Mail, rejected TOO LATE W/POSTMARK (post-Election Day 2026-11-08)
        {
            "voter_hmac": "v2",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-10",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Contact County Clerk",
            "cure_status": "NONE",
            "status_reason": "TOO LATE W/POSTMARK",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-11-08",
        },
        # Voter 3: Domestic Mail, rejected SIGNATURE DOES NOT MATCH (T-2 = 2026-11-01)
        {
            "voter_hmac": "v3",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-12",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Rejected",
            "cure_status": "CURE_NEEDED",
            "status_reason": "SIGNATURE DOES NOT MATCH",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-11-01",
        },
        # Voter 4: Domestic Mail, rejected NO SIGNATURE (T-0 = 2026-11-03)
        {
            "voter_hmac": "v4",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-12",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Signature Cure Needed",
            "cure_status": "CURE_NEEDED",
            "status_reason": "NO SIGNATURE",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-11-03",
        },
        # Voter 5: Domestic Mail, Returned Undeliverable
        {
            "voter_hmac": "v5",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-10-28",
            "uocava_flag": False,
            "voting_method": "Mail",
            "ballot_status": "Returned Undeliverable",
            "cure_status": "NONE",
            "status_reason": "UNDELIVERABLE",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": None,
        },
        # Voters 6 & 7: DROP BOX returns (MUST be excluded from domestic_mail & counted explicitly!)
        {
            "voter_hmac": "v6",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-04",
            "uocava_flag": False,
            "voting_method": "Drop Box",
            "ballot_status": "Accepted",
            "cure_status": "NONE",
            "status_reason": "MANUAL SIG VER",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-11-03",
        },
        {
            "voter_hmac": "v7",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-04",
            "uocava_flag": False,
            "voting_method": "Drop Box",
            "ballot_status": "Accepted",
            "cure_status": "NONE",
            "status_reason": "AUTO SIG VER",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": "2026-11-03",
        },
        # Voter 8: Mail_UOCAVA (MUST be isolated into uocava_mail, NOT domestic_mail!)
        {
            "voter_hmac": "v8",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-11-02",
            "uocava_flag": True,
            "voting_method": "Mail_UOCAVA",
            "ballot_status": "Accepted",
            "cure_status": "NONE",
            "status_reason": "MANUAL SIG VER",
            "ballot_mail_date": "2026-09-20",
            "ballot_returned_date": "2026-10-20",
        },
        # Voter 9: Surrendered_In_Person (tracked in stage_6b_substituted_in_person!)
        {
            "voter_hmac": "v9",
            "election": "2026_general",
            "report_type": "mail_ballot_detail",
            "last_snapshot_date": "2026-10-25",
            "uocava_flag": False,
            "voting_method": "Surrendered_In_Person",
            "ballot_status": "Surrendered and Voted in Person",
            "cure_status": "NONE",
            "status_reason": "VOTED IN PERSON",
            "ballot_mail_date": "2026-10-10",
            "ballot_returned_date": None,
        },
    ]

    rows = build_nv_washoe_funnel_rows(pd.DataFrame(washoe_rows))
    by_chan = {r["mail_channel"]: r for r in rows}
    assert set(by_chan.keys()) == {"domestic_mail", "uocava_mail"}

    dom = by_chan["domestic_mail"]
    assert dom["funnel_identity_ok"] is True
    assert dom["excluded_dropbox_returns"] == 2
    assert dom["excluded_uocava_returns"] == 1
    assert dom["stage_4_returned"] == 4  # v1, v2, v3, v4 ONLY (no Drop Box, no UOCAVA!)
    assert dom["stage_7_counted"] == 1  # v1 (cured!)
    assert dom["stage_6a_cured_accepted"] == 1
    assert dom["stage_6b_substituted_in_person"] == 1  # v9
    assert dom["stage_5_flagged_defect"] == 4  # v1, v2, v3, v4
    assert dom["stage_8_rejected_total"] == 3  # v2 late, v3 sig mismatch, v4 no sig
    assert dom["rej_postal_late"] == 1
    assert dom["rej_signature_mismatch"] == 1
    assert dom["rej_signature_missing"] == 1
    assert dom["rej_envelope_objective"] == 0
    assert dom["attrition_undeliverable"] == 1  # v5
    # Mail-only arrival curve across 4 returned mail ballots:
    # v1=T-8 (<=T-7), v3=T-2 (<=T-3? no, T-2 is in T-3..T-2 -> share_by_t3=2/4=0.5),
    # v4=T-0 (share_by_t0=3/4=0.75), v2=post (0.25)
    assert dom["arrival_curve_n"] == 4
    assert dom["arrival_share_by_t7"] == pytest.approx(0.25)
    assert dom["arrival_share_by_t3"] == pytest.approx(0.50)
    assert dom["arrival_share_by_t0"] == pytest.approx(0.75)
    assert dom["arrival_share_post_t0"] == pytest.approx(0.25)
    assert dom["lost_votes_understatement_flag"] is True
    assert "47%" in dom["lost_votes_understatement_note"]

    uo = by_chan["uocava_mail"]
    assert uo["stage_4_returned"] == 1
    assert uo["stage_7_counted"] == 1


# ---------------------------------------------------------------------------
# 3. Unified 7-State Funnel + ODCS v3.2.0 Arrow Parity
# ---------------------------------------------------------------------------


def test_seven_state_funnel_harmonization_and_odcs_parity(tmp_path: Path) -> None:
    """All 7 states harmonize into MAIL_LIFECYCLE_FUNNEL_SCHEMA with exact ODCS v3.2.0 parity."""
    nc_df = pd.DataFrame(
        [
            {
                "Year": 2024,
                "election_date": "2024-11-05",
                "State_Abbr": "NC",
                "county_fips_2022": "37183",
                "county_name": "WAKE",
                "mail_channel": "domestic_mail",
                "ballots_requested": 1000,
                "ballots_sent": 990,
                "ballots_returned": 800,
                "ballots_accepted": 780,
                "ballots_cured": 15,
                "ballots_flagged_defect": 35,
                "ballots_rejected_total": 20,
                "rej_postal_late": 10,
                "rej_signature_mismatch": 0,
                "rej_signature_missing": 0,
                "rej_envelope_objective": 8,
                "rej_other_admin": 2,
                "ballots_undeliverable": 5,
                "ballots_spoiled_or_cancelled": 10,
                "returned_with_dates": 800,
                "share_arrived_by_t7": 0.65,
                "share_arrived_by_t3": 0.88,
                "share_arrived_by_t1": 0.94,
                "share_arrived_by_t0": 0.99,
                "share_arrived_post_eday": 0.01,
                "median_send_to_return_days": 16.0,
            }
        ]
    )
    nv_df = pd.DataFrame(
        [
            {
                "voter_hmac": "nv1",
                "election": "2026_general",
                "report_type": "mail_ballot_detail",
                "last_snapshot_date": "2026-11-05",
                "uocava_flag": False,
                "voting_method": "Mail",
                "ballot_status": "Accepted",
                "cure_status": "NONE",
                "status_reason": "AUTO SIG VER",
                "ballot_mail_date": "2026-10-10",
                "ballot_returned_date": "2026-10-25",
            }
        ]
    )
    me_df = pd.DataFrame(
        [
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Portland",
                "county_code": "1",
                "county_fips_2022": "23005",
                "party": "D",
                "ballot_type": "RB",
                "req_type": "OR",
                "issued_type": "MV",
                "rec_type": "MA",
                "ballot_status": "ACT",
                "challenge_flag": "",
                "rejection_reason": "",
                "ballot_count": 200,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Portland",
                "county_code": "1",
                "county_fips_2022": "23005",
                "party": "D",
                "ballot_type": "RB",
                "req_type": "OR",
                "issued_type": "MV",
                "rec_type": "DB",
                "ballot_status": "ACT",
                "challenge_flag": "",
                "rejection_reason": "",
                "ballot_count": 500,
            },
        ]
    )
    ga_df = pd.DataFrame(
        [
            {
                "Year": 2026,
                "State_Abbr": "GA",
                "county_fips_2022": "13121",
                "county_name": "FULTON",
                "application_status": "A",
                "ballot_status": "A",
                "status_reason": None,
                "ballot_style": "ABSENTEE BY MAIL",
                "voter_count": 500,
            },
            {
                "Year": 2026,
                "State_Abbr": "GA",
                "county_fips_2022": "13121",
                "county_name": "FULTON",
                "application_status": "A",
                "ballot_status": "R",
                "status_reason": "REJECTED - BALLOT RECEIVED AFTER DEADLINE",
                "ballot_style": "ABSENTEE BY MAIL",
                "voter_count": 10,
            },
            # Early in-person MUST be excluded
            {
                "Year": 2026,
                "State_Abbr": "GA",
                "county_fips_2022": "13121",
                "county_name": "FULTON",
                "application_status": "A",
                "ballot_status": "A",
                "status_reason": "APPLICATION ACCEPTED",
                "ballot_style": "EARLY IN-PERSON",
                "voter_count": 99999,
            },
        ]
    )
    pa_df = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "PA",
                "county_fips_2022": "42101",
                "county_name": "PHILADELPHIA",
                "party": "DEM",
                "ballot_application_disposition": "Approved",
                "disposition_reason": "APPR - ID VERIFIED",
                "id_verified": True,
                "ballot_status": "Vote Recorded",
                "ballot_status_reason": "RECORD - BALLOT RETURNED",
                "ballot_count": 900,
            },
            {
                "Year": 2024,
                "State_Abbr": "PA",
                "county_fips_2022": "42101",
                "county_name": "PHILADELPHIA",
                "party": "DEM",
                "ballot_application_disposition": "Approved",
                "disposition_reason": "APPR - ID VERIFIED",
                "id_verified": True,
                "ballot_status": "Cancelled",
                "ballot_status_reason": "CANC - NO SECRECY ENVELOPE",
                "ballot_count": 25,
            },
        ]
    )
    fl_eavs_df = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "FIPSCode": "1208600000",
                "Jurisdiction_Name": "MIAMI-DADE COUNTY",
                "mail_trans_tot": 2000,
                "mail_ret": 1500,
                "mail_count": 1480,
                "mail_rej_tot": 20,
                "mail_cure_tot": 40,
                "mail_cure_count": 25,
                "mail_undel": 30,
                "mail_spoil": 20,
                "mail_unret": 450,
                "mail_ret_dropbox_tot": 300,
                "mail_rej_late": 9,
                "mail_rej_nomatchsign": 6,
                "mail_rej_novotersign": 3,
                "mail_rej_unofenvel": 1,
            }
        ]
    )
    ca_df = pd.DataFrame(
        [
            {
                "Year": 2024,
                "election_label": "2024_november-general-2024",
                "report_as_of_date": "2024-12-10",
                "State_Abbr": "CA",
                "county_fips_2022": "06037",
                "county_name": "Los Angeles",
                "vbm_issued": 5000,
                "vbm_returned": 3000,
                "vbm_accepted": 2950,
                "vbm_rejected": 50,
                "rej_voter_already_voted": 2,
                "rej_ballot_missing_from_envelope": 3,
                "rej_multiple_ballots_in_envelope": 1,
                "rej_not_received_on_time": 18,
                "rej_missing_or_incorrect_address": 0,
                "rej_no_voter_signature": 6,
                "rej_non_matching_signature": 20,
                "rej_no_id_provided": 0,
                "rej_contact_county_other": 0,
            }
        ]
    )

    funnel = build_seven_state_mail_funnel(
        nc_arrival_df=nc_df,
        nv_washoe_panel_df=nv_df,
        me_summary_df=me_df,
        me_muni_county_map={"PORTLAND": ("23005", "CUMBERLAND")},
        ga_summary_df=ga_df,
        pa_sure_df=pa_df,
        fl_eavs_df=fl_eavs_df,
        ca_votecal_df=ca_df,
    )
    assert set(funnel["State_Abbr"].unique()) == {"NC", "NV", "ME", "GA", "PA", "FL", "CA"}
    assert funnel["funnel_identity_ok"].all()
    assert funnel["lost_votes_understatement_flag"].all()
    assert (funnel["lost_votes_understatement_note"] == MEREDITH_UNDERSTATEMENT_NOTE).all()
    # ME excluded_dropbox_returns == 500, GA excluded 99,999 Early In-Person
    me_row = funnel[funnel["State_Abbr"] == "ME"].iloc[0]
    assert int(me_row["excluded_dropbox_returns"]) == 500
    assert int(me_row["stage_4_returned"]) == 200
    ga_row = funnel[funnel["State_Abbr"] == "GA"].iloc[0]
    assert int(ga_row["stage_4_returned"]) == 510
    assert int(ga_row["rej_postal_late"]) == 10

    out_pq = tmp_path / "mail_lifecycle_funnel_7state.parquet"
    write_parquet_with_receipt(
        funnel,
        out_pq,
        source_urls=["https://example.org/test"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    verify_parquet_receipt(out_pq)
    contract = build_odcs_contract_from_parquet(
        out_pq, DATASET_SPECS["mail_lifecycle_funnel_7state"]
    )
    assert_odcs_arrow_parity(out_pq, contract)
    assert_odcs_arrow_parity(
        MAIL_LIFECYCLE_FUNNEL_SCHEMA,
        build_odcs_contract(
            MAIL_LIFECYCLE_FUNNEL_SCHEMA, DATASET_SPECS["mail_lifecycle_funnel_7state"]
        ),
    )


# ---------------------------------------------------------------------------
# 4. NC Re-Ingest: ISO Dates, Genuine UOCAVA, & k>=11 Complementary Suppression
# ---------------------------------------------------------------------------


def test_nc_reingest_iso_dates_uocava_and_k11_complementary_suppression(tmp_path: Path) -> None:
    """NC stream preserves ISO dates, flags genuine UOCAVA, and enforces k>=11 suppression."""
    nc_mod = _load_script_module("reingest_nc_mail_dates.py")
    assert nc_mod.parse_nc_iso_date("10/25/2024") == "2024-10-25"
    assert nc_mod.parse_nc_iso_date("2026-11-03") == "2026-11-03"
    assert nc_mod.parse_nc_iso_date("00/00/0000") is None

    assert nc_mod.classify_nc_uocava("MAIL", "E-MAIL") is True
    assert nc_mod.classify_nc_uocava("MAIL", "MAIL", ballot_mail_state="AE") is True
    assert nc_mod.classify_nc_uocava("MAIL", "MAIL", ballot_mail_state="NC") is False
    assert nc_mod.classify_nc_uocava("EARLY VOTING", "IN PERSON") is False

    # Build synthetic NC CSV with 15 WHITE/NL + 3 BLACK/NL (k<11 primary!) + 20 ASIAN/NL
    # Only 1 cell is primary-suppressed -> next-smallest positive cell (WHITE, 15) MUST become
    # complementary-suppressed so county totals cannot be differenced to recover 3!
    csv_path = tmp_path / "absentee_test.csv"
    header = (
        "county_desc,voter_reg_num,ncid,voter_last_name,voter_first_name,race,ethnicity,"
        "gender,age,voter_street_address,ballot_mail_state,other_city_state_zip,election_dt,"
        "voter_party_code,precinct_desc,ballot_req_delivery_type,ballot_req_type,"
        "ballot_send_dt,ballot_rtn_dt,ballot_rtn_status,mail_veri_status\n"
    )
    lines = [header]
    # 15 WHITE domestic mail
    for i in range(15):
        lines.append(
            f"WAKE,100{i},NC{i:06d},DOE,JANE,WHITE,NOT HISPANIC OR NOT LATINO,F,42,"
            f"123 MAIN ST,NC,,11/05/2024,UNA,P01,MAIL,MAIL,"
            f"10/01/2024,10/20/2024,ACCEPTED,VERIFIED\n"
        )
    # 3 BLACK domestic mail (k < 11 -> primary!)
    for i in range(3):
        lines.append(
            f"WAKE,200{i},NCB{i:05d},SMITH,JOHN,BLACK or AFRICAN AMERICAN,"
            f"NOT HISPANIC OR NOT LATINO,M,35,456 OAK ST,NC,,11/05/2024,DEM,P01,MAIL,MAIL,"
            f"10/01/2024,11/07/2024,RETURNED AFTER DEADLINE,VERIFIED\n"
        )
    # 20 ASIAN domestic mail (should remain unsuppressed after WHITE becomes complementary!)
    for i in range(20):
        lines.append(
            f"WAKE,300{i},NCA{i:05d},LIN,MEI,ASIAN,NOT HISPANIC OR NOT LATINO,F,29,"
            f"789 PINE ST,NC,,11/05/2024,UNA,P01,MAIL,MAIL,"
            f"10/01/2024,10/25/2024,ACCEPTED - CURED,VERIFIED\n"
        )
    # 2 UOCAVA E-MAIL + 2 EARLY VOTING (Early Voting must stay out of mail arrival curves!)
    for i in range(2):
        lines.append(
            f"WAKE,400{i},NCU{i:05d},MIL,PAT,WHITE,UNDESIGNATED,M,26,"
            f"APO AE 09001,AE,,11/05/2024,UNA,P01,E-MAIL,MAIL,"
            f"09/25/2024,10/15/2024,ACCEPTED,VERIFIED\n"
        )
        lines.append(
            f"WAKE,500{i},NCE{i:05d},EV,SAM,WHITE,UNDESIGNATED,F,55,"
            f"100 ELM ST,NC,,11/05/2024,REP,P01,IN PERSON,EARLY VOTING,"
            f"10/20/2024,10/20/2024,ACCEPTED,\n"
        )
    csv_path.write_text("".join(lines), encoding="utf-8")

    priv_pq = tmp_path / "priv_nc.parquet"
    acc = nc_mod._MailArrivalAccumulator()
    pepper = b"0" * 32
    writer = pq.ParquetWriter(priv_pq, nc_mod.PRIVATE_NC_PANEL_SCHEMA, compression="zstd")
    try:
        diag = nc_mod.stream_nc_absentee_source(
            csv_path,
            year=2024,
            election_date_iso="2024-11-05",
            source_dataset_id="nc_test",
            pepper=pepper,
            hmac_fn=lambda st, vid, *, pepper: f"hmac_{st}_{vid}",
            age_band_fn=lambda a: "40-44" if a else None,
            writer=writer,
            accumulator=acc,
        )
    finally:
        writer.close()

    assert diag["rows_written"] == 42
    assert diag["uocava_rows"] == 2
    assert diag["mail_rows"] == 40  # excludes 2 EARLY VOTING rows!

    priv_df = pd.read_parquet(priv_pq)
    assert "voter_first_name" not in priv_df.columns
    assert "voter_street_address" not in priv_df.columns
    assert int(priv_df["uocava_flag"].sum()) == 2
    assert priv_df["ballot_send_dt"].notna().all()
    assert priv_df["ballot_rtn_dt"].notna().all()

    county_df = acc.build_county_dataframe()
    assert_entity_grain_pii_clean(county_df, entity_grain="voter_aggregate")
    dom_row = county_df[county_df["mail_channel"] == "domestic_mail"].iloc[0]
    assert int(dom_row["ballots_returned"]) == 38
    assert int(dom_row["rej_postal_late"]) == 3
    assert int(dom_row["ballots_cured"]) == 20

    race_df = acc.build_county_race_k11_dataframe()
    assert_entity_grain_pii_clean(race_df, entity_grain="voter_aggregate")
    dom_race = race_df[race_df["mail_channel"] == "domestic_mail"].set_index("race")
    assert dom_race.loc["BLACK OR AFRICAN AMERICAN", "suppression_kind"] == "primary"
    assert pd.isna(dom_race.loc["BLACK OR AFRICAN AMERICAN", "ballots_sent"])
    # Next-smallest positive cell (WHITE, 15) MUST be complementary suppressed!
    assert dom_race.loc["WHITE", "suppression_kind"] == "complementary"
    assert pd.isna(dom_race.loc["WHITE", "ballots_sent"])
    # Largest cell (ASIAN, 20) remains published
    assert dom_race.loc["ASIAN", "suppression_kind"] == "none"
    assert int(dom_race.loc["ASIAN", "ballots_sent"]) == 20

    # ODCS Arrow parity on both NC public schemas
    assert_odcs_arrow_parity(
        nc_mod.NC_MAIL_ARRIVAL_COUNTY_SCHEMA,
        build_odcs_contract(nc_mod.NC_MAIL_ARRIVAL_COUNTY_SCHEMA, nc_mod.NC_MAIL_COUNTY_SPEC),
    )
    assert_odcs_arrow_parity(
        nc_mod.NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA,
        build_odcs_contract(
            nc_mod.NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA, nc_mod.NC_MAIL_COUNTY_RACE_SPEC
        ),
    )


# ---------------------------------------------------------------------------
# 5. USPS SPM ZCTA3 Parser, Widening Detection, & HUD/Modernization Join
# ---------------------------------------------------------------------------


def test_usps_spm_zcta3_parsing_widening_and_hud_modernization_join() -> None:
    """USPS SPM parser detects geo widening, scales scores, and joins HUD + modernization tiers."""
    spm_mod = _load_script_module("fetch_usps_spm_zcta3.py")

    native_payload = [
        {
            "officialScoresToDateKey": {
                "destnArea": "4B",
                "destnDist": "270",
                "destnZip3": "276",
                "destnZip5": "-1",
                "rptgStartDate": "2026-10-24",
                "rptgEndDate": "2026-10-30",
            },
            "destnDistName": "NORTH CAROLINA",
            "score": 0.9506,
            "scorePlus1": 0.9744,
            "avgDaysToDelr": 1.0238,
            "overallMoe": 0.009,
            "lowVolInd": False,
            "forceMajeure": False,
        }
    ]
    widened_payload = [
        {
            "officialScoresToDateKey": {
                "destnArea": "4B",
                "destnDist": "270",
                "destnZip3": "-1",
                "destnZip5": "-1",
                "rptgStartDate": "2024-10-26",
                "rptgEndDate": "2024-11-01",
            },
            "destnDistName": "NORTH CAROLINA",
            "score": 0.7655,
            "scorePlus1": 0.8102,
            "avgDaysToDelr": 1.4356,
            "overallMoe": None,
            "lowVolInd": True,
            "forceMajeure": False,
        }
    ]
    r_nat = spm_mod.parse_usps_spm_response_item(
        native_payload,
        requested_zcta3="276",
        requested_area="4B",
        requested_dist="270",
        fallback_dist_name="NORTH CAROLINA",
        mail_class="election_mail",
        prodt="First-Class Mail Election Mail",
        start_iso="2026-10-24",
        end_iso="2026-10-30",
    )
    assert r_nat["returned_geo_level"] == "zip3"
    assert r_nat["geo_widened_flag"] is False
    assert r_nat["on_time_pct"] == pytest.approx(95.06)
    assert r_nat["low_volume_ind"] is False

    r_wid = spm_mod.parse_usps_spm_response_item(
        widened_payload,
        requested_zcta3="276",
        requested_area="4B",
        requested_dist="270",
        fallback_dist_name="NORTH CAROLINA",
        mail_class="election_mail",
        prodt="First-Class Mail Election Mail",
        start_iso="2024-10-26",
        end_iso="2024-11-01",
    )
    assert r_wid["returned_geo_level"] == "district"
    assert r_wid["returned_geo_id"] == "270"
    assert r_wid["geo_widened_flag"] is True
    assert r_wid["low_volume_ind"] is True

    hud_df = pd.DataFrame(
        [
            {"zip": "27601", "county_fips_2022": "37183", "res_ratio": 0.9},
            {"zip": "27602", "county_fips_2022": "37183", "res_ratio": 1.0},
            {"zip": "27601", "county_fips_2022": "37063", "res_ratio": 0.1},
        ]
    )
    mod_df = pd.DataFrame(
        [
            {
                "facility_id": "SDC_RALEIGH",
                "facility_type": "S&DC",
                "status": "Active S&DC",
                "zcta3": "276",
                "county_fips_2022": "37183",
            },
            {
                "facility_id": "PO_SUSP",
                "facility_type": "Post Office",
                "status": "Suspended",
                "zcta3": "276",
                "county_fips_2022": "37183",
            },
        ]
    )
    z3_df, cty_df = spm_mod.enrich_spm_with_hud_and_modernization(
        pd.DataFrame([r_nat, r_wid]), hud_df, mod_df
    )
    assert len(z3_df) == 2
    assert z3_df["primary_county_fips_2022"].iloc[0] == "37183"
    assert z3_df["usps_mod_risk_tier"].iloc[0] == "high_sdc_mpfr"
    assert int(z3_df["usps_mod_active_sdc_count"].iloc[0]) == 1
    assert int(z3_df["usps_mod_suspended_po_count"].iloc[0]) == 1
    assert len(cty_df) == 4  # 2 counties x 2 weeks

    assert_odcs_arrow_parity(
        spm_mod.USPS_SPM_ZCTA3_SCHEMA,
        build_odcs_contract(spm_mod.USPS_SPM_ZCTA3_SCHEMA, spm_mod.USPS_SPM_ZCTA3_SPEC),
    )
    assert_odcs_arrow_parity(
        spm_mod.USPS_SPM_COUNTY_ROLLUP_SCHEMA,
        build_odcs_contract(
            spm_mod.USPS_SPM_COUNTY_ROLLUP_SCHEMA, spm_mod.USPS_SPM_COUNTY_ROLLUP_SPEC
        ),
    )


# ---------------------------------------------------------------------------
# 6. USPS IMb STID 310/050 + 15-Digit Validation & Offline IV-MTR Ingestor
# ---------------------------------------------------------------------------


def test_usps_imb_stid_and_15_digit_validation_rules() -> None:
    """Accept STID 310 & STID 050+FIM A with 9+6=15 digits; reject STID 300/270/777 & 18-digit."""
    imb = _load_script_module("imb_iv_mtr_ingest.py")

    # Valid STID 310 (9-digit MID + 6-digit serial = 15 digits)
    ok310 = imb.validate_imb_tracking_code(
        barcode_id="00",
        stid="310",
        mailer_id="901234567",
        serial_number="000123",
        routing_code="27601",
    )
    assert len(ok310.mailer_id) + len(ok310.serial_number) == 15
    assert ok310.tracking_code == "00310901234567000123"
    assert len(ok310.full_digits) == 25

    # Valid STID 050 WITH FIM A
    ok050 = imb.validate_imb_tracking_code(
        barcode_id="00",
        stid="050",
        mailer_id="901234567",
        serial_number="999999",
        routing_code="895011234",
        fim="A",
    )
    assert ok050.fim == "A"
    assert len(ok050.full_digits) == 29

    # parse_imb_digits round-trip
    parsed = imb.parse_imb_digits("0031090123456700012327601")
    assert parsed == ok310

    # Forbidden STIDs MUST be rejected with explicit reasons!
    for bad_stid in ("300", "270", "271", "777", "778", "999"):
        with pytest.raises(ValueError, match="STID"):
            imb.validate_imb_tracking_code(
                barcode_id="00",
                stid=bad_stid,
                mailer_id="901234567",
                serial_number="000001",
            )

    # STID 050 without FIM A MUST fail!
    with pytest.raises(ValueError, match="FIM A"):
        imb.validate_imb_tracking_code(
            barcode_id="00",
            stid="050",
            mailer_id="901234567",
            serial_number="000001",
            fim=None,
        )

    # 9-digit MID + 9-digit serial (18 digits) MUST fail 15-digit cap!
    with pytest.raises(ValueError, match="6-digit serial"):
        imb.validate_imb_tracking_code(
            barcode_id="00",
            stid="310",
            mailer_id="901234567",
            serial_number="000000001",
        )

    # 6-digit MID MUST fail low-volume 9-digit MID policy
    with pytest.raises(ValueError, match="9-digit"):
        imb.validate_imb_tracking_code(
            barcode_id="00",
            stid="310",
            mailer_id="123456",
            serial_number="000001",
        )

    # Invalid barcode_id second digit > 4
    with pytest.raises(ValueError, match="barcode_id"):
        imb.validate_imb_tracking_code(
            barcode_id="05",
            stid="310",
            mailer_id="901234567",
            serial_number="000001",
        )


def test_imb_iv_mtr_csv_json_ingest_zero_pii_k11_and_odcs_parity(tmp_path: Path) -> None:
    """Offline IV-MTR CSV/JSON ingestor emits zero-PII single-grain Parquets + ODCS parity."""
    imb = _load_script_module("imb_iv_mtr_ingest.py")
    pepper = b"s" * 32

    # Business-day check skips Sunday 2026-10-18 (Sat Oct 17 -> Mon Oct 19 = 1.0 business day!)
    bd = imb.compute_usps_business_days(
        datetime(2026, 10, 17, 14, 0, tzinfo=timezone.utc),
        datetime(2026, 10, 19, 14, 0, tzinfo=timezone.utc),
    )
    assert bd == pytest.approx(1.0)

    # Build 12 pieces on corridor 276->282 (>= 11, unsuppressed) + 2 pieces on 895->941 (< 11)
    # Plus a 3rd corridor 303->191 with 11 pieces (becomes complementary if only 1 primary!).
    roster_rows = []
    scans_json = []
    idx = 1
    for oz3, dz3, count in [("276", "282", 12), ("895", "941", 2), ("303", "191", 11)]:
        for j in range(count):
            ser = f"{idx:06d}"
            idx += 1
            roster_rows.append(
                {
                    "wave_id": "2026_w1",
                    "barcode_id": "00",
                    "stid": "310",
                    "mailer_id": "901234567",
                    "serial_number": ser,
                    "routing_code": f"{dz3}01",
                    "origin_zip3": oz3,
                    "dest_zip3": dz3,
                    "drop_type": "blue_box",
                    "induction_ts_utc": "2026-10-19T12:00:00Z",
                }
            )
            scans_json.append(
                {
                    "imb_code": f"00310901234567{ser}{dz3}01",
                    "scan_datetime_utc": "2026-10-19T19:00:00Z",
                    "operation_code": "010",
                    "equipment_type": "AFCS",
                    "scan_facility_id": f"PLANT_{oz3}",
                    "scan_facility_zip": f"{oz3}01",
                }
            )
            # Capture DBCS on all except 1 piece in 276->282
            if not (oz3 == "276" and j == 0):
                scans_json.append(
                    {
                        "imb_code": f"00310901234567{ser}{dz3}01",
                        "scan_datetime_utc": "2026-10-21T19:00:00Z",
                        "operation_code": "891",
                        "equipment_type": "DBCS",
                        "scan_facility_id": f"PLANT_{dz3}",
                        "scan_facility_zip": f"{dz3}01",
                    }
                )

    roster_csv = tmp_path / "seed_roster.csv"
    pd.DataFrame(roster_rows).to_csv(roster_csv, index=False)
    iv_json = tmp_path / "iv_mtr.json"
    iv_json.write_text(json.dumps(scans_json), encoding="utf-8")
    mod_pq = tmp_path / "mod.parquet"
    pd.DataFrame(
        [
            {"facility_id": "SDC_282", "facility_type": "S&DC", "zcta3": "282"},
            {"facility_id": "MPFR_303", "facility_type": "MPFR_LPC", "zcta3": "303"},
        ]
    ).to_parquet(mod_pq, index=False)

    out_dir = tmp_path / "imb_out"
    res = imb.run_imb_iv_mtr_ingest(
        iv_mtr_input=iv_json,
        roster_csv=roster_csv,
        modernization_parquet=mod_pq,
        out_dir=out_dir,
        pepper=pepper,
        stage="stage0_smoke",
    )
    assert res["legs_rows"] == 25
    assert res["corridor_rows"] == 3
    assert res["pilot_gate"]["verdict"] == "PASS"  # 24/25 = 96% >= 90%!

    legs_df = pd.read_parquet(out_dir / "imb_seed_scan_legs.parquet")
    corr_df = pd.read_parquet(out_dir / "imb_seed_corridor_summary.parquet")
    assert_entity_grain_pii_clean(legs_df, entity_grain="public_facility")
    assert_entity_grain_pii_clean(corr_df, entity_grain="voter_aggregate")
    assert legs_df["crosses_sdc_flag"].any()
    assert legs_df["crosses_mpfr_flag"].any()

    # Check k>=11 primary + complementary suppression on corridor summary
    c_idx = corr_df.set_index("origin_zip3")
    assert c_idx.loc["895", "suppression_kind"] == "primary"
    assert pd.isna(c_idx.loc["895", "pieces_seeded"])
    assert c_idx.loc["303", "suppression_kind"] == "complementary"  # 11 is next-smallest!
    assert pd.isna(c_idx.loc["303", "pieces_seeded"])
    assert c_idx.loc["276", "suppression_kind"] == "none"
    assert int(c_idx.loc["276", "pieces_seeded"]) == 12

    # Verify PII roster input is hard-blocked
    bad_roster = pd.DataFrame(roster_rows[:1])
    bad_roster["volunteer_email"] = "volunteer@example.org"
    with pytest.raises(ValueError, match="PII guard blocked"):
        imb.build_imb_seed_tables(scans_json[:2], bad_roster, pepper=pepper)


# ---------------------------------------------------------------------------
# 7. Repo Hygiene: Zero Em/En Dashes and Zero Host Paths in Owned Files
# ---------------------------------------------------------------------------


def test_owned_dream4_files_have_zero_em_en_dashes_and_zero_host_paths() -> None:
    """All Dream #4 repo files avoid em/en dashes and hardcoded local user paths."""
    owned = [
        REPO_ROOT / "companions" / "state_admin" / "mail_lifecycle_funnel.py",
        SCRIPTS_DIR / "reingest_nc_mail_dates.py",
        SCRIPTS_DIR / "fetch_usps_spm_zcta3.py",
        SCRIPTS_DIR / "imb_iv_mtr_ingest.py",
        SCRIPTS_DIR / "usps_imb_sop.md",
        REPO_ROOT / "tests" / "test_mail_lifecycle.py",
    ]
    home_str = Path.home().as_posix()
    for p in owned:
        text = p.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {p.name}"
        assert "\u2013" not in text, f"En-dash found in {p.name}"
        assert home_str not in text, f"Host path leaked in {p.name}"
