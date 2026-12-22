"""Unit tests for Wave 3 shared state-admin helpers."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from companions.state_admin._helpers import (
    FORBIDDEN_PROTECTED_TOKENS,
    assert_no_forbidden_protected_tokens,
    build_state_admin_spec,
    detect_text_encoding,
    forward_fill_ssrs_headers,
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
    safe_shred_raw_file,
    scrub_free_text_pii,
    strip_staff_pii_columns,
    validate_k11_suppression,
)


def test_detect_text_encoding_handles_utf16_bom_chunk_boundary_and_latin1(tmp_path: Path) -> None:
    p_u16 = tmp_path / "u16.csv"
    p_u16.write_bytes("COUNTY\tCOUNT\nWAKE\t10\n".encode("utf-16"))
    assert detect_text_encoding(p_u16) == "utf-16"

    p_bom = tmp_path / "bom.csv"
    # Multi-byte UTF-8 char straddling chunk boundary (chunk_size=16)
    p_bom.write_bytes(b"\xef\xbb\xbf" + b"a" * 12 + "ñ".encode() + b",1\n")
    assert detect_text_encoding(p_bom, chunk_size=16) == "utf-8-sig"

    p_lat = tmp_path / "lat.csv"
    p_lat.write_bytes("Doña Ana,100\n".encode("latin-1"))
    assert detect_text_encoding(p_lat) == "latin-1"


def test_calamine_ssrs_redaction_and_pii_helpers(tmp_path: Path) -> None:
    wb_path = tmp_path / "sample.xlsx"
    pd.DataFrame(
        {"County": ["WAKE", None, "DURHAM"], "Votes": ["1,200", "REDACTED", "<5"]}
    ).to_excel(wb_path, index=False, sheet_name="Results")
    assert list_excel_sheets_calamine(wb_path) == ["Results"]
    raw_df = read_excel_calamine(wb_path, sheet_name="Results")
    filled = forward_fill_ssrs_headers(raw_df, ["County"])
    assert filled["County"].tolist() == ["WAKE", "WAKE", "DURHAM"]

    vals, flags = parse_int_or_redacted(filled["Votes"])
    assert vals.iloc[0] == 1200 and pd.isna(vals.iloc[1]) and pd.isna(vals.iloc[2])
    assert flags.tolist() == [False, True, True]

    with pytest.raises(ValueError, match="Unparseable numeric cell"):
        parse_int_or_redacted(pd.Series(["NOT_A_NUMBER"]))

    df_pii = pd.DataFrame(
        {
            "State_Abbr": ["RI"],
            "email": ["clerk@example.gov"],
            "date_of_birth": ["1980-01-01"],
            "notes": ["Call 555-234-5678 or mailto:a@b.org"],
        }
    )
    stripped = strip_staff_pii_columns(df_pii)
    assert list(stripped.columns) == ["State_Abbr", "notes"]
    assert "[REDACTED_PHONE]" in scrub_free_text_pii(stripped["notes"]).iloc[0]
    assert "[REDACTED_EMAIL]" in scrub_free_text_pii(stripped["notes"]).iloc[0]


def test_county_normalization_bridge_and_spec() -> None:
    assert normalize_county_name("St. Louis County", state_abbr="MO") == "ST LOUIS"
    assert normalize_county_name("St. Louis City", state_abbr="MO") == "ST LOUIS CITY"
    assert normalize_county_name("East Baton Rouge Parish", state_abbr="LA") == "EAST BATON ROUGE"

    bridge = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["VA", "VA"],
            "Jurisdiction_Name": ["FAIRFAX COUNTY", "FAIRFAX CITY"],
            "county_fips_2022": ["51059", "51600"],
        }
    )
    lkp = load_eavs_county_lookup(bridge_df=bridge)
    assert lkp[("VA", "FAIRFAX")] == "51059"
    assert lkp[("VA", "FAIRFAX CITY")] == "51600"

    spec = build_state_admin_spec(
        dataset_id="st_sample",
        table_name="st_sample",
        tier="A",
        primary_key=("State_Abbr",),
    )
    assert spec.dataset_id == "st_sample" and spec.tier == "A"


def test_safe_shred_raw_file_enforces_root_and_symlink_safety(tmp_path: Path) -> None:
    allowed = tmp_path / "raw_allowed"
    allowed.mkdir()
    outside = tmp_path / "outside.csv"
    outside.write_text("keep me", encoding="utf-8")

    # Outside file is refused and untouched.
    with pytest.raises(ValueError, match="outside allowed_root"):
        safe_shred_raw_file(outside, allowed_root=allowed)
    assert outside.exists() and outside.read_text(encoding="utf-8") == "keep me"

    # Relative traversal out of allowed_root is refused and untouched.
    traversal = allowed / ".." / "outside.csv"
    with pytest.raises(ValueError, match="outside allowed_root"):
        safe_shred_raw_file(traversal, allowed_root=allowed)
    assert outside.exists()

    # Sibling prefix collision (raw_allowed_other vs raw_allowed) is refused.
    sibling = tmp_path / "raw_allowed_other"
    sibling.mkdir()
    sibling_file = sibling / "secret.csv"
    sibling_file.write_text("keep", encoding="utf-8")
    with pytest.raises(ValueError, match="outside allowed_root"):
        safe_shred_raw_file(sibling_file, allowed_root=allowed)
    assert sibling_file.exists()

    # Symlink inside allowed_root targeting outside file is refused and target survives.
    link = allowed / "escape.csv"
    link.symlink_to(outside)
    with pytest.raises(ValueError, match="symlink"):
        safe_shred_raw_file(link, allowed_root=allowed)
    assert outside.exists() and link.is_symlink()

    # Directory equal to allowed_root is refused.
    with pytest.raises(ValueError, match="outside allowed_root"):
        safe_shred_raw_file(allowed, allowed_root=allowed)

    # Regular file inside allowed_root is zero-overwritten and unlinked.
    inside = allowed / "transient_pii.csv"
    inside.write_bytes(b"SECRET_VOTER_ROW" * 8)
    assert safe_shred_raw_file(inside, allowed_root=allowed, overwrite=True) is True
    assert not inside.exists()
    assert safe_shred_raw_file(inside, allowed_root=allowed) is False


def test_forbidden_protected_tokens_and_validate_k11_suppression_fail_closed() -> None:
    expected_tokens = {
        "voters_removed_at_risk",
        "voters_removed_private",
        "voters_removed_withheld",
        "at_risk",
        "at-risk",
        "safe_at_home",
        "safe at home",
        "address_confidentiality",
        "address confidentiality",
        "confidential_voter",
        "protected_voter",
        "domestic_violence",
    }
    assert len(FORBIDDEN_PROTECTED_TOKENS) == 12
    assert set(FORBIDDEN_PROTECTED_TOKENS) == expected_tokens

    for tok in ("safe at home", "confidential_voter", "protected_voter", "domestic_violence"):
        df_bad = pd.DataFrame({"State_Abbr": ["UT"], "note": [f"row {tok}"]})
        with pytest.raises(ValueError, match="Utah MN2"):
            assert_no_forbidden_protected_tokens(df_bad, table_name="sample_tbl")

    # Null is_k11_suppressed MUST fail closed instead of coercing to False.
    df_null_flag = pd.DataFrame(
        {
            "is_k11_suppressed": pd.Series([False, pd.NA], dtype="boolean"),
            "voter_count": [20, 5],
        }
    )
    with pytest.raises(ValueError, match="is_k11_suppressed must not contain nulls"):
        validate_k11_suppression(df_null_flag, count_cols=("voter_count",), table_name="t")

    # Valid call returns clean numpy bool array.
    df_ok = pd.DataFrame(
        {
            "is_k11_suppressed": pd.Series([False, True], dtype="boolean"),
            "suppression_role": ["none", "suppressed"],
            "voter_count": pd.Series([20, pd.NA], dtype="Int64"),
        }
    )
    mask = validate_k11_suppression(
        df_ok,
        count_cols=("voter_count",),
        suppression_reason_col="suppression_role",
        allowed_suppressed_reasons=frozenset({"suppressed"}),
        table_name="t",
    )
    assert mask.tolist() == [False, True] and mask.dtype == np.bool_

    # Mismatched suppression_role fails closed.
    df_mismatch = df_ok.copy()
    df_mismatch.loc[0, "suppression_role"] = "suppressed"
    with pytest.raises(ValueError, match="invalid or mismatched suppression_role"):
        validate_k11_suppression(
            df_mismatch,
            suppression_reason_col="suppression_role",
            allowed_suppressed_reasons=frozenset({"suppressed"}),
            table_name="t",
        )


def test_eric_mail_late_risk_and_mail_rejections_fail_closed_on_null_k11_and_pk() -> None:
    from companions.state_admin import eric_exit_panel as eric_mod
    from companions.state_admin import mail_late_risk_ingest as late_mod
    from companions.state_admin import mail_rejections_multistate as rej_mod

    assert eric_mod.FORBIDDEN_PROTECTED_TOKENS == FORBIDDEN_PROTECTED_TOKENS
    assert late_mod.FORBIDDEN_PROTECTED_TOKENS == FORBIDDEN_PROTECTED_TOKENS
    assert rej_mod.FORBIDDEN_PROTECTED_TOKENS == FORBIDDEN_PROTECTED_TOKENS

    # 1. eric_exit_panel enforces declared ODCS PK (period_start_date & geo_name).
    eric_row = {
        "State_Abbr": "FL",
        "geo_level": "county",
        "county_fips_2022": "12086",
        "geo_name": "MIAMI-DADE",
        "Year": 2024,
        "Month": 1,
        "period_granularity": "monthly",
        "period_start_date": "2024-01-01",
        "period_end_date": "2024-01-31",
        "eric_treatment_group": "eric_exit_2023",
        "eric_membership_status": "ex_eric",
        "eric_exit_date": "2023-03-06",
        "post_eric_exit_flag": True,
        "active_registered": 1000,
        "inactive_registered": 100,
        "total_registered": 1100,
        "new_registrations": 20,
        "eric_report_new_registrations": None,
        "avr_registrations": None,
        "address_changes": None,
        "removed_active": 10,
        "removed_inactive": 5,
        "removed_total": 15,
        "removed_deceased": None,
        "removed_felony": None,
        "removed_mental": None,
        "removed_noncitizen": None,
        "removed_moved_oos": None,
        "removed_nvra_mail_verif": None,
        "removed_duplicate": None,
        "removed_voter_request": None,
        "removed_other": None,
        "marked_inactive": None,
        "source_artifact": "fl_2024.xlsx",
    }
    dup_odcs_pk = pd.DataFrame([eric_row, {**eric_row, "Month": 2}])
    with pytest.raises(ValueError, match="Duplicate PK"):
        eric_mod.validate_eric_exit_panel_frame(dup_odcs_pk)
    with pytest.raises(ValueError, match="period_start_date"):
        eric_mod.validate_eric_exit_panel_frame(
            pd.DataFrame([{**eric_row, "period_start_date": None}])
        )

    # 2. eric_exit_panel fails closed on null is_k11_suppressed.
    rct_null = pd.DataFrame(
        [
            {
                "State_Abbr": "NV",
                "stratum_name": "statewide",
                "treatment_arm": "control",
                "eligible_n": 1000,
                "registered_n": 100,
                "registration_rate": 0.1,
                "turnout_n": 50,
                "turnout_rate_all": 0.05,
                "turnout_among_registered_denom_n": 100,
                "turnout_among_registered_n": 50,
                "turnout_among_registered_rate": 0.5,
                "dem_registered_n": 40,
                "rep_registered_n": 40,
                "other_registered_n": 20,
                "rep_two_party_reg_share": 0.5,
                "is_k11_suppressed": None,
                "data_license": "CC0-1.0",
            }
        ]
    )
    with pytest.raises(ValueError, match="is_k11_suppressed must not contain nulls"):
        eric_mod.validate_mcdonald_rct_frame(rct_null)

    # 3. mail_late_risk_ingest fails closed on null is_k11_suppressed.
    late_null = pd.DataFrame(
        [
            {
                "Year": 2024,
                "election_type": "general",
                "State_Abbr": "NC",
                "geo_level": "state",
                "geo_id": "NC",
                "county_fips_2022": None,
                "return_channel_scope": "mail_only_excl_dropbox_uocava",
                "outcome_metric": "rej_postal_late_rate",
                "race_group": "white_nh",
                "race_taxonomy_vintage": "state_voter_file_legacy",
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": 100,
                "numerator_n": 20.0,
                "rate_est": 0.2,
                "rate_se_dual_bootstrap": 0.04,
                "rate_ci95_lo": 0.12,
                "rate_ci95_hi": 0.28,
                "disparity_vs_white_pp": 0.0,
                "disparity_ci95_lo_pp": 0.0,
                "disparity_ci95_hi_pp": 0.0,
                "is_k11_suppressed": None,
                "suppression_reason": "none",
                "birdie_validation_mae_pp": None,
                "birdie_race_free_states_status": "gated_on_tract_bg_priors",
                "lost_votes_understatement_flag": True,
                "source_dataset_id": "nc_test",
            }
        ]
    )
    with pytest.raises(ValueError, match="is_k11_suppressed must not contain nulls"):
        late_mod.validate_birdie_disparities_frame(late_null)

    # 4. mail_rejections_multistate fails closed on null is_k11_suppressed and MN2 tokens.
    tx_null = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "TX",
                "county_fips_2022": "48201",
                "county_name": "HARRIS",
                "election_label": "2022 PRIMARY",
                "record_stage": "ballot_rejected",
                "reject_category": "Received Late",
                "reject_reason": "LATE",
                "record_count": 5,
                "county_stage_total": 100,
                "share_of_stage_total": 0.05,
                "is_k11_suppressed": None,
                "suppression_reason": "none",
                "data_license": "CC0-1.0",
            }
        ]
    )
    with pytest.raises(ValueError, match="is_k11_suppressed must not contain nulls"):
        rej_mod.validate_tx_sb1_frame(tx_null)
    tx_mn2 = tx_null.copy()
    tx_mn2["is_k11_suppressed"] = False
    tx_mn2["record_count"] = 20
    tx_mn2["reject_reason"] = "domestic_violence"
    with pytest.raises(ValueError, match="Utah MN2"):
        rej_mod.validate_tx_sb1_frame(tx_mn2)
