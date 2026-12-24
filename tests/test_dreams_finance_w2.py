"""Offline unit and contract tests for Wave 2 Stream W2-D2 (Budget Harmonizer & Calibration)."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean, verify_parquet_receipt
from companions.finance import budget_harmonizer
from companions.odcs import (
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from scripts.dreams.finance import calibrate_w2_d2


def _make_dim_county_2022() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "county_fips_2022": "06001",
                "state_fips": "06",
                "State_Abbr": "CA",
                "county_name": "Alameda County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "06019",
                "state_fips": "06",
                "State_Abbr": "CA",
                "county_name": "Fresno County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "06075",
                "state_fips": "06",
                "State_Abbr": "CA",
                "county_name": "San Francisco County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "09110",
                "state_fips": "09",
                "State_Abbr": "CT",
                "county_name": "Capitol Planning Region",
                "is_ct_planning_region": True,
            },
            {
                "county_fips_2022": "12001",
                "state_fips": "12",
                "State_Abbr": "FL",
                "county_name": "Alachua County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "17031",
                "state_fips": "17",
                "State_Abbr": "IL",
                "county_name": "Cook County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "34001",
                "state_fips": "34",
                "State_Abbr": "NJ",
                "county_name": "Atlantic County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "36001",
                "state_fips": "36",
                "State_Abbr": "NY",
                "county_name": "Albany County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "36003",
                "state_fips": "36",
                "State_Abbr": "NY",
                "county_name": "Allegany County",
                "is_ct_planning_region": False,
            },
            {
                "county_fips_2022": "55025",
                "state_fips": "55",
                "State_Abbr": "WI",
                "county_name": "Dane County",
                "is_ct_planning_region": False,
            },
        ]
    )


def _make_eavs_county_panel() -> pd.DataFrame:
    rows = []
    for yr, actv, reg, turn in (
        (2012, 100_000.0, 110_000.0, 75_000.0),
        (2014, 100_000.0, 112_000.0, 50_000.0),
        (2016, 100_000.0, 115_000.0, 80_000.0),
        (2018, 105_000.0, 118_000.0, 60_000.0),
        (2020, 110_000.0, 125_000.0, 90_000.0),
        (2022, 110_000.0, 126_000.0, 65_000.0),
        (2024, 500_000.0, 550_000.0, 400_000.0),
    ):
        for fips in (
            "06001",
            "06019",
            "06075",
            "09110",
            "12001",
            "17031",
            "34001",
            "36001",
            "55025",
        ):
            rows.append(
                {
                    "Year": yr,
                    "county_fips_2022": fips,
                    "eavs_active_voters": actv,
                    "eavs_registered_voters": reg,
                    "eavs_turnout_tot": turn,
                    "eavs_mail_share": 0.40,
                }
            )
    return pd.DataFrame(rows)


def test_vendor_contracts_pricing_disjoint_basis_liberty_vote_and_nyc() -> None:
    """Verify disjoint usd_basis, SF LIBERTY VOTE continuity, single-county rate, and NYC note."""
    checkbooks = pd.DataFrame(
        [
            {
                "record_uid": "sf001",
                "Year": 2025,
                "fiscal_year": 2025,
                "State_Abbr": "CA",
                "jurisdiction_fips": "06075",
                "county_fips_2022": "06075",
                "jurisdiction_name": "San Francisco",
                "source_portal": "sf_socrata_n9pm_xkyq",
                "department": "REG Elections",
                "fund_category": "Operating",
                "vendor_canonical": "DOMINION",
                "vendor_raw": "LIBERTY VOTE USA INC",
                "contract_id": "PO123",
                "voucher_or_notice_id": "V001",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": 550_000.0,
                "start_date": None,
                "end_date": None,
                "contract_description": (
                    "Elections / Profess & Specialized Svcs / Systems Consulting Services"
                ),
                "source_url": "https://data.sfgov.org/resource/n9pm-xkyq.json",
                "contact_name": "SHOULD BE STRIPPED",
            },
            {
                "record_uid": "cook001",
                "Year": pd.NA,
                "fiscal_year": pd.NA,
                "State_Abbr": "IL",
                "jurisdiction_fips": "17031",
                "county_fips_2022": "17031",
                "jurisdiction_name": "Cook County",
                "source_portal": "cook_socrata_qh8j_6k63",
                "department": "1110.COUNTY CLERK",
                "fund_category": "Goods",
                "vendor_canonical": "KNOWINK",
                "vendor_raw": "KNOWINK LLC",
                "contract_id": "1718-16167",
                "voucher_or_notice_id": None,
                "award_or_paid_basis": "contract_ceiling_award",
                "award_or_paid_usd": 15_664_375.0,
                "start_date": None,
                "end_date": None,
                "contract_description": "ELECTRONIC POLLBOOK SERVICES",
                "source_url": "https://datacatalog.cookcountyil.gov/resource/qh8j-6k63.json",
                "contact_name": "SHOULD BE STRIPPED",
            },
            {
                "record_uid": "nyc001",
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "NY",
                "jurisdiction_fips": "3651000",
                "county_fips_2022": None,
                "jurisdiction_name": "New York City",
                "source_portal": "nyc_socrata_qyyg_4tf5",
                "department": "Board of Elections",
                "fund_category": "Goods",
                "vendor_canonical": "DOMINION",
                "vendor_raw": "Dominion Voting Systems Inc.",
                "contract_id": None,
                "voucher_or_notice_id": "20220101001",
                "award_or_paid_basis": "contract_ceiling_award",
                "award_or_paid_usd": 45_630_779.64,
                "start_date": "2022-01-15",
                "end_date": "2025-12-31",
                "contract_description": "Award - PRINTING: SCANNABLE BALLOTS AND RELATED SERVICES",
                "source_url": "https://data.cityofnewyork.us/resource/qyyg-4tf5.json",
                "contact_name": "SHOULD BE STRIPPED",
            },
        ]
    )

    out = budget_harmonizer.build_election_vendor_contracts_pricing(
        checkbooks,
        eavs_county_df=_make_eavs_county_panel(),
        dim_county_2022_df=_make_dim_county_2022(),
    )
    assert len(out) == 3
    assert "contact_name" not in out.columns
    assert_entity_grain_pii_clean(out, entity_grain="voter_aggregate")
    assert set(out["usd_basis"].unique()) == {
        "annual_cash_disbursement",
        "contract_ceiling_award",
    }

    sf = out[out["source_portal"] == "sf_socrata_n9pm_xkyq"].iloc[0]
    assert sf["vendor_raw"] == "LIBERTY VOTE USA INC"
    assert sf["vendor_canonical"] == "DOMINION"
    assert sf["usd_basis"] == "annual_cash_disbursement"
    assert sf["product_category"] == "maintenance_licensing"
    assert bool(sf["is_multi_county_jurisdiction"]) is False
    assert sf["eavs_registered_voters"] == pytest.approx(550_000.0)
    assert sf["vendor_usd_per_registered_voter"] == pytest.approx(1.0)

    cook = out[out["source_portal"] == "cook_socrata_qh8j_6k63"].iloc[0]
    assert cook["usd_basis"] == "contract_ceiling_award"
    assert cook["product_category"] == "epb"
    assert pd.isna(cook["fiscal_year"])
    assert pd.isna(cook["vendor_usd_per_registered_voter"])

    nyc = out[out["source_portal"] == "nyc_socrata_qyyg_4tf5"].iloc[0]
    assert nyc["jurisdiction_fips"] == "3651000"
    assert pd.isna(nyc["county_fips_2022"])
    assert nyc["contract_id"] == "20220101001"
    assert nyc["product_category"] == "mail_printing_sorting"
    assert bool(nyc["is_multi_county_jurisdiction"]) is True
    assert pd.isna(nyc["eavs_registered_voters"])
    assert pd.isna(nyc["vendor_usd_per_registered_voter"])
    assert "36005" in str(nyc["multi_county_note"])

    # Invalid basis fails closed.
    bad = checkbooks.copy()
    bad.loc[0, "award_or_paid_basis"] = "mixed_invalid"
    with pytest.raises(ValueError, match="Unsupported award_or_paid_basis"):
        budget_harmonizer.build_election_vendor_contracts_pricing(bad)


def _make_synthetic_calibration_panel(
    *,
    regime: str,
    seed: int = 42,
) -> pd.DataFrame:
    """Build synthetic 4-state x 12-county x 3-year calibration panels for KILL-gate testing."""
    rng = np.random.default_rng(seed)
    rows: list[dict[str, object]] = []
    states = ["CA", "FL", "NC", "NY"]
    state_offsets = {"CA": 0.0, "FL": 0.0, "NC": 0.0, "NY": 0.0}
    if regime == "state_shift_loso_kill":
        state_offsets = {"CA": 0.0, "FL": 18.0, "NC": -8.0, "NY": 25.0}

    for s_idx, st in enumerate(states):
        for c_idx in range(12):
            fips = f"{s_idx + 1:02d}{c_idx + 1:03d}"
            c89_pv = float(rng.uniform(2.5, 5.5))
            tot_pv = float(rng.uniform(6.5, 9.0))
            share = float(rng.uniform(0.05, 0.25))
            log_actv = float(rng.uniform(8.5, 13.5))
            mail_sh = float(rng.uniform(0.05, 0.85))
            rucc = float(rng.integers(1, 9))
            inc = float(rng.uniform(10.5, 11.7))

            for yr in (2014, 2015, 2016):
                noise = float(rng.normal(0.0, 0.25))
                if regime == "pass":
                    y = 2.0 + 3.0 * c89_pv + 1.5 * tot_pv - 0.5 * log_actv + noise
                elif regime == "state_shift_loso_kill":
                    y = 12.0 + 3.0 * c89_pv + 1.5 * tot_pv + state_offsets[st] + noise
                else:
                    # Pure noise / weak Code 89 signal.
                    y = float(rng.uniform(4.0, 35.0))
                rows.append(
                    {
                        "Year": yr,
                        "State_Abbr": st,
                        "county_fips_2022": fips,
                        "source_system": "synthetic",
                        "cycle4_operating_spend_per_active_voter": max(1.0, y),
                        "log_alfin_code89_per_active_voter": c89_pv,
                        "log_alfin_total_exp_per_active_voter": tot_pv,
                        "code89_share_of_total_exp": share,
                        "log_eavs_active_voters": log_actv,
                        "eavs_mail_share": mail_sh,
                        "rucc_2013": rucc,
                        "log_med_hhd_inc": inc,
                        "alfin_survey_kind_is_census5yr": 1.0 if yr == 2016 else 0.0,
                    }
                )
    return pd.DataFrame(rows)


def test_alfin_kill_gate_pass_and_kill_paths_and_zero_county_leakage() -> None:
    """Verify KILL gate passes strong calibrated signal and kills weak OR LOSO-failing proxies."""
    # 1. Pass path: strong invariant signal across all 4 states.
    pass_df = _make_synthetic_calibration_panel(regime="pass")
    res_pass, preds_pass = calibrate_w2_d2.evaluate_alfin_kill_gate(pass_df)
    assert res_pass.kill_gate_passed is True
    assert res_pass.alfin_national_imputation_killed is False
    assert res_pass.fallback_mode == "calibrated_enabled"
    assert res_pass.grouped_county_r2 >= 0.70
    assert res_pass.grouped_county_mape <= 0.25
    assert res_pass.loso_r2 >= 0.70
    assert res_pass.loso_mape <= 0.25
    assert res_pass.n_counties == 48
    assert res_pass.n_states == 4
    assert res_pass.n_cycle4_obs == 144

    # Zero county-year leakage: every county maps to strictly 1 fold across all its years.
    folds_per_county = preds_pass.groupby("county_fips_2022")["county_fold_id"].nunique()
    assert int((folds_per_county > 1).sum()) == 0

    # 2. Kill path A: uninformative Code 89 proxy fails both grouped-county and LOSO.
    kill_noise_df = _make_synthetic_calibration_panel(regime="noise_kill")
    res_noise, _ = calibrate_w2_d2.evaluate_alfin_kill_gate(kill_noise_df)
    assert res_noise.kill_gate_passed is False
    assert res_noise.alfin_national_imputation_killed is True
    assert res_noise.fallback_mode == "direct_coa_and_alfin_denominator_only"
    assert res_noise.grouped_county_r2 < 0.70
    assert res_noise.loso_r2 < 0.70

    # 3. Kill path B: cross-state regime shift breaks LOSO even when in-state signal exists.
    kill_loso_df = _make_synthetic_calibration_panel(regime="state_shift_loso_kill")
    res_loso, _ = calibrate_w2_d2.evaluate_alfin_kill_gate(kill_loso_df)
    assert res_loso.loso_r2 < 0.70
    assert res_loso.kill_gate_passed is False
    assert res_loso.alfin_national_imputation_killed is True
    assert res_loso.fallback_mode == "direct_coa_and_alfin_denominator_only"


def test_end_to_end_outputs_odcs_parity_concepts_and_hygiene(tmp_path: Path) -> None:
    """Verify receipts, ODCS Arrow parity, concept consistency, dim_county_2022 FK, and hygiene."""
    inp_dir = tmp_path / "inputs"
    out_dir = tmp_path / "outputs"
    inp_dir.mkdir()

    _make_dim_county_2022().to_parquet(inp_dir / "dim_county_2022.parquet", index=False)
    pd.DataFrame(
        [
            {
                "record_uid": "sf001",
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "CA",
                "jurisdiction_fips": "06075",
                "county_fips_2022": "06075",
                "jurisdiction_name": "San Francisco",
                "source_portal": "sf_socrata_n9pm_xkyq",
                "department": "REG Elections",
                "fund_category": "Operating",
                "vendor_canonical": "DOMINION",
                "vendor_raw": "LIBERTY VOTE USA INC",
                "contract_id": "PO999",
                "voucher_or_notice_id": "V999",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": 250_000.0,
                "start_date": None,
                "end_date": None,
                "contract_description": "VOTING SYSTEM MAINTENANCE",
                "source_url": "https://data.sfgov.org/resource/n9pm-xkyq.json",
            }
        ]
    ).to_parquet(inp_dir / "checkbooks.parquet", index=False)
    pd.DataFrame(
        [
            {
                "eavs_row_id": f"{yr}_CA_06001",
                "Year": yr,
                "State_Abbr": "CA",
                "regist_actv": 100_000,
                "regist_tot": 110_000,
                "turnout_tot": 70_000,
                "mail_count": 40_000,
            }
            for yr in (2012, 2014, 2016, 2024)
        ]
        + [
            {
                "eavs_row_id": "2024_CA_06075",
                "Year": 2024,
                "State_Abbr": "CA",
                "regist_actv": 500_000,
                "regist_tot": 550_000,
                "turnout_tot": 400_000,
                "mail_count": 320_000,
            }
        ]
    ).to_parquet(inp_dir / "timeseries.parquet", index=False)
    pd.DataFrame(
        [
            {"eavs_row_id": f"{yr}_CA_06001", "county_fips_2022": "06001"}
            for yr in (2012, 2014, 2016, 2024)
        ]
        + [{"eavs_row_id": "2024_CA_06075", "county_fips_2022": "06075"}]
    ).to_parquet(inp_dir / "geo_bridge.parquet", index=False)

    res = budget_harmonizer.build_vendor_checkbook_outputs(
        output_dir=out_dir,
        vendor_checkbooks_path=inp_dir / "checkbooks.parquet",
        eavs_timeseries_path=inp_dir / "timeseries.parquet",
        eavs_geo_bridge_path=inp_dir / "geo_bridge.parquet",
        dim_county_2022_path=inp_dir / "dim_county_2022.parquet",
        min_free_gib=0.0,
    )

    verify_parquet_receipt(res.vendors_parquet_path)
    assert res.vendors_parquet_path.name == "election_vendor_checkbooks.parquet"

    c_vendors = build_odcs_contract_from_parquet(
        res.vendors_parquet_path,
        budget_harmonizer.DATASET_SPECS["election_vendor_checkbooks"],
    )
    assert_odcs_arrow_parity(res.vendors_parquet_path, c_vendors)
    assert_concept_type_consistency([c_vendors])

    # Verify calendar-year concept tags and dim_county_2022 many_to_one foreignKey.
    for contract in (c_vendors,):
        tbl = contract["schema"][0]
        props = {p["name"]: p for p in tbl["properties"]}
        year_concepts = [
            cp["value"]
            for cp in props["Year"]["customProperties"]
            if cp["vendor"] == "ddk" and cp["property"] == "concept"
        ]
        assert year_concepts == ["urn:ddk:eavs:concept:calendar-year"]
        rels = tbl["relationships"]
        assert len(rels) == 1
        assert rels[0]["type"] == "foreignKey"
        assert rels[0]["to"] == "dim_county_2022.county_fips_2022"
        card = [
            cp["value"]
            for cp in rels[0]["customProperties"]
            if cp["vendor"] == "ddk" and cp["property"] == "cardinality"
        ]
        assert card == ["many_to_one"]

    # Hygiene: zero em/en dashes and zero host paths in emitted JSON receipts & contracts.
    users_prefix = "/" + "Users" + "/"
    home_prefix = "/" + "home" + "/"
    for p in (
        res.vendors_receipt_path,
        res.vendors_odcs_path,
    ):
        txt = p.read_text(encoding="utf-8")
        assert "\u2014" not in txt
        assert "\u2013" not in txt
        assert users_prefix not in txt
        assert home_prefix not in txt
        json.loads(txt)


def test_vendor_cook_suburban_fipscode_contract_terms_and_regex_stems() -> None:
    """Verify MAJOR-1 & MAJOR-2: Cook 1703100000 denominator, contract term years, regex stems."""
    # All 6 R2-D2 vendor product category regex stem regression cases.
    cases = [
        (
            "ELECTIONS TABULATION SYSTEM",
            "DOE",
            "Goods and/or Services",
            "CLEAR_BALLOT",
            "voting_system",
        ),
        (
            "Award - NYS CONTR. FOR  VOTING SYSTEMS  AND  RELATED SERVICES - BOE",
            "Board of Elections",
            "Goods and Services",
            "ES&S",
            "voting_system",
        ),
        (
            "Information Technology / Computer Equipment Repairs/Maintenance",
            "Board of Elections",
            "Operating Expenses",
            "ES&S",
            "maintenance_licensing",
        ),
        (
            "Operating / Taxes: Licenses/Permits / Sales-Use Tax",
            "REG Elections",
            "Operating",
            "RUNBECK",
            "maintenance_licensing",
        ),
        (
            "Elections / Other Current Expenses / Printing",
            "REG Elections",
            "Operating",
            "DOMINION",
            "mail_printing_sorting",
        ),
        (
            "Operating / Other Materials/Supplies / Minor Data Processing Equipmnt",
            "REG Elections",
            "Operating",
            "RUNBECK",
            "voting_system",
        ),
    ]
    for desc, dept, fund, vend, expected in cases:
        actual = budget_harmonizer.classify_vendor_product_category(
            contract_description=desc,
            department=dept,
            fund_category=fund,
            vendor_canonical=vend,
        )
        assert actual == expected, f"Expected {expected} for {desc!r}, got {actual}"

    # Cook County IL: Suburban Cook Clerk (1703100000 = 1.8M) vs Chicago BOE (1714000000 = 1.77M).
    ts_cook = pd.DataFrame(
        [
            {
                "eavs_row_id": "2018_1703100000",
                "Year": 2018,
                "State_Abbr": "IL",
                "FIPSCode": "1703100000",
                "regist_tot": 1_800_000,
                "regist_actv": 1_600_000,
                "turnout_tot": 900_000,
            },
            {
                "eavs_row_id": "2018_1714000000",
                "Year": 2018,
                "State_Abbr": "IL",
                "FIPSCode": "1714000000",
                "regist_tot": 1_770_000,
                "regist_actv": 1_500_000,
                "turnout_tot": 945_000,
            },
        ]
    )
    gb_cook = pd.DataFrame(
        [
            {"eavs_row_id": "2018_1703100000", "county_fips_2022": "17031"},
            {"eavs_row_id": "2018_1714000000", "county_fips_2022": "17031"},
        ]
    )
    eavs_county = budget_harmonizer.build_eavs_county_voter_panel(ts_cook, gb_cook)
    eavs_jur = budget_harmonizer.build_eavs_jurisdiction_voter_panel(ts_cook)

    checkbooks = pd.DataFrame(
        [
            {
                "record_uid": "cook10yr",
                "Year": 2018,
                "fiscal_year": 2018,
                "State_Abbr": "IL",
                "jurisdiction_fips": "17031",
                "county_fips_2022": "17031",
                "jurisdiction_name": "Cook County",
                "source_portal": "cook_socrata_qh8j_6k63",
                "department": "1110.COUNTY CLERK",
                "fund_category": "Goods",
                "vendor_canonical": "DOMINION",
                "vendor_raw": "DOMINION VOTING SYSTEMS INC",
                "contract_id": "18-DOM-001",
                "voucher_or_notice_id": None,
                "award_or_paid_basis": "contract_ceiling_award",
                "award_or_paid_usd": 36_000_000.0,
                "start_date": "2018-10-01",
                "end_date": "2028-09-30",
                "contract_description": "ELECTION EQUIPMENT",
                "source_url": "https://datacatalog.cookcountyil.gov/resource/qh8j-6k63.json",
            }
        ]
    )

    out = budget_harmonizer.build_election_vendor_contracts_pricing(
        checkbooks,
        eavs_county_df=eavs_county,
        eavs_jurisdiction_df=eavs_jur,
        dim_county_2022_df=_make_dim_county_2022(),
    )
    row = out.iloc[0]
    # Must use Suburban Cook Clerk 1,800,000 (NOT combined 3,570,000!).
    assert row["eavs_registered_voters"] == pytest.approx(1_800_000.0)
    assert row["vendor_usd_per_registered_voter"] == pytest.approx(20.0)
    assert row["contract_term_years"] == pytest.approx(10.0, rel=1e-3)
    assert row["annualized_vendor_usd_per_registered_voter"] == pytest.approx(2.0, rel=1e-3)


def test_unified_vendor_checkbooks_cook_dedup_chicago_override_lhs_and_delaware_units() -> None:
    """Verify 3->1 vendor unification: Cook dedup, Cook/Chicago overrides, LHS, and DE units."""
    ts_il_ca = pd.DataFrame(
        [
            {
                "eavs_row_id": "2024_1703100000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1703100000",
                "regist_tot": 1_800_000,
                "regist_actv": 1_650_000,
                "turnout_tot": 1_100_000,
            },
            {
                "eavs_row_id": "2024_1714000000",
                "Year": 2024,
                "State_Abbr": "IL",
                "FIPSCode": "1714000000",
                "regist_tot": 1_770_000,
                "regist_actv": 1_500_000,
                "turnout_tot": 1_050_000,
            },
            {
                "eavs_row_id": "2024_0607500000",
                "Year": 2024,
                "State_Abbr": "CA",
                "FIPSCode": "0607500000",
                "regist_tot": 550_000,
                "regist_actv": 500_000,
                "turnout_tot": 400_000,
            },
        ]
    )
    gb_il_ca = pd.DataFrame(
        [
            {"eavs_row_id": "2024_1703100000", "county_fips_2022": "17031"},
            {"eavs_row_id": "2024_1714000000", "county_fips_2022": "17031"},
            {"eavs_row_id": "2024_0607500000", "county_fips_2022": "06075"},
        ]
    )
    eavs_county = budget_harmonizer.build_eavs_county_voter_panel(ts_il_ca, gb_il_ca)
    eavs_jur = budget_harmonizer.build_eavs_jurisdiction_voter_panel(ts_il_ca)

    v1 = pd.DataFrame(
        [
            {
                "record_uid": "v1_sf_lv",
                "Year": 2025,
                "fiscal_year": 2025,
                "State_Abbr": "CA",
                "jurisdiction_fips": "06075",
                "county_fips_2022": "06075",
                "jurisdiction_name": "San Francisco",
                "source_portal": "sf_socrata_n9pm_xkyq",
                "department": "REG Elections",
                "fund_category": "Operating",
                "vendor_canonical": "DOMINION",
                "vendor_raw": "LIBERTY VOTE USA INC.",
                "contract_id": "PO1",
                "voucher_or_notice_id": "V1",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": 550_000.0,
                "start_date": None,
                "end_date": None,
                "contract_description": "Elections / Software Maintenance",
                "source_url": "https://data.sfgov.org/resource/n9pm-xkyq.json",
            },
            # Legacy Cook v1 row with null Year MUST be dropped in favor of v2 Cook row.
            {
                "record_uid": "v1_cook_dup",
                "Year": pd.NA,
                "fiscal_year": pd.NA,
                "State_Abbr": "IL",
                "jurisdiction_fips": "17031",
                "county_fips_2022": "17031",
                "jurisdiction_name": "Cook County",
                "source_portal": "cook_socrata_qh8j_6k63",
                "department": "1110.COUNTY CLERK",
                "fund_category": "Goods",
                "vendor_canonical": "DOMINION",
                "vendor_raw": "DOMINION VOTING SYSTEMS INC",
                "contract_id": "18-DOM-001",
                "voucher_or_notice_id": None,
                "award_or_paid_basis": "contract_ceiling_award",
                "award_or_paid_usd": 36_000_000.0,
                "start_date": "2024-01-01",
                "end_date": "2027-12-31",
                "contract_description": "ELECTION EQUIPMENT",
                "source_url": "https://datacatalog.cookcountyil.gov/resource/qh8j-6k63.json",
            },
        ]
    )

    v2 = pd.DataFrame(
        [
            {
                "record_uid": "v2_cook_fixed",
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "IL",
                "jurisdiction_fips": "1703100000",
                "county_fips_2022": "17031",
                "jurisdiction_name": "Cook County (Suburban Clerk)",
                "jurisdiction_scope": "cook_county_awarded_contracts",
                "source_portal": "cook_il_contracts_qh8j_6k63",
                "department": "1110.COUNTY CLERK",
                "fund_category": "Goods",
                "vendor_canonical": "DOMINION",
                "vendor_parent_lineage": "Dominion / Liberty Vote",
                "rebrand_post_oct2025_flag": False,
                "vendor_raw": "DOMINION VOTING SYSTEMS INC",
                "contract_id": "18-DOM-001",
                "short_contract_number": None,
                "voucher_or_notice_id": None,
                "award_or_paid_basis": "contract_ceiling_award",
                "award_or_paid_usd": 36_000_000.0,
                "start_date": "2024-01-01",
                "end_date": "2027-12-31",
                "contract_description": "ELECTION EQUIPMENT",
                "item_description": None,
                "unit_of_measure": None,
                "unit_quantity": float("nan"),
                "unit_rate_usd": float("nan"),
                "line_count": 1,
                "source_url": "https://datacatalog.cookcountyil.gov/resource/qh8j-6k63.json",
            },
            {
                "record_uid": "v2_chicago_boec",
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "IL",
                "jurisdiction_fips": "1714000000",
                "county_fips_2022": "17031",
                "jurisdiction_name": "City of Chicago",
                "jurisdiction_scope": "chicago_boec",
                "source_portal": "chicago_boec_s4vu_giwb",
                "department": "City of Chicago / Board of Election Commissioners",
                "fund_category": None,
                "vendor_canonical": "DOMINION",
                "vendor_parent_lineage": "Dominion / Liberty Vote",
                "rebrand_post_oct2025_flag": True,
                "vendor_raw": "LIBERTY VOTE USA INC",
                "contract_id": "CHI-01",
                "short_contract_number": None,
                "voucher_or_notice_id": "VCH-01",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": 1_770_000.0,
                "start_date": "2024-05-01",
                "end_date": None,
                "contract_description": None,
                "item_description": None,
                "unit_of_measure": None,
                "unit_quantity": float("nan"),
                "unit_rate_usd": float("nan"),
                "line_count": 1,
                "source_url": "https://data.cityofchicago.org/resource/s4vu-giwb.json",
            },
            {
                "record_uid": "v2_ct_lhs",
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "CT",
                "jurisdiction_fips": "09",
                "county_fips_2022": None,
                "jurisdiction_name": "State of Connecticut",
                "jurisdiction_scope": "state_ct_checkbook",
                "source_portal": "ct_state_ajdm_rvz7",
                "department": "Secretary of the State",
                "fund_category": "General",
                "vendor_canonical": "LHS_ASSOCIATES",
                "vendor_parent_lineage": "LHS Associates",
                "rebrand_post_oct2025_flag": False,
                "vendor_raw": "LHS ASSOCIATES INC",
                "contract_id": "CT-PO-1",
                "short_contract_number": None,
                "voucher_or_notice_id": "CT-V-1",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": 250_000.0,
                "start_date": "2024-06-01",
                "end_date": None,
                "contract_description": "TABULATOR MAINTENANCE",
                "item_description": None,
                "unit_of_measure": None,
                "unit_quantity": float("nan"),
                "unit_rate_usd": float("nan"),
                "line_count": 1,
                "source_url": "https://data.ct.gov/resource/ajdm-rvz7.json",
            },
            {
                "record_uid": "v2_de_units",
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "DE",
                "jurisdiction_fips": "10",
                "county_fips_2022": None,
                "jurisdiction_name": "State of Delaware",
                "jurisdiction_scope": "state_de_central_contract_spend",
                "source_portal": "delaware_state_75y3_eci7",
                "department": "Department of Elections",
                "fund_category": "Central",
                "vendor_canonical": "ES&S",
                "vendor_parent_lineage": "ES&S",
                "rebrand_post_oct2025_flag": False,
                "vendor_raw": "ELECTION SYSTEMS  SOFTWARE LLC",
                "contract_id": "GSS23845",
                "short_contract_number": "GSS23845",
                "voucher_or_notice_id": "ITEM-1",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": 24_660.17,
                "start_date": "2024-01-01",
                "end_date": "2024-01-31",
                "contract_description": "VOTING SYSTEMS",
                "item_description": "EXPRESSVOTE BALLOT MARKING DEVICE",
                "unit_of_measure": "EACH",
                "unit_quantity": 7.0,
                "unit_rate_usd": 3_522.88,
                "line_count": 1,
                "source_url": "https://data.delaware.gov/resource/75y3-eci7.json",
            },
            {
                "record_uid": "v2_credit_memo",
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "CA",
                "jurisdiction_fips": "06075",
                "county_fips_2022": "06075",
                "jurisdiction_name": "San Francisco",
                "jurisdiction_scope": "sf_city_county_checkbook",
                "source_portal": "sf_socrata_n9pm_xkyq",
                "department": "REG Elections",
                "fund_category": "Operating",
                "vendor_canonical": "DOMINION",
                "vendor_parent_lineage": "Dominion / Liberty Vote",
                "rebrand_post_oct2025_flag": False,
                "vendor_raw": "DOMINION VOTING SYSTEMS INC",
                "contract_id": "PO2",
                "short_contract_number": None,
                "voucher_or_notice_id": "V2",
                "award_or_paid_basis": "cash_disbursement",
                "award_or_paid_usd": -5_000.0,
                "start_date": None,
                "end_date": None,
                "contract_description": "CREDIT ADJUSTMENT",
                "item_description": None,
                "unit_of_measure": None,
                "unit_quantity": float("nan"),
                "unit_rate_usd": float("nan"),
                "line_count": 1,
                "source_url": "https://data.sfgov.org/resource/n9pm-xkyq.json",
            },
        ]
    )

    out = budget_harmonizer.build_unified_vendor_checkbooks(
        v1,
        checkbooks_v2_df=v2,
        eavs_county_df=eavs_county,
        eavs_jurisdiction_df=eavs_jur,
        dim_county_2022_df=_make_dim_county_2022(),
    )
    # 1 unique v1 row (SF) + 5 v2 rows = 6 rows; duplicate Cook v1 row dropped!
    assert len(out) == 6
    assert out["record_uid"].nunique() == 6
    assert "v1_cook_dup" not in set(out["record_uid"])
    by_uid = {r.record_uid: r for r in out.itertuples(index=False)}

    # Trap #1: Suburban Cook (1.80M) & Chicago BoEC (1.77M) use exact jurisdiction denominators!
    cook = by_uid["v2_cook_fixed"]
    assert cook.eavs_registered_voters == pytest.approx(1_800_000.0)
    assert cook.vendor_usd_per_registered_voter == pytest.approx(20.0)
    assert cook.contract_term_years == pytest.approx(4.0, rel=1e-3)
    assert cook.annualized_vendor_usd_per_registered_voter == pytest.approx(5.0, rel=1e-3)

    chi = by_uid["v2_chicago_boec"]
    assert chi.eavs_registered_voters == pytest.approx(1_770_000.0)
    assert chi.vendor_usd_per_registered_voter == pytest.approx(1.0)
    assert chi.annualized_vendor_usd_per_registered_voter == pytest.approx(1.0)

    # Trap #2: LHS_ASSOCIATES preserved verbatim (never rewritten to OTHER_ELECTION_VENDOR).
    lhs = by_uid["v2_ct_lhs"]
    assert lhs.vendor_canonical == "LHS_ASSOCIATES"
    assert lhs.vendor_parent_lineage == "LHS Associates"
    assert pd.isna(lhs.county_fips_2022)
    assert bool(lhs.is_multi_county_jurisdiction) is True
    assert pd.isna(lhs.eavs_registered_voters)

    # Trap #3: Delaware unit_quantity & unit_rate_usd preserved verbatim.
    de = by_uid["v2_de_units"]
    assert de.unit_quantity == pytest.approx(7.0)
    assert de.unit_rate_usd == pytest.approx(3_522.88)
    assert de.unit_of_measure == "EACH"
    assert de.short_contract_number == "GSS23845"
    assert de.product_category == "voting_system"
    assert bool(de.is_multi_county_jurisdiction) is True

    # v1 SF row enriched with lineage, scope, rebrand flag, and per-voter benchmark.
    sf = by_uid["v1_sf_lv"]
    assert sf.jurisdiction_scope == "sf_city_county_checkbook"
    assert sf.vendor_parent_lineage == "Dominion / Liberty Vote"
    assert bool(sf.rebrand_post_oct2025_flag) is True
    assert sf.vendor_usd_per_registered_voter == pytest.approx(1.0)
    assert sf.annualized_vendor_usd_per_registered_voter == pytest.approx(1.0)

    # Negative credit memo retained in dollars with NULL per-voter rate.
    cred = by_uid["v2_credit_memo"]
    assert cred.award_or_paid_usd == pytest.approx(-5_000.0)
    assert pd.isna(cred.vendor_usd_per_registered_voter)
    assert pd.isna(cred.annualized_vendor_usd_per_registered_voter)

    # Fail-closed check against false-positive vendors.
    bad_fp = v2.iloc[[0]].copy()
    bad_fp["vendor_raw"] = "XTENEX CORPORATION"
    with pytest.raises(ValueError, match="False-positive"):
        budget_harmonizer.build_unified_vendor_checkbooks(checkbooks_v2_df=bad_fp)


def test_unified_finance_dataset_specs_discovery_contract() -> None:
    """ODCS discovery resolves unified finance specs and omits the 3 retired split specs."""
    from companions.odcs import discover_registered_dataset_specs

    specs = discover_registered_dataset_specs()
    assert "election_vendor_checkbooks" in specs
    assert specs["election_vendor_checkbooks"].primary_key == ("record_uid",)
    assert specs["election_vendor_checkbooks"].physical_name == "election_vendor_checkbooks.parquet"
    assert "county_election_budgets_harmonized" in specs
    assert "macoupin_alliance_grant_items" in specs
    assert "mi_wa_va_election_coa_actuals" in specs

    # Retired split specs are no longer exported in DATASET_SPECS.
    assert "vendor_checkbooks_expanded_v2" not in specs
    assert "election_vendor_contracts_pricing" not in specs
    assert "mi_wa_va_county_rollup" not in specs


def test_lookup_portal_registered_voters_no_county_fallthrough_on_override_fips10_miss() -> None:
    """R1C P2: override_fips10 miss returns NaN rather than whole-county denominator."""
    reg_lookup = {(2024, "17031"): 3_100_000.0}
    jur_reg_lookup = {(2024, "1703100000"): 1_550_000.0}
    # Exact match for Suburban Cook (cook_socrata_qh8j_6k63 -> 1703100000) succeeds.
    assert budget_harmonizer._lookup_portal_registered_voters(
        2024,
        "17031",
        "cook_socrata_qh8j_6k63",
        reg_lookup=reg_lookup,
        ev_years=[2024],
        jur_reg_lookup=jur_reg_lookup,
        jur_years=[2024],
    ) == pytest.approx(1_550_000.0)
    # Missing Chicago BoEC FIPS10 (chicago_boec_s4vu_giwb -> 1714000000) must not fall back!
    missed = budget_harmonizer._lookup_portal_registered_voters(
        2024,
        "17031",
        "chicago_boec_s4vu_giwb",
        reg_lookup=reg_lookup,
        ev_years=[2024],
        jur_reg_lookup=jur_reg_lookup,
        jur_years=[2024],
    )
    assert pd.isna(missed)


def test_w2_d2_repo_files_have_no_dashes_or_host_paths() -> None:
    """All W2-D2 owned files contain zero em/en dashes and zero personal host paths."""
    root = Path(__file__).resolve().parents[1]
    owned = [
        root / "companions/finance/budget_harmonizer.py",
        root / "scripts/dreams/finance/calibrate_w2_d2.py",
        root / "tests/test_dreams_finance_w2.py",
    ]
    users_prefix = "/" + "Users" + "/"
    home_prefix = "/" + "home" + "/"
    for path in owned:
        text = path.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {path.name}"
        assert "\u2013" not in text, f"En-dash found in {path.name}"
        assert users_prefix not in text, f"Host user path found in {path.name}"
        assert home_prefix not in text, f"Host home path found in {path.name}"


def test_pa_a3_vendor_ess_dedup_unknown_fail_closed_and_record_uid_collision() -> None:
    """Verify ESS->ES&S dedup, unknown vendor fail-closed, and delimiter-safe 64-hex record_uid."""
    assert "ES&S" in budget_harmonizer.VALID_VENDOR_CANONICAL
    assert "ESS" not in budget_harmonizer.VALID_VENDOR_CANONICAL
    assert "ESS" not in budget_harmonizer.VENDOR_CANONICAL_TO_LINEAGE

    base_row = {
        "record_uid": None,
        "Year": 2024,
        "fiscal_year": 2024,
        "State_Abbr": "CA",
        "jurisdiction_fips": "06075",
        "county_fips_2022": "06075",
        "jurisdiction_name": "San Francisco",
        "source_portal": "sf_socrata_n9pm_xkyq",
        "department": "REG Elections",
        "fund_category": "Operating",
        "vendor_canonical": "ESS",
        "vendor_raw": "ELECTION SYSTEMS & SOFTWARE",
        "contract_id": "C1",
        "voucher_or_notice_id": "V1",
        "award_or_paid_basis": "cash_disbursement",
        "award_or_paid_usd": 100.001,
        "start_date": "2024-01-01",
        "end_date": "2024-12-31",
        "contract_description": "a|b",
        "item_description": "c",
        "source_url": "https://data.sfgov.org/resource/n9pm-xkyq.json",
    }
    # Second row collides under naive pipe join and sub-cent rounding, but differs in JSON encoding.
    row2 = dict(base_row, vendor_raw="ELECTION SYSTEMS & SOFTWARE", contract_description="a")
    row2["item_description"] = "b|c"
    row3 = dict(base_row, award_or_paid_usd=100.004, item_description="c")

    out = budget_harmonizer.build_unified_vendor_checkbooks(
        pd.DataFrame([base_row, row2, row3]),
        dim_county_2022_df=_make_dim_county_2022(),
    )
    assert set(out["vendor_canonical"].unique()) == {"ES&S"}
    assert out["record_uid"].nunique() == 3
    assert (out["record_uid"].str.len() == 64).all()

    # Unknown and missing vendor_canonical must fail closed in BOTH builders.
    for bad_vendor in (None, "BOGUS_VENDOR_XYZ"):
        bad_df = pd.DataFrame([dict(base_row, record_uid="r1", vendor_canonical=bad_vendor)])
        with pytest.raises(ValueError, match="Invalid or missing vendor_canonical"):
            budget_harmonizer.build_unified_vendor_checkbooks(bad_df)
        with pytest.raises(ValueError, match="Invalid or missing vendor_canonical"):
            budget_harmonizer.build_election_vendor_contracts_pricing(bad_df)
