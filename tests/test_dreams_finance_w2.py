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


def test_cycle4_smoothing_eavs_denominators_and_zero_omission_guard() -> None:
    """Verify 4-year cycle rolling sums, capital spike isolation, and $0 omission guard."""
    # Alameda CA (06001): 4 consecutive years 2013-2016 with a 5x capital spike in 2016.
    mohr_opcap = pd.DataFrame(
        [
            {
                "Year": 2013,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 1_000_000.0,
                "capital_total": 0.0,
                "elect_tot_expnd": 1_000_000.0,
            },
            {
                "Year": 2014,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 1_200_000.0,
                "capital_total": 0.0,
                "elect_tot_expnd": 1_200_000.0,
            },
            {
                "Year": 2015,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 800_000.0,
                "capital_total": 0.0,
                "elect_tot_expnd": 800_000.0,
            },
            {
                "Year": 2016,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 1_000_000.0,
                "capital_total": 5_000_000.0,
                "elect_tot_expnd": 6_000_000.0,
            },
        ]
    )
    # Fresno CA (06019) reports $0.00 every year in CA SCO (reclassified outside GEN_ELECTIONS).
    ca_sco = pd.DataFrame(
        [
            {
                "Year": yr,
                "fiscal_year": yr,
                "State_Abbr": "CA",
                "county_fips_2022": "06019",
                "county_fips_2020": "06019",
                "county_name": "Fresno",
                "total_election_expenditure": 0.0,
                "general_fund_expenditure": 0.0,
                "special_revenue_expenditure": 0.0,
                "capital_projects_expenditure": 0.0,
                "debt_service_expenditure": 0.0,
                "permanent_fund_expenditure": 0.0,
            }
            for yr in (2017, 2018, 2019, 2020)
        ]
    )

    df = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_opcap_df=mohr_opcap,
        ca_sco_df=ca_sco,
        eavs_county_df=_make_eavs_county_panel(),
        dim_county_2022_df=_make_dim_county_2022(),
    )

    # Partial windows (2013-2015) must have null 4-year sums and is_headline_comparable == False.
    ala_2015 = df[(df["county_fips_2022"] == "06001") & (df["Year"] == 2015)].iloc[0]
    assert int(ala_2015["cycle4_window_start_year"]) == 2012
    assert int(ala_2015["cycle4_years_observed"]) == 3
    assert pd.isna(ala_2015["cycle4_operating_spend_usd"])
    assert pd.isna(ala_2015["cycle4_operating_spend_per_active_voter"])
    assert bool(ala_2015["is_headline_comparable"]) is False

    # Complete 2013-2016 window: 4-yr operating = $4M (unaffected by $5M 2016 capital spike!).
    # Annualized per active voter = ($4M / 4) / 100,000 = $10.00.
    # 4-yr fed general ballots in [2013, 2016] = EAVS 2014 (50k) + EAVS 2016 (80k) = 130,000.
    # Operating per fed general ballot = $4M / 130,000.
    ala_2016 = df[(df["county_fips_2022"] == "06001") & (df["Year"] == 2016)].iloc[0]
    assert int(ala_2016["cycle4_years_observed"]) == 4
    assert ala_2016["cycle4_operating_spend_usd"] == pytest.approx(4_000_000.0)
    assert ala_2016["cycle4_capital_spend_usd"] == pytest.approx(5_000_000.0)
    assert ala_2016["cycle4_total_spend_usd"] == pytest.approx(9_000_000.0)
    assert ala_2016["cycle4_operating_spend_per_active_voter"] == pytest.approx(10.0)
    assert ala_2016["eavs_fed_general_ballots_4yr"] == pytest.approx(130_000.0)
    assert ala_2016["cycle4_operating_spend_per_fed_general_ballot"] == pytest.approx(
        4_000_000.0 / 130_000.0
    )
    assert ala_2016["cycle4_total_spend_per_active_voter"] == pytest.approx(22.5)
    assert bool(ala_2016["sum_check_verified"]) is True
    assert bool(ala_2016["is_headline_comparable"]) is True

    # Fresno $0.00 CA SCO rows must never become headline-comparable.
    fresno_2020 = df[(df["county_fips_2022"] == "06019") & (df["Year"] == 2020)].iloc[0]
    assert int(fresno_2020["cycle4_years_observed"]) == 0
    assert pd.isna(fresno_2020["cycle4_total_spend_usd"])
    assert bool(fresno_2020["is_headline_comparable"]) is False


def test_coa_scope_separation_alfin_denominator_and_fl_operating_reconstruction() -> None:
    """Verify strict COA scope isolation, ALFIN denominator-only guard, and FL op sum-check."""
    # NJ bundled county clerk rows (4 years) must stay clerk_elections_bundled & non-headline.
    # FL county row reconstructs true operating = personal_services + operating_expenditure.
    mohr_opcap = pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "NJ",
                "county_fips_2022": "34001",
                "county_fips_2020": "34001",
                "county": "Atlantic",
                "elect_tot_expnd": 1_500_000.0,
                "county_clerk_election_no_breakdown": 1_500_000.0,
                "operating_total": np.nan,
                "capital_total": np.nan,
                "personal_services": np.nan,
                "operating_expenditure": np.nan,
                "capital_outlay": np.nan,
                "debt_service": np.nan,
            }
            for yr in (2012, 2013, 2014, 2015)
        ]
        + [
            {
                "Year": 2012,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "county_fips_2020": "12001",
                "county": "Alachua",
                "elect_tot_expnd": 1_629_634.0,
                "county_clerk_election_no_breakdown": np.nan,
                "operating_total": 614_569.0,
                "capital_total": 48_775.0,
                "personal_services": 966_290.0,
                "operating_expenditure": 614_569.0,
                "capital_outlay": 48_775.0,
                "debt_service": np.nan,
            }
        ]
    )

    alfin = pd.DataFrame(
        [
            {
                "Year": 2012,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 99_000_000.0,
                "total_general_expenditure_usd": 500_000_000.0,
                "county_gov_code_89_total_usd": 15_000_000.0,
                "county_gov_general_expenditure_usd": 200_000_000.0,
            },
            {
                "Year": 2015,
                "State_Abbr": "NJ",
                "county_fips_2022": "34001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "annual_sample",
                "has_county_gov": True,
                "code_89_total_usd": 20_000_000.0,
                "total_general_expenditure_usd": 300_000_000.0,
                "county_gov_code_89_total_usd": 10_000_000.0,
                "county_gov_general_expenditure_usd": 150_000_000.0,
            },
        ]
    )

    df = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_opcap_df=mohr_opcap,
        alfin_units_df=alfin,
        eavs_county_df=_make_eavs_county_panel(),
        dim_county_2022_df=_make_dim_county_2022(),
    )

    # NJ bundled rows: never headline-comparable, null operating/capital, null budget share.
    nj_2015 = df[(df["county_fips_2022"] == "34001") & (df["Year"] == 2015)].iloc[0]
    assert nj_2015["coa_scope_grade"] == "clerk_elections_bundled"
    assert bool(nj_2015["is_headline_comparable"]) is False
    assert pd.isna(nj_2015["election_spend_operating_usd"])
    assert pd.isna(nj_2015["election_spend_capital_usd"])
    assert pd.isna(nj_2015["election_share_of_county_budget"])

    # FL row: true operating = 966,290 + 614,569 = 1,580,859; ALFIN uses county_gov denominator.
    fl_2012 = df[(df["county_fips_2022"] == "12001") & (df["Year"] == 2012)].iloc[0]
    assert fl_2012["coa_scope_grade"] == "election_only"
    assert fl_2012["cost_class"] == "split_op_cap"
    assert fl_2012["election_spend_operating_usd"] == pytest.approx(1_580_859.0)
    assert fl_2012["election_spend_capital_usd"] == pytest.approx(48_775.0)
    assert fl_2012["alfin_code89_general_gov_usd"] == pytest.approx(15_000_000.0)
    assert fl_2012["alfin_total_direct_exp_usd"] == pytest.approx(200_000_000.0)
    assert fl_2012["election_share_of_county_budget"] == pytest.approx(1_629_634.0 / 200_000_000.0)

    # ALFIN denominator rejects mislabeled coa_scope_grade.
    bad_alfin = alfin.copy()
    bad_alfin["coa_scope_grade"] = "election_only"
    with pytest.raises(ValueError, match="general_admin_proxy"):
        budget_harmonizer.prepare_alfin_county_denominator(bad_alfin)


def test_ny_osc_non_double_count_and_mohr_ny_shift_guard() -> None:
    """Verify NY OSC paired op/cap never double-counts totals and Mohr NY stays unsplit."""
    ny_comp = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "NY",
                "source_portal": "ny_osc_st3",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "jurisdiction_id": "010100000000",
                "jurisdiction_name": "Albany",
                "jurisdiction_type": "county",
                "account_code": "A1450_OPERATING",
                "coa_scope_grade": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "operating",
                "revenue_source": "county_general",
                "reported_amount_usd": 2_400_000.0,
                "election_spend_operating_usd": 2_400_000.0,
                "election_spend_capital_usd": np.nan,
                "total_jurisdiction_expenditure_usd": 650_000_000.0,
                "debt_service_usd": 45_000_000.0,
            },
            {
                "Year": 2022,
                "State_Abbr": "NY",
                "source_portal": "ny_osc_st3",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "jurisdiction_id": "010100000000",
                "jurisdiction_name": "Albany",
                "jurisdiction_type": "county",
                "account_code": "A1450_CAPITAL",
                "coa_scope_grade": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "capital",
                "revenue_source": "county_general",
                "reported_amount_usd": 100_000.0,
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": 100_000.0,
                "total_jurisdiction_expenditure_usd": 650_000_000.0,
                "debt_service_usd": 45_000_000.0,
            },
            # Allegany 36003 has operating only (zero A14502 capital line filed).
            {
                "Year": 2022,
                "State_Abbr": "NY",
                "source_portal": "ny_osc_st3",
                "county_fips_2022": "36003",
                "county_fips_2020": "36003",
                "jurisdiction_id": "020100000000",
                "jurisdiction_name": "Allegany",
                "jurisdiction_type": "county",
                "account_code": "A1450_OPERATING",
                "coa_scope_grade": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "operating",
                "revenue_source": "county_general",
                "reported_amount_usd": 300_000.0,
                "election_spend_operating_usd": 300_000.0,
                "election_spend_capital_usd": np.nan,
                "total_jurisdiction_expenditure_usd": 120_000_000.0,
                "debt_service_usd": 4_000_000.0,
            },
        ]
    )

    dedup = budget_harmonizer.deduplicate_ny_osc_jurisdiction_totals(ny_comp)
    assert len(dedup) == 2
    alb = dedup[dedup["county_fips_2022"] == "36001"].iloc[0]
    assert alb["total_jurisdiction_expenditure_usd"] == pytest.approx(650_000_000.0)
    assert alb["election_spend_operating_usd"] == pytest.approx(2_400_000.0)
    assert alb["election_spend_capital_usd"] == pytest.approx(100_000.0)
    assert alb["election_spend_total_usd"] == pytest.approx(2_500_000.0)

    allg = dedup[dedup["county_fips_2022"] == "36003"].iloc[0]
    assert allg["election_spend_capital_usd"] == pytest.approx(0.0)

    # Conflicting county totals across paired operating/capital rows fail closed.
    bad_ny = ny_comp.copy()
    bad_ny.loc[1, "total_jurisdiction_expenditure_usd"] = 999_000_000.0
    with pytest.raises(ValueError, match="conflicting total_jurisdiction_expenditure_usd"):
        budget_harmonizer.deduplicate_ny_osc_jurisdiction_totals(bad_ny)

    # Harmonized NY OSC excludes county-wide debt; Mohr NY stays unsplit due to upstream shift.
    mohr_ny = pd.DataFrame(
        [
            {
                "Year": 2012,
                "State_Abbr": "NY",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "county": "Albany",
                "operating_total": 510_274.10,
                "capital_total": 1_121_497.39,
                "elect_tot_expnd": 2_946_230.31,
            }
        ]
    )
    harm = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_opcap_df=mohr_ny,
        state_comptrollers_df=ny_comp,
        dim_county_2022_df=_make_dim_county_2022(),
    )
    ny_osc_row = harm[
        (harm["source_system"] == "ny_osc_st3") & (harm["county_fips_2022"] == "36001")
    ].iloc[0]
    assert ny_osc_row["cost_class"] == "split_op_cap"
    assert pd.isna(ny_osc_row["election_spend_debt_usd"])

    mohr_ny_row = harm[harm["source_system"] == "mohr_mit_opcap"].iloc[0]
    assert mohr_ny_row["cost_class"] == "unsplit"
    assert pd.isna(mohr_ny_row["election_spend_operating_usd"])
    assert pd.isna(mohr_ny_row["election_spend_capital_usd"])
    assert mohr_ny_row["election_spend_total_usd"] == pytest.approx(2_946_230.31)


def test_wi_county_muni_separation_and_ct_planning_regions() -> None:
    """Verify WI DOR retains county-only rows (no muni double-count) and CT nulls fips20."""
    comp = pd.DataFrame(
        [
            # WI county row + nested city + town rows for Dane County (55025).
            {
                "Year": 2023,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "jurisdiction_id": "WI_13_999_Y",
                "jurisdiction_name": "DANE",
                "jurisdiction_type": "county",
                "coa_scope_grade": "general_admin_proxy",
                "cost_class": "unsplit",
                "reported_amount_usd": 110_000_000.0,
                "population_est": 599_930,
            },
            {
                "Year": 2023,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "jurisdiction_id": "WI_13_251_C",
                "jurisdiction_name": "MADISON",
                "jurisdiction_type": "city",
                "coa_scope_grade": "general_admin_proxy",
                "cost_class": "unsplit",
                "reported_amount_usd": 42_000_000.0,
                "population_est": 280_000,
            },
            {
                "Year": 2023,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "jurisdiction_id": "WI_13_002_T",
                "jurisdiction_name": "ALBION",
                "jurisdiction_type": "town",
                "coa_scope_grade": "general_admin_proxy",
                "cost_class": "unsplit",
                "reported_amount_usd": 500_000.0,
                "population_est": 2_000,
            },
            # CT OPM towns in Capitol Planning Region (09110) across 4 years 2020-2023.
            *[
                {
                    "Year": yr,
                    "State_Abbr": "CT",
                    "source_portal": "ct_opm_ucoa",
                    "county_fips_2022": "09110",
                    "county_fips_2020": "09003",
                    "jurisdiction_id": f"CT_TOWN_{i}",
                    "jurisdiction_name": f"Town {i}",
                    "jurisdiction_type": "town",
                    "coa_scope_grade": "general_admin_proxy",
                    "cost_class": "operating",
                    "reported_amount_usd": 5_000_000.0 * i,
                    "population_est": 20_000 * i,
                }
                for yr in (2020, 2021, 2022, 2023)
                for i in (1, 2)
            ],
        ]
    )

    df = budget_harmonizer.build_county_election_budgets_harmonized(
        state_comptrollers_df=comp,
        eavs_county_df=_make_eavs_county_panel(),
        dim_county_2022_df=_make_dim_county_2022(),
    )

    wi_rows = df[df["source_system"] == "wi_dor_cmreb"]
    assert len(wi_rows) == 1
    assert wi_rows.iloc[0]["election_spend_total_usd"] == pytest.approx(110_000_000.0)
    assert wi_rows.iloc[0]["coa_scope_grade"] == "general_admin_proxy"
    assert pd.isna(wi_rows.iloc[0]["election_spend_operating_usd"])
    assert bool(wi_rows.iloc[0]["is_headline_comparable"]) is False

    ct_2023 = df[(df["source_system"] == "ct_opm_ucoa") & (df["Year"] == 2023)].iloc[0]
    assert ct_2023["county_fips_2022"] == "09110"
    assert pd.isna(ct_2023["county_fips_2020"])
    assert ct_2023["county_name"] == "Capitol Planning Region"
    assert ct_2023["election_spend_total_usd"] == pytest.approx(15_000_000.0)
    assert int(ct_2023["cycle4_years_observed"]) == 4
    assert pd.isna(ct_2023["cycle4_operating_spend_usd"])
    assert pd.isna(ct_2023["cycle4_total_spend_per_active_voter"])
    assert bool(ct_2023["is_headline_comparable"]) is False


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
                "Year": yr,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "jurisdiction_name": "Alameda",
                "jurisdiction_type": "County",
                "total_expenditure": 1_200_000.0 + yr * 1000.0,
                "rucc_2013": 1,
            }
            for yr in (2012, 2013, 2014, 2015, 2016)
        ]
    ).to_parquet(inp_dir / "mohr_general.parquet", index=False)
    pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 1_000_000.0,
                "capital_total": 50_000.0,
                "elect_tot_expnd": 1_050_000.0,
            }
            for yr in (2012, 2013, 2014, 2015, 2016)
        ]
    ).to_parquet(inp_dir / "mohr_opcap.parquet", index=False)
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

    res = budget_harmonizer.build_budget_harmonizer_outputs(
        output_dir=out_dir,
        mohr_general_path=inp_dir / "mohr_general.parquet",
        mohr_opcap_path=inp_dir / "mohr_opcap.parquet",
        vendor_checkbooks_path=inp_dir / "checkbooks.parquet",
        eavs_timeseries_path=inp_dir / "timeseries.parquet",
        eavs_geo_bridge_path=inp_dir / "geo_bridge.parquet",
        dim_county_2022_path=inp_dir / "dim_county_2022.parquet",
        min_free_gib=0.0,
    )

    verify_parquet_receipt(res.budgets_parquet_path)
    verify_parquet_receipt(res.vendors_parquet_path)
    assert res.vendors_parquet_path.name == "election_vendor_checkbooks.parquet"

    c_budgets = build_odcs_contract_from_parquet(
        res.budgets_parquet_path,
        budget_harmonizer.DATASET_SPECS["county_election_budgets_harmonized"],
    )
    c_vendors = build_odcs_contract_from_parquet(
        res.vendors_parquet_path,
        budget_harmonizer.DATASET_SPECS["election_vendor_checkbooks"],
    )
    assert_odcs_arrow_parity(res.budgets_parquet_path, c_budgets)
    assert_odcs_arrow_parity(res.vendors_parquet_path, c_vendors)
    assert_concept_type_consistency([c_budgets, c_vendors])

    # Verify calendar-year concept tags and dim_county_2022 many_to_one foreignKey on both tables.
    for contract in (c_budgets, c_vendors):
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
        res.budgets_receipt_path,
        res.budgets_odcs_path,
        res.vendors_receipt_path,
        res.vendors_odcs_path,
    ):
        txt = p.read_text(encoding="utf-8")
        assert "\u2014" not in txt
        assert "\u2013" not in txt
        assert users_prefix not in txt
        assert home_prefix not in txt
        json.loads(txt)


def test_preferred_source_dedup_gt10x_quarantine_and_eavs_anomaly_guard() -> None:
    """Verify BLOCKER-1: 1 canonical source per county-year, >10x quarantine, EAVS anomaly guard."""
    # Overlapping Albany NY (36001) across ny_osc_st3, mohr_mit_opcap, and mohr_general;
    # Somerset NJ (34035) 2012 with $119.77M outlier in mohr_mit_opcap vs $1.39M in mohr_general;
    # Hamilton NY (36041) 2012 with active < turnout; McPherson NE (31117) 2012 with jump flag.
    dim = pd.concat(
        [
            _make_dim_county_2022(),
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "34035",
                        "state_fips": "34",
                        "State_Abbr": "NJ",
                        "county_name": "Somerset County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "36041",
                        "state_fips": "36",
                        "State_Abbr": "NY",
                        "county_name": "Hamilton County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "31117",
                        "state_fips": "31",
                        "State_Abbr": "NE",
                        "county_name": "McPherson County",
                        "is_ct_planning_region": False,
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    mohr_gen = pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "NY",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "jurisdiction_name": "Albany",
                "jurisdiction_type": "County",
                "total_expenditure": 2_500_000.0,
            }
            for yr in (2012, 2013, 2014, 2015)
        ]
        + [
            {
                "Year": yr,
                "State_Abbr": "NJ",
                "county_fips_2022": "34035",
                "county_fips_2020": "34035",
                "jurisdiction_name": "Somerset",
                "jurisdiction_type": "County",
                "total_expenditure": 1_385_149.0 if yr == 2012 else 1_500_000.0,
            }
            for yr in (2009, 2010, 2011, 2012, 2013, 2014, 2015)
        ]
        + [
            {
                "Year": yr,
                "State_Abbr": "NY",
                "county_fips_2022": "36041",
                "county_fips_2020": "36041",
                "jurisdiction_name": "Hamilton",
                "jurisdiction_type": "County",
                "total_expenditure": 230_000.0,
            }
            for yr in (2009, 2010, 2011, 2012)
        ]
        + [
            {
                "Year": yr,
                "State_Abbr": "NE",
                "county_fips_2022": "31117",
                "county_fips_2020": "31117",
                "jurisdiction_name": "McPherson",
                "jurisdiction_type": "County",
                "total_expenditure": 12_000.0,
            }
            for yr in (2009, 2010, 2011, 2012)
        ]
    )
    mohr_op = pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "NY",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "county": "Albany",
                "elect_tot_expnd": 2_500_000.0,
            }
            for yr in (2012, 2013, 2014, 2015)
        ]
        + [
            {
                "Year": yr,
                "State_Abbr": "NJ",
                "county_fips_2022": "34035",
                "county_fips_2020": "34035",
                "county": "Somerset",
                "elect_tot_expnd": 119_769_201.47 if yr == 2012 else 1_500_000.0,
            }
            for yr in (2009, 2010, 2011, 2012, 2013, 2014, 2015)
        ]
    )
    ny_comp = pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "NY",
                "source_portal": "ny_osc_st3",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "jurisdiction_id": "010100000000",
                "jurisdiction_name": "Albany",
                "jurisdiction_type": "county",
                "account_code": "A1450_OPERATING",
                "coa_scope_grade": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "operating",
                "revenue_source": "county_general",
                "reported_amount_usd": 2_400_000.0,
                "election_spend_operating_usd": 2_400_000.0,
                "election_spend_capital_usd": np.nan,
                "total_jurisdiction_expenditure_usd": 650_000_000.0,
                "debt_service_usd": 45_000_000.0,
            }
            for yr in (2012, 2013, 2014, 2015)
        ]
    )
    ts_df = pd.DataFrame(
        [
            {
                "eavs_row_id": f"{yr}_36001",
                "Year": yr,
                "State_Abbr": "NY",
                "regist_actv": 180_000,
                "regist_tot": 200_000,
                "turnout_tot": 120_000,
            }
            for yr in (2012, 2014)
        ]
        + [
            {
                "eavs_row_id": f"{yr}_34035",
                "Year": yr,
                "State_Abbr": "NJ",
                "regist_actv": 195_000,
                "regist_tot": 210_000,
                "turnout_tot": 130_000,
            }
            for yr in (2012, 2014)
        ]
        + [
            # Hamilton NY 2012: corrupt active voters (940) < turnout (3186).
            {
                "eavs_row_id": "2012_36041",
                "Year": 2012,
                "State_Abbr": "NY",
                "regist_actv": 940,
                "regist_tot": 4958,
                "turnout_tot": 3186,
            },
            # McPherson NE 2012: regist_tot_jump_flag == True.
            {
                "eavs_row_id": "2012_31117",
                "Year": 2012,
                "State_Abbr": "NE",
                "regist_actv": 19_053,
                "regist_tot": 21_433,
                "turnout_tot": 295,
            },
        ]
    )
    gb_df = pd.DataFrame(
        [
            {
                "eavs_row_id": "2012_36001",
                "county_fips_2022": "36001",
                "regist_tot_jump_flag": False,
            },
            {
                "eavs_row_id": "2014_36001",
                "county_fips_2022": "36001",
                "regist_tot_jump_flag": False,
            },
            {
                "eavs_row_id": "2012_34035",
                "county_fips_2022": "34035",
                "regist_tot_jump_flag": False,
            },
            {
                "eavs_row_id": "2014_34035",
                "county_fips_2022": "34035",
                "regist_tot_jump_flag": False,
            },
            {
                "eavs_row_id": "2012_36041",
                "county_fips_2022": "36041",
                "regist_tot_jump_flag": False,
            },
            {
                "eavs_row_id": "2012_31117",
                "county_fips_2022": "31117",
                "regist_tot_jump_flag": True,
            },
        ]
    )
    eavs_panel = budget_harmonizer.build_eavs_county_voter_panel(ts_df, gb_df)

    df = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_general_df=mohr_gen,
        mohr_opcap_df=mohr_op,
        state_comptrollers_df=ny_comp,
        eavs_county_df=eavs_panel,
        dim_county_2022_df=dim,
    )

    # Zero duplicate (county_fips_2022, Year) keys among preferred or headline-comparable rows.
    hl = df[df["is_headline_comparable"]]
    assert int(hl.duplicated(subset=["county_fips_2022", "Year"]).sum()) == 0
    assert hl["cycle4_total_spend_per_active_voter"].notna().all()

    # Albany 2015 picks ny_osc_st3 strictly over mohr_mit_opcap and mohr_general.
    alb_2015 = df[(df["county_fips_2022"] == "36001") & (df["Year"] == 2015)]
    assert alb_2015.loc[alb_2015["is_preferred_source"], "source_system"].tolist() == ["ny_osc_st3"]
    assert alb_2015.loc[alb_2015["is_headline_comparable"], "source_system"].tolist() == [
        "ny_osc_st3"
    ]

    # Somerset NJ 2012: $119.77M mohr_mit_opcap row quarantined; clean mohr_general preferred.
    som_mo_2012 = df[
        (df["county_fips_2022"] == "34035")
        & (df["Year"] == 2012)
        & (df["source_system"] == "mohr_mit_opcap")
    ].iloc[0]
    assert som_mo_2012["data_quality_flag"] == "cross_source_gt10x_outlier"
    assert int(som_mo_2012["cycle4_years_observed"]) == 0
    assert pd.isna(som_mo_2012["cycle4_total_spend_per_active_voter"])
    assert bool(som_mo_2012["is_preferred_source"]) is False
    assert bool(som_mo_2012["is_headline_comparable"]) is False
    # 2013-2015 mohr_mit_opcap windows also exclude the corrupt 2012 row (<4 valid yrs).
    som_mo_2015 = df[
        (df["county_fips_2022"] == "34035")
        & (df["Year"] == 2015)
        & (df["source_system"] == "mohr_mit_opcap")
    ].iloc[0]
    assert int(som_mo_2015["cycle4_years_observed"]) == 3

    som_mg_2012 = df[
        (df["county_fips_2022"] == "34035")
        & (df["Year"] == 2012)
        & (df["source_system"] == "mohr_general")
    ].iloc[0]
    assert pd.isna(som_mg_2012["data_quality_flag"])
    assert bool(som_mg_2012["is_preferred_source"]) is True
    assert bool(som_mg_2012["is_headline_comparable"]) is True

    # Hamilton NY & McPherson NE 2012 flagged by eavs_denominator_anomaly_flag -> non-headline.
    ham_2012 = df[(df["county_fips_2022"] == "36041") & (df["Year"] == 2012)].iloc[0]
    assert bool(ham_2012["eavs_denominator_anomaly_flag"]) is True
    assert bool(ham_2012["is_headline_comparable"]) is False

    mcp_2012 = df[(df["county_fips_2022"] == "31117") & (df["Year"] == 2012)].iloc[0]
    assert bool(mcp_2012["eavs_denominator_anomaly_flag"]) is True
    assert bool(mcp_2012["is_headline_comparable"]) is False


def test_alfin_unsampled_annual_sample_zero_code89_and_share_lt1_guard() -> None:
    """Verify BLOCKER-2: unsampled county-gov annual_sample -> NaN, c89==0 -> NaN, share<1.0."""
    alfin = pd.DataFrame(
        [
            # 06001 Alameda has a real county gov in census_5yr 2012, unsampled in 2013.
            {
                "Year": 2012,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 500_000_000.0,
                "total_general_expenditure_usd": 6_000_000_000.0,
                "county_gov_code_89_total_usd": 120_000_000.0,
                "county_gov_general_expenditure_usd": 2_500_000_000.0,
            },
            {
                "Year": 2013,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "annual_sample",
                "has_county_gov": False,
                "code_89_total_usd": 20_000.0,
                "total_general_expenditure_usd": 50_000.0,
                "county_gov_code_89_total_usd": np.nan,
                "county_gov_general_expenditure_usd": np.nan,
            },
            # 09110 CT Planning Region genuinely has has_county_gov=False in all years.
            {
                "Year": 2022,
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": False,
                "code_89_total_usd": 150_000_000.0,
                "total_general_expenditure_usd": 3_500_000_000.0,
                "county_gov_code_89_total_usd": np.nan,
                "county_gov_general_expenditure_usd": np.nan,
            },
            {
                "Year": 2023,
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "annual_sample",
                "has_county_gov": False,
                "code_89_total_usd": 160_000_000.0,
                "total_general_expenditure_usd": 3_600_000_000.0,
                "county_gov_code_89_total_usd": np.nan,
                "county_gov_general_expenditure_usd": np.nan,
            },
            # 12001 Alachua 2012: $0.00 Code 89 non-report and corrupt $21k county-gov total.
            {
                "Year": 2012,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 0.0,
                "total_general_expenditure_usd": 21_000.0,
                "county_gov_code_89_total_usd": 0.0,
                "county_gov_general_expenditure_usd": 21_000.0,
            },
        ]
    )

    denom = budget_harmonizer.prepare_alfin_county_denominator(alfin)
    ala_2013 = denom[(denom["county_fips_2022"] == "06001") & (denom["Year"] == 2013)].iloc[0]
    assert pd.isna(ala_2013["alfin_code89_general_gov_usd"])
    assert pd.isna(ala_2013["alfin_total_direct_exp_usd"])

    ct_2023 = denom[(denom["county_fips_2022"] == "09110") & (denom["Year"] == 2023)].iloc[0]
    assert ct_2023["alfin_code89_general_gov_usd"] == pytest.approx(160_000_000.0)
    assert ct_2023["alfin_total_direct_exp_usd"] == pytest.approx(3_600_000_000.0)

    fl_2012 = denom[(denom["county_fips_2022"] == "12001") & (denom["Year"] == 2012)].iloc[0]
    assert pd.isna(fl_2012["alfin_code89_general_gov_usd"])

    # Impossible election_share_of_county_budget >= 1.0 is nulled.
    mg = pd.DataFrame(
        [
            {
                "Year": 2012,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "county_fips_2020": "12001",
                "jurisdiction_name": "Alachua",
                "jurisdiction_type": "County",
                "total_expenditure": 100_000.0,
            }
        ]
    )
    harm = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_general_df=mg,
        alfin_units_df=alfin,
        dim_county_2022_df=_make_dim_county_2022(),
    )
    assert pd.isna(harm.iloc[0]["election_share_of_county_budget"])
    assert int((harm["election_share_of_county_budget"] >= 1.0).sum()) == 0


def test_nyc_36061_nj_bundled_propagation_mi_partial_and_wi_exclusion() -> None:
    """Verify BLOCKER-3 & MAJOR-3: NYC 36061 guard, NJ propagation, MI partial, WI 2016 drop."""
    dim = pd.concat(
        [
            _make_dim_county_2022(),
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "36061",
                        "state_fips": "36",
                        "State_Abbr": "NY",
                        "county_name": "New York County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "34031",
                        "state_fips": "34",
                        "State_Abbr": "NJ",
                        "county_name": "Passaic County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "26099",
                        "state_fips": "26",
                        "State_Abbr": "MI",
                        "county_name": "Macomb County",
                        "is_ct_planning_region": False,
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    mohr_gen = pd.DataFrame(
        [
            # NYC 36061 in Mohr (5-borough consolidated spend).
            {
                "Year": yr,
                "State_Abbr": "NY",
                "county_fips_2022": "36061",
                "county_fips_2020": "36061",
                "jurisdiction_name": "New York",
                "jurisdiction_type": "County",
                "total_expenditure": 100_000_000.0,
            }
            for yr in (2012, 2013, 2014, 2015)
        ]
        + [
            # Passaic NJ 34031 bundled clerk years also present in mohr_general.
            {
                "Year": yr,
                "State_Abbr": "NJ",
                "county_fips_2022": "34031",
                "county_fips_2020": "34031",
                "jurisdiction_name": "Passaic",
                "jurisdiction_type": "County",
                "total_expenditure": 2_500_000.0,
            }
            for yr in (2010, 2011, 2012, 2013)
        ]
    )
    mohr_op = pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "NJ",
                "county_fips_2022": "34031",
                "county_fips_2020": "34031",
                "county": "Passaic",
                "elect_tot_expnd": 2_500_000.0,
                "county_clerk_election_no_breakdown": 150_000.0,
            }
            for yr in (2010, 2011, 2012, 2013)
        ]
        + [
            {
                "Year": yr,
                "State_Abbr": "MI",
                "county_fips_2022": "26099",
                "county_fips_2020": "26099",
                "county": "Macomb",
                "elect_tot_expnd": 25_000.0,
                "county_clerk_election_no_breakdown": np.nan,
            }
            for yr in (2012, 2013, 2014, 2015)
        ]
        + [
            # WI 2016 incomplete municipal rows in mohr_mit_opcap must be dropped.
            {
                "Year": 2016,
                "State_Abbr": "WI",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "county": "DANE COUNTY",
                "elect_tot_expnd": 200_000.0,
                "county_clerk_election_no_breakdown": np.nan,
            }
        ]
    )
    eavs = pd.DataFrame(
        [
            {
                "Year": yr,
                "county_fips_2022": fips,
                "eavs_active_voters": 500_000.0,
                "eavs_registered_voters": 550_000.0,
                "eavs_turnout_tot": 350_000.0,
                "eavs_denominator_anomaly_flag": False,
            }
            for yr in (2010, 2012, 2014)
            for fips in ("36061", "34031", "26099")
        ]
    )

    df = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_general_df=mohr_gen,
        mohr_opcap_df=mohr_op,
        eavs_county_df=eavs,
        dim_county_2022_df=dim,
    )

    # NYC 36061 Mohr rows: tagged, single-county per-voter ratios nulled, non-headline.
    nyc_rows = df[df["county_fips_2022"] == "36061"]
    assert (nyc_rows["data_quality_flag"] == "nyc_five_borough_consolidated").all()
    assert nyc_rows["cycle4_total_spend_per_active_voter"].isna().all()
    assert not nyc_rows["is_preferred_source"].any()
    assert not nyc_rows["is_headline_comparable"].any()

    # Passaic NJ 34031: propagated to clerk_elections_bundled in mohr_general too.
    passaic_mg = df[(df["county_fips_2022"] == "34031") & (df["source_system"] == "mohr_general")]
    assert (passaic_mg["coa_scope_grade"] == "clerk_elections_bundled").all()
    assert not passaic_mg["is_headline_comparable"].any()

    # Macomb MI 26099: downgraded to county_clerk_partial_authority and non-headline.
    mi_rows = df[df["State_Abbr"] == "MI"]
    assert (mi_rows["coa_scope_grade"] == "county_clerk_partial_authority").all()
    assert not mi_rows["is_preferred_source"].any()
    assert not mi_rows["is_headline_comparable"].any()

    # Incomplete WI 2016 mohr_mit_opcap rows excluded cleanly.
    assert len(df[(df["State_Abbr"] == "WI") & (df["source_system"] == "mohr_mit_opcap")]) == 0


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


def test_folded_mi_wa_va_coa_priority_tier_budget_share_and_cost_class() -> None:
    """Verify 2->1 COA budget fold: priority over Mohr, NULL MI budget share, and cost_class."""
    dim = pd.concat(
        [
            _make_dim_county_2022(),
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "26163",
                        "state_fips": "26",
                        "State_Abbr": "MI",
                        "county_name": "Wayne County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "53033",
                        "state_fips": "53",
                        "State_Abbr": "WA",
                        "county_name": "King County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "51013",
                        "state_fips": "51",
                        "State_Abbr": "VA",
                        "county_name": "Arlington County",
                        "is_ct_planning_region": False,
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    eavs_panel = pd.concat(
        [
            _make_eavs_county_panel(),
            pd.DataFrame(
                [
                    {
                        "Year": yr,
                        "county_fips_2022": fips,
                        "eavs_active_voters": 200_000.0,
                        "eavs_registered_voters": 220_000.0,
                        "eavs_turnout_tot": 140_000.0,
                        "eavs_mail_share": 0.50,
                    }
                    for yr in (2012, 2014, 2016, 2018, 2020, 2022, 2024)
                    for fips in ("26163", "53033", "51013")
                ]
            ),
        ],
        ignore_index=True,
    )
    # Mohr overlapping WA 2015-2016 + MI 2015 county-clerk-only.
    mohr_gen = pd.DataFrame(
        [
            {
                "Year": yr,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "county_fips_2020": "53033",
                "jurisdiction_name": "King",
                "jurisdiction_type": "County",
                "total_expenditure": 10_000_000.0,
            }
            for yr in (2015, 2016)
        ]
    )
    mi_wa_va = pd.DataFrame(
        [
            # MI 2015-2018: BOTH county_gov_only and county_plus_muni_twp_total + partial 2019.
            *[
                {
                    "Year": yr,
                    "fiscal_year": yr,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "county_fips_2020": "26163",
                    "county_name": "Wayne",
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "county_clerk_partial_authority",
                    "authority_coverage_tier": "county_gov_only",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "unsplit",
                    "revenue_source": "county_general",
                    "election_spend_total_usd": 1_000_000.0,
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": float("nan"),
                    "election_spend_debt_usd": float("nan"),
                    "sum_check_verified": True,
                    "data_quality_flag": "mi_county_clerk_partial_authority_excludes_munis",
                }
                for yr in (2015, 2016, 2017, 2018)
            ],
            *[
                {
                    "Year": yr,
                    "fiscal_year": yr,
                    "State_Abbr": "MI",
                    "county_fips_2022": "26163",
                    "county_fips_2020": "26163",
                    "county_name": "Wayne",
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_plus_muni_twp_total",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "unsplit",
                    "revenue_source": "unsplit",
                    "election_spend_total_usd": 4_000_000.0,
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": float("nan"),
                    "election_spend_debt_usd": float("nan"),
                    "sum_check_verified": True,
                    "data_quality_flag": None,
                }
                for yr in (2015, 2016, 2017, 2018)
            ],
            {
                "Year": 2019,
                "fiscal_year": 2019,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "county_name": "Wayne",
                "source_system": "mi_treasury_f65",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_plus_muni_twp_total",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "unsplit",
                "election_spend_total_usd": 1_200_000.0,
                "election_spend_operating_usd": float("nan"),
                "election_spend_capital_usd": float("nan"),
                "election_spend_debt_usd": float("nan"),
                "sum_check_verified": False,
                "data_quality_flag": "mi_partial_unit_panel",
            },
            # WA 2015-2018: operating-only rows (cap == 0.0 -> normalized to NaN under operating!).
            *[
                {
                    "Year": yr,
                    "fiscal_year": yr,
                    "State_Abbr": "WA",
                    "county_fips_2022": "53033",
                    "county_fips_2020": "53033",
                    "county_name": "King",
                    "source_system": "wa_sao_fit",
                    "coa_scope_grade": "election_only",
                    "authority_coverage_tier": "county_gov_full_authority",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "operating",
                    "revenue_source": "county_general",
                    "election_spend_total_usd": 12_000_000.0,
                    "election_spend_operating_usd": 12_000_000.0,
                    "election_spend_capital_usd": 0.0,
                    "election_spend_debt_usd": float("nan"),
                    "sum_check_verified": True,
                    "data_quality_flag": None,
                }
                for yr in (2015, 2016, 2017, 2018)
            ],
            # VA 2024 clean row.
            {
                "Year": 2024,
                "fiscal_year": 2024,
                "State_Abbr": "VA",
                "county_fips_2022": "51013",
                "county_fips_2020": "51013",
                "county_name": "Arlington",
                "source_system": "va_apa_exhibit_c1",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_or_independent_city_full_authority",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "county_general",
                "election_spend_total_usd": 3_500_000.0,
                "election_spend_operating_usd": float("nan"),
                "election_spend_capital_usd": float("nan"),
                "election_spend_debt_usd": float("nan"),
                "sum_check_verified": True,
                "data_quality_flag": None,
            },
        ]
    )
    alfin = pd.DataFrame(
        [
            {
                "Year": 2018,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "county_gov_code_89_total_usd": 20_000_000.0,
                "county_gov_general_expenditure_usd": 500_000_000.0,
                "code_89_total_usd": 50_000_000.0,
                "total_general_expenditure_usd": 900_000_000.0,
            },
            {
                "Year": 2018,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "county_gov_code_89_total_usd": 40_000_000.0,
                "county_gov_general_expenditure_usd": 1_200_000_000.0,
                "code_89_total_usd": 80_000_000.0,
                "total_general_expenditure_usd": 2_000_000_000.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "VA",
                "county_fips_2022": "51013",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "county_gov_code_89_total_usd": 15_000_000.0,
                "county_gov_general_expenditure_usd": 700_000_000.0,
                "code_89_total_usd": 15_000_000.0,
                "total_general_expenditure_usd": 700_000_000.0,
            },
        ]
    )

    out = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_general_df=mohr_gen,
        mi_wa_va_rollup_df=mi_wa_va,
        alfin_units_df=alfin,
        eavs_county_df=eavs_panel,
        dim_county_2022_df=dim,
    )
    assert len(out) == 2 + len(mi_wa_va)
    assert (
        int(out.loc[out["is_preferred_source"]].duplicated(["county_fips_2022", "Year"]).sum()) == 0
    )

    # Invariant #1: wa_sao_fit beats mohr_general on overlapping 2015-2016!
    wa_2015 = out[(out["county_fips_2022"] == "53033") & (out["Year"] == 2015)]
    assert set(wa_2015.loc[wa_2015["is_preferred_source"], "source_system"]) == {"wa_sao_fit"}
    assert set(wa_2015.loc[~wa_2015["is_preferred_source"], "source_system"]) == {"mohr_general"}

    # MI county_gov_only retained at is_preferred_source=False; MI full 2018 is headline.
    mi_cgo = out[out["authority_coverage_tier"] == "county_gov_only"]
    assert len(mi_cgo) == 4
    assert not bool(mi_cgo["is_preferred_source"].any())

    # Invariant #2: MI county_plus_muni_twp_total has NULL budget share despite ALFIN match!
    mi_2018 = out[
        (out["county_fips_2022"] == "26163")
        & (out["Year"] == 2018)
        & (out["authority_coverage_tier"] == "county_plus_muni_twp_total")
    ].iloc[0]
    assert bool(mi_2018["is_preferred_source"]) is True
    assert bool(mi_2018["is_headline_comparable"]) is True
    assert mi_2018["alfin_total_direct_exp_usd"] == pytest.approx(500_000_000.0)
    assert pd.isna(mi_2018["election_share_of_county_budget"])

    # Quarantined mi_partial_unit_panel row has 0 cycle4_years_observed & is_preferred_source=False.
    mi_2019 = out[(out["county_fips_2022"] == "26163") & (out["Year"] == 2019)].iloc[0]
    assert int(mi_2019["cycle4_years_observed"]) == 0
    assert bool(mi_2019["is_preferred_source"]) is False

    # WA operating-only rows have cost_class="operating", capital=NaN, valid ALFIN share & cycle4!
    wa_2018 = out[
        (out["county_fips_2022"] == "53033")
        & (out["Year"] == 2018)
        & (out["source_system"] == "wa_sao_fit")
    ].iloc[0]
    assert wa_2018["cost_class"] == "operating"
    assert wa_2018["election_spend_operating_usd"] == pytest.approx(12_000_000.0)
    assert pd.isna(wa_2018["election_spend_capital_usd"])
    assert pd.isna(wa_2018["cycle4_capital_spend_usd"])
    assert wa_2018["cycle4_operating_spend_usd"] == pytest.approx(48_000_000.0)
    assert wa_2018["election_share_of_county_budget"] == pytest.approx(
        12_000_000.0 / 1_200_000_000.0
    )
    assert bool(wa_2018["is_headline_comparable"]) is True

    # VA clean row gets preferred status and valid ALFIN share.
    va_2024 = out[(out["county_fips_2022"] == "51013") & (out["Year"] == 2024)].iloc[0]
    assert bool(va_2024["is_preferred_source"]) is True
    assert va_2024["election_share_of_county_budget"] == pytest.approx(3_500_000.0 / 700_000_000.0)

    # Idempotent re-fold via existing_budgets_df reproduces exact same rows and values.
    refolded = budget_harmonizer.build_county_election_budgets_harmonized(
        existing_budgets_df=out,
        mi_wa_va_rollup_df=mi_wa_va,
        alfin_units_df=alfin,
        eavs_county_df=eavs_panel,
        dim_county_2022_df=dim,
    )
    assert len(refolded) == len(out)
    assert refolded["source_system"].value_counts().to_dict() == (
        out["source_system"].value_counts().to_dict()
    )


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


def test_pa_a3_mohr_opcap_conflict_dedup_null_components_and_1pct_tolerance() -> None:
    """Verify conflict dedup (not lowest-total), strict NULLs, and 1% FL/NV tolerance."""
    dim = pd.concat(
        [
            _make_dim_county_2022(),
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "32031",
                        "state_fips": "32",
                        "State_Abbr": "NV",
                        "county_name": "Washoe County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "35045",
                        "state_fips": "35",
                        "State_Abbr": "NM",
                        "county_name": "San Juan County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "47061",
                        "state_fips": "47",
                        "State_Abbr": "TN",
                        "county_name": "Grundy County",
                        "is_ct_planning_region": False,
                    },
                    {
                        "county_fips_2022": "47033",
                        "state_fips": "47",
                        "State_Abbr": "TN",
                        "county_name": "Crockett County",
                        "is_ct_planning_region": False,
                    },
                ]
            ),
        ],
        ignore_index=True,
    )
    mohr_opcap = pd.DataFrame(
        [
            # TN Grundy 2005 conflicting duplicates -> tagged mohr_opcap_duplicate_conflict.
            {
                "Year": 2005,
                "State_Abbr": "TN",
                "county_fips_2022": "47061",
                "county_fips_2020": "47061",
                "county": "grundy",
                "elect_tot_expnd": 101_036.0,
            },
            {
                "Year": 2005,
                "State_Abbr": "TN",
                "county_fips_2022": "47061",
                "county_fips_2020": "47061",
                "county": "grundy",
                "elect_tot_expnd": 208_156.0,
            },
            # TN Crockett 2016 exact duplicates -> deduplicated cleanly with NO conflict flag.
            {
                "Year": 2016,
                "State_Abbr": "TN",
                "county_fips_2022": "47033",
                "county_fips_2020": "47033",
                "county": "Crockett",
                "elect_tot_expnd": 131_811.0,
            },
            {
                "Year": 2016,
                "State_Abbr": "TN",
                "county_fips_2022": "47033",
                "county_fips_2020": "47033",
                "county": "Crockett",
                "elect_tot_expnd": 131_811.0,
            },
            # FL conflicting duplicates: higher row has verified exact op+cap sum -> MUST win!
            {
                "Year": 2015,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "county_fips_2020": "12001",
                "county": "Alachua",
                "elect_tot_expnd": 100.0,
                "personal_services": np.nan,
                "operating_expenditure": np.nan,
                "capital_outlay": np.nan,
            },
            {
                "Year": 2015,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "county_fips_2020": "12001",
                "county": "Alachua",
                "elect_tot_expnd": 500_000.0,
                "personal_services": 300_000.0,
                "operating_expenditure": 180_000.0,
                "capital_outlay": 20_000.0,
            },
            # FL 2013 with 2.52% diff & missing capital -> fails 1% tol, cap stays NULL, unsplit.
            {
                "Year": 2013,
                "State_Abbr": "FL",
                "county_fips_2022": "12001",
                "county_fips_2020": "12001",
                "county": "Alachua",
                "elect_tot_expnd": 192_073.0,
                "personal_services": 145_666.0,
                "operating_expenditure": 41_562.0,
                "capital_outlay": np.nan,
            },
            # NV 2007 Washoe with 1.12% diff -> fails 1% tol, unsplit, sum_check_verified=False.
            {
                "Year": 2007,
                "State_Abbr": "NV",
                "county_fips_2022": "32031",
                "county_fips_2020": "32031",
                "county": "Washoe",
                "elect_tot_expnd": 2_669_705.0,
                "salaries_and_wages": 1_000_000.0,
                "employee_benefits": 550_880.0,
                "services_and_supplies": 1_000_000.0,
                "capital_outlay_b": 148_825.0,
            },
            # NV 2008 missing employee_benefits -> stays unsplit, never coerces ben to 0.0.
            {
                "Year": 2008,
                "State_Abbr": "NV",
                "county_fips_2022": "32031",
                "county_fips_2020": "32031",
                "county": "Washoe",
                "elect_tot_expnd": 6_121.0,
                "salaries_and_wages": 33.0,
                "employee_benefits": np.nan,
                "services_and_supplies": 6_088.0,
                "capital_outlay_b": np.nan,
            },
            # NM 2012 -> cost_class="operating", capital stays NULL (never hardcoded 0.0).
            {
                "Year": 2012,
                "State_Abbr": "NM",
                "county_fips_2022": "35045",
                "county_fips_2020": "35045",
                "county": "San Juan",
                "elect_tot_expnd": 511_704.0,
                "salaries": 338_617.0,
                "operating": 173_087.0,
            },
            # CA 2016 missing capital & null elect_tot_expnd -> skipped (no fabricated total).
            # CA 2015 missing capital with reported total -> operating, cap NULL, sum_ok=False.
            {
                "Year": 2015,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 900_000.0,
                "capital_total": np.nan,
                "elect_tot_expnd": 1_000_000.0,
            },
            # CA 2016 null elect_tot_expnd with both op & cap -> sum_ok=False (not tautological).
            {
                "Year": 2016,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county": "Alameda",
                "operating_total": 900_000.0,
                "capital_total": 100_000.0,
                "elect_tot_expnd": np.nan,
            },
        ]
    )
    out = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_opcap_df=mohr_opcap,
        dim_county_2022_df=dim,
    )

    # Grundy TN conflict flagged and excluded from preferred source.
    gru = out[out["county_fips_2022"] == "47061"].iloc[0]
    assert gru["data_quality_flag"] == "mohr_opcap_duplicate_conflict"
    assert int(gru["cycle4_years_observed"]) == 0
    assert bool(gru["is_preferred_source"]) is False

    # Crockett TN exact duplicate has no conflict flag.
    cro = out[out["county_fips_2022"] == "47033"].iloc[0]
    assert pd.isna(cro["data_quality_flag"])

    # FL 2015 chose exact-sum complete row ($500k), NOT lowest total ($100), and flagged conflict.
    fl15 = out[(out["county_fips_2022"] == "12001") & (out["Year"] == 2015)].iloc[0]
    assert fl15["election_spend_total_usd"] == pytest.approx(500_000.0)
    assert fl15["cost_class"] == "split_op_cap"
    assert bool(fl15["sum_check_verified"]) is True
    assert fl15["data_quality_flag"] == "mohr_opcap_duplicate_conflict"

    # FL 2013 (2.52% diff) fails tightened 1% tol; capital stays NULL.
    fl13 = out[(out["county_fips_2022"] == "12001") & (out["Year"] == 2013)].iloc[0]
    assert fl13["cost_class"] == "unsplit"
    assert pd.isna(fl13["election_spend_capital_usd"])
    assert bool(fl13["sum_check_verified"]) is False

    # NV 2007 (1.12% diff) fails tightened 1% tol; NV 2008 missing benefits stays unsplit.
    nv07 = out[(out["county_fips_2022"] == "32031") & (out["Year"] == 2007)].iloc[0]
    assert nv07["cost_class"] == "unsplit"
    assert bool(nv07["sum_check_verified"]) is False
    nv08 = out[(out["county_fips_2022"] == "32031") & (out["Year"] == 2008)].iloc[0]
    assert nv08["cost_class"] == "unsplit"
    assert pd.isna(nv08["election_spend_operating_usd"])

    # NM 2012 has cost_class="operating" and NULL capital (never 0.0).
    nm12 = out[out["county_fips_2022"] == "35045"].iloc[0]
    assert nm12["cost_class"] == "operating"
    assert nm12["election_spend_operating_usd"] == pytest.approx(511_704.0)
    assert pd.isna(nm12["election_spend_capital_usd"])
    assert bool(nm12["sum_check_verified"]) is True

    # CA 2015 missing capital preserves NULL; CA 2016 synthesized total is not sum_check_verified.
    ca15 = out[(out["county_fips_2022"] == "06001") & (out["Year"] == 2015)].iloc[0]
    assert ca15["cost_class"] == "operating"
    assert pd.isna(ca15["election_spend_capital_usd"])
    assert bool(ca15["sum_check_verified"]) is False
    ca16 = out[(out["county_fips_2022"] == "06001") & (out["Year"] == 2016)].iloc[0]
    assert bool(ca16["sum_check_verified"]) is False


def test_pa_a3_sum_check_honesty_ca_sco_ny_osc_wi_ct_and_mi_wa_va(tmp_path: Path) -> None:
    """Verify strict-NULL CA SCO, honest sum_check_verified, WA zero cap, and receipt URLs."""
    # CA SCO with missing fund column -> sum_check_verified=False; empty fund cols -> False.
    ca_null_fund = pd.DataFrame(
        [
            {
                "Year": 2020,
                "fiscal_year": 2020,
                "county_fips_2022": "06001",
                "total_election_expenditure": 100.0,
                "general_fund_expenditure": 100.0,
                "special_revenue_expenditure": np.nan,
            }
        ]
    )
    assert bool(budget_harmonizer.harmonize_ca_sco(ca_null_fund).iloc[0]["sum_check_verified"]) is (
        False
    )
    ca_no_funds = pd.DataFrame(
        [{"Year": 2020, "county_fips_2022": "06001", "total_election_expenditure": 100.0}]
    )
    assert bool(budget_harmonizer.harmonize_ca_sco(ca_no_funds).iloc[0]["sum_check_verified"]) is (
        False
    )

    # NY capital-only row keeps operating NULL and sum_check_verified=False; WI/CT emit False.
    comp = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "NY",
                "source_portal": "ny_osc_st3",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "jurisdiction_id": "0101",
                "jurisdiction_name": "Albany",
                "jurisdiction_type": "county",
                "cost_class": "capital",
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": 50_000.0,
                "total_jurisdiction_expenditure_usd": 1_000_000.0,
            },
            {
                "Year": 2023,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "jurisdiction_id": "WI_1",
                "jurisdiction_name": "DANE",
                "jurisdiction_type": "county",
                "reported_amount_usd": 100_000.0,
            },
            # Duplicate CT town jurisdiction_id within same year must be deduplicated.
            {
                "Year": 2023,
                "State_Abbr": "CT",
                "source_portal": "ct_opm_ucoa",
                "county_fips_2022": "09110",
                "jurisdiction_id": "CT_TOWN_1",
                "jurisdiction_name": "Town 1",
                "jurisdiction_type": "town",
                "reported_amount_usd": 5_000.0,
            },
            {
                "Year": 2023,
                "State_Abbr": "CT",
                "source_portal": "ct_opm_ucoa",
                "county_fips_2022": "09110",
                "jurisdiction_id": "CT_TOWN_1",
                "jurisdiction_name": "Town 1",
                "jurisdiction_type": "town",
                "reported_amount_usd": 5_000.0,
            },
        ]
    )
    sc = budget_harmonizer.harmonize_state_comptrollers(comp)
    ny = sc[sc["source_system"] == "ny_osc_st3"].iloc[0]
    assert ny["cost_class"] == "capital"
    assert pd.isna(ny["election_spend_operating_usd"])
    assert bool(ny["sum_check_verified"]) is False
    wi = sc[sc["source_system"] == "wi_dor_cmreb"].iloc[0]
    assert bool(wi["sum_check_verified"]) is False
    ct = sc[sc["source_system"] == "ct_opm_ucoa"].iloc[0]
    assert ct["election_spend_total_usd"] == pytest.approx(5_000.0)
    assert bool(ct["sum_check_verified"]) is False

    # MI/WA/VA checks op+cap==tot and never coerces WA synthetic 0.0 capital to split_op_cap.
    mv = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "source_system": "wa_sao_fit",
                "coa_scope_grade": "election_only",
                "cost_class": "split_op_cap",
                "election_spend_total_usd": 100.0,
                "election_spend_operating_usd": 100.0,
                "election_spend_capital_usd": 0.0,
                "sum_check_verified": True,
            },
            {
                "Year": 2022,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "source_system": "mi_treasury_f65",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_plus_muni_twp_total",
                "cost_class": "split_op_cap",
                "election_spend_total_usd": 500.0,
                "election_spend_operating_usd": 300.0,
                "election_spend_capital_usd": 100.0,
                "sum_check_verified": True,
            },
        ]
    )
    mv_out = budget_harmonizer.harmonize_mi_wa_va_coa(mv)
    wa = mv_out[mv_out["source_system"] == "wa_sao_fit"].iloc[0]
    assert wa["cost_class"] == "operating"
    assert pd.isna(wa["election_spend_capital_usd"])
    assert bool(wa["sum_check_verified"]) is True
    mi = mv_out[mv_out["source_system"] == "mi_treasury_f65"].iloc[0]
    assert bool(mi["sum_check_verified"]) is False

    # Receipt source_urls must list only sources actually emitted (no ALFIN or unused portals).
    inp = tmp_path / "in"
    out = tmp_path / "out"
    inp.mkdir()
    _make_dim_county_2022().to_parquet(inp / "dim.parquet", index=False)
    pd.DataFrame(
        [
            {
                "Year": 2016,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "jurisdiction_name": "Alameda",
                "jurisdiction_type": "County",
                "total_expenditure": 1_000_000.0,
            }
        ]
    ).to_parquet(inp / "mg.parquet", index=False)
    res = budget_harmonizer.build_budget_harmonizer_outputs(
        output_dir=out,
        mohr_general_path=inp / "mg.parquet",
        dim_county_2022_path=inp / "dim.parquet",
        min_free_gib=0.0,
    )
    rec = json.loads(res.budgets_receipt_path.read_text(encoding="utf-8"))
    assert rec["source_urls"] == ["doi:10.7910/DVN/CSA1IL"]
    vrec = json.loads(res.vendors_receipt_path.read_text(encoding="utf-8"))
    assert vrec["source_urls"] == []


def test_alfin_has_county_gov_unit_scope_and_county_gov_only_share_guard() -> None:
    """Verify ALFIN unit-scope flags (MA Barnstable vs Berkshire) and share mismatch guard."""
    empty_denom = budget_harmonizer.prepare_alfin_county_denominator(pd.DataFrame())
    assert list(empty_denom.columns) == [
        "Year",
        "county_fips_2022",
        "alfin_code89_general_gov_usd",
        "alfin_total_direct_exp_usd",
        "alfin_survey_kind",
        "alfin_has_county_gov",
        "alfin_unit_scope",
    ]

    alfin = pd.DataFrame(
        [
            # MA Barnstable 25001: retains county government ($21.88M county-gov-only)
            {
                "Year": 2022,
                "State_Abbr": "MA",
                "county_fips_2022": "25001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 264_971_000.0,
                "total_general_expenditure_usd": 1_287_496_000.0,
                "county_gov_code_89_total_usd": 5_217_000.0,
                "county_gov_general_expenditure_usd": 21_875_000.0,
            },
            # MA Berkshire 25003: abolished county government ($576.78M all-local-units)
            {
                "Year": 2022,
                "State_Abbr": "MA",
                "county_fips_2022": "25003",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": False,
                "code_89_total_usd": 96_171_000.0,
                "total_general_expenditure_usd": 576_775_000.0,
                "county_gov_code_89_total_usd": np.nan,
                "county_gov_general_expenditure_usd": np.nan,
            },
            # CA Alameda 06001: county gov in census_5yr 2022, unsampled in annual_sample 2023
            {
                "Year": 2022,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 500_000_000.0,
                "total_general_expenditure_usd": 6_000_000_000.0,
                "county_gov_code_89_total_usd": 120_000_000.0,
                "county_gov_general_expenditure_usd": 2_500_000_000.0,
            },
            {
                "Year": 2023,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "annual_sample",
                "has_county_gov": False,
                "code_89_total_usd": 10_000.0,
                "total_general_expenditure_usd": 40_000.0,
                "county_gov_code_89_total_usd": np.nan,
                "county_gov_general_expenditure_usd": np.nan,
            },
        ]
    )

    denom = budget_harmonizer.prepare_alfin_county_denominator(alfin)
    barn = denom[(denom["county_fips_2022"] == "25001") & (denom["Year"] == 2022)].iloc[0]
    berk = denom[(denom["county_fips_2022"] == "25003") & (denom["Year"] == 2022)].iloc[0]
    ala23 = denom[(denom["county_fips_2022"] == "06001") & (denom["Year"] == 2023)].iloc[0]

    assert bool(barn["alfin_has_county_gov"]) is True
    assert barn["alfin_unit_scope"] == "county_gov_only"
    assert barn["alfin_code89_general_gov_usd"] == pytest.approx(5_217_000.0)
    assert barn["alfin_total_direct_exp_usd"] == pytest.approx(21_875_000.0)

    assert bool(berk["alfin_has_county_gov"]) is False
    assert berk["alfin_unit_scope"] == "all_local_units_combined"
    assert berk["alfin_code89_general_gov_usd"] == pytest.approx(96_171_000.0)
    assert berk["alfin_total_direct_exp_usd"] == pytest.approx(576_775_000.0)

    assert pd.isna(ala23["alfin_has_county_gov"])
    assert pd.isna(ala23["alfin_unit_scope"])
    assert pd.isna(ala23["alfin_total_direct_exp_usd"])

    # In build_county_election_budgets_harmonized, election_share_of_county_budget MUST be NULL
    # whenever alfin_unit_scope == 'all_local_units_combined' AND authority_coverage_tier ==
    # 'county_gov_only', while valid county_gov_only / county_gov_full_authority ratios succeed.
    dim22 = pd.DataFrame(
        [
            {"county_fips_2022": "25001", "county_name": "Barnstable County"},
            {"county_fips_2022": "25003", "county_name": "Berkshire County"},
            {"county_fips_2022": "06001", "county_name": "Alameda County"},
        ]
    )
    existing = pd.DataFrame(
        [
            {
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "MA",
                "county_fips_2022": "25003",
                "county_fips_2020": "25003",
                "county_name": "Berkshire County",
                "source_system": "mohr_general",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_gov_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "unsplit",
                "election_spend_total_usd": 500_000.0,
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": np.nan,
                "election_spend_debt_usd": np.nan,
                "sum_check_verified": False,
                "data_quality_flag": None,
            },
            {
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "county_name": "Alameda County",
                "source_system": "ca_sco",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_gov_full_authority",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "county_general",
                "election_spend_total_usd": 12_500_000.0,
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": np.nan,
                "election_spend_debt_usd": np.nan,
                "sum_check_verified": True,
                "data_quality_flag": None,
            },
        ]
    )
    harm = budget_harmonizer.build_county_election_budgets_harmonized(
        existing_budgets_df=existing,
        alfin_units_df=alfin,
        dim_county_2022_df=dim22,
    )
    berk_h = harm[harm["county_fips_2022"] == "25003"].iloc[0]
    ala_h = harm[harm["county_fips_2022"] == "06001"].iloc[0]
    assert bool(berk_h["alfin_has_county_gov"]) is False
    assert berk_h["alfin_unit_scope"] == "all_local_units_combined"
    assert pd.isna(berk_h["election_share_of_county_budget"])
    assert bool(ala_h["alfin_has_county_gov"]) is True
    assert ala_h["alfin_unit_scope"] == "county_gov_only"
    assert ala_h["election_share_of_county_budget"] == pytest.approx(12_500_000.0 / 2_500_000_000.0)


def test_select_mart6_budget_rows_rescues_mi_ct_wi_without_breaking_preferred_invariant() -> None:
    """Verify select_mart6_budget_rows overlays MI w7c and rescues CT/WI proxy rows safely."""
    dim22 = pd.DataFrame(
        [
            {"county_fips_2022": "36001", "county_name": "Albany County"},
            {"county_fips_2022": "09110", "county_name": "Capitol Planning Region"},
            {"county_fips_2022": "55025", "county_name": "Dane County"},
            {"county_fips_2022": "26163", "county_name": "Wayne County"},
            {"county_fips_2022": "26001", "county_name": "Alcona County"},
            {"county_fips_2022": "34001", "county_name": "Atlantic County"},
            {"county_fips_2022": "53033", "county_name": "King County"},
        ]
    )
    comp = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "NY",
                "source_portal": "ny_osc_st3",
                "county_fips_2022": "36001",
                "county_fips_2020": "36001",
                "jurisdiction_id": "NY_01",
                "jurisdiction_name": "Albany",
                "jurisdiction_type": "county",
                "cost_class": "operating",
                "election_spend_operating_usd": 2_000_000.0,
                "election_spend_capital_usd": np.nan,
                "total_jurisdiction_expenditure_usd": 500_000_000.0,
            },
            {
                "Year": 2022,
                "State_Abbr": "CT",
                "source_portal": "ct_opm_ucoa",
                "county_fips_2022": "09110",
                "jurisdiction_id": "CT_01",
                "jurisdiction_name": "Hartford",
                "jurisdiction_type": "town",
                "reported_amount_usd": 950_000.0,
            },
            {
                "Year": 2022,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55025",
                "county_fips_2020": "55025",
                "jurisdiction_id": "WI_13",
                "jurisdiction_name": "Dane",
                "jurisdiction_type": "county",
                "reported_amount_usd": 1_200_000.0,
            },
        ]
    )
    mohr_gen = pd.DataFrame(
        [
            # Lower-priority Mohr row for WA 53033 (should be overridden by w7c wa_sao_fit)
            {
                "Year": 2022,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "county_fips_2020": "53033",
                "jurisdiction_name": "King",
                "jurisdiction_type": "County",
                "total_expenditure": 15_000_000.0,
            },
            # Legacy MI partial-authority row (must NOT become preferred)
            {
                "Year": 2022,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "jurisdiction_name": "Wayne",
                "jurisdiction_type": "County",
                "total_expenditure": 3_000_000.0,
            },
        ]
    )
    mohr_opcap = pd.DataFrame(
        [
            # NJ bundled clerk row: excluded from both preferred and general_admin_proxy fallback
            {
                "Year": 2022,
                "State_Abbr": "NJ",
                "county_fips_2022": "34001",
                "county_fips_2020": "34001",
                "county": "Atlantic",
                "elect_tot_expnd": 1_500_000.0,
                "county_clerk_election_no_breakdown": 1_500_000.0,
            }
        ]
    )
    alfin = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 200_000_000.0,
                "total_general_expenditure_usd": 2_000_000_000.0,
                "county_gov_code_89_total_usd": 100_000_000.0,
                "county_gov_general_expenditure_usd": 1_000_000_000.0,
            },
            {
                "Year": 2022,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 400_000_000.0,
                "total_general_expenditure_usd": 4_000_000_000.0,
                "county_gov_code_89_total_usd": 200_000_000.0,
                "county_gov_general_expenditure_usd": 2_000_000_000.0,
            },
            {
                "Year": 2022,
                "State_Abbr": "WI",
                "county_fips_2022": "55025",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 150_000_000.0,
                "total_general_expenditure_usd": 1_500_000_000.0,
                "county_gov_code_89_total_usd": 75_000_000.0,
                "county_gov_general_expenditure_usd": 750_000_000.0,
            },
        ]
    )

    harmonized = budget_harmonizer.build_county_election_budgets_harmonized(
        mohr_general_df=mohr_gen,
        mohr_opcap_df=mohr_opcap,
        state_comptrollers_df=comp,
        alfin_units_df=alfin,
        dim_county_2022_df=dim22,
    )
    # Critical invariant: is_preferred_source stays strictly False on CT/WI general_admin_proxy.
    assert not bool(
        harmonized.loc[
            harmonized["coa_scope_grade"] == "general_admin_proxy", "is_preferred_source"
        ].any()
    )

    mi_wa_va_rollup = pd.DataFrame(
        [
            # Clean MI county_plus_muni_twp_total election_only row (rescued!)
            {
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "county_name": "Wayne County",
                "source_system": "mi_treasury_f65",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_plus_muni_twp_total",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "unsplit",
                "election_spend_total_usd": 18_500_000.0,
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": np.nan,
                "election_spend_debt_usd": np.nan,
                "sum_check_verified": True,
                "is_headline_comparable": True,
                "data_quality_flag": None,
            },
            # MI county_gov_only partial row (excluded!)
            {
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "county_name": "Wayne County",
                "source_system": "mi_treasury_f65",
                "coa_scope_grade": "county_clerk_partial_authority",
                "authority_coverage_tier": "county_gov_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "unsplit",
                "election_spend_total_usd": 3_100_000.0,
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": np.nan,
                "election_spend_debt_usd": np.nan,
                "sum_check_verified": True,
                "is_headline_comparable": False,
                "data_quality_flag": "mi_county_clerk_partial_authority_excludes_munis",
            },
            # Quarantined MI partial unit panel row (excluded!)
            {
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "MI",
                "county_fips_2022": "26001",
                "county_fips_2020": "26001",
                "county_name": "Alcona County",
                "source_system": "mi_treasury_f65",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_plus_muni_twp_total",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "revenue_source": "unsplit",
                "election_spend_total_usd": 120_000.0,
                "election_spend_operating_usd": np.nan,
                "election_spend_capital_usd": np.nan,
                "election_spend_debt_usd": np.nan,
                "sum_check_verified": True,
                "is_headline_comparable": False,
                "data_quality_flag": "mi_partial_unit_panel",
            },
            # Audited WA SAO FIT row overriding mohr_general
            {
                "Year": 2022,
                "fiscal_year": 2022,
                "State_Abbr": "WA",
                "county_fips_2022": "53033",
                "county_fips_2020": "53033",
                "county_name": "King County",
                "source_system": "wa_sao_fit",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_gov_full_authority",
                "spend_basis": "actual_expenditure",
                "cost_class": "operating",
                "revenue_source": "county_general",
                "election_spend_total_usd": 22_000_000.0,
                "election_spend_operating_usd": 22_000_000.0,
                "election_spend_capital_usd": np.nan,
                "election_spend_debt_usd": np.nan,
                "sum_check_verified": True,
                "is_headline_comparable": True,
                "data_quality_flag": None,
            },
        ]
    )

    selected = budget_harmonizer.select_mart6_budget_rows(
        harmonized, mi_wa_va_rollup_df=mi_wa_va_rollup
    )
    assert int(selected.duplicated(subset=["Year", "county_fips_2022"]).sum()) == 0
    assert set(selected["county_fips_2022"]) == {"36001", "09110", "55025", "26163", "53033"}
    assert "34001" not in set(selected["county_fips_2022"])
    assert "26001" not in set(selected["county_fips_2022"])
    elec_only_sel = selected[selected["coa_scope_grade"] == "election_only"]
    assert bool(elec_only_sel["is_admissible_county_budget"].all())

    # MI rescued cleanly with NULL budget share on county_plus_muni_twp_total
    mi = selected[selected["county_fips_2022"] == "26163"].iloc[0]
    assert mi["source_system"] == "mi_treasury_f65"
    assert mi["coa_scope_grade"] == "election_only"
    assert mi["authority_coverage_tier"] == "county_plus_muni_twp_total"
    assert bool(mi["is_preferred_source"]) is True
    assert mi["election_spend_total_usd"] == pytest.approx(18_500_000.0)
    assert pd.isna(mi["election_share_of_county_budget"])

    # WA SAO FIT overrides mohr_general and computes valid county_gov share
    wa = selected[selected["county_fips_2022"] == "53033"].iloc[0]
    assert wa["source_system"] == "wa_sao_fit"
    assert bool(wa["is_preferred_source"]) is True
    assert wa["election_spend_total_usd"] == pytest.approx(22_000_000.0)
    assert wa["election_share_of_county_budget"] == pytest.approx(22_000_000.0 / 2_000_000_000.0)

    # CT & WI fallback rows: attached proxy (NOT admissible/preferred/headline; op/cap/share NULL)
    for fips, expected_src, expected_tot in (
        ("09110", "ct_opm_ucoa", 950_000.0),
        ("55025", "wi_dor_cmreb", 1_200_000.0),
    ):
        row = selected[selected["county_fips_2022"] == fips].iloc[0]
        assert row["source_system"] == expected_src
        assert row["coa_scope_grade"] == "general_admin_proxy"
        assert bool(row["is_admissible_county_budget"]) is False
        assert bool(row["is_preferred_source"]) is False
        assert bool(row["is_headline_comparable"]) is False
        assert row["election_spend_total_usd"] == pytest.approx(expected_tot)
        assert pd.isna(row["election_spend_operating_usd"])
        assert pd.isna(row["election_spend_capital_usd"])
        assert pd.isna(row["election_share_of_county_budget"])
