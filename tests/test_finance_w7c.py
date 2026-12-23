"""Comprehensive offline unit & contract tests for Wave 7-C election finance modules.

Covers:
1. ``companions.finance.mi_wa_va_coa``:
   - MI Treasury Form F-65 Account 262 parsing, St. Clair / Sanilac FIPS parity, and
     explicit separation of ``county_gov_only`` (partial authority) vs
     ``county_plus_muni_twp_total`` (full authority) in ``mi_wa_va_county_rollup``.
   - WA SAO FIT Schedule 1 dynamic ``Ref_AccountDesc`` BARS 514.40 / 514.90 resolution
     (excluding deleted hierarchy code 6417), operating vs capital ExpObj splitting, and
     exclusion of municipal RCW 29A.04.410 reimbursements from county rollups.
   - VA APA Exhibit C1 parsing keeping independent cities strictly distinct from surrounding
     counties (Alexandria 51510 != Arlington 51013; Fairfax City 51600 != Fairfax County 51059)
     and flagging non-filers (Total == 0 and Board of Elections == 0) with null spend.
2. ``companions.finance.vendor_checkbooks_v2``:
   - Dominion Voting Systems + post-October-2025 Liberty Vote USA Inc lineage normalization
     (``vendor_canonical="DOMINION"``, ``vendor_parent_lineage="Dominion / Liberty Vote"``,
     ``rebrand_post_oct2025_flag=True``).
   - Zero false positives: ``XTENEX``, ``ANTENEX``, ``UNISYNC``, ``OLD DOMINION``,
     ``NEW DOMINION``, ``DOMINION ENERGY``, ``JOBPRO``, ``IMDBPRO`` strictly rejected.
   - Delaware ``ELECTION SYSTEMS  SOFTWARE LLC`` (missing ampersand) matched + line-item
     columns (``short_contract_number``, ``item_description``, ``unit_of_measure``) preserved.
   - Chicago BOEC (``1714000000``) distinct from Suburban Cook (``1703100000``); CT
     ``ajdm-rvz7`` / ``avfh-2eg7`` overlap deduplicated without double counting; Macoupin
     Alliance Grant ``TOTAL SPENT`` summary row isolated via ``is_summary_total=True``.
   - PII allowlist stripping drops upstream contact/email/phone/address columns cleanly.
3. ``companions.finance.irs_990_grants``:
   - Pure-stdlib XML parsing of IRS Form 990 Schedule I (``RecipientTable``) and Form 990-PF
     Part XV (``GrantOrContributionPdDurYrGrp``), stripping street addresses and individual
     person recipients, verifying internal ``<Filer><EIN>`` match, rejecting DTD/XXE payloads,
     and bridging unambiguous ZIP5 -> ``county_fips_2022``.
   - Dataverse parsers for Pope/Mohr NC (``DVN/8KNF3I``), Hill CA (``DVN/ITG1TE``), and
     Ritter/Tolbert CEA Index (``DVN/FLWCVT``, preserving AK statewide and CT legacy 2020).
4. Hygiene & ODCS v3.2.0 Arrow parity checks across all new Wave 7-C modules.
"""

from __future__ import annotations

import io
from pathlib import Path

import httpx
import openpyxl
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean
from companions.finance import irs_990_grants, mi_wa_va_coa, vendor_checkbooks_v2
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract_from_parquet
from eavs import grant_places
from eavs.io import write_parquet_atomic


def _make_va_apa_workbook(path: Path, *, include_fips_col: bool) -> Path:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Exhibit C1"
    ws.append(["COMPARATIVE REPORT"])
    ws.append(["EXHIBIT C1: GENERAL GOVERNMENT ADMINISTRATION EXPENDITURES BY ACTIVITY"])
    ws.append(["FOR THE YEAR ENDED JUNE 30, 2025"])
    ws.append([])
    ws.append([])
    if include_fips_col:
        ws.append(
            [
                "No.",
                "Locality \nCity of:",
                "FIPS Code",
                "Legislative",
                "General and Financial Administration",
                "Board of Elections",
                "Total",
                "Total Population",
                "Board of Elections Population",
            ]
        )
        ws.append(
            [1, "Alexandria", "510", 1_392_023, 44_711_375, 2_190_152, 48_293_550, 159_363, 159_363]
        )
        ws.append([2, "Colonial Heights", "570", 0, 0, 0, 0, 18_150, 0])
        ws.append([3, "Fairfax", "600", 500_000, 12_000_000, 410_000, 12_910_000, 24_800, 24_800])
        ws.append([3, "Total", "", 1_892_023, 56_711_375, 2_600_152, 61_203_550, 202_313, 184_163])
        ws.append(
            [
                "No.",
                "Locality \nCounty of:",
                "FIPS Code",
                "Legislative",
                "General and Financial Administration",
                "Board of Elections",
                "Total",
                "Total Population",
                "Board of Elections Population",
            ]
        )
        ws.append(
            [1, "Arlington", "013", 2_000_000, 60_000_000, 3_500_000, 65_500_000, 238_000, 238_000]
        )
        ws.append(
            [
                2,
                "Fairfax",
                "059",
                8_000_000,
                150_000_000,
                11_250_000,
                169_250_000,
                1_150_000,
                1_150_000,
            ]
        )
        # Orange County FY2025 pattern: Total > 0, Board of Elections == 0, BOE Population == 0
        ws.append([3, "Orange", "137", 400_000, 4_540_149, 0, 4_940_149, 38_000, 0])
        ws.append(
            [3, "Total", "", 10_400_000, 214_540_149, 14_750_000, 239_690_149, 1_426_000, 1_388_000]
        )
        ws.append(
            [
                "No.",
                "Locality \nTown of:",
                "FIPS Code",
                "Legislative",
                "General and Financial Administration",
                "Board of Elections",
                "Total",
                "Total Population",
                "Board of Elections Population",
            ]
        )
        ws.append([1, "Leesburg", "", 400_000, 5_000_000, 0, 5_400_000, 49_000, 0])
    else:
        ws.append(
            [
                "No.",
                "Locality \nCity of:",
                "Legislative",
                "General and Financial Administration",
                "Board of Elections",
                "Total",
                "Total Population",
            ]
        )
        ws.append([1, "Alexandria", 1_172_201, 42_654_555, 1_432_804, 45_259_560, 158_591])
        ws.append([2, "Fairfax", 450_000, 11_000_000, 390_000, 11_840_000, 24_500])
        ws.append(
            [
                "No.",
                "Locality \nCounty of:",
                "Legislative",
                "General and Financial Administration",
                "Board of Elections",
                "Total",
                "Total Population",
            ]
        )
        ws.append([1, "Arlington", 1_900_000, 55_000_000, 3_100_000, 60_000_000, 235_000])
        ws.append([2, "Fairfax", 7_500_000, 140_000_000, 10_100_000, 157_600_000, 1_140_000])
    wb.save(path)
    return path


def _make_wa_fit_workbook(path: Path) -> Path:
    wb = openpyxl.Workbook()
    ws_s1 = wb.active
    assert ws_s1 is not None
    ws_s1.title = "Schedule1_2024"
    ws_s1.append(
        [
            "MCAG",
            "Name",
            "GovernmentTypeCode",
            "County",
            "Year",
            "Amount",
            "FundNumber",
            "FundName",
            "BARSAccountId",
            "ExpenditureObjectCode",
        ]
    )
    # King County operating Election Services (514.40) + Voter Reg (514.90) + Capital (ExpObj 60)
    ws_s1.append(["0117", "", "06", "17", 2024, 15_000_000.0, "001", "General", 6371, "10"])
    ws_s1.append(["0117", "", "06", "17", 2024, 2_500_000.0, "001", "General", 6112, "40/50"])
    ws_s1.append(["0117", "", "06", "17", 2024, 500_000.0, "301", "Capital", 6371, "60"])
    # Deleted historical subelement 6417 MUST be ignored
    ws_s1.append(["0117", "", "06", "17", 2024, 999_999.0, "001", "General", 6417, "40/50"])
    # City of Seattle municipal reimbursement under RCW 29A.04.410 (GovTypeCode='07')
    ws_s1.append(["0447", "", "07", "17", 2024, 3_200_000.0, "001", "General", 6371, "40/50"])
    # Unfiled county-year (Chelan County 53007): city reimbursement with NO county row
    ws_s1.append(["0267", "", "07", "4", 2024, 45_649.0, "001", "General", 6371, "40/50"])

    ws_ac = wb.create_sheet("Ref_AccountDesc")
    ws_ac.append(["Id", "LogicalAccount", "CategoryDisplay", "Name", "DeletedFromHierarchy"])
    ws_ac.append([6371, "51440", "514.40", "Election Services", False])
    ws_ac.append([6112, "51490", "514.90", "Voters Registration Services", False])
    ws_ac.append([6417, "51440", "514.40", "Finance/Records-Training", True])

    ws_co = wb.create_sheet("Ref_Counties")
    ws_co.append(["CountyCode", "CountyName"])
    ws_co.append(["17", "King"])
    ws_co.append(["4", "Chelan"])

    ws_rg = wb.create_sheet("Ref_Governments")
    ws_rg.append(["MCAG", "CommonName", "LegalName"])
    ws_rg.append(["0117", "King County", "King County"])
    ws_rg.append(["0447", "City of Seattle", "City of Seattle"])
    ws_rg.append(["0267", "City of Wenatchee", "City of Wenatchee"])

    ws_eo = wb.create_sheet("Ref_ExpObjects")
    ws_eo.append(["Id", "Name"])
    ws_eo.append(["10", "Salaries and Wages"])
    ws_eo.append(["40/50", "Services and Pass-Throughs"])
    ws_eo.append(["60", "Capital Outlays"])

    wb.save(path)
    return path


def test_mi_f65_authority_split_and_fips_mapping() -> None:
    feats = [
        {
            "attributes": {
                "LocalUnitID": 74,
                "Name": "ST CLAIR COUNTY",
                "CityName": "St Clair County",
                "CountyCd": "74",
                "LocalUnitCd": "000",
                "LocalUnitType": "0",
                "Type": "COUNTY",
                "STATUS_NBR": 1,
                "FiscalYear": 2024,
                "Fund": "General Fund",
                "Account": "262",
                "Amount": "450000.00",
                "FIPSCode": "147",
            }
        },
        {
            "attributes": {
                "LocalUnitID": 7401,
                "Name": "PORT HURON CITY",
                "CityName": "Port Huron City",
                "CountyCd": "74",
                "LocalUnitCd": "010",
                "LocalUnitType": "2",
                "Type": "CITY",
                "STATUS_NBR": 1,
                "FiscalYear": 2024,
                "Fund": "General Fund",
                "Account": "262",
                "Amount": "210000.00",
                "FIPSCode": "65820",
            }
        },
        {
            "attributes": {
                "UniqueID": "2024_262, Elections_7402_T2R7C2",
                "LocalUnitID": 7402,
                "Name": "KIMBALL TOWNSHIP",
                "CityName": "Kimball Township",
                "CountyCd": "74",
                "LocalUnitCd": "020",
                "LocalUnitType": "1",
                "Type": "TOWNSHIP",
                "STATUS_NBR": 0,
                "FiscalYear": 2024,
                "Fund": "General Fund",
                "Account": "262",
                "Amount": "85000.00",
                "FIPSCode": "43320",
            }
        },
        # Exact upstream duplicate UniqueID MUST be deduplicated (never double-counted).
        {
            "attributes": {
                "UniqueID": "2024_262, Elections_7402_T2R7C2",
                "LocalUnitID": 7402,
                "Name": "KIMBALL TOWNSHIP",
                "CityName": "Kimball Township",
                "CountyCd": "74",
                "LocalUnitCd": "020",
                "LocalUnitType": "1",
                "Type": "TOWNSHIP",
                "STATUS_NBR": 0,
                "FiscalYear": 2024,
                "Fund": "General Fund",
                "Account": "262",
                "Amount": "85000.00",
                "FIPSCode": "43320",
            }
        },
    ]
    actuals = mi_wa_va_coa.parse_mi_f65_features(feats)
    assert len(actuals) == 3
    assert set(actuals["county_fips_2022"].tolist()) == {"26147"}
    assert set(actuals["coa_purity"].tolist()) == {"election_only"}

    rollup = mi_wa_va_coa.build_mi_wa_va_county_rollup(actuals)
    assert len(rollup) == 2
    by_tier = {row.authority_coverage_tier: row for row in rollup.itertuples(index=False)}
    assert by_tier["county_gov_only"].election_spend_total_usd == pytest.approx(450_000.0)
    assert by_tier["county_gov_only"].coa_scope_grade == "county_clerk_partial_authority"
    assert not bool(by_tier["county_gov_only"].is_headline_comparable)

    assert by_tier["county_plus_muni_twp_total"].election_spend_total_usd == pytest.approx(
        745_000.0
    )
    assert by_tier["county_plus_muni_twp_total"].coa_scope_grade == "election_only"
    assert by_tier["county_plus_muni_twp_total"].muni_twp_unit_count == 2
    assert bool(by_tier["county_plus_muni_twp_total"].is_headline_comparable)


def test_wa_fit_parses_bars_and_excludes_city_reimbursements_from_county_rollup(
    tmp_path: Path,
) -> None:
    wb_path = _make_wa_fit_workbook(tmp_path / "wa_2024.xlsx")
    actuals = mi_wa_va_coa.parse_wa_fit_workbook(wb_path, year=2024)
    # 3 King county rows + 1 Seattle city row + 1 Wenatchee city row; deleted 6417 excluded!
    assert len(actuals) == 5
    assert set(actuals["county_fips_2022"].tolist()) == {"53033", "53007"}
    assert set(actuals["account_code"].tolist()) == {"WA_BARS_514.40", "WA_BARS_514.90"}

    rollup = mi_wa_va_coa.build_mi_wa_va_county_rollup(actuals)
    assert len(rollup) == 2
    by_fips = {r.county_fips_2022: r for r in rollup.itertuples(index=False)}
    row = by_fips["53033"]
    assert row.authority_coverage_tier == "county_gov_full_authority"
    assert row.election_spend_operating_usd == pytest.approx(17_500_000.0)
    assert row.election_spend_capital_usd == pytest.approx(500_000.0)
    assert row.election_spend_total_usd == pytest.approx(18_000_000.0)
    assert row.wa_muni_reimbursement_excluded_usd == pytest.approx(3_200_000.0)
    assert row.cost_class == "split_op_cap"
    assert bool(row.sum_check_verified)

    # Unfiled WA county-year (Chelan 53007) preserved with null county spend & exact muni memo
    unfiled = by_fips["53007"]
    assert pd.isna(unfiled.election_spend_total_usd)
    assert unfiled.wa_muni_reimbursement_excluded_usd == pytest.approx(45_649.0)
    assert unfiled.data_quality_flag == "non_filer_audit_missing"
    assert not bool(unfiled.is_headline_comparable)
    assert rollup["wa_muni_reimbursement_excluded_usd"].sum() == pytest.approx(3_245_649.0)


def test_va_apa_separates_independent_cities_and_flags_non_filers(tmp_path: Path) -> None:
    p25 = _make_va_apa_workbook(tmp_path / "va_2025.xlsx", include_fips_col=True)
    p24 = _make_va_apa_workbook(tmp_path / "va_2024.xlsx", include_fips_col=False)

    df25 = mi_wa_va_coa.parse_va_apa_workbook(p25, year=2025)
    assert len(df25) == 6  # 3 cities + 3 counties incl. Orange (Town of Leesburg excluded)
    fips_set = set(df25["county_fips_2022"].tolist())
    assert fips_set == {"51510", "51570", "51600", "51013", "51059", "51137"}

    # Alexandria (51510) != Arlington (51013), Fairfax City (51600) != Fairfax County (51059)
    by_fips = {r.county_fips_2022: r for r in df25.itertuples(index=False)}
    assert by_fips["51510"].reported_amount_usd == pytest.approx(2_190_152.0)
    assert by_fips["51013"].reported_amount_usd == pytest.approx(3_500_000.0)
    assert by_fips["51600"].reported_amount_usd == pytest.approx(410_000.0)
    assert by_fips["51059"].reported_amount_usd == pytest.approx(11_250_000.0)
    assert bool(by_fips["51570"].is_non_filer)
    assert pd.isna(by_fips["51570"].reported_amount_usd)
    # Orange (51137): Total > 0, BOE == 0, BOE Population == 0 -> boe_unreported_or_bundled
    assert not bool(by_fips["51137"].is_non_filer)
    assert by_fips["51137"].filing_status == "boe_unreported_or_bundled"
    assert pd.isna(by_fips["51137"].reported_amount_usd)

    df24 = mi_wa_va_coa.parse_va_apa_workbook(p24, year=2024)
    assert set(df24["county_fips_2022"].tolist()) == {"51510", "51600", "51013", "51059"}
    # Regression guard: VA counties containing "City" in their name MUST NOT lose "City".
    assert (
        mi_wa_va_coa.map_va_locality_to_fips("Charles City", jurisdiction_type="county") == "51036"
    )
    assert mi_wa_va_coa.map_va_locality_to_fips("James City", jurisdiction_type="county") == "51095"

    rollup = mi_wa_va_coa.build_mi_wa_va_county_rollup(df25)
    r_ch = rollup[rollup["county_fips_2022"] == "51570"].iloc[0]
    assert pd.isna(r_ch["election_spend_total_usd"])
    assert r_ch["data_quality_flag"] == "non_filer_audit_missing"
    assert not bool(r_ch["is_headline_comparable"])
    r_or = rollup[rollup["county_fips_2022"] == "51137"].iloc[0]
    assert pd.isna(r_or["election_spend_total_usd"])
    assert r_or["data_quality_flag"] == "boe_unreported_or_bundled"
    assert not bool(r_or["is_headline_comparable"])


def test_vendor_checkbooks_v2_liberty_vote_false_positives_ct_dedup_and_delaware() -> None:
    # 1. False positives strictly rejected
    for bad in (
        "XTENEX CORPORATION",
        "IN *XTENEX CORPORATION",
        "ANTENEX INC",
        "UNISYNC NEVADA LLC",
        "OLD DOMINION FREIGHT LINE",
        "NEW DOMINION BANK",
        "DOMINION ENERGY VIRGINIA",
        "JOBPRO TEMPORARY SERVICES INC",
        "IMDBPRO",
    ):
        assert vendor_checkbooks_v2.is_false_positive_vendor(bad), f"Should reject {bad}"
        assert vendor_checkbooks_v2.classify_canonical_vendor_v2(bad) is None

    # 2. Dominion + Liberty Vote lineage + Delaware double-space ES&S
    assert vendor_checkbooks_v2.classify_canonical_vendor_v2("LIBERTY VOTE USA INC") == (
        "DOMINION",
        "Dominion / Liberty Vote",
        True,
    )
    assert vendor_checkbooks_v2.classify_canonical_vendor_v2("DOMINION VOTING SYSTEMS, INC.") == (
        "DOMINION",
        "Dominion / Liberty Vote",
        False,
    )
    assert vendor_checkbooks_v2.classify_canonical_vendor_v2("ELECTION SYSTEMS  SOFTWARE LLC") == (
        "ES&S",
        "ES&S",
        False,
    )

    # 3. Delaware preserves item_description, unit_of_measure, short_contract_number & strips PII
    de_portal = vendor_checkbooks_v2.PORTALS_V2_BY_ID["delaware_state_75y3_eci7"]
    de_df, fp_cnt = vendor_checkbooks_v2.parse_portal_v2_rows(
        de_portal,
        [
            {
                "fy": "2024",
                "agency": "DEPT OF ELECTIONS",
                "short_contract_number": "GSS19843-VOTING_SYS",
                "contract_description": "VOTING SYSTEMS AND SERVICES",
                "vendor_name": "ELECTION SYSTEMS  SOFTWARE LLC",
                "item_description": "EXPRESSVOTE XL BALLOT MARKING DEVICE",
                "unit_of_measure": "EACH",
                "quantity": "10",
                "rate": "4500.00",
                "total_spend": "45000.00",
                "contact_name": "Jane Doe",
                "email": "jane@example.gov",
            },
            {
                "fy": "2024",
                "vendor_name": "XTENEX CORPORATION",
                "total_spend": "500.00",
            },
        ],
    )
    assert fp_cnt == 1
    assert len(de_df) == 1
    assert de_df.iloc[0]["vendor_canonical"] == "ES&S"
    assert de_df.iloc[0]["short_contract_number"] == "GSS19843-VOTING_SYS"
    assert de_df.iloc[0]["item_description"] == "EXPRESSVOTE XL BALLOT MARKING DEVICE"
    assert de_df.iloc[0]["unit_of_measure"] == "EACH"
    assert "contact_name" not in de_df.columns
    assert "email" not in de_df.columns

    # 4. CT ajdm-rvz7 + avfh-2eg7 overlap deduplication
    ct1 = vendor_checkbooks_v2.PORTALS_V2_BY_ID["ct_state_ajdm_rvz7"]
    ct2 = vendor_checkbooks_v2.PORTALS_V2_BY_ID["ct_state_avfh_2eg7"]
    shared_row = {
        "fiscal_year": "2025",
        "department": "Secretary of the State",
        "vendor": "ELECTION SYSTEMS & SOFTWARE LLC",
        "payment_id": "0019999999",
        "invoice_id": "INV100",
        "invoice_line_number": "1",
        "invoice_line_distribution_number": "1",
        "amount": "125000.00",
        "payment_date": "2025-02-15T00:00:00.000",
    }
    df_ct1, _ = vendor_checkbooks_v2.parse_portal_v2_rows(ct1, [shared_row])
    df_ct2, _ = vendor_checkbooks_v2.parse_portal_v2_rows(ct2, [shared_row])
    deduped, dropped = vendor_checkbooks_v2.deduplicate_ct_checkbook_overlap(
        pd.concat([df_ct1, df_ct2], ignore_index=True)
    )
    assert dropped == 1
    assert len(deduped) == 1
    assert deduped.iloc[0]["source_portal"] == "ct_state_ajdm_rvz7"

    # 5. Macoupin Alliance Grant separates TOTAL SPENT summary row from itemized lines
    mac_df = vendor_checkbooks_v2.parse_macoupin_alliance_grant_rows(
        [
            {"description": "TOTAL SPENT", "amount": "9037.50"},
            {"description": "6 laptops for election related work", "amount": "8037.50"},
            {
                "description": "Earnest Money for Purchase of New Election Building",
                "amount": "1000",
            },
        ]
    )
    assert int(mac_df["is_summary_total"].sum()) == 1
    assert mac_df.loc[~mac_df["is_summary_total"], "amount_usd"].sum() == pytest.approx(9037.50)


def test_irs_990_xml_grants_schedule_i_and_990pf_pii_and_xxe_guards() -> None:
    xml_990 = b"""<?xml version="1.0" encoding="utf-8"?>
    <Return xmlns="http://www.irs.gov/efile">
      <ReturnHeader>
        <TaxYr>2024</TaxYr>
        <TaxPeriodEndDt>2025-01-31</TaxPeriodEndDt>
        <ReturnTypeCd>990</ReturnTypeCd>
        <Filer><EIN>472158694</EIN></Filer>
      </ReturnHeader>
      <ReturnData>
        <IRS990ScheduleI>
          <RecipientTable>
            <RecipientBusinessName>
              <BusinessNameLine1Txt>ALLEGANY COUNTY</BusinessNameLine1Txt>
            </RecipientBusinessName>
            <USAddress>
              <AddressLine1Txt>7 COURT STREET</AddressLine1Txt>
              <CityNm>BELMONT</CityNm>
              <StateAbbreviationCd>NY</StateAbbreviationCd>
              <ZIPCd>14813</ZIPCd>
            </USAddress>
            <RecipientEIN>166002554</RecipientEIN>
            <IRCSectionDesc>COUNTY GOVERNMENT</IRCSectionDesc>
            <CashGrantAmt>50000</CashGrantAmt>
            <NonCashAssistanceAmt>0</NonCashAssistanceAmt>
            <PurposeOfGrantTxt>RURAL ELECTION OFFICE SUPPORT</PurposeOfGrantTxt>
          </RecipientTable>
          <RecipientTable>
            <RecipientPersonNm>JOHN INDIVIDUAL</RecipientPersonNm>
            <CashGrantAmt>1000</CashGrantAmt>
          </RecipientTable>
        </IRS990ScheduleI>
      </ReturnData>
    </Return>"""
    grants, meta = irs_990_grants.parse_irs_990_xml_grants(
        xml_990,
        expected_ein="472158694",
        funder_name="Center for Tech and Civic Life",
        object_id="202543499349301484",
        zip_to_county={"14813": "36003"},
    )
    assert meta["ein_match"] is True
    assert len(grants) == 1  # Individual person grantee stripped!
    assert grants[0]["recipient_name"] == "ALLEGANY COUNTY"
    assert grants[0]["county_fips_2022"] == "36003"
    assert grants[0]["is_government_grantee"] is True
    assert grants[0]["total_grant_usd"] == pytest.approx(50_000.0)

    xml_990pf = b"""<?xml version="1.0" encoding="utf-8"?>
    <Return xmlns="http://www.irs.gov/efile">
      <ReturnHeader>
        <TaxYr>2025</TaxYr>
        <TaxPeriodEndDt>2025-12-31</TaxPeriodEndDt>
        <ReturnTypeCd>990PF</ReturnTypeCd>
        <Filer><EIN>383926408</EIN></Filer>
      </ReturnHeader>
      <ReturnData>
        <IRS990PF>
          <SupplementaryInformationGrp>
            <GrantOrContributionPdDurYrGrp>
              <RecipientBusinessName>
                <BusinessNameLine1Txt>BIPARTISAN POLICY CENTER</BusinessNameLine1Txt>
              </RecipientBusinessName>
              <RecipientUSAddress>
                <AddressLine1Txt>1225 EYE ST NW</AddressLine1Txt>
                <CityNm>WASHINGTON</CityNm>
                <StateAbbreviationCd>DC</StateAbbreviationCd>
                <ZIPCd>20005</ZIPCd>
              </RecipientUSAddress>
              <RecipientFoundationStatusCd>PC</RecipientFoundationStatusCd>
              <GrantOrContributionPurposeTxt>
                Election administration research
              </GrantOrContributionPurposeTxt>
              <Amt>250000</Amt>
            </GrantOrContributionPdDurYrGrp>
          </SupplementaryInformationGrp>
        </IRS990PF>
      </ReturnData>
    </Return>"""
    pf_grants, _ = irs_990_grants.parse_irs_990_xml_grants(
        xml_990pf,
        expected_ein="383926408",
        funder_name="Democracy Fund",
        object_id="202633209349104138",
        zip_to_county={"20005": "11001"},
    )
    assert len(pf_grants) == 1
    assert pf_grants[0]["grant_schedule"] == "990PF_Part_XV"
    assert pf_grants[0]["county_fips_2022"] == "11001"
    assert pf_grants[0]["total_grant_usd"] == pytest.approx(250_000.0)

    # XXE / DOCTYPE guard fails closed
    with pytest.raises(ValueError, match="DOCTYPE"):
        irs_990_grants.parse_irs_990_xml_grants(
            b"<!DOCTYPE foo [<!ENTITY xxe 'bad'>]><Return/>",
            expected_ein="472158694",
            funder_name="CTCL",
            object_id="bad",
        )


def test_dataverse_parsers_and_odcs_parity(tmp_path: Path) -> None:
    # 1. Pope/Mohr NC tab
    pm_tsv = (
        "counties\tcounty\tcpi\telectconst\telectfixed\telectop\telectother\telectwages\t"
        "fips\tmsacategory2\tnonwhitevap\tpartcommrep\tpubhsenroll\tpubshgrads\tregistered\t"
        "section5\ttotpop\ttotpropval000\tvap\tvemodel\tvemodelcode\tvotepct\tvotequip\t"
        "votespres\tvotesreppres\twhitevap\tyear\n"
        "Alamance\t1\t220.0\t0.0\t185100.0\t\t109926.0\t68259.0\t37001\t1\t16993\t1\t4829\t"
        "886\t61379\t0\t115897\t5033394\t89825\tMicroVote\t71\t35\t3\t42701\t20637\t72537\t1994\n"
    ).encode("utf-8")
    pm_df = irs_990_grants.parse_pope_mohr_nc_tab(pm_tsv)
    assert len(pm_df) == 1
    assert pm_df.iloc[0]["county_fips_2022"] == "37001"
    pm_pq = write_parquet_atomic(pm_df, tmp_path / "pm.parquet")
    assert_odcs_arrow_parity(
        pm_pq,
        build_odcs_contract_from_parquet(
            pm_pq, irs_990_grants.DATASET_SPECS["dataverse_pope_mohr_nc_spending"]
        ),
    )

    # 2. Hill CA CSV
    hill_csv = (
        "county,year,expenditures,operating_expenses,capital_outlays,deflator,pop,"
        "registered_voters,general_system,specific_system,switch,assessed_value,black_pop,"
        "hispanic_pop,pop_65plus,rural_pop,def_operating_per_voter,def_capital_per_voter,"
        "lag_operating,lag_capital,primary,mark_sense,punch_card,touch_screen,voting_machine\n"
        "Alameda,1992,3336008,3322895,13113,81.306,1310500,670410,Punch Card,Votomatic,0,"
        "68900000000,246780,173085,138234,5606,6.09612,0.0240569,,,0,0,1,0,0\n"
    ).encode("utf-8")
    hc_df = irs_990_grants.parse_hill_ca_csv(hill_csv)
    assert len(hc_df) == 1
    assert hc_df.iloc[0]["county_fips_2022"] == "06001"

    # 3. Ritter/Tolbert CEA workbook (AK statewide + CT legacy + IL/MO BoECs + ME UOCAVA + county)
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["year", "fip_code", "jurisdiction_name", "eric_score", "cea"])
    ws.append([2016, 2, "Alaska (state)", 1.0, 58.5])
    ws.append([2016, 9001, "Fairfield", 1.0, 72.1])
    ws.append([2020, 46113, "Oglala Lakota", 0.0, 49.0])
    ws.append([2020, 17140, "Chicago City", 1.0, 68.4])
    ws.append([2020, 29380, "Kansas City", 1.0, 64.2])
    ws.append([2020, 23000, "Maine UOCAVA", 0.0, 55.0])
    ws.append([2020, 23099, "Maine Unorganized", 0.0, 54.0])
    xls_buf = io.BytesIO()
    wb.save(xls_buf)
    xls_path = tmp_path / "cea.xlsx"
    xls_path.write_bytes(xls_buf.getvalue())
    rt_df = irs_990_grants.parse_ritter_tolbert_cea_xls(xls_path)
    assert len(rt_df) == 7
    by_src = {r.source_fip_code: r for r in rt_df.itertuples(index=False)}
    assert by_src["02"].State_Abbr == "AK"
    assert pd.isna(by_src["02"].county_fips_2022)
    assert by_src["09001"].county_fips_2020 == "09001"
    assert pd.isna(by_src["09001"].county_fips_2022)
    assert by_src["46113"].county_fips_2022 == "46102"
    assert by_src["17140"].geo_resolution == "independent_city_boec"
    assert pd.isna(by_src["17140"].county_fips_2022) and pd.isna(by_src["17140"].county_fips_2020)
    assert by_src["29380"].geo_resolution == "independent_city_boec"
    assert pd.isna(by_src["29380"].county_fips_2022)
    assert by_src["23000"].geo_resolution == "statewide_uocava"
    assert pd.isna(by_src["23000"].county_fips_2022)
    assert by_src["23099"].geo_resolution == "statewide_uocava"
    assert pd.isna(by_src["23099"].county_fips_2022)
    irs_990_grants.validate_ritter_tolbert_cea_index(rt_df, valid_county_fips={"46102"})
    assert_entity_grain_pii_clean(rt_df, entity_grain="voter_aggregate", context="rt_test")


def test_r7c_blocker1_utf8_bom_xml_and_unavailable_null_summary(tmp_path: Path) -> None:
    """UTF-8 BOM-prefixed IRS XMLs must parse in both fetch and parser (BLOCKER-1)."""
    bom_xml = (
        b'\xef\xbb\xbf<?xml version="1.0" encoding="utf-8"?>'
        b'<Return xmlns="http://www.irs.gov/efile">'
        b"<ReturnHeader><TaxYr>2024</TaxYr><TaxPeriodEndDt>2025-01-31</TaxPeriodEndDt>"
        b"<ReturnTypeCd>990</ReturnTypeCd><Filer><EIN>472158694</EIN></Filer></ReturnHeader>"
        b"<ReturnData><IRS990ScheduleI><RecipientTable>"
        b"<RecipientBusinessName><BusinessNameLine1Txt>MACOUPIN COUNTY</BusinessNameLine1Txt>"
        b"</RecipientBusinessName><USAddress><CityNm>CARLINVILLE</CityNm>"
        b"<StateAbbreviationCd>IL</StateAbbreviationCd><ZIPCd>62626</ZIPCd></USAddress>"
        b"<IRCSectionDesc>COUNTY GOVERNMENT</IRCSectionDesc>"
        b"<CashGrantAmt>125000</CashGrantAmt>"
        b"<PurposeOfGrantTxt>ELECTION CENTER SUPPORT</PurposeOfGrantTxt>"
        b"</RecipientTable></IRS990ScheduleI></ReturnData></Return>"
    )

    def _handler(req: httpx.Request) -> httpx.Response:
        if "apps.irs.gov" in str(req.url):
            return httpx.Response(404, text="not found")
        if "gt990datalake-rawdata" in str(req.url):
            return httpx.Response(200, content=bom_xml)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        xml_bytes, b_status, fetch_src, _ = irs_990_grants._fetch_irs_xml_with_teos_check(
            object_id="202543499349301484",
            index_year=2025,
            xml_batch_id="2025_TEOS_XML_12A",
            scratch_dir=tmp_path,
            client=client,
        )
    assert xml_bytes is not None
    assert b_status == "batch_unavailable_irs_404"
    assert fetch_src == "gt990_open_xml_mirror"

    grants, meta = irs_990_grants.parse_irs_990_xml_grants(
        xml_bytes,
        expected_ein="472158694",
        funder_name="Center for Tech and Civic Life",
        object_id="202543499349301484",
        zip_to_county={"62626": "17117"},
    )
    assert meta["ein_match"] is True
    assert meta["tax_year"] == 2024
    assert len(grants) == 1
    assert grants[0]["total_grant_usd"] == pytest.approx(125_000.0)

    # Also verify end-to-end unavailable-XML fallback preserves ProPublica tax_prd_yr
    # (for non-Dec fiscal filer tax_period=202501 -> tax_year=2024) and emits NULL grant counts.
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["year", "fip_code", "jurisdiction_name", "cea"])
    ws.append([2020, 37001, "Alamance", 62.5])
    xls_buf = io.BytesIO()
    wb.save(xls_buf)
    pm_bytes = (
        "counties\tcounty\tcpi\telectconst\telectfixed\telectop\telectother\telectwages\t"
        "fips\tmsacategory2\tnonwhitevap\tpartcommrep\tpubhsenroll\tpubshgrads\tregistered\t"
        "section5\ttotpop\ttotpropval000\tvap\tvemodel\tvemodelcode\tvotepct\tvotequip\t"
        "votespres\tvotesreppres\twhitevap\tyear\n"
        "Alamance\t1\t220.0\t0.0\t100.0\t50.0\t10.0\t20.0\t37001\t1\t100\t1\t10\t"
        "5\t100\t0\t1000\t500\t800\tMicroVote\t71\t35\t3\t400\t200\t700\t1994\n"
    ).encode("utf-8")
    hc_bytes = (
        "county,year,expenditures,operating_expenses,capital_outlays,deflator,pop,"
        "registered_voters,general_system,specific_system,switch,assessed_value,black_pop,"
        "hispanic_pop,pop_65plus,rural_pop,def_operating_per_voter,def_capital_per_voter,"
        "lag_operating,lag_capital,primary,mark_sense,punch_card,touch_screen,voting_machine\n"
        "Alameda,1992,100,80,20,81.0,1000,500,Punch Card,Votomatic,0,"
        "10000,100,100,100,50,1.0,0.2,,,0,0,1,0,0\n"
    ).encode("utf-8")

    def _e2e_handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "propublica.org" in url:
            if "472158694" in url:
                return httpx.Response(
                    200,
                    json={
                        "filings_with_data": [
                            {"tax_prd": 202501, "tax_prd_yr": 2024, "totrevenue": 9000000}
                        ]
                    },
                )
            return httpx.Response(200, json={"filings_with_data": []})
        if "index_2025.csv" in url:
            csv_body = (
                "RETURN_ID,FILING_TYPE,EIN,TAX_PERIOD,SUB_DATE,TAXPAYER_NAME,"
                "RETURN_TYPE,DLN,OBJECT_ID,XML_BATCH_ID\n"
                "1,EFILE,472158694,202501,01/10/2026,CTCL,990,1,202543499349301484,2025_TEOS_XML_12A\n"
                "2,EFILE,472158694,202501,01/11/2026,CTCL,990,2,202599999999999999,2025_TEOS_XML_12A\n"
            )
            return httpx.Response(200, text=csv_body)
        if "202543499349301484_public.xml" in url:
            return httpx.Response(200, content=bom_xml)
        if f"datafile/{irs_990_grants.POPE_MOHR_FILE_ID}" in url:
            return httpx.Response(200, content=pm_bytes)
        if f"datafile/{irs_990_grants.HILL_CA_FILE_ID}" in url:
            return httpx.Response(200, content=hc_bytes)
        if f"datafile/{irs_990_grants.RITTER_TOLBERT_FILE_ID}" in url:
            return httpx.Response(200, content=xls_buf.getvalue())
        return httpx.Response(404)

    res = irs_990_grants.build_irs_990_and_dataverse(
        output_dir=tmp_path / "out",
        raw_dir=tmp_path / "raw",
        irs_index_years=(2025,),
        transport=httpx.MockTransport(_e2e_handler),
        dataverse_sleep=0.0,
        min_free_gib=0.0,
    )
    summ_df = pd.read_parquet(res.summary_parquet_path)
    by_oid = {str(r["object_id"]): r for _, r in summ_df.iterrows()}
    ok_row = by_oid["202543499349301484"]
    miss_row = by_oid["202599999999999999"]
    assert bool(ok_row["xml_verified_ein_match"]) is True
    assert int(ok_row["tax_year"]) == 2024
    assert int(ok_row["xml_grants_extracted_count"]) == 1
    assert float(ok_row["xml_grants_extracted_usd"]) == pytest.approx(125_000.0)
    assert bool(miss_row["xml_verified_ein_match"]) is False
    assert int(miss_row["tax_year"]) == 2024  # ProPublica tax_prd_yr, NOT tp[:4]==2025!
    assert pd.isna(miss_row["xml_grants_extracted_count"])
    assert pd.isna(miss_row["xml_grants_extracted_usd"])


def test_r7c_blocker2_riverside_vendor_mode_and_major2_portal_fixes() -> None:
    """Verify Riverside vendor parsing + DE/Cook/Chicago/NJ MAJOR-2 portal fixes."""
    assert "department_gl_expenditure" not in vendor_checkbooks_v2.VALID_AWARD_OR_PAID_BASES_V2

    # 1. Riverside parses vendor_name + invoice_id as cash_disbursement and drops payroll rows
    riv_portal = vendor_checkbooks_v2.PORTALS_V2_BY_ID["riverside_ca_rov_swwh_4ka9"]
    assert riv_portal.award_or_paid_basis == "cash_disbursement"
    assert riv_portal.vendor_column == "vendor_name"
    riv_df, _ = vendor_checkbooks_v2.parse_portal_v2_rows(
        riv_portal,
        [
            {
                "fiscal_year": "2024",
                "date": "2023-07-11T12:07:00.000",
                "department": "Registrar Of Voters",
                "fund_type": "General Fund",
                "fund": "10000 General Fund",
                "account_category": "Services and Support",
                "expense_category": "Professional Services",
                "account": "Professional Services",
                "amount": "2918.41",
                "vendor_name": "Dominion Voting Systems Inc",
                "vendor_id": "92005",
                "invoice_id": "DVS149183",
            },
            {
                "fiscal_year": "2024",
                "department": "Registrar Of Voters",
                "account_category": "Salaries and Benefits",
                "amount": "50000.00",
                "vendor_name": None,
            },
        ],
    )
    assert len(riv_df) == 1
    assert riv_df.iloc[0]["vendor_canonical"] == "DOMINION"
    assert riv_df.iloc[0]["voucher_or_notice_id"] == "DVS149183"
    assert riv_df.iloc[0]["award_or_paid_usd"] == pytest.approx(2918.41)

    # 2. Delaware drops no_activity=True / null spend notices
    de_portal = vendor_checkbooks_v2.PORTALS_V2_BY_ID["delaware_state_75y3_eci7"]
    de_df, _ = vendor_checkbooks_v2.parse_portal_v2_rows(
        de_portal,
        [
            {
                "fy": "2023",
                "short_contract_number": "809",
                "no_activity": True,
                "total_spend": None,
                "vendor_name": "ELECTION SYSTEMS  SOFTWARE LLC",
            },
            {
                "fy": "2024",
                "short_contract_number": "809",
                "no_activity": False,
                "total_spend": "12000.00",
                "vendor_name": "ELECTION SYSTEMS  SOFTWARE LLC",
            },
        ],
    )
    assert len(de_df) == 1
    assert de_df.iloc[0]["award_or_paid_usd"] == pytest.approx(12_000.0)

    # 3. Cook falls back to system_release when start_date & end_date are null
    cook_portal = vendor_checkbooks_v2.PORTALS_V2_BY_ID["cook_il_contracts_qh8j_6k63"]
    cook_df, _ = vendor_checkbooks_v2.parse_portal_v2_rows(
        cook_portal,
        [
            {
                "contract_number": "1718-16167",
                "vendor_name": "DOMINION VOTING SYSTEMS INC",
                "amount": "309450.00",
                "start_date": None,
                "end_date": None,
                "system_release": "2020-08-18T00:00:00.000",
            }
        ],
    )
    assert len(cook_df) == 1
    assert int(cook_df.iloc[0]["Year"]) == 2020

    # 4. Chicago populates voucher_or_notice_id from voucher_number
    chi_portal = vendor_checkbooks_v2.PORTALS_V2_BY_ID["chicago_boec_s4vu_giwb"]
    chi_df, _ = vendor_checkbooks_v2.parse_portal_v2_rows(
        chi_portal,
        [
            {
                "voucher_number": "PV39253900684",
                "amount": "453.21",
                "check_date": "01/14/2026",
                "contract_number": "DV",
                "vendor_name": "LIBERTY VOTE USA INC",
            }
        ],
    )
    assert len(chi_df) == 1
    assert chi_df.iloc[0]["voucher_or_notice_id"] == "PV39253900684"
    assert bool(chi_df.iloc[0]["rebrand_post_oct2025_flag"]) is True

    # 5. NJ parses fy_through_date DD-Mon-YY into ISO end_date
    nj_portal = vendor_checkbooks_v2.PORTALS_V2_BY_ID["nj_state_ubnu_tqu7"]
    nj_df, _ = vendor_checkbooks_v2.parse_portal_v2_rows(
        nj_portal,
        [
            {
                "fiscal_year": "2026",
                "fy_through_date": "31-Dec-25",
                "department_agency_desc": "STATE",
                "commodity_sector_desc": "Software Services",
                "vendor_name": "KNOWINK LLC",
                "ytd_amt": "2347500",
            },
            {
                "fiscal_year": "2026",
                "fy_through_date": "30-Jun-26",
                "department_agency_desc": "STATE",
                "commodity_sector_desc": "Software Services",
                "vendor_name": "KNOWINK LLC",
                "ytd_amt": "237750",
            },
        ],
    )
    assert nj_df["end_date"].tolist() == ["2025-12-31", "2026-06-30"]


def test_r7c_major1_all_nine_validators_fail_closed_on_dup_null_and_bad_fk() -> None:
    """Every Wave 7-C validator MUST fail closed on duplicate PKs, null PKs, and invalid FKs."""
    cases = [
        (
            mi_wa_va_coa.validate_mi_wa_va_actuals,
            pd.DataFrame(
                [
                    {
                        "Year": 2024,
                        "State_Abbr": "MI",
                        "source_portal": "mi_treasury_f65",
                        "jurisdiction_id": "MI-1",
                        "fund_name": "General Fund",
                        "account_code": "MI_F65_262",
                        "expenditure_object_code": "ALL",
                        "county_fips_2022": "26001",
                    }
                ]
            ),
            "jurisdiction_id",
        ),
        (
            mi_wa_va_coa.validate_mi_wa_va_county_rollup,
            pd.DataFrame(
                [
                    {
                        "Year": 2024,
                        "State_Abbr": "MI",
                        "county_fips_2022": "26001",
                        "source_system": "mi_treasury_f65",
                        "authority_coverage_tier": "county_gov_only",
                    }
                ]
            ),
            "authority_coverage_tier",
        ),
        (
            vendor_checkbooks_v2.validate_vendor_checkbooks_v2,
            pd.DataFrame(
                [
                    {
                        "record_uid": "abc123",
                        "county_fips_2022": "06065",
                        "award_or_paid_basis": "cash_disbursement",
                        "vendor_canonical": "DOMINION",
                        "vendor_raw": "DOMINION VOTING SYSTEMS INC",
                        "award_or_paid_usd": 100.0,
                    }
                ]
            ),
            "record_uid",
        ),
        (
            vendor_checkbooks_v2.validate_macoupin_alliance_grant_items,
            pd.DataFrame([{"line_uid": "mac1", "county_fips_2022": "17117"}]),
            "line_uid",
        ),
        (
            irs_990_grants.validate_irs_990_grants,
            pd.DataFrame([{"grant_uid": "g1", "county_fips_2022": "36003"}]),
            "grant_uid",
        ),
        (
            irs_990_grants.validate_irs_990_funder_summary,
            pd.DataFrame([{"summary_uid": "s1", "object_id": "2024001", "funder_name": "CTCL"}]),
            "summary_uid",
        ),
        (
            irs_990_grants.validate_pope_mohr_nc_spending,
            pd.DataFrame([{"Year": 2010, "county_fips_2022": "37001"}]),
            "county_fips_2022",
        ),
        (
            irs_990_grants.validate_hill_ca_election_finance,
            pd.DataFrame([{"Year": 1994, "county_fips_2022": "06001"}]),
            "county_fips_2022",
        ),
        (
            irs_990_grants.validate_ritter_tolbert_cea_index,
            pd.DataFrame([{"Year": 2020, "source_fip_code": "37001", "county_fips_2022": "37001"}]),
            "source_fip_code",
        ),
    ]
    for validator, valid_df, pk_col in cases:
        validator(valid_df)  # clean passes
        # Duplicate PK fails closed
        dup_df = pd.concat([valid_df, valid_df], ignore_index=True)
        with pytest.raises(ValueError, match="duplicate"):
            validator(dup_df)
        # Null PK fails closed
        null_df = valid_df.copy()
        null_df.loc[0, pk_col] = None
        with pytest.raises(ValueError, match="null"):
            validator(null_df)
        # Literal "nan" string token fails closed
        nan_str_df = valid_df.copy()
        nan_str_df[pk_col] = nan_str_df[pk_col].astype(object)
        nan_str_df.loc[0, pk_col] = "nan"
        with pytest.raises(ValueError, match="literal null"):
            validator(nan_str_df)
        # Invalid non-county FIPS fails closed when county_fips_2022 present
        if "county_fips_2022" in valid_df.columns:
            bad_fk = valid_df.copy()
            bad_fk["county_fips_2022"] = "17140"
            with pytest.raises(ValueError, match="county_fips_2022"):
                validator(
                    bad_fk, valid_county_fips={"26001", "06065", "17117", "36003", "37001", "06001"}
                )


def test_w7c_codebase_hygiene_no_dashes_or_host_paths() -> None:
    root = Path(__file__).resolve().parents[1]
    owned = [
        root / "companions/finance/mi_wa_va_coa.py",
        root / "companions/finance/vendor_checkbooks_v2.py",
        root / "companions/finance/irs_990_grants.py",
        root / "scripts/dreams/finance_v2/harvest_w7c_finance_9x.py",
        Path(__file__),
    ]
    for path in owned:
        text = path.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {path.name}"
        assert "\u2013" not in text, f"En-dash found in {path.name}"
        forbidden_users = "/" + "Users/"
        forbidden_home = "/" + "home/"
        assert forbidden_users not in text, f"macOS host path found in {path.name}"
        assert forbidden_home not in text, f"Linux host path found in {path.name}"


def test_irs_990_funder_summary_enforces_unique_object_id() -> None:
    """Alternate unique_keys (object_id) fail closed on duplicate or null values."""
    dup_obj = pd.DataFrame(
        [
            {"summary_uid": "s1", "object_id": "2024001", "funder_name": "CTCL"},
            {"summary_uid": "s2", "object_id": "2024001", "funder_name": "CTCL"},
        ]
    )
    with pytest.raises(ValueError, match="duplicate unique key"):
        irs_990_grants.validate_irs_990_funder_summary(dup_obj)

    null_obj = pd.DataFrame([{"summary_uid": "s1", "object_id": None, "funder_name": "CTCL"}])
    with pytest.raises(ValueError, match="unique key column 'object_id' has 1 null"):
        irs_990_grants.validate_irs_990_funder_summary(null_obj)


def test_irs_990_vcu_lookup_boston_kenosha_zip_typo_and_mi_townships() -> None:
    """Resolve municipal grantees via vcu_lookup and fix scoped WI Kenosha 05314 ZIP typo."""
    vcu_df = pd.DataFrame(
        [
            {
                "State_Abbr": "MA",
                "Jurisdiction_Name": "BOSTON CITY",
                "county_fips_2022": "25025",
                "geo_resolution": "municipality_single_county",
            },
            {
                "State_Abbr": "MA",
                "Jurisdiction_Name": "AMHERST TOWN",
                "county_fips_2022": "25015",
                "geo_resolution": "municipality_single_county",
            },
            {
                "State_Abbr": "WI",
                "Jurisdiction_Name": "CITY OF KENOSHA - KENOSHA COUNTY",
                "county_fips_2022": "55059",
                "geo_resolution": "municipality_single_county",
            },
            {
                "State_Abbr": "WI",
                "Jurisdiction_Name": "CITY OF APPLETON - MULTIPLE COUNTIES",
                "county_fips_2022": None,
                "geo_resolution": "multi_county",
            },
            {
                "State_Abbr": "MI",
                "Jurisdiction_Name": "CANTON CHARTER TOWNSHIP",
                "county_fips_2022": "26163",
                "geo_resolution": "municipality_single_county",
            },
            # Cross-county bare collision (Lincoln Township in two MI counties) must stay null.
            {
                "State_Abbr": "MI",
                "Jurisdiction_Name": "LINCOLN TOWNSHIP",
                "county_fips_2022": "26021",
                "geo_resolution": "municipality_single_county",
            },
            {
                "State_Abbr": "MI",
                "Jurisdiction_Name": "LINCOLN TOWNSHIP",
                "county_fips_2022": "26035",
                "geo_resolution": "municipality_single_county",
            },
        ]
    )
    vcu_lookup = grant_places.build_vcu_name_lookup(vcu_df)

    # 1. City of Boston (ambiguous/unmapped ZIP 02201) resolves to Suffolk County 25025.
    assert irs_990_grants.resolve_irs990_county_fips(
        "CITY OF BOSTON",
        "MA",
        "02201",
        zip_to_county={},
        vcu_lookup=vcu_lookup,
    ) == ("25025", "vcu_name_exact")
    assert irs_990_grants.resolve_irs990_county_fips(
        "CITY OF BOSTON ELECTION DEPARTMENT",
        "MA",
        "02201",
        zip_to_county={},
        vcu_lookup=vcu_lookup,
    ) == ("25025", "vcu_name_exact")
    assert irs_990_grants.resolve_irs990_county_fips(
        "TOWN OF AMHERST",
        "MA",
        None,
        vcu_lookup=vcu_lookup,
    ) == ("25015", "vcu_name_exact")

    # 2. MI Charter Township resolves cleanly via vcu_lookup; ambiguous Lincoln Township stays None.
    assert irs_990_grants.resolve_irs990_county_fips(
        "CHARTER TOWNSHIP OF CANTON",
        "MI",
        "48188",
        zip_to_county={},
        vcu_lookup=vcu_lookup,
    ) == ("26163", "vcu_name_exact")
    assert irs_990_grants.resolve_irs990_county_fips(
        "TOWNSHIP OF LINCOLN",
        "MI",
        None,
        vcu_lookup=vcu_lookup,
    ) == (None, None)

    # 3. City of Kenosha (WI, IRS XML ZIP typo 05314 -> 53140):
    #    (a) resolves via vcu_lookup when supplied,
    assert irs_990_grants.resolve_irs990_county_fips(
        "CITY OF KENOSHA",
        "WI",
        "05314",
        vcu_lookup=vcu_lookup,
    ) == ("55059", "vcu_name_exact")
    #    (b) resolves via scoped ZIP typo fix + HUD lookup when vcu_lookup is omitted,
    assert irs_990_grants.resolve_irs990_county_fips(
        "CITY OF KENOSHA",
        "WI",
        "05314",
        zip_to_county={"53140": "55059"},
    ) == ("55059", "known_zip_typo_res_ratio_ge90")
    #    (c) resolves via scoped ZIP typo fallback when neither vcu_lookup nor HUD map is passed,
    assert irs_990_grants.resolve_irs990_county_fips(
        "CITY OF KENOSHA",
        "WI",
        "05314",
    ) == ("55059", "known_zip_typo_corrected")
    #    (d) NEVER alters unrelated WI grantee or non-WI state sharing ZIP 05314.
    assert irs_990_grants.resolve_irs990_county_fips(
        "UNRELATED WISCONSIN ORG",
        "WI",
        "05314",
        zip_to_county={"53140": "55059"},
    ) == (None, None)
    assert irs_990_grants.resolve_irs990_county_fips(
        "CITY OF KENOSHA",
        "VT",
        "05314",
        zip_to_county={"53140": "55059"},
    ) == (None, None)

    # 4. End-to-end XML parse threads vcu_lookup cleanly for Boston & Kenosha.
    xml_bytes = b"""<?xml version="1.0" encoding="utf-8"?>
    <Return xmlns="http://www.irs.gov/efile">
      <ReturnHeader>
        <TaxYr>2021</TaxYr>
        <TaxPeriodEndDt>2021-12-31</TaxPeriodEndDt>
        <ReturnTypeCd>990</ReturnTypeCd>
        <Filer><EIN>472158694</EIN></Filer>
      </ReturnHeader>
      <ReturnData>
        <IRS990ScheduleI>
          <RecipientTable>
            <RecipientBusinessName>
              <BusinessNameLine1Txt>CITY OF BOSTON</BusinessNameLine1Txt>
            </RecipientBusinessName>
            <USAddress>
              <CityNm>BOSTON</CityNm>
              <StateAbbreviationCd>MA</StateAbbreviationCd>
              <ZIPCd>02201</ZIPCd>
            </USAddress>
            <IRCSectionDesc>GOV</IRCSectionDesc>
            <CashGrantAmt>691110</CashGrantAmt>
          </RecipientTable>
          <RecipientTable>
            <RecipientBusinessName>
              <BusinessNameLine1Txt>CITY OF KENOSHA</BusinessNameLine1Txt>
            </RecipientBusinessName>
            <USAddress>
              <CityNm>KENOSHA</CityNm>
              <StateAbbreviationCd>WI</StateAbbreviationCd>
              <ZIPCd>05314</ZIPCd>
            </USAddress>
            <IRCSectionDesc>GOV</IRCSectionDesc>
            <CashGrantAmt>862779</CashGrantAmt>
          </RecipientTable>
        </IRS990ScheduleI>
      </ReturnData>
    </Return>"""
    grants, _ = irs_990_grants.parse_irs_990_xml_grants(
        xml_bytes,
        expected_ein="472158694",
        funder_name="Center for Tech and Civic Life",
        object_id="202200000000000001",
        zip_to_county={"53140": "55059"},
        vcu_lookup=vcu_lookup,
    )
    by_name = {g["recipient_name"]: g for g in grants}
    assert by_name["CITY OF BOSTON"]["county_fips_2022"] == "25025"
    assert by_name["CITY OF BOSTON"]["county_match_method"] == "vcu_name_exact"
    assert by_name["CITY OF KENOSHA"]["county_fips_2022"] == "55059"
