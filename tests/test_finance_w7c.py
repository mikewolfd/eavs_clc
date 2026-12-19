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

import openpyxl
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean
from companions.finance import irs_990_grants, mi_wa_va_coa, vendor_checkbooks_v2
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract_from_parquet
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
            ]
        )
        ws.append([1, "Alexandria", "510", 1_392_023, 44_711_375, 2_190_152, 48_293_550, 159_363])
        ws.append([2, "Colonial Heights", "570", 0, 0, 0, 0, 18_150])
        ws.append([3, "Fairfax", "600", 500_000, 12_000_000, 410_000, 12_910_000, 24_800])
        ws.append([3, "Total", "", 1_892_023, 56_711_375, 2_600_152, 61_203_550, 202_313])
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
            ]
        )
        ws.append([1, "Arlington", "013", 2_000_000, 60_000_000, 3_500_000, 65_500_000, 238_000])
        ws.append([2, "Fairfax", "059", 8_000_000, 150_000_000, 11_250_000, 169_250_000, 1_150_000])
        ws.append([2, "Total", "", 10_000_000, 210_000_000, 14_750_000, 234_750_000, 1_388_000])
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
            ]
        )
        ws.append([1, "Leesburg", "", 400_000, 5_000_000, 0, 5_400_000, 49_000])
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

    ws_ac = wb.create_sheet("Ref_AccountDesc")
    ws_ac.append(["Id", "LogicalAccount", "CategoryDisplay", "Name", "DeletedFromHierarchy"])
    ws_ac.append([6371, "51440", "514.40", "Election Services", False])
    ws_ac.append([6112, "51490", "514.90", "Voters Registration Services", False])
    ws_ac.append([6417, "51440", "514.40", "Finance/Records-Training", True])

    ws_co = wb.create_sheet("Ref_Counties")
    ws_co.append(["CountyCode", "CountyName"])
    ws_co.append(["17", "King"])

    ws_rg = wb.create_sheet("Ref_Governments")
    ws_rg.append(["MCAG", "CommonName", "LegalName"])
    ws_rg.append(["0117", "King County", "King County"])
    ws_rg.append(["0447", "City of Seattle", "City of Seattle"])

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
    # 3 county rows (514.40 op, 514.90 op, 514.40 cap) + 1 city row; deleted 6417 excluded!
    assert len(actuals) == 4
    assert set(actuals["county_fips_2022"].tolist()) == {"53033"}
    assert set(actuals["account_code"].tolist()) == {"WA_BARS_514.40", "WA_BARS_514.90"}

    rollup = mi_wa_va_coa.build_mi_wa_va_county_rollup(actuals)
    assert len(rollup) == 1
    row = rollup.iloc[0]
    assert row["county_fips_2022"] == "53033"
    assert row["authority_coverage_tier"] == "county_gov_full_authority"
    assert row["election_spend_operating_usd"] == pytest.approx(17_500_000.0)
    assert row["election_spend_capital_usd"] == pytest.approx(500_000.0)
    assert row["election_spend_total_usd"] == pytest.approx(18_000_000.0)
    assert row["wa_muni_reimbursement_excluded_usd"] == pytest.approx(3_200_000.0)
    assert row["cost_class"] == "split_op_cap"
    assert bool(row["sum_check_verified"])


def test_va_apa_separates_independent_cities_and_flags_non_filers(tmp_path: Path) -> None:
    p25 = _make_va_apa_workbook(tmp_path / "va_2025.xlsx", include_fips_col=True)
    p24 = _make_va_apa_workbook(tmp_path / "va_2024.xlsx", include_fips_col=False)

    df25 = mi_wa_va_coa.parse_va_apa_workbook(p25, year=2025)
    assert len(df25) == 5  # 3 cities + 2 counties (Town of Leesburg excluded)
    fips_set = set(df25["county_fips_2022"].tolist())
    assert fips_set == {"51510", "51570", "51600", "51013", "51059"}

    # Alexandria (51510) != Arlington (51013), Fairfax City (51600) != Fairfax County (51059)
    by_fips = {r.county_fips_2022: r for r in df25.itertuples(index=False)}
    assert by_fips["51510"].reported_amount_usd == pytest.approx(2_190_152.0)
    assert by_fips["51013"].reported_amount_usd == pytest.approx(3_500_000.0)
    assert by_fips["51600"].reported_amount_usd == pytest.approx(410_000.0)
    assert by_fips["51059"].reported_amount_usd == pytest.approx(11_250_000.0)
    assert bool(by_fips["51570"].is_non_filer)
    assert pd.isna(by_fips["51570"].reported_amount_usd)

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

    # 3. Ritter/Tolbert CEA workbook (AK statewide + CT legacy + normal county)
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["year", "fip_code", "jurisdiction_name", "eric_score", "cea"])
    ws.append([2016, 2, "Alaska (state)", 1.0, 58.5])
    ws.append([2016, 9001, "Fairfield", 1.0, 72.1])
    ws.append([2020, 46113, "Oglala Lakota", 0.0, 49.0])
    xls_buf = io.BytesIO()
    wb.save(xls_buf)
    xls_path = tmp_path / "cea.xlsx"
    xls_path.write_bytes(xls_buf.getvalue())
    rt_df = irs_990_grants.parse_ritter_tolbert_cea_xls(xls_path)
    assert len(rt_df) == 3
    by_src = {r.source_fip_code: r for r in rt_df.itertuples(index=False)}
    assert by_src["02"].State_Abbr == "AK"
    assert pd.isna(by_src["02"].county_fips_2022)
    assert by_src["09001"].county_fips_2020 == "09001"
    assert pd.isna(by_src["09001"].county_fips_2022)
    assert by_src["46113"].county_fips_2022 == "46102"
    assert_entity_grain_pii_clean(rt_df, entity_grain="voter_aggregate", context="rt_test")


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
