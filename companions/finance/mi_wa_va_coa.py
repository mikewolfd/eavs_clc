"""Tier A uniform-COA election actuals connector for Michigan, Washington, and Virginia.

Ingests audited, strictly ``election_only`` local government election expenditure disclosures
from three zero-key state comptroller / auditor portals:

1. **Michigan Department of Treasury Form F-65** (``Account = '262' Elections``, FY 2010-2026)
   - ArcGIS FeatureServer
     ``https://gisago-qa.mcgi.state.mi.us/arcgis/rest/services/CSS/TreasuryFinancialDashboard/FeatureServer/0/query``.
   - Retains all unit-level rows (83 counties + cities, townships, and villages) AND builds
     explicitly separated county rollups distinguishing ``county_gov_only`` (partial authority;
     county clerk only) from ``county_plus_muni_twp_total`` (full county + municipal/township
     election administration actuals) so decentralized Michigan spending is never conflated.
2. **Washington State Auditor's Office (SAO) FIT Schedule 1** (BARS ``514.40 Election Services``
   and ``514.90 Voters Registration Services``, FY 2015-2025)
   - Queries ``GetFullExtractYears`` + ``LocalGovernments?$filter=govTypeCode eq '06'`` (all 39
     WA counties), then streams and shreds ONE ``FullExtract(year=YYYY)`` ``.xlsx`` (~43 MB) at
     a time via ``python-calamine`` inside ``try/finally`` after verifying ``>= 21.5 GiB`` free
     disk headroom.
   - Resolves BARS account IDs directly from each workbook's ``Ref_AccountDesc`` sheet (ignoring
     deleted hierarchy codes like ``6417 Finance/Records-Training``) and resolves county/entity
     references from ``Ref_Counties``, ``Ref_Governments``, and ``Ref_ExpObjects`` so uncached
     Excel formulas never drop rows.
   - Keeps municipal ``514.40``/``514.90`` rows in the unit-level table tagged
     ``authority_role="municipal_reimbursement_payer"`` while restricting the county rollup to
     County Auditor expenditures (``GovTypeCode == '06'``) so RCW 29A.04.410 municipal election
     reimbursements paid to counties are never double-counted.
3. **Virginia Auditor of Public Accounts (APA) Comparative Report**
   (``Exhibit C1: Board of Elections``, FY 2023-2025)
   - Covers all 95 Virginia counties (``51001-51199``) and 38 independent cities
     (``51510-51840``), keeping every independent city strictly distinct from surrounding
     counties (e.g., Alexandria ``51510`` vs Arlington ``51013``, Fairfax City ``51600`` vs
     Fairfax County ``51059``).
   - Flags audit non-filers (where both ``Board of Elections`` and ``Total`` General Government
     expenditures are reported as ``0.0``) with ``is_non_filer=True`` and null election spend
     in county rollups so missing audits are never mistaken for $0.00 election spending.
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import python_calamine

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_parquet_atomic

CONNECTOR_NAME: str = "finance_mi_wa_va_coa"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/mi_wa_va_coa"

MIN_FREE_DISK_GIB_W7C: float = 21.5
DEFAULT_TIMEOUT_SECONDS: float = 180.0

MI_ARCGIS_LAYER_URL: str = (
    "https://gisago-qa.mcgi.state.mi.us/arcgis/rest/services/CSS/"
    "TreasuryFinancialDashboard/FeatureServer/0"
)
MI_ELECTIONS_WHERE: str = "Account='262'"

WA_FIT_YEARS_URL: str = "https://portal.sao.wa.gov/FIT/extracts/GetFullExtractYears"
WA_FIT_COUNTIES_URL: str = (
    "https://portal.sao.wa.gov/FIT/api/LocalGovernments?$filter=govTypeCode%20eq%20'06'"
)
WA_FIT_FULL_EXTRACT_URL_TEMPLATE: str = (
    "https://portal.sao.wa.gov/FIT/extracts/FullExtract(year={year})"
)
DEFAULT_WA_MIN_YEAR: int = 2015
DEFAULT_WA_MAX_YEAR: int = 2025

VA_APA_URLS: dict[int, str] = {
    2025: "https://dlasprodpublic.blob.core.windows.net/apa/3FDB06B1-AEB7-448C-B864-FDD71478C622.xlsx",
    2024: (
        "https://data.virginia.gov/dataset/da68d6ad-7101-47d7-8ae7-32b79d72e345/"
        "resource/742912c5-6a71-4d85-8820-1105128510b1/download/"
        "amended-fy2024-comparative-report.xlsx"
    ),
    2023: (
        "https://data.virginia.gov/dataset/f3e4e41d-8f88-40ab-86a2-b677f99f7e28/"
        "resource/102f7b9e-4e65-467f-b38c-75edd78dbbe9/download/"
        "fy2023-comparative-report.xlsx"
    ),
}

# Canonical 83 Michigan counties (26001..26165).
MI_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALCONA": "26001",
    "ALGER": "26003",
    "ALLEGAN": "26005",
    "ALPENA": "26007",
    "ANTRIM": "26009",
    "ARENAC": "26011",
    "BARAGA": "26013",
    "BARRY": "26015",
    "BAY": "26017",
    "BENZIE": "26019",
    "BERRIEN": "26021",
    "BRANCH": "26023",
    "CALHOUN": "26025",
    "CASS": "26027",
    "CHARLEVOIX": "26029",
    "CHEBOYGAN": "26031",
    "CHIPPEWA": "26033",
    "CLARE": "26035",
    "CLINTON": "26037",
    "CRAWFORD": "26039",
    "DELTA": "26041",
    "DICKINSON": "26043",
    "EATON": "26045",
    "EMMET": "26047",
    "GENESEE": "26049",
    "GLADWIN": "26051",
    "GOGEBIC": "26053",
    "GRAND TRAVERSE": "26055",
    "GRATIOT": "26057",
    "HILLSDALE": "26059",
    "HOUGHTON": "26061",
    "HURON": "26063",
    "INGHAM": "26065",
    "IONIA": "26067",
    "IOSCO": "26069",
    "IRON": "26071",
    "ISABELLA": "26073",
    "JACKSON": "26075",
    "KALAMAZOO": "26077",
    "KALKASKA": "26079",
    "KENT": "26081",
    "KEWEENAW": "26083",
    "LAKE": "26085",
    "LAPEER": "26087",
    "LEELANAU": "26089",
    "LENAWEE": "26091",
    "LIVINGSTON": "26093",
    "LUCE": "26095",
    "MACKINAC": "26097",
    "MACOMB": "26099",
    "MANISTEE": "26101",
    "MARQUETTE": "26103",
    "MASON": "26105",
    "MECOSTA": "26107",
    "MENOMINEE": "26109",
    "MIDLAND": "26111",
    "MISSAUKEE": "26113",
    "MONROE": "26115",
    "MONTCALM": "26117",
    "MONTMORENCY": "26119",
    "MUSKEGON": "26121",
    "NEWAYGO": "26123",
    "OAKLAND": "26125",
    "OCEANA": "26127",
    "OGEMAW": "26129",
    "ONTONAGON": "26131",
    "OSCEOLA": "26133",
    "OSCODA": "26135",
    "OTSEGO": "26137",
    "OTTAWA": "26139",
    "PRESQUE ISLE": "26141",
    "ROSCOMMON": "26143",
    "SAGINAW": "26145",
    "ST CLAIR": "26147",
    "ST. CLAIR": "26147",
    "SAINT CLAIR": "26147",
    "ST JOSEPH": "26149",
    "ST. JOSEPH": "26149",
    "SAINT JOSEPH": "26149",
    "SANILAC": "26151",
    "SCHOOLCRAFT": "26153",
    "SHIAWASSEE": "26155",
    "TUSCOLA": "26157",
    "VAN BUREN": "26159",
    "WASHTENAW": "26161",
    "WAYNE": "26163",
    "WEXFORD": "26165",
}
MI_FIPS_TO_COUNTY_NAME: dict[str, str] = {}
for _nm, _fp in MI_COUNTY_NAME_TO_FIPS.items():
    if _fp not in MI_FIPS_TO_COUNTY_NAME:
        MI_FIPS_TO_COUNTY_NAME[_fp] = _nm.title()

# Canonical 39 Washington counties (53001..53077).
WA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADAMS": "53001",
    "ASOTIN": "53003",
    "BENTON": "53005",
    "CHELAN": "53007",
    "CLALLAM": "53009",
    "CLARK": "53011",
    "COLUMBIA": "53013",
    "COWLITZ": "53015",
    "DOUGLAS": "53017",
    "FERRY": "53019",
    "FRANKLIN": "53021",
    "GARFIELD": "53023",
    "GRANT": "53025",
    "GRAYS HARBOR": "53027",
    "ISLAND": "53029",
    "JEFFERSON": "53031",
    "KING": "53033",
    "KITSAP": "53035",
    "KITTITAS": "53037",
    "KLICKITAT": "53039",
    "LEWIS": "53041",
    "LINCOLN": "53043",
    "MASON": "53045",
    "OKANOGAN": "53047",
    "PACIFIC": "53049",
    "PEND OREILLE": "53051",
    "PIERCE": "53053",
    "SAN JUAN": "53055",
    "SKAGIT": "53057",
    "SKAMANIA": "53059",
    "SNOHOMISH": "53061",
    "SPOKANE": "53063",
    "STEVENS": "53065",
    "THURSTON": "53067",
    "WAHKIAKUM": "53069",
    "WALLA WALLA": "53071",
    "WHATCOM": "53073",
    "WHITMAN": "53075",
    "YAKIMA": "53077",
}
WA_FIPS_TO_COUNTY_NAME: dict[str, str] = {
    fp: nm.title() for nm, fp in WA_COUNTY_NAME_TO_FIPS.items()
}

# Canonical 95 Virginia counties (51001..51199) kept strictly distinct from independent cities.
VA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ACCOMACK": "51001",
    "ALBEMARLE": "51003",
    "ALLEGHANY": "51005",
    "AMELIA": "51007",
    "AMHERST": "51009",
    "APPOMATTOX": "51011",
    "ARLINGTON": "51013",
    "AUGUSTA": "51015",
    "BATH": "51017",
    "BEDFORD": "51019",
    "BLAND": "51021",
    "BOTETOURT": "51023",
    "BRUNSWICK": "51025",
    "BUCHANAN": "51027",
    "BUCKINGHAM": "51029",
    "CAMPBELL": "51031",
    "CAROLINE": "51033",
    "CARROLL": "51035",
    "CHARLES CITY": "51036",
    "CHARLOTTE": "51037",
    "CHESTERFIELD": "51041",
    "CLARKE": "51043",
    "CRAIG": "51045",
    "CULPEPER": "51047",
    "CUMBERLAND": "51049",
    "DICKENSON": "51051",
    "DINWIDDIE": "51053",
    "ESSEX": "51057",
    "FAIRFAX": "51059",
    "FAUQUIER": "51061",
    "FLOYD": "51063",
    "FLUVANNA": "51065",
    "FRANKLIN": "51067",
    "FREDERICK": "51069",
    "GILES": "51071",
    "GLOUCESTER": "51073",
    "GOOCHLAND": "51075",
    "GRAYSON": "51077",
    "GREENE": "51079",
    "GREENSVILLE": "51081",
    "HALIFAX": "51083",
    "HANOVER": "51085",
    "HENRICO": "51087",
    "HENRY": "51089",
    "HIGHLAND": "51091",
    "ISLE OF WIGHT": "51093",
    "JAMES CITY": "51095",
    "KING AND QUEEN": "51097",
    "KING & QUEEN": "51097",
    "KING GEORGE": "51099",
    "KING WILLIAM": "51101",
    "LANCASTER": "51103",
    "LEE": "51105",
    "LOUDOUN": "51107",
    "LOUISA": "51109",
    "LUNENBURG": "51111",
    "MADISON": "51113",
    "MATHEWS": "51115",
    "MECKLENBURG": "51117",
    "MIDDLESEX": "51119",
    "MONTGOMERY": "51121",
    "NELSON": "51125",
    "NEW KENT": "51127",
    "NORTHAMPTON": "51131",
    "NORTHUMBERLAND": "51133",
    "NOTTOWAY": "51135",
    "ORANGE": "51137",
    "PAGE": "51139",
    "PATRICK": "51141",
    "PITTSYLVANIA": "51143",
    "POWHATAN": "51145",
    "PRINCE EDWARD": "51147",
    "PRINCE GEORGE": "51149",
    "PRINCE WILLIAM": "51153",
    "PULASKI": "51155",
    "RAPPAHANNOCK": "51157",
    "RICHMOND": "51159",
    "ROANOKE": "51161",
    "ROCKBRIDGE": "51163",
    "ROCKINGHAM": "51165",
    "RUSSELL": "51167",
    "SCOTT": "51169",
    "SHENANDOAH": "51171",
    "SMYTH": "51173",
    "SOUTHAMPTON": "51175",
    "SPOTSYLVANIA": "51177",
    "STAFFORD": "51179",
    "SURRY": "51181",
    "SUSSEX": "51183",
    "TAZEWELL": "51185",
    "WARREN": "51187",
    "WASHINGTON": "51191",
    "WESTMORELAND": "51193",
    "WISE": "51195",
    "WYTHE": "51197",
    "YORK": "51199",
}

# Canonical 38 Virginia independent cities (51510..51840).
VA_INDEPENDENT_CITY_NAME_TO_FIPS: dict[str, str] = {
    "ALEXANDRIA": "51510",
    "BRISTOL": "51520",
    "BUENA VISTA": "51530",
    "CHARLOTTESVILLE": "51540",
    "CHESAPEAKE": "51550",
    "COLONIAL HEIGHTS": "51570",
    "COVINGTON": "51580",
    "DANVILLE": "51590",
    "EMPORIA": "51595",
    "FAIRFAX": "51600",
    "FALLS CHURCH": "51610",
    "FRANKLIN": "51620",
    "FREDERICKSBURG": "51630",
    "GALAX": "51640",
    "HAMPTON": "51650",
    "HARRISONBURG": "51660",
    "HOPEWELL": "51670",
    "LEXINGTON": "51678",
    "LYNCHBURG": "51680",
    "MANASSAS": "51683",
    "MANASSAS PARK": "51685",
    "MARTINSVILLE": "51690",
    "NEWPORT NEWS": "51700",
    "NORFOLK": "51710",
    "NORTON": "51720",
    "PETERSBURG": "51730",
    "POQUOSON": "51735",
    "PORTSMOUTH": "51740",
    "RADFORD": "51750",
    "RICHMOND": "51760",
    "ROANOKE": "51770",
    "SALEM": "51775",
    "STAUNTON": "51790",
    "SUFFOLK": "51800",
    "VIRGINIA BEACH": "51810",
    "WAYNESBORO": "51820",
    "WILLIAMSBURG": "51830",
    "WINCHESTER": "51840",
}

_COUNTY_ONLY_SUFFIX_RE = re.compile(r"\s+COUNTY$", re.IGNORECASE)
_CITY_ONLY_SUFFIX_RE = re.compile(r"\s+CITY$", re.IGNORECASE)
_COUNTY_SUFFIX_RE = re.compile(r"\s+(?:COUNTY|CITY)$", re.IGNORECASE)

MI_WA_VA_ACTUALS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("source_portal", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("jurisdiction_id", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("jurisdiction_type", pa.string()),
    ("authority_role", pa.string()),
    ("fund_name", pa.string()),
    ("account_code", pa.string()),
    ("account_description", pa.string()),
    ("expenditure_object_code", pa.string()),
    ("expenditure_object_desc", pa.string()),
    ("coa_scope_grade", pa.string()),
    ("coa_purity", pa.string()),
    ("spend_basis", pa.string()),
    ("cost_class", pa.string()),
    ("reported_amount_usd", pa.float64()),
    ("election_spend_operating_usd", pa.float64()),
    ("election_spend_capital_usd", pa.float64()),
    ("total_gen_gov_expenditure_usd", pa.float64()),
    ("population_est", pa.int64()),
    ("filing_status", pa.string()),
    ("is_non_filer", pa.bool_()),
    ("source_url", pa.string()),
)

MI_WA_VA_ACTUALS_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in MI_WA_VA_ACTUALS_SCHEMA)

MI_WA_VA_COUNTY_ROLLUP_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("source_system", pa.string()),
    ("coa_scope_grade", pa.string()),
    ("coa_purity", pa.string()),
    ("authority_coverage_tier", pa.string()),
    ("spend_basis", pa.string()),
    ("cost_class", pa.string()),
    ("revenue_source", pa.string()),
    ("election_spend_total_usd", pa.float64()),
    ("election_spend_operating_usd", pa.float64()),
    ("election_spend_capital_usd", pa.float64()),
    ("election_spend_debt_usd", pa.float64()),
    ("unit_count_included", pa.int64()),
    ("muni_twp_unit_count", pa.int64()),
    ("wa_muni_reimbursement_excluded_usd", pa.float64()),
    ("population_est", pa.int64()),
    ("sum_check_verified", pa.bool_()),
    ("is_headline_comparable", pa.bool_()),
    ("data_quality_flag", pa.string()),
)

MI_WA_VA_COUNTY_ROLLUP_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in MI_WA_VA_COUNTY_ROLLUP_SCHEMA
)

# Deprecated standalone rollup spec retained for internal validation; county-level MI/WA/VA
# COA rollups are folded directly into ``county_election_budgets_harmonized`` in
# ``companions.finance.budget_harmonizer``.
LEGACY_MI_WA_VA_COUNTY_ROLLUP_SPEC: DatasetSpec = DatasetSpec(
    dataset_id="finance_mi_wa_va_county_rollup",
    table_name="mi_wa_va_county_rollup",
    tier=CONNECTOR_TIER,
    origin="rule",
    entity_grain=ENTITY_GRAIN,
    pii_status="no_pii_aggregate",
    primary_key=(
        "Year",
        "State_Abbr",
        "county_fips_2022",
        "source_system",
        "authority_coverage_tier",
    ),
    relationships=(
        RelationshipSpec(
            from_columns=("county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            cardinality="many_to_one",
            description="County/independent-city foreign key to dim_county_2022.",
        ),
    ),
    concept_tags={
        "Year": "calendar-year",
        "State_Abbr": "state-abbr",
        "county_fips_2022": "county-fips-2022",
        "county_fips_2020": "county-fips-2020",
        "election_spend_operating_usd": "election-spend-operating-usd",
        "election_spend_capital_usd": "election-spend-capital-usd",
    },
    caveats=(
        "Harmonized directly to budget_harmonizer.py schema conventions with strict "
        "coa_purity='election_only' and explicit authority_coverage_tier.",
        "Michigan emits TWO disjoint rows per (Year, county_fips_2022): "
        "authority_coverage_tier='county_gov_only' (coa_scope_grade="
        "'county_clerk_partial_authority', is_headline_comparable=False) and "
        "authority_coverage_tier='county_plus_muni_twp_total' "
        "(coa_scope_grade='election_only', is_headline_comparable=True). Consumers querying "
        "Michigan MUST filter on authority_coverage_tier (county_plus_muni_twp_total for full "
        "local spend vs county_gov_only for county-clerk partial spend) and NEVER sum both "
        "tiers together.",
        "Washington county rollups include County Auditor (GovTypeCode='06') BARS 514.40 + "
        "514.90 expenditures only; municipal RCW 29A.04.410 reimbursements are excluded from "
        "election_spend_total_usd and surfaced separately in "
        "wa_muni_reimbursement_excluded_usd (including explicit null-spend "
        "non_filer_audit_missing rows for unfiled WA county-years so municipal memos "
        "reconcile 100% with unit-level actuals).",
        "Virginia non-filing localities (Total == 0 and Board of Elections == 0) carry null "
        "election_spend_total_usd, is_headline_comparable=False, and "
        "data_quality_flag='non_filer_audit_missing'; localities reporting $0 Board of "
        "Elections with Board of Elections Population == 0 carry null election spend and "
        "data_quality_flag='boe_unreported_or_bundled'.",
    ),
    description=(
        "County-level harmonized election-only COA expenditure rollup for Michigan, "
        "Washington, and Virginia with explicit authority-coverage separation."
    ),
    physical_name="mi_wa_va_county_rollup.parquet",
    tags=("finance", "coa", "county_rollup", "budget_harmonizer_aligned"),
)

LEGACY_DATASET_SPECS: dict[str, DatasetSpec] = {
    "mi_wa_va_county_rollup": LEGACY_MI_WA_VA_COUNTY_ROLLUP_SPEC,
}

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mi_wa_va_election_coa_actuals": DatasetSpec(
        dataset_id="finance_mi_wa_va_election_coa_actuals",
        table_name="mi_wa_va_election_coa_actuals",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=(
            "Year",
            "State_Abbr",
            "source_portal",
            "jurisdiction_id",
            "fund_name",
            "account_code",
            "expenditure_object_code",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County/independent-city foreign key to dim_county_2022 (MI 26001-26165, "
                    "WA 53001-53077, VA counties 51001-51199 and independent cities 51510-51840)."
                ),
            ),
        ),
        concept_tags={
            "Year": "calendar-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "election_spend_operating_usd": "election-spend-operating-usd",
            "election_spend_capital_usd": "election-spend-capital-usd",
        },
        caveats=(
            "All three states report strictly election-only Chart of Accounts actuals "
            "(coa_purity='election_only'): MI Form F-65 Account 262 Elections (FY2010-2026), "
            "WA SAO FIT Schedule 1 BARS 514.40 Election Services & 514.90 Voters Registration "
            "Services (FY2015-2025), and VA APA Exhibit C1 Board of Elections (FY2023-2025).",
            "Michigan splits election administration across 83 counties plus ~1,520 cities, "
            "townships, and villages; filter jurisdiction_type carefully or use "
            "county_election_budgets_harmonized.parquet for explicit county_gov_only vs "
            "county_plus_muni_twp_total rollups.",
            "Washington counties administer elections under RCW 29A.04.410 and bill cities/towns "
            "for proportionate shares; municipal WA rows are tagged "
            "authority_role='municipal_reimbursement_payer' and MUST NOT be added to WA county "
            "rows to avoid double-counting intergovernmental reimbursements.",
            "Virginia independent cities (51510-51840) are distinct county-equivalent election "
            "jurisdictions separate from surrounding counties; audit non-filers are tagged "
            "is_non_filer=True.",
        ),
        description=(
            "Unit-level audited election-only Chart of Accounts actual expenditures across "
            "Michigan (Form F-65), Washington (SAO FIT Schedule 1), and Virginia (APA Exhibit C1)."
        ),
        physical_name="mi_wa_va_election_coa_actuals.parquet",
        tags=("finance", "coa", "election_only", "michigan", "washington", "virginia"),
    ),
}


@dataclass(frozen=True)
class MiWaVaCoaBuildResult:
    """Outputs and verification receipts produced by ``build_mi_wa_va_coa``."""

    paths: CompanionPaths
    actuals_parquet_path: Path
    actuals_receipt_path: Path
    actuals_odcs_path: Path
    rollup_parquet_path: Path
    rollup_receipt_path: Path
    rollup_odcs_path: Path
    actuals_row_count: int
    rollup_row_count: int
    state_actuals_counts: dict[str, int]
    state_rollup_counts: dict[str, int]
    wa_years_processed: tuple[int, ...]
    va_years_processed: tuple[int, ...]
    mi_years_observed: tuple[int, ...]
    raw_sha256: dict[str, str]
    shredded_files: tuple[str, ...]


_CANONICAL_MI_WA_VA_FIPS: frozenset[str] = frozenset(
    set(MI_COUNTY_NAME_TO_FIPS.values())
    | set(WA_COUNTY_NAME_TO_FIPS.values())
    | set(VA_COUNTY_NAME_TO_FIPS.values())
    | set(VA_INDEPENDENT_CITY_NAME_TO_FIPS.values())
)
_LITERAL_NULL_TOKENS: frozenset[str] = frozenset({"nan", "none", "<na>", "null", "nat"})
_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")


def _validate_coa_table(
    df: pd.DataFrame,
    *,
    spec_key: str,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    spec = DATASET_SPECS.get(spec_key) or LEGACY_DATASET_SPECS[spec_key]
    pk_cols = list(spec.primary_key)
    missing_pk = [c for c in pk_cols if c not in df.columns]
    if missing_pk:
        raise ValueError(f"{spec_key}: missing primary key column(s): {missing_pk}")
    for col in pk_cols:
        if df[col].isna().any():
            raise ValueError(f"{spec_key}: primary key column {col!r} contains null value(s).")
    if not df.empty and df.duplicated(subset=pk_cols, keep=False).any():
        raise ValueError(f"{spec_key}: duplicate primary key detected on {pk_cols}.")
    for col in df.columns:
        dtype = df[col].dtype
        if pd.api.types.is_string_dtype(dtype) or pd.api.types.is_object_dtype(dtype):
            non_null = df[col].dropna()
            if non_null.empty:
                continue
            bad_toks = [
                str(v)
                for v in non_null.astype(str).unique().tolist()
                if str(v).strip().lower() in _LITERAL_NULL_TOKENS
            ]
            if bad_toks:
                raise ValueError(
                    f"{spec_key}: column {col!r} contains literal null token(s): {bad_toks[:5]}"
                )
    if "county_fips_2022" in df.columns:
        non_null_fips = df["county_fips_2022"].dropna().astype(str).unique().tolist()
        valid_set = set(valid_county_fips) if valid_county_fips is not None else None
        bad = [
            f
            for f in non_null_fips
            if not _FIVE_DIGIT_FIPS_RE.match(f)
            or f not in _CANONICAL_MI_WA_VA_FIPS
            or (valid_set is not None and f not in valid_set)
        ]
        if bad:
            raise ValueError(f"{spec_key}: invalid county_fips_2022 value(s): {sorted(bad)[:10]}")


def validate_mi_wa_va_actuals(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``mi_wa_va_election_coa_actuals``."""
    _validate_coa_table(
        df, spec_key="mi_wa_va_election_coa_actuals", valid_county_fips=valid_county_fips
    )


def validate_mi_wa_va_county_rollup(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``mi_wa_va_county_rollup``."""
    _validate_coa_table(df, spec_key="mi_wa_va_county_rollup", valid_county_fips=valid_county_fips)


def _parse_float(val: Any) -> float:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return float("nan")
    if isinstance(val, (int, float)):
        return float(val)
    text = str(val).strip().replace(",", "").replace("$", "")
    if not text or text.lower() in {"na", "n/a", "null", "none", "nan", "-"}:
        return float("nan")
    try:
        return float(text)
    except ValueError:
        return float("nan")


def _parse_opt_int(val: Any) -> int | None:
    num = _parse_float(val)
    if pd.isna(num):
        return None
    return int(round(num))


def _norm_header(val: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(val or "").strip().lower()).strip("_")


def map_mi_county_name_to_fips(name: object) -> str:
    """Map a Michigan county name to 5-digit Census FIPS (``26001``-``26165``), fail closed."""
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null MI county name: {name!r}")
    norm = _COUNTY_SUFFIX_RE.sub("", " ".join(cleaned.upper().split())).strip()
    fips = MI_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched MI county name: {name!r} (normalized={norm!r})")
    return fips


def map_wa_county_name_to_fips(name: object) -> str:
    """Map a Washington county name to 5-digit Census FIPS (``53001``-``53077``), fail closed."""
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null WA county name: {name!r}")
    norm = _COUNTY_SUFFIX_RE.sub("", " ".join(cleaned.upper().split())).strip()
    fips = WA_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched WA county name: {name!r} (normalized={norm!r})")
    return fips


def map_va_locality_to_fips(
    name: object,
    *,
    jurisdiction_type: str,
    explicit_fips3: object = None,
) -> str:
    """Map a VA county or independent city strictly to 5-digit Census FIPS, fail closed."""
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null VA locality name: {name!r}")
    upper = " ".join(cleaned.upper().split())
    if jurisdiction_type == "independent_city":
        norm = _CITY_ONLY_SUFFIX_RE.sub("", upper).strip()
        fips = VA_INDEPENDENT_CITY_NAME_TO_FIPS.get(norm)
    elif jurisdiction_type == "county":
        # Preserve 'CHARLES CITY' (51036) and 'JAMES CITY' (51095): strip ONLY trailing 'COUNTY'.
        norm = _COUNTY_ONLY_SUFFIX_RE.sub("", upper).strip()
        fips = VA_COUNTY_NAME_TO_FIPS.get(norm)
    else:
        raise ValueError(f"Unsupported VA jurisdiction_type for county FIPS: {jurisdiction_type!r}")
    if fips is None:
        raise ValueError(f"Unmatched VA {jurisdiction_type} name: {name!r} (normalized={norm!r})")
    if explicit_fips3 is not None:
        f3_str = clean_opt_str_scalar(explicit_fips3)
        if f3_str:
            if f3_str.endswith(".0"):
                f3_str = f3_str[:-2]
            if f3_str.isdigit():
                expected = f"51{f3_str.zfill(3)}"
                if expected != fips:
                    raise ValueError(
                        f"VA FIPS mismatch for {jurisdiction_type} {name!r}: "
                        f"name map={fips} vs sheet FIPS={expected}"
                    )
    return fips


def parse_mi_f65_features(
    features: Sequence[Mapping[str, Any]],
    *,
    source_url: str = f"{MI_ARCGIS_LAYER_URL}/query",
) -> pd.DataFrame:
    """Parse Michigan Treasury Form F-65 ArcGIS features (``Account = '262' Elections``)."""
    if not features:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)

    attrs_list = [
        feat["attributes"] if isinstance(feat, Mapping) and "attributes" in feat else feat
        for feat in features
    ]

    # Build authoritative CountyCd -> 5-digit county FIPS crosswalk from Type=='COUNTY' rows,
    # verified against MI_COUNTY_NAME_TO_FIPS so all 83 counties + cities/twps/villages align 1:1.
    county_cd_to_fips: dict[str, str] = {}
    for attr in attrs_list:
        utype = (clean_opt_str_scalar(attr.get("Type")) or "").upper()
        if utype != "COUNTY":
            continue
        ccd = clean_opt_str_scalar(attr.get("CountyCd"))
        f3 = clean_opt_str_scalar(attr.get("FIPSCode"))
        nm = clean_opt_str_scalar(attr.get("Name")) or clean_opt_str_scalar(attr.get("CityName"))
        if ccd is None:
            continue
        ccd_key = ccd.zfill(2)
        if f3 and f3.isdigit():
            fips5 = f"26{f3.zfill(3)}"
        elif nm:
            fips5 = map_mi_county_name_to_fips(nm)
        else:
            continue
        if nm:
            expected = map_mi_county_name_to_fips(nm)
            if expected != fips5:
                raise ValueError(f"MI FIPS conflict for {nm!r}: {fips5} vs {expected}")
        county_cd_to_fips[ccd_key] = fips5

    # Deduplicate exact upstream ArcGIS duplicate rows (same UniqueID + Amount, e.g., MI Form
    # F-65 emits ~75 exact duplicate rows for Harris Township / Adams Township); fail closed on
    # conflicting amounts for the same UniqueID, and sum distinct sub-lines if any share PK.
    seen_unique_ids: dict[str, float] = {}
    buckets: dict[tuple[int, str, str], dict[str, Any]] = {}
    unmatched_ccds: set[str] = set()

    for attr in attrs_list:
        acct = clean_opt_str_scalar(attr.get("Account"))
        if acct is not None and acct != "262":
            raise ValueError(f"Unexpected non-262 MI Form F-65 account: {acct!r}")
        fy = _parse_opt_int(attr.get("FiscalYear"))
        if fy is None:
            continue
        amt = _parse_float(attr.get("Amount"))
        if pd.isna(amt):
            continue
        uid_raw = clean_opt_str_scalar(attr.get("UniqueID"))
        if uid_raw is not None:
            prev_amt = seen_unique_ids.get(uid_raw)
            if prev_amt is not None:
                if abs(prev_amt - float(amt)) > 0.01:
                    raise ValueError(
                        f"MI Form F-65 conflicting duplicate UniqueID {uid_raw!r}: "
                        f"{prev_amt} vs {amt}"
                    )
                continue
            seen_unique_ids[uid_raw] = float(amt)

        utype_raw = (clean_opt_str_scalar(attr.get("Type")) or "UNKNOWN").upper()
        jtype = {
            "COUNTY": "county",
            "CITY": "city",
            "TOWNSHIP": "township",
            "VILLAGE": "village",
        }.get(utype_raw, utype_raw.lower())

        ccd_raw = clean_opt_str_scalar(attr.get("CountyCd"))
        ccd_key = ccd_raw.zfill(2) if ccd_raw else ""
        fips5 = county_cd_to_fips.get(ccd_key)
        if fips5 is None and jtype == "county":
            nm_try = clean_opt_str_scalar(attr.get("Name")) or clean_opt_str_scalar(
                attr.get("CityName")
            )
            if nm_try:
                fips5 = map_mi_county_name_to_fips(nm_try)
        if fips5 is None:
            unmatched_ccds.add(f"{ccd_key}:{attr.get('Name')}")
            continue

        unit_id = clean_opt_str_scalar(attr.get("LocalUnitID"))
        unit_cd = clean_opt_str_scalar(attr.get("LocalUnitCd")) or "000"
        unit_type_cd = clean_opt_str_scalar(attr.get("LocalUnitType")) or "0"
        jid = f"MI-{unit_id}" if unit_id is not None else f"MI-{ccd_key}-{unit_type_cd}-{unit_cd}"
        jname = (
            clean_opt_str_scalar(attr.get("CityName"))
            or clean_opt_str_scalar(attr.get("Name"))
            or jid
        )
        fund = clean_opt_str_scalar(attr.get("Fund")) or "Unspecified Fund"
        status_nbr = _parse_opt_int(attr.get("STATUS_NBR"))
        filing_status = "accepted" if status_nbr == 1 else f"status_{status_nbr}"
        role = "county_election_admin" if jtype == "county" else "municipal_election_admin"

        key = (fy, jid, fund)
        entry = buckets.get(key)
        if entry is None:
            buckets[key] = {
                "Year": fy,
                "fiscal_year": fy,
                "State_Abbr": "MI",
                "source_portal": "mi_treasury_f65",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "jurisdiction_id": jid,
                "jurisdiction_name": jname,
                "jurisdiction_type": jtype,
                "authority_role": role,
                "fund_name": fund,
                "account_code": "MI_F65_262",
                "account_description": "Account 262 - Elections (MI Form F-65)",
                "expenditure_object_code": "ALL",
                "expenditure_object_desc": "Unsplit Elections Expenditure",
                "coa_scope_grade": "election_only",
                "coa_purity": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "reported_amount_usd": float(amt),
                "election_spend_operating_usd": float("nan"),
                "election_spend_capital_usd": float("nan"),
                "total_gen_gov_expenditure_usd": float("nan"),
                "population_est": None,
                "filing_status": filing_status,
                "is_non_filer": False,
                "source_url": source_url,
            }
        else:
            entry["reported_amount_usd"] += float(amt)

    if unmatched_ccds:
        raise ValueError(
            f"Unmatched MI CountyCd entries ({len(unmatched_ccds)}): {sorted(unmatched_ccds)[:10]}"
        )
    if not buckets:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)
    df = pd.DataFrame(list(buckets.values()))
    proj = project_allowlist_columns(df, MI_WA_VA_ACTUALS_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context="mi_f65_actuals")
    return apply_arrow_schema(proj, MI_WA_VA_ACTUALS_SCHEMA)


def parse_wa_fit_workbook(
    xlsx_path: Path,
    *,
    year: int,
    county_mcag_lookup: Mapping[str, tuple[str, str]] | None = None,
    source_url: str = "",
) -> pd.DataFrame:
    """Parse one WA SAO FIT Schedule 1 ``.xlsx`` strictly for BARS ``514.40`` and ``514.90``."""
    target = Path(xlsx_path)
    eff_url = source_url or WA_FIT_FULL_EXTRACT_URL_TEMPLATE.format(year=int(year))
    wb = python_calamine.CalamineWorkbook.from_path(str(target))
    sheet_names = wb.sheet_names

    # 1. Resolve BARS 514.40 (Election Services) and 514.90 (Voters Registration Services) IDs
    # dynamically from Ref_AccountDesc, excluding DeletedFromHierarchy entries.
    target_bars_ids: dict[int, tuple[str, str]] = {}
    if "Ref_AccountDesc" in sheet_names:
        ref_ac_rows = wb.get_sheet_by_name("Ref_AccountDesc").to_python()
        if ref_ac_rows:
            ac_idx = {_norm_header(c): i for i, c in enumerate(ref_ac_rows[0])}
            i_id = ac_idx.get("id")
            i_la = ac_idx.get("logicalaccount")
            i_cd = ac_idx.get("categorydisplay")
            i_nm = ac_idx.get("name")
            i_del = ac_idx.get("deletedfromhierarchy")
            if i_id is not None and i_nm is not None:
                for row in ref_ac_rows[1:]:
                    if not row or len(row) <= max(i_id, i_nm):
                        continue
                    is_del = bool(row[i_del]) if i_del is not None and len(row) > i_del else False
                    if is_del:
                        continue
                    la = str(row[i_la] or "").strip() if i_la is not None else ""
                    cd = str(row[i_cd] or "").strip() if i_cd is not None else ""
                    nm = str(row[i_nm] or "").strip()
                    nm_low = nm.lower()
                    if (la == "51440" or cd == "514.40") and "election" in nm_low:
                        bid = _parse_opt_int(row[i_id])
                        if bid is not None:
                            target_bars_ids[bid] = ("WA_BARS_514.40", nm)
                    elif (la == "51490" or cd == "514.90") and "voter" in nm_low:
                        bid = _parse_opt_int(row[i_id])
                        if bid is not None:
                            target_bars_ids[bid] = ("WA_BARS_514.90", nm)

    # 2. Load reference lookups for CountyCode -> CountyName, MCAG -> Legal/Common Name,
    # GovernmentTypeCode -> Description, FundTypeId -> Name, ExpenditureObjectCode -> Name.
    county_code_to_fips: dict[str, str] = {}
    if "Ref_Counties" in sheet_names:
        rc_rows = wb.get_sheet_by_name("Ref_Counties").to_python()
        if rc_rows:
            rc_idx = {_norm_header(c): i for i, c in enumerate(rc_rows[0])}
            i_cc = rc_idx.get("countycode", 0)
            i_cn = rc_idx.get("countyname", 1)
            for row in rc_rows[1:]:
                if not row or len(row) <= max(i_cc, i_cn):
                    continue
                cc_int = _parse_opt_int(row[i_cc])
                cn = clean_opt_str_scalar(row[i_cn])
                if cc_int is None or cn is None or "statewide" in cn.lower():
                    continue
                if cn.upper() in WA_COUNTY_NAME_TO_FIPS:
                    county_code_to_fips[str(cc_int)] = WA_COUNTY_NAME_TO_FIPS[cn.upper()]

    mcag_to_name: dict[str, str] = {}
    if "Ref_Governments" in sheet_names:
        rg_rows = wb.get_sheet_by_name("Ref_Governments").to_python()
        if rg_rows:
            rg_idx = {_norm_header(c): i for i, c in enumerate(rg_rows[0])}
            i_m = rg_idx.get("mcag", 0)
            i_cn = rg_idx.get("commonname")
            i_ln = rg_idx.get("legalname")
            for row in rg_rows[1:]:
                if not row or len(row) <= i_m:
                    continue
                mcag_s = clean_opt_str_scalar(row[i_m])
                if mcag_s is None:
                    continue
                nm = (
                    clean_opt_str_scalar(row[i_cn])
                    if i_cn is not None and len(row) > i_cn
                    else None
                ) or (
                    clean_opt_str_scalar(row[i_ln])
                    if i_ln is not None and len(row) > i_ln
                    else None
                )
                if nm:
                    mcag_to_name[mcag_s.zfill(4)] = nm

    exp_obj_map: dict[str, str] = {}
    if "Ref_ExpObjects" in sheet_names:
        eo_rows = wb.get_sheet_by_name("Ref_ExpObjects").to_python()
        if eo_rows:
            eo_idx = {_norm_header(c): i for i, c in enumerate(eo_rows[0])}
            i_id = eo_idx.get("id", 0)
            i_nm = eo_idx.get("name", 1)
            for row in eo_rows[1:]:
                if not row or len(row) <= max(i_id, i_nm):
                    continue
                k = clean_opt_str_scalar(row[i_id])
                v = clean_opt_str_scalar(row[i_nm])
                if k and v:
                    exp_obj_map[k] = v

    # 3. Locate Schedule 1 sheet (e.g. Schedule1_2024 or Schedule1).
    sched_sheet = next(
        (s for s in sheet_names if s.lower().startswith("schedule1") or "schedule 1" in s.lower()),
        None,
    )
    if sched_sheet is None:
        raise ValueError(f"WA FIT workbook {target.name} missing Schedule1 sheet: {sheet_names}")

    rows = wb.get_sheet_by_name(sched_sheet).to_python()
    if not rows or len(rows) < 2:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)

    hdr = {_norm_header(c): i for i, c in enumerate(rows[0])}
    i_mcag = hdr.get("mcag")
    i_name = hdr.get("name")
    i_gtc = hdr.get("governmenttypecode")
    i_co = hdr.get("county")
    i_coname = hdr.get("countyname")
    i_yr = hdr.get("year")
    i_amt = hdr.get("amount")
    i_fnum = hdr.get("fundnumber")
    i_fname = hdr.get("fundname")
    i_bid = hdr.get("barsaccountid")
    i_bacct = hdr.get("barsaccount")
    i_bname = hdr.get("barsaccountname")
    i_eobj = hdr.get("expenditureobjectcode")
    if i_mcag is None or i_amt is None or (i_bid is None and i_bacct is None):
        raise ValueError(f"WA FIT {sched_sheet} missing core columns: {sorted(hdr.keys())}")

    buckets: dict[tuple[int, str, str, str, str], dict[str, Any]] = {}
    for row in rows[1:]:
        if not row or len(row) <= i_amt:
            continue
        acct_code: str | None = None
        acct_desc: str | None = None
        if i_bid is not None and len(row) > i_bid:
            bid_int = _parse_opt_int(row[i_bid])
            if bid_int is not None and bid_int in target_bars_ids:
                acct_code, acct_desc = target_bars_ids[bid_int]
        if acct_code is None and i_bacct is not None and len(row) > i_bacct:
            raw_ba = str(row[i_bacct] or "").strip()
            raw_bn = (
                str(row[i_bname] or "").strip()
                if i_bname is not None and len(row) > i_bname
                else ""
            )
            if raw_ba in {"51440", "514.40"} and (not raw_bn or "election" in raw_bn.lower()):
                acct_code = "WA_BARS_514.40"
                acct_desc = raw_bn or "Election Services"
            elif raw_ba in {"51490", "514.90"} and (not raw_bn or "voter" in raw_bn.lower()):
                acct_code = "WA_BARS_514.90"
                acct_desc = raw_bn or "Voters Registration Services"
        if acct_code is None:
            continue

        amt = _parse_float(row[i_amt])
        if pd.isna(amt):
            continue
        row_yr = _parse_opt_int(row[i_yr]) if i_yr is not None and len(row) > i_yr else int(year)
        eff_yr = row_yr if row_yr is not None else int(year)

        mcag_raw = clean_opt_str_scalar(row[i_mcag])
        if mcag_raw is None:
            continue
        mcag = mcag_raw.zfill(4) if mcag_raw.isdigit() else mcag_raw

        gtc_raw = (
            clean_opt_str_scalar(row[i_gtc]) if i_gtc is not None and len(row) > i_gtc else None
        )
        gtc = gtc_raw.zfill(2) if gtc_raw and gtc_raw.isdigit() else (gtc_raw or "")

        fips5: str | None = None
        if county_mcag_lookup and mcag in county_mcag_lookup:
            fips5 = county_mcag_lookup[mcag][0]
        if fips5 is None and i_co is not None and len(row) > i_co:
            co_int = _parse_opt_int(row[i_co])
            if co_int is not None:
                fips5 = county_code_to_fips.get(str(co_int))
        if fips5 is None and i_coname is not None and len(row) > i_coname:
            cn_val = clean_opt_str_scalar(row[i_coname])
            if cn_val and cn_val.upper() in WA_COUNTY_NAME_TO_FIPS:
                fips5 = WA_COUNTY_NAME_TO_FIPS[cn_val.upper()]
        if fips5 is None:
            continue

        jname = (
            (
                county_mcag_lookup[mcag][1]
                if county_mcag_lookup and mcag in county_mcag_lookup
                else None
            )
            or mcag_to_name.get(mcag)
            or (
                clean_opt_str_scalar(row[i_name])
                if i_name is not None and len(row) > i_name
                else None
            )
            or f"WA-MCAG-{mcag}"
        )
        if gtc == "06" or (county_mcag_lookup and mcag in county_mcag_lookup):
            jtype = "county"
            role = "county_election_admin"
        elif gtc == "07":
            jtype = "city_town"
            role = "municipal_reimbursement_payer"
        else:
            jtype = f"other_gov_{gtc or 'unknown'}"
            role = "municipal_reimbursement_payer"

        fnum = (
            clean_opt_str_scalar(row[i_fnum]) if i_fnum is not None and len(row) > i_fnum else None
        )
        fnm = (
            clean_opt_str_scalar(row[i_fname])
            if i_fname is not None and len(row) > i_fname
            else None
        )
        fund_label = f"{fnum} {fnm}".strip() if (fnum or fnm) else "Unspecified Fund"

        eobj_cd = (
            clean_opt_str_scalar(row[i_eobj]) if i_eobj is not None and len(row) > i_eobj else None
        ) or "00"
        eobj_desc = exp_obj_map.get(eobj_cd, eobj_cd)
        is_cap = eobj_cd.startswith("6")
        cost_cls = "capital" if is_cap else "operating"

        jid = f"WA-{mcag}"
        key = (eff_yr, jid, fund_label, acct_code, eobj_cd)
        entry = buckets.get(key)
        if entry is None:
            buckets[key] = {
                "Year": eff_yr,
                "fiscal_year": eff_yr,
                "State_Abbr": "WA",
                "source_portal": "wa_sao_fit_sched1",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "jurisdiction_id": jid,
                "jurisdiction_name": jname,
                "jurisdiction_type": jtype,
                "authority_role": role,
                "fund_name": fund_label,
                "account_code": acct_code,
                "account_description": acct_desc or acct_code,
                "expenditure_object_code": eobj_cd,
                "expenditure_object_desc": eobj_desc,
                "coa_scope_grade": "election_only",
                "coa_purity": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": cost_cls,
                "reported_amount_usd": float(amt),
                "election_spend_operating_usd": 0.0 if is_cap else float(amt),
                "election_spend_capital_usd": float(amt) if is_cap else 0.0,
                "total_gen_gov_expenditure_usd": float("nan"),
                "population_est": None,
                "filing_status": "filed",
                "is_non_filer": False,
                "source_url": eff_url,
            }
        else:
            entry["reported_amount_usd"] += float(amt)
            if is_cap:
                entry["election_spend_capital_usd"] += float(amt)
            else:
                entry["election_spend_operating_usd"] += float(amt)

    if not buckets:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)
    df = pd.DataFrame(list(buckets.values()))
    proj = project_allowlist_columns(df, MI_WA_VA_ACTUALS_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context=f"wa_fit_{year}")
    return apply_arrow_schema(proj, MI_WA_VA_ACTUALS_SCHEMA)


def parse_va_apa_workbook(
    xlsx_path: Path,
    *,
    year: int,
    source_url: str = "",
) -> pd.DataFrame:
    """Parse VA APA Exhibit C1: Board of Elections across 95 counties and 38 independent cities."""
    target = Path(xlsx_path)
    eff_url = source_url or VA_APA_URLS.get(int(year), target.name)
    wb = python_calamine.CalamineWorkbook.from_path(str(target))
    c1_sheet = next(
        (s for s in wb.sheet_names if s.strip().lower() in {"exhibit c1", "exhibit c-1"}),
        None,
    )
    if c1_sheet is None:
        raise ValueError(f"VA APA workbook {target.name} missing Exhibit C1: {wb.sheet_names}")

    rows = wb.get_sheet_by_name(c1_sheet).to_python()
    if not rows:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)

    # Locate the first table header row containing 'Board of Elections'.
    hdr_row_idx: int | None = None
    col_map: dict[str, int] = {}
    for idx, row in enumerate(rows[:20]):
        normed = [_norm_header(cell) for cell in row]
        if "board_of_elections" in normed:
            hdr_row_idx = idx
            for c_idx, cname in enumerate(normed):
                if cname and cname not in col_map:
                    col_map[cname] = c_idx
            break
    if hdr_row_idx is None:
        raise ValueError(f"VA APA {target.name} Exhibit C1 missing 'Board of Elections' header.")

    idx_loc = 1
    idx_fips = col_map.get("fips_code")
    idx_boe = col_map["board_of_elections"]
    idx_total = col_map.get("total")
    idx_pop = col_map.get("total_population") or col_map.get("board_of_elections_population")
    idx_boe_pop = col_map.get("board_of_elections_population")

    records: list[dict[str, Any]] = []
    section: str | None = None
    for row in rows[hdr_row_idx:]:
        if not row or len(row) <= idx_boe:
            continue
        loc_cell = clean_opt_str_scalar(row[idx_loc])
        if loc_cell is None:
            continue
        loc_low = loc_cell.lower()
        if "city of" in loc_low:
            section = "independent_city"
            continue
        if "county of" in loc_low:
            section = "county"
            continue
        if "town of" in loc_low:
            section = "town"
            continue
        if loc_low in {"total", "grand total", "notes:"} or loc_low.startswith("(1)"):
            continue
        if section not in {"independent_city", "county"}:
            continue

        # Must have a numeric ordinal in column 0 so footnote/header rows never slip through.
        ord_val = _parse_opt_int(row[0])
        if ord_val is None:
            continue

        explicit_f3 = row[idx_fips] if idx_fips is not None and len(row) > idx_fips else None
        fips5 = map_va_locality_to_fips(
            loc_cell,
            jurisdiction_type=section,
            explicit_fips3=explicit_f3,
        )
        boe_usd = _parse_float(row[idx_boe])
        tot_gg = (
            _parse_float(row[idx_total])
            if idx_total is not None and len(row) > idx_total
            else float("nan")
        )
        pop_val = (
            _parse_opt_int(row[idx_pop]) if idx_pop is not None and len(row) > idx_pop else None
        )
        boe_pop_val = (
            _parse_opt_int(row[idx_boe_pop])
            if idx_boe_pop is not None and len(row) > idx_boe_pop
            else None
        )

        # VA APA reports 0.0 across ALL expenditure columns for localities that missed the audit
        # filing cutoff; and zeroes Board of Elections Population when BOE spend is unreported or
        # bundled (e.g., Orange 51137 & Richmond 51159 in FY2025). Tag both explicitly with NaN.
        is_non_filer = bool(
            (pd.isna(boe_usd) or boe_usd == 0.0) and (pd.isna(tot_gg) or tot_gg == 0.0)
        )
        is_boe_unreported = bool(
            (not is_non_filer)
            and (pd.isna(boe_usd) or boe_usd == 0.0)
            and (boe_pop_val is not None and boe_pop_val == 0)
        )
        if is_non_filer:
            f_status = "non_filer_audit_missing"
            eff_boe = float("nan")
        elif is_boe_unreported:
            f_status = "boe_unreported_or_bundled"
            eff_boe = float("nan")
        else:
            f_status = "filed"
            eff_boe = boe_usd
        display_name = f"{loc_cell} City" if section == "independent_city" else f"{loc_cell} County"
        role = (
            "independent_city_election_admin"
            if section == "independent_city"
            else "county_election_admin"
        )

        records.append(
            {
                "Year": int(year),
                "fiscal_year": int(year),
                "State_Abbr": "VA",
                "source_portal": "va_apa_exhibit_c1",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "jurisdiction_id": f"VA-{fips5}",
                "jurisdiction_name": display_name,
                "jurisdiction_type": section,
                "authority_role": role,
                "fund_name": "General Government Administration",
                "account_code": "VA_APA_C1_BOE",
                "account_description": (
                    "Exhibit C1 - Board of Elections (VA APA Comparative Report)"
                ),
                "expenditure_object_code": "ALL",
                "expenditure_object_desc": "Board of Elections Total Expenditure",
                "coa_scope_grade": "election_only",
                "coa_purity": "election_only",
                "spend_basis": "actual_expenditure",
                "cost_class": "unsplit",
                "reported_amount_usd": eff_boe,
                "election_spend_operating_usd": float("nan"),
                "election_spend_capital_usd": float("nan"),
                "total_gen_gov_expenditure_usd": float("nan") if is_non_filer else tot_gg,
                "population_est": pop_val,
                "filing_status": f_status,
                "is_non_filer": is_non_filer,
                "source_url": eff_url,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)
    df = pd.DataFrame(records)
    proj = project_allowlist_columns(df, MI_WA_VA_ACTUALS_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context=f"va_apa_{year}")
    return apply_arrow_schema(proj, MI_WA_VA_ACTUALS_SCHEMA)


def build_mi_wa_va_county_rollup(actuals_df: pd.DataFrame) -> pd.DataFrame:
    """Harmonize unit-level MI/WA/VA actuals into budget_harmonizer-aligned county rollups."""
    if actuals_df.empty:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_COUNTY_ROLLUP_SCHEMA)

    rows: list[dict[str, Any]] = []

    # 1. Michigan: emit BOTH county_gov_only (partial authority) AND county_plus_muni_twp_total.
    mi_df = actuals_df[actuals_df["State_Abbr"] == "MI"].copy()
    if not mi_df.empty:
        for (yr, fips), grp in mi_df.groupby(["Year", "county_fips_2022"], sort=True):
            cname = MI_FIPS_TO_COUNTY_NAME.get(str(fips), str(fips))
            county_only = grp[grp["jurisdiction_type"] == "county"]
            muni_twp = grp[grp["jurisdiction_type"] != "county"]
            n_muni = int(muni_twp["jurisdiction_id"].nunique())
            n_all = int(grp["jurisdiction_id"].nunique())

            if not county_only.empty:
                c_tot = float(county_only["reported_amount_usd"].sum())
                rows.append(
                    {
                        "Year": int(yr),
                        "fiscal_year": int(yr),
                        "State_Abbr": "MI",
                        "county_fips_2022": str(fips),
                        "county_fips_2020": str(fips),
                        "county_name": cname,
                        "source_system": "mi_treasury_f65",
                        "coa_scope_grade": "county_clerk_partial_authority",
                        "coa_purity": "election_only",
                        "authority_coverage_tier": "county_gov_only",
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "county_general",
                        "election_spend_total_usd": c_tot,
                        "election_spend_operating_usd": float("nan"),
                        "election_spend_capital_usd": float("nan"),
                        "election_spend_debt_usd": float("nan"),
                        "unit_count_included": int(county_only["jurisdiction_id"].nunique()),
                        "muni_twp_unit_count": 0,
                        "wa_muni_reimbursement_excluded_usd": float("nan"),
                        "population_est": None,
                        "sum_check_verified": True,
                        "is_headline_comparable": False,
                        "data_quality_flag": "mi_county_clerk_partial_authority_excludes_munis",
                    }
                )

            all_tot = float(grp["reported_amount_usd"].sum())
            rows.append(
                {
                    "Year": int(yr),
                    "fiscal_year": int(yr),
                    "State_Abbr": "MI",
                    "county_fips_2022": str(fips),
                    "county_fips_2020": str(fips),
                    "county_name": cname,
                    "source_system": "mi_treasury_f65",
                    "coa_scope_grade": "election_only",
                    "coa_purity": "election_only",
                    "authority_coverage_tier": "county_plus_muni_twp_total",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "unsplit",
                    "revenue_source": "unsplit",
                    "election_spend_total_usd": all_tot,
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": float("nan"),
                    "election_spend_debt_usd": float("nan"),
                    "unit_count_included": n_all,
                    "muni_twp_unit_count": n_muni,
                    "wa_muni_reimbursement_excluded_usd": float("nan"),
                    "population_est": None,
                    "sum_check_verified": True,
                    "is_headline_comparable": bool(not county_only.empty and n_muni > 0),
                    "data_quality_flag": (
                        None if (not county_only.empty and n_muni > 0) else "mi_partial_unit_panel"
                    ),
                }
            )

    # 2. Washington: County Auditor actuals ONLY (exclude municipal reimbursements to avoid
    # double-counting under RCW 29A.04.410; surface excluded municipal sum in memo column).
    wa_df = actuals_df[actuals_df["State_Abbr"] == "WA"].copy()
    if not wa_df.empty:
        for (yr, fips), grp in wa_df.groupby(["Year", "county_fips_2022"], sort=True):
            cname = WA_FIPS_TO_COUNTY_NAME.get(str(fips), str(fips))
            county_rows = grp[grp["jurisdiction_type"] == "county"]
            muni_rows = grp[grp["jurisdiction_type"] != "county"]
            muni_excl = (
                float(muni_rows["reported_amount_usd"].sum()) if not muni_rows.empty else 0.0
            )
            if county_rows.empty:
                # Preserve unfiled WA county-years explicitly with null county spend and exact
                # municipal reimbursement memo so statewide municipal memos reconcile 100%.
                rows.append(
                    {
                        "Year": int(yr),
                        "fiscal_year": int(yr),
                        "State_Abbr": "WA",
                        "county_fips_2022": str(fips),
                        "county_fips_2020": str(fips),
                        "county_name": cname,
                        "source_system": "wa_sao_fit",
                        "coa_scope_grade": "election_only",
                        "coa_purity": "election_only",
                        "authority_coverage_tier": "county_gov_full_authority",
                        "spend_basis": "actual_expenditure",
                        "cost_class": "unsplit",
                        "revenue_source": "county_general",
                        "election_spend_total_usd": float("nan"),
                        "election_spend_operating_usd": float("nan"),
                        "election_spend_capital_usd": float("nan"),
                        "election_spend_debt_usd": float("nan"),
                        "unit_count_included": 0,
                        "muni_twp_unit_count": 0,
                        "wa_muni_reimbursement_excluded_usd": muni_excl,
                        "population_est": None,
                        "sum_check_verified": False,
                        "is_headline_comparable": False,
                        "data_quality_flag": "non_filer_audit_missing",
                    }
                )
                continue
            op_usd = float(county_rows["election_spend_operating_usd"].fillna(0.0).sum())
            cap_usd = float(county_rows["election_spend_capital_usd"].fillna(0.0).sum())
            tot_usd = float(county_rows["reported_amount_usd"].sum())
            sum_ok = bool(np.isclose(op_usd + cap_usd, tot_usd, rtol=1e-6, atol=0.05))
            cost_cls = "split_op_cap" if cap_usd > 0.0 else "operating"
            rows.append(
                {
                    "Year": int(yr),
                    "fiscal_year": int(yr),
                    "State_Abbr": "WA",
                    "county_fips_2022": str(fips),
                    "county_fips_2020": str(fips),
                    "county_name": cname,
                    "source_system": "wa_sao_fit",
                    "coa_scope_grade": "election_only",
                    "coa_purity": "election_only",
                    "authority_coverage_tier": "county_gov_full_authority",
                    "spend_basis": "actual_expenditure",
                    "cost_class": cost_cls,
                    "revenue_source": "county_general",
                    "election_spend_total_usd": tot_usd,
                    "election_spend_operating_usd": op_usd,
                    "election_spend_capital_usd": cap_usd,
                    "election_spend_debt_usd": float("nan"),
                    "unit_count_included": int(county_rows["jurisdiction_id"].nunique()),
                    "muni_twp_unit_count": 0,
                    "wa_muni_reimbursement_excluded_usd": muni_excl,
                    "population_est": None,
                    "sum_check_verified": sum_ok,
                    "is_headline_comparable": bool(tot_usd > 0.0),
                    "data_quality_flag": None if tot_usd > 0.0 else "zero_reported_election_spend",
                }
            )

    # 3. Virginia: 95 counties + 38 independent cities kept strictly separate.
    va_df = actuals_df[actuals_df["State_Abbr"] == "VA"].copy()
    if not va_df.empty:
        for row in va_df.itertuples(index=False):
            is_nf = bool(row.is_non_filer)
            f_status = clean_opt_str_scalar(getattr(row, "filing_status", None)) or "filed"
            is_unrep = f_status == "boe_unreported_or_bundled"
            tot_val = (
                float("nan")
                if (is_nf or is_unrep or pd.isna(row.reported_amount_usd))
                else float(row.reported_amount_usd)
            )
            dq_flag: str | None = None
            if is_nf:
                dq_flag = "non_filer_audit_missing"
            elif is_unrep:
                dq_flag = "boe_unreported_or_bundled"
            rows.append(
                {
                    "Year": int(row.Year),
                    "fiscal_year": int(row.fiscal_year),
                    "State_Abbr": "VA",
                    "county_fips_2022": str(row.county_fips_2022),
                    "county_fips_2020": str(row.county_fips_2020),
                    "county_name": str(row.jurisdiction_name),
                    "source_system": "va_apa_exhibit_c1",
                    "coa_scope_grade": "election_only",
                    "coa_purity": "election_only",
                    "authority_coverage_tier": "county_or_independent_city_full_authority",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "unsplit",
                    "revenue_source": "county_general",
                    "election_spend_total_usd": tot_val,
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": float("nan"),
                    "election_spend_debt_usd": float("nan"),
                    "unit_count_included": 1,
                    "muni_twp_unit_count": 0,
                    "wa_muni_reimbursement_excluded_usd": float("nan"),
                    "population_est": (
                        int(row.population_est) if pd.notna(row.population_est) else None
                    ),
                    "sum_check_verified": bool(not is_nf and not is_unrep and pd.notna(tot_val)),
                    "is_headline_comparable": bool(
                        not is_nf and not is_unrep and pd.notna(tot_val) and tot_val > 0.0
                    ),
                    "data_quality_flag": dq_flag,
                }
            )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), MI_WA_VA_COUNTY_ROLLUP_SCHEMA)
    out = (
        pd.DataFrame(rows)
        .sort_values(
            by=["State_Abbr", "Year", "county_fips_2022", "authority_coverage_tier"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    proj = project_allowlist_columns(out, MI_WA_VA_COUNTY_ROLLUP_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context="mi_wa_va_county_rollup")
    return apply_arrow_schema(proj, MI_WA_VA_COUNTY_ROLLUP_SCHEMA)


def _fetch_mi_f65_deterministic(
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    page_size: int = 2_000,
    max_pages: int = 100,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Deterministically paginate MI Form F-65 ``Account='262'`` ordered by ``UniqueID ASC``.

    ArcGIS FeatureServers without ``orderByFields`` exhibit page-boundary row drift under
    ``resultOffset`` pagination. Ordering by ``UniqueID ASC`` and reconciling against
    ``returnCountOnly=true`` guarantees 100% deterministic row capture across runs.
    """
    query_url = f"{MI_ARCGIS_LAYER_URL}/query"
    assert_tier_a_url_safe(query_url)
    own = client is None
    active = build_http_client(transport=transport) if own else client
    assert active is not None
    out_fields = (
        "UniqueID,LocalUnitID,Name,CityName,LocalUnitCd,CountyCd,LocalUnitType,Type,"
        "STATUS_NBR,FiscalYear,Fund,Account,Amount,FIPSCode"
    )
    try:
        cnt_resp = active.get(
            query_url,
            params={"where": MI_ELECTIONS_WHERE, "returnCountOnly": "true", "f": "json"},
            timeout=timeout,
        )
        cnt_resp.raise_for_status()
        cnt_payload = cnt_resp.json()
        expected_count = int(cnt_payload.get("count", -1)) if isinstance(cnt_payload, dict) else -1

        features: list[dict[str, Any]] = []
        offset = 0
        for _ in range(max_pages):
            resp = active.get(
                query_url,
                params={
                    "where": MI_ELECTIONS_WHERE,
                    "outFields": out_fields,
                    "orderByFields": "UniqueID ASC",
                    "returnGeometry": "false",
                    "f": "json",
                    "resultOffset": str(offset),
                    "resultRecordCount": str(page_size),
                },
                timeout=timeout,
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, dict) and "error" in payload:
                raise RuntimeError(f"MI ArcGIS error: {payload['error']}")
            batch = payload.get("features", []) if isinstance(payload, dict) else []
            features.extend(batch)
            exceeded = bool(payload.get("exceededTransferLimit", False))
            if not batch or (not exceeded and len(batch) < page_size):
                break
            offset += len(batch)
        else:
            raise RuntimeError(f"MI ArcGIS pagination exceeded max_pages={max_pages}")

        if expected_count >= 0 and len(features) != expected_count:
            raise RuntimeError(
                f"MI ArcGIS row count mismatch: expected {expected_count}, got {len(features)}."
            )
        return features
    finally:
        if own:
            active.close()


def _fetch_wa_county_mcag_lookup(
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, tuple[str, str]]:
    """Fetch WA SAO FIT active/all county MCAG -> (county_fips_2022, county_name) lookup."""
    assert_tier_a_url_safe(WA_FIT_COUNTIES_URL)
    own = client is None
    active = build_http_client(transport=transport) if own else client
    assert active is not None
    try:
        resp = active.get(WA_FIT_COUNTIES_URL, timeout=timeout)
        resp.raise_for_status()
        payload = resp.json()
        items = payload.get("value", payload) if isinstance(payload, dict) else payload
        lookup: dict[str, tuple[str, str]] = {}
        for item in items:
            mcag_raw = clean_opt_str_scalar(item.get("mcag"))
            cname = clean_opt_str_scalar(item.get("commonName")) or clean_opt_str_scalar(
                item.get("legalName")
            )
            if not mcag_raw or not cname:
                continue
            fips5 = map_wa_county_name_to_fips(cname)
            lookup[mcag_raw.zfill(4)] = (fips5, cname)
        return lookup
    finally:
        if own:
            active.close()


def _fetch_wa_available_years(
    *,
    min_year: int = DEFAULT_WA_MIN_YEAR,
    max_year: int = DEFAULT_WA_MAX_YEAR,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[int]:
    """Query WA SAO FIT GetFullExtractYears and bound to [min_year, max_year]."""
    assert_tier_a_url_safe(WA_FIT_YEARS_URL)
    own = client is None
    active = build_http_client(transport=transport) if own else client
    assert active is not None
    try:
        resp = active.get(WA_FIT_YEARS_URL, timeout=timeout)
        resp.raise_for_status()
        years = sorted(
            int(item["year"])
            for item in resp.json()
            if isinstance(item, Mapping) and "year" in item
        )
        return [y for y in years if min_year <= y <= max_year]
    finally:
        if own:
            active.close()


def build_mi_wa_va_coa(
    data_dir: Path | None = None,
    *,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    wa_years: Sequence[int] | None = None,
    va_years: Sequence[int] = (2023, 2024, 2025),
    include_mi: bool = True,
    include_wa: bool = True,
    include_va: bool = True,
    valid_county_fips: Collection[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
    shred_raw: bool = True,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7C,
) -> MiWaVaCoaBuildResult:
    """Harvest MI Form F-65, WA SAO FIT Schedule 1, and VA APA Exhibit C1 into Parquet + ODCS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    eff_out_dir.mkdir(parents=True, exist_ok=True)
    eff_raw_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)

    eff_transport = blocked_network_transport() if offline else transport
    frames: list[pd.DataFrame] = []
    source_urls: list[str] = []
    raw_shas: dict[str, str] = {}
    shredded: list[str] = []
    wa_done: list[int] = []
    va_done: list[int] = []
    wa_checkpoints: list[Path] = []

    # 1. Michigan Treasury Form F-65 Account='262' (ArcGIS FeatureServer).
    if include_mi:
        mi_query_url = f"{MI_ARCGIS_LAYER_URL}/query"
        assert_tier_a_url_safe(mi_query_url)
        source_urls.append(mi_query_url)
        mi_raw = eff_raw_dir / "mi_f65_account_262.json"
        if offline:
            if not mi_raw.is_file():
                raise FileNotFoundError(f"Offline mode: missing {mi_raw}")
            mi_feats = json.loads(mi_raw.read_text(encoding="utf-8"))
            raw_shas[mi_raw.name] = file_sha256(mi_raw)
        else:
            logger.info(
                "Fetching Michigan Form F-65 Account='262' via deterministic UniqueID pagination..."
            )
            mi_feats = _fetch_mi_f65_deterministic(
                transport=eff_transport,
                page_size=2_000,
                max_pages=100,
                timeout=timeout,
            )
            mi_df_raw_bytes = json.dumps(mi_feats, sort_keys=True).encode("utf-8")
            raw_shas[mi_raw.name] = sha256(mi_df_raw_bytes).hexdigest()
        mi_df = parse_mi_f65_features(mi_feats, source_url=mi_query_url)
        logger.info(f"Parsed MI Form F-65 Account 262: {len(mi_df)} unit-fund-year rows")
        frames.append(mi_df)

    # 2. Washington SAO FIT Schedule 1 (stream-and-shred ONE 43 MB .xlsx at a time).
    if include_wa:
        source_urls.append(WA_FIT_YEARS_URL)
        source_urls.append(WA_FIT_COUNTIES_URL)
        if offline:
            eff_wa_years = sorted(int(y) for y in (wa_years or ()))
            county_lookup: dict[str, tuple[str, str]] = {}
        else:
            county_lookup = _fetch_wa_county_mcag_lookup(transport=eff_transport, timeout=timeout)
            eff_wa_years = (
                sorted(int(y) for y in wa_years)
                if wa_years is not None
                else _fetch_wa_available_years(transport=eff_transport, timeout=timeout)
            )
        for yr in eff_wa_years:
            assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)
            wa_url = WA_FIT_FULL_EXTRACT_URL_TEMPLATE.format(year=yr)
            assert_tier_a_url_safe(wa_url)
            source_urls.append(wa_url)
            xlsx_name = f"wa_sao_fit_schedule1_{yr}.xlsx"
            ckpt_pq = eff_raw_dir / f".wa_fit_parsed_{yr}.parquet"
            ckpt_sha = eff_raw_dir / f".wa_fit_parsed_{yr}.sha256"
            if offline:
                wa_path = eff_raw_dir / xlsx_name
                if not wa_path.is_file():
                    raise FileNotFoundError(f"Offline mode: missing {wa_path}")
                raw_shas[xlsx_name] = file_sha256(wa_path)
                wa_yr_df = parse_wa_fit_workbook(
                    wa_path,
                    year=yr,
                    county_mcag_lookup=county_lookup,
                    source_url=wa_url,
                )
            elif ckpt_pq.is_file() and ckpt_sha.is_file() and transport is None:
                raw_shas[xlsx_name] = ckpt_sha.read_text(encoding="utf-8").strip()
                wa_yr_df = pd.read_parquet(ckpt_pq)
                wa_checkpoints.extend([ckpt_pq, ckpt_sha])
                logger.info(f"Reused parsed WA SAO FIT FY{yr} checkpoint: {len(wa_yr_df)} rows")
            else:
                tmp_path: Path | None = None
                try:
                    with tempfile.NamedTemporaryFile(
                        dir=eff_raw_dir,
                        prefix=f".wa_fit_{yr}_",
                        suffix=".xlsx",
                        delete=False,
                    ) as tf:
                        tmp_path = Path(tf.name)
                    with httpx.Client(
                        headers={"User-Agent": DEFAULT_USER_AGENT},
                        follow_redirects=True,
                        timeout=timeout,
                        transport=eff_transport,
                    ) as client:
                        logger.info(f"Streaming WA SAO FIT FY{yr} workbook ({wa_url})...")
                        with client.stream("GET", wa_url) as resp:
                            resp.raise_for_status()
                            with tmp_path.open("wb") as out_fh:
                                for chunk in resp.iter_bytes(65_536):
                                    out_fh.write(chunk)
                    sha_val = file_sha256(tmp_path)
                    raw_shas[xlsx_name] = sha_val
                    wa_yr_df = parse_wa_fit_workbook(
                        tmp_path,
                        year=yr,
                        county_mcag_lookup=county_lookup,
                        source_url=wa_url,
                    )
                    if transport is None:
                        write_parquet_atomic(wa_yr_df, ckpt_pq)
                        ckpt_sha.write_text(sha_val + "\n", encoding="utf-8")
                        wa_checkpoints.extend([ckpt_pq, ckpt_sha])
                    logger.info(f"Parsed WA SAO FIT FY{yr}: {len(wa_yr_df)} rows (514.40/514.90)")
                finally:
                    if tmp_path is not None and tmp_path.exists():
                        if shred_raw:
                            tmp_path.unlink(missing_ok=True)
                            shredded.append(xlsx_name)
                        else:
                            os.replace(tmp_path, eff_raw_dir / xlsx_name)
            if not wa_yr_df.empty:
                frames.append(wa_yr_df)
            wa_done.append(yr)

    # 3. Virginia APA Comparative Report Exhibit C1 (FY2023-FY2025).
    if include_va:
        for yr in sorted(int(y) for y in va_years):
            if yr not in VA_APA_URLS:
                raise ValueError(f"Unsupported VA APA year: {yr}")
            assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)
            va_url = VA_APA_URLS[yr]
            source_urls.append(va_url)
            va_name = f"va_apa_comparative_{yr}.xlsx"
            va_path = eff_raw_dir / va_name
            try:
                dl_path, sha = fetch_with_content_guard(
                    va_url,
                    va_path,
                    tier=CONNECTOR_TIER,
                    expected_kind="xlsx",
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"VA APA FY{yr}",
                )
                raw_shas[va_name] = sha
                va_yr_df = parse_va_apa_workbook(dl_path, year=yr, source_url=va_url)
                logger.info(f"Parsed VA APA FY{yr} Exhibit C1: {len(va_yr_df)} county/city rows")
                if not va_yr_df.empty:
                    frames.append(va_yr_df)
                va_done.append(yr)
            finally:
                if shred_raw and not offline and va_path.exists():
                    va_path.unlink(missing_ok=True)
                    shredded.append(va_name)

    actuals = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), MI_WA_VA_ACTUALS_SCHEMA)
    )
    if not actuals.empty:
        actuals = actuals.sort_values(
            by=[
                "State_Abbr",
                "Year",
                "county_fips_2022",
                "jurisdiction_id",
                "fund_name",
                "account_code",
                "expenditure_object_code",
            ],
            kind="mergesort",
        ).reset_index(drop=True)
        pk_cols = list(DATASET_SPECS["mi_wa_va_election_coa_actuals"].primary_key)
        if actuals.duplicated(subset=pk_cols, keep=False).any():
            raise ValueError("Duplicate primary key detected in mi_wa_va_election_coa_actuals.")

    actuals = apply_arrow_schema(
        project_allowlist_columns(actuals, MI_WA_VA_ACTUALS_ALLOWLIST, strict=True),
        MI_WA_VA_ACTUALS_SCHEMA,
    )
    validate_mi_wa_va_actuals(actuals, valid_county_fips=valid_county_fips)
    rollup = build_mi_wa_va_county_rollup(actuals)
    validate_mi_wa_va_county_rollup(rollup, valid_county_fips=valid_county_fips)

    state_actuals_counts = {
        str(k): int(v) for k, v in actuals["State_Abbr"].value_counts(dropna=True).items()
    }
    state_rollup_counts = {
        str(k): int(v) for k, v in rollup["State_Abbr"].value_counts(dropna=True).items()
    }
    mi_years = tuple(
        sorted(int(y) for y in actuals.loc[actuals["State_Abbr"] == "MI", "Year"].dropna().unique())
    )

    act_pq, act_rec = write_parquet_with_receipt(
        actuals,
        eff_out_dir / "mi_wa_va_election_coa_actuals.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "state_row_counts": state_actuals_counts,
            "mi_years": list(mi_years),
            "wa_years": wa_done,
            "va_years": va_done,
            "shredded_files": shredded,
        },
    )
    verify_parquet_receipt(act_pq)
    act_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(act_pq, DATASET_SPECS["mi_wa_va_election_coa_actuals"]),
        act_pq.with_suffix(".odcs.json"),
    )

    rol_pq, rol_rec = write_parquet_with_receipt(
        rollup,
        eff_out_dir / "mi_wa_va_county_rollup.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "state_rollup_counts": state_rollup_counts,
        },
    )
    verify_parquet_receipt(rol_pq)
    rol_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(rol_pq, LEGACY_MI_WA_VA_COUNTY_ROLLUP_SPEC),
        rol_pq.with_suffix(".odcs.json"),
    )
    if shred_raw:
        for ckpt in wa_checkpoints:
            ckpt.unlink(missing_ok=True)

    logger.success(
        f"Built MI/WA/VA COA actuals ({len(actuals)} rows) and county rollup ({len(rollup)} rows)."
    )
    return MiWaVaCoaBuildResult(
        paths=paths,
        actuals_parquet_path=act_pq,
        actuals_receipt_path=act_rec,
        actuals_odcs_path=act_odcs,
        rollup_parquet_path=rol_pq,
        rollup_receipt_path=rol_rec,
        rollup_odcs_path=rol_odcs,
        actuals_row_count=len(actuals),
        rollup_row_count=len(rollup),
        state_actuals_counts=state_actuals_counts,
        state_rollup_counts=state_rollup_counts,
        wa_years_processed=tuple(wa_done),
        va_years_processed=tuple(va_done),
        mi_years_observed=mi_years,
        raw_sha256=raw_shas,
        shredded_files=tuple(shredded),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Harvest MI Form F-65, WA SAO FIT Schedule 1, and VA APA Exhibit C1 actuals."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    parser.add_argument("--keep-raw", action="store_true")
    args = parser.parse_args(argv)
    build_mi_wa_va_coa(
        args.data_dir,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        offline=args.skip_downloads,
        shred_raw=not args.keep_raw,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_WA_MAX_YEAR",
    "DEFAULT_WA_MIN_YEAR",
    "ENTITY_GRAIN",
    "LEGACY_DATASET_SPECS",
    "LEGACY_MI_WA_VA_COUNTY_ROLLUP_SPEC",
    "MI_ARCGIS_LAYER_URL",
    "MI_COUNTY_NAME_TO_FIPS",
    "MI_ELECTIONS_WHERE",
    "MI_FIPS_TO_COUNTY_NAME",
    "MI_WA_VA_ACTUALS_ALLOWLIST",
    "MI_WA_VA_ACTUALS_SCHEMA",
    "MI_WA_VA_COUNTY_ROLLUP_ALLOWLIST",
    "MI_WA_VA_COUNTY_ROLLUP_SCHEMA",
    "SUBDIR",
    "VA_APA_URLS",
    "VA_COUNTY_NAME_TO_FIPS",
    "VA_INDEPENDENT_CITY_NAME_TO_FIPS",
    "WA_COUNTY_NAME_TO_FIPS",
    "WA_FIPS_TO_COUNTY_NAME",
    "WA_FIT_COUNTIES_URL",
    "WA_FIT_FULL_EXTRACT_URL_TEMPLATE",
    "WA_FIT_YEARS_URL",
    "MiWaVaCoaBuildResult",
    "build_mi_wa_va_coa",
    "build_mi_wa_va_county_rollup",
    "main",
    "map_mi_county_name_to_fips",
    "map_va_locality_to_fips",
    "map_wa_county_name_to_fips",
    "parse_mi_f65_features",
    "parse_va_apa_workbook",
    "parse_wa_fit_workbook",
    "validate_mi_wa_va_actuals",
    "validate_mi_wa_va_county_rollup",
]
