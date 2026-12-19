"""Tier A uniform-COA State Comptroller connector (WI DOR, CT OPM Socrata, NY OSC Open Book).

Ingests audited state-level local government finance disclosures from three live-verified,
zero-key government portals with strict Chart of Accounts (COA) scope grading:

1. **NY Office of the State Comptroller (NY OSC) ST-3 Bulk County Data**
   (``POST https://wwe1.osc.state.ny.us/localgov/findata/detailedzip.cfm``,
   ``radRebDebt=reb``, ``radSingleAllYear=scay``, ``selMuniClass=county``):
   - Extracts true election-only accounts ``A14501`` (Personal Services), ``A14504``
     (Contractual), and ``A14508`` (Employee Benefits) as ``cost_class="operating"`` plus
     ``A14502`` (Equipment and Capital Outlay) as ``cost_class="capital"`` across all 57
     upstate NY counties (excluding the 5 NYC boroughs consolidated under NYC Board of
     Elections), alongside ``A2215`` (Election Service Charges revenue) and total county
     expenditures.
   - Tagged ``coa_scope_grade="election_only"``, ``spend_basis="actual_expenditure"``.
2. **Wisconsin Department of Revenue (WI DOR) Uniform COA CMREB**
   (``CMREB2024.xlsx`` and ``cmreb2023.xlsx`` parsed via ``python-calamine``):
   - Covers all 72 Wisconsin counties plus cities, villages, and towns (~1,920 jurisdictions
     per year) mapped deterministically via ``eavs.fips.WI_COUNTY_NAME_TO_FIPS``.
   - Because published CMREB summary workbooks pool elections inside ``General Government``
     without a standalone election column, every WI DOR row is honestly tagged
     ``coa_scope_grade="general_admin_proxy"``, ``spend_basis="actual_expenditure"``,
     ``cost_class="unsplit"``.
3. **Connecticut OPM Municipal Fiscal Indicators / Uniform Chart of Accounts**
   (``data.ct.gov`` Socrata ``e2qt-k238`` UCOA 2020-2023 + ``ej6f-y2wf`` Individual Town Data
   2014-2023, plus optional ``sb4i-6vik`` 2019 MFI compatibility):
   - Maps all Connecticut municipalities to BOTH ``county_fips_2022`` (2022+ Planning Regions
     ``09110-09190``) and ``county_fips_2020`` / ``ct_town_fips`` via
     ``eavs.fips.load_ct_town_name_map`` + ``load_ct_planning_region_map``.
   - Because CT UCOA ``e2qt-k238`` pools Registrars of Voters inside Department ``4100``
     (``General Government``), CT rows are honestly tagged
     ``coa_scope_grade="general_admin_proxy"``, ``spend_basis="actual_expenditure"``,
     ``cost_class="operating"`` (separating ``4900 Capital Outlay`` and ``4899 Debt Service``).

Strict COA guardrails:
- Every row carries controlled enums for ``coa_scope_grade``, ``spend_basis``, ``cost_class``,
  and ``revenue_source``.
- ``election_spend_operating_usd`` and ``election_spend_capital_usd`` (bound to ODCS concepts
  ``election-spend-operating-usd`` and ``election-spend-capital-usd``) are populated ONLY for
  ``coa_scope_grade == "election_only"`` rows (leaving ``general_admin_proxy`` rows null so
  downstream joins never mix general government totals with election-only spending).
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping, Sequence
import csv
from dataclasses import dataclass
import io
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any
import zipfile

import httpx
from loguru import logger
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
    fetch_socrata_paginated,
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
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import (
    WI_COUNTY_NAME_TO_FIPS,
    load_ct_planning_region_map,
    load_ct_town_name_map,
)
from eavs.io import (
    apply_arrow_schema,
    apply_default_file_mode,
    clean_opt_str_scalar,
    file_sha256,
    write_text_atomic,
)

CONNECTOR_NAME: str = "finance_state_comptrollers"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/state_comptrollers"

WI_DOR_CMREB_URLS: dict[int, str] = {
    2023: "https://www.revenue.wi.gov/SLFReportscotvc/cmreb2023.xlsx",
    2024: "https://www.revenue.wi.gov/SLFReportscotvc/CMREB2024.xlsx",
}

CT_UCOA_ENDPOINT_URL: str = "https://data.ct.gov/resource/e2qt-k238.json"
CT_MFI_TOWNS_ENDPOINT_URL: str = "https://data.ct.gov/resource/ej6f-y2wf.json"
CT_MFI_2019_ENDPOINT_URL: str = "https://data.ct.gov/resource/sb4i-6vik.json"

NY_OSC_DETAILED_ZIP_URL: str = "https://wwe1.osc.state.ny.us/localgov/findata/detailedzip.cfm"
NY_OSC_COUNTY_POST_DATA: dict[str, str] = {
    "radRebDebt": "reb",
    "radSingleAllYear": "scay",
    "selMuniClass": "county",
}
DEFAULT_NY_MIN_YEAR: int = 2012
DEFAULT_NY_MAX_YEAR: int = 2026
DEFAULT_TIMEOUT_SECONDS: float = 90.0

VALID_COA_SCOPE_GRADES: frozenset[str] = frozenset(
    {"election_only", "clerk_elections_bundled", "general_admin_proxy"}
)
VALID_SPEND_BASES: frozenset[str] = frozenset({"actual_expenditure", "adopted_budget"})
VALID_COST_CLASSES: frozenset[str] = frozenset({"operating", "capital", "debt_service", "unsplit"})
VALID_REVENUE_SOURCES: frozenset[str] = frozenset(
    {"county_general", "state_reimbursement", "hava_federal", "private_grant", "unsplit"}
)

# Official 62 New York county FIPS codes (36001..36123), including St. Lawrence aliases
# and the 5 NYC counties (omitted from NY OSC ST-3 county bulk files).
NY_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALBANY": "36001",
    "ALLEGANY": "36003",
    "BRONX": "36005",
    "BROOME": "36007",
    "CATTARAUGUS": "36009",
    "CAYUGA": "36011",
    "CHAUTAUQUA": "36013",
    "CHEMUNG": "36015",
    "CHENANGO": "36017",
    "CLINTON": "36019",
    "COLUMBIA": "36021",
    "CORTLAND": "36023",
    "DELAWARE": "36025",
    "DUTCHESS": "36027",
    "ERIE": "36029",
    "ESSEX": "36031",
    "FRANKLIN": "36033",
    "FULTON": "36035",
    "GENESEE": "36037",
    "GREENE": "36039",
    "HAMILTON": "36041",
    "HERKIMER": "36043",
    "JEFFERSON": "36045",
    "KINGS": "36047",
    "LEWIS": "36049",
    "LIVINGSTON": "36051",
    "MADISON": "36053",
    "MONROE": "36055",
    "MONTGOMERY": "36057",
    "NASSAU": "36059",
    "NEW YORK": "36061",
    "NIAGARA": "36063",
    "ONEIDA": "36065",
    "ONONDAGA": "36067",
    "ONTARIO": "36069",
    "ORANGE": "36071",
    "ORLEANS": "36073",
    "OSWEGO": "36075",
    "OTSEGO": "36077",
    "PUTNAM": "36079",
    "QUEENS": "36081",
    "RENSSELAER": "36083",
    "RICHMOND": "36085",
    "ROCKLAND": "36087",
    "ST LAWRENCE": "36089",
    "ST. LAWRENCE": "36089",
    "SAINT LAWRENCE": "36089",
    "SARATOGA": "36091",
    "SCHENECTADY": "36093",
    "SCHOHARIE": "36095",
    "SCHUYLER": "36097",
    "SENECA": "36099",
    "STEUBEN": "36101",
    "SUFFOLK": "36103",
    "SULLIVAN": "36105",
    "TIOGA": "36107",
    "TOMPKINS": "36109",
    "ULSTER": "36111",
    "WARREN": "36113",
    "WASHINGTON": "36115",
    "WAYNE": "36117",
    "WESTCHESTER": "36119",
    "WYOMING": "36121",
    "YATES": "36123",
}

_WI_SHEET_TO_JTYPE: dict[str, str] = {
    "counties": "county",
    "cities": "city",
    "villages": "village",
    "towns": "town",
}
_NY_OPERATING_ELECTION_CODES: frozenset[str] = frozenset({"A14501", "A14504", "A14508"})
_NY_CAPITAL_ELECTION_CODES: frozenset[str] = frozenset({"A14502"})
_NY_REVENUE_ELECTION_CODES: frozenset[str] = frozenset({"A2215"})
_NY_COUNTY_PREFIX_RE = re.compile(r"^COUNTY\s+OF\s+", re.IGNORECASE)
_NY_COUNTY_SUFFIX_RE = re.compile(r"\s+COUNTY$", re.IGNORECASE)
_CT_TOWN_SUFFIX_RE = re.compile(r"\s+(?:TOWN|CITY|BOROUGH)$", re.IGNORECASE)
_ZIP_MAGIC: bytes = b"PK\x03\x04"

STATE_COMPTROLLER_ELECTIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("source_portal", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("ct_town_fips", pa.string()),
    ("jurisdiction_id", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("jurisdiction_type", pa.string()),
    ("account_code", pa.string()),
    ("account_description", pa.string()),
    ("coa_scope_grade", pa.string()),
    ("spend_basis", pa.string()),
    ("cost_class", pa.string()),
    ("revenue_source", pa.string()),
    ("reported_amount_usd", pa.float64()),
    ("election_spend_operating_usd", pa.float64()),
    ("election_spend_capital_usd", pa.float64()),
    ("election_service_revenue_usd", pa.float64()),
    ("total_jurisdiction_expenditure_usd", pa.float64()),
    ("debt_service_usd", pa.float64()),
    ("population_est", pa.int64()),
    ("source_url", pa.string()),
)

STATE_COMPTROLLER_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in STATE_COMPTROLLER_ELECTIONS_SCHEMA
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "state_comptroller_elections": DatasetSpec(
        dataset_id="finance_state_comptroller_elections",
        table_name="state_comptroller_elections",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=(
            "Year",
            "State_Abbr",
            "source_portal",
            "jurisdiction_id",
            "account_code",
            "cost_class",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County-level foreign key to single-PK dim_county_2022 (including CT 2022+ "
                    "Planning Regions 09110-09190 alongside ct_town_fips and county_fips_2020)."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "NY OSC ST-3 county rows (A14501/A14504/A14508 operating, A14502 capital) are "
            "graded coa_scope_grade='election_only' across 57 upstate NY counties; the 5 NYC "
            "boroughs are consolidated under NYC Board of Elections and omitted from NY OSC.",
            "WI DOR CMREB (2023-2024) and CT OPM UCOA/MFI (2020-2023) published summaries pool "
            "election administration inside General Government and are explicitly graded "
            "coa_scope_grade='general_admin_proxy' with election_spend_operating_usd and "
            "election_spend_capital_usd left null.",
            "Never pool general_admin_proxy rows with election_only rows in headline rankings.",
            "BI aggregation guard (NY OSC): operating and capital rows for the same "
            "(Year, county_fips_2022) share total_jurisdiction_expenditure_usd and "
            "debt_service_usd; filter to a single cost_class or deduplicate by "
            "(Year, county_fips_2022) before summing county-wide totals.",
            "BI aggregation guard (WI DOR): WI CMREB contains both 72 county rows "
            "(jurisdiction_type='county') and ~1,849 nested municipal rows "
            "(jurisdiction_type in {'city','village','town'}); filter by jurisdiction_type "
            "before summing population_est or statewide expenditures to avoid double-counting.",
        ),
        description=(
            "Uniform Chart of Accounts (COA) state comptroller local government election and "
            "general government finance disclosures across NY OSC, WI DOR, and CT OPM."
        ),
        physical_name="state_comptroller_elections.parquet",
        tags=("finance", "state_comptrollers", "wi_dor", "ct_opm", "ny_osc"),
    ),
}


@dataclass(frozen=True)
class StateComptrollerBuildResult:
    """Outputs and verification receipts produced by `build_state_comptrollers`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    row_count: int
    portal_row_counts: dict[str, int]
    raw_sha256: dict[str, str]
    shredded_files: tuple[str, ...]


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


def _norm_header(raw: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(raw or "").strip().lower()).strip("_")


def map_ny_county_name_to_fips(name: object) -> str:
    """Map a New York county name to its 5-digit Census FIPS (`36001`-`36123`), fail closed."""
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null NY county name: {name!r}")
    norm = re.sub(r"\s+", " ", cleaned).strip()
    norm = _NY_COUNTY_PREFIX_RE.sub("", norm).strip()
    norm = _NY_COUNTY_SUFFIX_RE.sub("", norm).strip()
    key = norm.upper()
    fips = NY_COUNTY_NAME_TO_FIPS.get(key)
    if fips is None:
        raise ValueError(f"Unmatched NY county name: {name!r} (normalized={key!r})")
    return fips


def parse_wi_cmreb_workbook(
    xlsx_path: Path,
    *,
    year: int,
    source_url: str = "",
) -> pd.DataFrame:
    """Parse one WI DOR CMREB Excel workbook via `python-calamine` (72 counties + munis)."""
    target = Path(xlsx_path)
    eff_url = source_url or WI_DOR_CMREB_URLS.get(int(year), target.name)
    wb = python_calamine.CalamineWorkbook.from_path(str(target))
    records: list[dict[str, Any]] = []
    unmatched_counties: set[str] = set()

    for sheet_name in wb.sheet_names:
        jtype = _WI_SHEET_TO_JTYPE.get(sheet_name.strip().lower())
        if jtype is None:
            continue
        rows = wb.get_sheet_by_name(sheet_name).to_python()
        if not rows or len(rows) < 2:
            continue

        header_idx = {_norm_header(col): idx for idx, col in enumerate(rows[0])}
        required_cols = ("countyname", "municipality", "general_government")
        missing = [c for c in required_cols if c not in header_idx]
        if missing:
            raise ValueError(
                f"WI CMREB workbook {target.name} sheet {sheet_name!r} missing columns: {missing}"
            )

        idx_cc = header_idx.get("countycode")
        idx_mc = header_idx.get("municode")
        idx_mt = header_idx.get("munitypecode")
        idx_cname = header_idx["countyname"]
        idx_muni = header_idx["municipality"]
        idx_pop = header_idx.get("population")
        idx_gg = header_idx["general_government"]
        idx_sub_exp = header_idx.get("sub_total_expenditure")
        idx_tot_exp = header_idx.get("total_expenditures_and_other_financing_uses")
        idx_debt = header_idx.get("total_debt_service")

        for row in rows[1:]:
            if not row or len(row) <= idx_gg:
                continue
            cname_raw = clean_opt_str_scalar(row[idx_cname])
            muni_raw = clean_opt_str_scalar(row[idx_muni])
            if cname_raw is None:
                continue
            cname_up = " ".join(cname_raw.upper().split())
            if cname_up in {"TOTAL", "STATE TOTAL", "STATEWIDE"}:
                continue

            fips5 = WI_COUNTY_NAME_TO_FIPS.get(cname_up)
            if fips5 is None:
                unmatched_counties.add(cname_up)
                continue

            cc_str = (
                str(_parse_opt_int(row[idx_cc]) if idx_cc is not None else "").zfill(2)
                if idx_cc is not None and row[idx_cc] not in (None, "")
                else fips5[2:]
            )
            mc_int = _parse_opt_int(row[idx_mc]) if idx_mc is not None else None
            mc_str = str(mc_int).zfill(3) if mc_int is not None else "000"
            mt_str = (
                (clean_opt_str_scalar(row[idx_mt]) or jtype[0]).upper()
                if idx_mt is not None
                else jtype[0].upper()
            )
            jid = f"WI-{cc_str}-{mc_str}-{mt_str}"

            gen_gov = _parse_float(row[idx_gg])
            tot_exp = _parse_float(row[idx_sub_exp]) if idx_sub_exp is not None else float("nan")
            if pd.isna(tot_exp) and idx_tot_exp is not None:
                tot_exp = _parse_float(row[idx_tot_exp])
            debt_svc = _parse_float(row[idx_debt]) if idx_debt is not None else float("nan")
            pop_val = _parse_opt_int(row[idx_pop]) if idx_pop is not None else None

            jname = muni_raw or cname_raw
            if jtype == "county" and not jname.upper().endswith("COUNTY"):
                jname = f"{jname} County"

            records.append(
                {
                    "Year": int(year),
                    "State_Abbr": "WI",
                    "source_portal": "wi_dor_cmreb",
                    "county_fips_2022": fips5,
                    "county_fips_2020": fips5,
                    "ct_town_fips": None,
                    "jurisdiction_id": jid,
                    "jurisdiction_name": jname,
                    "jurisdiction_type": jtype,
                    "account_code": "WI_CMREB_GEN_GOV",
                    "account_description": (
                        "General Government (includes Elections/Clerk; CMREB summary)"
                    ),
                    "coa_scope_grade": "general_admin_proxy",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "unsplit",
                    "revenue_source": "unsplit",
                    "reported_amount_usd": gen_gov,
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": float("nan"),
                    "election_service_revenue_usd": float("nan"),
                    "total_jurisdiction_expenditure_usd": tot_exp,
                    "debt_service_usd": debt_svc,
                    "population_est": pop_val,
                    "source_url": eff_url,
                }
            )

    if unmatched_counties:
        raise ValueError(
            f"WI CMREB {year} contained unmatched WI county name(s): {sorted(unmatched_counties)}"
        )
    if not records:
        return apply_arrow_schema(pd.DataFrame(), STATE_COMPTROLLER_ELECTIONS_SCHEMA)

    df = pd.DataFrame(records)
    # Upstream WI DOR workbooks (e.g., cmreb2023.xlsx Village of Waldo and Town of Stettin)
    # occasionally emit exact duplicate rows. Deduplicate ONLY identical rows; fail closed on
    # conflicting dollar/population values for the same jurisdiction_id.
    key_cols = ["Year", "jurisdiction_id"]
    dup_mask = df.duplicated(subset=key_cols, keep=False)
    if dup_mask.any():
        value_cols = [
            "jurisdiction_name",
            "reported_amount_usd",
            "total_jurisdiction_expenditure_usd",
            "debt_service_usd",
            "population_est",
        ]
        exact_dedup = df.drop_duplicates(subset=[*key_cols, *value_cols], keep="first")
        remaining_dups = exact_dedup.duplicated(subset=key_cols, keep=False)
        if remaining_dups.any():
            conflicts = (
                exact_dedup.loc[remaining_dups, [*key_cols, "reported_amount_usd"]]
                .head(5)
                .to_dict("records")
            )
            raise ValueError(
                f"WI CMREB {year} has conflicting duplicate jurisdiction_id row(s): {conflicts}"
            )
        n_dropped = len(df) - len(exact_dedup)
        logger.warning(
            f"Deduplicated {n_dropped} exact upstream duplicate row(s) in WI CMREB {year}."
        )
        df = exact_dedup.reset_index(drop=True)

    projected = project_allowlist_columns(df, STATE_COMPTROLLER_ALLOWLIST, strict=True)
    return apply_arrow_schema(projected, STATE_COMPTROLLER_ELECTIONS_SCHEMA)


def _build_ct_stem_map() -> dict[str, str]:
    raw_map = load_ct_town_name_map()
    out: dict[str, str] = {}
    for town_key, cousub in raw_map.items():
        out[town_key] = cousub
        stem = _CT_TOWN_SUFFIX_RE.sub("", town_key).strip().upper()
        if stem:
            out[stem] = cousub
    return out


def parse_ct_ucoa_rows(
    ucoa_rows: Sequence[Mapping[str, Any]],
    *,
    mfi_town_rows: Sequence[Mapping[str, Any]] = (),
    source_url: str = CT_UCOA_ENDPOINT_URL,
) -> pd.DataFrame:
    """Normalize CT OPM Uniform Chart of Accounts (`e2qt-k238`) + optional MFI population rows."""
    if not ucoa_rows:
        return apply_arrow_schema(pd.DataFrame(), STATE_COMPTROLLER_ELECTIONS_SCHEMA)

    ct_stem_map = _build_ct_stem_map()
    ct_pr_map = load_ct_planning_region_map()

    # Optional population lookup keyed by (year, normalized_town_stem) from ej6f-y2wf / sb4i-6vik
    pop_lookup: dict[tuple[int, str], int] = {}
    for mrow in mfi_town_rows:
        fy_raw = clean_opt_str_scalar(mrow.get("fiscal_year_end")) or clean_opt_str_scalar(
            mrow.get("year")
        )
        tname = clean_opt_str_scalar(mrow.get("town")) or clean_opt_str_scalar(
            mrow.get("entity_name")
        )
        pop_val = _parse_opt_int(
            mrow.get("population_state_dept_of_public_health")
            if mrow.get("population_state_dept_of_public_health") is not None
            else mrow.get("population")
        )
        if fy_raw and tname and pop_val is not None:
            stem = _CT_TOWN_SUFFIX_RE.sub("", tname).strip().upper()
            pop_lookup[(int(float(fy_raw)), stem)] = pop_val

    # Group UCOA rows by (year, municipality_key) to combine dept 4100 (General Gov),
    # 4899 (Debt Service), and 51 (Total Expenditures) cleanly.
    grouped: dict[tuple[int, str], dict[str, Any]] = {}
    for row in ucoa_rows:
        yr_raw = clean_opt_str_scalar(row.get("year"))
        ename = clean_opt_str_scalar(row.get("entity_name"))
        dept = clean_opt_str_scalar(row.get("department_code")) or ""
        func = clean_opt_str_scalar(row.get("function_code")) or ""
        if yr_raw is None or ename is None:
            continue
        yr = int(float(yr_raw))
        geoid_raw = clean_opt_str_scalar(row.get("municipality_fips_geoid")) or ""
        geoid_digits = re.sub(r"\D", "", geoid_raw)
        geoid_10 = geoid_digits.zfill(10) if len(geoid_digits) in {9, 10} else ""

        stem = _CT_TOWN_SUFFIX_RE.sub("", ename).strip().upper()
        legacy_cousub = ct_stem_map.get(stem)
        fips_2020 = legacy_cousub[:5] if legacy_cousub and len(legacy_cousub) == 10 else None
        fips_2022 = (
            geoid_10[:5]
            if len(geoid_10) == 10 and geoid_10.startswith("091")
            else (ct_pr_map.get(legacy_cousub) if legacy_cousub else None)
        )
        if fips_2022 is None and fips_2020 is None:
            continue

        jid = geoid_10 or legacy_cousub or f"CT-{stem}"
        key = (yr, jid)
        entry = grouped.get(key)
        if entry is None:
            entry = {
                "Year": yr,
                "jurisdiction_id": jid,
                "jurisdiction_name": ename.strip(),
                "stem": stem,
                "county_fips_2022": fips_2022,
                "county_fips_2020": fips_2020,
                "ct_town_fips": legacy_cousub,
                "gen_gov_usd": float("nan"),
                "total_exp_usd": float("nan"),
                "debt_svc_usd": float("nan"),
            }
            grouped[key] = entry

        tot_val = _parse_float(row.get("total"))
        if dept == "4100" or (func == "41" and dept == "41" and pd.isna(entry["gen_gov_usd"])):
            entry["gen_gov_usd"] = tot_val
        elif dept == "51" or func == "51":
            entry["total_exp_usd"] = tot_val
        elif dept in {"4899", "48"} or func == "48":
            entry["debt_svc_usd"] = tot_val

    records: list[dict[str, Any]] = []
    for entry in grouped.values():
        if pd.isna(entry["gen_gov_usd"]):
            continue
        records.append(
            {
                "Year": entry["Year"],
                "State_Abbr": "CT",
                "source_portal": "ct_opm_ucoa",
                "county_fips_2022": entry["county_fips_2022"],
                "county_fips_2020": entry["county_fips_2020"],
                "ct_town_fips": entry["ct_town_fips"],
                "jurisdiction_id": entry["jurisdiction_id"],
                "jurisdiction_name": entry["jurisdiction_name"],
                "jurisdiction_type": "town",
                "account_code": "CT_UCOA_4100",
                "account_description": (
                    "General Government Operating (includes Registrars of Voters / Elections)"
                ),
                "coa_scope_grade": "general_admin_proxy",
                "spend_basis": "actual_expenditure",
                "cost_class": "operating",
                "revenue_source": "unsplit",
                "reported_amount_usd": entry["gen_gov_usd"],
                "election_spend_operating_usd": float("nan"),
                "election_spend_capital_usd": float("nan"),
                "election_service_revenue_usd": float("nan"),
                "total_jurisdiction_expenditure_usd": entry["total_exp_usd"],
                "debt_service_usd": entry["debt_svc_usd"],
                "population_est": pop_lookup.get((entry["Year"], entry["stem"])),
                "source_url": source_url,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), STATE_COMPTROLLER_ELECTIONS_SCHEMA)
    df = pd.DataFrame(records)
    projected = project_allowlist_columns(df, STATE_COMPTROLLER_ALLOWLIST, strict=True)
    return apply_arrow_schema(projected, STATE_COMPTROLLER_ELECTIONS_SCHEMA)


def _is_ny_expenditure_row(row: Mapping[str, Any]) -> bool:
    sec = (
        clean_opt_str_scalar(row.get("ACCOUNT_CODE_SECTION"))
        or clean_opt_str_scalar(row.get("FINANCIAL_STATEMENT_SEGMENT"))
        or ""
    ).upper()
    return sec.startswith("EXPENDITURE")


def parse_ny_osc_county_csv_lines(
    reader: Iterable[Mapping[str, Any]],
    *,
    min_year: int = DEFAULT_NY_MIN_YEAR,
    max_year: int = DEFAULT_NY_MAX_YEAR,
    source_url: str = NY_OSC_DETAILED_ZIP_URL,
) -> pd.DataFrame:
    """Parse NY OSC ST-3 County CSV rows into `election_only` operating & capital rows."""
    buckets: dict[tuple[int, str], dict[str, Any]] = {}
    unmatched_counties: set[str] = set()

    for row in reader:
        yr_raw = clean_opt_str_scalar(row.get("CALENDAR_YEAR"))
        if yr_raw is None:
            continue
        try:
            yr = int(float(yr_raw))
        except ValueError:
            continue
        if yr < min_year or yr > max_year:
            continue

        county_raw = clean_opt_str_scalar(row.get("COUNTY")) or clean_opt_str_scalar(
            row.get("ENTITY_NAME")
        )
        if county_raw is None:
            continue
        try:
            fips5 = map_ny_county_name_to_fips(county_raw)
        except ValueError:
            unmatched_counties.add(county_raw)
            continue

        muni_code = clean_opt_str_scalar(row.get("MUNICIPAL_CODE")) or fips5
        entity_name = clean_opt_str_scalar(row.get("ENTITY_NAME")) or f"County of {county_raw}"
        ac = (clean_opt_str_scalar(row.get("ACCOUNT_CODE")) or "").upper()
        amt = _parse_float(row.get("AMOUNT"))
        if pd.isna(amt):
            continue

        key = (yr, fips5)
        b = buckets.get(key)
        if b is None:
            b = {
                "Year": yr,
                "county_fips": fips5,
                "jurisdiction_id": muni_code,
                "jurisdiction_name": entity_name,
                "oper_usd": 0.0,
                "oper_seen": False,
                "cap_usd": 0.0,
                "cap_seen": False,
                "rev_usd": 0.0,
                "rev_seen": False,
                "total_exp_usd": 0.0,
                "debt_svc_usd": 0.0,
            }
            buckets[key] = b

        if _is_ny_expenditure_row(row):
            b["total_exp_usd"] += amt
            if ac.startswith("A97") or "DEBT" in (
                (clean_opt_str_scalar(row.get("LEVEL_1_CATEGORY")) or "").upper()
            ):
                b["debt_svc_usd"] += amt

        if ac in _NY_OPERATING_ELECTION_CODES:
            b["oper_usd"] += amt
            b["oper_seen"] = True
        elif ac in _NY_CAPITAL_ELECTION_CODES:
            b["cap_usd"] += amt
            b["cap_seen"] = True
        elif ac in _NY_REVENUE_ELECTION_CODES:
            b["rev_usd"] += amt
            b["rev_seen"] = True

    if unmatched_counties:
        raise ValueError(
            f"NY OSC county CSV contained unmatched NY county name(s): {sorted(unmatched_counties)}"
        )

    records: list[dict[str, Any]] = []
    for b in buckets.values():
        rev_val = b["rev_usd"] if b["rev_seen"] else float("nan")
        if b["oper_seen"]:
            records.append(
                {
                    "Year": b["Year"],
                    "State_Abbr": "NY",
                    "source_portal": "ny_osc_st3",
                    "county_fips_2022": b["county_fips"],
                    "county_fips_2020": b["county_fips"],
                    "ct_town_fips": None,
                    "jurisdiction_id": b["jurisdiction_id"],
                    "jurisdiction_name": b["jurisdiction_name"],
                    "jurisdiction_type": "county",
                    "account_code": "A1450_OPERATING",
                    "account_description": (
                        "Elections Operating (A14501 Pers Serv + A14504 Contractual + "
                        "A14508 Employee Benefits)"
                    ),
                    "coa_scope_grade": "election_only",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "operating",
                    "revenue_source": "county_general",
                    "reported_amount_usd": b["oper_usd"],
                    "election_spend_operating_usd": b["oper_usd"],
                    "election_spend_capital_usd": float("nan"),
                    "election_service_revenue_usd": rev_val,
                    "total_jurisdiction_expenditure_usd": b["total_exp_usd"],
                    "debt_service_usd": b["debt_svc_usd"],
                    "population_est": None,
                    "source_url": source_url,
                }
            )
        if b["cap_seen"]:
            records.append(
                {
                    "Year": b["Year"],
                    "State_Abbr": "NY",
                    "source_portal": "ny_osc_st3",
                    "county_fips_2022": b["county_fips"],
                    "county_fips_2020": b["county_fips"],
                    "ct_town_fips": None,
                    "jurisdiction_id": b["jurisdiction_id"],
                    "jurisdiction_name": b["jurisdiction_name"],
                    "jurisdiction_type": "county",
                    "account_code": "A1450_CAPITAL",
                    "account_description": "Elections Equipment and Capital Outlay (A14502)",
                    "coa_scope_grade": "election_only",
                    "spend_basis": "actual_expenditure",
                    "cost_class": "capital",
                    "revenue_source": "county_general",
                    "reported_amount_usd": b["cap_usd"],
                    "election_spend_operating_usd": float("nan"),
                    "election_spend_capital_usd": b["cap_usd"],
                    "election_service_revenue_usd": float("nan"),
                    "total_jurisdiction_expenditure_usd": b["total_exp_usd"],
                    "debt_service_usd": b["debt_svc_usd"],
                    "population_est": None,
                    "source_url": source_url,
                }
            )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), STATE_COMPTROLLER_ELECTIONS_SCHEMA)
    df = pd.DataFrame(records)
    projected = project_allowlist_columns(df, STATE_COMPTROLLER_ALLOWLIST, strict=True)
    return apply_arrow_schema(projected, STATE_COMPTROLLER_ELECTIONS_SCHEMA)


def parse_ny_osc_county_zip(
    zip_path: Path,
    *,
    min_year: int = DEFAULT_NY_MIN_YEAR,
    max_year: int = DEFAULT_NY_MAX_YEAR,
    source_url: str = NY_OSC_DETAILED_ZIP_URL,
) -> pd.DataFrame:
    """Parse all matching `{YYYY}_County.csv` files inside a NY OSC bulk ST-3 ZIP."""
    frames: list[pd.DataFrame] = []
    with zipfile.ZipFile(Path(zip_path), "r") as zf:
        for name in sorted(zf.namelist()):
            if name.endswith("/") or not name.lower().endswith(".csv"):
                continue
            m = re.match(r"^(\d{4})_county\.csv$", Path(name).name.lower())
            if m is not None:
                file_yr = int(m.group(1))
                if file_yr < min_year or file_yr > max_year:
                    continue
            with zf.open(name) as fh:
                reader = csv.DictReader(io.TextIOWrapper(fh, encoding="latin-1", newline=""))
                frame = parse_ny_osc_county_csv_lines(
                    reader,
                    min_year=min_year,
                    max_year=max_year,
                    source_url=source_url,
                )
                if not frame.empty:
                    frames.append(frame)

    if not frames:
        return apply_arrow_schema(pd.DataFrame(), STATE_COMPTROLLER_ELECTIONS_SCHEMA)
    combined = pd.concat(frames, ignore_index=True)
    return apply_arrow_schema(combined, STATE_COMPTROLLER_ELECTIONS_SCHEMA)


def _fetch_ny_osc_county_zip(
    dest: Path,
    *,
    url: str = NY_OSC_DETAILED_ZIP_URL,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
) -> tuple[Path, str]:
    """Download NY OSC county ST-3 ZIP atomically via official form POST (zero WAF bypass)."""
    assert_tier_a_url_safe(url)
    target = Path(dest)
    if target.is_file() and target.stat().st_size > 0:
        with target.open("rb") as fh:
            if not fh.read(4).startswith(_ZIP_MAGIC):
                raise ValueError(f"Cached NY OSC file is not a valid ZIP archive: {target}")
        return target, file_sha256(target)
    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached NY OSC ZIP {target}."
        )

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT},
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        ) as client:
            logger.info(f"Fetching NY OSC bulk county ST-3 ZIP -> {target}")
            with client.stream("POST", url, data=NY_OSC_COUNTY_POST_DATA, timeout=timeout) as resp:
                resp.raise_for_status()
                with tempfile.NamedTemporaryFile(
                    dir=target.parent,
                    prefix=f".{target.name}.",
                    suffix=".tmp",
                    delete=False,
                ) as tmp_file:
                    tmp_path = Path(tmp_file.name)
                    for chunk in resp.iter_bytes():
                        tmp_file.write(chunk)
        assert tmp_path is not None
        with tmp_path.open("rb") as fh:
            head = fh.read(4)
        if not head.startswith(_ZIP_MAGIC):
            raise ValueError(
                f"NY OSC POST did not return a ZIP archive (got header {head!r}); refusing to save."
            )
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, file_sha256(target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def _validate_controlled_enums(df: pd.DataFrame) -> None:
    if df.empty:
        return
    checks = (
        ("coa_scope_grade", VALID_COA_SCOPE_GRADES),
        ("spend_basis", VALID_SPEND_BASES),
        ("cost_class", VALID_COST_CLASSES),
        ("revenue_source", VALID_REVENUE_SOURCES),
    )
    for col, allowed in checks:
        seen = set(df[col].dropna().astype(str).tolist())
        bad = sorted(seen - allowed)
        if bad:
            raise ValueError(f"Invalid value(s) in {col!r}: {bad} (allowed={sorted(allowed)})")
    # Strict guardrail: non-election_only rows MUST NOT populate election_spend_*_usd.
    proxy_mask = df["coa_scope_grade"] != "election_only"
    if proxy_mask.any():
        if df.loc[proxy_mask, "election_spend_operating_usd"].notna().any():
            raise ValueError(
                "COA scope violation: general_admin_proxy/bundled row populated "
                "election_spend_operating_usd."
            )
        if df.loc[proxy_mask, "election_spend_capital_usd"].notna().any():
            raise ValueError(
                "COA scope violation: general_admin_proxy/bundled row populated "
                "election_spend_capital_usd."
            )


def build_state_comptrollers(
    data_dir: Path | None = None,
    *,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    include_wi: bool = True,
    include_ct: bool = True,
    include_ny: bool = True,
    wi_urls: Mapping[int, str] | None = None,
    ny_min_year: int = DEFAULT_NY_MIN_YEAR,
    ny_max_year: int = DEFAULT_NY_MAX_YEAR,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
    shred_raw_files: bool = False,
) -> StateComptrollerBuildResult:
    """Ingest WI DOR, CT OPM UCOA/MFI, and NY OSC ST-3 into one harmonized Parquet."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    assert_disk_headroom(eff_out_dir)

    eff_transport = blocked_network_transport() if offline else transport
    frames: list[pd.DataFrame] = []
    source_urls: list[str] = []
    raw_shas: dict[str, str] = {}
    raw_paths: list[Path] = []
    portal_counts: dict[str, int] = {}

    if include_wi:
        active_wi_urls = dict(WI_DOR_CMREB_URLS if wi_urls is None else wi_urls)
        wi_frames: list[pd.DataFrame] = []
        for yr, url in sorted(active_wi_urls.items()):
            assert_tier_a_url_safe(url)
            source_urls.append(url)
            fname = Path(url).name or f"wi_cmreb_{yr}.xlsx"
            xlsx_path, sha = fetch_with_content_guard(
                url,
                eff_raw_dir / fname,
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                transport=eff_transport,
                timeout=timeout,
                offline=offline,
                label=f"WI DOR CMREB {yr}",
            )
            raw_shas[fname] = sha
            raw_paths.append(xlsx_path)
            wi_frames.append(parse_wi_cmreb_workbook(xlsx_path, year=yr, source_url=url))
        if wi_frames:
            wi_df = pd.concat(wi_frames, ignore_index=True)
            frames.append(wi_df)
            portal_counts["wi_dor_cmreb"] = len(wi_df)

    if include_ct:
        assert_tier_a_url_safe(CT_UCOA_ENDPOINT_URL)
        assert_tier_a_url_safe(CT_MFI_TOWNS_ENDPOINT_URL)
        source_urls.extend([CT_UCOA_ENDPOINT_URL, CT_MFI_TOWNS_ENDPOINT_URL])
        ucoa_raw_path = eff_raw_dir / "ct_opm_ucoa_e2qt_k238.json"
        mfi_raw_path = eff_raw_dir / "ct_opm_mfi_ej6f_y2wf.json"

        if offline:
            if not ucoa_raw_path.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {ucoa_raw_path}."
                )
            ucoa_rows = json.loads(ucoa_raw_path.read_text(encoding="utf-8"))
            mfi_rows = (
                json.loads(mfi_raw_path.read_text(encoding="utf-8"))
                if mfi_raw_path.is_file()
                else []
            )
        elif ucoa_raw_path.is_file() and mfi_raw_path.is_file() and transport is None:
            ucoa_rows = json.loads(ucoa_raw_path.read_text(encoding="utf-8"))
            mfi_rows = json.loads(mfi_raw_path.read_text(encoding="utf-8"))
        else:
            ucoa_rows = fetch_socrata_paginated(
                CT_UCOA_ENDPOINT_URL,
                transport=eff_transport,
                params={
                    "$where": "function_code in ('41','48','51')",
                    "$order": ":id",
                },
                timeout=timeout,
            )
            write_text_atomic(json.dumps(ucoa_rows, indent=2, sort_keys=True) + "\n", ucoa_raw_path)
            mfi_rows = fetch_socrata_paginated(
                CT_MFI_TOWNS_ENDPOINT_URL,
                transport=eff_transport,
                params={
                    "$select": "town,fiscal_year_end,population_state_dept_of_public_health",
                    "$order": ":id",
                },
                timeout=timeout,
            )
            write_text_atomic(json.dumps(mfi_rows, indent=2, sort_keys=True) + "\n", mfi_raw_path)

        raw_shas[ucoa_raw_path.name] = file_sha256(ucoa_raw_path)
        raw_paths.append(ucoa_raw_path)
        if mfi_raw_path.is_file():
            raw_shas[mfi_raw_path.name] = file_sha256(mfi_raw_path)
            raw_paths.append(mfi_raw_path)
        ct_df = parse_ct_ucoa_rows(
            ucoa_rows, mfi_town_rows=mfi_rows, source_url=CT_UCOA_ENDPOINT_URL
        )
        frames.append(ct_df)
        portal_counts["ct_opm_ucoa"] = len(ct_df)

    if include_ny:
        source_urls.append(NY_OSC_DETAILED_ZIP_URL)
        ny_zip_path, ny_sha = _fetch_ny_osc_county_zip(
            eff_raw_dir / "ny_osc_county_st3_all_years.zip",
            transport=eff_transport,
            timeout=timeout,
            offline=offline,
        )
        raw_shas[ny_zip_path.name] = ny_sha
        raw_paths.append(ny_zip_path)
        ny_df = parse_ny_osc_county_zip(
            ny_zip_path,
            min_year=ny_min_year,
            max_year=ny_max_year,
            source_url=NY_OSC_DETAILED_ZIP_URL,
        )
        frames.append(ny_df)
        portal_counts["ny_osc_st3"] = len(ny_df)

    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), STATE_COMPTROLLER_ELECTIONS_SCHEMA)
    )
    pk_cols = [
        "Year",
        "State_Abbr",
        "source_portal",
        "jurisdiction_id",
        "account_code",
        "cost_class",
    ]
    if not combined.empty:
        dup_mask = combined.duplicated(subset=pk_cols, keep=False)
        if dup_mask.any():
            dups = combined.loc[dup_mask, pk_cols].head(5).to_dict("records")
            raise ValueError(f"State comptrollers table has duplicate primary keys: {dups}")
        combined = combined.sort_values(by=pk_cols, kind="mergesort").reset_index(drop=True)

    combined = project_allowlist_columns(combined, STATE_COMPTROLLER_ALLOWLIST, strict=True)
    combined = apply_arrow_schema(combined, STATE_COMPTROLLER_ELECTIONS_SCHEMA)
    _validate_controlled_enums(combined)
    assert_entity_grain_pii_clean(
        combined, entity_grain=ENTITY_GRAIN, context="state_comptroller_elections"
    )

    out_pq, out_rec = write_parquet_with_receipt(
        combined,
        eff_out_dir / "state_comptroller_elections.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "portal_row_counts": portal_counts,
            "coa_scope_grades": sorted(
                combined["coa_scope_grade"].dropna().unique().tolist() if not combined.empty else []
            ),
            "states": sorted(
                combined["State_Abbr"].dropna().unique().tolist() if not combined.empty else []
            ),
        },
    )
    verify_parquet_receipt(out_pq)
    out_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(out_pq, DATASET_SPECS["state_comptroller_elections"]),
        out_pq.with_suffix(".odcs.json"),
    )

    shredded: list[str] = []
    if shred_raw_files:
        for rp in raw_paths:
            if rp.is_file():
                rp.unlink()
                shredded.append(rp.name)

    logger.success(
        f"Built state comptroller finance table: {len(combined)} rows ({portal_counts}) -> {out_pq}"
    )
    return StateComptrollerBuildResult(
        paths=paths,
        parquet_path=out_pq,
        receipt_path=out_rec,
        odcs_path=out_odcs,
        row_count=len(combined),
        portal_row_counts=portal_counts,
        raw_sha256=raw_shas,
        shredded_files=tuple(shredded),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest WI DOR, CT OPM, and NY OSC state comptroller local finance data."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--output-dir", type=Path, default=None, help="Override Parquet output dir."
    )
    parser.add_argument("--raw-dir", type=Path, default=None, help="Override raw staging dir.")
    parser.add_argument("--ny-min-year", type=int, default=DEFAULT_NY_MIN_YEAR)
    parser.add_argument("--ny-max-year", type=int, default=DEFAULT_NY_MAX_YEAR)
    parser.add_argument("--shred-raw", action="store_true", help="Shred raw downloads post-verify.")
    parser.add_argument("--skip-downloads", action="store_true", help="Run offline from raw cache.")
    args = parser.parse_args(argv)
    build_state_comptrollers(
        args.data_dir,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        ny_min_year=args.ny_min_year,
        ny_max_year=args.ny_max_year,
        offline=args.skip_downloads,
        shred_raw_files=args.shred_raw,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "CT_MFI_2019_ENDPOINT_URL",
    "CT_MFI_TOWNS_ENDPOINT_URL",
    "CT_UCOA_ENDPOINT_URL",
    "DATASET_SPECS",
    "DEFAULT_NY_MAX_YEAR",
    "DEFAULT_NY_MIN_YEAR",
    "ENTITY_GRAIN",
    "NY_COUNTY_NAME_TO_FIPS",
    "NY_OSC_COUNTY_POST_DATA",
    "NY_OSC_DETAILED_ZIP_URL",
    "STATE_COMPTROLLER_ALLOWLIST",
    "STATE_COMPTROLLER_ELECTIONS_SCHEMA",
    "SUBDIR",
    "VALID_COA_SCOPE_GRADES",
    "VALID_COST_CLASSES",
    "VALID_REVENUE_SOURCES",
    "VALID_SPEND_BASES",
    "WI_DOR_CMREB_URLS",
    "StateComptrollerBuildResult",
    "build_state_comptrollers",
    "main",
    "map_ny_county_name_to_fips",
    "parse_ct_ucoa_rows",
    "parse_ny_osc_county_csv_lines",
    "parse_ny_osc_county_zip",
    "parse_wi_cmreb_workbook",
]
