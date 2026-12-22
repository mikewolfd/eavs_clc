"""Tier A connector for California State Controller (SCO) County Election Budgets.

Queries the Socrata SODA JSON endpoint
``https://bythenumbers.sco.ca.gov/resource/uctr-c2j8.json`` using
``companions.common.fetch_socrata_paginated``.

Critical P1 filter guardrail:
- ``uctr-c2j8.json`` holds **493,278** total California county expenditure rows across all
  departments. This connector MUST ALWAYS pass the Socrata ``$where`` filter
  ``form_table in ('GEN_ELECTIONS','SR_ELECTIONS','DEBT_ELECTIONS','CAPPROJ_ELECTIONS',``
  ``'PERM_ELECTIONS')`` plus ``$order=:id`` for deterministic pagination (~2,565 election
  expenditure rows spanning FY2017-FY2025), and fails closed if any unfiltered ``form_table``
  leaks through.
- Maps all 58 California county names to official 5-digit Census FIPS codes
  (``06001``-``06115``) and fails closed if any ``entity_name`` is unmatched. Note that
  San Francisco (``06075``) is a consolidated city-county and is omitted from the SCO
  Counties dataset (which reports the other 57 counties), though ``06075`` is included in
  ``CA_COUNTY_NAME_TO_FIPS`` for completeness.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_socrata_paginated,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import blocked_network_transport
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    is_exact_int_array,
    safe_rate,
    write_text_atomic,
)

CONNECTOR_NAME: str = "finance_ca_sco"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/ca_sco"

CA_SCO_ENDPOINT_URL: str = "https://bythenumbers.sco.ca.gov/resource/uctr-c2j8.json"
CA_SCO_ELECTIONS_FORM_TABLES: tuple[str, ...] = (
    "GEN_ELECTIONS",
    "SR_ELECTIONS",
    "DEBT_ELECTIONS",
    "CAPPROJ_ELECTIONS",
    "PERM_ELECTIONS",
)
CA_SCO_ELECTIONS_WHERE: str = (
    "form_table in ('GEN_ELECTIONS','SR_ELECTIONS','DEBT_ELECTIONS',"
    "'CAPPROJ_ELECTIONS','PERM_ELECTIONS')"
)
CA_SCO_ORDER_BY: str = ":id"
DEFAULT_PAGE_SIZE: int = 50_000
DEFAULT_MAX_PAGES: int = 50
DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete official Census 5-digit county FIPS map for all 58 California counties (06001..06115).
CA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALAMEDA": "06001",
    "ALPINE": "06003",
    "AMADOR": "06005",
    "BUTTE": "06007",
    "CALAVERAS": "06009",
    "COLUSA": "06011",
    "CONTRA COSTA": "06013",
    "DEL NORTE": "06015",
    "EL DORADO": "06017",
    "FRESNO": "06019",
    "GLENN": "06021",
    "HUMBOLDT": "06023",
    "IMPERIAL": "06025",
    "INYO": "06027",
    "KERN": "06029",
    "KINGS": "06031",
    "LAKE": "06033",
    "LASSEN": "06035",
    "LOS ANGELES": "06037",
    "MADERA": "06039",
    "MARIN": "06041",
    "MARIPOSA": "06043",
    "MENDOCINO": "06045",
    "MERCED": "06047",
    "MODOC": "06049",
    "MONO": "06051",
    "MONTEREY": "06053",
    "NAPA": "06055",
    "NEVADA": "06057",
    "ORANGE": "06059",
    "PLACER": "06061",
    "PLUMAS": "06063",
    "RIVERSIDE": "06065",
    "SACRAMENTO": "06067",
    "SAN BENITO": "06069",
    "SAN BERNARDINO": "06071",
    "SAN DIEGO": "06073",
    "SAN FRANCISCO": "06075",
    "SAN JOAQUIN": "06077",
    "SAN LUIS OBISPO": "06079",
    "SAN MATEO": "06081",
    "SANTA BARBARA": "06083",
    "SANTA CLARA": "06085",
    "SANTA CRUZ": "06087",
    "SHASTA": "06089",
    "SIERRA": "06091",
    "SISKIYOU": "06093",
    "SOLANO": "06095",
    "SONOMA": "06097",
    "STANISLAUS": "06099",
    "SUTTER": "06101",
    "TEHAMA": "06103",
    "TRINITY": "06105",
    "TULARE": "06107",
    "TUOLUMNE": "06109",
    "VENTURA": "06111",
    "YOLO": "06113",
    "YUBA": "06115",
}

_FORM_TABLE_FUND_COL: dict[str, str] = {
    "GEN_ELECTIONS": "general_fund_expenditure",
    "SR_ELECTIONS": "special_revenue_expenditure",
    "CAPPROJ_ELECTIONS": "capital_projects_expenditure",
    "DEBT_ELECTIONS": "debt_service_expenditure",
    "PERM_ELECTIONS": "permanent_fund_expenditure",
}

_COUNTY_PREFIX_RE = re.compile(r"^(?:CITY AND COUNTY OF|COUNTY OF)\s+", re.IGNORECASE)
_COUNTY_SUFFIX_RE = re.compile(r"\s+COUNTY$", re.IGNORECASE)

CA_SCO_ELECTIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("form_table", pa.string()),
    ("record_type", pa.string()),
    ("category", pa.string()),
    ("subcategory_1", pa.string()),
    ("subcategory_2", pa.string()),
    ("line_description", pa.string()),
    ("expenditure_amount", pa.float64()),
    ("estimated_population", pa.int64()),
    ("expenditure_per_capita", pa.float64()),
    ("area_in_sq_miles", pa.float64()),
    ("county_zip_code", pa.string()),
    ("sco_index", pa.string()),
)

CA_SCO_ANNUAL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("total_election_expenditure", pa.float64()),
    ("general_fund_expenditure", pa.float64()),
    ("special_revenue_expenditure", pa.float64()),
    ("capital_projects_expenditure", pa.float64()),
    ("debt_service_expenditure", pa.float64()),
    ("permanent_fund_expenditure", pa.float64()),
    ("estimated_population", pa.int64()),
    ("expenditure_per_capita", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ca_sco_county_elections": DatasetSpec(
        dataset_id="finance_ca_sco_county_elections",
        table_name="ca_sco_county_elections",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2022", "form_table"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "California county foreign key to single-PK dim_county_2022 (06001-06115)."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Filtered via Socrata $where on the 5 election fund form_tables "
            "(GEN_ELECTIONS, SR_ELECTIONS, DEBT_ELECTIONS, CAPPROJ_ELECTIONS, PERM_ELECTIONS) "
            "out of 493,278 total rows in uctr-c2j8.",
            "San Francisco (06075) is a consolidated city-county and is omitted from the CA SCO "
            "Counties table (which covers the other 57 counties).",
        ),
        description=(
            "California State Controller county election expenditure line items by fund "
            "(General, Special Revenue, Capital Projects, Debt Service, Permanent)."
        ),
        physical_name="ca_sco_county_elections.parquet",
        tags=("finance", "california", "ca_sco", "socrata"),
    ),
    "ca_sco_county_elections_annual": DatasetSpec(
        dataset_id="finance_ca_sco_county_elections_annual",
        table_name="ca_sco_county_elections_annual",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "California county foreign key to single-PK dim_county_2022 (06001-06115)."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived county-fiscal-year rollup summing all 5 CA SCO election fund form_tables.",
            "San Francisco (06075) is omitted upstream in CA SCO Counties (uctr-c2j8).",
        ),
        description=(
            "Annual county-level California election expenditure totals and fund breakdown "
            "derived from CA State Controller open data."
        ),
        physical_name="ca_sco_county_elections_annual.parquet",
        tags=("finance", "california", "ca_sco", "annual"),
    ),
}


@dataclass(frozen=True)
class CaScoBuildResult:
    """Outputs and provenance receipts produced by `build_ca_sco`."""

    paths: CompanionPaths
    elections_parquet: Path
    elections_receipt: Path
    elections_odcs: Path
    annual_parquet: Path
    annual_receipt: Path
    annual_odcs: Path
    raw_json_path: Path
    row_counts: dict[str, int]


def map_ca_county_name_to_fips(entity_name: object) -> str:
    """Map a California county name to its 5-digit Census FIPS (`06001`-`06115`), fail closed."""
    cleaned = clean_opt_str_scalar(entity_name)
    if cleaned is None:
        raise ValueError(f"Blank/null CA county entity_name: {entity_name!r}")
    norm = re.sub(r"\s+", " ", cleaned).strip()
    norm = _COUNTY_PREFIX_RE.sub("", norm).strip()
    norm = _COUNTY_SUFFIX_RE.sub("", norm).strip()
    key = norm.upper()
    fips = CA_COUNTY_NAME_TO_FIPS.get(key)
    if fips is None:
        raise ValueError(f"Unmatched California county name: {entity_name!r} (normalized={key!r}).")
    return fips


def fetch_ca_sco_elections(
    *,
    endpoint_url: str = CA_SCO_ENDPOINT_URL,
    where: str = CA_SCO_ELECTIONS_WHERE,
    order_by: str = CA_SCO_ORDER_BY,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Fetch filtered CA SCO county election expenditure rows via `fetch_socrata_paginated`."""
    assert_tier_a_url_safe(endpoint_url)
    if not where or "form_table" not in where:
        raise ValueError(
            "CA SCO query MUST include a form_table $where filter to avoid scanning all "
            "493,278 county expenditure rows."
        )
    params: dict[str, str] = {
        "$where": where,
        "$order": order_by,
    }
    logger.info(f"Fetching CA SCO county election budgets via Socrata: {endpoint_url}")
    return fetch_socrata_paginated(
        endpoint_url,
        client=client,
        transport=transport,
        params=params,
        page_size=page_size,
        max_pages=max_pages,
        timeout=timeout,
    )


def _coerce_opt_int(series: pd.Series, *, col_name: str) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        raise ValueError(f"CA SCO column {col_name!r} contains non-integer values.")
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def parse_ca_sco_elections(raw_rows: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize CA SCO Socrata election expenditure records with 58-county FIPS validation."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), CA_SCO_ELECTIONS_SCHEMA)

    allowed_forms = frozenset(CA_SCO_ELECTIONS_FORM_TABLES)
    records: list[dict[str, Any]] = []
    unmatched_counties: set[str] = set()
    invalid_forms: set[str] = set()

    for row in raw_rows:
        form_table = clean_opt_str_scalar(row.get("form_table"))
        if form_table is None or form_table.upper() not in allowed_forms:
            invalid_forms.add(str(form_table))
            continue
        form_clean = form_table.upper()

        raw_county = clean_opt_str_scalar(row.get("entity_name"))
        try:
            fips = map_ca_county_name_to_fips(raw_county)
        except ValueError:
            unmatched_counties.add(str(raw_county))
            continue

        fy_raw = clean_opt_str_scalar(row.get("fiscal_year"))
        if fy_raw is None:
            raise ValueError(f"CA SCO row missing fiscal_year: {row!r}")

        records.append(
            {
                "Year": fy_raw,
                "fiscal_year": fy_raw,
                "State_Abbr": "CA",
                "county_fips_2022": fips,
                "county_fips_2020": fips,
                "county_name": raw_county,
                "form_table": form_clean,
                "record_type": clean_opt_str_scalar(row.get("type")),
                "category": clean_opt_str_scalar(row.get("category")),
                "subcategory_1": clean_opt_str_scalar(row.get("subcategory_1")),
                "subcategory_2": clean_opt_str_scalar(row.get("subcategory_2")),
                "line_description": clean_opt_str_scalar(row.get("line_description")),
                "expenditure_amount": row.get("values"),
                "estimated_population": row.get("estimated_population"),
                "area_in_sq_miles": row.get("area_in_sq_miles"),
                "county_zip_code": clean_opt_str_scalar(row.get("zip_code")),
                "sco_index": clean_opt_str_scalar(row.get("index")),
            }
        )

    if invalid_forms:
        raise ValueError(
            f"CA SCO payload contained unfiltered non-election form_table(s): "
            f"{sorted(invalid_forms)[:10]}"
        )
    if unmatched_counties:
        raise ValueError(
            f"CA SCO payload contained {len(unmatched_counties)} unmatched California county "
            f"name(s): {sorted(unmatched_counties)[:10]}"
        )

    df = pd.DataFrame(records)
    df["Year"] = _coerce_opt_int(df["Year"], col_name="fiscal_year")
    df["fiscal_year"] = _coerce_opt_int(df["fiscal_year"], col_name="fiscal_year")
    df["expenditure_amount"] = (
        pd.to_numeric(df["expenditure_amount"], errors="coerce")
        .astype("Float64")
        .astype(pd.ArrowDtype(pa.float64()))
    )
    df["estimated_population"] = _coerce_opt_int(
        df["estimated_population"], col_name="estimated_population"
    )
    df["area_in_sq_miles"] = (
        pd.to_numeric(df["area_in_sq_miles"], errors="coerce")
        .astype("Float64")
        .astype(pd.ArrowDtype(pa.float64()))
    )
    df["expenditure_per_capita"] = safe_rate(
        df["expenditure_amount"], df["estimated_population"]
    ).astype(pd.ArrowDtype(pa.float64()))

    dup_mask = df.duplicated(subset=["Year", "county_fips_2022", "form_table"], keep=False)
    if dup_mask.any():
        dups = (
            df.loc[dup_mask, ["Year", "county_fips_2022", "form_table"]]
            .drop_duplicates()
            .head(5)
            .to_dict("records")
        )
        raise ValueError(f"CA SCO elections table has duplicate primary key(s): {dups}")

    df = df.sort_values(
        by=["Year", "county_fips_2022", "form_table"], kind="mergesort"
    ).reset_index(drop=True)
    return apply_arrow_schema(df, CA_SCO_ELECTIONS_SCHEMA)


def summarize_ca_sco_annual(elections_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate CA SCO line-item election budgets to unique `(Year, county_fips_2022)` totals."""
    if elections_df.empty:
        return apply_arrow_schema(pd.DataFrame(), CA_SCO_ANNUAL_SCHEMA)

    work = elections_df.copy()
    work["_amt"] = pd.to_numeric(work["expenditure_amount"], errors="coerce").fillna(0.0)
    for ft, fund_col in _FORM_TABLE_FUND_COL.items():
        work[fund_col] = work["_amt"].where(work["form_table"] == ft, 0.0)

    grouped = (
        work.groupby(
            ["Year", "fiscal_year", "State_Abbr", "county_fips_2022", "county_fips_2020"],
            as_index=False,
            sort=True,
        )
        .agg(
            county_name=("county_name", "first"),
            total_election_expenditure=("_amt", "sum"),
            general_fund_expenditure=("general_fund_expenditure", "sum"),
            special_revenue_expenditure=("special_revenue_expenditure", "sum"),
            capital_projects_expenditure=("capital_projects_expenditure", "sum"),
            debt_service_expenditure=("debt_service_expenditure", "sum"),
            permanent_fund_expenditure=("permanent_fund_expenditure", "sum"),
            estimated_population=("estimated_population", "max"),
        )
        .reset_index(drop=True)
    )
    grouped["expenditure_per_capita"] = safe_rate(
        grouped["total_election_expenditure"], grouped["estimated_population"]
    ).astype(pd.ArrowDtype(pa.float64()))
    grouped = grouped.sort_values(["Year", "county_fips_2022"], kind="mergesort").reset_index(
        drop=True
    )
    return apply_arrow_schema(grouped, CA_SCO_ANNUAL_SCHEMA)


def build_ca_sco(
    data_dir: Path | None = None,
    *,
    endpoint_url: str = CA_SCO_ENDPOINT_URL,
    where: str = CA_SCO_ELECTIONS_WHERE,
    order_by: str = CA_SCO_ORDER_BY,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> CaScoBuildResult:
    """Fetch (or read cached), normalize, and write CA SCO election budget Parquets."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    raw_json_path = paths.raw_dir / "ca_sco_county_elections.json"
    if raw_json_path.is_file() and raw_json_path.stat().st_size > 0 and offline:
        raw_rows = json.loads(raw_json_path.read_text(encoding="utf-8"))
        if not isinstance(raw_rows, list):
            raise ValueError(f"Expected JSON list in cached {raw_json_path}.")
    elif offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached CA SCO file {raw_json_path}."
        )
    elif raw_json_path.is_file() and raw_json_path.stat().st_size > 0 and transport is None:
        raw_rows = json.loads(raw_json_path.read_text(encoding="utf-8"))
        if not isinstance(raw_rows, list):
            raise ValueError(f"Expected JSON list in cached {raw_json_path}.")
    else:
        eff_transport = blocked_network_transport() if offline else transport
        raw_rows = fetch_ca_sco_elections(
            endpoint_url=endpoint_url,
            where=where,
            order_by=order_by,
            page_size=page_size,
            max_pages=max_pages,
            transport=eff_transport,
        )
        write_text_atomic(json.dumps(raw_rows, indent=2, sort_keys=True) + "\n", raw_json_path)

    raw_sha = file_sha256(raw_json_path)
    elections_df = parse_ca_sco_elections(raw_rows)
    annual_df = summarize_ca_sco_annual(elections_df)

    counties_seen = int(elections_df["county_fips_2022"].nunique()) if not elections_df.empty else 0
    years_seen = (
        sorted(int(y) for y in elections_df["Year"].dropna().unique().tolist())
        if not elections_df.empty
        else []
    )

    elec_pq, elec_rec = write_parquet_with_receipt(
        elections_df,
        paths.external_dir / "ca_sco_county_elections.parquet",
        source_urls=[endpoint_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={"ca_sco_county_elections.json": raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "socrata_where": where,
            "socrata_order": order_by,
            "county_count": counties_seen,
            "fiscal_years": years_seen,
        },
    )
    elec_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(elec_pq, DATASET_SPECS["ca_sco_county_elections"]),
        elec_pq.with_suffix(".odcs.json"),
    )

    ann_pq, ann_rec = write_parquet_with_receipt(
        annual_df,
        paths.external_dir / "ca_sco_county_elections_annual.parquet",
        source_urls=[endpoint_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={"ca_sco_county_elections.json": raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "socrata_where": where,
            "county_count": counties_seen,
            "fiscal_years": years_seen,
        },
    )
    ann_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(ann_pq, DATASET_SPECS["ca_sco_county_elections_annual"]),
        ann_pq.with_suffix(".odcs.json"),
    )

    row_counts = {
        "ca_sco_county_elections": len(elections_df),
        "ca_sco_county_elections_annual": len(annual_df),
    }
    logger.success(
        f"Built CA SCO county election finance artifacts: {row_counts} ({counties_seen} counties)"
    )
    return CaScoBuildResult(
        paths=paths,
        elections_parquet=elec_pq,
        elections_receipt=elec_rec,
        elections_odcs=elec_odcs,
        annual_parquet=ann_pq,
        annual_receipt=ann_rec,
        annual_odcs=ann_odcs,
        raw_json_path=raw_json_path,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and normalize California State Controller county election budgets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw JSON offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_ca_sco(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "CA_COUNTY_NAME_TO_FIPS",
    "CA_SCO_ANNUAL_SCHEMA",
    "CA_SCO_ELECTIONS_FORM_TABLES",
    "CA_SCO_ELECTIONS_SCHEMA",
    "CA_SCO_ELECTIONS_WHERE",
    "CA_SCO_ENDPOINT_URL",
    "CA_SCO_ORDER_BY",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "CaScoBuildResult",
    "build_ca_sco",
    "fetch_ca_sco_elections",
    "main",
    "map_ca_county_name_to_fips",
    "parse_ca_sco_elections",
    "summarize_ca_sco_annual",
]
