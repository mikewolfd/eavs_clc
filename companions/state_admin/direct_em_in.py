"""Tier A connector for IndianaMap precinct GIS and Indiana SOS SSRS Candidate List XLSX.

1. IndianaMap Voting District Boundaries (2026 FeatureServer/0, 5,121 precincts across 92 IN
   counties ``18001``-``18183``; optional 2024 FeatureServer/1).
2. Indiana SOS Abbreviated Candidate List SSRS ``.xlsx`` parsed via ``python-calamine`` and
   ``forward_fill_ssrs_headers``, stripping any candidate home addresses, emails, or phones.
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
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_arcgis_paginated,
    fetch_with_content_guard,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    forward_fill_ssrs_headers,
    read_excel_calamine,
    strip_staff_pii_columns,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_in"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/in"

IN_PRECINCTS_2026_URL: str = (
    "https://gisdata.in.gov/server/rest/services/Hosted/"
    "Voting_District_Boundaries_2026/FeatureServer/0"
)
IN_SOS_CANDIDATES_URL: str = (
    "https://www.in.gov/sos/elections/files/Candidate_List_Abbreviated_20260922_011251PM.xlsx"
)

_ADDRESS_HEADER_RE = re.compile(
    r"(^|_)(address|addr|street|mailing|residence|home|zip|phone|email|dob)($|_|\d)",
    re.IGNORECASE,
)

IN_PRECINCTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("precinct_stfid", pa.string()),
    ("precinct_code", pa.string()),
    ("precinct_name", pa.string()),
    ("congressional_district", pa.string()),
    ("state_senate_district", pa.string()),
    ("state_house_district", pa.string()),
    ("shape_area", pa.float64()),
    ("shape_length", pa.float64()),
)

IN_CANDIDATES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("office_category", pa.string()),
    ("candidate_name", pa.string()),
    ("party", pa.string()),
    ("office_title", pa.string()),
    ("filed_date", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "in_indianamap_precincts": build_state_admin_spec(
        dataset_id="st_in_indianamap_precincts",
        table_name="in_indianamap_precincts",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "precinct_stfid"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Indiana 92-county FIPS join (18001-18183).",
            ),
        ),
        caveats=("Note IN 2024 EAVS v2 Errata (A12c/A12d list-maintenance reporting).",),
        description="IndianaMap statewide voting district/precinct boundaries metadata.",
    ),
    "in_sos_candidates": build_state_admin_spec(
        dataset_id="st_in_sos_candidates",
        table_name="in_sos_candidates",
        tier="A",
        origin="publisher",
        entity_grain="public_official",
        primary_key=("Year", "office_category", "office_title", "candidate_name", "party"),
        caveats=(
            "Parsed from multi-section SSRS XLSX via calamine + forward_fill_ssrs_headers; "
            "any candidate home address, email, or phone columns are stripped at ingest.",
        ),
        description="Indiana SOS public candidate filings (abbreviated ballot roster).",
    ),
}


@dataclass(frozen=True)
class InBuildResult:
    """Artifacts produced by `build_in_admin`."""

    paths: CompanionPaths
    precincts_parquet: Path
    candidates_parquet: Path
    row_counts: dict[str, int]


def parse_in_indianamap_precincts(
    features: Sequence[Mapping[str, Any]],
    *,
    year: int = 2026,
) -> pd.DataFrame:
    """Parse IndianaMap Voting_District_Boundaries ArcGIS FeatureServer features."""
    records: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat.get("attributes"), Mapping) else feat
        if not isinstance(attrs, Mapping):
            continue
        cnty_raw = clean_opt_str_scalar(attrs.get("county") or attrs.get("COUNTY"))
        fips5: str | None = None
        if cnty_raw:
            digits = re.sub(r"\D", "", cnty_raw)
            if len(digits) == 3:
                fips5 = f"18{digits}"
            elif len(digits) == 5 and digits.startswith("18"):
                fips5 = digits
        stfid = clean_opt_str_scalar(
            attrs.get("p26_stfid") or attrs.get("p24_stfid") or attrs.get("GEOID20")
        )
        pcode = clean_opt_str_scalar(attrs.get("p26county") or attrs.get("p24county"))
        pname = clean_opt_str_scalar(attrs.get("p26") or attrs.get("p24") or attrs.get("NAME"))
        if not stfid and fips5 and pcode:
            stfid = f"{fips5}{pcode}"
        area = attrs.get("SHAPE__Area") or attrs.get("Shape__Area")
        length = attrs.get("SHAPE__Length") or attrs.get("Shape__Length")
        records.append(
            {
                "Year": int(year),
                "State_Abbr": "IN",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "precinct_stfid": stfid or "",
                "precinct_code": pcode,
                "precinct_name": pname,
                "congressional_district": clean_opt_str_scalar(attrs.get("c")),
                "state_senate_district": clean_opt_str_scalar(attrs.get("s")),
                "state_house_district": clean_opt_str_scalar(attrs.get("h")),
                "shape_area": float(area) if area is not None else None,
                "shape_length": float(length) if length is not None else None,
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["county_fips_2022", "precinct_stfid"], kind="mergesort").reset_index(
            drop=True
        )
    return apply_arrow_schema(df, IN_PRECINCTS_SCHEMA)


def parse_in_sos_candidates_xlsx(xlsx_path: Path, *, default_year: int = 2026) -> pd.DataFrame:
    """Parse multi-section Indiana SOS SSRS Candidate List XLSX via `calamine`, stripping PII."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), IN_CANDIDATES_SCHEMA)

    year = default_year
    rows_out: list[dict[str, Any]] = []
    col_map: dict[str, int] = {"ballot_name": 0, "party": 1, "office_title": 2, "filed_date": 3}

    for values in raw.itertuples(index=False, name=None):
        cells = [clean_opt_str_scalar(v) for v in values]
        non_empty = [c for c in cells if c is not None]
        if not non_empty:
            continue
        c0 = (cells[0] or "").strip()
        c0_up = c0.upper()

        # Detect year in SSRS banner (e.g. "2026 GENERAL ELECTION - 11/3/2026...")
        if "GENERAL ELECTION" in c0_up or "PRIMARY ELECTION" in c0_up:
            m_yr = re.search(r"\b(19|20)\d{2}\b", c0_up)
            if m_yr:
                year = int(m_yr.group(0))
            continue
        if c0_up.startswith("CANDIDATE LIST") or c0_up in {"ALL COUNTIES", "COUNTY:"}:
            continue

        if c0_up.startswith("OFFICE CATEGORY"):
            cat_val = cells[1] if len(cells) > 1 and cells[1] else c0.split(":", 1)[-1].strip()
            rows_out.append(
                {
                    "office_category": cat_val or None,
                    "candidate_name": None,
                    "party": None,
                    "office_title": None,
                    "filed_date": None,
                }
            )
            continue

        # Detect repeating SSRS column header block & strip any address/contact columns dynamically
        if c0_up == "BALLOT NAME" or ("BALLOT NAME" in [x.upper() for x in non_empty]):
            new_map: dict[str, int] = {}
            for idx, hdr in enumerate(cells):
                if hdr is None:
                    continue
                h_norm = re.sub(r"\s+", "_", hdr.strip().lower())
                if _ADDRESS_HEADER_RE.search(h_norm):
                    continue
                if "ballot" in h_norm or h_norm == "candidate_name":
                    new_map["ballot_name"] = idx
                elif "party" in h_norm:
                    new_map["party"] = idx
                elif "office" in h_norm:
                    new_map["office_title"] = idx
                elif "filed" in h_norm:
                    new_map["filed_date"] = idx
            if new_map:
                col_map = new_map
            continue

        def _get(key: str) -> str | None:
            idx = col_map.get(key)
            return cells[idx] if idx is not None and idx < len(cells) else None

        cand_name = _get("ballot_name")
        if not cand_name:
            continue
        rows_out.append(
            {
                "office_category": None,
                "candidate_name": cand_name,
                "party": _get("party"),
                "office_title": _get("office_title"),
                "filed_date": _get("filed_date"),
            }
        )

    if not rows_out:
        return apply_arrow_schema(pd.DataFrame(), IN_CANDIDATES_SCHEMA)

    work = forward_fill_ssrs_headers(pd.DataFrame(rows_out), ["office_category"])
    work = work.loc[work["candidate_name"].notna()].copy()
    work["Year"] = int(year)
    work["State_Abbr"] = "IN"
    work = strip_staff_pii_columns(work)
    work = work.reset_index(drop=True)
    return apply_arrow_schema(work, IN_CANDIDATES_SCHEMA)


def build_in_admin(
    data_dir: Path | None = None,
    *,
    precincts_url: str = IN_PRECINCTS_2026_URL,
    candidates_url: str = IN_SOS_CANDIDATES_URL,
    year: int = 2026,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> InBuildResult:
    """Fetch (or read cached) IndianaMap VTDs and IN SOS SSRS Candidate List into Parquet."""
    assert_tier_a_url_safe(precincts_url)
    assert_tier_a_url_safe(candidates_url)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    prec_json = paths.raw_dir / f"in_indianamap_precincts_{year}.json"
    cand_xlsx = paths.raw_dir / f"in_sos_candidates_{year}.xlsx"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        if offline:
            if not prec_json.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {prec_json}."
                )
            features = json.loads(prec_json.read_text(encoding="utf-8"))
        else:
            features = fetch_arcgis_paginated(
                precincts_url, client=client, page_size=2_000, max_pages=50
            )
            write_text_atomic(json.dumps(features) + "\n", prec_json)

        _, cand_sha = fetch_with_content_guard(
            candidates_url,
            cand_xlsx,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            client=client,
            offline=offline,
            label="IN SOS Candidate List XLSX",
        )

    prec_df = parse_in_indianamap_precincts(features, year=year)
    cand_df = parse_in_sos_candidates_xlsx(cand_xlsx, default_year=year)

    prec_pq, _ = write_parquet_with_receipt(
        prec_df,
        paths.external_dir / "in_indianamap_precincts.parquet",
        source_urls=[precincts_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={prec_json.name: file_sha256(prec_json)},
        extra_meta={"connector": CONNECTOR_NAME, "year": year},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(prec_pq, DATASET_SPECS["in_indianamap_precincts"]),
        prec_pq.with_suffix(".odcs.json"),
    )

    cand_pq, _ = write_parquet_with_receipt(
        cand_df,
        paths.external_dir / "in_sos_candidates.parquet",
        source_urls=[candidates_url],
        entity_grain="public_official",
        tier=CONNECTOR_TIER,
        raw_sha256={cand_xlsx.name: cand_sha},
        extra_meta={"connector": CONNECTOR_NAME, "addresses_stripped": True},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(cand_pq, DATASET_SPECS["in_sos_candidates"]),
        cand_pq.with_suffix(".odcs.json"),
    )

    counts = {"in_indianamap_precincts": len(prec_df), "in_sos_candidates": len(cand_df)}
    logger.success(f"Built Indiana admin artifacts: {counts}")
    return InBuildResult(
        paths=paths,
        precincts_parquet=prec_pq,
        candidates_parquet=cand_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build IN precincts & SOS candidate tables.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--year", type=int, default=2026)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_in_admin(args.data_dir, year=args.year, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "IN_CANDIDATES_SCHEMA",
    "IN_PRECINCTS_2026_URL",
    "IN_PRECINCTS_SCHEMA",
    "IN_SOS_CANDIDATES_URL",
    "SUBDIR",
    "InBuildResult",
    "build_in_admin",
    "main",
    "parse_in_indianamap_precincts",
    "parse_in_sos_candidates_xlsx",
]
