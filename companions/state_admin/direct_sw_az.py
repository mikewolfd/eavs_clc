"""Tier C local-harvest connector for Arizona SOS Voter Registration CSVs (15 counties).

Source provenance:
- ``https://azsos.gov/elections/election-information/voter-registration-counts``
- Harvested statewide quarterly/election CSVs (e.g. ``State-Voter-Registration-November-2026.csv``)
  ingested locally with zero HTTP/WAF bypass and written strictly under ``companions_local/``.

Format nuances handled:
- Multi-section CSV containing both ``Active`` and ``Inactive`` tables with empty spacer columns.
- County section carries county name only on the first period row (e.g. ``APR 2026``) followed by
  blank county cells for ``PE 2026`` and ``GE 2026`` -> forward-filled deterministically.
- Normalizes all 15 Arizona counties (``04001..04027``, including ``La Paz = 04012``).
- Also normalizes Congressional and Legislative district voter registration totals.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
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
    detect_text_encoding,
    load_eavs_county_lookup,
    normalize_county_name,
)
from eavs.io import apply_arrow_schema, file_sha256

TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/az"

AZ_VR_SOURCE_URL: str = "https://azsos.gov/elections/election-information/voter-registration-counts"

AZ_COUNTY_TO_FIPS: dict[str, str] = {
    "APACHE": "04001",
    "COCHISE": "04003",
    "COCONINO": "04005",
    "GILA": "04007",
    "GRAHAM": "04009",
    "GREENLEE": "04011",
    "LA PAZ": "04012",
    "MARICOPA": "04013",
    "MOHAVE": "04015",
    "NAVAJO": "04017",
    "PIMA": "04019",
    "PINAL": "04021",
    "SANTA CRUZ": "04023",
    "YAVAPAI": "04025",
    "YUMA": "04027",
}

_YEAR_RE = re.compile(r"\b(20\d{2})\b")
_DIST_HEADER_RE = re.compile(r"^(Congressional|Legislative)\s+District\s+(\d+)\b", re.IGNORECASE)

AZ_VR_COUNTY_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("status", pa.string()),
        ("report_period", pa.string()),
        ("report_label", pa.string()),
        ("precincts", pa.int64()),
        ("democratic", pa.int64()),
        ("green", pa.int64()),
        ("libertarian", pa.int64()),
        ("no_labels", pa.int64()),
        ("republican", pa.int64()),
        ("other", pa.int64()),
        ("total", pa.int64()),
        ("source_file", pa.string()),
    ]
)

AZ_VR_DISTRICT_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("status", pa.string()),
        ("district_type", pa.string()),
        ("district_number", pa.int64()),
        ("report_label", pa.string()),
        ("precincts", pa.int64()),
        ("democratic", pa.int64()),
        ("green", pa.int64()),
        ("libertarian", pa.int64()),
        ("no_labels", pa.int64()),
        ("republican", pa.int64()),
        ("other", pa.int64()),
        ("total", pa.int64()),
        ("source_file", pa.string()),
    ]
)

_AZ_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Arizona 15-county foreign key to dim_county_2022 (04001-04027).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "az_vr_county": build_state_admin_spec(
        dataset_id="state_admin_az_vr_county",
        table_name="az_vr_county",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "status", "report_period", "source_file"),
        relationships=_AZ_COUNTY_REL,
        caveats=(
            "Tier C local-harvested AZ SOS registration report CSV (companions_local/).",
            "Covers all 15 AZ counties (04001-04027, including La Paz 04012) Active & Inactive.",
        ),
        description=(
            "Arizona SOS county voter registration counts by party, status (Active/Inactive), "
            "and reporting period."
        ),
    ),
    "az_vr_district": build_state_admin_spec(
        dataset_id="state_admin_az_vr_district",
        table_name="az_vr_district",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "status",
            "district_type",
            "district_number",
            "source_file",
        ),
        caveats=("Tier C local-harvested AZ SOS Congressional & Legislative district VR totals.",),
        description="Arizona SOS Congressional and Legislative district voter registration totals.",
    ),
}


@dataclass(frozen=True)
class AzDirectBuildResult:
    """Outputs and receipts produced by `build_az_vr_local`."""

    paths: CompanionPaths
    county_parquet: Path
    county_receipt: Path
    county_odcs: Path
    district_parquet: Path
    district_receipt: Path
    district_odcs: Path
    source_files: tuple[str, ...]
    row_counts: dict[str, int]


def map_az_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map an Arizona county name to 5-digit FIPS (all 15 counties 04001..04027)."""
    norm = normalize_county_name(name, state_abbr="AZ")
    if not norm:
        return None
    if eavs_lookup and ("AZ", norm) in eavs_lookup:
        return eavs_lookup[("AZ", norm)]
    return AZ_COUNTY_TO_FIPS.get(norm)


def _parse_az_int(val: str | None) -> int | None:
    if val is None:
        return None
    cleaned = val.strip().replace(",", "")
    if not cleaned:
        return None
    return int(cleaned)


def _infer_year(text: str, fallback_name: str) -> int | None:
    for candidate in (text, fallback_name):
        m = _YEAR_RE.search(candidate)
        if m:
            return int(m.group(1))
    return None


def _col_index_map(header_row: Sequence[str]) -> dict[str, int]:
    lut: dict[str, int] = {}
    for idx, cell in enumerate(header_row):
        key = " ".join(cell.strip().lower().split())
        if key:
            lut[key] = idx
    return lut


def parse_az_vr_csv(
    csv_path: Path,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse one AZ SOS multi-section registration CSV into `(county_df, district_df)`."""
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    with path.open("r", encoding=enc, newline="") as fh:
        rows = list(csv.reader(fh))

    report_label = ""
    current_status: str | None = None
    mode: str | None = None  # "county" | "district"
    col_map: dict[str, int] = {}
    current_county: str | None = None
    current_dist: tuple[str, int] | None = None

    county_records: list[dict[str, Any]] = []
    district_records: list[dict[str, Any]] = []

    def _cell(row: Sequence[str], key: str) -> str:
        idx = col_map.get(key)
        if idx is None or idx >= len(row):
            return ""
        return row[idx].strip()

    for row in rows:
        non_empty = [c.strip() for c in row if c.strip()]
        if not non_empty:
            continue
        first = row[0].strip() if row else ""
        first_low = first.lower()

        if not report_label and _YEAR_RE.search(first) and "registration report" not in first_low:
            report_label = first
            continue
        if first_low in {"active", "inactive"} and len(non_empty) == 1:
            current_status = first.title()
            mode = None
            current_county = None
            current_dist = None
            continue
        if first_low == "county" and any("date/period" in c.lower() for c in non_empty):
            mode = "county"
            col_map = _col_index_map(row)
            current_county = None
            continue
        if first_low == "district" and any("precincts" in c.lower() for c in non_empty):
            mode = "district"
            col_map = _col_index_map(row)
            current_dist = None
            continue

        if mode == "county" and current_status:
            if first_low.startswith(("total", "state total")):
                current_county = None
                continue
            if first:
                current_county = first
            period = _cell(row, "date/period")
            total_str = _cell(row, "total")
            if not current_county or not period or not total_str:
                continue
            fips = map_az_county_to_fips(current_county, eavs_lookup=eavs_lookup)
            yr = _infer_year(period, report_label or path.name)
            county_records.append(
                {
                    "Year": yr,
                    "State_Abbr": "AZ",
                    "county_fips_2022": fips,
                    "county_name": current_county,
                    "status": current_status,
                    "report_period": period,
                    "report_label": report_label or None,
                    "precincts": _parse_az_int(_cell(row, "precincts")),
                    "democratic": _parse_az_int(_cell(row, "democratic")),
                    "green": _parse_az_int(_cell(row, "green")),
                    "libertarian": _parse_az_int(_cell(row, "libertarian")),
                    "no_labels": _parse_az_int(_cell(row, "no labels")),
                    "republican": _parse_az_int(_cell(row, "republican")),
                    "other": _parse_az_int(_cell(row, "other")),
                    "total": _parse_az_int(total_str),
                    "source_file": path.name,
                }
            )
        elif mode == "district" and current_status:
            m_dist = _DIST_HEADER_RE.match(first)
            if m_dist:
                current_dist = (m_dist.group(1).title(), int(m_dist.group(2)))
                continue
            if first_low.startswith("state total"):
                current_dist = None
                continue
            if first_low.startswith("total") and current_dist is not None:
                yr = _infer_year(report_label, path.name)
                district_records.append(
                    {
                        "Year": yr,
                        "State_Abbr": "AZ",
                        "status": current_status,
                        "district_type": current_dist[0],
                        "district_number": current_dist[1],
                        "report_label": report_label or None,
                        "precincts": _parse_az_int(_cell(row, "precincts")),
                        "democratic": _parse_az_int(_cell(row, "democratic")),
                        "green": _parse_az_int(_cell(row, "green")),
                        "libertarian": _parse_az_int(_cell(row, "libertarian")),
                        "no_labels": _parse_az_int(_cell(row, "no labels")),
                        "republican": _parse_az_int(_cell(row, "republican")),
                        "other": _parse_az_int(_cell(row, "other")),
                        "total": _parse_az_int(_cell(row, "total")),
                        "source_file": path.name,
                    }
                )

    return (
        apply_arrow_schema(pd.DataFrame(county_records), AZ_VR_COUNTY_SCHEMA).reset_index(
            drop=True
        ),
        apply_arrow_schema(pd.DataFrame(district_records), AZ_VR_DISTRICT_SCHEMA).reset_index(
            drop=True
        ),
    )


def build_az_vr_local(
    data_dir: Path | None = None,
    *,
    local_dir: Path | None = None,
    offline: bool = False,
) -> AzDirectBuildResult:
    """Normalize local harvested AZ VR CSVs into Tier C `companions_local/` Parquet outputs.

    When ``offline=True`` and the raw local harvest directory is absent or empty, verifies and
    reuses existing receipt-backed Parquet artifacts in ``companions_local/`` (failing closed on
    missing or tampered receipts).
    """
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    src_dir = Path(local_dir) if local_dir is not None else paths.raw_dir
    csv_files = (
        sorted(p for p in src_dir.glob("*.csv") if p.is_file() and p.stat().st_size > 0)
        if src_dir.is_dir()
        else []
    )
    if not csv_files:
        if offline:
            c_pq = paths.external_dir / "az_vr_county.parquet"
            d_pq = paths.external_dir / "az_vr_district.parquet"
            c_rec_meta = verify_parquet_receipt(c_pq)
            d_rec_meta = verify_parquet_receipt(d_pq)
            c_odcs = c_pq.with_suffix(".odcs.json")
            if not c_odcs.is_file():
                write_odcs_contract(
                    build_odcs_contract_from_parquet(c_pq, DATASET_SPECS["az_vr_county"]), c_odcs
                )
            d_odcs = d_pq.with_suffix(".odcs.json")
            if not d_odcs.is_file():
                write_odcs_contract(
                    build_odcs_contract_from_parquet(d_pq, DATASET_SPECS["az_vr_district"]), d_odcs
                )
            raw_meta = c_rec_meta.get("raw_sha256")
            src_names = tuple(sorted(raw_meta)) if isinstance(raw_meta, Mapping) else ()
            return AzDirectBuildResult(
                paths=paths,
                county_parquet=c_pq,
                county_receipt=receipt_path_for(c_pq),
                county_odcs=c_odcs,
                district_parquet=d_pq,
                district_receipt=receipt_path_for(d_pq),
                district_odcs=d_odcs,
                source_files=src_names,
                row_counts={
                    "az_vr_county": int(c_rec_meta["row_count"]),
                    "az_vr_district": int(d_rec_meta["row_count"]),
                },
            )
        if not src_dir.is_dir():
            raise FileNotFoundError(
                f"Missing Tier C AZ VR harvest directory: {src_dir}. Stage harvested CSVs first."
            )
        raise FileNotFoundError(f"No harvested AZ VR CSV files found in {src_dir}.")

    eavs_lookup = load_eavs_county_lookup(data_dir)
    county_frames: list[pd.DataFrame] = []
    district_frames: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}

    for csv_file in csv_files:
        raw_shas[csv_file.name] = file_sha256(csv_file)
        c_df, d_df = parse_az_vr_csv(csv_file, eavs_lookup=eavs_lookup)
        county_frames.append(c_df)
        district_frames.append(d_df)

    county_all = apply_arrow_schema(
        pd.concat(county_frames, ignore_index=True), AZ_VR_COUNTY_SCHEMA
    )
    district_all = apply_arrow_schema(
        pd.concat(district_frames, ignore_index=True), AZ_VR_DISTRICT_SCHEMA
    )

    c_pq, c_rec = write_parquet_with_receipt(
        county_all,
        paths.external_dir / "az_vr_county.parquet",
        source_urls=[AZ_VR_SOURCE_URL],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_shas,
        extra_meta={"unique_counties": int(county_all["county_fips_2022"].nunique())},
    )
    c_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(c_pq, DATASET_SPECS["az_vr_county"]),
        c_pq.with_suffix(".odcs.json"),
    )

    d_pq, d_rec = write_parquet_with_receipt(
        district_all,
        paths.external_dir / "az_vr_district.parquet",
        source_urls=[AZ_VR_SOURCE_URL],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_shas,
    )
    d_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(d_pq, DATASET_SPECS["az_vr_district"]),
        d_pq.with_suffix(".odcs.json"),
    )

    row_counts = {"az_vr_county": len(county_all), "az_vr_district": len(district_all)}
    logger.success(f"Built AZ Tier C VR artifacts: {row_counts}")
    return AzDirectBuildResult(
        paths=paths,
        county_parquet=c_pq,
        county_receipt=c_rec,
        county_odcs=c_odcs,
        district_parquet=d_pq,
        district_receipt=d_rec,
        district_odcs=d_odcs,
        source_files=tuple(p.name for p in csv_files),
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Normalize Tier C harvested AZ VR CSVs.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--local-dir",
        type=Path,
        default=None,
        help="Directory holding harvested State-Voter-Registration-*.csv files.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify & reuse existing receipt-backed Tier C Parquets if raw absent.",
    )
    args = parser.parse_args(argv)
    build_az_vr_local(args.data_dir, local_dir=args.local_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "AZ_COUNTY_TO_FIPS",
    "AZ_VR_COUNTY_SCHEMA",
    "AZ_VR_DISTRICT_SCHEMA",
    "AZ_VR_SOURCE_URL",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "TIER",
    "AzDirectBuildResult",
    "build_az_vr_local",
    "main",
    "map_az_county_to_fips",
    "parse_az_vr_csv",
]
