"""Tier C hybrid connector for Census 2020 AIANNH-Tract overlap & 2020-2024 CVAP Special Tabulation.

P0 Live Fix: ACS ``B29001C`` returns HTTP 404 on ``www2.census.gov``. Instead, this connector joins:
1. Census 2020 AIANNH-to-Tract Relationship File (``tab20_aiannh20_tract20_natl.txt``, ~7.99 MB,
   pipe-delimited, UTF-8 BOM) — filters ``GEOID_AIANNH_20 != ""`` for tribal overlaps while keeping
   every tract's ``AREALAND_TRACT_20`` denominator.
2. Census 2020-2024 CVAP Special Tabulation ZIP (``CVAP_2020-2024_ACS_csv_files.zip``, ~59.06 MB,
   Tier C) — stream-extracts ONLY ``County.csv`` and ``Tract.csv`` via ``zipfile.ZipFile.open()``
   without ever unpacking ``BlockGr.csv`` (407 MB uncompressed) or other members, and shreds the
   raw ZIP after verifying sibling ``.sha256.json`` receipts when ``shred_raw=True``.

Emits two compact ``voter_aggregate`` Parquet artifacts:
- ``tribal_aiannh_county_2024.parquet``: County-level AIANNH overlap share
  (``aiannh_land_area_share``, ``aiannh_tract_cvap_share``, ``aian_cvap_est``, ``total_cvap_est``,
  ``aiannh_count``) across all U.S. counties and Puerto Rico.
- ``cvap_2020_2024_county.parquet``: Clean 13-category racial/ethnic CVAP Special Tabulation by
  county (``lnnumber`` 1..13, 5-unit rounding grid documented).
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Iterator, Sequence
import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Any
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    fetch_with_content_guard,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.cvap import race_schema_vintage_for_acs_year
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, file_sha256, find_zip_member, parse_nonneg_int

CONNECTOR_NAME: str = "equity_public_tribal_aiannh"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_public/tribal_aiannh"

AIANNH_TRACT_REL2020_URL: str = (
    "https://www2.census.gov/geo/docs/maps-data/data/rel2020/aiannh/tab20_aiannh20_tract20_natl.txt"
)
CVAP_2020_2024_ZIP_URL: str = (
    "https://www2.census.gov/programs-surveys/decennial/rdo/datasets/2024/2024-cvap/"
    "CVAP_2020-2024_ACS_csv_files.zip"
)

AIANNH_RAW_FILENAME: str = "tab20_aiannh20_tract20_natl.txt"
CVAP_ZIP_RAW_FILENAME: str = "CVAP_2020-2024_ACS_csv_files.zip"
TRIBAL_COUNTY_PARQUET_FILENAME: str = "tribal_aiannh_county_2024.parquet"
CVAP_COUNTY_PARQUET_FILENAME: str = "cvap_2020_2024_county.parquet"

CVAP_SPECIAL_TAB_ROUNDING_GRID: int = 5
CVAP_LN_TOTAL: int = 1
CVAP_LN_AIAN_ALONE: int = 3
CVAP_LN_AIAN_COMBO_SET: frozenset[int] = frozenset({3, 8, 11})
CVAP_RACE_SCHEMA_VINTAGE: str = race_schema_vintage_for_acs_year(2024)
_CT_LEGACY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
_DIM_STATE_FK = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state.",
)
_DIM_COUNTY_2022_FK = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022.",
)

TRIBAL_AIANNH_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("county_fips_vintage", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("geoname", pa.string()),
        ("has_rel2020_coverage", pa.bool_()),
        ("aiannh_count", pa.int64()),
        ("aiannh_codes", pa.string()),
        ("aiannh_names", pa.string()),
        ("county_land_area_sqm", pa.int64()),
        ("aiannh_land_area_sqm", pa.int64()),
        ("aiannh_land_area_share", pa.float64()),
        ("total_tracts_2020", pa.int64()),
        ("aiannh_overlap_tracts_2020", pa.int64()),
        ("total_cvap_est", pa.int64()),
        ("aian_cvap_est", pa.int64()),
        ("aian_alone_or_combo_cvap_est", pa.int64()),
        ("aian_cvap_share", pa.float64()),
        ("aiannh_tract_cvap_est", pa.float64()),
        ("aiannh_tract_cvap_share", pa.float64()),
        ("has_aiannh_overlap", pa.bool_()),
        ("race_schema_vintage", pa.string()),
    ]
)

CVAP_2020_2024_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("geoname", pa.string()),
        ("lnnumber", pa.int64()),
        ("lntitle", pa.string()),
        ("tot_est", pa.int64()),
        ("tot_moe", pa.int64()),
        ("adu_est", pa.int64()),
        ("adu_moe", pa.int64()),
        ("cit_est", pa.int64()),
        ("cit_moe", pa.int64()),
        ("cvap_est", pa.int64()),
        ("cvap_moe", pa.int64()),
        ("cvap_share_of_total", pa.float64()),
        ("cvap_rounding_grid", pa.int64()),
        ("race_schema_vintage", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "tribal_aiannh_county_2024": DatasetSpec(
        dataset_id="equity_public_tribal_aiannh_county_2024",
        table_name="tribal_aiannh_county_2024",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022",),
        relationships=(_DIM_COUNTY_2022_FK, _DIM_STATE_FK),
        concept_tags={
            "state_fips": "state-fips",
            "total_cvap_est": "cvap-adult-citizen",
            "aian_cvap_est": "cvap-aian-subgroup",
            "aian_alone_or_combo_cvap_est": "cvap-aian-subgroup",
            "race_schema_vintage": "race-schema-vintage",
        },
        physical_name=TRIBAL_COUNTY_PARQUET_FILENAME,
        description=(
            "County-level AIANNH tribal land-area and area-weighted tract CVAP overlap shares "
            "joined from Census 2020 rel2020 AIANNH-Tract and 2020-2024 CVAP Special Tabulation."
        ),
        caveats=(
            "Census 2020 rel2020 AIANNH-Tract uses 2020 county tract FIPS (Connecticut legacy "
            "counties 09001-09015), whereas 2020-2024 CVAP uses 2022+ Connecticut Planning "
            "Regions (09110-09190). Legacy CT county FIPS 09001-09015 are excluded from the "
            "county_fips_2022 spine to preserve dim_county_2022 FK integrity; CT Planning Regions "
            "(has_rel2020_coverage=False, including 09180 covering Mashantucket Pequot & Mohegan "
            "Reservations) emit null for aiannh_count and has_aiannh_overlap instead of "
            "false-negative 0/False.",
            "aiannh_tract_cvap_est allocates tract-level Total CVAP proportionally by "
            "tract-in-AIANNH land-area share (uniform within-tract spatial density assumption).",
            "CVAP Special Tabulation rounds estimates and MOEs to nearest 5 (Gordon 2026) and "
            "uses OMB 1997 SPD 15 race categories (race_schema_vintage='spd15_1997').",
        ),
        tags=("equity_public", "tribal", "aiannh", "cvap"),
    ),
    "cvap_2020_2024_county": DatasetSpec(
        dataset_id="equity_public_cvap_2020_2024_county",
        table_name="cvap_2020_2024_county",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022", "lnnumber"),
        relationships=(_DIM_COUNTY_2022_FK, _DIM_STATE_FK),
        concept_tags={
            "state_fips": "state-fips",
            "race_schema_vintage": "race-schema-vintage",
        },
        physical_name=CVAP_COUNTY_PARQUET_FILENAME,
        description=(
            "Census 2020-2024 ACS Citizen Voting Age Population (CVAP) Special Tabulation "
            "County.csv across all 13 race/ethnicity line numbers (lnnumber 1..13)."
        ),
        caveats=(
            "CVAP Special Tabulation applies 5-unit rounding to estimates and MOEs "
            "(cvap_rounding_grid=5), unlike unrounded Table B29001, and uses OMB 1997 SPD 15 "
            "categories (race_schema_vintage='spd15_1997').",
        ),
        tags=("equity_public", "cvap"),
    ),
}


@dataclass(frozen=True)
class TribalAiannhBuildResult:
    """Outputs and diagnostics from :func:`run_tribal_aiannh`."""

    paths: CompanionPaths
    tribal_parquet: Path
    tribal_receipt: Path
    cvap_county_parquet: Path
    cvap_county_receipt: Path
    tribal_county_rows: int
    cvap_county_rows: int
    cvap_zip_shredded: bool


def _iter_decoded_lines(binary_stream: Any) -> Iterator[str]:
    """Decode a binary line stream with UTF-8-SIG preferred and Latin-1 fallback per line."""
    first = True
    for raw_line in binary_stream:
        try:
            text = raw_line.decode("utf-8-sig" if first else "utf-8")
        except UnicodeDecodeError:
            text = raw_line.decode("latin-1")
            if first and text.startswith("\ufeff"):
                text = text[1:]
        first = False
        yield text


def parse_aiannh_tract_rel2020(
    rel_path: Path,
) -> tuple[dict[str, dict[str, Any]], dict[str, float]]:
    """Parse pipe-delimited ``tab20_aiannh20_tract20_natl.txt`` into county & tract overlap maps.

    Returns
    -------
    county_summary:
        Mapping ``county_fips_5 -> {county_land_area_sqm, aiannh_land_area_sqm,
        total_tracts_2020, aiannh_overlap_tracts_2020, aiannh_codes, aiannh_names}``.
    tract_aiannh_share:
        Mapping ``tract_geoid_11 -> fraction in [0.0, 1.0]`` for tracts with non-empty
        ``GEOID_AIANNH_20`` overlap.
    """
    source_path = Path(rel_path)
    tract_land: dict[str, int] = {}
    tract_aiannh_part: dict[str, int] = defaultdict(int)
    county_aiannh_codes: dict[str, set[str]] = defaultdict(set)
    county_aiannh_names: dict[str, set[str]] = defaultdict(set)

    with source_path.open("rb") as raw_fh:
        reader = csv.reader(_iter_decoded_lines(raw_fh), delimiter="|")
        header = next(reader, None)
        if not header:
            raise ValueError(f"Empty AIANNH-Tract relationship file: {source_path}")
        idx = {col.strip(): i for i, col in enumerate(header)}
        required = {
            "GEOID_AIANNH_20",
            "NAMELSAD_AIANNH_20",
            "GEOID_TRACT_20",
            "AREALAND_TRACT_20",
            "AREALAND_PART",
        }
        missing = sorted(required - set(idx))
        if missing:
            raise ValueError(
                f"AIANNH relationship file {source_path} missing required columns: {missing}."
            )

        i_aia_geo = idx["GEOID_AIANNH_20"]
        i_aia_name = idx["NAMELSAD_AIANNH_20"]
        i_tr_geo = idx["GEOID_TRACT_20"]
        i_tr_land = idx["AREALAND_TRACT_20"]
        i_part_land = idx["AREALAND_PART"]
        max_i = max(i_aia_geo, i_aia_name, i_tr_geo, i_tr_land, i_part_land)

        for line_no, row in enumerate(reader, start=2):
            if not row:
                continue
            if len(row) <= max_i:
                raise ValueError(
                    f"Truncated AIANNH relationship row at line {line_no} of {source_path}."
                )
            tract_geoid = row[i_tr_geo].strip()
            if not tract_geoid:
                continue
            if len(tract_geoid) < 5 or not tract_geoid[:5].isdigit():
                raise ValueError(
                    f"Malformed GEOID_TRACT_20 {tract_geoid!r} at line {line_no} of {source_path}."
                )
            tr_land_val = parse_nonneg_int(row[i_tr_land]) or 0
            if tract_geoid not in tract_land:
                tract_land[tract_geoid] = tr_land_val
            else:
                tract_land[tract_geoid] = max(tract_land[tract_geoid], tr_land_val)

            aiannh_code = row[i_aia_geo].strip()
            if aiannh_code != "":
                part_land_val = parse_nonneg_int(row[i_part_land]) or 0
                tract_aiannh_part[tract_geoid] += part_land_val
                county5 = tract_geoid[:5]
                county_aiannh_codes[county5].add(aiannh_code)
                aia_name = row[i_aia_name].strip()
                if aia_name:
                    county_aiannh_names[county5].add(aia_name)

    county_summary: dict[str, dict[str, Any]] = {}
    tract_aiannh_share: dict[str, float] = {}

    for tract_geoid, tr_land_sqm in tract_land.items():
        county5 = tract_geoid[:5]
        entry = county_summary.get(county5)
        if entry is None:
            entry = {
                "county_land_area_sqm": 0,
                "aiannh_land_area_sqm": 0,
                "total_tracts_2020": 0,
                "aiannh_overlap_tracts_2020": 0,
                "aiannh_codes": sorted(county_aiannh_codes.get(county5, set())),
                "aiannh_names": sorted(county_aiannh_names.get(county5, set())),
            }
            county_summary[county5] = entry
        entry["county_land_area_sqm"] += tr_land_sqm
        entry["total_tracts_2020"] += 1

        raw_part = tract_aiannh_part.get(tract_geoid, 0)
        if raw_part > 0 or tract_geoid in tract_aiannh_part:
            # Cap per-tract overlap at tract land area so overlapping joint-use tribal areas
            # never produce shares > 1.0.
            eff_part = min(raw_part, tr_land_sqm) if tr_land_sqm > 0 else 0
            entry["aiannh_land_area_sqm"] += eff_part
            entry["aiannh_overlap_tracts_2020"] += 1
            if tr_land_sqm > 0 and eff_part > 0:
                tract_aiannh_share[tract_geoid] = min(1.0, float(eff_part) / float(tr_land_sqm))
            elif tract_geoid in tract_aiannh_part and tr_land_sqm == 0:
                # Water-only tract overlapping AIANNH: no land area weight.
                tract_aiannh_share[tract_geoid] = 0.0

    return county_summary, tract_aiannh_share


def _parse_cvap_county_stream(binary_stream: Any, *, description: str) -> pd.DataFrame:
    """Stream-parse CVAP Special Tabulation ``County.csv`` from an open ZIP member."""
    reader = csv.reader(_iter_decoded_lines(binary_stream))
    header = next(reader, None)
    if not header:
        raise ValueError(f"Empty {description} stream.")
    idx = {col.strip().lower(): i for i, col in enumerate(header)}
    required = {
        "geoname",
        "lntitle",
        "geoid",
        "lnnumber",
        "tot_est",
        "tot_moe",
        "adu_est",
        "adu_moe",
        "cit_est",
        "cit_moe",
        "cvap_est",
        "cvap_moe",
    }
    missing = sorted(required - set(idx))
    if missing:
        raise ValueError(f"{description} missing required column(s): {missing}.")

    rows: list[dict[str, Any]] = []
    county_total_cvap: dict[str, int] = {}
    prefix = "0500000US"

    for line_no, row in enumerate(reader, start=2):
        if not row:
            continue
        geoid = row[idx["geoid"]].strip()
        if not geoid.startswith(prefix):
            continue
        fips5 = geoid[len(prefix) :]
        if len(fips5) != 5 or not fips5.isdigit():
            raise ValueError(f"Malformed County CVAP geoid {geoid!r} at line {line_no}.")
        lnnumber = parse_nonneg_int(row[idx["lnnumber"]], field_name="lnnumber", context=geoid)
        assert lnnumber is not None
        cvap_est = parse_nonneg_int(row[idx["cvap_est"]])
        if lnnumber == CVAP_LN_TOTAL and cvap_est is not None:
            county_total_cvap[fips5] = cvap_est
        st_fips = fips5[:2]
        rows.append(
            {
                "county_fips_2022": fips5,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                "geoname": row[idx["geoname"]].strip() or None,
                "lnnumber": lnnumber,
                "lntitle": row[idx["lntitle"]].strip() or None,
                "tot_est": parse_nonneg_int(row[idx["tot_est"]]),
                "tot_moe": parse_nonneg_int(row[idx["tot_moe"]]),
                "adu_est": parse_nonneg_int(row[idx["adu_est"]]),
                "adu_moe": parse_nonneg_int(row[idx["adu_moe"]]),
                "cit_est": parse_nonneg_int(row[idx["cit_est"]]),
                "cit_moe": parse_nonneg_int(row[idx["cit_moe"]]),
                "cvap_est": cvap_est,
                "cvap_moe": parse_nonneg_int(row[idx["cvap_moe"]]),
                "cvap_share_of_total": np.nan,
                "cvap_rounding_grid": CVAP_SPECIAL_TAB_ROUNDING_GRID,
                "race_schema_vintage": CVAP_RACE_SCHEMA_VINTAGE,
            }
        )

    for rec in rows:
        tot = county_total_cvap.get(str(rec["county_fips_2022"]))
        est = rec["cvap_est"]
        if tot is not None and tot > 0 and est is not None:
            rec["cvap_share_of_total"] = float(est) / float(tot)

    df = apply_arrow_schema(pd.DataFrame(rows), CVAP_2020_2024_COUNTY_SCHEMA)
    if not df.empty:
        df = df.sort_values(["county_fips_2022", "lnnumber"], kind="mergesort").reset_index(
            drop=True
        )
    return df


def _stream_cvap_tract_aiannh_totals(
    binary_stream: Any,
    tract_aiannh_share: dict[str, float],
    *,
    description: str,
) -> tuple[dict[str, float], dict[str, int]]:
    """Stream ``Tract.csv`` (``lnnumber == 1`` only) to compute county AIANNH tract CVAP."""
    reader = csv.reader(_iter_decoded_lines(binary_stream))
    header = next(reader, None)
    if not header:
        raise ValueError(f"Empty {description} stream.")
    idx = {col.strip().lower(): i for i, col in enumerate(header)}
    required = {"geoid", "lnnumber", "cvap_est"}
    missing = sorted(required - set(idx))
    if missing:
        raise ValueError(f"{description} missing required column(s): {missing}.")

    i_geo = idx["geoid"]
    i_ln = idx["lnnumber"]
    i_cvap = idx["cvap_est"]
    prefix = "1400000US"

    county_aiannh_cvap: dict[str, float] = defaultdict(float)
    county_tract_total_cvap: dict[str, int] = defaultdict(int)

    for row in reader:
        if not row or len(row) <= max(i_geo, i_ln, i_cvap):
            continue
        if row[i_ln].strip() != str(CVAP_LN_TOTAL):
            continue
        geoid = row[i_geo].strip()
        if not geoid.startswith(prefix):
            continue
        tract11 = geoid[len(prefix) :]
        if len(tract11) != 11 or not tract11.isdigit():
            continue
        cvap_val = parse_nonneg_int(row[i_cvap])
        if cvap_val is None:
            continue
        county5 = tract11[:5]
        county_tract_total_cvap[county5] += cvap_val
        share = tract_aiannh_share.get(tract11, 0.0)
        if share > 0.0:
            county_aiannh_cvap[county5] += float(cvap_val) * share

    return dict(county_aiannh_cvap), dict(county_tract_total_cvap)


def parse_tribal_aiannh_and_cvap(
    rel_path: Path,
    cvap_zip_path: Path,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Stream-join rel2020 AIANNH-Tract and CVAP ZIP (``County.csv`` + ``Tract.csv`` only)."""
    county_rel, tract_share = parse_aiannh_tract_rel2020(rel_path)

    with zipfile.ZipFile(Path(cvap_zip_path), "r") as zf:
        county_member = find_zip_member(
            zf,
            basename="County.csv",
            description=f"CVAP ZIP {cvap_zip_path}",
        )
        tract_member = find_zip_member(
            zf,
            basename="Tract.csv",
            description=f"CVAP ZIP {cvap_zip_path}",
        )
        with zf.open(county_member, "r") as c_stream:
            cvap_county_df = _parse_cvap_county_stream(
                c_stream,
                description=f"{cvap_zip_path}:{county_member}",
            )
        with zf.open(tract_member, "r") as t_stream:
            county_aiannh_cvap, county_tract_tot_cvap = _stream_cvap_tract_aiannh_totals(
                t_stream,
                tract_share,
                description=f"{cvap_zip_path}:{tract_member}",
            )

    # Extract county CVAP totals and AIAN CVAP counts from cvap_county_df
    county_geoname: dict[str, str | None] = {}
    county_tot_cvap: dict[str, int | None] = {}
    county_aian_cvap: dict[str, int | None] = {}
    county_aian_combo_cvap: dict[str, int] = defaultdict(int)
    county_has_combo_row: set[str] = set()

    if not cvap_county_df.empty:
        for row in cvap_county_df.itertuples(index=False):
            c5 = str(row.county_fips_2022)
            ln = int(row.lnnumber)
            est = None if pd.isna(row.cvap_est) else int(row.cvap_est)
            if c5 not in county_geoname and not pd.isna(row.geoname):
                county_geoname[c5] = str(row.geoname)
            if ln == CVAP_LN_TOTAL:
                county_tot_cvap[c5] = est
            elif ln == CVAP_LN_AIAN_ALONE:
                county_aian_cvap[c5] = est
            if ln in CVAP_LN_AIAN_COMBO_SET and est is not None:
                county_aian_combo_cvap[c5] += est
                county_has_combo_row.add(c5)

    # Keep county_fips_2022 strictly clean (exclude legacy CT 09001-09015 from 2022 PK spine
    # while keeping Island Area counties AS/GU/MP/VI whose FIPS did not change in 2022).
    all_counties = sorted((set(county_tot_cvap) | set(county_rel)) - _CT_LEGACY_FIPS)
    tribal_rows: list[dict[str, Any]] = []
    for fips5 in all_counties:
        st_fips = fips5[:2]
        rel = county_rel.get(fips5)
        land_total = int(rel["county_land_area_sqm"]) if rel is not None else None
        land_aiannh = int(rel["aiannh_land_area_sqm"]) if rel is not None else None
        if land_total is not None and land_total > 0 and land_aiannh is not None:
            land_share = min(1.0, float(land_aiannh) / float(land_total))
        else:
            land_share = np.nan

        codes = rel["aiannh_codes"] if rel is not None else None
        names = rel["aiannh_names"] if rel is not None else None
        has_rel_cov = rel is not None
        fips_vintage = "2022" if fips5 in county_tot_cvap else "2020"
        tot_cvap = county_tot_cvap.get(fips5)
        aian_cvap = county_aian_cvap.get(fips5)
        aian_combo = county_aian_combo_cvap[fips5] if fips5 in county_has_combo_row else None
        aian_share = (
            float(aian_cvap) / float(tot_cvap)
            if (aian_cvap is not None and tot_cvap is not None and tot_cvap > 0)
            else np.nan
        )

        # Area-weighted AIANNH tract CVAP
        denom_cvap = (
            tot_cvap
            if (tot_cvap is not None and tot_cvap > 0)
            else county_tract_tot_cvap.get(fips5)
        )
        if fips5 in county_aiannh_cvap:
            aiannh_tr_cvap = float(county_aiannh_cvap[fips5])
        elif rel is not None and fips5 in county_tract_tot_cvap:
            aiannh_tr_cvap = 0.0
        else:
            aiannh_tr_cvap = np.nan

        if denom_cvap is not None and denom_cvap > 0 and not np.isnan(aiannh_tr_cvap):
            aiannh_tr_share = min(1.0, float(aiannh_tr_cvap) / float(denom_cvap))
        else:
            aiannh_tr_share = np.nan

        tribal_rows.append(
            {
                "county_fips_2022": fips5,
                "county_fips_vintage": fips_vintage,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                "geoname": county_geoname.get(fips5),
                "has_rel2020_coverage": has_rel_cov,
                "aiannh_count": len(codes) if codes is not None else None,
                "aiannh_codes": "|".join(codes) if codes else None,
                "aiannh_names": "|".join(names) if names else None,
                "county_land_area_sqm": land_total,
                "aiannh_land_area_sqm": land_aiannh,
                "aiannh_land_area_share": land_share,
                "total_tracts_2020": int(rel["total_tracts_2020"]) if rel is not None else None,
                "aiannh_overlap_tracts_2020": (
                    int(rel["aiannh_overlap_tracts_2020"]) if rel is not None else None
                ),
                "total_cvap_est": tot_cvap,
                "aian_cvap_est": aian_cvap,
                "aian_alone_or_combo_cvap_est": aian_combo,
                "aian_cvap_share": aian_share,
                "aiannh_tract_cvap_est": aiannh_tr_cvap,
                "aiannh_tract_cvap_share": aiannh_tr_share,
                "has_aiannh_overlap": (bool(len(codes) > 0) if codes is not None else None),
                "race_schema_vintage": CVAP_RACE_SCHEMA_VINTAGE,
            }
        )

    tribal_df = apply_arrow_schema(pd.DataFrame(tribal_rows), TRIBAL_AIANNH_COUNTY_SCHEMA)
    if not tribal_df.empty:
        tribal_df = tribal_df.sort_values("county_fips_2022", kind="mergesort").reset_index(
            drop=True
        )
    return tribal_df, cvap_county_df


def run_tribal_aiannh(
    *,
    data_dir: Path | None = None,
    raw_rel_path: Path | None = None,
    raw_cvap_zip_path: Path | None = None,
    rel_url: str = AIANNH_TRACT_REL2020_URL,
    cvap_zip_url: str = CVAP_2020_2024_ZIP_URL,
    shred_raw: bool = True,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 180.0,
) -> TribalAiannhBuildResult:
    """Download rel2020 AIANNH + CVAP ZIP, stream-extract County/Tract, write Parquets & shred."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_tribal = paths.external_dir / TRIBAL_COUNTY_PARQUET_FILENAME
    out_cvap = paths.external_dir / CVAP_COUNTY_PARQUET_FILENAME
    managed_rel = paths.raw_dir / AIANNH_RAW_FILENAME
    managed_zip = paths.raw_dir / CVAP_ZIP_RAW_FILENAME

    if offline and raw_rel_path is None and raw_cvap_zip_path is None and not managed_zip.is_file():
        tribal_rec = verify_parquet_receipt(out_tribal)
        cvap_rec = verify_parquet_receipt(out_cvap)
        logger.info(
            f"Offline mode reused receipt-verified Tribal/CVAP Parquets: {out_tribal}, {out_cvap}"
        )
        return TribalAiannhBuildResult(
            paths=paths,
            tribal_parquet=out_tribal,
            tribal_receipt=out_tribal.with_name(f"{out_tribal.name}.sha256.json"),
            cvap_county_parquet=out_cvap,
            cvap_county_receipt=out_cvap.with_name(f"{out_cvap.name}.sha256.json"),
            tribal_county_rows=int(tribal_rec["row_count"]),
            cvap_county_rows=int(cvap_rec["row_count"]),
            cvap_zip_shredded=False,
        )

    assert_disk_headroom(paths.external_dir, min_free_gib=min_free_gib)

    if raw_rel_path is not None:
        rel_path = Path(raw_rel_path)
        rel_sha = file_sha256(rel_path)
    else:
        rel_path, rel_sha = fetch_with_content_guard(
            rel_url,
            managed_rel,
            tier="A",
            expected_kind="text",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="Census rel2020 AIANNH-Tract",
        )

    in_managed_zip = False
    if raw_cvap_zip_path is not None:
        zip_path = Path(raw_cvap_zip_path)
        zip_sha = file_sha256(zip_path)
        try:
            zip_path.resolve().relative_to(paths.raw_dir.resolve())
            in_managed_zip = True
        except ValueError:
            in_managed_zip = False
    else:
        zip_path, zip_sha = fetch_with_content_guard(
            cvap_zip_url,
            managed_zip,
            tier=CONNECTOR_TIER,
            expected_kind="zip",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="Census 2020-2024 CVAP ZIP",
        )
        in_managed_zip = True

    zip_size_bytes = int(zip_path.stat().st_size)
    tribal_df, cvap_county_df = parse_tribal_aiannh_and_cvap(rel_path, zip_path)

    raw_sha_map = {rel_path.name: rel_sha, zip_path.name: zip_sha}
    tribal_pq, tribal_rec_p = write_parquet_with_receipt(
        tribal_df,
        out_tribal,
        source_urls=[rel_url, cvap_zip_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "cvap_zip_size_bytes": zip_size_bytes,
            "counties_with_aiannh_overlap": int(tribal_df["has_aiannh_overlap"].fillna(False).sum())
            if not tribal_df.empty
            else 0,
            "counties_missing_rel2020_coverage": int(
                (~tribal_df["has_rel2020_coverage"].fillna(False)).sum()
            )
            if not tribal_df.empty
            else 0,
        },
    )
    cvap_pq, cvap_rec_p = write_parquet_with_receipt(
        cvap_county_df,
        out_cvap,
        source_urls=[cvap_zip_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={zip_path.name: zip_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "cvap_zip_size_bytes": zip_size_bytes,
            "cvap_rounding_grid": CVAP_SPECIAL_TAB_ROUNDING_GRID,
        },
    )
    verify_parquet_receipt(tribal_pq)
    verify_parquet_receipt(cvap_pq)

    shredded = False
    if shred_raw and in_managed_zip and zip_path.is_file():
        zip_path.unlink()
        shredded = True
        logger.info(
            f"Shredded transient CVAP ZIP {zip_path.name} "
            f"({zip_size_bytes / (1024 * 1024):.1f} MiB, sha256={zip_sha[:12]}...) "
            "after Parquet receipt verification."
        )

    logger.success(
        f"Tribal AIANNH + CVAP build complete: tribal_counties={len(tribal_df)}, "
        f"cvap_county_rows={len(cvap_county_df)}."
    )
    return TribalAiannhBuildResult(
        paths=paths,
        tribal_parquet=tribal_pq,
        tribal_receipt=tribal_rec_p,
        cvap_county_parquet=cvap_pq,
        cvap_county_receipt=cvap_rec_p,
        tribal_county_rows=len(tribal_df),
        cvap_county_rows=len(cvap_county_df),
        cvap_zip_shredded=shredded,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build county AIANNH tribal overlap and 2020-2024 CVAP Special Tab Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--raw-rel", type=Path, default=None, help="Optional local rel2020 .txt.")
    parser.add_argument("--raw-cvap-zip", type=Path, default=None, help="Optional local CVAP .zip.")
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient CVAP ZIP instead of shredding after Parquet receipt verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_tribal_aiannh(
        data_dir=args.data_dir,
        raw_rel_path=args.raw_rel,
        raw_cvap_zip_path=args.raw_cvap_zip,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "AIANNH_TRACT_REL2020_URL",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "CVAP_2020_2024_COUNTY_SCHEMA",
    "CVAP_2020_2024_ZIP_URL",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "TRIBAL_AIANNH_COUNTY_SCHEMA",
    "TribalAiannhBuildResult",
    "parse_aiannh_tract_rel2020",
    "parse_tribal_aiannh_and_cvap",
    "run_tribal_aiannh",
]

if __name__ == "__main__":
    main()
