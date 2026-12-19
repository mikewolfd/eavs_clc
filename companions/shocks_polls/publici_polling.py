"""Tier A connector for Center for Public Integrity (`PublicI/us-polling-places`) 2012-2020 data.

Ingests the standardized ``data/*/output/*.csv`` polling-place dataset across 39 states (161 CSV
files sharing an identical 15-column schema) from the ``PublicI/us-polling-places`` archive
(branch ``update-2020``).

Critical upstream guardrails:
1. **Strict ``data/*/output/*.csv`` ingestion ONLY:**
   Never ingests ``data/*/input/`` (which mixes heterogeneous raw TSVs, PDFs, and pre-cleaned state
   exports). Any archive member or file path outside ``data/<state>/output/<file>.csv`` is skipped.
2. **No ``county_fips`` or ``lat/lon`` in raw source:**
   PublicI provides normalized text addresses without geocodes or FIPS codes. This connector parses
   ``facility_street_address``, ``facility_city``, and 5-digit ``facility_zip`` cleanly, normalizes
   ``(Year, State_Abbr, jurisdiction_name)``, and emits BOTH:
   - Site-level table (``publici_polling_sites.parquet``, ``entity_grain="public_facility"``)
   - Jurisdiction x election-year site-count panel
     (``publici_polling_jurisdiction_panel.parquet``, ``entity_grain="voter_aggregate"``),
     reporting both total precinct-assignment rows and deduplicated physical ``distinct_site_count``
     so multi-precinct polling facilities are not double-counted.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Sequence
import csv
import io
from pathlib import Path, PurePosixPath
import re
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "publici_polling"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "public_facility"
CONNECTOR_SUBDIR: str = "shocks_polls/publici_polling"

PUBLICI_REPO_URL: str = "https://github.com/PublicI/us-polling-places"
PUBLICI_ARCHIVE_ZIP_URL: str = (
    "https://github.com/PublicI/us-polling-places/archive/refs/heads/update-2020.zip"
)
PUBLICI_ARCHIVE_FILENAME: str = "us-polling-places-update-2020.zip"
PUBLICI_SITES_PARQUET_NAME: str = "publici_polling_sites.parquet"
PUBLICI_PANEL_PARQUET_NAME: str = "publici_polling_jurisdiction_panel.parquet"

PUBLICI_EXPECTED_COLUMNS: tuple[str, ...] = (
    "election_date",
    "state",
    "county_name",
    "jurisdiction",
    "jurisdiction_type",
    "precinct_id",
    "precinct_name",
    "polling_place_id",
    "location_type",
    "name",
    "address",
    "notes",
    "source",
    "source_date",
    "source_notes",
)
_PUBLICI_REQUIRED_COLUMNS: frozenset[str] = frozenset(
    {"election_date", "state", "jurisdiction", "name", "address"}
)

_WS_RE = re.compile(r"\s+")
_YEAR_RE = re.compile(r"\b((?:19|20)\d{2})\b")
_ZIP_RE = re.compile(r"\b(\d{5})(?:-\d{4})?\s*$")
_STATE_ZIP_TAIL_RE = re.compile(r"^(?:(.*?)[,\s]+)?([A-Za-z]{2})\s+(\d{5})(?:-\d{4})?\s*$")
_ZIP_ONLY_TAIL_RE = re.compile(r"^(?:(.*?)[,\s]+)?(\d{5})(?:-\d{4})?\s*$")
_STATE_ONLY_TAIL_RE = re.compile(r"^(.*?)\s+([A-Za-z]{2})\s*$")

PUBLICI_SITES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_name", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("jurisdiction_type", pa.string()),
    ("precinct_id", pa.string()),
    ("precinct_name", pa.string()),
    ("polling_place_id", pa.string()),
    ("location_type", pa.string()),
    ("facility_name", pa.string()),
    ("facility_street_address", pa.string()),
    ("facility_city", pa.string()),
    ("facility_state", pa.string()),
    ("facility_zip", pa.string()),
    ("source", pa.string()),
    ("source_date", pa.string()),
    ("source_file", pa.string()),
)

PUBLICI_PANEL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("county_name", pa.string()),
    ("jurisdiction_type", pa.string()),
    ("distinct_site_count", pa.int64()),
    ("precinct_assignment_rows", pa.int64()),
    ("distinct_precinct_count", pa.int64()),
    ("election_dates", pa.string()),
    ("location_types", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "publici_polling_sites": DatasetSpec(
        dataset_id="shocks_polls_publici_polling_sites",
        table_name="publici_polling_sites",
        tier="A",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        concept_tags={"facility_name": "polling-place-site"},
        caveats=(
            "Ingests strictly data/*/output/*.csv (excludes heterogeneous data/*/input/ files).",
            "Raw PublicI CSVs omit county_fips and lat/lon coordinates; addresses are parsed "
            "into street/city/zip components.",
            "Rows represent precinct-to-polling-place assignments; multiple precincts may share "
            "one physical building.",
        ),
        description=(
            "Normalized PublicI/us-polling-places (2012-2020, 39 states) site-level polling "
            "location table."
        ),
        physical_name=PUBLICI_SITES_PARQUET_NAME,
        tags=("polling_places", "publici", "historical"),
    ),
    "publici_polling_jurisdiction_panel": DatasetSpec(
        dataset_id="shocks_polls_publici_polling_jurisdiction_panel",
        table_name="publici_polling_jurisdiction_panel",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "State_Abbr", "jurisdiction_name"),
        caveats=(
            "Covers the 39 states published in PublicI/us-polling-places (2012-2020); state "
            "coverage varies by election cycle.",
            "distinct_site_count deduplicates physical facilities by normalized "
            "(facility_name, facility_street_address, facility_zip).",
        ),
        description=(
            "Jurisdiction x election-year polling-site count panel aggregated from "
            "PublicI/us-polling-places output CSVs."
        ),
        physical_name=PUBLICI_PANEL_PARQUET_NAME,
        tags=("polling_places", "publici", "panel"),
    ),
}


def _collapse_ws(value: object) -> str | None:
    text = clean_opt_str_scalar(value)
    if text is None:
        return None
    collapsed = _WS_RE.sub(" ", text).strip()
    return collapsed or None


def is_publici_output_csv_path(path_str: str) -> bool:
    """Return True strictly for `data/<state>/output/<file>.csv` (never `data/*/input/`)."""
    norm = str(path_str).replace("\\", "/").strip()
    if not norm or norm.endswith("/"):
        return False
    parts = [p for p in PurePosixPath(norm).parts if p not in {"", "/", "."}]
    if not parts:
        return False
    if any(p == "__MACOSX" or p.startswith("._") for p in parts):
        return False
    low_parts = [p.lower() for p in parts]
    if "input" in low_parts:
        return False
    for idx, part in enumerate(low_parts):
        if part == "data" and idx + 3 == len(parts) - 1:
            state_slug = parts[idx + 1]
            stage_dir = low_parts[idx + 2]
            filename = parts[idx + 3]
            if (
                state_slug
                and stage_dir == "output"
                and not filename.startswith(".")
                and filename.lower().endswith(".csv")
            ):
                return True
    return False


def parse_us_address_parts(raw_address: object) -> tuple[str | None, str | None, str | None]:
    """Parse combined US address text into `(street_address, city, zip5)` best-effort."""
    addr = _collapse_ws(raw_address)
    if addr is None:
        return (None, None, None)

    parts = [p.strip() for p in addr.split(",") if p.strip()]
    if not parts:
        return (None, None, None)
    if len(parts) == 1:
        zip_match = _ZIP_RE.search(parts[0])
        zip5 = zip_match.group(1) if zip_match else None
        return (parts[0], None, zip5)

    last = parts[-1]
    zip5: str | None = None
    city: str | None = None
    street_parts = parts[:-1]

    m_tail = _STATE_ZIP_TAIL_RE.match(last)
    m_zip_only = None if m_tail else _ZIP_ONLY_TAIL_RE.match(last)
    if m_tail:
        before_st_zip = (m_tail.group(1) or "").strip(" ,")
        zip5 = m_tail.group(3)
        if before_st_zip:
            city = before_st_zip
        elif len(street_parts) >= 2:
            city = street_parts[-1]
            street_parts = street_parts[:-1]
    elif m_zip_only:
        before_zip = (m_zip_only.group(1) or "").strip(" ,")
        zip5 = m_zip_only.group(2)
        if before_zip:
            city = before_zip
        elif len(street_parts) >= 2:
            city = street_parts[-1]
            street_parts = street_parts[:-1]
    else:
        m_st_only = _STATE_ONLY_TAIL_RE.match(last)
        if m_st_only and len(m_st_only.group(2)) == 2 and m_st_only.group(2).isalpha():
            before_st = m_st_only.group(1).strip(" ,")
            if before_st:
                city = before_st
            elif len(street_parts) >= 2:
                city = street_parts[-1]
                street_parts = street_parts[:-1]
        elif len(last) == 2 and last.isalpha() and len(street_parts) >= 2:
            city = street_parts[-1]
            street_parts = street_parts[:-1]
        elif len(parts) >= 2:
            city = last

    street = ", ".join(street_parts).strip() or addr
    return (street or None, city or None, zip5)


def _extract_year(election_date: str | None, source_file: str) -> int | None:
    for candidate in (election_date, source_file):
        if not candidate:
            continue
        match = _YEAR_RE.search(candidate)
        if match:
            return int(match.group(1))
    return None


def _ingest_publici_csv_streams(
    csv_streams: Iterable[tuple[str, io.TextIOBase]],
    *,
    states: Sequence[str] | None = None,
    years: Sequence[int] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    allowed_states = (
        {str(s).strip().upper() for s in states if str(s).strip()} if states is not None else None
    )
    allowed_years = {int(y) for y in years} if years is not None else None

    rows: list[dict[str, Any]] = []
    files_ingested: list[str] = []

    for rel_name, stream in csv_streams:
        reader = csv.DictReader(stream)
        if not reader.fieldnames:
            continue
        clean_fields = [f.lstrip("\ufeff").strip() for f in reader.fieldnames]
        reader.fieldnames = clean_fields
        missing = sorted(_PUBLICI_REQUIRED_COLUMNS - set(clean_fields))
        if missing:
            raise ValueError(
                f"PublicI output CSV {rel_name} missing required column(s) {missing}; "
                f"found={clean_fields!r}."
            )
        files_ingested.append(rel_name)

        for raw in reader:
            st_raw = _collapse_ws(raw.get("state"))
            if not st_raw:
                continue
            st_abbr = st_raw.upper()
            if len(st_abbr) != 2 or not st_abbr.isalpha():
                continue
            if allowed_states is not None and st_abbr not in allowed_states:
                continue

            elec_dt = _collapse_ws(raw.get("election_date"))
            year = _extract_year(elec_dt, rel_name)
            if year is None:
                continue
            if allowed_years is not None and year not in allowed_years:
                continue

            county_name = _collapse_ws(raw.get("county_name"))
            juris = _collapse_ws(raw.get("jurisdiction")) or county_name
            street, city, zip5 = parse_us_address_parts(raw.get("address"))
            fac_name = _collapse_ws(raw.get("name"))
            if not fac_name and not street:
                continue

            rows.append(
                {
                    "Year": year,
                    "election_date": elec_dt,
                    "State_Abbr": st_abbr,
                    "county_name": county_name,
                    "jurisdiction_name": juris,
                    "jurisdiction_type": _collapse_ws(raw.get("jurisdiction_type")),
                    "precinct_id": _collapse_ws(raw.get("precinct_id")),
                    "precinct_name": _collapse_ws(raw.get("precinct_name")),
                    "polling_place_id": _collapse_ws(raw.get("polling_place_id")),
                    "location_type": _collapse_ws(raw.get("location_type")),
                    "facility_name": fac_name,
                    "facility_street_address": street,
                    "facility_city": city,
                    "facility_state": st_abbr,
                    "facility_zip": zip5,
                    "source": _collapse_ws(raw.get("source")),
                    "source_date": _collapse_ws(raw.get("source_date")),
                    "source_file": rel_name,
                }
            )

    sites_df = apply_arrow_schema(pd.DataFrame(rows), PUBLICI_SITES_SCHEMA)
    if not sites_df.empty:
        sites_df["State_Abbr"] = normalize_state_abbr(sites_df["State_Abbr"])
        sites_df = sites_df.sort_values(
            ["Year", "State_Abbr", "jurisdiction_name", "facility_name", "facility_street_address"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)

    panel_df = build_publici_jurisdiction_panel(sites_df)
    meta = {
        "files_ingested_count": len(files_ingested),
        "states_count": int(sites_df["State_Abbr"].nunique()) if not sites_df.empty else 0,
        "years": sorted(int(y) for y in sites_df["Year"].dropna().unique().tolist())
        if not sites_df.empty
        else [],
    }
    return sites_df, panel_df, meta


def build_publici_jurisdiction_panel(sites_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate PublicI site rows into a jurisdiction x election-year site-count panel."""
    if sites_df.empty:
        return apply_arrow_schema(pd.DataFrame(), PUBLICI_PANEL_SCHEMA)

    grouped: dict[tuple[int, str, str], dict[str, Any]] = {}
    for rec in sites_df.to_dict(orient="records"):
        yr = rec.get("Year")
        st = clean_opt_str_scalar(rec.get("State_Abbr"))
        jname_raw = clean_opt_str_scalar(rec.get("jurisdiction_name"))
        if yr is None or pd.isna(yr) or not st:
            continue
        jname_key = (
            _WS_RE.sub(" ", jname_raw).upper() if jname_raw else "(UNSPECIFIED_JURISDICTION)"
        )
        key = (int(yr), st.upper(), jname_key)
        bucket = grouped.get(key)
        if bucket is None:
            bucket = {
                "county_name": clean_opt_str_scalar(rec.get("county_name")),
                "jurisdiction_type": clean_opt_str_scalar(rec.get("jurisdiction_type")),
                "rows": 0,
                "sites": set(),
                "precincts": set(),
                "election_dates": set(),
                "location_types": set(),
            }
            grouped[key] = bucket
        bucket["rows"] += 1
        if bucket["county_name"] is None:
            bucket["county_name"] = clean_opt_str_scalar(rec.get("county_name"))
        if bucket["jurisdiction_type"] is None:
            bucket["jurisdiction_type"] = clean_opt_str_scalar(rec.get("jurisdiction_type"))

        fname = (clean_opt_str_scalar(rec.get("facility_name")) or "").upper()
        faddr = (clean_opt_str_scalar(rec.get("facility_street_address")) or "").upper()
        fzip = clean_opt_str_scalar(rec.get("facility_zip")) or ""
        if fname or faddr:
            bucket["sites"].add((fname, faddr, fzip))

        prec = clean_opt_str_scalar(rec.get("precinct_id")) or clean_opt_str_scalar(
            rec.get("precinct_name")
        )
        if prec:
            bucket["precincts"].add(prec.upper())

        edate = clean_opt_str_scalar(rec.get("election_date"))
        if edate:
            bucket["election_dates"].add(edate)
        ltype = clean_opt_str_scalar(rec.get("location_type"))
        if ltype:
            bucket["location_types"].add(ltype)

    panel_rows: list[dict[str, Any]] = []
    for (yr, st, jname_key), b in sorted(grouped.items()):
        panel_rows.append(
            {
                "Year": yr,
                "State_Abbr": st,
                "jurisdiction_name": jname_key,
                "county_name": b["county_name"],
                "jurisdiction_type": b["jurisdiction_type"],
                "distinct_site_count": len(b["sites"]),
                "precinct_assignment_rows": b["rows"],
                "distinct_precinct_count": len(b["precincts"]),
                "election_dates": "; ".join(sorted(b["election_dates"])) or None,
                "location_types": "; ".join(sorted(b["location_types"])) or None,
            }
        )
    panel_df = apply_arrow_schema(pd.DataFrame(panel_rows), PUBLICI_PANEL_SCHEMA)
    if not panel_df.empty:
        panel_df["State_Abbr"] = normalize_state_abbr(panel_df["State_Abbr"])
    return panel_df


def parse_publici_archive_zip(
    zip_path: Path,
    *,
    states: Sequence[str] | None = None,
    years: Sequence[int] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """Parse strictly `data/*/output/*.csv` members from a PublicI repository ZIP archive."""
    target = Path(zip_path)
    with zipfile.ZipFile(target, "r") as zf:
        output_members = [m for m in sorted(zf.namelist()) if is_publici_output_csv_path(m)]
        skipped_input = sum(1 for m in zf.namelist() if "/input/" in m.replace("\\", "/").lower())

        def _iter_streams() -> Iterable[tuple[str, io.TextIOBase]]:
            for member in output_members:
                with zf.open(member, "r") as raw_fh:
                    yield member, io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace")

        sites_df, panel_df, meta = _ingest_publici_csv_streams(
            _iter_streams(),
            states=states,
            years=years,
        )
        meta["skipped_input_members"] = skipped_input
    return sites_df, panel_df, meta


def parse_publici_directory(
    root_dir: Path,
    *,
    states: Sequence[str] | None = None,
    years: Sequence[int] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """Parse strictly `data/*/output/*.csv` files from a local PublicI directory tree."""
    root = Path(root_dir)
    all_files = sorted(p for p in root.rglob("*") if p.is_file())
    output_files = [
        p for p in all_files if is_publici_output_csv_path(p.relative_to(root).as_posix())
    ]
    skipped_input = sum(
        1 for p in all_files if "/input/" in f"/{p.relative_to(root).as_posix().lower()}"
    )

    def _iter_streams() -> Iterable[tuple[str, io.TextIOBase]]:
        for path in output_files:
            rel = path.relative_to(root).as_posix()
            with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                yield rel, fh

    sites_df, panel_df, meta = _ingest_publici_csv_streams(
        _iter_streams(),
        states=states,
        years=years,
    )
    meta["skipped_input_files"] = skipped_input
    return sites_df, panel_df, meta


def fetch_publici_polling_places(
    *,
    data_dir: Path | None = None,
    url: str = PUBLICI_ARCHIVE_ZIP_URL,
    states: Sequence[str] | None = None,
    years: Sequence[int] | None = None,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Path]]:
    """Fetch PublicI `us-polling-places` archive and emit site-level + jurisdiction panel tables."""
    paths = paths_for(data_dir, tier="A", subdir=CONNECTOR_SUBDIR)
    sites_pq = paths.external_dir / PUBLICI_SITES_PARQUET_NAME
    panel_pq = paths.external_dir / PUBLICI_PANEL_PARQUET_NAME
    raw_zip = paths.raw_dir / PUBLICI_ARCHIVE_FILENAME

    if (
        offline
        and sites_pq.is_file()
        and panel_pq.is_file()
        and receipt_path_for(sites_pq).is_file()
        and receipt_path_for(panel_pq).is_file()
    ):
        verify_parquet_receipt(sites_pq)
        verify_parquet_receipt(panel_pq)
        return (
            pd.read_parquet(sites_pq),
            pd.read_parquet(panel_pq),
            {
                "sites_parquet": sites_pq,
                "sites_receipt": receipt_path_for(sites_pq),
                "panel_parquet": panel_pq,
                "panel_receipt": receipt_path_for(panel_pq),
            },
        )

    zip_path, raw_sha = fetch_with_content_guard(
        url,
        raw_zip,
        tier="A",
        expected_kind="zip",
        offline=offline,
        transport=transport,
        timeout=timeout,
        label="PublicI us-polling-places archive",
    )
    sites_df, panel_df, meta = parse_publici_archive_zip(zip_path, states=states, years=years)

    sites_target, sites_rec = write_parquet_with_receipt(
        sites_df,
        sites_pq,
        source_urls=[url],
        entity_grain="public_facility",
        tier="A",
        raw_sha256=raw_sha,
        extra_meta=meta,
    )
    panel_target, panel_rec = write_parquet_with_receipt(
        panel_df,
        panel_pq,
        source_urls=[url],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256=raw_sha,
        extra_meta=meta,
    )
    logger.success(
        f"Saved {len(sites_df):,} PublicI polling rows ({len(panel_df):,} jurisdiction x year "
        f"panel rows) from {meta['files_ingested_count']} output CSVs."
    )
    return (
        sites_df,
        panel_df,
        {
            "sites_parquet": sites_target,
            "sites_receipt": sites_rec,
            "panel_parquet": panel_target,
            "panel_receipt": panel_rec,
        },
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and normalize PublicI/us-polling-places (2012-2020) output CSVs."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory override.")
    parser.add_argument("--states", nargs="+", default=None, help="Optional 2-letter state filter.")
    parser.add_argument("--years", nargs="+", type=int, default=None, help="Optional year filter.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: require cached archive or receipt-backed Parquet outputs.",
    )
    args = parser.parse_args(argv)
    fetch_publici_polling_places(
        data_dir=args.data_dir,
        states=args.states,
        years=args.years,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
