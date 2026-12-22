"""Tier A zero-R connector for Local Elections in America (LDE, OSF node `mv5e6`).

Fetches the CSV artifacts directly from Open Science Framework without any R
runtime dependency:

- ``ledb_candidatelevel.csv`` (~26.7 MB, ``https://osf.io/download/tbwzd/``)
- ``places_geocoded.csv`` (~110 KB, ``https://osf.io/download/dqxhm/``)
- Optional 5 constituency-level CSVs discovered via OSF API v2 pagination
  (``links.next``, paced ``>= 1.0s``) under ``Replication/constituency level data/``.

Critical schema & privacy rules:
1. **Multi-level FIPS normalization:** LDE mixes unpadded 4-5 digit county FIPS
   (e.g. ``1001`` -> ``"01001"``), 6-7 digit Census PLACE / NCES school-district
   codes (e.g. ``103076`` -> ``"0103076"``, ``3651000``), and rare synthetic
   county labels (e.g. ``NC_Dutchess``). Only genuine 4-5 digit numeric county
   codes populate ``county_fips_2022``; 6-7 digit municipal/school codes populate
   ``place_or_district_fips``, and every row preserves ``raw_geo_fips``.
2. **Dual-grain outputs:**
   - ``lde_candidates.parquet`` (``public_official`` grain): maps ``full_name``,
     ``firstname``, and ``lastname`` to ``candidate_name``,
     ``candidate_first_name``, and ``candidate_last_name`` before PII verification.
   - ``lde_competitiveness_turnover.parquet`` & ``lde_places_geocoded.parquet``
     (``voter_aggregate`` grain): strictly zero personal columns; summarizes
     contest competitiveness, winning margins, and incumbent turnover by
     jurisdiction-year.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
import re
import time
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar, is_exact_int_array

TIER: ConnectorTier = "A"
CANDIDATE_ENTITY_GRAIN: EntityGrain = "public_official"
AGGREGATE_ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "governance/lde"

OSF_NODE_ID: str = "mv5e6"
OSF_STORAGE_ROOT_URL: str = f"https://api.osf.io/v2/nodes/{OSF_NODE_ID}/files/osfstorage/"
LEDB_CANDIDATE_URL: str = "https://osf.io/download/tbwzd/"
PLACES_GEOCODED_URL: str = "https://osf.io/download/dqxhm/"
DEFAULT_PACE_SECONDS: float = 1.0

_REPLICATION_FOLDER_NAME: str = "Replication"
_CONSTITUENCY_FOLDER_NAME: str = "constituency level data"

_PURE_DIGITS_RE = re.compile(r"^\d+$")
_UNNAMED_INDEX_RE = re.compile(r"^(unnamed:\s*\d+|v\d+)?$", re.IGNORECASE)

_STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "AMERICAN SAMOA": "AS",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "GUAM": "GU",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "NORTHERN MARIANA ISLANDS": "MP",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "U.S. VIRGIN ISLANDS": "VI",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGIN ISLANDS": "VI",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
}

_CANDIDATE_INT_COLS: frozenset[str] = frozenset({"Year", "election_month", "votes", "n_winners"})
_CANDIDATE_FLOAT_COLS: frozenset[str] = frozenset(
    {
        "vote_share",
        "contributor_cfscore",
        "prob_democrat",
        "prob_republican",
        "prob_female",
        "prob_male",
        "prob_black",
        "prob_white",
        "prob_hispanic",
        "prob_asian",
        "prob_other",
    }
)

COMPETITIVENESS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("place_or_district_fips", pa.string()),
        ("canonical_geo_id", pa.string()),
        ("geo_name", pa.string()),
        ("contest_count", pa.int64()),
        ("candidate_count", pa.int64()),
        ("contested_contest_count", pa.int64()),
        ("contested_share", pa.float64()),
        ("mean_winner_vote_share", pa.float64()),
        ("mean_winning_margin", pa.float64()),
        ("incumbent_ran_contest_count", pa.int64()),
        ("incumbent_lost_contest_count", pa.int64()),
        ("incumbent_turnover_rate", pa.float64()),
        ("dem_winner_share", pa.float64()),
        ("rep_winner_share", pa.float64()),
    ]
)

PLACES_GEOCODED_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("place_or_district_fips", pa.string()),
        ("raw_geo_fips", pa.string()),
        ("geo_name", pa.string()),
        ("geo_type", pa.string()),
        ("population_2020", pa.int64()),
        ("election_count", pa.int64()),
        ("lng", pa.float64()),
        ("lat", pa.float64()),
    ]
)

LDE_CANDIDATES_CORE_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("place_or_district_fips", pa.string()),
        ("raw_geo_fips", pa.string()),
        ("geo_name", pa.string()),
        ("ledb_candid", pa.string()),
        ("candidate_name", pa.string()),
        ("candidate_first_name", pa.string()),
        ("candidate_last_name", pa.string()),
    ]
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

_COUNTY_2022_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_county_2022 (5-digit Census 2022+ county/equivalent FIPS)."
    ),
)

_LDE_CONSTITUENCY_FILES: tuple[tuple[str, str], ...] = (
    ("counties_constituency_data", "county constituencies"),
    ("cities_constituency_data", "municipal/city constituencies"),
    ("county_leg_districts_constituency_data", "county legislative district constituencies"),
    ("city_council_districts_constituency_data", "city council district constituencies"),
    ("schools_districts_constituency_data", "school district constituencies"),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "lde_candidates": DatasetSpec(
        dataset_id="governance_lde_candidates",
        table_name="lde_candidates",
        tier=TIER,
        origin="third_party",
        entity_grain=CANDIDATE_ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        caveats=(
            "public_official grain: candidate names are prefixed (candidate_name, "
            "candidate_first_name, candidate_last_name); zero voter PII.",
            "Mixes county, municipal/place, and school-district contests: only genuine 4-5 digit "
            "county codes populate county_fips_2022; 6-7 digit codes populate "
            "place_or_district_fips.",
        ),
        description=(
            "Local Elections in America (LDE, OSF mv5e6) candidate-level local contest dataset "
            "with split county vs municipal/school FIPS normalization."
        ),
        physical_name="lde_candidates.parquet",
        tags=("governance", "lde", "local-elections", "candidates"),
    ),
    "lde_places_geocoded": DatasetSpec(
        dataset_id="governance_lde_places_geocoded",
        table_name="lde_places_geocoded",
        tier=TIER,
        origin="third_party",
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        caveats=(
            "Covers counties, cities, and school districts; county_fips_2022 is populated only "
            "for county-level geographies (municipal/school rows populate place_or_district_fips).",
        ),
        description=(
            "Geocoded local jurisdiction directory from Local Elections in America (LDE) with "
            "2020 population and election counts."
        ),
        physical_name="lde_places_geocoded.parquet",
        tags=("governance", "lde", "local-elections", "geography"),
    ),
    "lde_competitiveness_turnover": DatasetSpec(
        dataset_id="governance_lde_competitiveness_turnover",
        table_name="lde_competitiveness_turnover",
        tier=TIER,
        origin="rule",
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        caveats=(
            "Derived strictly PII-free voter_aggregate jurisdiction-year competitiveness, "
            "winning-margin, and incumbent-turnover rollup computed from lde_candidates.",
            "canonical_geo_id coalesces county_fips_2022, place_or_district_fips, and "
            "raw_geo_fips.",
        ),
        description=(
            "Jurisdiction-year local election competitiveness, contested share, winning margins, "
            "and incumbent turnover derived from LDE candidates."
        ),
        physical_name="lde_competitiveness_turnover.parquet",
        tags=("governance", "lde", "competitiveness", "turnover"),
    ),
    **{
        f"lde_{stem}": DatasetSpec(
            dataset_id=f"governance_lde_{stem}",
            table_name=f"lde_{stem}",
            tier=TIER,
            origin="third_party",
            entity_grain=AGGREGATE_ENTITY_GRAIN,
            primary_key=(),
            relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
            caveats=(
                f"Optional OSF constituency-level dataset for {label} (emitted when "
                "include_constituency=True); county_fips_2022 is populated only for county rows.",
            ),
            description=(
                f"Local Elections in America (LDE) constituency-level covariates for {label}."
            ),
            physical_name=f"lde_{stem}.parquet",
            tags=("governance", "lde", "constituency"),
        )
        for stem, label in _LDE_CONSTITUENCY_FILES
    },
}


@dataclass(frozen=True)
class OsfFileEntry:
    """One discovered CSV file inside an OSF storage folder."""

    name: str
    download_url: str
    size: int | None = None


@dataclass(frozen=True)
class LdeBuildResult:
    """Outputs and provenance receipts produced by `build_lde`."""

    paths: CompanionPaths
    candidates_parquet: Path
    candidates_receipt: Path
    places_parquet: Path
    places_receipt: Path
    competitiveness_parquet: Path
    competitiveness_receipt: Path
    constituency_parquets: dict[str, Path]
    constituency_receipts: dict[str, Path]
    row_counts: dict[str, int]


def _parse_single_lde_fips(
    raw: object,
    *,
    force_county: bool = False,
    force_place_or_district: bool = False,
) -> tuple[str | None, str | None, str | None]:
    """Return `(county_fips_2022, place_or_district_fips, raw_geo_fips)` for one LDE `fips`."""
    cleaned = clean_opt_str_scalar(raw)
    if cleaned is None:
        return None, None, None
    text = cleaned[:-2] if cleaned.endswith(".0") else cleaned
    if not _PURE_DIGITS_RE.match(text):
        # Preserve synthetic non-numeric keys (e.g. "NC_Dutchess") without crashing.
        return None, None, cleaned
    if force_county:
        if len(text) <= 5:
            return text.zfill(5), None, cleaned
        return None, None, cleaned
    if force_place_or_district:
        if len(text) <= 7:
            return None, text.zfill(7), cleaned
        return None, None, cleaned
    if len(text) <= 5:
        return text.zfill(5), None, cleaned
    if len(text) <= 7:
        return None, text.zfill(7), cleaned
    if len(text) == 10:
        return text[:5], None, cleaned
    return None, None, cleaned


def split_lde_fips_columns(
    series: pd.Series,
    *,
    force_county: bool = False,
    force_place_or_district: bool = False,
) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Split LDE `fips` Series into `(county_fips_2022, place_or_district_fips, raw_geo_fips)`."""
    county_vals: list[str | None] = []
    place_vals: list[str | None] = []
    raw_vals: list[str | None] = []
    for raw in series.tolist():
        c_fips, p_fips, r_fips = _parse_single_lde_fips(
            raw,
            force_county=force_county,
            force_place_or_district=force_place_or_district,
        )
        county_vals.append(c_fips)
        place_vals.append(p_fips)
        raw_vals.append(r_fips)
    str_dtype = pd.ArrowDtype(pa.string())
    return (
        pd.Series(county_vals, index=series.index, dtype=str_dtype),
        pd.Series(place_vals, index=series.index, dtype=str_dtype),
        pd.Series(raw_vals, index=series.index, dtype=str_dtype),
    )


def _paginate_osf_folder(
    folder_url: str,
    *,
    client: httpx.Client,
    pace_seconds: float,
    sleep_fn: Callable[[float], None],
    request_counter: list[int],
    max_pages: int = 50,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Paginate an OSF API v2 folder listing following `links.next` with polite pacing."""
    items: list[dict[str, Any]] = []
    next_url: str | None = folder_url
    seen_urls: set[str] = set()

    for _ in range(max_pages):
        if not next_url:
            break
        if next_url in seen_urls:
            raise RuntimeError(f"OSF pagination cycle detected at {next_url}.")
        seen_urls.add(next_url)
        assert_tier_a_url_safe(next_url)
        if request_counter[0] > 0 and pace_seconds > 0:
            sleep_fn(pace_seconds)
        request_counter[0] += 1

        resp = client.get(next_url, timeout=timeout)
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict):
            raise ValueError(f"Unexpected non-object JSON from OSF API {next_url}.")
        batch = payload.get("data", [])
        if not isinstance(batch, list):
            raise ValueError(f"Unexpected OSF 'data' payload from {next_url}.")
        items.extend(batch)
        links = payload.get("links")
        raw_next = links.get("next") if isinstance(links, dict) else None
        next_url = str(raw_next).strip() if isinstance(raw_next, str) and raw_next.strip() else None
    else:
        raise RuntimeError(f"OSF pagination hit max_pages={max_pages} on {folder_url}.")

    return items


def discover_constituency_csvs(
    *,
    osf_storage_root_url: str = OSF_STORAGE_ROOT_URL,
    pace_seconds: float = DEFAULT_PACE_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    max_pages: int = 50,
    timeout: float = 60.0,
) -> list[OsfFileEntry]:
    """Discover CSV files under `Replication/constituency level data/` via OSF API v2."""
    if pace_seconds < 0:
        raise ValueError(f"pace_seconds must be non-negative, got {pace_seconds!r}.")
    assert_tier_a_url_safe(osf_storage_root_url)
    request_counter = [0]

    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=transport,
    ) as client:
        root_items = _paginate_osf_folder(
            osf_storage_root_url,
            client=client,
            pace_seconds=pace_seconds,
            sleep_fn=sleep_fn,
            request_counter=request_counter,
            max_pages=max_pages,
            timeout=timeout,
        )
        rep_url = _find_child_folder_url(root_items, _REPLICATION_FOLDER_NAME)
        if rep_url is None:
            raise ValueError(
                f"OSF folder {_REPLICATION_FOLDER_NAME!r} not found under {osf_storage_root_url}."
            )

        rep_items = _paginate_osf_folder(
            rep_url,
            client=client,
            pace_seconds=pace_seconds,
            sleep_fn=sleep_fn,
            request_counter=request_counter,
            max_pages=max_pages,
            timeout=timeout,
        )
        const_url = _find_child_folder_url(rep_items, _CONSTITUENCY_FOLDER_NAME)
        if const_url is None:
            raise ValueError(f"OSF folder {_CONSTITUENCY_FOLDER_NAME!r} not found under {rep_url}.")

        const_items = _paginate_osf_folder(
            const_url,
            client=client,
            pace_seconds=pace_seconds,
            sleep_fn=sleep_fn,
            request_counter=request_counter,
            max_pages=max_pages,
            timeout=timeout,
        )

    entries: list[OsfFileEntry] = []
    for item in const_items:
        attrs = item.get("attributes") if isinstance(item, dict) else None
        links = item.get("links") if isinstance(item, dict) else None
        if not isinstance(attrs, dict) or attrs.get("kind") != "file":
            continue
        name = str(attrs.get("name") or "").strip()
        if not name.lower().endswith(".csv"):
            continue
        dl = links.get("download") if isinstance(links, dict) else None
        if not isinstance(dl, str) or not dl.strip():
            raise ValueError(f"OSF file {name!r} missing download URL.")
        dl_url = dl.strip()
        assert_tier_a_url_safe(dl_url)
        raw_size = attrs.get("size")
        size = (
            int(raw_size) if isinstance(raw_size, int) and not isinstance(raw_size, bool) else None
        )
        entries.append(OsfFileEntry(name=name, download_url=dl_url, size=size))

    return sorted(entries, key=lambda e: e.name.lower())


def _find_child_folder_url(items: Sequence[dict[str, Any]], folder_name: str) -> str | None:
    target = folder_name.strip().lower()
    for item in items:
        if not isinstance(item, dict):
            continue
        attrs = item.get("attributes")
        if not isinstance(attrs, dict) or attrs.get("kind") != "folder":
            continue
        if str(attrs.get("name") or "").strip().lower() != target:
            continue
        rels = item.get("relationships")
        files_rel = rels.get("files") if isinstance(rels, dict) else None
        rel_links = files_rel.get("links") if isinstance(files_rel, dict) else None
        related = rel_links.get("related") if isinstance(rel_links, dict) else None
        href = related.get("href") if isinstance(related, dict) else None
        if isinstance(href, str) and href.strip():
            return href.strip()
    return None


def _parse_bool_flag(
    series: pd.Series, *, true_tokens: set[str], false_tokens: set[str]
) -> pd.Series:
    vals: list[bool | None] = []
    for raw in series.tolist():
        cleaned = clean_opt_str_scalar(raw)
        if cleaned is None:
            vals.append(None)
            continue
        low = cleaned.lower()
        if low in true_tokens:
            vals.append(True)
        elif low in false_tokens:
            vals.append(False)
        else:
            vals.append(None)
    return pd.Series(vals, index=series.index, dtype=pd.ArrowDtype(pa.bool_()))


def _coerce_nullable_int(series: pd.Series) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        # Round-safe guard: leave fractional unexpected values as null rather than crashing
        num = num.where(num == np.trunc(num), np.nan)
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def _normalize_lde_state_series(series: pd.Series) -> pd.Series:
    """Normalize 2-letter codes and full state names ('Utah', 'Maryland') to `State_Abbr`."""
    mapped: list[str | None] = []
    for raw in series.tolist():
        cleaned = clean_opt_str_scalar(raw)
        if cleaned is None:
            mapped.append(None)
            continue
        upper = cleaned.upper()
        mapped.append(_STATE_NAME_TO_ABBR.get(upper, upper))
    return normalize_state_abbr(pd.Series(mapped, index=series.index))


def parse_lde_candidates(csv_path: Path) -> pd.DataFrame:
    """Parse `ledb_candidatelevel.csv` into a `public_official` Arrow DataFrame."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]

    required = {"fips", "state_abb", "year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"LDE candidate CSV {csv_path} missing required column(s): {missing}.")

    out = raw.copy()

    # Rename candidate name columns for `public_official` grain compliance!
    rename_map = {
        "full_name": "candidate_name",
        "firstname": "candidate_first_name",
        "lastname": "candidate_last_name",
        "contributor.cfscore": "contributor_cfscore",
        "bonica.cid": "bonica_cid",
        "month": "election_month",
    }
    out = out.rename(columns={k: v for k, v in rename_map.items() if k in out.columns})

    # Normalize join keys
    out["State_Abbr"] = _normalize_lde_state_series(out["state_abb"])
    out["Year"] = _coerce_nullable_int(out["year"])
    county_fips, place_fips, raw_fips = split_lde_fips_columns(out["fips"])
    out["county_fips_2022"] = county_fips
    out["place_or_district_fips"] = place_fips
    out["raw_geo_fips"] = raw_fips

    if "winner" in out.columns:
        out["winner_status"] = clean_opt_str(out["winner"]).str.lower()
        out["is_winner"] = _parse_bool_flag(
            out["winner"],
            true_tokens={"win", "winner", "1", "1.0", "true"},
            false_tokens={"lose", "loser", "0", "0.0", "false"},
        )
    if "incumbent" in out.columns:
        out["is_incumbent"] = _parse_bool_flag(
            out["incumbent"],
            true_tokens={"1", "1.0", "true", "yes", "incumbent"},
            false_tokens={"0", "0.0", "false", "no"},
        )

    # Drop superseded raw columns (including any raw unprefixed name cols)
    drop_cols = [
        c
        for c in (
            "fips",
            "state_abb",
            "year",
            "winner",
            "incumbent",
            "full_name",
            "firstname",
            "lastname",
        )
        if c in out.columns
    ]
    out = out.drop(columns=drop_cols)

    # Normalize Arrow dtypes across all remaining columns
    for col in list(out.columns):
        if col in {
            "State_Abbr",
            "Year",
            "county_fips_2022",
            "place_or_district_fips",
            "raw_geo_fips",
            "winner_status",
            "is_winner",
            "is_incumbent",
        }:
            continue
        if col in _CANDIDATE_INT_COLS:
            out[col] = _coerce_nullable_int(out[col])
        elif col in _CANDIDATE_FLOAT_COLS:
            out[col] = (
                pd.to_numeric(out[col], errors="coerce")
                .astype("Float64")
                .astype(pd.ArrowDtype(pa.float64()))
            )
        else:
            out[col] = clean_opt_str(out[col])

    lead = [
        c
        for c in (
            "Year",
            "State_Abbr",
            "county_fips_2022",
            "place_or_district_fips",
            "raw_geo_fips",
            "geo_name",
            "office_consolidated",
            "contest",
            "ledb_candid",
            "candidate_name",
            "candidate_first_name",
            "candidate_last_name",
        )
        if c in out.columns
    ]
    rest = [c for c in out.columns if c not in lead]
    return out.loc[:, lead + rest].reset_index(drop=True)


def parse_lde_places_geocoded(csv_path: Path) -> pd.DataFrame:
    """Parse `places_geocoded.csv` into a `voter_aggregate` Arrow DataFrame."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]

    required = {"fips", "geo_name", "state_abb", "type"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"LDE places CSV {csv_path} missing required column(s): {missing}.")

    geo_types = clean_opt_str(raw["type"])
    county_vals: list[str | None] = []
    place_vals: list[str | None] = []
    raw_vals: list[str | None] = []
    for raw_f, gtype in zip(raw["fips"].tolist(), geo_types.tolist()):
        gtype_low = str(gtype).strip().lower() if gtype is not None and not pd.isna(gtype) else ""
        c_fips, p_fips, r_fips = _parse_single_lde_fips(
            raw_f,
            force_county=(gtype_low == "county"),
            force_place_or_district=(gtype_low in {"city", "school district"}),
        )
        county_vals.append(c_fips)
        place_vals.append(p_fips)
        raw_vals.append(r_fips)
    str_dtype = pd.ArrowDtype(pa.string())
    county_fips = pd.Series(county_vals, index=raw.index, dtype=str_dtype)
    place_fips = pd.Series(place_vals, index=raw.index, dtype=str_dtype)
    raw_fips = pd.Series(raw_vals, index=raw.index, dtype=str_dtype)
    df = pd.DataFrame(
        {
            "State_Abbr": _normalize_lde_state_series(raw["state_abb"]),
            "county_fips_2022": county_fips,
            "place_or_district_fips": place_fips,
            "raw_geo_fips": raw_fips,
            "geo_name": clean_opt_str(raw["geo_name"]),
            "geo_type": geo_types,
            "population_2020": _coerce_nullable_int(raw["population_2020"])
            if "population_2020" in raw.columns
            else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.int64())),
            "election_count": _coerce_nullable_int(raw["n"])
            if "n" in raw.columns
            else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.int64())),
            "lng": pd.to_numeric(raw["lng"], errors="coerce") if "lng" in raw.columns else np.nan,
            "lat": pd.to_numeric(raw["lat"], errors="coerce") if "lat" in raw.columns else np.nan,
        }
    )
    return apply_arrow_schema(df, PLACES_GEOCODED_SCHEMA).reset_index(drop=True)


def build_lde_competitiveness_rollup(candidates_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate candidate rows into a strictly `voter_aggregate` competitiveness/turnover table."""
    if candidates_df.empty:
        return apply_arrow_schema(pd.DataFrame(), COMPETITIVENESS_SCHEMA)

    work = candidates_df.copy()
    if "geo_name" not in work.columns:
        work["geo_name"] = pd.Series(
            [pd.NA] * len(work), index=work.index, dtype=pd.ArrowDtype(pa.string())
        )
    # Canonical normalized geo key prevents unpadded ("6037") vs padded ("06037") from splitting!
    canonical_geo = work["county_fips_2022"].where(
        work["county_fips_2022"].notna(), work["place_or_district_fips"]
    )
    canonical_geo = canonical_geo.where(canonical_geo.notna(), work["raw_geo_fips"])
    work["canonical_geo_id"] = canonical_geo

    if "contest" not in work.columns:
        work["contest"] = (
            work["Year"].astype(str)
            + "_"
            + work["State_Abbr"].astype(str)
            + "_"
            + work["canonical_geo_id"].astype(str)
        )

    # First summarize per contest
    contest_rows: list[dict[str, Any]] = []
    group_cols = [
        "Year",
        "State_Abbr",
        "county_fips_2022",
        "place_or_district_fips",
        "canonical_geo_id",
        "geo_name",
        "contest",
    ]
    for keys, grp in work.groupby(group_cols, dropna=False, sort=False):
        year_v, state_v, cfips, pfips, cgeo, gname, _contest = keys
        n_cands = len(grp)
        n_winners_series = (
            pd.to_numeric(grp["n_winners"], errors="coerce").dropna()
            if "n_winners" in grp.columns
            else pd.Series(dtype="float64")
        )
        n_winners = (
            int(n_winners_series.iloc[0])
            if not n_winners_series.empty and n_winners_series.iloc[0] >= 1
            else 1
        )
        is_contested = n_cands > n_winners

        vs = (
            pd.to_numeric(grp["vote_share"], errors="coerce")
            if "vote_share" in grp.columns
            else pd.Series(dtype="float64")
        )
        vs_valid = vs.dropna().sort_values(ascending=False)
        margin = (
            float(vs_valid.iloc[0] - vs_valid.iloc[1])
            if (is_contested and len(vs_valid) >= 2)
            else np.nan
        )

        if "is_winner" in grp.columns:
            winners = grp[grp["is_winner"].fillna(False).astype(bool)]
        else:
            winners = grp.iloc[0:0]
        winner_vs_valid = (
            pd.to_numeric(winners["vote_share"], errors="coerce").dropna()
            if ("vote_share" in winners.columns and not winners.empty)
            else pd.Series(dtype="float64")
        )
        winner_vs = float(winner_vs_valid.mean()) if not winner_vs_valid.empty else np.nan

        inc_ran = False
        inc_lost = False
        if "is_incumbent" in grp.columns:
            inc_rows = grp[grp["is_incumbent"].fillna(False).astype(bool)]
            if not inc_rows.empty:
                inc_ran = True
                if "is_winner" in inc_rows.columns:
                    # Incumbent lost if at least one incumbent explicitly lost
                    inc_lost = bool((inc_rows["is_winner"] == False).fillna(False).any())  # noqa: E712

        dem_wins = 0
        rep_wins = 0
        party_wins = 0
        if "pid_est" in winners.columns and not winners.empty:
            pids = winners["pid_est"].dropna().astype(str).str.strip().str.upper()
            dem_wins = int((pids == "D").sum())
            rep_wins = int((pids == "R").sum())
            party_wins = int(pids.isin(["D", "R"]).sum())

        contest_rows.append(
            {
                "Year": year_v,
                "State_Abbr": state_v,
                "county_fips_2022": cfips,
                "place_or_district_fips": pfips,
                "canonical_geo_id": cgeo,
                "geo_name": gname,
                "candidate_count": n_cands,
                "is_contested": int(is_contested),
                "winner_vote_share": winner_vs,
                "winning_margin": margin,
                "incumbent_ran": int(inc_ran),
                "incumbent_lost": int(inc_lost),
                "dem_wins": dem_wins,
                "rep_wins": rep_wins,
                "party_wins": party_wins,
            }
        )

    cdf = pd.DataFrame(contest_rows)
    geo_year_cols = [
        "Year",
        "State_Abbr",
        "county_fips_2022",
        "place_or_district_fips",
        "canonical_geo_id",
        "geo_name",
    ]
    agg_rows: list[dict[str, Any]] = []
    for keys, grp in cdf.groupby(geo_year_cols, dropna=False, sort=True):
        year_v, state_v, cfips, pfips, cgeo, gname = keys
        contest_cnt = len(grp)
        contested_cnt = int(grp["is_contested"].sum())
        inc_ran_cnt = int(grp["incumbent_ran"].sum())
        inc_lost_cnt = int(grp["incumbent_lost"].sum())
        party_win_cnt = int(grp["party_wins"].sum())
        w_vs = grp["winner_vote_share"].dropna()
        w_margin = grp["winning_margin"].dropna()

        agg_rows.append(
            {
                "Year": year_v,
                "State_Abbr": state_v,
                "county_fips_2022": cfips,
                "place_or_district_fips": pfips,
                "canonical_geo_id": cgeo,
                "geo_name": gname,
                "contest_count": contest_cnt,
                "candidate_count": int(grp["candidate_count"].sum()),
                "contested_contest_count": contested_cnt,
                "contested_share": contested_cnt / contest_cnt if contest_cnt > 0 else np.nan,
                "mean_winner_vote_share": float(w_vs.mean()) if not w_vs.empty else np.nan,
                "mean_winning_margin": float(w_margin.mean()) if not w_margin.empty else np.nan,
                "incumbent_ran_contest_count": inc_ran_cnt,
                "incumbent_lost_contest_count": inc_lost_cnt,
                "incumbent_turnover_rate": (
                    inc_lost_cnt / inc_ran_cnt if inc_ran_cnt > 0 else np.nan
                ),
                "dem_winner_share": (
                    int(grp["dem_wins"].sum()) / party_win_cnt if party_win_cnt > 0 else np.nan
                ),
                "rep_winner_share": (
                    int(grp["rep_wins"].sum()) / party_win_cnt if party_win_cnt > 0 else np.nan
                ),
            }
        )

    return apply_arrow_schema(pd.DataFrame(agg_rows), COMPETITIVENESS_SCHEMA).reset_index(drop=True)


def parse_lde_constituency_csv(csv_path: Path) -> pd.DataFrame:
    """Parse one LDE constituency-level CSV into a `voter_aggregate` Arrow DataFrame."""
    path = Path(csv_path)
    raw = pd.read_csv(
        path,
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]

    # Drop R's leading unnamed row-index column ("", "Unnamed: 0")
    drop_unnamed = [c for c in raw.columns if _UNNAMED_INDEX_RE.match(c)]
    out = raw.drop(columns=drop_unnamed).copy()

    stem_low = path.stem.lower()
    is_county_table = stem_low.startswith("count")
    is_place_or_school = stem_low.startswith(("cit", "school"))

    if "fips" in out.columns:
        county_fips, place_fips, raw_fips = split_lde_fips_columns(
            out["fips"],
            force_county=is_county_table,
            force_place_or_district=is_place_or_school,
        )
        out["county_fips_2022"] = county_fips
        out["place_or_district_fips"] = place_fips
        out["raw_geo_fips"] = raw_fips
        out = out.drop(columns=["fips"])

    if "state" in out.columns:
        out["State_Abbr"] = _normalize_lde_state_series(out["state"])
        out["state_name"] = clean_opt_str(out["state"])
        out = out.drop(columns=["state"])

    for col in list(out.columns):
        if col in {
            "State_Abbr",
            "state_name",
            "county_fips_2022",
            "place_or_district_fips",
            "raw_geo_fips",
        }:
            continue
        if col in {"geo_name", "geo_type", "district"}:
            out[col] = clean_opt_str(out[col])
            continue
        num = pd.to_numeric(out[col], errors="coerce")
        non_null_raw = out[col].dropna()
        if not non_null_raw.empty and num.notna().sum() == 0:
            out[col] = clean_opt_str(out[col])
        elif col == "population_2020":
            out[col] = _coerce_nullable_int(out[col])
        else:
            out[col] = num.astype("Float64").astype(pd.ArrowDtype(pa.float64()))

    lead = [
        c
        for c in (
            "State_Abbr",
            "county_fips_2022",
            "place_or_district_fips",
            "raw_geo_fips",
            "geo_name",
        )
        if c in out.columns
    ]
    rest = [c for c in out.columns if c not in lead]
    return out.loc[:, lead + rest].reset_index(drop=True)


def _is_nonempty_cached(path: Path) -> bool:
    """Return True when `path` is an existing non-empty cached file (no HTTP fetch needed)."""
    return path.is_file() and path.stat().st_size > 0


def build_lde(
    data_dir: Path | None = None,
    *,
    include_constituency: bool = False,
    candidate_url: str = LEDB_CANDIDATE_URL,
    places_url: str = PLACES_GEOCODED_URL,
    osf_storage_root_url: str = OSF_STORAGE_ROOT_URL,
    pace_seconds: float = DEFAULT_PACE_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> LdeBuildResult:
    """Download, normalize, and write receipt-backed Parquet outputs for LDE."""
    if pace_seconds < 0:
        raise ValueError(f"pace_seconds must be non-negative, got {pace_seconds!r}.")
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport

    cand_dest = paths.raw_dir / "ledb_candidatelevel.csv"
    cand_cached = _is_nonempty_cached(cand_dest)
    cand_raw, cand_sha = fetch_with_content_guard(
        candidate_url,
        cand_dest,
        tier=TIER,
        expected_kind="csv",
        transport=eff_transport,
        offline=offline,
        label="LDE ledb_candidatelevel.csv",
    )
    places_dest = paths.raw_dir / "places_geocoded.csv"
    places_cached = _is_nonempty_cached(places_dest)
    if not offline and pace_seconds > 0 and not cand_cached and not places_cached:
        sleep_fn(pace_seconds)
    places_raw, places_sha = fetch_with_content_guard(
        places_url,
        places_dest,
        tier=TIER,
        expected_kind="csv",
        transport=eff_transport,
        offline=offline,
        label="LDE places_geocoded.csv",
    )

    cand_df = parse_lde_candidates(cand_raw)
    places_df = parse_lde_places_geocoded(places_raw)
    comp_df = build_lde_competitiveness_rollup(cand_df)

    cand_pq, cand_rec = write_parquet_with_receipt(
        cand_df,
        paths.external_dir / "lde_candidates.parquet",
        source_urls=[candidate_url],
        entity_grain=CANDIDATE_ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"ledb_candidatelevel.csv": cand_sha},
        extra_meta={"osf_node": OSF_NODE_ID},
    )
    places_pq, places_rec = write_parquet_with_receipt(
        places_df,
        paths.external_dir / "lde_places_geocoded.parquet",
        source_urls=[places_url],
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"places_geocoded.csv": places_sha},
        extra_meta={"osf_node": OSF_NODE_ID},
    )
    comp_pq, comp_rec = write_parquet_with_receipt(
        comp_df,
        paths.external_dir / "lde_competitiveness_turnover.parquet",
        source_urls=[candidate_url],
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"ledb_candidatelevel.csv": cand_sha},
        extra_meta={"osf_node": OSF_NODE_ID, "derived_from": "ledb_candidatelevel.csv"},
    )

    row_counts: dict[str, int] = {
        "candidates": len(cand_df),
        "places_geocoded": len(places_df),
        "competitiveness_turnover": len(comp_df),
    }
    const_pqs: dict[str, Path] = {}
    const_recs: dict[str, Path] = {}

    if include_constituency:
        const_raw_dir = paths.raw_dir / "constituency"
        if offline:
            csv_files = sorted(const_raw_dir.glob("*.csv")) if const_raw_dir.is_dir() else []
            if not csv_files:
                raise FileNotFoundError(
                    "Offline mode (--skip-downloads): no cached constituency CSVs in "
                    f"{const_raw_dir}."
                )
            for csv_file in csv_files:
                _, c_sha = fetch_with_content_guard(
                    osf_storage_root_url,
                    csv_file,
                    tier=TIER,
                    expected_kind="csv",
                    offline=True,
                    label=f"LDE {csv_file.name}",
                )
                cdf = parse_lde_constituency_csv(csv_file)
                stem = csv_file.stem
                cpq, crec = write_parquet_with_receipt(
                    cdf,
                    paths.external_dir / f"lde_{stem}.parquet",
                    source_urls=[osf_storage_root_url],
                    entity_grain=AGGREGATE_ENTITY_GRAIN,
                    tier=TIER,
                    raw_sha256={csv_file.name: c_sha},
                    extra_meta={"osf_node": OSF_NODE_ID, "constituency_file": csv_file.name},
                )
                const_pqs[stem] = cpq
                const_recs[stem] = crec
                row_counts[stem] = len(cdf)
        else:
            entries = discover_constituency_csvs(
                osf_storage_root_url=osf_storage_root_url,
                pace_seconds=pace_seconds,
                sleep_fn=sleep_fn,
                transport=eff_transport,
            )
            for entry in entries:
                c_dest = const_raw_dir / entry.name
                if pace_seconds > 0 and not _is_nonempty_cached(c_dest):
                    sleep_fn(pace_seconds)
                c_path, c_sha = fetch_with_content_guard(
                    entry.download_url,
                    c_dest,
                    tier=TIER,
                    expected_kind="csv",
                    transport=eff_transport,
                    offline=False,
                    label=f"LDE {entry.name}",
                )
                cdf = parse_lde_constituency_csv(c_path)
                stem = Path(entry.name).stem
                cpq, crec = write_parquet_with_receipt(
                    cdf,
                    paths.external_dir / f"lde_{stem}.parquet",
                    source_urls=[entry.download_url],
                    entity_grain=AGGREGATE_ENTITY_GRAIN,
                    tier=TIER,
                    raw_sha256={entry.name: c_sha},
                    extra_meta={"osf_node": OSF_NODE_ID, "constituency_file": entry.name},
                )
                const_pqs[stem] = cpq
                const_recs[stem] = crec
                row_counts[stem] = len(cdf)

    logger.success(f"Built LDE governance artifacts: {row_counts}")
    return LdeBuildResult(
        paths=paths,
        candidates_parquet=cand_pq,
        candidates_receipt=cand_rec,
        places_parquet=places_pq,
        places_receipt=places_rec,
        competitiveness_parquet=comp_pq,
        competitiveness_receipt=comp_rec,
        constituency_parquets=const_pqs,
        constituency_receipts=const_recs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest Local Elections in America (LDE) CSV datasets from OSF."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--include-constituency",
        action="store_true",
        help="Also paginate OSF API v2 and ingest the 5 constituency-level CSVs.",
    )
    parser.add_argument(
        "--pace-seconds",
        type=float,
        default=DEFAULT_PACE_SECONDS,
        help=f"Minimum delay between OSF requests (default: {DEFAULT_PACE_SECONDS}s).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw CSV files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_lde(
        args.data_dir,
        include_constituency=args.include_constituency,
        pace_seconds=args.pace_seconds,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
