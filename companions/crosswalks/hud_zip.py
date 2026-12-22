"""HUD USPS ZIP Code Crosswalk API connector (2026 Q3 default) + ZCTA3/CD119 rollups.

Tier B (`voter_aggregate`) authenticated connector targeting:
``https://www.huduser.gov/hudapi/public/usps`` with ``Authorization: Bearer {HUD_API_TOKEN}``.

Supports all 5 verified HUD USPS crosswalk types in 1 bulk ``query=All`` request per type
(default ``year=2026, quarter=3``):
- ``type=1``: ``zip_tract`` (5-digit ZIP -> 11-digit Census tract)
- ``type=2``: ``zip_county`` (5-digit ZIP -> 5-digit county / 2022+ CT Planning Region)
- ``type=3``: ``zip_cbsa`` (5-digit ZIP -> 5-digit CBSA)
- ``type=5``: ``zip_cd119`` (5-digit ZIP -> 4-digit 119th Congressional District; note DC
  emits ``geoid="1100"`` and territories emit ``{st}00`` in HUD vs ``{st}98`` in Census)
- ``type=7``: ``county_zip`` (5-digit county -> 5-digit ZIP; HUD returns ``county`` +
  ``geoid`` [ZIP], normalized into canonical ``zip5``, ``zcta3``, ``geoid`` [county])

Also generates two derived pure-tabular rollups:
1. ``zcta3_to_county_{year}q{quarter}.parquet``: aggregates 5-digit ``zip_county`` ratios to
   3-digit ``zcta3`` prefixes (solving USPS SPM 3-digit ZIP to county mapping).
2. ``zip_to_county_cd119_{year}q{quarter}.parquet``: unified pure-tabular ZIP -> County +
   CD119 crosswalk compatible with both ``eavs_clc`` Mart 8 and SpicyGov ``ss-5s7x``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    load_env_key,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "crosswalks_hud_zip"
CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "crosswalks/hud_zip"

HUD_API_ENV_VAR: str = "HUD_API_TOKEN"
HUD_USPS_API_URL: str = "https://www.huduser.gov/hudapi/public/usps"
DEFAULT_HUD_YEAR: int = 2026
DEFAULT_HUD_QUARTER: int = 3

HUD_CROSSWALK_TYPES: dict[int, str] = {
    1: "zip_tract",
    2: "zip_county",
    3: "zip_cbsa",
    5: "zip_cd119",
    7: "county_zip",
}
HUD_GEOID_WIDTHS: dict[int, int] = {
    1: 11,
    2: 5,
    3: 5,
    5: 4,
    7: 5,
}
# HUD emits non-voting delegate districts as {state_fips}00 (e.g. DC "1100", PR "7200"),
# whereas Census rel2020 encodes non-voting delegates as {state_fips}98 (e.g. DC "1198").
NONVOTING_DELEGATE_HUD_TO_CENSUS: dict[str, str] = {
    "1100": "1198",
    "6000": "6098",
    "6600": "6698",
    "6900": "6998",
    "7200": "7298",
    "7800": "7898",
}

_ZIP5_RE = re.compile(r"^\d{5}$")
_SECRET_TOKEN_RE = re.compile(r"(bearer\s+|token=)[^\s,'\"}]+", re.IGNORECASE)

HUD_CROSSWALK_SCHEMA: pa.Schema = pa.schema(
    [
        ("year", pa.int64()),
        ("quarter", pa.int64()),
        ("crosswalk_type", pa.string()),
        ("zip5", pa.string()),
        ("zcta3", pa.string()),
        ("geoid", pa.string()),
        ("city", pa.string()),
        ("State_Abbr", pa.string()),
        ("res_ratio", pa.float64()),
        ("bus_ratio", pa.float64()),
        ("oth_ratio", pa.float64()),
        ("tot_ratio", pa.float64()),
    ]
)

ZCTA3_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("year", pa.int64()),
        ("quarter", pa.int64()),
        ("zcta3", pa.string()),
        ("county_fips_2022", pa.string()),
        ("State_Abbr", pa.string()),
        ("res_ratio", pa.float64()),
        ("bus_ratio", pa.float64()),
        ("oth_ratio", pa.float64()),
        ("tot_ratio", pa.float64()),
        ("zip5_count", pa.int64()),
        ("zcta3_total_zips", pa.int64()),
        ("is_primary_county", pa.bool_()),
        ("aggregation_weight_basis", pa.string()),
    ]
)

ZIP_COUNTY_CD119_SCHEMA: pa.Schema = pa.schema(
    [
        ("year", pa.int64()),
        ("quarter", pa.int64()),
        ("zip5", pa.string()),
        ("zcta3", pa.string()),
        ("city", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_res_ratio", pa.float64()),
        ("county_tot_ratio", pa.float64()),
        ("cd_geoid_119", pa.string()),
        ("cd_geoid_119_census", pa.string()),
        ("cd_res_ratio", pa.float64()),
        ("cd_tot_ratio", pa.float64()),
        ("joint_res_weight", pa.float64()),
        ("joint_tot_weight", pa.float64()),
        ("is_primary_county", pa.bool_()),
        ("is_primary_cd119", pa.bool_()),
        ("is_single_county_zip", pa.bool_()),
        ("is_single_cd_zip", pa.bool_()),
    ]
)


def _make_base_spec(type_code: int, name: str, desc: str, caveats: tuple[str, ...]) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=f"crosswalks_hud_{name}",
        table_name=f"hud_{name}",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("year", "quarter", "crosswalk_type", "zip5", "geoid"),
        relationships=(
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_state (USPS state/territory abbreviation)."
                ),
            ),
        ),
        concept_tags={
            "year": "crosswalk-vintage-year",
            "zcta3": "zcta3",
            "State_Abbr": "state-abbr",
        },
        caveats=caveats,
        description=desc,
        physical_name=f"hud_{name}_2026q3.parquet",
        tags=("hud", "usps", "crosswalk", name, f"type{type_code}"),
    )


DATASET_SPECS: dict[str, DatasetSpec] = {
    "hud_zip_tract": _make_base_spec(
        1,
        "zip_tract",
        "HUD USPS 5-digit ZIP to 11-digit Census Tract crosswalk (type=1).",
        ("Ratios sum to ~1.0 per zip5 across overlapping Census tracts.",),
    ),
    "hud_zip_county": _make_base_spec(
        2,
        "zip_county",
        "HUD USPS 5-digit ZIP to 5-digit County / CT Planning Region crosswalk (type=2).",
        ("HUD 2026 Q3 uses 2022+ Connecticut Planning Regions (09110-09190).",),
    ),
    "hud_zip_cbsa": _make_base_spec(
        3,
        "zip_cbsa",
        "HUD USPS 5-digit ZIP to 5-digit CBSA crosswalk (type=3).",
        ("Non-CBSA rural ZIPs emit geoid='99999' in HUD USPS crosswalks.",),
    ),
    "hud_zip_cd119": _make_base_spec(
        5,
        "zip_cd119",
        "HUD USPS 5-digit ZIP to 119th Congressional District crosswalk (type=5).",
        (
            "HUD emits DC as geoid='1100' and Puerto Rico as '7200' (Census rel2020 uses "
            "'1198' and '7298').",
        ),
    ),
    "hud_county_zip": _make_base_spec(
        7,
        "county_zip",
        "HUD USPS 5-digit County to 5-digit ZIP crosswalk (type=7).",
        (
            "Normalized with zip5=ZIP and geoid=5-digit county FIPS; ratios sum to ~1.0 per "
            "county (geoid) rather than per zip5.",
        ),
    ),
    "zcta3_to_county": DatasetSpec(
        dataset_id="crosswalks_hud_zcta3_to_county",
        table_name="zcta3_to_county",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("year", "quarter", "zcta3", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Maps 3-digit USPS SPM ZIP prefixes to single-PK dim_county_2022 "
                    "(2022+ counties / CT Planning Regions)."
                ),
            ),
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_state (USPS state/territory abbreviation)."
                ),
            ),
        ),
        concept_tags={
            "year": "crosswalk-vintage-year",
            "zcta3": "zcta3",
            "county_fips_2022": "county-fips-2022",
            "State_Abbr": "state-abbr",
        },
        caveats=(
            "Derived by aggregating HUD type=2 (zip_county) ratios across constituent 5-digit "
            "ZIPs within each 3-digit ZCTA3 prefix and renormalizing to sum to 1.0 per zcta3.",
            "HUD USPS type=2 supplies only per-ZIP ratios (no ZIP address or population counts); "
            "without external zip_weights, build_zcta3_to_county falls back to equal-ZIP "
            "weighting (recorded in aggregation_weight_basis).",
        ),
        description=(
            "Derived 3-digit USPS ZCTA3 to county_fips_2022 crosswalk for USPS Service "
            "Performance Measurement (SPM) spatial joins."
        ),
        physical_name="zcta3_to_county_2026q3.parquet",
        tags=("hud", "usps", "zcta3", "spm", "crosswalk"),
    ),
    "zip_to_county_cd119": DatasetSpec(
        dataset_id="crosswalks_hud_zip_to_county_cd119",
        table_name="zip_to_county_cd119",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("year", "quarter", "zip5", "county_fips_2022", "cd_geoid_119"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Pure-tabular ZIP -> 2022+ County anchor in dim_county_2022 (SpicyGov ss-5s7x)."
                ),
            ),
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_state (USPS state/territory abbreviation)."
                ),
            ),
            RelationshipSpec(
                from_columns=("cd_geoid_119_census",),
                to_dataset="dim_cd_119",
                to_columns=("cd_geoid_119",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Census-canonical 119th Congressional District anchor in dim_cd_119 "
                    "(maps HUD 1100/7200 delegate codes to Census 1198/7298)."
                ),
            ),
        ),
        concept_tags={
            "year": "crosswalk-vintage-year",
            "zcta3": "zcta3",
            "county_fips_2022": "county-fips-2022",
            "cd_geoid_119": None,
            "cd_geoid_119_census": "cd-119",
            "State_Abbr": "state-abbr",
        },
        caveats=(
            "Pure-tabular join of HUD type=2 (zip_county) and type=5 (zip_cd119) on zip5; "
            "joint_res_weight assumes conditional independence within split ZIPs.",
            "Preserves raw HUD non-voting delegate codes in cd_geoid_119 (e.g. DC '1100', "
            "PR '7200') alongside Census-canonical cd_geoid_119_census ('1198', '7298'); "
            "always join to dim_cd_119 and Census rel2020 tables via cd_geoid_119_census.",
        ),
        description=(
            "Unified pure-tabular 5-digit ZIP to County (2022+) and 119th Congressional District "
            "crosswalk."
        ),
        physical_name="zip_to_county_cd119_2026q3.parquet",
        tags=("hud", "usps", "zip", "county", "cd119", "crosswalk"),
    ),
}


def sanitize_hud_error(text: str, *, token: str | None = None) -> str:
    """Redact bearer token before logging or raising."""
    cleaned = _SECRET_TOKEN_RE.sub(r"\1***", str(text))
    if token and token.strip():
        cleaned = cleaned.replace(token.strip(), "***")
    return cleaned


def _norm_digits(val: object, width: int) -> str | None:
    if val is None or pd.isna(val):
        return None
    text = str(val).strip()
    if not text:
        return None
    if text.endswith(".0"):
        text = text[:-2]
    digits = re.sub(r"\D", "", text)
    if not digits or len(digits) > width:
        return None
    return digits.zfill(width)


def _norm_state_opt(series: pd.Series) -> pd.Series:
    cleaned = clean_opt_str(series)
    cleaned = cleaned.str.upper()
    return normalize_state_abbr(cleaned)


def normalize_hud_crosswalk_records(
    records: Sequence[Mapping[str, Any]],
    *,
    crosswalk_type: int,
    year: int = DEFAULT_HUD_YEAR,
    quarter: int = DEFAULT_HUD_QUARTER,
) -> pd.DataFrame:
    """Normalize raw HUD USPS API ``results`` rows into ``HUD_CROSSWALK_SCHEMA``."""
    ctype_int = int(crosswalk_type)
    if ctype_int not in HUD_CROSSWALK_TYPES:
        raise ValueError(
            f"Unsupported HUD crosswalk type {crosswalk_type!r}; "
            f"expected one of {sorted(HUD_CROSSWALK_TYPES)}."
        )
    type_name = HUD_CROSSWALK_TYPES[ctype_int]
    geoid_width = HUD_GEOID_WIDTHS[ctype_int]

    if not records:
        return apply_arrow_schema(pd.DataFrame(), HUD_CROSSWALK_SCHEMA)

    norm_rows: list[dict[str, Any]] = []
    for item in records:
        if ctype_int == 7:
            # HUD type=7 (county-zip) emits `county` (5-digit FIPS) and `geoid` (5-digit ZIP).
            raw_zip = item.get("geoid") if item.get("county") is not None else item.get("zip")
            raw_geo = item.get("county") if item.get("county") is not None else item.get("geoid")
        else:
            raw_zip = item.get("zip") or item.get("zip5")
            raw_geo = item.get("geoid") or item.get("county") or item.get("tract")

        zip5 = _norm_digits(raw_zip, 5)
        geoid = _norm_digits(raw_geo, geoid_width)
        if zip5 is None or geoid is None or not _ZIP5_RE.match(zip5):
            continue

        raw_city = item.get("city") or item.get("usps_zip_pref_city")
        raw_state = item.get("state") or item.get("usps_zip_pref_state")
        norm_rows.append(
            {
                "year": int(year),
                "quarter": int(quarter),
                "crosswalk_type": type_name,
                "zip5": zip5,
                "zcta3": zip5[:3],
                "geoid": geoid,
                "city": str(raw_city).strip() if raw_city not in (None, "") else None,
                "State_Abbr": str(raw_state).strip().upper()
                if raw_state not in (None, "")
                else None,
                "res_ratio": item.get("res_ratio"),
                "bus_ratio": item.get("bus_ratio"),
                "oth_ratio": item.get("oth_ratio"),
                "tot_ratio": item.get("tot_ratio"),
            }
        )

    if not norm_rows:
        return apply_arrow_schema(pd.DataFrame(), HUD_CROSSWALK_SCHEMA)

    df = pd.DataFrame(norm_rows)
    df["State_Abbr"] = _norm_state_opt(df["State_Abbr"])
    for rcol in ("res_ratio", "bus_ratio", "oth_ratio", "tot_ratio"):
        df[rcol] = pd.to_numeric(df[rcol], errors="coerce").astype("float64")

    # Deduplicate any duplicate (zip5, geoid) rows deterministically by summing ratios.
    if df.duplicated(subset=["zip5", "geoid"]).any():
        df = (
            df.groupby(
                ["year", "quarter", "crosswalk_type", "zip5", "zcta3", "geoid"], as_index=False
            )
            .agg(
                {
                    "city": "first",
                    "State_Abbr": "first",
                    "res_ratio": "sum",
                    "bus_ratio": "sum",
                    "oth_ratio": "sum",
                    "tot_ratio": "sum",
                }
            )
            .reset_index(drop=True)
        )

    df = df.sort_values(["zip5", "geoid"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, HUD_CROSSWALK_SCHEMA)


def fetch_hud_crosswalk(
    crosswalk_type: int,
    *,
    year: int = DEFAULT_HUD_YEAR,
    quarter: int = DEFAULT_HUD_QUARTER,
    query: str = "All",
    hud_api_token: str | None = None,
    env_file: Path | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> tuple[pd.DataFrame, str, str]:
    """Fetch one HUD USPS crosswalk type via 1 bulk request (``query=All`` by default)."""
    ctype_int = int(crosswalk_type)
    if ctype_int not in HUD_CROSSWALK_TYPES:
        raise ValueError(
            f"Unsupported HUD crosswalk type {crosswalk_type!r}; "
            f"expected one of {sorted(HUD_CROSSWALK_TYPES)}."
        )
    if int(quarter) not in {1, 2, 3, 4}:
        raise ValueError(f"HUD quarter must be in 1..4, got {quarter!r}.")

    token = (
        hud_api_token.strip()
        if isinstance(hud_api_token, str) and hud_api_token.strip()
        else load_env_key(HUD_API_ENV_VAR, required=True, env_file=env_file)
    )
    assert token is not None

    params = {
        "type": str(ctype_int),
        "query": str(query),
        "year": str(int(year)),
        "quarter": str(int(quarter)),
    }
    safe_url = f"{HUD_USPS_API_URL}?{parse.urlencode(params)}"
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }

    own_client = client is None
    active_client = (
        httpx.Client(headers=headers, follow_redirects=True, timeout=timeout, transport=transport)
        if own_client
        else client
    )
    assert active_client is not None

    try:
        logger.info(
            f"Fetching HUD USPS crosswalk type={ctype_int} ({HUD_CROSSWALK_TYPES[ctype_int]}) "
            f"{year}Q{quarter} query={query}"
        )
        req_headers = None if own_client else headers
        try:
            resp = active_client.get(
                HUD_USPS_API_URL, params=params, headers=req_headers, timeout=timeout
            )
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"HUD USPS API request failed ({safe_url}): "
                f"{sanitize_hud_error(str(exc), token=token)}"
            ) from None

        body = resp.content
        ctype = resp.headers.get("content-type", "").lower()
        if "html" in ctype or body.lstrip().lower().startswith((b"<html", b"<!doctype html")):
            raise ValueError(f"HUD USPS API returned HTML/WAF payload for {safe_url}.")

        payload = resp.json()
        data = payload.get("data") if isinstance(payload, Mapping) else None
        results = data.get("results") if isinstance(data, Mapping) else None
        if not isinstance(results, list):
            raise ValueError(f"HUD USPS API response missing 'data.results' list for {safe_url}.")

        df = normalize_hud_crosswalk_records(
            results,
            crosswalk_type=ctype_int,
            year=int(year),
            quarter=int(quarter),
        )
        return df, safe_url, sha256(body).hexdigest()
    finally:
        if own_client:
            active_client.close()


_ZIP_WEIGHT_ZIP_COLS: tuple[str, ...] = ("zip5", "zip", "zcta5")
_ZIP_WEIGHT_VAL_COLS: tuple[str, ...] = (
    "weight",
    "zip_weight",
    "res_addresses",
    "residential_addresses",
    "address_count",
    "population",
    "pop",
    "tot_pop",
    "cvap_est",
    "housing_units",
)


def _resolve_zip_weights(zip_weights: Mapping[str, float] | pd.DataFrame) -> dict[str, float]:
    """Normalize external 5-digit ZIP population/address weights into `{zip5: weight}`."""
    weights: dict[str, float] = {}
    if isinstance(zip_weights, Mapping):
        for raw_zip, raw_val in zip_weights.items():
            z5 = _norm_digits(raw_zip, 5)
            if z5 is None or raw_val is None or pd.isna(raw_val):
                continue
            try:
                fval = float(raw_val)
            except (TypeError, ValueError):
                continue
            if np.isfinite(fval) and fval > 0.0:
                weights[z5] = weights.get(z5, 0.0) + fval
        return weights

    if isinstance(zip_weights, pd.DataFrame):
        if zip_weights.empty:
            return weights
        cols_by_low = {str(c).strip().lower(): str(c) for c in zip_weights.columns}
        zip_col = next((cols_by_low[c] for c in _ZIP_WEIGHT_ZIP_COLS if c in cols_by_low), None)
        if zip_col is None:
            raise ValueError(
                "zip_weights DataFrame must contain a ZIP column "
                f"({_ZIP_WEIGHT_ZIP_COLS}); got {list(zip_weights.columns)}."
            )
        val_col = next((cols_by_low[c] for c in _ZIP_WEIGHT_VAL_COLS if c in cols_by_low), None)
        if val_col is None:
            other_cols = [str(c) for c in zip_weights.columns if str(c) != zip_col]
            if len(other_cols) == 1:
                val_col = other_cols[0]
            else:
                raise ValueError(
                    "zip_weights DataFrame must contain a recognized weight column "
                    f"({_ZIP_WEIGHT_VAL_COLS}) or exactly two columns; "
                    f"got {list(zip_weights.columns)}."
                )
        nums = pd.to_numeric(zip_weights[val_col], errors="coerce")
        for raw_zip, fval in zip(zip_weights[zip_col].tolist(), nums.tolist(), strict=True):
            z5 = _norm_digits(raw_zip, 5)
            if z5 is None or fval is None or pd.isna(fval):
                continue
            fv = float(fval)
            if np.isfinite(fv) and fv > 0.0:
                weights[z5] = weights.get(z5, 0.0) + fv
        return weights

    raise TypeError(
        "zip_weights must be a Mapping[str, float], pandas.DataFrame, or None; "
        f"got {type(zip_weights).__name__}."
    )


def build_zcta3_to_county(
    zip_county_df: pd.DataFrame,
    zip_weights: Mapping[str, float] | pd.DataFrame | None = None,
    *,
    weight_basis: str | None = None,
) -> pd.DataFrame:
    """Aggregate normalized HUD ``type=2`` (zip_county) crosswalk to 3-digit ``zcta3`` rollup.

    HUD USPS ``type=2`` files carry per-ZIP ratios only (no ZIP-level address or population
    counts). When ``zip_weights`` is provided (a ``{zip5: weight}`` mapping or DataFrame of
    ZIP population/residential-address counts), each constituent ZIP's ratios are weighted by
    its supplied count before renormalizing per ``zcta3`` (falling back to equal ZIP weights
    only for ZCTA3 prefixes with zero matched external weights). When ``zip_weights`` is
    omitted, equal-ZIP weighting is used and recorded in ``aggregation_weight_basis``.
    """
    if zip_county_df.empty:
        return apply_arrow_schema(pd.DataFrame(), ZCTA3_COUNTY_SCHEMA)

    work = zip_county_df.copy()
    work["county_fips_2022"] = work["geoid"].astype("string").str.strip().str.zfill(5)
    work["zip5"] = work["zip5"].astype("string").str.strip().str.zfill(5)
    work["zcta3"] = work["zip5"].str.slice(0, 3)

    # Keep rows with valid 5-digit county FIPS (dropping any 99999 / invalid placeholders).
    valid_county = work["county_fips_2022"].str.slice(0, 2).isin(STATE_FIPS_TO_ABBR)
    work = work.loc[valid_county & work["zcta3"].notna()].copy()
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), ZCTA3_COUNTY_SCHEMA)

    year_val = int(pd.to_numeric(work["year"], errors="coerce").dropna().iloc[0])
    qtr_val = int(pd.to_numeric(work["quarter"], errors="coerce").dropna().iloc[0])

    if zip_weights is None:
        work["_zip_w"] = np.ones(len(work), dtype="float64")
        basis_label = weight_basis or "equal_zip_weight_fallback"
        basis_by_zcta3: dict[str, str] = {
            str(z): basis_label for z in work["zcta3"].dropna().unique().tolist()
        }
    else:
        wmap = _resolve_zip_weights(zip_weights)
        matched_w = work["zip5"].map(wmap).astype("float64")
        zcta3_has_w = matched_w.fillna(0.0).groupby(work["zcta3"]).transform("sum") > 0.0
        work["_zip_w"] = np.where(zcta3_has_w, matched_w.fillna(0.0), 1.0).astype("float64")
        weighted_label = weight_basis or "external_zip_weights"
        zcta3_weighted = matched_w.fillna(0.0).groupby(work["zcta3"]).sum().to_dict()
        basis_by_zcta3 = {
            str(z): (weighted_label if float(tot_w) > 0.0 else "equal_zip_weight_fallback")
            for z, tot_w in zcta3_weighted.items()
        }

    for col, wcol in (
        ("res_ratio", "_w_res"),
        ("bus_ratio", "_w_bus"),
        ("oth_ratio", "_w_oth"),
        ("tot_ratio", "_w_tot"),
    ):
        work[wcol] = pd.to_numeric(work[col], errors="coerce").fillna(0.0).to_numpy(
            dtype="float64"
        ) * work["_zip_w"].to_numpy(dtype="float64")

    zcta3_total_zips = work.groupby("zcta3")["zip5"].nunique().to_dict()
    grouped = (
        work.groupby(["zcta3", "county_fips_2022"], as_index=False, sort=True)
        .agg(
            res_raw=("_w_res", "sum"),
            bus_raw=("_w_bus", "sum"),
            oth_raw=("_w_oth", "sum"),
            tot_raw=("_w_tot", "sum"),
            zip5_count=("zip5", "nunique"),
        )
        .reset_index(drop=True)
    )

    for raw_col, out_col in (
        ("res_raw", "res_ratio"),
        ("bus_raw", "bus_ratio"),
        ("oth_raw", "oth_ratio"),
        ("tot_raw", "tot_ratio"),
    ):
        denom = grouped.groupby("zcta3")[raw_col].transform("sum").to_numpy(dtype="float64")
        num = grouped[raw_col].to_numpy(dtype="float64")
        norm = np.zeros(len(grouped), dtype="float64")
        mask = denom > 0.0
        norm[mask] = num[mask] / denom[mask]
        grouped[out_col] = norm

    grouped["State_Abbr"] = normalize_state_abbr(
        grouped["county_fips_2022"].str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
    )
    grouped["year"] = np.full(len(grouped), year_val, dtype="int64")
    grouped["quarter"] = np.full(len(grouped), qtr_val, dtype="int64")
    grouped["zcta3_total_zips"] = [
        int(zcta3_total_zips.get(str(z), 0)) for z in grouped["zcta3"].tolist()
    ]
    grouped["aggregation_weight_basis"] = [
        basis_by_zcta3.get(str(z), "equal_zip_weight_fallback") for z in grouped["zcta3"].tolist()
    ]

    # Deterministic primary county per zcta3 (highest res_ratio, then tot_ratio, then lowest FIPS).
    ranked = grouped.sort_values(
        ["zcta3", "res_ratio", "tot_ratio", "county_fips_2022"],
        ascending=[True, False, False, True],
        kind="mergesort",
    )
    primary_idx = set(ranked.drop_duplicates(subset=["zcta3"], keep="first").index.tolist())
    grouped["is_primary_county"] = grouped.index.isin(primary_idx)

    grouped = grouped.sort_values(
        ["zcta3", "res_ratio", "county_fips_2022"],
        ascending=[True, False, True],
        kind="mergesort",
    ).reset_index(drop=True)
    return apply_arrow_schema(grouped, ZCTA3_COUNTY_SCHEMA)


def hud_cd119_to_census_geoid(cd_geoid: str | None) -> str | None:
    """Map HUD non-voting delegate CD codes (``1100`` -> ``1198``) to Census rel2020 GEOID."""
    if cd_geoid is None or pd.isna(cd_geoid):
        return None
    clean = str(cd_geoid).strip().zfill(4)
    return NONVOTING_DELEGATE_HUD_TO_CENSUS.get(clean, clean)


def build_zip_to_county_cd119(
    zip_county_df: pd.DataFrame,
    zip_cd119_df: pd.DataFrame,
) -> pd.DataFrame:
    """Join HUD ``type=2`` (zip_county) and ``type=5`` (zip_cd119) into a pure-tabular crosswalk.

    Produces a unified ZIP -> County (2022+) + CD119 crosswalk table preserving split-ZIP
    allocations, DC ``1100`` (plus Census-aligned ``1198``), primary flags, and single-county /
    single-CD indicators.
    """
    if zip_county_df.empty or zip_cd119_df.empty:
        return apply_arrow_schema(pd.DataFrame(), ZIP_COUNTY_CD119_SCHEMA)

    co = zip_county_df.copy()
    cd = zip_cd119_df.copy()

    year_val = int(pd.to_numeric(co["year"], errors="coerce").dropna().iloc[0])
    qtr_val = int(pd.to_numeric(co["quarter"], errors="coerce").dropna().iloc[0])

    co["county_fips_2022"] = co["geoid"].astype("string").str.strip().str.zfill(5)
    cd["cd_geoid_119"] = cd["geoid"].astype("string").str.strip().str.zfill(4)

    co_counts = co.groupby("zip5")["county_fips_2022"].nunique().to_dict()
    cd_counts = cd.groupby("zip5")["cd_geoid_119"].nunique().to_dict()

    # Primary county per zip5
    co_ranked = co.sort_values(
        ["zip5", "res_ratio", "tot_ratio", "county_fips_2022"],
        ascending=[True, False, False, True],
        kind="mergesort",
    )
    primary_co_pairs = set(
        zip(
            co_ranked.drop_duplicates("zip5", keep="first")["zip5"].tolist(),
            co_ranked.drop_duplicates("zip5", keep="first")["county_fips_2022"].tolist(),
            strict=True,
        )
    )
    # Primary CD119 per zip5
    cd_ranked = cd.sort_values(
        ["zip5", "res_ratio", "tot_ratio", "cd_geoid_119"],
        ascending=[True, False, False, True],
        kind="mergesort",
    )
    primary_cd_pairs = set(
        zip(
            cd_ranked.drop_duplicates("zip5", keep="first")["zip5"].tolist(),
            cd_ranked.drop_duplicates("zip5", keep="first")["cd_geoid_119"].tolist(),
            strict=True,
        )
    )

    co_slim = co.loc[
        :, ["zip5", "zcta3", "city", "State_Abbr", "county_fips_2022", "res_ratio", "tot_ratio"]
    ].rename(columns={"res_ratio": "county_res_ratio", "tot_ratio": "county_tot_ratio"})
    cd_slim = cd.loc[:, ["zip5", "cd_geoid_119", "res_ratio", "tot_ratio"]].rename(
        columns={"res_ratio": "cd_res_ratio", "tot_ratio": "cd_tot_ratio"}
    )

    joined = co_slim.merge(cd_slim, on="zip5", how="inner")
    if joined.empty:
        return apply_arrow_schema(pd.DataFrame(), ZIP_COUNTY_CD119_SCHEMA)

    # Filter out impossible cross-state Cartesian pairs when a ZIP has same-state matches.
    same_state = joined["county_fips_2022"].str.slice(0, 2) == joined["cd_geoid_119"].str.slice(
        0, 2
    )
    zips_with_same = set(joined.loc[same_state, "zip5"].unique().tolist())
    keep_mask = same_state | (~joined["zip5"].isin(zips_with_same))
    joined = joined.loc[keep_mask].copy().reset_index(drop=True)

    raw_joint_res = joined["county_res_ratio"].fillna(0.0) * joined["cd_res_ratio"].fillna(0.0)
    raw_joint_tot = joined["county_tot_ratio"].fillna(0.0) * joined["cd_tot_ratio"].fillna(0.0)

    res_den = raw_joint_res.groupby(joined["zip5"]).transform("sum").to_numpy(dtype="float64")
    tot_den = raw_joint_tot.groupby(joined["zip5"]).transform("sum").to_numpy(dtype="float64")
    res_num = raw_joint_res.to_numpy(dtype="float64")
    tot_num = raw_joint_tot.to_numpy(dtype="float64")

    joint_res = np.zeros(len(joined), dtype="float64")
    joint_tot = np.zeros(len(joined), dtype="float64")
    joint_res[res_den > 0.0] = res_num[res_den > 0.0] / res_den[res_den > 0.0]
    joint_tot[tot_den > 0.0] = tot_num[tot_den > 0.0] / tot_den[tot_den > 0.0]

    joined["year"] = np.full(len(joined), year_val, dtype="int64")
    joined["quarter"] = np.full(len(joined), qtr_val, dtype="int64")
    joined["cd_geoid_119_census"] = [
        hud_cd119_to_census_geoid(v) for v in joined["cd_geoid_119"].tolist()
    ]
    joined["joint_res_weight"] = joint_res
    joined["joint_tot_weight"] = joint_tot
    joined["is_primary_county"] = [
        (z, c) in primary_co_pairs
        for z, c in zip(joined["zip5"].tolist(), joined["county_fips_2022"].tolist(), strict=True)
    ]
    joined["is_primary_cd119"] = [
        (z, d) in primary_cd_pairs
        for z, d in zip(joined["zip5"].tolist(), joined["cd_geoid_119"].tolist(), strict=True)
    ]
    joined["is_single_county_zip"] = [
        int(co_counts.get(z, 0)) == 1 for z in joined["zip5"].tolist()
    ]
    joined["is_single_cd_zip"] = [int(cd_counts.get(z, 0)) == 1 for z in joined["zip5"].tolist()]

    joined = joined.sort_values(
        ["zip5", "county_fips_2022", "cd_geoid_119"], kind="mergesort"
    ).reset_index(drop=True)
    return apply_arrow_schema(joined, ZIP_COUNTY_CD119_SCHEMA)


def run_hud_zip_crosswalks(
    data_dir: Path | None = None,
    *,
    year: int = DEFAULT_HUD_YEAR,
    quarter: int = DEFAULT_HUD_QUARTER,
    types: Sequence[int] = (1, 2, 3, 5, 7),
    query: str = "All",
    hud_api_token: str | None = None,
    env_file: Path | None = None,
    out_dir: Path | None = None,
    zip_weights: Mapping[str, float] | pd.DataFrame | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> dict[str, Path]:
    """Fetch HUD USPS crosswalks (types 1,2,3,5,7) + write ZCTA3 and ZIP-County-CD119 rollups."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    tag = f"{int(year)}q{int(quarter)}"

    outputs: dict[str, Path] = {}
    frames_by_type: dict[int, pd.DataFrame] = {}
    urls_by_type: dict[int, str] = {}
    shas_by_type: dict[int, str] = {}

    for t in [int(x) for x in types]:
        df, safe_url, raw_sha = fetch_hud_crosswalk(
            t,
            year=year,
            quarter=quarter,
            query=query,
            hud_api_token=hud_api_token,
            env_file=env_file,
            client=client,
            transport=transport,
            timeout=timeout,
        )
        tname = HUD_CROSSWALK_TYPES[t]
        frames_by_type[t] = df
        urls_by_type[t] = safe_url
        shas_by_type[t] = raw_sha

        pq_path, rec_path = write_parquet_with_receipt(
            df,
            target_dir / f"hud_{tname}_{tag}.parquet",
            source_urls=[safe_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_sha,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "hud_type": t,
                "crosswalk_type": tname,
                "year": int(year),
                "quarter": int(quarter),
                "query": query,
            },
        )
        outputs[f"{tname}_parquet"] = pq_path
        outputs[f"{tname}_receipt"] = rec_path
        logger.success(f"HUD {tname} ({tag}) written: {pq_path} ({len(df):,} rows)")

    if 2 in frames_by_type:
        zcta3_df = build_zcta3_to_county(frames_by_type[2], zip_weights=zip_weights)
        weight_bases = (
            sorted(zcta3_df["aggregation_weight_basis"].dropna().astype(str).unique().tolist())
            if len(zcta3_df)
            else []
        )
        z3_pq, z3_rec = write_parquet_with_receipt(
            zcta3_df,
            target_dir / f"zcta3_to_county_{tag}.parquet",
            source_urls=[urls_by_type[2]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={"zip_county": shas_by_type[2]},
            extra_meta={
                "connector": CONNECTOR_NAME,
                "year": int(year),
                "quarter": int(quarter),
                "zcta3_count": int(zcta3_df["zcta3"].nunique()) if len(zcta3_df) else 0,
                "aggregation_weight_bases": weight_bases,
            },
        )
        outputs["zcta3_to_county_parquet"] = z3_pq
        outputs["zcta3_to_county_receipt"] = z3_rec
        logger.success(f"HUD zcta3_to_county ({tag}) written: {z3_pq} ({len(zcta3_df):,} rows)")

    if 2 in frames_by_type and 5 in frames_by_type:
        unified_df = build_zip_to_county_cd119(frames_by_type[2], frames_by_type[5])
        u_pq, u_rec = write_parquet_with_receipt(
            unified_df,
            target_dir / f"zip_to_county_cd119_{tag}.parquet",
            source_urls=[urls_by_type[2], urls_by_type[5]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={"zip_county": shas_by_type[2], "zip_cd119": shas_by_type[5]},
            extra_meta={
                "connector": CONNECTOR_NAME,
                "year": int(year),
                "quarter": int(quarter),
                "zip5_count": int(unified_df["zip5"].nunique()) if len(unified_df) else 0,
            },
        )
        outputs["zip_to_county_cd119_parquet"] = u_pq
        outputs["zip_to_county_cd119_receipt"] = u_rec
        logger.success(
            f"HUD zip_to_county_cd119 ({tag}) written: {u_pq} ({len(unified_df):,} rows)"
        )

    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch HUD USPS ZIP crosswalks (2026 Q3 default) + ZCTA3/CD119 rollups."
    )
    parser.add_argument("--year", type=int, default=DEFAULT_HUD_YEAR, help="HUD release year.")
    parser.add_argument(
        "--quarter", type=int, default=DEFAULT_HUD_QUARTER, help="HUD release quarter (1-4)."
    )
    parser.add_argument(
        "--types",
        type=int,
        nargs="+",
        default=[1, 2, 3, 5, 7],
        help="HUD crosswalk type codes (default 1 2 3 5 7).",
    )
    parser.add_argument("--query", type=str, default="All", help="HUD query (default 'All').")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--out-dir", type=Path, default=None, help="Optional direct output directory override."
    )
    parser.add_argument(
        "--env-file", type=Path, default=None, help="Optional .env file for HUD_API_TOKEN."
    )
    args = parser.parse_args(argv)
    out = run_hud_zip_crosswalks(
        args.data_dir,
        year=args.year,
        quarter=args.quarter,
        types=args.types,
        query=args.query,
        env_file=args.env_file,
        out_dir=args.out_dir,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_HUD_QUARTER",
    "DEFAULT_HUD_YEAR",
    "ENTITY_GRAIN",
    "HUD_CROSSWALK_SCHEMA",
    "HUD_CROSSWALK_TYPES",
    "HUD_GEOID_WIDTHS",
    "HUD_USPS_API_URL",
    "NONVOTING_DELEGATE_HUD_TO_CENSUS",
    "ZCTA3_COUNTY_SCHEMA",
    "ZIP_COUNTY_CD119_SCHEMA",
    "build_zcta3_to_county",
    "build_zip_to_county_cd119",
    "fetch_hud_crosswalk",
    "hud_cd119_to_census_geoid",
    "normalize_hud_crosswalk_records",
    "run_hud_zip_crosswalks",
    "sanitize_hud_error",
]


if __name__ == "__main__":
    main()
