"""Tier B connector for Census Bureau State & Local Government Finance API (`govslocalfin`).

Queries the authenticated Census Bureau timeseries endpoint
``https://api.census.gov/data/timeseries/govslocalfin`` strictly for national (``us:*``,
summary level ``010``) and state-level (``state:*``, summary level ``040``) fiscal benchmarks.

Live-verified upstream boundaries and guardrails:
1. **No county geography:** ``govslocalfin/geography.json`` exposes ONLY ``us`` (``010``) and
   ``state`` (``040``). County-level local finance lives exclusively in Tier C
   ``companions/finance/alfin_units.py``.
2. **Credential hygiene:** Loads ``CENSUS_API_KEY`` strictly via
   :func:`companions.common.load_env_key` and never logs, persists, or echoes ``key=...``
   query parameters in receipts, raw caches, or exception messages.
3. **Units & sentinels:** Upstream ``AMOUNT`` is reported in thousands of USD (``$1,000``);
   this connector preserves ``amount_thousands_usd`` and computes exact ``amount_usd``
   (``* 1000.0``), mapping Census suppression/missing tokens (``(X)``, ``-``, ``S``, ``N``,
   negative annotation sentinels) cleanly to ``NaN``.
4. **Duplicate API header columns:** When Census API predicates echo back in the JSON header
   array, header names are mapped deterministically by first occurrence to avoid collision.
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
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    load_env_key,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "finance_alfin_state_api"
CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/alfin_state"

CENSUS_API_ENV_VAR: str = "CENSUS_API_KEY"
ALFIN_STATE_API_URL: str = "https://api.census.gov/data/timeseries/govslocalfin"
DEFAULT_YEARS: tuple[int, ...] = (2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024)
DEFAULT_TIMEOUT_SECONDS: float = 60.0

REQUEST_VARIABLES: tuple[str, ...] = (
    "GEO_ID",
    "STATE",
    "AGG_DESC",
    "AGG_DESC_LABEL",
    "GOVTYPE",
    "GOVTYPE_LABEL",
    "AMOUNT",
    "AMOUNT_CV",
    "YEAR",
)

# Census aggregate codes corresponding to Code 89 (Other and Unallocable General Expenditure)
# and broader general governmental administration benchmarks.
CODE_89_AGG_DESC_CODES: frozenset[str] = frozenset({"LF0196", "LF0197", "LF0198"})

_CENSUS_NULL_TOKENS: frozenset[str] = frozenset(
    {"", "null", "none", "nan", "n", "s", "(x)", "-", "--", "**", "***", "*****"}
)
_CENSUS_NUMERIC_SENTINELS: frozenset[int] = frozenset(
    {
        -999999999,
        -888888888,
        -666666666,
        -555555555,
        -333333333,
        -222222222,
    }
)
_SECRET_QUERY_RE = re.compile(r"((?:key|api_?key|token)=)[^&\s'\"]+", re.IGNORECASE)

ALFIN_STATE_BENCHMARKS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("geo_level", pa.string()),
    ("sumlevel", pa.string()),
    ("geo_id", pa.string()),
    ("State_Abbr", pa.string()),
    ("state_fips", pa.string()),
    ("govtype_code", pa.string()),
    ("govtype_label", pa.string()),
    ("agg_desc_code", pa.string()),
    ("agg_desc_label", pa.string()),
    ("amount_thousands_usd", pa.float64()),
    ("amount_usd", pa.float64()),
    ("amount_cv_pct", pa.float64()),
    ("alfin_survey_kind", pa.string()),
    ("is_code_89_general_gov_nec", pa.bool_()),
    ("coa_scope_grade", pa.string()),
    ("source_url", pa.string()),
)

ALFIN_STATE_BENCHMARKS_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in ALFIN_STATE_BENCHMARKS_SCHEMA
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "alfin_state_benchmarks": DatasetSpec(
        dataset_id="finance_alfin_state_benchmarks",
        table_name="alfin_state_benchmarks",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "geo_id", "govtype_code", "agg_desc_code"),
        concept_tags={"Year": "calendar-year", "State_Abbr": None, "state_fips": None},
        skip_auto_links=("State_Abbr",),
        caveats=(
            "Census API timeseries/govslocalfin exposes ONLY national (sumlevel 010) and "
            "state-level (sumlevel 040) aggregates; county-level local units are published "
            "separately in alfin_county_units.parquet.",
            "National aggregate rows (sumlevel 010) carry State_Abbr='US' and state_fips='00', "
            "so State_Abbr and state_fips suppress RefSpec geography concept tags and opt out "
            "of dim_state auto-linking.",
            "Upstream AMOUNT is reported in thousands of USD ($1,000) and multiplied by 1000.0 "
            "into amount_usd.",
            "Election administration is pooled inside Other and Unallocable general expenditure "
            "(LF0196-LF0198 / Code 89); all rows carry coa_scope_grade='general_admin_proxy'.",
        ),
        description=(
            "U.S. national (010) and state-level (040) State & Local Government Finance "
            "benchmarks from Census Bureau timeseries/govslocalfin API (2017-2024)."
        ),
        physical_name="alfin_state_benchmarks.parquet",
        tags=("finance", "census", "alfin", "state_benchmarks", "tier_b"),
    ),
}


@dataclass(frozen=True)
class AlfinStateApiBuildResult:
    """Outputs and verification receipts produced by `build_alfin_state_benchmarks`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    raw_json_path: Path
    years_processed: tuple[int, ...]
    row_count: int


def _redact_secret(text: str) -> str:
    """Redact API key query tokens from strings before logging or raising."""
    return _SECRET_QUERY_RE.sub(r"\1REDACTED", str(text))


def _classify_survey_kind(year: int) -> str:
    return "census_5yr" if (int(year) % 5 == 2) else "annual_sample"


def _parse_census_float(raw: Any) -> float:
    if raw is None:
        return float("nan")
    text = str(raw).strip()
    if text.lower() in _CENSUS_NULL_TOKENS:
        return float("nan")
    try:
        val = float(text)
    except ValueError:
        return float("nan")
    if np.isfinite(val) and val.is_integer() and int(val) in _CENSUS_NUMERIC_SENTINELS:
        return float("nan")
    return val


def _rows_from_census_matrix(matrix: Sequence[Sequence[Any]]) -> list[dict[str, Any]]:
    """Convert a Census API 2D JSON array into row dicts using first occurrence of each header."""
    if not matrix or len(matrix) < 2:
        return []
    header = [str(col).strip() for col in matrix[0]]
    col_indices: dict[str, int] = {}
    for idx, col in enumerate(header):
        if col not in col_indices:
            col_indices[col] = idx
    out: list[dict[str, Any]] = []
    for raw_row in matrix[1:]:
        rec: dict[str, Any] = {}
        for col, idx in col_indices.items():
            rec[col] = raw_row[idx] if idx < len(raw_row) else None
        out.append(rec)
    return out


def fetch_alfin_state_year_payload(
    *,
    years: Sequence[int] = DEFAULT_YEARS,
    api_key: str,
    endpoint_url: str = ALFIN_STATE_API_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Fetch US (010) and state (040) rows from Census `govslocalfin` API across `years`."""
    if not api_key or not api_key.strip():
        raise RuntimeError(f"Missing required API credential: {CENSUS_API_ENV_VAR}")

    own_client = client is None
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT},
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    get_expr = ",".join(REQUEST_VARIABLES)
    records: list[dict[str, Any]] = []
    try:
        for yr in sorted({int(y) for y in years}):
            for geo_level, for_clause in (("us", "us:*"), ("state", "state:*")):
                params = {
                    "get": get_expr,
                    "for": for_clause,
                    "time": str(yr),
                    "key": api_key,
                }
                try:
                    resp = active_client.get(endpoint_url, params=params, timeout=timeout)
                    resp.raise_for_status()
                except httpx.HTTPError as exc:
                    raise RuntimeError(
                        f"Census govslocalfin request failed for year={yr} geo={geo_level}: "
                        f"{_redact_secret(str(exc))}"
                    ) from None

                if resp.status_code == 204 or not resp.content.strip():
                    logger.warning(f"Census govslocalfin returned 204/empty for {yr} {geo_level}")
                    continue
                payload = resp.json()
                if not isinstance(payload, list) or not payload:
                    raise ValueError(
                        f"Unexpected Census govslocalfin payload type for {yr} {geo_level}: "
                        f"{type(payload).__name__}"
                    )
                batch = _rows_from_census_matrix(payload)
                for row in batch:
                    row["_geo_level"] = geo_level
                    row["_query_year"] = yr
                records.extend(batch)
                logger.info(
                    f"Fetched Census govslocalfin year={yr} geo={geo_level}: {len(batch)} rows"
                )
    finally:
        if own_client:
            active_client.close()
    return records


def parse_alfin_state_records(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    source_url: str = ALFIN_STATE_API_URL,
) -> pd.DataFrame:
    """Normalize Census `govslocalfin` API rows to strict ODCS-aligned Arrow schema."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), ALFIN_STATE_BENCHMARKS_SCHEMA)

    clean_url = _redact_secret(source_url.split("?", 1)[0])
    parsed: list[dict[str, Any]] = []
    for row in raw_rows:
        yr_raw = clean_opt_str_scalar(row.get("YEAR")) or clean_opt_str_scalar(
            row.get("_query_year")
        )
        if yr_raw is None:
            raise ValueError(f"Census govslocalfin row missing YEAR: {dict(row)!r}")
        yr = int(float(yr_raw))

        geo_id = clean_opt_str_scalar(row.get("GEO_ID"))
        if geo_id is None:
            raise ValueError(f"Census govslocalfin row missing GEO_ID: {dict(row)!r}")

        geo_level = clean_opt_str_scalar(row.get("_geo_level"))
        if geo_level is None:
            geo_level = "us" if geo_id.startswith("010") else "state"

        if geo_level == "us" or geo_id.startswith("010"):
            geo_level_norm = "us"
            sumlevel = "010"
            state_fips = "00"
            state_abbr = "US"
        else:
            geo_level_norm = "state"
            sumlevel = "040"
            raw_st = (
                clean_opt_str_scalar(row.get("STATE"))
                or clean_opt_str_scalar(row.get("state"))
                or (geo_id[-2:] if len(geo_id) >= 2 else None)
            )
            if raw_st is None or not raw_st.isdigit():
                raise ValueError(f"Invalid state FIPS in govslocalfin row: {dict(row)!r}")
            state_fips = raw_st.zfill(2)
            state_abbr = STATE_FIPS_TO_ABBR.get(state_fips)
            if state_abbr is None:
                raise ValueError(f"Unknown state FIPS {state_fips!r} in govslocalfin row.")

        govtype_code = clean_opt_str_scalar(row.get("GOVTYPE")) or ""
        govtype_label = clean_opt_str_scalar(row.get("GOVTYPE_LABEL"))
        agg_desc_code = (clean_opt_str_scalar(row.get("AGG_DESC")) or "").upper()
        agg_desc_label = clean_opt_str_scalar(row.get("AGG_DESC_LABEL"))
        if not govtype_code or not agg_desc_code:
            raise ValueError(f"govslocalfin row missing GOVTYPE or AGG_DESC: {dict(row)!r}")

        amt_k = _parse_census_float(row.get("AMOUNT"))
        amt_usd = amt_k * 1000.0 if np.isfinite(amt_k) else float("nan")
        amt_cv = _parse_census_float(row.get("AMOUNT_CV"))

        is_c89 = agg_desc_code in CODE_89_AGG_DESC_CODES or (
            agg_desc_label is not None and "other and unallocable" in agg_desc_label.lower()
        )

        parsed.append(
            {
                "Year": yr,
                "geo_level": geo_level_norm,
                "sumlevel": sumlevel,
                "geo_id": geo_id,
                "State_Abbr": state_abbr,
                "state_fips": state_fips,
                "govtype_code": govtype_code,
                "govtype_label": govtype_label,
                "agg_desc_code": agg_desc_code,
                "agg_desc_label": agg_desc_label,
                "amount_thousands_usd": amt_k,
                "amount_usd": amt_usd,
                "amount_cv_pct": amt_cv,
                "alfin_survey_kind": _classify_survey_kind(yr),
                "is_code_89_general_gov_nec": bool(is_c89),
                "coa_scope_grade": "general_admin_proxy",
                "source_url": clean_url,
            }
        )

    df = pd.DataFrame(parsed)
    dup_mask = df.duplicated(subset=["Year", "geo_id", "govtype_code", "agg_desc_code"], keep=False)
    if dup_mask.any():
        dups = (
            df.loc[dup_mask, ["Year", "geo_id", "govtype_code", "agg_desc_code"]]
            .head(5)
            .to_dict("records")
        )
        raise ValueError(f"ALFIN state benchmarks table has duplicate primary keys: {dups}")

    projected = project_allowlist_columns(df, ALFIN_STATE_BENCHMARKS_ALLOWLIST, strict=True)
    projected = projected.sort_values(
        by=["Year", "sumlevel", "state_fips", "govtype_code", "agg_desc_code"],
        kind="mergesort",
    ).reset_index(drop=True)
    return apply_arrow_schema(projected, ALFIN_STATE_BENCHMARKS_SCHEMA)


def build_alfin_state_benchmarks(
    data_dir: Path | None = None,
    *,
    years: Sequence[int] = DEFAULT_YEARS,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    api_key: str | None = None,
    env_file: Path | None = None,
    endpoint_url: str = ALFIN_STATE_API_URL,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
) -> AlfinStateApiBuildResult:
    """Fetch (or read cached), normalize, and write `alfin_state_benchmarks.parquet`."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    assert_disk_headroom(eff_out_dir)

    ordered_years = tuple(sorted({int(y) for y in years}))
    if not ordered_years:
        raise ValueError("build_alfin_state_benchmarks requires at least one year.")

    raw_json_path = eff_raw_dir / "alfin_state_benchmarks_raw.json"
    if offline:
        if not raw_json_path.is_file() or raw_json_path.stat().st_size == 0:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached raw JSON {raw_json_path}."
            )
        raw_rows = json.loads(raw_json_path.read_text(encoding="utf-8"))
        if not isinstance(raw_rows, list):
            raise ValueError(f"Expected JSON list in cached {raw_json_path}.")
    elif raw_json_path.is_file() and raw_json_path.stat().st_size > 0 and transport is None:
        raw_rows = json.loads(raw_json_path.read_text(encoding="utf-8"))
        if not isinstance(raw_rows, list):
            raise ValueError(f"Expected JSON list in cached {raw_json_path}.")
    else:
        resolved_key = (
            api_key
            if api_key is not None
            else load_env_key(CENSUS_API_ENV_VAR, required=True, env_file=env_file)
        )
        assert resolved_key is not None
        eff_transport = blocked_network_transport() if offline else transport
        raw_rows = fetch_alfin_state_year_payload(
            years=ordered_years,
            api_key=resolved_key,
            endpoint_url=endpoint_url,
            transport=eff_transport,
            timeout=timeout,
        )
        write_text_atomic(json.dumps(raw_rows, indent=2, sort_keys=True) + "\n", raw_json_path)

    raw_sha = file_sha256(raw_json_path)
    df = parse_alfin_state_records(raw_rows, source_url=endpoint_url)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context="alfin_state_benchmarks")

    clean_url = _redact_secret(endpoint_url.split("?", 1)[0])
    out_pq, out_rec = write_parquet_with_receipt(
        df,
        eff_out_dir / "alfin_state_benchmarks.parquet",
        source_urls=[clean_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={raw_json_path.name: raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "years": list(ordered_years),
            "sumlevels": ["010", "040"],
            "coa_scope_grade": "general_admin_proxy",
            "state_count": int(df.loc[df["geo_level"] == "state", "State_Abbr"].nunique())
            if not df.empty
            else 0,
        },
    )
    verify_parquet_receipt(out_pq)
    out_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(out_pq, DATASET_SPECS["alfin_state_benchmarks"]),
        out_pq.with_suffix(".odcs.json"),
    )

    logger.success(
        f"Built ALFIN state benchmarks: {len(df)} rows across {len(ordered_years)} years -> "
        f"{out_pq}"
    )
    return AlfinStateApiBuildResult(
        paths=paths,
        parquet_path=out_pq,
        receipt_path=out_rec,
        odcs_path=out_odcs,
        raw_json_path=raw_json_path,
        years_processed=ordered_years,
        row_count=len(df),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch US and state fiscal benchmarks from Census govslocalfin API."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--output-dir", type=Path, default=None, help="Override Parquet output dir."
    )
    parser.add_argument("--raw-dir", type=Path, default=None, help="Override raw JSON staging dir.")
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional .env file containing CENSUS_API_KEY.",
    )
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=list(DEFAULT_YEARS),
        help="Survey years to fetch (default: 2017-2024).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw JSON offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_alfin_state_benchmarks(
        args.data_dir,
        years=args.years,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        env_file=args.env_file,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "ALFIN_STATE_API_URL",
    "ALFIN_STATE_BENCHMARKS_ALLOWLIST",
    "ALFIN_STATE_BENCHMARKS_SCHEMA",
    "CENSUS_API_ENV_VAR",
    "CODE_89_AGG_DESC_CODES",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_YEARS",
    "ENTITY_GRAIN",
    "REQUEST_VARIABLES",
    "SUBDIR",
    "AlfinStateApiBuildResult",
    "build_alfin_state_benchmarks",
    "fetch_alfin_state_year_payload",
    "main",
    "parse_alfin_state_records",
]
