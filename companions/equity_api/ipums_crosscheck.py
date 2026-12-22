"""Opt-in IPUMS v2 REST API client and aggregate-only CPS cross-check module.

Tier C (`voter_aggregate`) companion connector targeting ``https://api.ipums.org/`` (v2).

Key operational & security guardrails:
1. **Raw Authorization header (NO ``Bearer `` prefix):** IPUMS API v2 authenticates via
   ``Authorization: <IPUMS_API_KEY>`` directly (live-probed HTTP 200; adding ``Bearer ``
   returns HTTP 401). :func:`build_ipums_headers` fails closed if ``Bearer `` is prefixed.
2. **Catalog discovery & extract workflow:** Supports paginated metadata discovery for CPS
   November Voting & Registration supplements (``cps2014_11s..cps2024_11s``, ``cps2026_11s``)
   and NHGIS decennial datasets (``2020_PL94171``, ``2020_DHCa``, ``2020_DHCb``,
   ``2020_DHCc``), plus v2 extract submission and polling without ``ipumspy``.
3. **Zero microdata persistence:** Raw person-level IPUMS extracts are NEVER written into
   ``data/external/`` or Git. :func:`summarize_ipums_cps_microdata` streams CSV/CSV.GZ
   inputs in memory, strips all person/household IDs, aggregates to state-by-year voter
   estimates, and writes ONLY aggregate Parquet tables verified by
   :func:`companions.common.assert_entity_grain_pii_clean` + sibling ``.sha256.json``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from hashlib import sha256
import json
from pathlib import Path
import re
import time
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
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "equity_api_ipums_crosscheck"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_api/ipums_crosscheck"

IPUMS_API_ENV_VAR: str = "IPUMS_API_KEY"
IPUMS_API_BASE_URL: str = "https://api.ipums.org"
IPUMS_API_VERSION: int = 2

TARGET_CPS_NOV_SAMPLES: tuple[str, ...] = (
    "cps2014_11s",
    "cps2016_11s",
    "cps2018_11s",
    "cps2020_11s",
    "cps2022_11s",
    "cps2024_11s",
    "cps2026_11s",
)
TARGET_NHGIS_DATASETS: tuple[str, ...] = (
    "2020_PL94171",
    "2020_DHCa",
    "2020_DHCb",
    "2020_DHCc",
)
DEFAULT_CPS_EXTRACT_VARIABLES: tuple[str, ...] = (
    "YEAR",
    "STATEFIP",
    "COUNTY",
    "AGE",
    "CITIZEN",
    "VOTED",
    "VOTEHOW",
    "VOTEWHEN",
    "DIFFANY",
    "DIFFHEAR",
    "DIFFEYE",
    "DIFFREM",
    "DIFFPHYS",
    "DIFFCARE",
    "DIFFMOB",
    "VOSUPPWT",
    "WTFINL",
)

_CPS_NOV_YEAR_RE = re.compile(r"^cps(\d{4})_11s$", re.IGNORECASE)
_SECRET_HEADER_RE = re.compile(r"(authorization\s*[:=]\s*)[^\s,'\"}]+", re.IGNORECASE)

IPUMS_CATALOG_SCHEMA: pa.Schema = pa.schema(
    [
        ("collection", pa.string()),
        ("resource_name", pa.string()),
        ("description", pa.string()),
        ("group_name", pa.string()),
        ("election_year", pa.int64()),
        ("is_target_resource", pa.bool_()),
    ]
)

IPUMS_CPS_STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("ipums_unweighted_cvap_n", pa.int64()),
        ("ipums_weighted_cvap_n", pa.float64()),
        ("ipums_effective_n", pa.float64()),
        ("ipums_turnout_valid_resp", pa.float64()),
        ("ipums_turnout_census_coded", pa.float64()),
        ("ipums_disability_cvap_share", pa.float64()),
        ("ipums_disability_turnout_rate", pa.float64()),
        ("ipums_nondisability_turnout_rate", pa.float64()),
        ("ipums_disability_turnout_gap", pa.float64()),
    ]
)

IPUMS_CROSSCHECK_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("ipums_unweighted_cvap_n", pa.int64()),
        ("ipums_weighted_cvap_n", pa.float64()),
        ("ipums_effective_n", pa.float64()),
        ("ipums_turnout_valid_resp", pa.float64()),
        ("census_turnout_valid_resp", pa.float64()),
        ("turnout_abs_diff", pa.float64()),
        ("ipums_disability_turnout_rate", pa.float64()),
        ("census_disability_turnout_rate", pa.float64()),
        ("disability_turnout_abs_diff", pa.float64()),
        ("ipums_disability_turnout_gap", pa.float64()),
        ("census_disability_turnout_gap", pa.float64()),
        ("disability_gap_abs_diff", pa.float64()),
        ("tolerance", pa.float64()),
        ("crosscheck_pass", pa.bool_()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ipums_catalog": DatasetSpec(
        dataset_id="equity_api_ipums_catalog",
        table_name="ipums_catalog_resources",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("collection", "resource_name"),
        caveats=(
            "Discovered via IPUMS v2 metadata endpoints using raw Authorization token.",
            "Catalog metadata only; no individual microdata is downloaded or persisted.",
        ),
        description=(
            "IPUMS v2 catalog inventory covering CPS November Voting supplements and NHGIS "
            "2020 decennial datasets."
        ),
        physical_name="ipums_catalog_resources.parquet",
        tags=("ipums", "cps", "nhgis", "catalog", "equity"),
    ),
    "ipums_cps_crosscheck": DatasetSpec(
        dataset_id="equity_api_ipums_cps_crosscheck",
        table_name="ipums_cps_crosscheck_state",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="cps_voting_disability_state",
                to_columns=("Year", "State_Abbr"),
                relationship_type="foreignKey",
                description="Aggregate cross-check against Census API CPS Voting state panel.",
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
        },
        caveats=(
            "Aggregate-only cross-check between IPUMS CPS Voting supplements and direct Census "
            "API CPS Voting aggregates; raw microdata is never written to data/external/ or Git.",
            "IPUMS CPS codes VOTED=2 (voted), VOTED=1 (did not vote) and DIFFANY=2 (has "
            "disability), DIFFANY=1 (no disability).",
        ),
        description=(
            "State-by-year aggregate parity cross-check between IPUMS CPS Voting extracts and "
            "direct Census API CPS Voting estimates."
        ),
        physical_name="ipums_cps_crosscheck_state.parquet",
        tags=("ipums", "cps", "crosscheck", "disability", "equity"),
    ),
}


def sanitize_ipums_error(text: str, *, api_key: str | None = None) -> str:
    """Redact any API key or Authorization header before logging or raising."""
    cleaned = _SECRET_HEADER_RE.sub(r"\1***", str(text))
    if api_key and api_key.strip():
        cleaned = cleaned.replace(api_key.strip(), "***")
    return cleaned


def build_ipums_headers(api_key: str) -> dict[str, str]:
    """Construct IPUMS v2 HTTP headers with raw ``Authorization: {IPUMS_API_KEY}`` (NO Bearer)."""
    token = str(api_key).strip()
    if not token:
        raise ValueError("IPUMS API key cannot be empty.")
    if token.lower().startswith("bearer "):
        raise ValueError(
            "IPUMS v2 API requires a raw Authorization header WITHOUT 'Bearer ' prefix."
        )
    return {
        "Authorization": token,
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": DEFAULT_USER_AGENT,
    }


def _resolve_ipums_key(api_key: str | None, env_file: Path | None) -> str:
    key = (
        api_key.strip()
        if isinstance(api_key, str) and api_key.strip()
        else load_env_key(IPUMS_API_ENV_VAR, required=True, env_file=env_file)
    )
    assert key is not None
    return key


def fetch_ipums_metadata_paginated(
    collection: str,
    resource: str,
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    page_size: int = 500,
    max_pages: int = 50,
    base_url: str = IPUMS_API_BASE_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[list[dict[str, Any]], list[str], str]:
    """Paginate an IPUMS v2 metadata endpoint (e.g. ``cps/samples`` or ``nhgis/datasets``)."""
    key = _resolve_ipums_key(api_key, env_file)
    headers = build_ipums_headers(key)

    own_client = client is None
    active_client = (
        httpx.Client(
            headers=headers,
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    clean_base = base_url.rstrip("/")
    next_url: str | None = (
        f"{clean_base}/metadata/{collection}/{resource}"
        f"?version={IPUMS_API_VERSION}&pageNumber=1&pageSize={int(page_size)}"
    )
    records: list[dict[str, Any]] = []
    visited_urls: list[str] = []
    hasher = sha256()

    try:
        for _ in range(max_pages):
            if not next_url:
                break
            visited_urls.append(next_url)
            req_headers = None if own_client else headers
            try:
                resp = active_client.get(next_url, headers=req_headers, timeout=timeout)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise RuntimeError(
                    f"IPUMS metadata request failed ({next_url}): "
                    f"{sanitize_ipums_error(str(exc), api_key=key)}"
                ) from None

            hasher.update(resp.content)
            payload = resp.json()
            if not isinstance(payload, Mapping):
                raise ValueError(f"Expected JSON object from IPUMS metadata {next_url}.")
            batch = payload.get("data", [])
            if not isinstance(batch, list):
                raise ValueError(f"Expected list in IPUMS 'data' from {next_url}.")
            records.extend(item for item in batch if isinstance(item, Mapping))

            links = payload.get("links")
            cand_next = links.get("nextPage") if isinstance(links, Mapping) else None
            if isinstance(cand_next, str) and cand_next.strip():
                next_url = parse.urljoin(f"{clean_base}/", cand_next.strip())
            else:
                next_url = None
        else:
            raise RuntimeError(
                f"IPUMS metadata pagination hit max_pages={max_pages} on {collection}/{resource}."
            )
    finally:
        if own_client:
            active_client.close()

    return records, visited_urls, hasher.hexdigest()


def discover_ipums_catalog(
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    include_cps: bool = True,
    include_nhgis: bool = True,
    only_targets: bool = False,
    base_url: str = IPUMS_API_BASE_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, list[str], dict[str, str]]:
    """Discover CPS November Voting samples and NHGIS 2020 decennial datasets via IPUMS v2."""
    target_cps = set(TARGET_CPS_NOV_SAMPLES)
    target_nhgis = set(TARGET_NHGIS_DATASETS)

    rows: list[dict[str, Any]] = []
    source_urls: list[str] = []
    raw_hashes: dict[str, str] = {}

    if include_cps:
        cps_items, cps_urls, cps_sha = fetch_ipums_metadata_paginated(
            "cps",
            "samples",
            api_key=api_key,
            env_file=env_file,
            base_url=base_url,
            client=client,
            transport=transport,
            timeout=timeout,
        )
        source_urls.extend(cps_urls)
        raw_hashes["cps_samples"] = cps_sha
        for item in cps_items:
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            m = _CPS_NOV_YEAR_RE.match(name)
            is_nov = m is not None
            is_target = name in target_cps
            if only_targets and not is_target:
                continue
            if not is_nov and not is_target:
                continue
            rows.append(
                {
                    "collection": "cps",
                    "resource_name": name,
                    "description": str(item.get("description") or "").strip() or None,
                    "group_name": "CPS Voting & Registration Supplement",
                    "election_year": int(m.group(1)) if m else None,
                    "is_target_resource": is_target,
                }
            )

    if include_nhgis:
        nhgis_items, nhgis_urls, nhgis_sha = fetch_ipums_metadata_paginated(
            "nhgis",
            "datasets",
            api_key=api_key,
            env_file=env_file,
            base_url=base_url,
            client=client,
            transport=transport,
            timeout=timeout,
        )
        source_urls.extend(nhgis_urls)
        raw_hashes["nhgis_datasets"] = nhgis_sha
        for item in nhgis_items:
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            is_target = name in target_nhgis
            if only_targets and not is_target:
                continue
            if not is_target and not name.startswith("2020_"):
                continue
            rows.append(
                {
                    "collection": "nhgis",
                    "resource_name": name,
                    "description": str(item.get("description") or "").strip() or None,
                    "group_name": str(item.get("group") or "").strip() or None,
                    "election_year": 2020 if name.startswith("2020_") else None,
                    "is_target_resource": is_target,
                }
            )

    df = pd.DataFrame(rows)
    if not df.empty:
        df = (
            df.drop_duplicates(subset=["collection", "resource_name"], keep="last")
            .sort_values(["collection", "resource_name"], kind="mergesort")
            .reset_index(drop=True)
        )
    return apply_arrow_schema(df, IPUMS_CATALOG_SCHEMA), source_urls, raw_hashes


def build_cps_extract_definition(
    samples: Sequence[str] = TARGET_CPS_NOV_SAMPLES[:-1],
    variables: Sequence[str] = DEFAULT_CPS_EXTRACT_VARIABLES,
    *,
    description: str = "eavs_clc CPS November Voting disability cross-check",
    data_format: str = "csv",
) -> dict[str, Any]:
    """Build a valid IPUMS v2 CPS extract request payload."""
    sample_list = [str(s).strip() for s in samples if str(s).strip()]
    var_list = [str(v).strip() for v in variables if str(v).strip()]
    if not sample_list:
        raise ValueError("build_cps_extract_definition requires at least one CPS sample.")
    if not var_list:
        raise ValueError("build_cps_extract_definition requires at least one CPS variable.")
    return {
        "description": description,
        "dataFormat": data_format,
        "dataStructure": {"rectangular": {"on": "P"}},
        "samples": {s: {} for s in sample_list},
        "variables": {v: {} for v in var_list},
    }


def build_nhgis_extract_definition(
    datasets: Mapping[str, Mapping[str, Any]],
    *,
    description: str = "eavs_clc NHGIS 2020 decennial crosswalk check",
    data_format: str = "csv_no_header",
) -> dict[str, Any]:
    """Build a valid IPUMS v2 NHGIS extract request payload."""
    if not datasets:
        raise ValueError("build_nhgis_extract_definition requires at least one dataset entry.")
    return {
        "description": description,
        "dataFormat": data_format,
        "datasets": {str(k): dict(v) for k, v in datasets.items()},
    }


def submit_ipums_extract(
    collection: str,
    definition: Mapping[str, Any],
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    base_url: str = IPUMS_API_BASE_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    """Submit an extract definition to IPUMS v2 ``POST /extracts``."""
    key = _resolve_ipums_key(api_key, env_file)
    headers = build_ipums_headers(key)
    url = f"{base_url.rstrip('/')}/extracts"
    params = {"collection": str(collection).strip(), "version": str(IPUMS_API_VERSION)}

    own_client = client is None
    active_client = (
        httpx.Client(headers=headers, follow_redirects=True, timeout=timeout, transport=transport)
        if own_client
        else client
    )
    assert active_client is not None
    try:
        req_headers = None if own_client else headers
        try:
            resp = active_client.post(
                url,
                params=params,
                json=dict(definition),
                headers=req_headers,
                timeout=timeout,
            )
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"IPUMS extract submission failed ({collection}): "
                f"{sanitize_ipums_error(str(exc), api_key=key)}"
            ) from None
        payload = resp.json()
        if not isinstance(payload, dict) or "number" not in payload:
            raise ValueError(f"Unexpected IPUMS extract submission response: {payload!r}")
        return payload
    finally:
        if own_client:
            active_client.close()


def get_ipums_extract_status(
    collection: str,
    extract_number: int,
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    base_url: str = IPUMS_API_BASE_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    """Query status of an IPUMS v2 extract via ``GET /extracts/{number}``."""
    key = _resolve_ipums_key(api_key, env_file)
    headers = build_ipums_headers(key)
    url = f"{base_url.rstrip('/')}/extracts/{int(extract_number)}"
    params = {"collection": str(collection).strip(), "version": str(IPUMS_API_VERSION)}

    own_client = client is None
    active_client = (
        httpx.Client(headers=headers, follow_redirects=True, timeout=timeout, transport=transport)
        if own_client
        else client
    )
    assert active_client is not None
    try:
        req_headers = None if own_client else headers
        try:
            resp = active_client.get(url, params=params, headers=req_headers, timeout=timeout)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"IPUMS extract status query failed ({collection} #{extract_number}): "
                f"{sanitize_ipums_error(str(exc), api_key=key)}"
            ) from None
        payload = resp.json()
        if not isinstance(payload, dict):
            raise ValueError(f"Unexpected IPUMS extract status payload: {payload!r}")
        return payload
    finally:
        if own_client:
            active_client.close()


def poll_ipums_extract(
    collection: str,
    extract_number: int,
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    poll_interval: float = 5.0,
    max_polls: int = 120,
    base_url: str = IPUMS_API_BASE_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    """Poll an IPUMS v2 extract until ``completed``, raising cleanly on failure/timeout."""
    last_payload: dict[str, Any] = {}
    for attempt in range(max_polls):
        last_payload = get_ipums_extract_status(
            collection,
            extract_number,
            api_key=api_key,
            env_file=env_file,
            base_url=base_url,
            client=client,
            transport=transport,
            timeout=timeout,
        )
        status = str(last_payload.get("status") or "").strip().lower()
        if status == "completed":
            return last_payload
        if status in {"failed", "cancelled", "canceled"}:
            raise RuntimeError(
                f"IPUMS extract {collection} #{extract_number} ended with status={status!r}."
            )
        if attempt + 1 < max_polls and poll_interval > 0:
            time.sleep(poll_interval)
    raise TimeoutError(
        f"IPUMS extract {collection} #{extract_number} did not complete after {max_polls} polls "
        f"(last status={last_payload.get('status')!r})."
    )


def _safe_div(num: np.ndarray, den: np.ndarray) -> np.ndarray:
    res = np.full(len(num), np.nan, dtype="float64")
    mask = np.isfinite(num) & np.isfinite(den) & (den > 0.0)
    res[mask] = num[mask] / den[mask]
    return res


def summarize_ipums_cps_microdata(
    source: pd.DataFrame | Path,
    *,
    chunksize: int = 200_000,
) -> pd.DataFrame:
    """Aggregate IPUMS CPS Voting microdata in memory to state-by-year voter aggregates.

    Strictly drops all person/household identifiers (``CPSIDP``, ``CPSID``, ``SERIAL``,
    ``PERNUM``) and never writes microdata to disk.
    """
    keep_cols = {
        "YEAR",
        "STATEFIP",
        "STATE_ABBR",
        "AGE",
        "CITIZEN",
        "VOTED",
        "DIFFANY",
        "VOSUPPWT",
        "WTFINL",
    }

    if isinstance(source, pd.DataFrame):
        chunks: Sequence[pd.DataFrame] = [source]
    else:
        path = Path(source)
        if not path.is_file():
            raise FileNotFoundError(f"IPUMS CPS microdata file not found: {path}")
        chunks = pd.read_csv(
            path,
            usecols=lambda c: str(c).strip().upper() in keep_cols,
            chunksize=chunksize,
            low_memory=False,
        )

    partials: list[pd.DataFrame] = []
    for raw_chunk in chunks:
        if raw_chunk.empty:
            continue
        df = raw_chunk.rename(columns={c: str(c).strip().upper() for c in raw_chunk.columns})
        if "YEAR" not in df.columns:
            raise ValueError("IPUMS CPS microdata missing required column 'YEAR'.")
        if "STATE_ABBR" in df.columns:
            st = normalize_state_abbr(df["STATE_ABBR"])
        elif "STATEFIP" in df.columns:
            st2 = (
                df["STATEFIP"]
                .astype("string")
                .str.strip()
                .str.replace(r"\.0$", "", regex=True)
                .str.zfill(2)
            )
            st = normalize_state_abbr(st2.map(STATE_FIPS_TO_ABBR))
        else:
            raise ValueError("IPUMS CPS microdata requires 'STATEFIP' or 'STATE_ABBR'.")

        weight_col = "VOSUPPWT" if "VOSUPPWT" in df.columns else "WTFINL"
        if weight_col not in df.columns:
            raise ValueError("IPUMS CPS microdata requires 'VOSUPPWT' or 'WTFINL' weight column.")

        w = pd.to_numeric(df[weight_col], errors="coerce").to_numpy(dtype="float64")
        age = (
            pd.to_numeric(df["AGE"], errors="coerce").fillna(-1).to_numpy(dtype="int64")
            if "AGE" in df.columns
            else np.full(len(df), 18, dtype="int64")
        )
        cit = (
            pd.to_numeric(df["CITIZEN"], errors="coerce").fillna(-1).to_numpy(dtype="int64")
            if "CITIZEN" in df.columns
            else np.ones(len(df), dtype="int64")
        )
        year_arr = pd.to_numeric(df["YEAR"], errors="coerce").fillna(-1).to_numpy(dtype="int64")

        # IPUMS CITIZEN: 0=NIU (native in older samples), 1..4=US citizen, 5=Not a citizen.
        mask = (
            (year_arr > 0)
            & st.notna().to_numpy(dtype=bool)
            & np.isfinite(w)
            & (w > 0.0)
            & (age >= 18)
            & np.isin(cit, [0, 1, 2, 3, 4])
        )
        if not np.any(mask):
            continue

        yr_m = year_arr[mask]
        st_m = st.loc[mask].to_numpy()
        w_m = w[mask]
        voted_code = (
            pd.to_numeric(df.loc[mask, "VOTED"], errors="coerce").fillna(99).to_numpy(dtype="int64")
            if "VOTED" in df.columns
            else np.full(len(w_m), 99, dtype="int64")
        )
        diff_code = (
            pd.to_numeric(df.loc[mask, "DIFFANY"], errors="coerce")
            .fillna(0)
            .to_numpy(dtype="int64")
            if "DIFFANY" in df.columns
            else np.zeros(len(w_m), dtype="int64")
        )

        voted = voted_code == 2
        did_not_vote = voted_code == 1
        dis_yes = diff_code == 2
        dis_no = diff_code == 1
        dis_valid = dis_yes | dis_no

        part = (
            pd.DataFrame(
                {
                    "Year": yr_m,
                    "State_Abbr": st_m,
                    "unweighted_n": np.ones(len(w_m), dtype="int64"),
                    "w_cvap": w_m,
                    "w_sq": w_m * w_m,
                    "w_v": np.where(voted, w_m, 0.0),
                    "w_nv": np.where(did_not_vote, w_m, 0.0),
                    "w_dis_valid": np.where(dis_valid, w_m, 0.0),
                    "w_dis_yes": np.where(dis_yes, w_m, 0.0),
                    "w_dis_v": np.where(dis_yes & voted, w_m, 0.0),
                    "w_dis_nv": np.where(dis_yes & did_not_vote, w_m, 0.0),
                    "w_nondis_v": np.where(dis_no & voted, w_m, 0.0),
                    "w_nondis_nv": np.where(dis_no & did_not_vote, w_m, 0.0),
                }
            )
            .groupby(["Year", "State_Abbr"], as_index=False, sort=True)
            .sum(numeric_only=True)
        )
        partials.append(part)

    if not partials:
        return apply_arrow_schema(pd.DataFrame(), IPUMS_CPS_STATE_SCHEMA)

    summed = (
        pd.concat(partials, ignore_index=True)
        .groupby(["Year", "State_Abbr"], as_index=False, sort=True)
        .sum(numeric_only=True)
    )
    w_cvap = summed["w_cvap"].to_numpy(dtype="float64")
    w_v = summed["w_v"].to_numpy(dtype="float64")
    w_nv = summed["w_nv"].to_numpy(dtype="float64")
    dis_rate = _safe_div(
        summed["w_dis_v"].to_numpy(dtype="float64"),
        summed["w_dis_v"].to_numpy(dtype="float64") + summed["w_dis_nv"].to_numpy(dtype="float64"),
    )
    nondis_rate = _safe_div(
        summed["w_nondis_v"].to_numpy(dtype="float64"),
        summed["w_nondis_v"].to_numpy(dtype="float64")
        + summed["w_nondis_nv"].to_numpy(dtype="float64"),
    )
    out = pd.DataFrame(
        {
            "Year": summed["Year"],
            "State_Abbr": summed["State_Abbr"],
            "ipums_unweighted_cvap_n": summed["unweighted_n"],
            "ipums_weighted_cvap_n": w_cvap,
            "ipums_effective_n": _safe_div(w_cvap * w_cvap, summed["w_sq"].to_numpy("float64")),
            "ipums_turnout_valid_resp": _safe_div(w_v, w_v + w_nv),
            "ipums_turnout_census_coded": _safe_div(w_v, w_cvap),
            "ipums_disability_cvap_share": _safe_div(
                summed["w_dis_yes"].to_numpy(dtype="float64"),
                summed["w_dis_valid"].to_numpy(dtype="float64"),
            ),
            "ipums_disability_turnout_rate": dis_rate,
            "ipums_nondisability_turnout_rate": nondis_rate,
            "ipums_disability_turnout_gap": dis_rate - nondis_rate,
        }
    )
    return apply_arrow_schema(out, IPUMS_CPS_STATE_SCHEMA)


def crosscheck_ipums_vs_census_cps(
    ipums_state_df: pd.DataFrame,
    census_state_df: pd.DataFrame,
    *,
    tolerance: float = 0.015,
) -> pd.DataFrame:
    """Compare aggregate IPUMS CPS Voting estimates against direct Census API CPS aggregates."""
    if ipums_state_df.empty or census_state_df.empty:
        return apply_arrow_schema(pd.DataFrame(), IPUMS_CROSSCHECK_SCHEMA)

    left = ipums_state_df.copy()
    right = census_state_df.copy()
    left["Year"] = pd.to_numeric(left["Year"], errors="coerce").astype("int64")
    right["Year"] = pd.to_numeric(right["Year"], errors="coerce").astype("int64")
    left["State_Abbr"] = normalize_state_abbr(left["State_Abbr"])
    right["State_Abbr"] = normalize_state_abbr(right["State_Abbr"])

    right_cols = [
        "Year",
        "State_Abbr",
        "raw_turnout_valid_resp",
        "raw_disability_turnout_rate",
        "raw_disability_turnout_gap",
    ]
    missing = [c for c in right_cols if c not in right.columns]
    if missing:
        raise ValueError(f"census_state_df missing required cross-check column(s): {missing}")

    merged = left.merge(
        right.loc[:, right_cols].rename(
            columns={
                "raw_turnout_valid_resp": "census_turnout_valid_resp",
                "raw_disability_turnout_rate": "census_disability_turnout_rate",
                "raw_disability_turnout_gap": "census_disability_turnout_gap",
            }
        ),
        on=["Year", "State_Abbr"],
        how="inner",
    )
    if merged.empty:
        return apply_arrow_schema(pd.DataFrame(), IPUMS_CROSSCHECK_SCHEMA)

    t_diff = (
        pd.to_numeric(merged["ipums_turnout_valid_resp"], errors="coerce")
        - pd.to_numeric(merged["census_turnout_valid_resp"], errors="coerce")
    ).abs()
    d_diff = (
        pd.to_numeric(merged["ipums_disability_turnout_rate"], errors="coerce")
        - pd.to_numeric(merged["census_disability_turnout_rate"], errors="coerce")
    ).abs()
    g_diff = (
        pd.to_numeric(merged["ipums_disability_turnout_gap"], errors="coerce")
        - pd.to_numeric(merged["census_disability_turnout_gap"], errors="coerce")
    ).abs()

    tol = float(tolerance)
    t_ok = t_diff.notna() & (t_diff <= tol)
    d_ok = d_diff.isna() | (d_diff <= tol)
    g_ok = g_diff.isna() | (g_diff <= tol)

    out = pd.DataFrame(
        {
            "Year": merged["Year"],
            "State_Abbr": merged["State_Abbr"],
            "ipums_unweighted_cvap_n": merged["ipums_unweighted_cvap_n"],
            "ipums_weighted_cvap_n": merged["ipums_weighted_cvap_n"],
            "ipums_effective_n": merged["ipums_effective_n"],
            "ipums_turnout_valid_resp": merged["ipums_turnout_valid_resp"],
            "census_turnout_valid_resp": merged["census_turnout_valid_resp"],
            "turnout_abs_diff": t_diff,
            "ipums_disability_turnout_rate": merged["ipums_disability_turnout_rate"],
            "census_disability_turnout_rate": merged["census_disability_turnout_rate"],
            "disability_turnout_abs_diff": d_diff,
            "ipums_disability_turnout_gap": merged["ipums_disability_turnout_gap"],
            "census_disability_turnout_gap": merged["census_disability_turnout_gap"],
            "disability_gap_abs_diff": g_diff,
            "tolerance": np.full(len(merged), tol, dtype="float64"),
            "crosscheck_pass": (t_ok & d_ok & g_ok).to_numpy(dtype=bool),
        }
    )
    out = out.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(out, IPUMS_CROSSCHECK_SCHEMA)


def run_ipums_crosscheck(
    data_dir: Path | None = None,
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    discover_catalog: bool = True,
    ipums_microdata: pd.DataFrame | Path | None = None,
    census_state_df: pd.DataFrame | None = None,
    census_state_parquet: Path | None = None,
    tolerance: float = 0.015,
    out_dir: Path | None = None,
    base_url: str = IPUMS_API_BASE_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> dict[str, Path]:
    """Run IPUMS v2 catalog discovery and/or aggregate-only CPS cross-check."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    outputs: dict[str, Path] = {}

    if discover_catalog:
        cat_df, cat_urls, cat_hashes = discover_ipums_catalog(
            api_key=api_key,
            env_file=env_file,
            base_url=base_url,
            client=client,
            transport=transport,
            timeout=timeout,
        )
        cat_pq, cat_rec = write_parquet_with_receipt(
            cat_df,
            target_dir / "ipums_catalog_resources.parquet",
            source_urls=cat_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=cat_hashes,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "target_cps_samples": list(TARGET_CPS_NOV_SAMPLES),
                "target_nhgis_datasets": list(TARGET_NHGIS_DATASETS),
                "row_count": int(len(cat_df)),
            },
        )
        outputs["catalog_parquet"] = cat_pq
        outputs["catalog_receipt"] = cat_rec
        logger.success(f"IPUMS catalog written: {cat_pq} ({len(cat_df)} resources)")

    if ipums_microdata is not None:
        census_df = census_state_df
        if census_df is None and census_state_parquet is not None:
            census_df = pd.read_parquet(Path(census_state_parquet))
        if census_df is None:
            raise ValueError(
                "run_ipums_crosscheck requires census_state_df or census_state_parquet "
                "when ipums_microdata is supplied."
            )
        ipums_agg = summarize_ipums_cps_microdata(ipums_microdata)
        xcheck_df = crosscheck_ipums_vs_census_cps(ipums_agg, census_df, tolerance=tolerance)
        raw_sha = (
            file_sha256(Path(ipums_microdata))
            if isinstance(ipums_microdata, Path) and ipums_microdata.is_file()
            else None
        )
        xc_pq, xc_rec = write_parquet_with_receipt(
            xcheck_df,
            target_dir / "ipums_cps_crosscheck_state.parquet",
            source_urls=[f"{base_url.rstrip('/')}/extracts?collection=cps&version=2"],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_sha,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "tolerance": float(tolerance),
                "pass_count": int(xcheck_df["crosscheck_pass"].sum()) if len(xcheck_df) else 0,
                "total_pairs": int(len(xcheck_df)),
                "microdata_persisted": False,
            },
        )
        outputs["crosscheck_parquet"] = xc_pq
        outputs["crosscheck_receipt"] = xc_rec
        logger.success(f"IPUMS CPS cross-check written: {xc_pq} ({len(xcheck_df)} pairs)")

    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Discover IPUMS v2 CPS/NHGIS catalog and cross-check CPS aggregates."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--out-dir", type=Path, default=None, help="Optional direct output directory override."
    )
    parser.add_argument(
        "--ipums-csv",
        type=Path,
        default=None,
        help="Optional local IPUMS CPS CSV/CSV.GZ extract for aggregate cross-check.",
    )
    parser.add_argument(
        "--census-parquet",
        type=Path,
        default=None,
        help="Optional Census CPS state Parquet for cross-check comparison.",
    )
    parser.add_argument(
        "--skip-catalog", action="store_true", help="Skip live IPUMS v2 catalog discovery."
    )
    parser.add_argument(
        "--env-file", type=Path, default=None, help="Optional .env file for IPUMS_API_KEY."
    )
    args = parser.parse_args(argv)
    out = run_ipums_crosscheck(
        args.data_dir,
        env_file=args.env_file,
        discover_catalog=not args.skip_catalog,
        ipums_microdata=args.ipums_csv,
        census_state_parquet=args.census_parquet,
        out_dir=args.out_dir,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_CPS_EXTRACT_VARIABLES",
    "ENTITY_GRAIN",
    "IPUMS_API_BASE_URL",
    "IPUMS_API_VERSION",
    "IPUMS_CATALOG_SCHEMA",
    "IPUMS_CPS_STATE_SCHEMA",
    "IPUMS_CROSSCHECK_SCHEMA",
    "TARGET_CPS_NOV_SAMPLES",
    "TARGET_NHGIS_DATASETS",
    "build_cps_extract_definition",
    "build_ipums_headers",
    "build_nhgis_extract_definition",
    "crosscheck_ipums_vs_census_cps",
    "discover_ipums_catalog",
    "fetch_ipums_metadata_paginated",
    "get_ipums_extract_status",
    "poll_ipums_extract",
    "run_ipums_crosscheck",
    "sanitize_ipums_error",
    "submit_ipums_extract",
    "summarize_ipums_cps_microdata",
]


if __name__ == "__main__":
    main()
