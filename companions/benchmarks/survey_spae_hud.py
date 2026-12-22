"""MIT SPAE 2024 voter-experience survey aggregator with optional HUD USPS ZIP-to-County bridge.

Tier C (`voter_aggregate`) companion benchmark connector.

Key operational and methodological guardrails:
1. **In-memory ZIP reads only (macOS APFS case-collision guard):**
   Harvard Dataverse `dataverse_files.zip` for MIT SPAE 2024 (`doi:10.7910/DVN/GWBAP5`)
   ships BOTH ``mitu0051_output.tab`` (lowercase Stata ingest, 6.57 MB, full column names
   ``weight_stacked``, ``weight_final``, ``inputstate``, ``inputzip``, true empty missing
   cells) AND ``MITU0051_OUTPUT.tab`` (uppercase SPSS ingest, 7.50 MB, truncated 8-char
   ``WEIGHT_S``/``WEIGHT_F`` headers and ``99``/``999`` sentinels). Extracting this archive
   to disk on case-insensitive APFS silently overwrites one file with the other. This module
   NEVER extracts the ZIP to disk; it always resolves ``mitu0051_output.tab`` via
   case-sensitive member lookup and streams directly via ``zipfile.ZipFile.open``.
2. **Unescaped quote handling in SPAE free-text columns:**
   The published 2024 ``mitu0051_output.tab`` contains an unescaped double quote inside a
   free-text ``_t`` response (``caseid=1937816230``). Default CSV quoting consumes subsequent
   tabs and corrupts ``inputzip`` and ``inputstate`` on that row. Reading with
   ``quoting=csv.QUOTE_NONE`` (and selecting only analytical numeric/geography columns)
   restores all 10,200 rows cleanly (0 null states; every state's ``weight_stacked`` sums
   to exactly ``200.0``).
3. **Survey weighting & HUD USPS ZIP-to-County bridge:**
   - State-level estimates use ``weight_stacked`` (State RV Weights, summing to 200 per
     state across all 50 states + DC = 10,200 respondents), with Kish effective sample size
     ``effective_n = (sum w)^2 / sum(w^2)``.
   - Optional county-level estimates bridge 5-digit zero-padded ``inputzip`` to
     ``county_fips_2022`` using HUD USPS ZIP-to-County (``type=2``) residential ratios
     (``res_ratio``), weighting each ``(respondent, county)`` link by
     ``weight_stacked * res_ratio`` and reporting ``effective_n`` and state-level
     ``unmatched_zip_share``.
4. **PII / entity-grain guard:**
   All respondent identifiers (``caseid``, ``inputzip``, ``birthyr``, free-text responses)
   are dropped before output, and every Parquet artifact passes
   ``assert_entity_grain_pii_clean(..., entity_grain="voter_aggregate")`` with a sibling
   ``.sha256.json`` receipt.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from pathlib import Path, PurePosixPath
import re
import time
from typing import Any
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    load_env_key,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, file_sha256, write_parquet_atomic

CONNECTOR_NAME: str = "survey_spae_hud"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "benchmarks/spae_hud"

SPAE_2024_DOI: str = "doi:10.7910/DVN/GWBAP5"
SPAE_2024_URL: str = f"https://dataverse.harvard.edu/dataset.xhtml?persistentId={SPAE_2024_DOI}"
SPAE_2024_YEAR: int = 2024
SPAE_DEFAULT_ZIP_NAME: str = "dataverse_files.zip"
SPAE_PREFERRED_TAB_MEMBER: str = "mitu0051_output.tab"

HUD_USPS_API_URL: str = "https://www.huduser.gov/hudapi/public/usps"
HUD_USPS_ZIP_COUNTY_TYPE: int = 2
DEFAULT_HUD_YEAR: int = 2026
DEFAULT_HUD_QUARTER: int = 3

# Standard MIT/Stewart SPAE wait-time category midpoints (minutes) for q12 codes 1..5.
WAIT_TIME_MIDPOINT_MINUTES: dict[int, float] = {
    1: 0.0,  # Not at all
    2: 5.0,  # Less than 10 minutes
    3: 20.0,  # 10 - 30 minutes
    4: 45.0,  # 31 minutes - 1 hour
    5: 75.0,  # More than 1 hour
}

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_WEIGHT_COL_CANDIDATES: tuple[str, ...] = (
    "weight_stacked",
    "weight_state",
    "weight_final",
    "weight",
)
_ANALYTICAL_SOURCE_COLS: frozenset[str] = frozenset(
    {
        "weight_stacked",
        "weight_state",
        "weight_final",
        "weight",
        "inputstate",
        "State_Abbr",
        "state_abbr",
        "st",
        "inputzip",
        "q1",
        "q2",
        "q4",
        "q5",
        "q8",
        "q9",
        "q12",
        "q14",
        "q15",
        "q16",
        "q17",
        "q23",
        "q24",
        "q25",
        "q28",
        "q30",
        "q35",
        "q39",
        "q40",
        "q41",
        "q42",
    }
)
_ZIP5_RE = re.compile(r"^\d{5}$")

_METRIC_SCHEMA_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("unweighted_n", pa.int64()),
    ("weighted_n", pa.float64()),
    ("effective_n", pa.float64()),
    ("weight_final_sum", pa.float64()),
    ("turnout_self_share", pa.float64()),
    ("tried_not_voted_share", pa.float64()),
    ("mode_valid_n", pa.int64()),
    ("mode_in_person_ed_share", pa.float64()),
    ("mode_early_in_person_share", pa.float64()),
    ("mode_mail_absentee_share", pa.float64()),
    ("wait_valid_n", pa.int64()),
    ("wait_none_share", pa.float64()),
    ("wait_under_10m_share", pa.float64()),
    ("wait_10_to_30m_share", pa.float64()),
    ("wait_31_to_60m_share", pa.float64()),
    ("wait_over_60m_share", pa.float64()),
    ("wait_over_30m_share", pa.float64()),
    ("wait_mean_minutes", pa.float64()),
    ("id_valid_n", pa.int64()),
    ("id_no_id_shown_share", pa.float64()),
    ("id_photo_shown_share", pa.float64()),
    ("id_nonphoto_shown_share", pa.float64()),
    ("id_photo_requested_share", pa.float64()),
    ("id_photo_requested_inperson_share", pa.float64()),
    ("reg_problem_valid_n", pa.int64()),
    ("reg_problem_rate", pa.float64()),
    ("polling_place_difficult_share", pa.float64()),
    ("polling_place_run_poorly_share", pa.float64()),
    ("equipment_problem_rate", pa.float64()),
    ("poll_worker_fair_poor_share", pa.float64()),
    ("confidence_own_share", pa.float64()),
    ("confidence_own_very_share", pa.float64()),
    ("confidence_county_share", pa.float64()),
    ("confidence_county_very_share", pa.float64()),
    ("confidence_state_share", pa.float64()),
    ("confidence_state_very_share", pa.float64()),
    ("confidence_national_share", pa.float64()),
    ("confidence_national_very_share", pa.float64()),
    ("mail_valid_n", pa.int64()),
    ("mail_receipt_problem_rate", pa.float64()),
    ("mail_marking_problem_rate", pa.float64()),
    ("mail_hard_to_fill_share", pa.float64()),
    ("mail_returned_dropoff_share", pa.float64()),
    ("mail_dropoff_difficult_share", pa.float64()),
    ("mail_dropoff_wait_over_10m_share", pa.float64()),
    ("mail_not_received_nonvoter_share", pa.float64()),
)

SPAE_STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        *_METRIC_SCHEMA_FIELDS,
    ]
)

SPAE_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("unmatched_zip_share", pa.float64()),
        *_METRIC_SCHEMA_FIELDS,
    ]
)

HUD_CROSSWALK_SCHEMA: pa.Schema = pa.schema(
    [
        ("zip", pa.string()),
        ("county_fips_2022", pa.string()),
        ("res_ratio", pa.float64()),
    ]
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (50 U.S. states + DC in SPAE 2024).",
)
_COUNTY_2022_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022 (HUD USPS ZIP-to-County bridged).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "spae_2024_state": DatasetSpec(
        dataset_id="benchmarks_spae_2024_state",
        table_name="spae_2024_state",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Weighted via weight_stacked (200 weighted units per state across 50 states + DC = "
            "10,200 respondents); respondent IDs, ZIP codes, and free-text fields are stripped.",
        ),
        description=(
            "State-level MIT Survey of the Performance of American Elections (SPAE 2024) weighted "
            "wait-time, polling-place, voter-ID, mail-ballot, and confidence aggregates."
        ),
        physical_name=f"spae_{SPAE_2024_YEAR}_state.parquet",
        tags=("benchmarks", "spae", "survey", "voter-experience"),
    ),
    "spae_2024_county_hud": DatasetSpec(
        dataset_id="benchmarks_spae_2024_county_hud",
        table_name="spae_2024_county_hud",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _STATE_DIM_REL,
            _COUNTY_2022_DIM_REL,
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="spae_2024_state",
                to_columns=("Year", "State_Abbr"),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Parent state-level MIT SPAE 2024 survey aggregate.",
            ),
        ),
        caveats=(
            "Derived via HUD USPS ZIP-to-County residential ratio (res_ratio) bridge weighting "
            "each (respondent, county) link by weight_stacked * res_ratio; check effective_n and "
            "unmatched_zip_share before small-county inference.",
        ),
        description=(
            "County-level MIT SPAE 2024 voter-experience survey aggregates bridged from respondent "
            "ZIP codes via HUD USPS residential ratios."
        ),
        physical_name=f"spae_{SPAE_2024_YEAR}_county_hud.parquet",
        tags=("benchmarks", "spae", "survey", "hud-crosswalk", "county"),
    ),
}


def _assert_zip_magic(path: Path) -> None:
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing SPAE ZIP archive: {target}")
    if target.stat().st_size == 0:
        raise ValueError(f"Empty 0-byte SPAE ZIP archive: {target}")
    with target.open("rb") as fh:
        head = fh.read(4)
    if head != _ZIP_MAGIC:
        raise ValueError(f"Invalid ZIP magic for {target}: expected PK\\x03\\x04, got {head!r}.")


def resolve_spae_zip_member(
    zf: zipfile.ZipFile,
    *,
    preferred: str = SPAE_PREFERRED_TAB_MEMBER,
) -> str:
    """Resolve the lowercase SPAE `.tab` member strictly in-memory without extracting to disk.

    Lookup precedence:
    1. Exact case-sensitive full member path match for `preferred` (e.g. ``mitu0051_output.tab``).
    2. Exact case-sensitive basename match for `preferred` inside any subdirectory.
    3. Case-insensitive fallback matching ``*mitu0051*.tab``, deterministically prioritizing
       lowercase basenames over uppercase SPSS ingests (``MITU0051_OUTPUT.tab``).
    """
    names = [name for name in zf.namelist() if not name.endswith("/")]
    if preferred in names:
        return preferred

    exact_base_matches = sorted(name for name in names if PurePosixPath(name).name == preferred)
    if exact_base_matches:
        return exact_base_matches[0]

    fallback = [
        name
        for name in names
        if "mitu0051" in PurePosixPath(name).name.lower() and name.lower().endswith(".tab")
    ]
    if not fallback:
        raise ValueError(
            f"No SPAE tab member matching {preferred!r} or '*mitu0051*.tab' found in ZIP archive "
            f"(members={names[:10]!r})."
        )
    # Prefer lowercase Stata-ingest filenames (full variable names, clean missing cells) first.
    fallback.sort(
        key=lambda n: (
            0 if PurePosixPath(n).name == PurePosixPath(n).name.lower() else 1,
            len(PurePosixPath(n).parts),
            n,
        )
    )
    return fallback[0]


def read_spae_tab_from_zip(
    zip_path: Path,
    *,
    member_name: str = SPAE_PREFERRED_TAB_MEMBER,
) -> pd.DataFrame:
    """Read MIT SPAE 2024 `.tab` strictly in-memory from `dataverse_files.zip`.

    Never extracts to disk (preventing APFS case-insensitive collisions between
    ``mitu0051_output.tab`` and ``MITU0051_OUTPUT.tab``), reads with ``csv.QUOTE_NONE`` to
    prevent unescaped quotes in free-text ``_t`` columns from corrupting column alignment,
    and loads only analytical, weight, and geography columns.
    """
    target = Path(zip_path)
    _assert_zip_magic(target)

    with zipfile.ZipFile(target, "r") as zf:
        resolved = resolve_spae_zip_member(zf, preferred=member_name)
        logger.info(f"Reading SPAE member {resolved!r} strictly in-memory from {target}")
        with zf.open(resolved, "r") as header_fh:
            raw_header_line = header_fh.readline()
        if not raw_header_line:
            raise ValueError(f"Empty SPAE tab member {resolved!r} in {target}.")

        raw_headers = [
            col.strip().strip('"').strip("'")
            for col in raw_header_line.decode("utf-8-sig", errors="replace")
            .rstrip("\r\n")
            .split("\t")
        ]
        # Match analytical columns case-insensitively while preserving actual TSV header strings.
        allowed_low = {c.lower() for c in _ANALYTICAL_SOURCE_COLS}
        selected_indices = [
            idx for idx, col in enumerate(raw_headers) if col.lower() in allowed_low
        ]
        if not selected_indices:
            raise ValueError(
                f"SPAE tab member {resolved!r} in {target} contains none of the expected "
                f"analytical columns (headers sample={raw_headers[:12]!r})."
            )

        with zf.open(resolved, "r") as data_fh:
            df = pd.read_csv(
                data_fh,
                sep="\t",
                encoding="utf-8-sig",
                quoting=csv.QUOTE_NONE,
                usecols=selected_indices,
                low_memory=False,
            )

    df.columns = [str(c).strip().strip('"').strip("'") for c in df.columns]
    # Normalize lowercase canonical SPAE columns while keeping State_Abbr if present.
    rename_map: dict[str, str] = {}
    for col in df.columns:
        low = col.lower()
        if low != "state_abbr" and low in allowed_low:
            rename_map[col] = low
    if rename_map:
        df = df.rename(columns=rename_map)
    return df


def _to_numeric_clean(series: pd.Series) -> pd.Series:
    """Coerce numeric survey column to float64, stripping any stray quotes first."""
    if pd.api.types.is_numeric_dtype(series.dtype):
        return pd.to_numeric(series, errors="coerce").astype("float64")
    cleaned = series.astype("string").str.strip().str.strip('"').str.strip("'")
    return pd.to_numeric(cleaned, errors="coerce").astype("float64")


def _normalize_zip5_series(series: pd.Series) -> pd.Series:
    """Normalize ZIP codes to 5-digit zero-padded strings (`'01001'`..`'99901'`), else `<NA>`."""
    out: list[str | None] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            out.append(None)
            continue
        text = str(raw).strip().strip('"').strip("'")
        if not text:
            out.append(None)
            continue
        if text.endswith(".0"):
            text = text[:-2]
        digits = re.sub(r"\D", "", text)
        if not digits or len(digits) > 5:
            out.append(None)
            continue
        zip5 = digits.zfill(5)
        out.append(zip5 if _ZIP5_RE.match(zip5) else None)
    return pd.Series(out, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def _resolve_weight_column(df: pd.DataFrame, weight_col: str | None = None) -> str:
    if weight_col is not None:
        if weight_col not in df.columns:
            raise ValueError(f"Requested SPAE weight column {weight_col!r} not in DataFrame.")
        return weight_col
    for candidate in _WEIGHT_COL_CANDIDATES:
        if candidate in df.columns:
            return candidate
    raise ValueError(
        f"SPAE DataFrame missing weight column; expected one of {_WEIGHT_COL_CANDIDATES!r}."
    )


def _resolve_state_abbr_series(df: pd.DataFrame) -> pd.Series:
    for col in ("State_Abbr", "state_abbr", "st"):
        if col in df.columns:
            cleaned = df[col].astype("string").str.strip().str.strip('"').str.strip("'").str.upper()
            return normalize_state_abbr(cleaned)
    if "inputstate" not in df.columns:
        raise ValueError("SPAE DataFrame missing state column ('inputstate' or 'State_Abbr').")
    nums = _to_numeric_clean(df["inputstate"])
    abbrs: list[str | None] = []
    for val in nums.tolist():
        if val is None or np.isnan(val):
            abbrs.append(None)
            continue
        fips2 = str(int(round(val))).zfill(2)
        abbrs.append(STATE_FIPS_TO_ABBR.get(fips2))
    return normalize_state_abbr(pd.Series(abbrs, index=df.index, dtype="string"))


def normalize_hud_zip_county_crosswalk(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize a HUD USPS ZIP-to-County (`type=2`) crosswalk DataFrame.

    Accepts HUD API or flat-file column aliases (`zip`/`ZIP`/`inputzip`,
    `county_fips_2022`/`geoid`/`county`/`GEOID`/`COUNTY`, `res_ratio`/`RES_RATIO`),
    filters to positive residential ratios (`res_ratio > 0`), and deduplicates by
    `(zip, county_fips_2022)` via summation.
    """
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), HUD_CROSSWALK_SCHEMA)

    col_lookup = {str(c).strip().lower(): str(c) for c in df.columns}
    zip_col = next((col_lookup[k] for k in ("zip", "zip5", "inputzip") if k in col_lookup), None)
    county_col = next(
        (
            col_lookup[k]
            for k in ("county_fips_2022", "county", "geoid", "county_fips")
            if k in col_lookup
        ),
        None,
    )
    ratio_col = next((col_lookup[k] for k in ("res_ratio", "tot_ratio") if k in col_lookup), None)
    if zip_col is None or county_col is None or ratio_col is None:
        raise ValueError(
            "HUD ZIP-to-County crosswalk requires zip, county/geoid, and res_ratio columns "
            f"(got {list(df.columns)!r})."
        )

    out = pd.DataFrame(
        {
            "zip": _normalize_zip5_series(df[zip_col]),
            "county_fips_2022": normalize_county_fips(df[county_col]),
            "res_ratio": pd.to_numeric(df[ratio_col], errors="coerce").astype("float64"),
        }
    )
    valid = (
        out["zip"].notna()
        & out["county_fips_2022"].notna()
        & out["res_ratio"].notna()
        & np.isfinite(out["res_ratio"])
        & (out["res_ratio"] > 0.0)
    )
    out = out.loc[valid].copy()
    if out.empty:
        return apply_arrow_schema(pd.DataFrame(), HUD_CROSSWALK_SCHEMA)
    # Keep only valid 56-jurisdiction state prefixes.
    state_ok = out["county_fips_2022"].str.slice(0, 2).isin(STATE_FIPS_TO_ABBR)
    out = out.loc[state_ok]
    if out.empty:
        return apply_arrow_schema(pd.DataFrame(), HUD_CROSSWALK_SCHEMA)
    grouped = (
        out.groupby(["zip", "county_fips_2022"], as_index=False, sort=True)["res_ratio"]
        .sum()
        .reset_index(drop=True)
    )
    return apply_arrow_schema(grouped, HUD_CROSSWALK_SCHEMA)


def fetch_hud_zip_to_county_crosswalk(
    zip_codes: Sequence[str] | None = None,
    *,
    hud_api_token: str | None = None,
    year: int = DEFAULT_HUD_YEAR,
    quarter: int = DEFAULT_HUD_QUARTER,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    env_file: Path | None = None,
    sleep_seconds: float = 0.0,
    timeout: float = 60.0,
) -> pd.DataFrame:
    """Fetch HUD USPS ZIP-to-County (`type=2`) crosswalk via HUD User REST API.

    When `zip_codes` is ``None``, issues a single bulk ``query=All`` request; when a sequence
    of ZIP codes is supplied, queries each unique 5-digit ZIP code in deterministic sorted
    order. Reads ``HUD_API_TOKEN`` via :func:`companions.common.load_env_key` when
    ``hud_api_token`` is omitted (never logging the bearer token).
    """
    token = (
        hud_api_token.strip()
        if isinstance(hud_api_token, str) and hud_api_token.strip()
        else load_env_key("HUD_API_TOKEN", required=False, env_file=env_file)
    )
    if not token:
        raise RuntimeError(
            "Missing HUD_API_TOKEN for live HUD USPS ZIP-to-County API fetch. "
            "Set HUD_API_TOKEN in environment/.env or pass pre-loaded zip_county_df."
        )

    if zip_codes is None:
        queries: list[str] = ["All"]
    else:
        norm = _normalize_zip5_series(pd.Series(list(zip_codes)))
        queries = sorted(set(norm.dropna().tolist()))
        if not queries:
            return apply_arrow_schema(pd.DataFrame(), HUD_CROSSWALK_SCHEMA)

    own_client = client is None
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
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

    records: list[dict[str, Any]] = []
    try:
        for idx, query_val in enumerate(queries):
            if idx > 0 and sleep_seconds > 0:
                time.sleep(sleep_seconds)
            req_headers = None if own_client else headers
            resp = active_client.get(
                HUD_USPS_API_URL,
                params={
                    "type": HUD_USPS_ZIP_COUNTY_TYPE,
                    "query": query_val,
                    "year": int(year),
                    "quarter": int(quarter),
                },
                headers=req_headers,
                timeout=timeout,
            )
            if resp.status_code == 404 and query_val != "All":
                continue
            resp.raise_for_status()
            ctype = resp.headers.get("content-type", "").lower()
            if "html" in ctype or "xhtml" in ctype:
                raise ValueError(
                    f"HUD USPS API returned HTML/WAF response ({ctype}) for query={query_val!r}."
                )
            payload = resp.json()
            data = payload.get("data") if isinstance(payload, dict) else None
            results = data.get("results") if isinstance(data, dict) else None
            if not isinstance(results, list):
                continue
            for item in results:
                if not isinstance(item, Mapping):
                    continue
                zip_val = item.get("zip") or (query_val if query_val != "All" else None)
                county_val = item.get("geoid") or item.get("county")
                res_ratio = item.get("res_ratio")
                if zip_val is None or county_val is None or res_ratio is None:
                    continue
                records.append(
                    {
                        "zip": zip_val,
                        "county_fips_2022": county_val,
                        "res_ratio": res_ratio,
                    }
                )
    finally:
        if own_client:
            active_client.close()

    return normalize_hud_zip_county_crosswalk(pd.DataFrame(records))


def _col_num(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df.columns:
        return pd.Series(np.nan, index=df.index, dtype="float64")
    return _to_numeric_clean(df[col])


def _aggregate_spae_frame(
    work: pd.DataFrame,
    *,
    group_cols: Sequence[str],
    weight_series: pd.Series,
    weight_final_series: pd.Series | None,
    year: int,
) -> pd.DataFrame:
    """Compute weighted voter-experience aggregates grouped by `group_cols`."""
    w = pd.to_numeric(weight_series, errors="coerce").astype("float64")
    valid_w = w.notna() & np.isfinite(w) & (w > 0.0)
    for gcol in group_cols:
        valid_w &= work[gcol].notna()

    frame = work.loc[valid_w].copy()
    if frame.empty:
        return pd.DataFrame()

    w_arr = w.loc[valid_w].to_numpy(dtype="float64")
    wf_arr = (
        pd.to_numeric(weight_final_series.loc[valid_w], errors="coerce")
        .fillna(0.0)
        .to_numpy(dtype="float64")
        if weight_final_series is not None
        else None
    )

    q1 = _col_num(frame, "q1").to_numpy(dtype="float64")
    q2 = _col_num(frame, "q2").to_numpy(dtype="float64")
    q4 = _col_num(frame, "q4").to_numpy(dtype="float64")
    q5 = _col_num(frame, "q5").to_numpy(dtype="float64")
    q8 = _col_num(frame, "q8").to_numpy(dtype="float64")
    q9 = _col_num(frame, "q9").to_numpy(dtype="float64")
    q12 = _col_num(frame, "q12").to_numpy(dtype="float64")
    q14 = _col_num(frame, "q14").to_numpy(dtype="float64")
    q15 = _col_num(frame, "q15").to_numpy(dtype="float64")
    q16 = _col_num(frame, "q16").to_numpy(dtype="float64")
    q17 = _col_num(frame, "q17").to_numpy(dtype="float64")
    q23 = _col_num(frame, "q23").to_numpy(dtype="float64")
    q24 = _col_num(frame, "q24").to_numpy(dtype="float64")
    q25 = _col_num(frame, "q25").to_numpy(dtype="float64")
    q28 = _col_num(frame, "q28").to_numpy(dtype="float64")
    q30 = _col_num(frame, "q30").to_numpy(dtype="float64")
    q35 = _col_num(frame, "q35").to_numpy(dtype="float64")
    q39 = _col_num(frame, "q39").to_numpy(dtype="float64")
    q40 = _col_num(frame, "q40").to_numpy(dtype="float64")
    q41 = _col_num(frame, "q41").to_numpy(dtype="float64")
    q42 = _col_num(frame, "q42").to_numpy(dtype="float64")

    # Wait-time midpoint mapping for q12 in {1..5}
    wait_valid = np.isin(q12, [1.0, 2.0, 3.0, 4.0, 5.0])
    wait_mins = np.zeros_like(q12, dtype="float64")
    for code, minutes in WAIT_TIME_MIDPOINT_MINUTES.items():
        wait_mins = np.where(q12 == float(code), minutes, wait_mins)

    q1_valid = np.isin(q1, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
    q2_valid = np.isfinite(q2) & (q2 != 55.0)
    q4_valid = np.isin(q4, [1.0, 2.0, 3.0])
    q5_valid = np.isin(q5, [1.0, 2.0, 3.0, 4.0])
    q8_valid = np.isin(q8, [1.0, 2.0, 3.0, 4.0])
    q9_valid = np.isin(q9, [1.0, 2.0])
    q14_valid = np.isin(q14, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0])
    q15_valid = np.isin(q15, [1.0, 2.0])
    q16_valid = np.isin(q16, [1.0, 2.0])
    q17_valid = np.isin(q17, [1.0, 2.0, 3.0, 4.0])
    q23_valid = np.isin(q23, [1.0, 2.0])
    q24_valid = np.isin(q24, [1.0, 2.0])
    q25_valid = np.isin(q25, [1.0, 2.0])
    q28_valid = np.isin(q28, [1.0, 2.0, 3.0, 4.0, 5.0])
    q30_valid = np.isin(q30, [1.0, 2.0, 3.0, 4.0])
    q35_valid = np.isin(q35, [1.0, 2.0, 3.0, 4.0])
    q39_valid = np.isin(q39, [1.0, 2.0, 3.0, 4.0])
    q40_valid = np.isin(q40, [1.0, 2.0, 3.0, 4.0])
    q41_valid = np.isin(q41, [1.0, 2.0, 3.0, 4.0])
    q42_valid = np.isin(q42, [1.0, 2.0, 3.0, 4.0])

    agg_data: dict[str, Any] = {gcol: frame[gcol].to_numpy() for gcol in group_cols}
    agg_data.update(
        {
            "unweighted_n": np.ones(len(frame), dtype="int64"),
            "weighted_n": w_arr,
            "weight_sq_sum": w_arr * w_arr,
            "weight_final_sum": wf_arr if wf_arr is not None else np.zeros(len(frame)),
            "q1_den": np.where(q1_valid, w_arr, 0.0),
            "q1_voted_num": np.where(q1 == 6.0, w_arr, 0.0),
            "q1_tried_num": np.where(np.isin(q1, [4.0, 5.0]), w_arr, 0.0),
            "mode_valid_n": q4_valid.astype("int64"),
            "mode_den": np.where(q4_valid, w_arr, 0.0),
            "mode_ed_num": np.where(q4 == 1.0, w_arr, 0.0),
            "mode_early_num": np.where(q4 == 2.0, w_arr, 0.0),
            "mode_mail_num": np.where(q4 == 3.0, w_arr, 0.0),
            "wait_valid_n": wait_valid.astype("int64"),
            "wait_den": np.where(wait_valid, w_arr, 0.0),
            "wait_1_num": np.where(q12 == 1.0, w_arr, 0.0),
            "wait_2_num": np.where(q12 == 2.0, w_arr, 0.0),
            "wait_3_num": np.where(q12 == 3.0, w_arr, 0.0),
            "wait_4_num": np.where(q12 == 4.0, w_arr, 0.0),
            "wait_5_num": np.where(q12 == 5.0, w_arr, 0.0),
            "wait_gt30_num": np.where(np.isin(q12, [4.0, 5.0]), w_arr, 0.0),
            "wait_min_num": np.where(wait_valid, w_arr * wait_mins, 0.0),
            "id_valid_n": q14_valid.astype("int64"),
            "id_den": np.where(q14_valid, w_arr, 0.0),
            "id_none_num": np.where(q14 == 1.0, w_arr, 0.0),
            "id_photo_num": np.where(np.isin(q14, [4.0, 5.0, 6.0]), w_arr, 0.0),
            "id_nonphoto_num": np.where(np.isin(q14, [2.0, 3.0, 7.0]), w_arr, 0.0),
            "id_q15_den": np.where(q15_valid, w_arr, 0.0),
            "id_q15_asked_num": np.where(q15 == 1.0, w_arr, 0.0),
            "id_q15_inperson_num": np.where(q14_valid & (q15 == 1.0), w_arr, 0.0),
            "reg_problem_valid_n": q9_valid.astype("int64"),
            "reg_den": np.where(q9_valid, w_arr, 0.0),
            "reg_prob_num": np.where(q9 == 1.0, w_arr, 0.0),
            "q5_den": np.where(q5_valid, w_arr, 0.0),
            "q5_diff_num": np.where(np.isin(q5, [1.0, 2.0]), w_arr, 0.0),
            "q8_den": np.where(q8_valid, w_arr, 0.0),
            "q8_poor_num": np.where(np.isin(q8, [3.0, 4.0]), w_arr, 0.0),
            "q16_den": np.where(q16_valid, w_arr, 0.0),
            "q16_prob_num": np.where(q16 == 1.0, w_arr, 0.0),
            "q17_den": np.where(q17_valid, w_arr, 0.0),
            "q17_poor_num": np.where(np.isin(q17, [3.0, 4.0]), w_arr, 0.0),
            "q39_den": np.where(q39_valid, w_arr, 0.0),
            "q39_conf_num": np.where(np.isin(q39, [1.0, 2.0]), w_arr, 0.0),
            "q39_very_num": np.where(q39 == 1.0, w_arr, 0.0),
            "q40_den": np.where(q40_valid, w_arr, 0.0),
            "q40_conf_num": np.where(np.isin(q40, [1.0, 2.0]), w_arr, 0.0),
            "q40_very_num": np.where(q40 == 1.0, w_arr, 0.0),
            "q41_den": np.where(q41_valid, w_arr, 0.0),
            "q41_conf_num": np.where(np.isin(q41, [1.0, 2.0]), w_arr, 0.0),
            "q41_very_num": np.where(q41 == 1.0, w_arr, 0.0),
            "q42_den": np.where(q42_valid, w_arr, 0.0),
            "q42_conf_num": np.where(np.isin(q42, [1.0, 2.0]), w_arr, 0.0),
            "q42_very_num": np.where(q42 == 1.0, w_arr, 0.0),
            "mail_valid_n": q23_valid.astype("int64"),
            "q23_den": np.where(q23_valid, w_arr, 0.0),
            "q23_prob_num": np.where(q23 == 1.0, w_arr, 0.0),
            "q24_den": np.where(q24_valid, w_arr, 0.0),
            "q24_prob_num": np.where(q24 == 1.0, w_arr, 0.0),
            "q35_den": np.where(q35_valid, w_arr, 0.0),
            "q35_hard_num": np.where(np.isin(q35, [3.0, 4.0]), w_arr, 0.0),
            "q25_den": np.where(q25_valid, w_arr, 0.0),
            "q25_drop_num": np.where(q25 == 1.0, w_arr, 0.0),
            "q30_den": np.where(q30_valid, w_arr, 0.0),
            "q30_diff_num": np.where(np.isin(q30, [1.0, 2.0]), w_arr, 0.0),
            "q28_den": np.where(q28_valid, w_arr, 0.0),
            "q28_gt10_num": np.where(np.isin(q28, [3.0, 4.0, 5.0]), w_arr, 0.0),
            "q2_den": np.where(q2_valid, w_arr, 0.0),
            "q2_no_mail_num": np.where(q2 == 13.0, w_arr, 0.0),
        }
    )

    summed = (
        pd.DataFrame(agg_data)
        .groupby(list(group_cols), as_index=False, sort=True)
        .sum(numeric_only=True)
    )

    def _ratio(num_col: str, den_col: str) -> pd.Series:
        num = summed[num_col].to_numpy(dtype="float64")
        den = summed[den_col].to_numpy(dtype="float64")
        res = np.full(len(summed), np.nan, dtype="float64")
        mask = den > 0.0
        res[mask] = num[mask] / den[mask]
        return pd.Series(res, index=summed.index, dtype="float64")

    eff_n = np.full(len(summed), np.nan, dtype="float64")
    sq_mask = summed["weight_sq_sum"].to_numpy(dtype="float64") > 0.0
    wn_arr = summed["weighted_n"].to_numpy(dtype="float64")
    wsq_arr = summed["weight_sq_sum"].to_numpy(dtype="float64")
    eff_n[sq_mask] = (wn_arr[sq_mask] ** 2) / wsq_arr[sq_mask]

    out = pd.DataFrame(
        {
            "Year": np.full(len(summed), int(year), dtype="int64"),
            **{gcol: summed[gcol] for gcol in group_cols},
            "unweighted_n": summed["unweighted_n"],
            "weighted_n": summed["weighted_n"],
            "effective_n": eff_n,
            "weight_final_sum": (
                summed["weight_final_sum"]
                if wf_arr is not None
                else pd.Series(np.nan, index=summed.index, dtype="float64")
            ),
            "turnout_self_share": _ratio("q1_voted_num", "q1_den"),
            "tried_not_voted_share": _ratio("q1_tried_num", "q1_den"),
            "mode_valid_n": summed["mode_valid_n"],
            "mode_in_person_ed_share": _ratio("mode_ed_num", "mode_den"),
            "mode_early_in_person_share": _ratio("mode_early_num", "mode_den"),
            "mode_mail_absentee_share": _ratio("mode_mail_num", "mode_den"),
            "wait_valid_n": summed["wait_valid_n"],
            "wait_none_share": _ratio("wait_1_num", "wait_den"),
            "wait_under_10m_share": _ratio("wait_2_num", "wait_den"),
            "wait_10_to_30m_share": _ratio("wait_3_num", "wait_den"),
            "wait_31_to_60m_share": _ratio("wait_4_num", "wait_den"),
            "wait_over_60m_share": _ratio("wait_5_num", "wait_den"),
            "wait_over_30m_share": _ratio("wait_gt30_num", "wait_den"),
            "wait_mean_minutes": _ratio("wait_min_num", "wait_den"),
            "id_valid_n": summed["id_valid_n"],
            "id_no_id_shown_share": _ratio("id_none_num", "id_den"),
            "id_photo_shown_share": _ratio("id_photo_num", "id_den"),
            "id_nonphoto_shown_share": _ratio("id_nonphoto_num", "id_den"),
            "id_photo_requested_share": _ratio("id_q15_asked_num", "id_q15_den"),
            "id_photo_requested_inperson_share": _ratio("id_q15_inperson_num", "id_den"),
            "reg_problem_valid_n": summed["reg_problem_valid_n"],
            "reg_problem_rate": _ratio("reg_prob_num", "reg_den"),
            "polling_place_difficult_share": _ratio("q5_diff_num", "q5_den"),
            "polling_place_run_poorly_share": _ratio("q8_poor_num", "q8_den"),
            "equipment_problem_rate": _ratio("q16_prob_num", "q16_den"),
            "poll_worker_fair_poor_share": _ratio("q17_poor_num", "q17_den"),
            "confidence_own_share": _ratio("q39_conf_num", "q39_den"),
            "confidence_own_very_share": _ratio("q39_very_num", "q39_den"),
            "confidence_county_share": _ratio("q40_conf_num", "q40_den"),
            "confidence_county_very_share": _ratio("q40_very_num", "q40_den"),
            "confidence_state_share": _ratio("q41_conf_num", "q41_den"),
            "confidence_state_very_share": _ratio("q41_very_num", "q41_den"),
            "confidence_national_share": _ratio("q42_conf_num", "q42_den"),
            "confidence_national_very_share": _ratio("q42_very_num", "q42_den"),
            "mail_valid_n": summed["mail_valid_n"],
            "mail_receipt_problem_rate": _ratio("q23_prob_num", "q23_den"),
            "mail_marking_problem_rate": _ratio("q24_prob_num", "q24_den"),
            "mail_hard_to_fill_share": _ratio("q35_hard_num", "q35_den"),
            "mail_returned_dropoff_share": _ratio("q25_drop_num", "q25_den"),
            "mail_dropoff_difficult_share": _ratio("q30_diff_num", "q30_den"),
            "mail_dropoff_wait_over_10m_share": _ratio("q28_gt10_num", "q28_den"),
            "mail_not_received_nonvoter_share": _ratio("q2_no_mail_num", "q2_den"),
        }
    )
    return out


def clean_spae_state(
    raw_df: pd.DataFrame,
    *,
    year: int = SPAE_2024_YEAR,
    weight_col: str | None = None,
) -> pd.DataFrame:
    """Aggregate SPAE microdata to weighted state-level voter-experience metrics."""
    if raw_df.empty:
        out = apply_arrow_schema(pd.DataFrame(), SPAE_STATE_SCHEMA)
        assert_entity_grain_pii_clean(out, entity_grain=ENTITY_GRAIN, context="spae_state")
        return out

    w_col = _resolve_weight_column(raw_df, weight_col=weight_col)
    work = raw_df.copy()
    work["State_Abbr"] = _resolve_state_abbr_series(work)
    wf = _to_numeric_clean(work["weight_final"]) if "weight_final" in work.columns else None

    agg = _aggregate_spae_frame(
        work,
        group_cols=["State_Abbr"],
        weight_series=_to_numeric_clean(work[w_col]),
        weight_final_series=wf,
        year=year,
    )
    out = apply_arrow_schema(agg, SPAE_STATE_SCHEMA)
    assert_entity_grain_pii_clean(out, entity_grain=ENTITY_GRAIN, context="spae_state")
    return out


def clean_spae_county(
    raw_df: pd.DataFrame,
    zip_county_df: pd.DataFrame,
    *,
    year: int = SPAE_2024_YEAR,
    weight_col: str | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Bridge SPAE respondents via HUD USPS `res_ratio` ZIP-to-County crosswalk.

    Weights each ``(respondent, county_fips_2022)`` link by ``weight * res_ratio``, drops
    respondent-level ZIP/ID columns, tracks Kish ``effective_n`` and ``unmatched_zip_share``,
    and returns ``(county_df, bridge_diagnostics)``.
    """
    if raw_df.empty:
        out = apply_arrow_schema(pd.DataFrame(), SPAE_COUNTY_SCHEMA)
        assert_entity_grain_pii_clean(out, entity_grain=ENTITY_GRAIN, context="spae_county")
        return out, {
            "matched_respondents": 0,
            "unmatched_respondents": 0,
            "unmatched_zip_share": 0.0,
        }

    if "inputzip" not in raw_df.columns:
        raise ValueError("SPAE DataFrame missing 'inputzip' column required for county bridge.")

    w_col = _resolve_weight_column(raw_df, weight_col=weight_col)
    xwalk = normalize_hud_zip_county_crosswalk(zip_county_df)

    work = raw_df.copy()
    work["_resp_state"] = _resolve_state_abbr_series(work)
    work["_zip5"] = _normalize_zip5_series(work["inputzip"])
    work["_base_w"] = _to_numeric_clean(work[w_col])
    has_wf = "weight_final" in work.columns
    if has_wf:
        work["_base_wf"] = _to_numeric_clean(work["weight_final"])

    valid_resp = work["_base_w"].notna() & np.isfinite(work["_base_w"]) & (work["_base_w"] > 0.0)
    work = work.loc[valid_resp].copy()
    if work.empty:
        out = apply_arrow_schema(pd.DataFrame(), SPAE_COUNTY_SCHEMA)
        assert_entity_grain_pii_clean(out, entity_grain=ENTITY_GRAIN, context="spae_county")
        return out, {
            "matched_respondents": 0,
            "unmatched_respondents": 0,
            "unmatched_zip_share": 0.0,
        }

    matched_zips = set(xwalk["zip"].dropna().tolist()) if not xwalk.empty else set()
    is_matched = work["_zip5"].isin(matched_zips)
    total_w = float(work["_base_w"].sum())
    unmatched_w = float(work.loc[~is_matched, "_base_w"].sum())
    overall_unmatched_share = (unmatched_w / total_w) if total_w > 0.0 else 0.0

    # State-level unmatched ZIP share (weighted) for county-row provenance.
    state_totals = work.groupby("_resp_state", dropna=True)["_base_w"].sum()
    state_unmatched = work.loc[~is_matched].groupby("_resp_state", dropna=True)["_base_w"].sum()
    state_unmatched_share = (
        state_unmatched.reindex(state_totals.index, fill_value=0.0) / state_totals
    ).to_dict()

    diagnostics: dict[str, Any] = {
        "matched_respondents": int(is_matched.sum()),
        "unmatched_respondents": int((~is_matched).sum()),
        "unmatched_zip_share": round(overall_unmatched_share, 8),
        "unique_input_zips": int(work["_zip5"].dropna().nunique()),
        "matched_unique_zips": int(work.loc[is_matched, "_zip5"].dropna().nunique()),
    }

    if xwalk.empty or not bool(is_matched.any()):
        out = apply_arrow_schema(pd.DataFrame(), SPAE_COUNTY_SCHEMA)
        assert_entity_grain_pii_clean(out, entity_grain=ENTITY_GRAIN, context="spae_county")
        return out, diagnostics

    # Drop raw inputzip immediately after creating the join key so it never propagates.
    join_cols = [c for c in work.columns if c != "inputzip"]
    bridged = work.loc[is_matched, join_cols].merge(
        xwalk,
        left_on="_zip5",
        right_on="zip",
        how="inner",
        copy=False,
    )
    bridged = bridged.drop(columns=["_zip5", "zip"], errors="ignore")
    bridged["county_fips_2022"] = normalize_county_fips(bridged["county_fips_2022"])
    # Derive State_Abbr directly from county_fips_2022[:2] so every county matches its state.
    bridged["State_Abbr"] = normalize_state_abbr(
        bridged["county_fips_2022"].str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
    )
    bridged_w = bridged["_base_w"].astype("float64") * bridged["res_ratio"].astype("float64")
    bridged_wf = (
        bridged["_base_wf"].astype("float64") * bridged["res_ratio"].astype("float64")
        if has_wf
        else None
    )

    agg = _aggregate_spae_frame(
        bridged,
        group_cols=["State_Abbr", "county_fips_2022"],
        weight_series=bridged_w,
        weight_final_series=bridged_wf,
        year=year,
    )
    if not agg.empty:
        agg["unmatched_zip_share"] = (
            agg["State_Abbr"].map(state_unmatched_share).fillna(overall_unmatched_share)
        )

    out = apply_arrow_schema(agg, SPAE_COUNTY_SCHEMA)
    assert_entity_grain_pii_clean(out, entity_grain=ENTITY_GRAIN, context="spae_county")
    return out, diagnostics


def download_spae_hud(
    *,
    data_dir: Path | None = None,
    spae_zip_path: Path | None = None,
    fetch_hud: bool = False,
    hud_zip_codes: Sequence[str] | None = None,
    hud_year: int = DEFAULT_HUD_YEAR,
    hud_quarter: int = DEFAULT_HUD_QUARTER,
    hud_api_token: str | None = None,
    env_file: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Path | None]:
    """Verify local MIT SPAE 2024 ZIP archive and optionally cache HUD USPS ZIP-to-County file.

    MIT SPAE 2024 (`doi:10.7910/DVN/GWBAP5`) requires an interactive Harvard Dataverse
    guestbook download (direct datafile API returns HTTP 400), so `dataverse_files.zip`
    must be supplied locally via ``spae_zip_path`` or placed under
    ``<data_dir>/raw/companions_local/benchmarks/spae_hud/dataverse_files.zip``.
    Never extracts the ZIP to disk.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)

    zip_candidate = (
        Path(spae_zip_path) if spae_zip_path is not None else paths.raw_dir / SPAE_DEFAULT_ZIP_NAME
    )
    if not zip_candidate.is_file():
        raise FileNotFoundError(
            f"Missing local MIT SPAE 2024 ZIP archive at {zip_candidate}. "
            f"Harvard Dataverse ({SPAE_2024_DOI}) datafile API returns HTTP 400 Guestbook; "
            f"download dataverse_files.zip via browser from {SPAE_2024_URL} and pass "
            f"--spae-zip or place it at {paths.raw_dir / SPAE_DEFAULT_ZIP_NAME}."
        )
    _assert_zip_magic(zip_candidate)
    # Validate member resolution strictly in-memory without extraction.
    with zipfile.ZipFile(zip_candidate, "r") as zf:
        resolved_member = resolve_spae_zip_member(zf)
    logger.info(f"Verified SPAE ZIP {zip_candidate} (in-memory member={resolved_member!r}).")

    hud_cache = paths.raw_dir / f"hud_usps_zip_county_{hud_year}q{hud_quarter}.parquet"
    hud_path: Path | None = hud_cache if hud_cache.is_file() else None

    if fetch_hud and hud_path is None:
        if offline:
            raise FileNotFoundError(
                f"Offline mode: missing cached HUD USPS crosswalk at {hud_cache}."
            )
        token = (
            hud_api_token.strip()
            if isinstance(hud_api_token, str) and hud_api_token.strip()
            else load_env_key("HUD_API_TOKEN", required=False, env_file=env_file)
        )
        if token:
            xwalk_df = fetch_hud_zip_to_county_crosswalk(
                zip_codes=hud_zip_codes,
                hud_api_token=token,
                year=hud_year,
                quarter=hud_quarter,
                transport=blocked_network_transport() if offline else transport,
            )
            paths.raw_dir.mkdir(parents=True, exist_ok=True)
            write_parquet_atomic(xwalk_df, hud_cache)
            hud_path = hud_cache
            logger.info(
                f"Cached HUD USPS ZIP-to-County crosswalk ({len(xwalk_df)} rows) -> {hud_cache}"
            )
        else:
            logger.warning(
                "HUD_API_TOKEN not configured; skipping live HUD USPS ZIP-to-County fetch."
            )

    return {"spae_zip": zip_candidate, "hud_crosswalk": hud_path}


def clean_spae_hud(
    spae_zip_path: Path,
    *,
    zip_county_df: pd.DataFrame | None = None,
    year: int = SPAE_2024_YEAR,
    weight_col: str | None = None,
    member_name: str = SPAE_PREFERRED_TAB_MEMBER,
) -> tuple[pd.DataFrame, pd.DataFrame | None, dict[str, Any]]:
    """Parse SPAE 2024 in-memory and build state + optional HUD-bridged county aggregates."""
    raw_df = read_spae_tab_from_zip(spae_zip_path, member_name=member_name)
    resolved_weight = _resolve_weight_column(raw_df, weight_col=weight_col)
    state_df = clean_spae_state(raw_df, year=year, weight_col=resolved_weight)

    county_df: pd.DataFrame | None = None
    diagnostics: dict[str, Any] = {
        "raw_row_count": int(len(raw_df)),
        "weight_col_used": resolved_weight,
        "year": int(year),
    }
    if zip_county_df is not None:
        county_df, bridge_diag = clean_spae_county(
            raw_df,
            zip_county_df,
            year=year,
            weight_col=resolved_weight,
        )
        diagnostics.update(bridge_diag)
    return state_df, county_df, diagnostics


def run_spae_hud(
    *,
    data_dir: Path | None = None,
    spae_zip_path: Path | None = None,
    zip_county_df: pd.DataFrame | None = None,
    fetch_hud: bool = False,
    hud_zip_codes: Sequence[str] | None = None,
    hud_year: int = DEFAULT_HUD_YEAR,
    hud_quarter: int = DEFAULT_HUD_QUARTER,
    hud_api_token: str | None = None,
    env_file: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    year: int = SPAE_2024_YEAR,
    weight_col: str | None = None,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> dict[str, Path]:
    """Run MIT SPAE 2024 (+ optional HUD county bridge) end-to-end with `.sha256.json` receipts.

    In ``offline=True`` mode, if the raw ZIP is absent but receipt-backed Parquet artifact(s)
    already exist under ``external/companions_local/benchmarks/spae_hud/``, verifies their
    SHA-256 receipts via :func:`companions.common.verify_parquet_receipt` and reuses them
    with zero network calls.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_state = paths.external_dir / f"spae_{year}_state.parquet"
    out_county = paths.external_dir / f"spae_{year}_county_hud.parquet"

    zip_candidate = (
        Path(spae_zip_path) if spae_zip_path is not None else paths.raw_dir / SPAE_DEFAULT_ZIP_NAME
    )

    # Receipt-verified Parquet reuse when offline and raw ZIP is absent.
    if offline and not zip_candidate.is_file():
        verify_parquet_receipt(out_state)
        result: dict[str, Path] = {"state": out_state}
        if out_county.is_file():
            verify_parquet_receipt(out_county)
            result["county"] = out_county
        logger.info(f"Offline mode reused receipt-verified SPAE Parquet(s): {result}")
        return result

    assert_disk_headroom(paths.external_dir, min_free_gib=min_free_gib)

    assets = download_spae_hud(
        data_dir=data_dir,
        spae_zip_path=spae_zip_path,
        fetch_hud=fetch_hud and zip_county_df is None,
        hud_zip_codes=hud_zip_codes,
        hud_year=hud_year,
        hud_quarter=hud_quarter,
        hud_api_token=hud_api_token,
        env_file=env_file,
        transport=transport,
        offline=offline,
        min_free_gib=min_free_gib,
    )
    resolved_zip = assets["spae_zip"]
    assert resolved_zip is not None

    xwalk_df = zip_county_df
    hud_cache = assets["hud_crosswalk"]
    if xwalk_df is None and hud_cache is not None and hud_cache.is_file():
        xwalk_df = pd.read_parquet(hud_cache)

    with zipfile.ZipFile(resolved_zip, "r") as zf:
        resolved_member = resolve_spae_zip_member(zf)

    raw_sha: dict[str, str] = {resolved_zip.name: file_sha256(resolved_zip)}
    source_urls: list[str] = [SPAE_2024_URL]
    if hud_cache is not None and hud_cache.is_file():
        raw_sha[hud_cache.name] = file_sha256(hud_cache)
        source_urls.append(
            f"{HUD_USPS_API_URL}?type={HUD_USPS_ZIP_COUNTY_TYPE}&year={hud_year}&quarter={hud_quarter}"
        )

    state_df, county_df, diagnostics = clean_spae_hud(
        resolved_zip,
        zip_county_df=xwalk_df,
        year=year,
        weight_col=weight_col,
        member_name=resolved_member,
    )

    state_meta: dict[str, Any] = {
        "connector": CONNECTOR_NAME,
        "doi": SPAE_2024_DOI,
        "zip_member": resolved_member,
        "raw_row_count": diagnostics["raw_row_count"],
        "weight_col_used": diagnostics["weight_col_used"],
    }
    state_pq, _ = write_parquet_with_receipt(
        state_df,
        out_state,
        source_urls=[SPAE_2024_URL],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={resolved_zip.name: raw_sha[resolved_zip.name]},
        extra_meta=state_meta,
    )
    outputs: dict[str, Path] = {"state": state_pq}

    if county_df is not None:
        county_meta: dict[str, Any] = {
            **state_meta,
            "hud_year": int(hud_year),
            "hud_quarter": int(hud_quarter),
            "matched_respondents": diagnostics.get("matched_respondents"),
            "unmatched_respondents": diagnostics.get("unmatched_respondents"),
            "unmatched_zip_share": diagnostics.get("unmatched_zip_share"),
            "unique_input_zips": diagnostics.get("unique_input_zips"),
            "matched_unique_zips": diagnostics.get("matched_unique_zips"),
        }
        county_pq, _ = write_parquet_with_receipt(
            county_df,
            out_county,
            source_urls=source_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_sha,
            extra_meta=county_meta,
        )
        outputs["county"] = county_pq

    logger.success(
        f"SPAE {year} build complete: state={len(state_df)} rows"
        + (f", county={len(county_df)} rows" if county_df is not None else "")
    )
    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Build MIT SPAE 2024 state (+ optional HUD USPS county) voter-experience Parquet."
        )
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--spae-zip",
        type=Path,
        default=None,
        help="Path to local MIT SPAE 2024 dataverse_files.zip.",
    )
    parser.add_argument(
        "--fetch-hud",
        action="store_true",
        help="Fetch HUD USPS ZIP-to-County type=2 crosswalk using HUD_API_TOKEN.",
    )
    parser.add_argument("--hud-year", type=int, default=DEFAULT_HUD_YEAR)
    parser.add_argument("--hud-quarter", type=int, default=DEFAULT_HUD_QUARTER)
    parser.add_argument(
        "--env-file", type=Path, default=None, help="Optional .env file for HUD_API_TOKEN."
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_spae_hud(
        data_dir=args.data_dir,
        spae_zip_path=args.spae_zip,
        fetch_hud=args.fetch_hud,
        hud_year=args.hud_year,
        hud_quarter=args.hud_quarter,
        env_file=args.env_file,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
