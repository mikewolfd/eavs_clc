"""Census ACS 5-year county geographic mobility, broadband, and language/LEP connector.

Tier B (`voter_aggregate`) authenticated Census API connector targeting:
``https://api.census.gov/data/{year}/acs/acs5`` (default ``year=2024``).

Fetches three voter-access equity domains across all U.S. counties and equivalents:
1. **Geographic Mobility** (``B07001``, ``B07201``): 1-year residential churn (same county,
   inter-county, interstate, abroad, and MSA/micropolitan mobility).
2. **Broadband & Internet Access** (``B28002``): household broadband, cable/fiber/DSL,
   cellular-only, satellite, dial-up, and no-internet shares.
3. **Language & Limited English Proficiency (LEP)** (``C16001``, ``B16004``, ``B16002``):
   population 5+ language/LEP breakdown across 12 language groups, adult 18+ voting-age
   LEP by language family, and linguistically isolated households.

CRITICAL P0 SILENT-NULL GUARDRAIL:
- NEVER query ``B16001`` in ``acs5``: ``B16001_*`` is 1-year ``acs1``-only and silently
  returns HTTP 200 with ``null`` cells in BOTH 2023 and 2024 ``acs5``!
- :func:`validate_acs5_variables` statically blocks any ``B16001`` variable request.
- :func:`assert_no_all_null_variables` fails closed at runtime if ANY requested ACS5
  variable returns 100% null across all returned counties.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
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
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "equity_api_census_mobility_bb"
CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_api/census_mobility_bb"

DEFAULT_YEAR: int = 2024
CENSUS_API_ENV_VAR: str = "CENSUS_API_KEY"
CENSUS_ACS5_URL_TEMPLATE: str = "https://api.census.gov/data/{year}/acs/acs5"
MAX_VARS_PER_REQUEST: int = 44

# Tables known to return silent HTTP 200 all-null responses in ACS 5-year endpoints.
FORBIDDEN_ACS5_TABLE_PREFIXES: tuple[str, ...] = ("B16001",)

CENSUS_NUMERIC_SENTINELS: frozenset[int] = frozenset(
    {
        -999999999,
        -888888888,
        -666666666,
        -555555555,
        -333333333,
        -222222222,
    }
)
_CENSUS_STR_NULLS: frozenset[str] = frozenset(
    {"", "null", "none", "nan", "n", "(x)", "-", "**", "***", "*****"}
)
_SECRET_QUERY_RE = re.compile(r"((?:key|api_?key|token)=)[^&\s'\"]+", re.IGNORECASE)

# --- Mobility (B07001, B07201) ---
B07001_VARIABLES: tuple[str, ...] = (
    "B07001_001E",  # Total pop 1 year and over
    "B07001_017E",  # Same house 1 year ago
    "B07001_033E",  # Moved within same county
    "B07001_049E",  # Moved from different county within same state
    "B07001_065E",  # Moved from different state
    "B07001_081E",  # Moved from abroad
)

B07201_VARIABLES: tuple[str, ...] = (
    "B07201_001E",  # Total pop 1 year and over (MSA mobility universe)
    "B07201_002E",  # Same house 1 year ago
    "B07201_003E",  # Different house in United States 1 year ago
    "B07201_004E",  # Moved within same MSA
    "B07201_007E",  # Moved from different MSA
    "B07201_010E",  # Moved from micropolitan statistical area
    "B07201_013E",  # Not in metro or micro area 1 year ago
    "B07201_014E",  # Abroad 1 year ago
)

# --- Broadband / Internet (B28002) ---
B28002_VARIABLES: tuple[str, ...] = (
    "B28002_001E",  # Total households
    "B28002_002E",  # With an Internet subscription
    "B28002_003E",  # Dial-up with no other type of Internet subscription
    "B28002_004E",  # Broadband of any type
    "B28002_005E",  # Cellular data plan
    "B28002_006E",  # Cellular data plan with no other type
    "B28002_007E",  # Broadband such as cable, fiber optic or DSL
    "B28002_009E",  # Satellite Internet service
    "B28002_012E",  # Internet access without a subscription
    "B28002_013E",  # No Internet access
)

# --- Language / LEP (C16001, B16004, B16002; NEVER B16001!) ---
C16001_LEP_CELLS: tuple[str, ...] = (
    "C16001_005E",  # Spanish LEP
    "C16001_008E",  # French, Haitian, or Cajun LEP
    "C16001_011E",  # German or other West Germanic LEP
    "C16001_014E",  # Russian, Polish, or other Slavic LEP
    "C16001_017E",  # Other Indo-European LEP
    "C16001_020E",  # Korean LEP
    "C16001_023E",  # Chinese (incl. Mandarin, Cantonese) LEP
    "C16001_026E",  # Vietnamese LEP
    "C16001_029E",  # Tagalog (incl. Filipino) LEP
    "C16001_032E",  # Other Asian and Pacific Island LEP
    "C16001_035E",  # Arabic LEP
    "C16001_038E",  # Other and unspecified LEP
)
C16001_VARIABLES: tuple[str, ...] = (
    "C16001_001E",  # Total population 5 years and over
    "C16001_002E",  # Speak only English
    *C16001_LEP_CELLS,
)

# Adult 18+ language & LEP (derived cleanly via total - speak_very_well per language group).
B16004_VARIABLES: tuple[str, ...] = (
    "B16004_024E",  # 18 to 64 years total
    "B16004_025E",  # 18 to 64 English only
    "B16004_026E",  # 18 to 64 Spanish total
    "B16004_027E",  # 18 to 64 Spanish speak English very well
    "B16004_031E",  # 18 to 64 Other Indo-European total
    "B16004_032E",  # 18 to 64 Other Indo-European speak English very well
    "B16004_036E",  # 18 to 64 Asian and Pacific Island total
    "B16004_037E",  # 18 to 64 Asian and Pacific Island speak English very well
    "B16004_041E",  # 18 to 64 Other languages total
    "B16004_042E",  # 18 to 64 Other languages speak English very well
    "B16004_046E",  # 65 years and over total
    "B16004_047E",  # 65+ English only
    "B16004_048E",  # 65+ Spanish total
    "B16004_049E",  # 65+ Spanish speak English very well
    "B16004_053E",  # 65+ Other Indo-European total
    "B16004_054E",  # 65+ Other Indo-European speak English very well
    "B16004_058E",  # 65+ Asian and Pacific Island total
    "B16004_059E",  # 65+ Asian and Pacific Island speak English very well
    "B16004_063E",  # 65+ Other languages total
    "B16004_064E",  # 65+ Other languages speak English very well
)

# Household-level linguistic isolation (Limited English speaking households).
B16002_ISOLATED_CELLS: tuple[str, ...] = (
    "B16002_004E",  # Spanish
    "B16002_007E",  # French, Haitian, or Cajun
    "B16002_010E",  # German or other West Germanic
    "B16002_013E",  # Russian, Polish, or other Slavic
    "B16002_016E",  # Other Indo-European
    "B16002_019E",  # Korean
    "B16002_022E",  # Chinese (incl. Mandarin, Cantonese)
    "B16002_025E",  # Vietnamese
    "B16002_028E",  # Tagalog (incl. Filipino)
    "B16002_031E",  # Other Asian and Pacific Island
    "B16002_034E",  # Arabic
    "B16002_037E",  # Other and unspecified
)
B16002_VARIABLES: tuple[str, ...] = (
    "B16002_001E",  # Total households
    "B16002_002E",  # English only households
    *B16002_ISOLATED_CELLS,
)

ALL_MOBILITY_BB_LEP_VARIABLES: tuple[str, ...] = (
    *B07001_VARIABLES,
    *B07201_VARIABLES,
    *B28002_VARIABLES,
    *C16001_VARIABLES,
    *B16004_VARIABLES,
    *B16002_VARIABLES,
)

MOBILITY_BB_LEP_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        # Mobility (B07001 + B07201)
        ("mobility_pop_1plus", pa.float64()),
        ("same_house_1yr", pa.float64()),
        ("moved_same_county", pa.float64()),
        ("moved_diff_county_same_state", pa.float64()),
        ("moved_diff_state", pa.float64()),
        ("moved_from_abroad", pa.float64()),
        ("moved_any_1yr", pa.float64()),
        ("mobility_rate_1yr", pa.float64()),
        ("intercounty_mobility_rate", pa.float64()),
        ("interstate_mobility_rate", pa.float64()),
        ("msa_mobility_pop_1plus", pa.float64()),
        ("msa_moved_same_msa", pa.float64()),
        ("msa_moved_diff_msa", pa.float64()),
        ("msa_moved_micro", pa.float64()),
        ("msa_moved_nonmetro", pa.float64()),
        # Broadband / Internet (B28002)
        ("hh_total_broadband", pa.float64()),
        ("hh_internet_sub", pa.float64()),
        ("hh_broadband_any", pa.float64()),
        ("hh_cable_fiber_dsl", pa.float64()),
        ("hh_cellular_data", pa.float64()),
        ("hh_cellular_only", pa.float64()),
        ("hh_satellite", pa.float64()),
        ("hh_dialup_only", pa.float64()),
        ("hh_internet_no_sub", pa.float64()),
        ("hh_no_internet", pa.float64()),
        ("broadband_any_share", pa.float64()),
        ("cable_fiber_dsl_share", pa.float64()),
        ("cellular_only_share", pa.float64()),
        ("no_internet_share", pa.float64()),
        # Language / LEP (C16001 + B16004 + B16002)
        ("lang_pop_5plus", pa.float64()),
        ("lang_english_only_5plus", pa.float64()),
        ("lang_non_english_5plus", pa.float64()),
        ("lep_pop_5plus", pa.float64()),
        ("lep_share_5plus", pa.float64()),
        ("lep_spanish_5plus", pa.float64()),
        ("lep_chinese_5plus", pa.float64()),
        ("lep_vietnamese_5plus", pa.float64()),
        ("lep_korean_5plus", pa.float64()),
        ("lep_tagalog_5plus", pa.float64()),
        ("lep_arabic_5plus", pa.float64()),
        ("lep_french_haitian_5plus", pa.float64()),
        ("lep_slavic_5plus", pa.float64()),
        ("lep_other_api_5plus", pa.float64()),
        ("adult_18plus_lang_pop", pa.float64()),
        ("adult_18plus_lep_pop", pa.float64()),
        ("adult_18plus_lep_share", pa.float64()),
        ("adult_18plus_lep_spanish", pa.float64()),
        ("adult_18plus_lep_indo_european", pa.float64()),
        ("adult_18plus_lep_asian_pi", pa.float64()),
        ("adult_18plus_lep_other", pa.float64()),
        ("hh_total_lang", pa.float64()),
        ("hh_lep_isolated_total", pa.float64()),
        ("hh_lep_isolated_share", pa.float64()),
        ("hh_lep_isolated_spanish", pa.float64()),
        ("hh_lep_isolated_asian_pi", pa.float64()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "census_mobility_bb": DatasetSpec(
        dataset_id="equity_api_census_mobility_bb",
        table_name="census_mobility_bb_lep_county",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_county_2022 (ACS 2022+ uses CT Planning "
                    "Regions 09110-09190)."
                ),
            ),
        ),
        concept_tags={
            "Year": "acs-vintage-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Uses ACS 5-year tables B07001, B07201, B28002, C16001, B16004, and B16002; "
            "explicitly forbids B16001 (acs1-only table that returns silent HTTP 200 nulls "
            "in acs5) and fails closed if any requested variable is 100% null.",
            "C16001 universe is population age 5+; B16004 provides adult age 18+ LEP counts; "
            "B16002 measures linguistically isolated households.",
        ),
        description=(
            "County-level ACS 5-year geographic mobility, broadband/internet access, and "
            "limited English proficiency (LEP) indicators for election-access equity analysis."
        ),
        physical_name="census_mobility_bb_lep_county_2024.parquet",
        tags=("census", "acs5", "mobility", "broadband", "language", "lep", "equity"),
    )
}


def strip_secret_query_params(url: str) -> str:
    """Strip sensitive API key query parameters (`key`, `api_key`, `token`) from a URL."""
    parsed = parse.urlsplit(str(url))
    if not parsed.query:
        return str(url)
    kept = [
        (k, v)
        for k, v in parse.parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() not in {"key", "api_key", "apikey", "token"}
    ]
    return parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, parse.urlencode(kept), parsed.fragment)
    )


def sanitize_secret_text(text: str) -> str:
    """Redact any ``key=...`` / ``token=...`` fragments before logging or raising."""
    return _SECRET_QUERY_RE.sub(r"\1***", str(text))


def build_acs5_url(year: int = DEFAULT_YEAR) -> str:
    """Return canonical Census ACS 5-year detailed tables API URL (no secret key)."""
    return CENSUS_ACS5_URL_TEMPLATE.format(year=int(year))


def validate_acs5_variables(variables: Sequence[str]) -> list[str]:
    """Validate ACS5 variable codes and reject known silent-null tables like ``B16001``."""
    cleaned = list(dict.fromkeys(str(v).strip() for v in variables if str(v).strip()))
    if not cleaned:
        raise ValueError("validate_acs5_variables requires at least one Census ACS5 variable.")
    forbidden = [
        var
        for var in cleaned
        if any(var.upper().startswith(prefix) for prefix in FORBIDDEN_ACS5_TABLE_PREFIXES)
    ]
    if forbidden:
        raise ValueError(
            "Forbidden ACS1-only table requested on ACS5 endpoint (silent HTTP 200 null trap): "
            f"{forbidden}. Use C16001, B16004, and B16002 instead of B16001."
        )
    return cleaned


def parse_census_numeric_series(series: pd.Series) -> pd.Series:
    """Convert raw Census string/numeric values to float64, masking sentinels to ``NaN``."""
    out: list[float] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            out.append(np.nan)
            continue
        text = str(raw).strip()
        if text.lower() in _CENSUS_STR_NULLS:
            out.append(np.nan)
            continue
        try:
            fval = float(text)
        except ValueError:
            out.append(np.nan)
            continue
        if not np.isfinite(fval):
            out.append(np.nan)
            continue
        if fval < 0.0 and (int(round(fval)) in CENSUS_NUMERIC_SENTINELS or fval <= -200_000_000.0):
            out.append(np.nan)
            continue
        if fval < 0.0:
            out.append(np.nan)
            continue
        out.append(fval)
    return pd.Series(out, index=series.index, dtype="float64")


def assert_no_all_null_variables(
    df: pd.DataFrame,
    requested_vars: Sequence[str],
    *,
    context: str = "Census ACS5",
) -> None:
    """Fail closed if any requested Census variable returns 100% null across all rows."""
    if df.empty:
        raise ValueError(f"{context} returned 0 rows; cannot validate non-null variables.")
    all_null: list[str] = []
    missing_cols: list[str] = []
    for var in requested_vars:
        if var not in df.columns:
            missing_cols.append(var)
            continue
        parsed = parse_census_numeric_series(df[var])
        if parsed.isna().all():
            all_null.append(var)
    if missing_cols:
        raise ValueError(f"{context} response missing requested variable(s): {missing_cols}")
    if all_null:
        raise ValueError(
            f"{context} silent-null guard failed: variable(s) returned 100% null across "
            f"{len(df)} row(s): {all_null}"
        )


def _safe_share(num: pd.Series, den: pd.Series) -> pd.Series:
    n_arr = pd.to_numeric(num, errors="coerce").to_numpy(dtype="float64")
    d_arr = pd.to_numeric(den, errors="coerce").to_numpy(dtype="float64")
    res = np.full(len(n_arr), np.nan, dtype="float64")
    mask = np.isfinite(n_arr) & np.isfinite(d_arr) & (d_arr > 0.0)
    res[mask] = n_arr[mask] / d_arr[mask]
    return pd.Series(res, index=num.index, dtype="float64")


def _sum_exact(cols: Sequence[pd.Series]) -> pd.Series:
    frame = pd.concat(list(cols), axis=1)
    return frame.sum(axis=1, skipna=False).astype("float64")


def _census_json_to_frame(payload: Any, *, context: str) -> pd.DataFrame:
    if not isinstance(payload, list) or len(payload) < 2 or not isinstance(payload[0], list):
        raise ValueError(f"Unexpected Census API JSON table shape for {context}.")
    header = [str(c) for c in payload[0]]
    return pd.DataFrame(payload[1:], columns=header)


def fetch_census_mobility_bb(
    *,
    year: int = DEFAULT_YEAR,
    api_key: str | None = None,
    env_file: Path | None = None,
    variables: Sequence[str] = ALL_MOBILITY_BB_LEP_VARIABLES,
    state_fips: str = "*",
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, list[str], str]:
    """Fetch ACS 5-year mobility, broadband, and language/LEP variables in <=44-var batches.

    Statically rejects ``B16001*`` variables and fails closed at runtime if any requested
    variable returns 100% null across all returned rows.
    """
    var_list = validate_acs5_variables(variables)
    key = (
        api_key.strip()
        if isinstance(api_key, str) and api_key.strip()
        else load_env_key(CENSUS_API_ENV_VAR, required=True, env_file=env_file)
    )
    assert key is not None

    base_url = build_acs5_url(year)
    own_client = client is None
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json"},
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    merged: pd.DataFrame | None = None
    source_urls: list[str] = []
    hasher = sha256()

    try:
        for start in range(0, len(var_list), MAX_VARS_PER_REQUEST):
            batch = var_list[start : start + MAX_VARS_PER_REQUEST]
            get_expr = ",".join(["NAME", *batch])
            params: dict[str, str] = {
                "get": get_expr,
                "for": "county:*",
                "in": f"state:{state_fips}",
                "key": key,
            }
            safe_url = strip_secret_query_params(
                f"{base_url}?{parse.urlencode({k: v for k, v in params.items() if k != 'key'})}"
            )
            source_urls.append(safe_url)
            logger.info(
                f"Fetching Census ACS5 mobility/broadband/LEP {year} "
                f"(batch {start // MAX_VARS_PER_REQUEST + 1}, {len(batch)} vars, "
                f"state={state_fips})"
            )
            try:
                resp = active_client.get(base_url, params=params, timeout=timeout)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise RuntimeError(
                    f"Census ACS5 request failed ({safe_url}): {sanitize_secret_text(str(exc))}"
                ) from None

            body = resp.content
            hasher.update(body)
            ctype = resp.headers.get("content-type", "").lower()
            if "html" in ctype or body.lstrip().lower().startswith((b"<html", b"<!doctype html")):
                raise ValueError(f"Census ACS5 returned HTML/WAF payload for {safe_url}.")

            batch_df = _census_json_to_frame(resp.json(), context=f"ACS5 {year}")
            if "state" not in batch_df.columns or "county" not in batch_df.columns:
                raise ValueError(
                    "Census ACS5 response missing 'state'/'county' columns: "
                    f"{list(batch_df.columns)}"
                )
            assert_no_all_null_variables(batch_df, batch, context=f"Census ACS5 {year}")

            if merged is None:
                merged = batch_df
            else:
                drop_name = [c for c in ("NAME",) if c in batch_df.columns]
                merged = merged.merge(
                    batch_df.drop(columns=drop_name),
                    on=["state", "county"],
                    how="outer",
                )
    finally:
        if own_client:
            active_client.close()

    assert merged is not None
    return merged, source_urls, hasher.hexdigest()


def clean_census_mobility_bb(
    raw_df: pd.DataFrame,
    *,
    year: int = DEFAULT_YEAR,
    enforce_non_null_guard: bool = True,
    expected_vars: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Normalize raw ACS5 mobility/broadband/LEP county table to `MOBILITY_BB_LEP_SCHEMA`."""
    if raw_df.empty:
        return apply_arrow_schema(pd.DataFrame(), MOBILITY_BB_LEP_SCHEMA)

    for req_col in ("state", "county"):
        if req_col not in raw_df.columns:
            raise ValueError(f"clean_census_mobility_bb missing required column {req_col!r}.")

    if enforce_non_null_guard:
        check_vars = (
            list(expected_vars)
            if expected_vars is not None
            else [v for v in ALL_MOBILITY_BB_LEP_VARIABLES if v in raw_df.columns]
        )
        if check_vars:
            assert_no_all_null_variables(raw_df, check_vars, context=f"Census ACS5 {year}")

    state_2 = raw_df["state"].astype("string").str.strip().str.zfill(2)
    county_3 = raw_df["county"].astype("string").str.strip().str.zfill(3)
    fips5 = normalize_county_fips(state_2 + county_3)
    state_abbr = normalize_state_abbr(state_2.map(STATE_FIPS_TO_ABBR))

    valid_mask = fips5.notna() & state_abbr.notna()
    work = raw_df.loc[valid_mask].copy().reset_index(drop=True)
    fips5 = fips5.loc[valid_mask].reset_index(drop=True)
    state_abbr = state_abbr.loc[valid_mask].reset_index(drop=True)

    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), MOBILITY_BB_LEP_SCHEMA)

    def _num(col: str) -> pd.Series:
        if col not in work.columns:
            return pd.Series(np.nan, index=work.index, dtype="float64")
        return parse_census_numeric_series(work[col])

    # Mobility (B07001 + B07201)
    mob_pop = _num("B07001_001E")
    same_house = _num("B07001_017E")
    moved_same_co = _num("B07001_033E")
    moved_diff_co = _num("B07001_049E")
    moved_diff_st = _num("B07001_065E")
    moved_abroad = _num("B07001_081E")
    moved_any = _sum_exact([moved_same_co, moved_diff_co, moved_diff_st, moved_abroad])
    intercounty = _sum_exact([moved_diff_co, moved_diff_st, moved_abroad])

    msa_pop = _num("B07201_001E")
    msa_same = _num("B07201_004E")
    msa_diff = _num("B07201_007E")
    msa_micro = _num("B07201_010E")
    msa_nonmetro = _num("B07201_013E")

    # Broadband (B28002)
    hh_bb = _num("B28002_001E")
    hh_sub = _num("B28002_002E")
    hh_dialup = _num("B28002_003E")
    hh_bb_any = _num("B28002_004E")
    hh_cell = _num("B28002_005E")
    hh_cell_only = _num("B28002_006E")
    hh_cable_fiber = _num("B28002_007E")
    hh_sat = _num("B28002_009E")
    hh_nosub = _num("B28002_012E")
    hh_none = _num("B28002_013E")

    # Language / LEP (C16001)
    lang_pop_5p = _num("C16001_001E")
    eng_only_5p = _num("C16001_002E")
    non_eng_5p = (lang_pop_5p - eng_only_5p).clip(lower=0.0)
    lep_5p_total = _sum_exact([_num(c) for c in C16001_LEP_CELLS])

    # Adult 18+ Language / LEP (B16004)
    pop_18_64 = _num("B16004_024E")
    pop_65p = _num("B16004_046E")
    adult_lang_pop = _sum_exact([pop_18_64, pop_65p])

    span_18p_lep = _sum_exact(
        [
            (_num("B16004_026E") - _num("B16004_027E")).clip(lower=0.0),
            (_num("B16004_048E") - _num("B16004_049E")).clip(lower=0.0),
        ]
    )
    indo_18p_lep = _sum_exact(
        [
            (_num("B16004_031E") - _num("B16004_032E")).clip(lower=0.0),
            (_num("B16004_053E") - _num("B16004_054E")).clip(lower=0.0),
        ]
    )
    api_18p_lep = _sum_exact(
        [
            (_num("B16004_036E") - _num("B16004_037E")).clip(lower=0.0),
            (_num("B16004_058E") - _num("B16004_059E")).clip(lower=0.0),
        ]
    )
    other_18p_lep = _sum_exact(
        [
            (_num("B16004_041E") - _num("B16004_042E")).clip(lower=0.0),
            (_num("B16004_063E") - _num("B16004_064E")).clip(lower=0.0),
        ]
    )
    adult_18p_lep = _sum_exact([span_18p_lep, indo_18p_lep, api_18p_lep, other_18p_lep])

    # Household Linguistic Isolation (B16002)
    hh_lang = _num("B16002_001E")
    hh_lep_iso = _sum_exact([_num(c) for c in B16002_ISOLATED_CELLS])
    hh_lep_span = _num("B16002_004E")
    hh_lep_api = _sum_exact(
        [
            _num("B16002_019E"),
            _num("B16002_022E"),
            _num("B16002_025E"),
            _num("B16002_028E"),
            _num("B16002_031E"),
        ]
    )

    out = pd.DataFrame(
        {
            "Year": np.full(len(work), int(year), dtype="int64"),
            "State_Abbr": state_abbr,
            "county_fips_2022": fips5,
            "county_name": (
                clean_opt_str(work["NAME"])
                if "NAME" in work.columns
                else pd.Series([None] * len(work), dtype=pd.ArrowDtype(pa.string()))
            ),
            "mobility_pop_1plus": mob_pop,
            "same_house_1yr": same_house,
            "moved_same_county": moved_same_co,
            "moved_diff_county_same_state": moved_diff_co,
            "moved_diff_state": moved_diff_st,
            "moved_from_abroad": moved_abroad,
            "moved_any_1yr": moved_any,
            "mobility_rate_1yr": _safe_share(moved_any, mob_pop),
            "intercounty_mobility_rate": _safe_share(intercounty, mob_pop),
            "interstate_mobility_rate": _safe_share(moved_diff_st, mob_pop),
            "msa_mobility_pop_1plus": msa_pop,
            "msa_moved_same_msa": msa_same,
            "msa_moved_diff_msa": msa_diff,
            "msa_moved_micro": msa_micro,
            "msa_moved_nonmetro": msa_nonmetro,
            "hh_total_broadband": hh_bb,
            "hh_internet_sub": hh_sub,
            "hh_broadband_any": hh_bb_any,
            "hh_cable_fiber_dsl": hh_cable_fiber,
            "hh_cellular_data": hh_cell,
            "hh_cellular_only": hh_cell_only,
            "hh_satellite": hh_sat,
            "hh_dialup_only": hh_dialup,
            "hh_internet_no_sub": hh_nosub,
            "hh_no_internet": hh_none,
            "broadband_any_share": _safe_share(hh_bb_any, hh_bb),
            "cable_fiber_dsl_share": _safe_share(hh_cable_fiber, hh_bb),
            "cellular_only_share": _safe_share(hh_cell_only, hh_bb),
            "no_internet_share": _safe_share(hh_none, hh_bb),
            "lang_pop_5plus": lang_pop_5p,
            "lang_english_only_5plus": eng_only_5p,
            "lang_non_english_5plus": non_eng_5p,
            "lep_pop_5plus": lep_5p_total,
            "lep_share_5plus": _safe_share(lep_5p_total, lang_pop_5p),
            "lep_spanish_5plus": _num("C16001_005E"),
            "lep_chinese_5plus": _num("C16001_023E"),
            "lep_vietnamese_5plus": _num("C16001_026E"),
            "lep_korean_5plus": _num("C16001_020E"),
            "lep_tagalog_5plus": _num("C16001_029E"),
            "lep_arabic_5plus": _num("C16001_035E"),
            "lep_french_haitian_5plus": _num("C16001_008E"),
            "lep_slavic_5plus": _num("C16001_014E"),
            "lep_other_api_5plus": _num("C16001_032E"),
            "adult_18plus_lang_pop": adult_lang_pop,
            "adult_18plus_lep_pop": adult_18p_lep,
            "adult_18plus_lep_share": _safe_share(adult_18p_lep, adult_lang_pop),
            "adult_18plus_lep_spanish": span_18p_lep,
            "adult_18plus_lep_indo_european": indo_18p_lep,
            "adult_18plus_lep_asian_pi": api_18p_lep,
            "adult_18plus_lep_other": other_18p_lep,
            "hh_total_lang": hh_lang,
            "hh_lep_isolated_total": hh_lep_iso,
            "hh_lep_isolated_share": _safe_share(hh_lep_iso, hh_lang),
            "hh_lep_isolated_spanish": hh_lep_span,
            "hh_lep_isolated_asian_pi": hh_lep_api,
        }
    )

    out = (
        out.drop_duplicates(subset=["Year", "county_fips_2022"], keep="last")
        .sort_values(["Year", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(out, MOBILITY_BB_LEP_SCHEMA)


def run_census_mobility_bb(
    data_dir: Path | None = None,
    *,
    year: int = DEFAULT_YEAR,
    api_key: str | None = None,
    env_file: Path | None = None,
    state_fips: str = "*",
    out_dir: Path | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> dict[str, Path]:
    """Fetch, validate, clean, and write ACS5 mobility/broadband/LEP Parquet + receipt."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    raw_df, source_urls, raw_sha = fetch_census_mobility_bb(
        year=year,
        api_key=api_key,
        env_file=env_file,
        state_fips=state_fips,
        client=client,
        transport=transport,
        timeout=timeout,
    )
    cleaned = clean_census_mobility_bb(raw_df, year=year, enforce_non_null_guard=True)

    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    out_pq = target_dir / f"census_mobility_bb_lep_county_{int(year)}.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        cleaned,
        out_pq,
        source_urls=[strip_secret_query_params(u) for u in source_urls],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "year": int(year),
            "tables": ["B07001", "B07201", "B28002", "C16001", "B16004", "B16002"],
            "forbidden_tables": list(FORBIDDEN_ACS5_TABLE_PREFIXES),
            "state_count": int(cleaned["State_Abbr"].nunique()),
            "county_count": int(len(cleaned)),
        },
    )
    logger.success(
        f"Census ACS5 mobility/broadband/LEP {year} written: {pq_path} ({len(cleaned):,} counties)"
    )
    return {"parquet": pq_path, "receipt": rec_path}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch Census ACS 5-year mobility, broadband, and language/LEP dataset."
    )
    parser.add_argument("--year", type=int, default=DEFAULT_YEAR, help="ACS 5-year end year.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--out-dir", type=Path, default=None, help="Optional direct output directory override."
    )
    parser.add_argument(
        "--state-fips", type=str, default="*", help="Census state filter (default '*')."
    )
    parser.add_argument(
        "--env-file", type=Path, default=None, help="Optional .env file for CENSUS_API_KEY."
    )
    args = parser.parse_args(argv)
    out = run_census_mobility_bb(
        args.data_dir,
        year=args.year,
        env_file=args.env_file,
        state_fips=args.state_fips,
        out_dir=args.out_dir,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "ALL_MOBILITY_BB_LEP_VARIABLES",
    "B07001_VARIABLES",
    "B07201_VARIABLES",
    "B16002_VARIABLES",
    "B16004_VARIABLES",
    "B28002_VARIABLES",
    "C16001_VARIABLES",
    "CENSUS_ACS5_URL_TEMPLATE",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_YEAR",
    "ENTITY_GRAIN",
    "FORBIDDEN_ACS5_TABLE_PREFIXES",
    "MOBILITY_BB_LEP_SCHEMA",
    "assert_no_all_null_variables",
    "build_acs5_url",
    "clean_census_mobility_bb",
    "fetch_census_mobility_bb",
    "parse_census_numeric_series",
    "run_census_mobility_bb",
    "sanitize_secret_text",
    "strip_secret_query_params",
    "validate_acs5_variables",
]


if __name__ == "__main__":
    main()
