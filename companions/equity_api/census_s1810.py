"""Census ACS 5-year Subject Table S1810 county-level disability connector.

Tier B (`voter_aggregate`) authenticated Census API connector targeting:
``https://api.census.gov/data/{year}/acs/acs5/subject`` (default ``year=2024``).

Fetches county-level civilian noninstitutionalized disability breakdowns across all U.S.
counties and equivalents (``for=county:*&in=state:*``), including:
- Overall population & adult 18+ / working-age 18-64 / senior 65+ disability counts & shares
- All 6 ACS disability domains (hearing, vision, cognitive, ambulatory, self-care, and
  independent living), both total and adult 18+ voting-age breakdowns.

Methodological & security guardrails:
- Converts Census annotation sentinels (``-666666666``, ``-888888888``, ``-999999999``,
  ``-222222222``, ``-333333333``, ``-555555555``) and non-numeric flags to ``NaN`` (never
  leaked as negative population counts).
- Normalizes 5-digit ``county_fips_2022`` (2022+ ACS uses Connecticut Planning Regions
  ``09110-09190``) and 2-letter ``State_Abbr``.
- Loads ``CENSUS_API_KEY`` strictly via :func:`companions.common.load_env_key` and NEVER
  logs, echoes, or persists ``key=...`` query tokens in receipts, caches, or exceptions.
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

CONNECTOR_NAME: str = "equity_api_census_s1810"
CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_api/census_s1810"

DEFAULT_YEAR: int = 2024
CENSUS_API_ENV_VAR: str = "CENSUS_API_KEY"
CENSUS_ACS5_SUBJECT_URL_TEMPLATE: str = "https://api.census.gov/data/{year}/acs/acs5/subject"
MAX_VARS_PER_REQUEST: int = 45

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

# Exact 2024 ACS 5-year S1810 subject variables (35 variables; single API call).
S1810_VARIABLES: tuple[str, ...] = (
    # Overall civilian noninstitutionalized population & disability status
    "S1810_C01_001E",  # Total civilian noninstitutionalized population
    "S1810_C02_001E",  # With a disability (all ages)
    "S1810_C03_001E",  # Percent with a disability (all ages, 0..100)
    # Adult age brackets (18-34, 35-64, 65-74, 75+) -> sum gives exact 18+ universe
    "S1810_C01_015E",  # Total 18 to 34 years
    "S1810_C02_015E",  # With a disability 18 to 34 years
    "S1810_C01_016E",  # Total 35 to 64 years
    "S1810_C02_016E",  # With a disability 35 to 64 years
    "S1810_C01_017E",  # Total 65 to 74 years
    "S1810_C02_017E",  # With a disability 65 to 74 years
    "S1810_C01_018E",  # Total 75 years and over
    "S1810_C02_018E",  # With a disability 75 years and over
    # Hearing difficulty (all ages, 18-64, 65+)
    "S1810_C01_019E",
    "S1810_C02_019E",
    "S1810_C02_023E",
    "S1810_C02_026E",
    # Vision difficulty (all ages, 18-64, 65+)
    "S1810_C01_029E",
    "S1810_C02_029E",
    "S1810_C02_033E",
    "S1810_C02_036E",
    # Cognitive difficulty (5+ total, 18-64, 65+)
    "S1810_C01_039E",
    "S1810_C02_039E",
    "S1810_C02_041E",
    "S1810_C02_044E",
    # Ambulatory difficulty (5+ total, 18-64, 65+)
    "S1810_C01_047E",
    "S1810_C02_047E",
    "S1810_C02_049E",
    "S1810_C02_052E",
    # Self-care difficulty (5+ total, 18-64, 65+)
    "S1810_C01_055E",
    "S1810_C02_055E",
    "S1810_C02_057E",
    "S1810_C02_060E",
    # Independent living difficulty (18+ only: total 18+, 18-64, 65+)
    "S1810_C01_063E",
    "S1810_C02_063E",
    "S1810_C02_064E",
    "S1810_C02_067E",
)

S1810_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("civ_noninst_pop_total", pa.float64()),
        ("disability_pop_total", pa.float64()),
        ("disability_share_total", pa.float64()),
        ("disability_share_census_pct", pa.float64()),
        ("adult_18plus_pop", pa.float64()),
        ("adult_18plus_disability_pop", pa.float64()),
        ("adult_18plus_disability_share", pa.float64()),
        ("adult_18_64_pop", pa.float64()),
        ("adult_18_64_disability_pop", pa.float64()),
        ("adult_18_64_disability_share", pa.float64()),
        ("senior_65plus_pop", pa.float64()),
        ("senior_65plus_disability_pop", pa.float64()),
        ("senior_65plus_disability_share", pa.float64()),
        ("hearing_difficulty_total", pa.float64()),
        ("hearing_difficulty_18plus", pa.float64()),
        ("hearing_difficulty_18plus_share", pa.float64()),
        ("vision_difficulty_total", pa.float64()),
        ("vision_difficulty_18plus", pa.float64()),
        ("vision_difficulty_18plus_share", pa.float64()),
        ("cognitive_difficulty_total", pa.float64()),
        ("cognitive_difficulty_18plus", pa.float64()),
        ("cognitive_difficulty_18plus_share", pa.float64()),
        ("ambulatory_difficulty_total", pa.float64()),
        ("ambulatory_difficulty_18plus", pa.float64()),
        ("ambulatory_difficulty_18plus_share", pa.float64()),
        ("self_care_difficulty_total", pa.float64()),
        ("self_care_difficulty_18plus", pa.float64()),
        ("self_care_difficulty_18plus_share", pa.float64()),
        ("independent_living_difficulty_18plus", pa.float64()),
        ("independent_living_difficulty_18plus_share", pa.float64()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "census_s1810": DatasetSpec(
        dataset_id="equity_api_census_s1810",
        table_name="census_s1810_county",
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
                    "Regions 09110-09190; never owl:sameAs with CT legacy counties 09001-09015)."
                ),
            ),
        ),
        concept_tags={
            "Year": "acs-vintage-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "ACS 5-year Subject Table S1810 covers the civilian noninstitutionalized population; "
            "institutionalized group quarters (e.g., nursing facilities) are excluded.",
            "Individual disability domains (hearing, vision, cognitive, ambulatory, self-care, "
            "independent living) are non-exclusive: one resident may report multiple difficulties.",
            "Census sentinel codes (-666666666, -888888888, -999999999) are masked to NaN.",
        ),
        description=(
            "County-level ACS 5-year S1810 disability prevalence across all 6 functional domains "
            "and adult 18+ voting-age strata."
        ),
        physical_name="census_s1810_county_2024.parquet",
        tags=("census", "acs5", "s1810", "disability", "equity"),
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


def build_s1810_url(year: int = DEFAULT_YEAR) -> str:
    """Return canonical Census ACS 5-year subject API URL for `year` (no secret key)."""
    return CENSUS_ACS5_SUBJECT_URL_TEMPLATE.format(year=int(year))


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


def _safe_share(num: pd.Series, den: pd.Series) -> pd.Series:
    n_arr = pd.to_numeric(num, errors="coerce").to_numpy(dtype="float64")
    d_arr = pd.to_numeric(den, errors="coerce").to_numpy(dtype="float64")
    res = np.full(len(n_arr), np.nan, dtype="float64")
    mask = np.isfinite(n_arr) & np.isfinite(d_arr) & (d_arr > 0.0)
    res[mask] = n_arr[mask] / d_arr[mask]
    return pd.Series(res, index=num.index, dtype="float64")


def _sum_exact(cols: Sequence[pd.Series]) -> pd.Series:
    """Sum numeric Series row-wise, yielding NaN whenever any constituent term is NaN."""
    frame = pd.concat(list(cols), axis=1)
    return frame.sum(axis=1, skipna=False).astype("float64")


def _census_json_to_frame(payload: Any, *, context: str) -> pd.DataFrame:
    if not isinstance(payload, list) or len(payload) < 2 or not isinstance(payload[0], list):
        raise ValueError(f"Unexpected Census API JSON table shape for {context}.")
    header = [str(c) for c in payload[0]]
    rows = payload[1:]
    return pd.DataFrame(rows, columns=header)


def fetch_census_s1810(
    *,
    year: int = DEFAULT_YEAR,
    api_key: str | None = None,
    env_file: Path | None = None,
    variables: Sequence[str] = S1810_VARIABLES,
    state_fips: str = "*",
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, list[str], str]:
    """Fetch raw Census ACS 5-year S1810 county rows via Census Data API.

    Returns ``(raw_df, sanitized_source_urls, raw_payload_sha256)``.
    """
    key = (
        api_key.strip()
        if isinstance(api_key, str) and api_key.strip()
        else load_env_key(CENSUS_API_ENV_VAR, required=True, env_file=env_file)
    )
    assert key is not None

    base_url = build_s1810_url(year)
    var_list = list(dict.fromkeys(str(v).strip() for v in variables if str(v).strip()))
    if not var_list:
        raise ValueError("fetch_census_s1810 requires at least one S1810 variable.")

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
            logger.info(f"Fetching Census S1810 {year} ({len(batch)} vars, state={state_fips})")
            try:
                resp = active_client.get(base_url, params=params, timeout=timeout)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise RuntimeError(
                    f"Census S1810 request failed ({safe_url}): {sanitize_secret_text(str(exc))}"
                ) from None

            body = resp.content
            hasher.update(body)
            ctype = resp.headers.get("content-type", "").lower()
            if "html" in ctype or body.lstrip().lower().startswith((b"<html", b"<!doctype html")):
                raise ValueError(f"Census S1810 returned HTML/WAF payload for {safe_url}.")

            batch_df = _census_json_to_frame(resp.json(), context=f"S1810 {year}")
            if "state" not in batch_df.columns or "county" not in batch_df.columns:
                raise ValueError(
                    "Census S1810 response missing 'state'/'county' columns: "
                    f"{list(batch_df.columns)}"
                )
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


def clean_census_s1810(
    raw_df: pd.DataFrame,
    *,
    year: int = DEFAULT_YEAR,
) -> pd.DataFrame:
    """Normalize raw Census S1810 county response into Arrow-typed `S1810_SCHEMA`."""
    if raw_df.empty:
        return apply_arrow_schema(pd.DataFrame(), S1810_SCHEMA)

    for req_col in ("state", "county"):
        if req_col not in raw_df.columns:
            raise ValueError(f"clean_census_s1810 input missing required column {req_col!r}.")

    state_2 = raw_df["state"].astype("string").str.strip().str.zfill(2)
    county_3 = raw_df["county"].astype("string").str.strip().str.zfill(3)
    fips5 = normalize_county_fips(state_2 + county_3)
    state_abbr = normalize_state_abbr(state_2.map(STATE_FIPS_TO_ABBR))

    # Drop unknown/unrecognized non-56 state prefixes if any ever appear.
    valid_mask = fips5.notna() & state_abbr.notna()
    work = raw_df.loc[valid_mask].copy().reset_index(drop=True)
    fips5 = fips5.loc[valid_mask].reset_index(drop=True)
    state_abbr = state_abbr.loc[valid_mask].reset_index(drop=True)

    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), S1810_SCHEMA)

    def _num(col: str) -> pd.Series:
        if col not in work.columns:
            return pd.Series(np.nan, index=work.index, dtype="float64")
        return parse_census_numeric_series(work[col])

    pop_total = _num("S1810_C01_001E")
    dis_total = _num("S1810_C02_001E")
    dis_pct_census = _num("S1810_C03_001E") / 100.0

    pop_18_34 = _num("S1810_C01_015E")
    dis_18_34 = _num("S1810_C02_015E")
    pop_35_64 = _num("S1810_C01_016E")
    dis_35_64 = _num("S1810_C02_016E")
    pop_65_74 = _num("S1810_C01_017E")
    dis_65_74 = _num("S1810_C02_017E")
    pop_75p = _num("S1810_C01_018E")
    dis_75p = _num("S1810_C02_018E")

    adult_18_64_pop = _sum_exact([pop_18_34, pop_35_64])
    adult_18_64_dis = _sum_exact([dis_18_34, dis_35_64])
    senior_65p_pop = _sum_exact([pop_65_74, pop_75p])
    senior_65p_dis = _sum_exact([dis_65_74, dis_75p])
    adult_18p_pop = _sum_exact([adult_18_64_pop, senior_65p_pop])
    adult_18p_dis = _sum_exact([adult_18_64_dis, senior_65p_dis])

    hearing_tot = _num("S1810_C02_019E")
    hearing_18p = _sum_exact([_num("S1810_C02_023E"), _num("S1810_C02_026E")])
    vision_tot = _num("S1810_C02_029E")
    vision_18p = _sum_exact([_num("S1810_C02_033E"), _num("S1810_C02_036E")])
    cognitive_tot = _num("S1810_C02_039E")
    cognitive_18p = _sum_exact([_num("S1810_C02_041E"), _num("S1810_C02_044E")])
    ambulatory_tot = _num("S1810_C02_047E")
    ambulatory_18p = _sum_exact([_num("S1810_C02_049E"), _num("S1810_C02_052E")])
    self_care_tot = _num("S1810_C02_055E")
    self_care_18p = _sum_exact([_num("S1810_C02_057E"), _num("S1810_C02_060E")])
    indep_pop_18p = _num("S1810_C01_063E")
    indep_18p = _num("S1810_C02_063E")

    # Prefer S1810_C01_063E (official 18+ universe) as fallback denominator when age cells are null.
    denom_18p = adult_18p_pop.where(adult_18p_pop.notna(), indep_pop_18p)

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
            "civ_noninst_pop_total": pop_total,
            "disability_pop_total": dis_total,
            "disability_share_total": _safe_share(dis_total, pop_total),
            "disability_share_census_pct": dis_pct_census,
            "adult_18plus_pop": adult_18p_pop,
            "adult_18plus_disability_pop": adult_18p_dis,
            "adult_18plus_disability_share": _safe_share(adult_18p_dis, adult_18p_pop),
            "adult_18_64_pop": adult_18_64_pop,
            "adult_18_64_disability_pop": adult_18_64_dis,
            "adult_18_64_disability_share": _safe_share(adult_18_64_dis, adult_18_64_pop),
            "senior_65plus_pop": senior_65p_pop,
            "senior_65plus_disability_pop": senior_65p_dis,
            "senior_65plus_disability_share": _safe_share(senior_65p_dis, senior_65p_pop),
            "hearing_difficulty_total": hearing_tot,
            "hearing_difficulty_18plus": hearing_18p,
            "hearing_difficulty_18plus_share": _safe_share(hearing_18p, denom_18p),
            "vision_difficulty_total": vision_tot,
            "vision_difficulty_18plus": vision_18p,
            "vision_difficulty_18plus_share": _safe_share(vision_18p, denom_18p),
            "cognitive_difficulty_total": cognitive_tot,
            "cognitive_difficulty_18plus": cognitive_18p,
            "cognitive_difficulty_18plus_share": _safe_share(cognitive_18p, denom_18p),
            "ambulatory_difficulty_total": ambulatory_tot,
            "ambulatory_difficulty_18plus": ambulatory_18p,
            "ambulatory_difficulty_18plus_share": _safe_share(ambulatory_18p, denom_18p),
            "self_care_difficulty_total": self_care_tot,
            "self_care_difficulty_18plus": self_care_18p,
            "self_care_difficulty_18plus_share": _safe_share(self_care_18p, denom_18p),
            "independent_living_difficulty_18plus": indep_18p,
            "independent_living_difficulty_18plus_share": _safe_share(indep_18p, denom_18p),
        }
    )

    out = (
        out.drop_duplicates(subset=["Year", "county_fips_2022"], keep="last")
        .sort_values(["Year", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(out, S1810_SCHEMA)


def run_census_s1810(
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
    """Fetch, clean, and write Census ACS 5-year S1810 county disability Parquet + receipt."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    raw_df, source_urls, raw_sha = fetch_census_s1810(
        year=year,
        api_key=api_key,
        env_file=env_file,
        state_fips=state_fips,
        client=client,
        transport=transport,
        timeout=timeout,
    )
    cleaned = clean_census_s1810(raw_df, year=year)

    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    out_pq = target_dir / f"census_s1810_county_{int(year)}.parquet"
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
            "state_count": int(cleaned["State_Abbr"].nunique()),
            "county_count": int(len(cleaned)),
        },
    )
    logger.success(f"Census S1810 {year} written: {pq_path} ({len(cleaned):,} counties)")
    return {"parquet": pq_path, "receipt": rec_path}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch Census ACS 5-year S1810 county disability dataset."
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
    out = run_census_s1810(
        args.data_dir,
        year=args.year,
        env_file=args.env_file,
        state_fips=args.state_fips,
        out_dir=args.out_dir,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CENSUS_ACS5_SUBJECT_URL_TEMPLATE",
    "CENSUS_NUMERIC_SENTINELS",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_YEAR",
    "ENTITY_GRAIN",
    "S1810_SCHEMA",
    "S1810_VARIABLES",
    "build_s1810_url",
    "clean_census_s1810",
    "fetch_census_s1810",
    "parse_census_numeric_series",
    "run_census_s1810",
    "sanitize_secret_text",
    "strip_secret_query_params",
]


if __name__ == "__main__":
    main()
