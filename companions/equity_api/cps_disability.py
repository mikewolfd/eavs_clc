"""Census CPS November Voting & Registration Supplement connector (2008-2024) with raking.

Tier B (`voter_aggregate`) authenticated Census API connector targeting:
``https://api.census.gov/data/{year}/cps/voting/nov`` across even federal election cycles
``2008-2024``.

Implements all four empirically verified CPS API drift & methodological guardrails:
1. **2024 Breaking Geography Rename:** ``GESTFIPS`` / ``GTCO`` / ``GTCBSA`` were deleted in
   2024 (HTTP 400). Requests ``STATE`` + ``COUNTY`` (zero-padding unpadded ``COUNTY`` with
   ``zfill(3)``) for ``year >= 2024``, and ``GESTFIPS`` + ``GTCO`` for ``2008-2022``.
2. **2008 Disability Module Gate:** The six-question ACS/CPS disability battery
   (``PRDISFLG`` and ``PEDISEAR``..``PEDISOUT``) entered the CPS in June 2008 and is absent
   from the 2008 Census Voting API schema. Disability variables are requested strictly for
   ``year >= 2010`` (with ``disability_module_available=False`` and ``NaN`` metrics in 2008).
3. **2020 COVID-19 Recode (``PES3`` / ``PES4``):** In 2020 only, Census inserted COVID-19
   response options into ``PES3`` (code ``5``, shifting English difficulty from ``5 -> 6``)
   and re-indexed ``PES4`` (moving illness/disability from ``1 -> 4``, adding COVID-19 as
   ``3``, and shifting transportation ``6 -> 7``, registration problems ``8 -> 9``, and
   hours/lines ``10 -> 11``). Harmonizes all codes cleanly and emits ``covid_recode_2020``.
4. **Hur & Achen (2013) Post-Stratification Raking:** :func:`rake_cps_to_vep` adjusts CPS
   valid-response weights (``PWSSWGT`` among adult U.S. citizens with ``PES1 in {1, 2}``)
   via exact voter/non-voter multipliers ``m_V = T_VEP / p_raw``,
   ``m_N = (1 - T_VEP) / (1 - p_raw)`` so weighted state turnout matches canonical UF
   Election Lab VEP turnout while correcting non-response and social-desirability bias in
   subgroup disability turnout gaps.

Privacy / PII discipline:
- Never persists raw CPS microdata rows into ``data/external/``; streams and aggregates to
  state-year (and optional identified-county-year) ``voter_aggregate`` Parquet tables with
  sibling ``.sha256.json`` receipts.
- Never logs, echoes, or stores ``CENSUS_API_KEY`` in receipts or error messages.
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
from eavs.io import apply_arrow_schema

CONNECTOR_NAME: str = "equity_api_cps_disability"
CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_api/cps_disability"

CENSUS_API_ENV_VAR: str = "CENSUS_API_KEY"
CPS_VOTING_URL_TEMPLATE: str = "https://api.census.gov/data/{year}/cps/voting/nov"
DEFAULT_CPS_YEARS: tuple[int, ...] = (2008, 2010, 2012, 2014, 2016, 2018, 2020, 2022, 2024)
DISABILITY_FIRST_YEAR: int = 2010
GEO_RENAME_YEAR: int = 2024

CORE_CPS_VARIABLES: tuple[str, ...] = (
    "PWSSWGT",
    "PRTAGE",
    "PRCITSHP",
    "PES1",
    "PES2",
    "PES3",
    "PES4",
    "PES5",
    "PES6",
)
DISABILITY_CPS_VARIABLES: tuple[str, ...] = (
    "PRDISFLG",
    "PEDISEAR",
    "PEDISEYE",
    "PEDISREM",
    "PEDISPHY",
    "PEDISDRS",
    "PEDISOUT",
)
DISABILITY_DOMAIN_MAP: tuple[tuple[str, str], ...] = (
    ("hearing", "PEDISEAR"),
    ("vision", "PEDISEYE"),
    ("cognitive", "PEDISREM"),
    ("ambulatory", "PEDISPHY"),
    ("self_care", "PEDISDRS"),
    ("independent_living", "PEDISOUT"),
)

_SECRET_QUERY_RE = re.compile(r"((?:key|api_?key|token)=)[^&\s'\"]+", re.IGNORECASE)

CPS_STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("geo_schema_vintage", pa.string()),
        ("disability_module_available", pa.bool_()),
        ("covid_recode_2020", pa.bool_()),
        ("unweighted_cvap_n", pa.int64()),
        ("weighted_cvap_n", pa.float64()),
        ("effective_n", pa.float64()),
        ("valid_turnout_resp_n", pa.int64()),
        ("cps_nonresponse_share", pa.float64()),
        ("weighted_voters", pa.float64()),
        ("weighted_nonvoters", pa.float64()),
        ("raw_turnout_census_coded", pa.float64()),
        ("raw_turnout_valid_resp", pa.float64()),
        ("raw_registration_valid_resp", pa.float64()),
        ("vep_turnout_rate", pa.float64()),
        ("raking_voter_factor", pa.float64()),
        ("raking_nonvoter_factor", pa.float64()),
        ("raked_turnout_rate", pa.float64()),
        ("turnout_overreport_gap", pa.float64()),
        ("vote_in_person_ed_share", pa.float64()),
        ("vote_early_in_person_share", pa.float64()),
        ("vote_mail_share", pa.float64()),
        ("disability_cvap_share", pa.float64()),
        ("disability_unweighted_n", pa.int64()),
        ("disability_weighted_voters", pa.float64()),
        ("disability_weighted_nonvoters", pa.float64()),
        ("nondisability_weighted_voters", pa.float64()),
        ("nondisability_weighted_nonvoters", pa.float64()),
        ("raw_disability_turnout_rate", pa.float64()),
        ("raw_nondisability_turnout_rate", pa.float64()),
        ("raw_disability_turnout_gap", pa.float64()),
        ("raked_disability_turnout_rate", pa.float64()),
        ("raked_nondisability_turnout_rate", pa.float64()),
        ("raked_disability_turnout_gap", pa.float64()),
        ("raw_hearing_turnout_rate", pa.float64()),
        ("raked_hearing_turnout_rate", pa.float64()),
        ("raw_vision_turnout_rate", pa.float64()),
        ("raked_vision_turnout_rate", pa.float64()),
        ("raw_cognitive_turnout_rate", pa.float64()),
        ("raked_cognitive_turnout_rate", pa.float64()),
        ("raw_ambulatory_turnout_rate", pa.float64()),
        ("raked_ambulatory_turnout_rate", pa.float64()),
        ("raw_self_care_turnout_rate", pa.float64()),
        ("raked_self_care_turnout_rate", pa.float64()),
        ("raw_independent_living_turnout_rate", pa.float64()),
        ("raked_independent_living_turnout_rate", pa.float64()),
        ("disability_mail_share", pa.float64()),
        ("nondisability_mail_share", pa.float64()),
        ("nonvote_illness_disability_share", pa.float64()),
        ("nonvote_covid_share", pa.float64()),
        ("nonvote_registration_problem_share", pa.float64()),
        ("nonvote_transportation_share", pa.float64()),
        ("nonvote_hours_lines_share", pa.float64()),
        ("nonreg_illness_disability_share", pa.float64()),
        ("nonreg_english_difficulty_share", pa.float64()),
        ("nonreg_covid_share", pa.float64()),
    ]
)

CPS_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("geo_schema_vintage", pa.string()),
        ("disability_module_available", pa.bool_()),
        ("covid_recode_2020", pa.bool_()),
        ("unweighted_cvap_n", pa.int64()),
        ("weighted_cvap_n", pa.float64()),
        ("effective_n", pa.float64()),
        ("raw_turnout_valid_resp", pa.float64()),
        ("vote_mail_share", pa.float64()),
        ("disability_cvap_share", pa.float64()),
        ("raw_disability_turnout_rate", pa.float64()),
        ("raw_nondisability_turnout_rate", pa.float64()),
        ("raw_disability_turnout_gap", pa.float64()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "cps_voting_state": DatasetSpec(
        dataset_id="equity_api_cps_voting_state",
        table_name="cps_voting_disability_state",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="uf_vep_turnout",
                to_columns=("Year", "State_Abbr"),
                relationship_type="foreignKey",
                cardinality="one_to_one",
                description="UF Election Lab VEP turnout benchmark used for Hur & Achen raking.",
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
        },
        caveats=(
            "Hur & Achen (2013, Public Opinion Quarterly) non-response & overreporting correction: "
            "Census officially codes CPS PES1 non-respondents (-2/-3/-9) as non-voters, distorting "
            "trends as non-response grows. Valid-response rates exclude PES1 non-respondents and "
            "rake state weights to UF Election Lab VEP turnout when supplied.",
            "2008 CPS Voting API omits PRDISFLG/PEDIS* disability variables; disability breakdowns "
            "begin in 2010 (disability_module_available=False in 2008).",
            "2020 CPS Voting inserted COVID-19 codes in PES3 (code 5) and re-indexed PES4 (moving "
            "illness/disability from 1 to 4 and inserting COVID-19 at 3); harmonized across cycles "
            "and tagged via covid_recode_2020=True.",
            "2024 CPS Voting deleted GESTFIPS/GTCO/GTCBSA and switched to STATE/COUNTY.",
        ),
        description=(
            "State-by-year CPS November Voting & Registration Supplement aggregates (2008-2024) "
            "with disability turnout gaps, voting-mode splits, harmonized barriers, and optional "
            "Hur & Achen (2013) VEP post-stratification raking."
        ),
        physical_name="cps_voting_disability_state_2008_2024.parquet",
        tags=("census", "cps", "voting", "disability", "hur-achen", "equity"),
    ),
    "cps_voting_county": DatasetSpec(
        dataset_id="equity_api_cps_voting_county",
        table_name="cps_voting_disability_county",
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
                    "Foreign key to single-PK dim_county_2022 (identified-county CPS subset only, "
                    "~45% of U.S. population)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "CPS suppresses county FIPS (GTCO/COUNTY == '000') for smaller counties (<~100k pop); "
            "this table covers identified counties only and is NOT a complete county panel.",
        ),
        description=(
            "Identified-county subset of CPS November Voting & Registration Supplement (2008-2024)."
        ),
        physical_name="cps_voting_disability_county_2008_2024.parquet",
        tags=("census", "cps", "voting", "disability", "county-subset"),
    ),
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


def cps_geo_variables(year: int) -> tuple[str, str]:
    """Return `(state_var, county_var)` for CPS Voting API `year`.

    2024 deleted `GESTFIPS`/`GTCO`/`GTCBSA` (HTTP 400) and requires `STATE`/`COUNTY`.
    """
    yr = int(year)
    if yr >= GEO_RENAME_YEAR:
        return ("STATE", "COUNTY")
    return ("GESTFIPS", "GTCO")


def cps_disability_available(year: int) -> bool:
    """Return True iff CPS Voting API `year` exposes `PRDISFLG`/`PEDIS*` (>= 2010)."""
    return int(year) >= DISABILITY_FIRST_YEAR


def cps_variables_for_year(year: int) -> tuple[str, ...]:
    """Return the exact valid CPS Voting API variable tuple for `year`."""
    state_var, county_var = cps_geo_variables(year)
    vars_out = [state_var, county_var, *CORE_CPS_VARIABLES]
    if cps_disability_available(year):
        vars_out.extend(DISABILITY_CPS_VARIABLES)
    return tuple(vars_out)


def build_cps_voting_url(year: int) -> str:
    """Return canonical Census CPS November Voting API URL for `year` (no key)."""
    yr = int(year)
    if yr < 2008 or yr % 2 != 0:
        raise ValueError(f"CPS November Voting cycle must be an even year >= 2008, got {year!r}.")
    return CPS_VOTING_URL_TEMPLATE.format(year=yr)


def pes3_code_map(year: int) -> dict[str, int | None]:
    """Return harmonized `PES3` (reason not registered) codes accounting for 2020 COVID recode."""
    if int(year) == 2020:
        return {
            "illness_disability": 4,
            "covid": 5,
            "english_difficulty": 6,
        }
    return {
        "illness_disability": 4,
        "covid": None,
        "english_difficulty": 5,
    }


def pes4_code_map(year: int) -> dict[str, int | None]:
    """Return harmonized `PES4` (reason did not vote) codes accounting for 2020 COVID recode."""
    if int(year) == 2020:
        return {
            "illness_disability": 4,
            "covid": 3,
            "transportation": 7,
            "registration_problem": 9,
            "hours_lines": 11,
        }
    return {
        "illness_disability": 1,
        "covid": None,
        "transportation": 6,
        "registration_problem": 8,
        "hours_lines": 10,
    }


def _to_int_arr(df: pd.DataFrame, col: str, default: int = -1) -> np.ndarray:
    if col not in df.columns:
        return np.full(len(df), default, dtype="int64")
    return pd.to_numeric(df[col], errors="coerce").fillna(default).astype("int64").to_numpy()


def _to_float_arr(df: pd.DataFrame, col: str) -> np.ndarray:
    if col not in df.columns:
        return np.full(len(df), np.nan, dtype="float64")
    return pd.to_numeric(df[col], errors="coerce").to_numpy(dtype="float64")


def _safe_div(num: np.ndarray, den: np.ndarray) -> np.ndarray:
    res = np.full(len(num), np.nan, dtype="float64")
    mask = np.isfinite(num) & np.isfinite(den) & (den > 0.0)
    res[mask] = num[mask] / den[mask]
    return res


def _raked_rate_from_raw(
    raw_rate: pd.Series,
    m_v: pd.Series,
    m_n: pd.Series,
) -> pd.Series:
    """Apply exact Hur & Achen (2013) raking multipliers to a subgroup valid-response rate."""
    p = pd.to_numeric(raw_rate, errors="coerce").to_numpy(dtype="float64")
    mv = pd.to_numeric(m_v, errors="coerce").to_numpy(dtype="float64")
    mn = pd.to_numeric(m_n, errors="coerce").to_numpy(dtype="float64")
    denom = mv * p + mn * (1.0 - p)
    res = np.full(len(p), np.nan, dtype="float64")
    valid = (
        np.isfinite(p) & np.isfinite(mv) & np.isfinite(mn) & (p >= 0.0) & (p <= 1.0) & (denom > 0.0)
    )
    res[valid] = (mv[valid] * p[valid]) / denom[valid]
    return pd.Series(res, index=raw_rate.index, dtype="float64")


def rake_cps_to_vep(
    cps_state_df: pd.DataFrame,
    vep_df: pd.DataFrame | None = None,
    *,
    vep_rate_col: str = "vep_turnout_rate",
    fallback_highest_office: bool = True,
) -> pd.DataFrame:
    """Apply Hur & Achen (2013) state-year post-stratification raking to match VEP turnout.

    Adjusts valid-response CPS voter weights by ``m_V = T_VEP / p_raw`` and non-voter weights
    by ``m_N = (1 - T_VEP) / (1 - p_raw)`` for each ``(Year, State_Abbr)`` present in
    ``vep_df``. When ``vep_rate_col`` is null (e.g. CT, MS, TX in UF Election Lab 2008 where
    ``total_ballots_counted`` is unavailable) and ``fallback_highest_office=True``, falls back
    to ``highest_office_votes / vep`` when both columns are present. Preserves total state
    weight while eliminating aggregate non-response and social-desirability overreporting
    bias, and propagates the exact multipliers to disability overall and all 6 disability
    subtype turnout rates.
    """
    if cps_state_df.empty:
        return apply_arrow_schema(pd.DataFrame(), CPS_STATE_SCHEMA)

    out = cps_state_df.copy()
    if vep_df is not None and not vep_df.empty:
        for req in ("Year", "State_Abbr", vep_rate_col):
            if req not in vep_df.columns:
                raise ValueError(f"vep_df missing required column {req!r} for Hur-Achen raking.")
        take_cols = ["Year", "State_Abbr", vep_rate_col]
        if (
            fallback_highest_office
            and "highest_office_votes" in vep_df.columns
            and "vep" in vep_df.columns
        ):
            take_cols.extend(["highest_office_votes", "vep"])
        bench = vep_df.loc[:, take_cols].copy()
        bench["Year"] = pd.to_numeric(bench["Year"], errors="coerce").astype("Int64")
        bench["State_Abbr"] = normalize_state_abbr(bench["State_Abbr"])
        bench["_vep_rate"] = pd.to_numeric(bench[vep_rate_col], errors="coerce").astype("float64")
        # Accept percentage-scaled VEP rates (e.g. 64.2 -> 0.642) defensively.
        pct_mask = bench["_vep_rate"] > 1.5
        bench.loc[pct_mask, "_vep_rate"] = bench.loc[pct_mask, "_vep_rate"] / 100.0
        if (
            fallback_highest_office
            and "highest_office_votes" in bench.columns
            and "vep" in bench.columns
        ):
            ho = pd.to_numeric(bench["highest_office_votes"], errors="coerce").astype("float64")
            vp = pd.to_numeric(bench["vep"], errors="coerce").astype("float64")
            ho_rate = ho / vp.where(vp > 0.0)
            bench["_vep_rate"] = bench["_vep_rate"].where(bench["_vep_rate"].notna(), ho_rate)
        bench = bench.dropna(subset=["Year", "State_Abbr"]).drop_duplicates(
            subset=["Year", "State_Abbr"], keep="last"
        )
        key_lookup = bench.set_index(["Year", "State_Abbr"])["_vep_rate"]
        out_years = pd.to_numeric(out["Year"], errors="coerce").astype("Int64")
        out_states = normalize_state_abbr(out["State_Abbr"])
        idx = pd.MultiIndex.from_arrays([out_years, out_states])
        out["vep_turnout_rate"] = idx.map(key_lookup).to_numpy(dtype="float64")
    elif "vep_turnout_rate" not in out.columns:
        out["vep_turnout_rate"] = np.nan

    p_raw = pd.to_numeric(out["raw_turnout_valid_resp"], errors="coerce").to_numpy(dtype="float64")
    t_vep = pd.to_numeric(out["vep_turnout_rate"], errors="coerce").to_numpy(dtype="float64")

    valid = (
        np.isfinite(p_raw)
        & np.isfinite(t_vep)
        & (p_raw > 0.0)
        & (p_raw < 1.0)
        & (t_vep > 0.0)
        & (t_vep < 1.0)
    )
    m_v = np.full(len(out), np.nan, dtype="float64")
    m_n = np.full(len(out), np.nan, dtype="float64")
    m_v[valid] = t_vep[valid] / p_raw[valid]
    m_n[valid] = (1.0 - t_vep[valid]) / (1.0 - p_raw[valid])

    out["raking_voter_factor"] = m_v
    out["raking_nonvoter_factor"] = m_n
    mv_s = pd.Series(m_v, index=out.index, dtype="float64")
    mn_s = pd.Series(m_n, index=out.index, dtype="float64")

    out["raked_turnout_rate"] = _raked_rate_from_raw(out["raw_turnout_valid_resp"], mv_s, mn_s)
    out["turnout_overreport_gap"] = pd.to_numeric(
        out["raw_turnout_valid_resp"], errors="coerce"
    ) - pd.to_numeric(out["vep_turnout_rate"], errors="coerce")

    out["raked_disability_turnout_rate"] = _raked_rate_from_raw(
        out["raw_disability_turnout_rate"], mv_s, mn_s
    )
    out["raked_nondisability_turnout_rate"] = _raked_rate_from_raw(
        out["raw_nondisability_turnout_rate"], mv_s, mn_s
    )
    out["raked_disability_turnout_gap"] = (
        out["raked_disability_turnout_rate"] - out["raked_nondisability_turnout_rate"]
    )

    for domain, _ in DISABILITY_DOMAIN_MAP:
        out[f"raked_{domain}_turnout_rate"] = _raked_rate_from_raw(
            out[f"raw_{domain}_turnout_rate"], mv_s, mn_s
        )

    return apply_arrow_schema(out, CPS_STATE_SCHEMA)


def _extract_geo_columns(raw_df: pd.DataFrame, *, year: int) -> tuple[pd.Series, pd.Series]:
    """Extract normalized `State_Abbr` and optional 5-digit `county_fips_2022` from CPS rows."""
    state_var, county_var = cps_geo_variables(year)
    if state_var in raw_df.columns:
        raw_state = raw_df[state_var]
    elif "state" in raw_df.columns:
        raw_state = raw_df["state"]
    else:
        raise ValueError(
            f"CPS {year} DataFrame missing expected state variable {state_var!r} (or 'state')."
        )

    state_2 = (
        raw_state.astype("string").str.strip().str.replace(r"\.0$", "", regex=True).str.zfill(2)
    )
    state_abbr = normalize_state_abbr(state_2.map(STATE_FIPS_TO_ABBR))

    if county_var in raw_df.columns:
        county_raw = (
            raw_df[county_var]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
            .str.zfill(3)
        )
        # CPS codes unidentified counties as "0" / "000".
        identified = county_raw.notna() & (county_raw != "000") & county_raw.str.match(r"^\d{3}$")
        combined = pd.Series(
            [
                f"{st}{co}" if ok and st is not None and not pd.isna(st) else None
                for st, co, ok in zip(
                    state_2.tolist(), county_raw.tolist(), identified.tolist(), strict=True
                )
            ],
            index=raw_df.index,
            dtype="string",
        )
        county_fips = normalize_county_fips(combined)
    else:
        county_fips = pd.Series(
            [None] * len(raw_df), index=raw_df.index, dtype=pd.ArrowDtype(pa.string())
        )
    return state_abbr, county_fips


def aggregate_cps_microdata(
    raw_df: pd.DataFrame,
    *,
    year: int,
    vep_df: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Aggregate one cycle's raw CPS Voting rows into `(state_df, county_df)` aggregates.

    Filters strictly to adult U.S. citizens (`PRTAGE >= 18` & `PRCITSHP in {1, 2, 3, 4}` with
    positive `PWSSWGT`) and drops all respondent-level microdata immediately.
    """
    yr = int(year)
    if raw_df.empty:
        return (
            apply_arrow_schema(pd.DataFrame(), CPS_STATE_SCHEMA),
            apply_arrow_schema(pd.DataFrame(), CPS_COUNTY_SCHEMA),
        )

    state_abbr, county_fips = _extract_geo_columns(raw_df, year=yr)
    w_all = _to_float_arr(raw_df, "PWSSWGT")
    age = _to_int_arr(raw_df, "PRTAGE", default=-1)
    cit = _to_int_arr(raw_df, "PRCITSHP", default=-1)

    cvap_mask = (
        state_abbr.notna().to_numpy(dtype=bool)
        & np.isfinite(w_all)
        & (w_all > 0.0)
        & (age >= 18)
        & np.isin(cit, [1, 2, 3, 4])
    )
    if not np.any(cvap_mask):
        return (
            apply_arrow_schema(pd.DataFrame(), CPS_STATE_SCHEMA),
            apply_arrow_schema(pd.DataFrame(), CPS_COUNTY_SCHEMA),
        )

    work = raw_df.loc[cvap_mask].reset_index(drop=True)
    st_arr = state_abbr.loc[cvap_mask].reset_index(drop=True)
    co_arr = county_fips.loc[cvap_mask].reset_index(drop=True)
    w = w_all[cvap_mask]

    pes1 = _to_int_arr(work, "PES1")
    pes2 = _to_int_arr(work, "PES2")
    pes3 = _to_int_arr(work, "PES3")
    pes4 = _to_int_arr(work, "PES4")
    pes5 = _to_int_arr(work, "PES5")
    pes6 = _to_int_arr(work, "PES6")

    has_dis = cps_disability_available(yr) and ("PRDISFLG" in work.columns)
    prdisflg = _to_int_arr(work, "PRDISFLG") if has_dis else np.full(len(work), -1, dtype="int64")

    voted = pes1 == 1
    did_not_vote = pes1 == 2
    valid_turnout = voted | did_not_vote
    nonresp_turnout = ~valid_turnout

    # Registered: either voted (PES1==1) or explicitly answered PES2==1.
    registered = voted | (pes2 == 1)
    not_registered = did_not_vote & (pes2 == 2)
    valid_reg = registered | not_registered

    # Voting mode (PES5: 1=in person, 2=by mail; PES6: 1=election day, 2=before election day)
    mode_mail = voted & (pes5 == 2)
    mode_ed = voted & (pes5 == 1) & (pes6 == 1)
    mode_early_ip = voted & (pes5 == 1) & (pes6 == 2)
    mode_valid = mode_mail | mode_ed | mode_early_ip

    # Harmonized PES4 (reason did not vote, among valid positive codes) & PES3 (reason not reg)
    p4_codes = pes4_code_map(yr)
    p3_codes = pes3_code_map(yr)
    pes4_valid = pes4 > 0
    pes3_valid = pes3 > 0

    dis_yes = prdisflg == 1
    dis_no = prdisflg == 2
    dis_valid = dis_yes | dis_no

    agg_dict: dict[str, Any] = {
        "State_Abbr": st_arr,
        "unweighted_cvap_n": np.ones(len(work), dtype="int64"),
        "weighted_cvap_n": w,
        "weight_sq_sum": w * w,
        "valid_turnout_resp_n": valid_turnout.astype("int64"),
        "weighted_nonresp": np.where(nonresp_turnout, w, 0.0),
        "weighted_voters": np.where(voted, w, 0.0),
        "weighted_nonvoters": np.where(did_not_vote, w, 0.0),
        "weighted_reg_yes": np.where(registered, w, 0.0),
        "weighted_reg_valid": np.where(valid_reg, w, 0.0),
        "w_mode_valid": np.where(mode_valid, w, 0.0),
        "w_mode_ed": np.where(mode_ed, w, 0.0),
        "w_mode_early_ip": np.where(mode_early_ip, w, 0.0),
        "w_mode_mail": np.where(mode_mail, w, 0.0),
        "w_dis_valid": np.where(dis_valid, w, 0.0),
        "w_dis_yes": np.where(dis_yes, w, 0.0),
        "dis_unweighted_n": dis_yes.astype("int64"),
        "w_dis_voters": np.where(dis_yes & voted, w, 0.0),
        "w_dis_nonvoters": np.where(dis_yes & did_not_vote, w, 0.0),
        "w_nondis_voters": np.where(dis_no & voted, w, 0.0),
        "w_nondis_nonvoters": np.where(dis_no & did_not_vote, w, 0.0),
        "w_dis_mode_valid": np.where(dis_yes & mode_valid, w, 0.0),
        "w_dis_mode_mail": np.where(dis_yes & mode_mail, w, 0.0),
        "w_nondis_mode_valid": np.where(dis_no & mode_valid, w, 0.0),
        "w_nondis_mode_mail": np.where(dis_no & mode_mail, w, 0.0),
        "w_pes4_valid": np.where(pes4_valid, w, 0.0),
        "w_pes4_illness": np.where(pes4 == p4_codes["illness_disability"], w, 0.0),
        "w_pes4_covid": (
            np.where(pes4 == p4_codes["covid"], w, 0.0)
            if p4_codes["covid"] is not None
            else np.zeros(len(work), dtype="float64")
        ),
        "w_pes4_reg": np.where(pes4 == p4_codes["registration_problem"], w, 0.0),
        "w_pes4_trans": np.where(pes4 == p4_codes["transportation"], w, 0.0),
        "w_pes4_hours": np.where(pes4 == p4_codes["hours_lines"], w, 0.0),
        "w_pes3_valid": np.where(pes3_valid, w, 0.0),
        "w_pes3_illness": np.where(pes3 == p3_codes["illness_disability"], w, 0.0),
        "w_pes3_english": np.where(pes3 == p3_codes["english_difficulty"], w, 0.0),
        "w_pes3_covid": (
            np.where(pes3 == p3_codes["covid"], w, 0.0)
            if p3_codes["covid"] is not None
            else np.zeros(len(work), dtype="float64")
        ),
    }

    for domain, col_code in DISABILITY_DOMAIN_MAP:
        dom_arr = _to_int_arr(work, col_code) if has_dis else np.full(len(work), -1, dtype="int64")
        dom_yes = dom_arr == 1
        agg_dict[f"w_{domain}_voters"] = np.where(dom_yes & voted, w, 0.0)
        agg_dict[f"w_{domain}_nonvoters"] = np.where(dom_yes & did_not_vote, w, 0.0)

    summed = (
        pd.DataFrame(agg_dict)
        .groupby("State_Abbr", as_index=False, sort=True)
        .sum(numeric_only=True)
    )

    n_states = len(summed)
    vintage = "STATE_COUNTY_2024" if yr >= GEO_RENAME_YEAR else "GESTFIPS_GTCO_PRE2024"
    covid_flag = yr == 2020

    w_cvap = summed["weighted_cvap_n"].to_numpy(dtype="float64")
    w_sq = summed["weight_sq_sum"].to_numpy(dtype="float64")
    eff_n = _safe_div(w_cvap * w_cvap, w_sq)

    w_v = summed["weighted_voters"].to_numpy(dtype="float64")
    w_nv = summed["weighted_nonvoters"].to_numpy(dtype="float64")
    w_valid_t = w_v + w_nv

    raw_dis_rate = (
        _safe_div(
            summed["w_dis_voters"].to_numpy(dtype="float64"),
            summed["w_dis_voters"].to_numpy(dtype="float64")
            + summed["w_dis_nonvoters"].to_numpy(dtype="float64"),
        )
        if has_dis
        else np.full(n_states, np.nan, dtype="float64")
    )
    raw_nondis_rate = (
        _safe_div(
            summed["w_nondis_voters"].to_numpy(dtype="float64"),
            summed["w_nondis_voters"].to_numpy(dtype="float64")
            + summed["w_nondis_nonvoters"].to_numpy(dtype="float64"),
        )
        if has_dis
        else np.full(n_states, np.nan, dtype="float64")
    )

    state_data: dict[str, Any] = {
        "Year": np.full(n_states, yr, dtype="int64"),
        "State_Abbr": summed["State_Abbr"],
        "geo_schema_vintage": np.full(n_states, vintage, dtype=object),
        "disability_module_available": np.full(n_states, has_dis, dtype=bool),
        "covid_recode_2020": np.full(n_states, covid_flag, dtype=bool),
        "unweighted_cvap_n": summed["unweighted_cvap_n"],
        "weighted_cvap_n": w_cvap,
        "effective_n": eff_n,
        "valid_turnout_resp_n": summed["valid_turnout_resp_n"],
        "cps_nonresponse_share": _safe_div(
            summed["weighted_nonresp"].to_numpy(dtype="float64"), w_cvap
        ),
        "weighted_voters": w_v,
        "weighted_nonvoters": w_nv,
        "raw_turnout_census_coded": _safe_div(w_v, w_cvap),
        "raw_turnout_valid_resp": _safe_div(w_v, w_valid_t),
        "raw_registration_valid_resp": _safe_div(
            summed["weighted_reg_yes"].to_numpy(dtype="float64"),
            summed["weighted_reg_valid"].to_numpy(dtype="float64"),
        ),
        "vep_turnout_rate": np.full(n_states, np.nan, dtype="float64"),
        "raking_voter_factor": np.full(n_states, np.nan, dtype="float64"),
        "raking_nonvoter_factor": np.full(n_states, np.nan, dtype="float64"),
        "raked_turnout_rate": np.full(n_states, np.nan, dtype="float64"),
        "turnout_overreport_gap": np.full(n_states, np.nan, dtype="float64"),
        "vote_in_person_ed_share": _safe_div(
            summed["w_mode_ed"].to_numpy(dtype="float64"),
            summed["w_mode_valid"].to_numpy(dtype="float64"),
        ),
        "vote_early_in_person_share": _safe_div(
            summed["w_mode_early_ip"].to_numpy(dtype="float64"),
            summed["w_mode_valid"].to_numpy(dtype="float64"),
        ),
        "vote_mail_share": _safe_div(
            summed["w_mode_mail"].to_numpy(dtype="float64"),
            summed["w_mode_valid"].to_numpy(dtype="float64"),
        ),
        "disability_cvap_share": (
            _safe_div(
                summed["w_dis_yes"].to_numpy(dtype="float64"),
                summed["w_dis_valid"].to_numpy(dtype="float64"),
            )
            if has_dis
            else np.full(n_states, np.nan, dtype="float64")
        ),
        "disability_unweighted_n": (
            summed["dis_unweighted_n"] if has_dis else pd.Series([pd.NA] * n_states, dtype="Int64")
        ),
        "disability_weighted_voters": (
            summed["w_dis_voters"] if has_dis else np.full(n_states, np.nan, dtype="float64")
        ),
        "disability_weighted_nonvoters": (
            summed["w_dis_nonvoters"] if has_dis else np.full(n_states, np.nan, dtype="float64")
        ),
        "nondisability_weighted_voters": (
            summed["w_nondis_voters"] if has_dis else np.full(n_states, np.nan, dtype="float64")
        ),
        "nondisability_weighted_nonvoters": (
            summed["w_nondis_nonvoters"] if has_dis else np.full(n_states, np.nan, dtype="float64")
        ),
        "raw_disability_turnout_rate": raw_dis_rate,
        "raw_nondisability_turnout_rate": raw_nondis_rate,
        "raw_disability_turnout_gap": raw_dis_rate - raw_nondis_rate,
        "raked_disability_turnout_rate": np.full(n_states, np.nan, dtype="float64"),
        "raked_nondisability_turnout_rate": np.full(n_states, np.nan, dtype="float64"),
        "raked_disability_turnout_gap": np.full(n_states, np.nan, dtype="float64"),
        "disability_mail_share": (
            _safe_div(
                summed["w_dis_mode_mail"].to_numpy(dtype="float64"),
                summed["w_dis_mode_valid"].to_numpy(dtype="float64"),
            )
            if has_dis
            else np.full(n_states, np.nan, dtype="float64")
        ),
        "nondisability_mail_share": (
            _safe_div(
                summed["w_nondis_mode_mail"].to_numpy(dtype="float64"),
                summed["w_nondis_mode_valid"].to_numpy(dtype="float64"),
            )
            if has_dis
            else np.full(n_states, np.nan, dtype="float64")
        ),
        "nonvote_illness_disability_share": _safe_div(
            summed["w_pes4_illness"].to_numpy(dtype="float64"),
            summed["w_pes4_valid"].to_numpy(dtype="float64"),
        ),
        "nonvote_covid_share": (
            _safe_div(
                summed["w_pes4_covid"].to_numpy(dtype="float64"),
                summed["w_pes4_valid"].to_numpy(dtype="float64"),
            )
            if covid_flag
            else np.full(n_states, np.nan, dtype="float64")
        ),
        "nonvote_registration_problem_share": _safe_div(
            summed["w_pes4_reg"].to_numpy(dtype="float64"),
            summed["w_pes4_valid"].to_numpy(dtype="float64"),
        ),
        "nonvote_transportation_share": _safe_div(
            summed["w_pes4_trans"].to_numpy(dtype="float64"),
            summed["w_pes4_valid"].to_numpy(dtype="float64"),
        ),
        "nonvote_hours_lines_share": _safe_div(
            summed["w_pes4_hours"].to_numpy(dtype="float64"),
            summed["w_pes4_valid"].to_numpy(dtype="float64"),
        ),
        "nonreg_illness_disability_share": _safe_div(
            summed["w_pes3_illness"].to_numpy(dtype="float64"),
            summed["w_pes3_valid"].to_numpy(dtype="float64"),
        ),
        "nonreg_english_difficulty_share": _safe_div(
            summed["w_pes3_english"].to_numpy(dtype="float64"),
            summed["w_pes3_valid"].to_numpy(dtype="float64"),
        ),
        "nonreg_covid_share": (
            _safe_div(
                summed["w_pes3_covid"].to_numpy(dtype="float64"),
                summed["w_pes3_valid"].to_numpy(dtype="float64"),
            )
            if covid_flag
            else np.full(n_states, np.nan, dtype="float64")
        ),
    }

    for domain, _ in DISABILITY_DOMAIN_MAP:
        dv = summed[f"w_{domain}_voters"].to_numpy(dtype="float64")
        dnv = summed[f"w_{domain}_nonvoters"].to_numpy(dtype="float64")
        state_data[f"raw_{domain}_turnout_rate"] = (
            _safe_div(dv, dv + dnv) if has_dis else np.full(n_states, np.nan, dtype="float64")
        )
        state_data[f"raked_{domain}_turnout_rate"] = np.full(n_states, np.nan, dtype="float64")

    state_df = apply_arrow_schema(pd.DataFrame(state_data), CPS_STATE_SCHEMA)
    if vep_df is not None:
        state_df = rake_cps_to_vep(state_df, vep_df=vep_df)

    # Identified-county subset aggregation (where GTCO/COUNTY != 000).
    co_mask = co_arr.notna().to_numpy(dtype=bool)
    if np.any(co_mask):
        co_agg = pd.DataFrame(
            {
                "State_Abbr": st_arr.loc[co_mask].to_numpy(),
                "county_fips_2022": co_arr.loc[co_mask].to_numpy(),
                "unweighted_cvap_n": np.ones(int(np.sum(co_mask)), dtype="int64"),
                "weighted_cvap_n": w[co_mask],
                "weight_sq_sum": (w * w)[co_mask],
                "w_v": np.where(voted[co_mask], w[co_mask], 0.0),
                "w_nv": np.where(did_not_vote[co_mask], w[co_mask], 0.0),
                "w_mode_valid": np.where(mode_valid[co_mask], w[co_mask], 0.0),
                "w_mode_mail": np.where(mode_mail[co_mask], w[co_mask], 0.0),
                "w_dis_valid": np.where(dis_valid[co_mask], w[co_mask], 0.0),
                "w_dis_yes": np.where(dis_yes[co_mask], w[co_mask], 0.0),
                "w_dis_v": np.where((dis_yes & voted)[co_mask], w[co_mask], 0.0),
                "w_dis_nv": np.where((dis_yes & did_not_vote)[co_mask], w[co_mask], 0.0),
                "w_nondis_v": np.where((dis_no & voted)[co_mask], w[co_mask], 0.0),
                "w_nondis_nv": np.where((dis_no & did_not_vote)[co_mask], w[co_mask], 0.0),
            }
        )
        csum = co_agg.groupby(["State_Abbr", "county_fips_2022"], as_index=False, sort=True).sum(
            numeric_only=True
        )
        n_co = len(csum)
        cw = csum["weighted_cvap_n"].to_numpy(dtype="float64")
        c_dis = (
            _safe_div(
                csum["w_dis_v"].to_numpy(dtype="float64"),
                csum["w_dis_v"].to_numpy(dtype="float64")
                + csum["w_dis_nv"].to_numpy(dtype="float64"),
            )
            if has_dis
            else np.full(n_co, np.nan, dtype="float64")
        )
        c_nondis = (
            _safe_div(
                csum["w_nondis_v"].to_numpy(dtype="float64"),
                csum["w_nondis_v"].to_numpy(dtype="float64")
                + csum["w_nondis_nv"].to_numpy(dtype="float64"),
            )
            if has_dis
            else np.full(n_co, np.nan, dtype="float64")
        )
        county_df = apply_arrow_schema(
            pd.DataFrame(
                {
                    "Year": np.full(n_co, yr, dtype="int64"),
                    "State_Abbr": csum["State_Abbr"],
                    "county_fips_2022": csum["county_fips_2022"],
                    "geo_schema_vintage": np.full(n_co, vintage, dtype=object),
                    "disability_module_available": np.full(n_co, has_dis, dtype=bool),
                    "covid_recode_2020": np.full(n_co, covid_flag, dtype=bool),
                    "unweighted_cvap_n": csum["unweighted_cvap_n"],
                    "weighted_cvap_n": cw,
                    "effective_n": _safe_div(cw * cw, csum["weight_sq_sum"].to_numpy("float64")),
                    "raw_turnout_valid_resp": _safe_div(
                        csum["w_v"].to_numpy(dtype="float64"),
                        csum["w_v"].to_numpy(dtype="float64")
                        + csum["w_nv"].to_numpy(dtype="float64"),
                    ),
                    "vote_mail_share": _safe_div(
                        csum["w_mode_mail"].to_numpy(dtype="float64"),
                        csum["w_mode_valid"].to_numpy(dtype="float64"),
                    ),
                    "disability_cvap_share": (
                        _safe_div(
                            csum["w_dis_yes"].to_numpy(dtype="float64"),
                            csum["w_dis_valid"].to_numpy(dtype="float64"),
                        )
                        if has_dis
                        else np.full(n_co, np.nan, dtype="float64")
                    ),
                    "raw_disability_turnout_rate": c_dis,
                    "raw_nondisability_turnout_rate": c_nondis,
                    "raw_disability_turnout_gap": c_dis - c_nondis,
                }
            ),
            CPS_COUNTY_SCHEMA,
        )
    else:
        county_df = apply_arrow_schema(pd.DataFrame(), CPS_COUNTY_SCHEMA)

    return state_df, county_df


def fetch_cps_voting_year(
    year: int,
    *,
    api_key: str | None = None,
    env_file: Path | None = None,
    state_fips: str = "*",
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> tuple[pd.DataFrame, str, str]:
    """Fetch one cycle's raw CPS Voting microdata via Census API (in-memory only).

    Returns ``(raw_df, sanitized_url, raw_sha256)``.
    """
    yr = int(year)
    key = (
        api_key.strip()
        if isinstance(api_key, str) and api_key.strip()
        else load_env_key(CENSUS_API_ENV_VAR, required=True, env_file=env_file)
    )
    assert key is not None

    base_url = build_cps_voting_url(yr)
    req_vars = cps_variables_for_year(yr)
    params = {
        "get": ",".join(req_vars),
        "for": f"state:{state_fips}",
        "key": key,
    }
    safe_url = strip_secret_query_params(
        f"{base_url}?{parse.urlencode({k: v for k, v in params.items() if k != 'key'})}"
    )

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

    try:
        logger.info(
            f"Fetching Census CPS Voting {yr} ({len(req_vars)} vars, geo={cps_geo_variables(yr)}, "
            f"disability={cps_disability_available(yr)}, state={state_fips})"
        )
        try:
            resp = active_client.get(base_url, params=params, timeout=timeout)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"Census CPS Voting {yr} request failed ({safe_url}): "
                f"{sanitize_secret_text(str(exc))}"
            ) from None

        body = resp.content
        ctype = resp.headers.get("content-type", "").lower()
        if "html" in ctype or body.lstrip().lower().startswith((b"<html", b"<!doctype html")):
            raise ValueError(f"Census CPS Voting {yr} returned HTML/WAF payload for {safe_url}.")

        payload = resp.json()
        if not isinstance(payload, list) or len(payload) < 2 or not isinstance(payload[0], list):
            raise ValueError(f"Unexpected Census CPS Voting {yr} JSON shape.")
        header = [str(c) for c in payload[0]]
        raw_df = pd.DataFrame(payload[1:], columns=header)
        return raw_df, safe_url, sha256(body).hexdigest()
    finally:
        if own_client:
            active_client.close()


def run_cps_disability(
    data_dir: Path | None = None,
    *,
    years: Sequence[int] = DEFAULT_CPS_YEARS,
    api_key: str | None = None,
    env_file: Path | None = None,
    vep_df: pd.DataFrame | None = None,
    vep_parquet_path: Path | None = None,
    state_fips: str = "*",
    include_county: bool = True,
    out_dir: Path | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> dict[str, Path]:
    """Fetch, aggregate, optionally Hur-Achen rake, and write CPS Voting 2008-2024 Parquets."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    bench_df = vep_df
    if bench_df is None and vep_parquet_path is not None and Path(vep_parquet_path).is_file():
        bench_df = pd.read_parquet(Path(vep_parquet_path))

    state_frames: list[pd.DataFrame] = []
    county_frames: list[pd.DataFrame] = []
    source_urls: list[str] = []
    raw_hashes: dict[str, str] = {}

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

    try:
        for yr in sorted(int(y) for y in years):
            raw_df, safe_url, raw_sha = fetch_cps_voting_year(
                yr,
                api_key=api_key,
                env_file=env_file,
                state_fips=state_fips,
                client=active_client,
                timeout=timeout,
            )
            source_urls.append(strip_secret_query_params(safe_url))
            raw_hashes[f"cps_voting_{yr}"] = raw_sha
            st_df, co_df = aggregate_cps_microdata(raw_df, year=yr, vep_df=bench_df)
            state_frames.append(st_df)
            if include_county and not co_df.empty:
                county_frames.append(co_df)
    finally:
        if own_client:
            active_client.close()

    all_state = (
        pd.concat(state_frames, ignore_index=True)
        .sort_values(["Year", "State_Abbr"], kind="mergesort")
        .reset_index(drop=True)
        if state_frames
        else pd.DataFrame()
    )
    all_state = apply_arrow_schema(all_state, CPS_STATE_SCHEMA)

    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    yr_list = sorted(int(y) for y in years)
    suffix = f"{yr_list[0]}_{yr_list[-1]}" if len(yr_list) > 1 else f"{yr_list[0]}"
    state_pq, state_rec = write_parquet_with_receipt(
        all_state,
        target_dir / f"cps_voting_disability_state_{suffix}.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "years": yr_list,
            "raked_to_vep": bench_df is not None,
            "raking_methodology": (
                "Hur & Achen (2013, POQ) valid-response state post-stratification raking"
            ),
            "drift_rules": [
                "2024_geo_rename_STATE_COUNTY",
                "2008_disability_module_gated",
                "2020_covid_PES3_PES4_harmonized",
            ],
        },
    )
    outputs: dict[str, Path] = {"state_parquet": state_pq, "state_receipt": state_rec}
    logger.success(f"CPS Voting state panel written: {state_pq} ({len(all_state):,} rows)")

    if include_county:
        all_county = (
            pd.concat(county_frames, ignore_index=True)
            .sort_values(["Year", "county_fips_2022"], kind="mergesort")
            .reset_index(drop=True)
            if county_frames
            else pd.DataFrame()
        )
        all_county = apply_arrow_schema(all_county, CPS_COUNTY_SCHEMA)
        co_pq, co_rec = write_parquet_with_receipt(
            all_county,
            target_dir / f"cps_voting_disability_county_{suffix}.parquet",
            source_urls=source_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_hashes,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "years": yr_list,
                "scope": "identified_counties_only",
            },
        )
        outputs["county_parquet"] = co_pq
        outputs["county_receipt"] = co_rec
        logger.success(
            f"CPS Voting identified-county panel written: {co_pq} ({len(all_county):,} rows)"
        )

    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch Census CPS Voting Supplement (2008-2024) with disability & raking."
    )
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=list(DEFAULT_CPS_YEARS),
        help="Even federal election years (default 2008..2024).",
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--out-dir", type=Path, default=None, help="Optional direct output directory override."
    )
    parser.add_argument(
        "--vep-parquet",
        type=Path,
        default=None,
        help="Optional UF Election Lab VEP Parquet for Hur & Achen (2013) raking.",
    )
    parser.add_argument(
        "--state-fips", type=str, default="*", help="Census state filter (default '*')."
    )
    parser.add_argument(
        "--no-county", action="store_true", help="Skip identified-county subset Parquet output."
    )
    parser.add_argument(
        "--env-file", type=Path, default=None, help="Optional .env file for CENSUS_API_KEY."
    )
    args = parser.parse_args(argv)
    out = run_cps_disability(
        args.data_dir,
        years=args.years,
        env_file=args.env_file,
        vep_parquet_path=args.vep_parquet,
        state_fips=args.state_fips,
        include_county=not args.no_county,
        out_dir=args.out_dir,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "CORE_CPS_VARIABLES",
    "CPS_COUNTY_SCHEMA",
    "CPS_STATE_SCHEMA",
    "CPS_VOTING_URL_TEMPLATE",
    "DATASET_SPECS",
    "DEFAULT_CPS_YEARS",
    "DISABILITY_CPS_VARIABLES",
    "DISABILITY_FIRST_YEAR",
    "ENTITY_GRAIN",
    "GEO_RENAME_YEAR",
    "aggregate_cps_microdata",
    "build_cps_voting_url",
    "cps_disability_available",
    "cps_geo_variables",
    "cps_variables_for_year",
    "fetch_cps_voting_year",
    "pes3_code_map",
    "pes4_code_map",
    "rake_cps_to_vep",
    "run_cps_disability",
    "sanitize_secret_text",
    "strip_secret_query_params",
]


if __name__ == "__main__":
    main()
