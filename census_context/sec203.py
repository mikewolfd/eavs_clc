"""Zero-key Voting Rights Act Section 203 language-coverage ingestion and 3-tier EAVS join.

Ingests the U.S. Census Bureau's VRA Section 203 public-use determination archive
(default 2021 determination, ``86 FR 69611``, ``Sec203_PUF_2021_12_01.zip``; manifest-ready
for the upcoming 2026 determination release) without requiring any API key.

Critical parsing & joining rules (verified empirically against live Census PUF + EAVS):
1. **Mandatory ``latin-1`` decoding:** ``sect203_Determined_Areas_Only.csv`` contains raw
   Latin-1 byte ``0xf1`` (``ñ`` in ``Doña Ana County``); UTF-8 decoding crashes.
2. **Exact 3-tier join onto EAVS + ``eavs_geo_bridge``:**
   - **Statewide (``LEVEL == "State"``):** Matches ``CA (06)``, ``FL (12)``, ``TX (48)`` onto
     every jurisdiction in those states (``sec203_statewide_covered = True``).
   - **County (``LEVEL == "County"``):** Non-AK counties (``ST != "02"``) match ``ST + CNTY``
     against ``geo_bridge.county_fips_2020`` with fallback to ``county_fips_2022`` (ensuring
     readiness for 2026 CT Planning Regions). Alaska's 13 covered boroughs/census areas
     (``ST == "02"``) roll up onto EAVS's statewide AK row (``sec203_ak_covered_boroughs_count``
     and ``sec203_ak_languages``).
   - **MCD (``LEVEL == "MCD"``):** Census sets ``CNTY = "000"`` on EVERY MCD row; joins MUST
     key on ``(ST, MCD)`` — NEVER ``ST + CNTY + MCD``! On modern 10-digit EAVS rows (or CT
     10-digit ``canonical_geo_id``), ``(code[:2], code[5:10])`` matches CT, MA, and RI 100%
     exactly, and 5-digit WI rows match ``("55", FIPSCode)`` 100% exactly. Municipal PLACE
     boards (``geo_resolution == "municipal_board"`` / ``PLACE_TO_COUNTY_FIPS``), synthetic ME
     townships (``23099*``), unmapped rows, and statewide/territory rows are excluded from MCD
     key extraction so PLACE codes can never collide with MCD codes. For legacy 5-digit
     truncated EAVS snapshots lacking 10-digit MA/RI COUSUB codes, a narrow normalized
     ``(ST, NAMELSAD)`` fallback (normalizing Census ``" Town city"`` to ``" TOWN"``) applies
     only when no 10-digit COUSUB code is present.
   - **Michigan 4-MCD partial-county rollup:** EAVS reports Michigan at county grain (83
     counties), whereas Section 203 covers 4 Michigan MCDs (Clyde twp, Covert twp, Fennville
     city, Hamtramck city). ``MI_SEC203_MCD_TO_COUNTY`` maps those 4 MCDs onto Allegan
     (``26005``), Van Buren (``26159``), and Wayne (``26163``) counties with
     ``sec203_partial_county_mcd = True``.
3. **Unified ``sec203_coverage_level`` precedence:**
   ``"statewide"`` > ``"county"`` > ``"mcd"`` > ``"partial_county_mcd"`` >
   ``"statewide_ak_boroughs"`` > ``"none"``. In statewide-covered states (CA, FL, TX), counties
   that also carry county-specific language determinations (e.g., Los Angeles County, Harris
   County, Miami-Dade County) receive ``sec203_coverage_level = "statewide"`` alongside BOTH
   ``sec203_statewide_covered = True`` and ``sec203_county_covered = True``, with
   ``sec203_languages`` containing the deduplicated sorted union of all statewide and county
   languages.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import io
from pathlib import Path
import re
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from census_context.config import (
    CENSUS_CONTEXT_RAW_DIR,
    MANIFEST_PATH,
    SEC203_PARQUET_PATH,
    download_manifest_asset,
)
from eavs.fips import (
    PLACE_TO_COUNTY_FIPS,
    STATE_ABBR_TO_FIPS,
    SYNTHETIC_COUNTY_PREFIXES,
    normalize_fips_series,
)
from eavs.geo_bridge import align_eavs_geo_bridge
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, find_zip_member, write_parquet_atomic

DEFAULT_DETERMINATION_YEAR: int = 2021
DEFAULT_MEMBER_CSV: str = "sect203_Determined_Areas_Only.csv"
DEFAULT_ENCODING: str = "latin-1"

# Empirically verified against Sec203_PUF_2021_12_01.zip & 86 FR 69611 (2021-12-08).
MI_SEC203_MCD_TO_COUNTY: dict[tuple[str, str], str] = {
    ("26", "16720"): "26005",  # Clyde township -> Allegan County, MI (Hispanic)
    ("26", "18560"): "26159",  # Covert township -> Van Buren County, MI (Hispanic)
    ("26", "27740"): "26005",  # Fennville city -> Allegan County, MI (Hispanic)
    ("26", "36280"): "26163",  # Hamtramck city -> Wayne County, MI (Bangladeshi)
}

# Massachusetts towns that adopted city-charter forms of government received new
# Census COUSUB/MCD codes (emitted in VRA §203), while EAC EAVS v2.0 retains
# their legacy town 10-digit FIPSCode:
#   - Randolph Town:    EAVS 2502155955 -> Census ("25", "56000") Randolph Town city
#   - Southbridge Town: EAVS 2502763270 -> Census ("25", "63345") Southbridge Town city
EAVS_TO_CENSUS_MCD_ALIASES: dict[tuple[str, str], tuple[str, str]] = {
    ("25", "55955"): ("25", "56000"),
    ("25", "63270"): ("25", "63345"),
}

REQUIRED_SEC203_COLUMNS: tuple[str, ...] = (
    "SUMLVL",
    "LEVEL",
    "S203_GEOID",
    "ST",
    "CNTY",
    "MCD",
    "NAMELSAD",
    "LANGUAGE",
    "VACIT",
    "VACLEP",
    "LEPPCT",
    "FLAG_COV",
)

SEC203_COVERAGE_LEVELS: frozenset[str] = frozenset(
    {
        "statewide",
        "county",
        "mcd",
        "partial_county_mcd",
        "statewide_ak_boroughs",
        "none",
    }
)

_NON_MCD_GEO_RESOLUTIONS: frozenset[str] = frozenset(
    {"municipal_board", "unmapped", "statewide", "territory_statewide"}
)

# Core EAVS + geo_bridge identification columns retained by default when
# `join_sec203_to_eavs(..., include_all_eavs_cols=False)` builds a slim join table
# (matching `openfema_pre_election_2024.parquet` hygiene: <=19 columns instead of 600+).
_SLIM_EAVS_ID_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Abbr",
    "FIPSCode",
    "Jurisdiction_Name",
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
)

_SEC203_OUTPUT_COLS: tuple[str, ...] = (
    "sec203_covered",
    "sec203_coverage_level",
    "sec203_languages",
    "sec203_partial_county_mcd",
    "sec203_partial_county_mcds",
    "sec203_statewide_covered",
    "sec203_statewide_languages",
    "sec203_county_covered",
    "sec203_ak_covered_boroughs_count",
    "sec203_ak_languages",
)

_SEC203_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("SUMLVL", pa.string()),
    ("LEVEL", pa.string()),
    ("S203_GEOID", pa.string()),
    ("ST", pa.string()),
    ("CNTY", pa.string()),
    ("MCD", pa.string()),
    ("NAMELSAD", pa.string()),
    ("LANGUAGE", pa.string()),
    ("VACIT", pa.int64()),
    ("VACLEP", pa.int64()),
    ("LEPPCT", pa.float64()),
    ("FLAG_COV", pa.string()),
    ("determination_year", pa.int64()),
)

_WHITESPACE_RE = re.compile(r"\s+")


def _manifest_key_for_year(determination_year: int) -> str:
    if isinstance(determination_year, bool):
        raise ValueError(f"determination_year must be an integer, got bool {determination_year!r}.")
    return f"vra_sec203_{int(determination_year)}"


def _normalize_mcd_name_fallback(name: object) -> str | None:
    """Normalize municipality name ONLY for legacy 5-digit MA/RI/CT rows lacking 10-digit FIPS."""
    if name is None or pd.isna(name):
        return None
    text = _WHITESPACE_RE.sub(" ", str(name).strip().upper())
    if not text:
        return None
    if text.endswith(" TOWN CITY"):
        text = text[:-5]
    return text


def _join_sorted_unique(values: Sequence[str]) -> str | None:
    cleaned = sorted({v.strip() for v in values if v and v.strip()})
    return "; ".join(cleaned) if cleaned else None


def _covered_flag_mask(series: pd.Series) -> pd.Series:
    """Return boolean mask matching FLAG_COV == 1 across string ('1'), int (1), or float (1.0)."""
    return pd.to_numeric(series, errors="coerce").eq(1).fillna(False)


def download_sec203_zip(
    *,
    determination_year: int = DEFAULT_DETERMINATION_YEAR,
    manifest_key: str | None = None,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> Path:
    """Download and SHA-256-verify the pinned Census VRA Section 203 determination ZIP."""
    key = manifest_key or _manifest_key_for_year(determination_year)
    label = (
        f"Census VRA Sec203 ({key})"
        if manifest_key
        else f"Census VRA Sec203 {int(determination_year)}"
    )
    dest, _entry = download_manifest_asset(
        manifest_key=key,
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        key_prefix="vra_sec203_",
        label=label,
        transport=transport,
        offline=offline,
    )
    return dest


def parse_sec203_zip(
    zip_path: Path,
    *,
    member_csv: str = DEFAULT_MEMBER_CSV,
    encoding: str = DEFAULT_ENCODING,
    determination_year: int = DEFAULT_DETERMINATION_YEAR,
) -> pd.DataFrame:
    """Parse `sect203_Determined_Areas_Only.csv` from a Census Section 203 ZIP (`latin-1`)."""
    zpath = Path(zip_path)
    with zipfile.ZipFile(zpath, "r") as zf:
        member = find_zip_member(zf, basename=member_csv, description=str(zpath))
        raw_bytes = zf.read(member)

    raw_text = raw_bytes.decode(encoding)
    raw_df = pd.read_csv(io.StringIO(raw_text), dtype=str, keep_default_na=True)
    missing = [col for col in REQUIRED_SEC203_COLUMNS if col not in raw_df.columns]
    if missing:
        raise ValueError(f"Section 203 CSV {member!r} missing required column(s): {missing}")

    df = raw_df.loc[:, list(REQUIRED_SEC203_COLUMNS)].copy()
    for col in ("SUMLVL", "LEVEL", "S203_GEOID", "ST", "CNTY", "MCD", "NAMELSAD", "LANGUAGE"):
        df[col] = df[col].astype("string").str.strip()

    covered = df.loc[_covered_flag_mask(df["FLAG_COV"])].copy()
    if covered.empty:
        return apply_arrow_schema(pd.DataFrame(), _SEC203_SCHEMA)

    covered["FLAG_COV"] = "1"
    covered["ST"] = covered["ST"].str.zfill(2)
    covered["CNTY"] = covered["CNTY"].fillna("000").str.zfill(3)
    covered["MCD"] = covered["MCD"].fillna("00000").str.zfill(5)

    for int_col in ("VACIT", "VACLEP"):
        covered[int_col] = pd.to_numeric(covered[int_col], errors="coerce").round()
    covered["LEPPCT"] = pd.to_numeric(covered["LEPPCT"], errors="coerce")
    covered["determination_year"] = int(determination_year)

    covered = apply_arrow_schema(covered, _SEC203_SCHEMA)
    covered = covered.sort_values(
        ["LEVEL", "ST", "CNTY", "MCD", "LANGUAGE"], kind="mergesort"
    ).reset_index(drop=True)
    return covered


def build_sec203_table(
    *,
    determination_year: int = DEFAULT_DETERMINATION_YEAR,
    manifest_key: str | None = None,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    out_path: Path | None = SEC203_PARQUET_PATH,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> pd.DataFrame:
    """Download, parse, and optionally write `vra_sec203.parquet` (ZSTD-3, sorted)."""
    key = manifest_key or _manifest_key_for_year(determination_year)
    label = (
        f"Census VRA Sec203 ({key})"
        if manifest_key
        else f"Census VRA Sec203 {int(determination_year)}"
    )
    zip_path, entry = download_manifest_asset(
        manifest_key=key,
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        key_prefix="vra_sec203_",
        label=label,
        transport=transport,
        offline=offline,
    )
    det_year = int(entry.get("determination_year", determination_year))
    member_csv = str(entry.get("member_csv", DEFAULT_MEMBER_CSV))
    encoding = str(entry.get("encoding", DEFAULT_ENCODING))

    df = parse_sec203_zip(
        zip_path,
        member_csv=member_csv,
        encoding=encoding,
        determination_year=det_year,
    )
    if out_path is not None:
        target = write_parquet_atomic(df, Path(out_path))
        logger.success(f"Saved {len(df):,} covered VRA Section 203 rows to {target}.")
    return df


def join_sec203_to_eavs(
    sec203_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame | None = None,
    *,
    mi_mcd_to_county: Mapping[tuple[str, str], str] = MI_SEC203_MCD_TO_COUNTY,
    include_all_eavs_cols: bool = False,
) -> pd.DataFrame:
    """Join 3-tier VRA Section 203 coverage (Statewide, County/AK, MCD/MI) 1:1 onto EAVS rows.

    Preserves every row of `ts_df` without row fan-out and appends unified coverage columns:
    - `sec203_covered`, `sec203_coverage_level`, `sec203_languages`
    - `sec203_partial_county_mcd`, `sec203_partial_county_mcds`
    - `sec203_statewide_covered`, `sec203_statewide_languages`
    - `sec203_county_covered`
    - `sec203_ak_covered_boroughs_count`, `sec203_ak_languages`

    When `include_all_eavs_cols=False` (default), returns a slim join table containing only
    core EAVS/bridge identification columns (`eavs_row_id`, `Year`, `State_Abbr`, `FIPSCode`,
    `Jurisdiction_Name`, `canonical_geo_id`, `county_fips_2020`, `county_fips_2022`,
    `geo_resolution` — whichever are present on the joined frame) plus all `sec203_*` output
    columns (up to 19 columns total, matching `openfema_pre_election_2024.parquet` hygiene).
    Pass `include_all_eavs_cols=True` to retain all EAVS timeseries columns alongside the
    `sec203_*` columns.

    Precedence for `sec203_coverage_level`:
    `"statewide"` > `"county"` > `"mcd"` > `"partial_county_mcd"` >
    `"statewide_ak_boroughs"` > `"none"`. Where both statewide and county determinations apply
    (CA, FL, TX), `sec203_coverage_level` is `"statewide"`, both `sec203_statewide_covered`
    and `sec203_county_covered` are `True`, and `sec203_languages` holds the merged union.
    """
    req_sec = {"LEVEL", "ST", "CNTY", "MCD", "NAMELSAD", "LANGUAGE"}
    if missing_sec := sorted(req_sec - set(sec203_df.columns)):
        raise ValueError(f"sec203_df missing required column(s): {missing_sec}")

    cov = sec203_df.copy()
    if "FLAG_COV" in cov.columns:
        cov = cov.loc[_covered_flag_mask(cov["FLAG_COV"])].copy()

    cov["LEVEL"] = cov["LEVEL"].astype("string").str.strip()
    cov["ST"] = cov["ST"].astype("string").str.strip().str.zfill(2)
    cov["CNTY"] = cov["CNTY"].astype("string").fillna("000").str.strip().str.zfill(3)
    cov["MCD"] = cov["MCD"].astype("string").fillna("00000").str.strip().str.zfill(5)
    cov["NAMELSAD"] = cov["NAMELSAD"].astype("string").str.strip()
    cov["LANGUAGE"] = cov["LANGUAGE"].astype("string").str.strip()

    # Tier 1: Statewide lookup by 2-digit state FIPS.
    state_langs: dict[str, set[str]] = {}
    for row in cov[cov["LEVEL"].str.upper() == "STATE"].itertuples(index=False):
        st = clean_opt_str_scalar(row.ST)
        lang = clean_opt_str_scalar(row.LANGUAGE)
        if st and lang:
            state_langs.setdefault(st, set()).add(lang)

    # Tier 2: County lookup by 5-digit ST+CNTY (non-AK) + AK borough rollup.
    county_langs: dict[str, set[str]] = {}
    ak_boroughs: set[str] = set()
    ak_langs: set[str] = set()
    for row in cov[cov["LEVEL"].str.upper() == "COUNTY"].itertuples(index=False):
        st = clean_opt_str_scalar(row.ST)
        cnty = clean_opt_str_scalar(row.CNTY)
        lang = clean_opt_str_scalar(row.LANGUAGE)
        if not st or not cnty or cnty == "000" or not lang:
            continue
        fips5 = f"{st}{cnty}"
        if st == "02":
            ak_boroughs.add(fips5)
            ak_langs.add(lang)
        else:
            county_langs.setdefault(fips5, set()).add(lang)

    # Tier 3: MCD lookup strictly on (ST, MCD) since Census sets CNTY="000" on all MCD rows.
    mcd_langs: dict[tuple[str, str], set[str]] = {}
    mcd_name_fallback_langs: dict[tuple[str, str], set[str]] = {}
    mcd_name_fallback_keys: dict[tuple[str, str], set[tuple[str, str]]] = {}
    partial_county_langs: dict[str, set[str]] = {}
    partial_county_mcds: dict[str, set[str]] = {}
    partial_county_keys: dict[str, set[tuple[str, str]]] = {}

    for row in cov[cov["LEVEL"].str.upper() == "MCD"].itertuples(index=False):
        st = clean_opt_str_scalar(row.ST)
        mcd = clean_opt_str_scalar(row.MCD)
        lang = clean_opt_str_scalar(row.LANGUAGE)
        name = clean_opt_str_scalar(row.NAMELSAD)
        if not st or not mcd or mcd == "00000" or not lang:
            continue
        key = (st, mcd)
        mcd_langs.setdefault(key, set()).add(lang)

        norm_name = _normalize_mcd_name_fallback(name)
        if norm_name:
            mcd_name_fallback_langs.setdefault((st, norm_name), set()).add(lang)
            mcd_name_fallback_keys.setdefault((st, norm_name), set()).add(key)

        if key in mi_mcd_to_county:
            parent_county = mi_mcd_to_county[key]
            partial_county_langs.setdefault(parent_county, set()).add(lang)
            partial_county_keys.setdefault(parent_county, set()).add(key)
            if name:
                partial_county_mcds.setdefault(parent_county, set()).add(name)

    attached = align_eavs_geo_bridge(
        ts_df,
        geo_bridge_df,
        bridge_cols=("canonical_geo_id", "county_fips_2020", "county_fips_2022", "geo_resolution"),
    )

    states = (
        attached["State_Abbr"].astype("string").str.strip().str.upper().tolist()
        if "State_Abbr" in attached.columns
        else [None] * len(attached)
    )
    fips_norm = (
        normalize_fips_series(attached["FIPSCode"]).tolist()
        if "FIPSCode" in attached.columns
        else [None] * len(attached)
    )
    jnames = (
        attached["Jurisdiction_Name"].tolist()
        if "Jurisdiction_Name" in attached.columns
        else [None] * len(attached)
    )
    cids = (
        attached["canonical_geo_id"].tolist()
        if "canonical_geo_id" in attached.columns
        else [None] * len(attached)
    )
    c2020_list = (
        attached["county_fips_2020"].tolist()
        if "county_fips_2020" in attached.columns
        else [None] * len(attached)
    )
    c2022_list = (
        attached["county_fips_2022"].tolist()
        if "county_fips_2022" in attached.columns
        else [None] * len(attached)
    )
    geo_res_list = (
        attached["geo_resolution"].tolist()
        if "geo_resolution" in attached.columns
        else [None] * len(attached)
    )

    n_rows = len(attached)
    out_covered: list[bool] = [False] * n_rows
    out_level: list[str] = ["none"] * n_rows
    out_langs: list[str | None] = [None] * n_rows
    out_partial_flag: list[bool] = [False] * n_rows
    out_partial_mcds: list[str | None] = [None] * n_rows
    out_sw_flag: list[bool] = [False] * n_rows
    out_sw_langs: list[str | None] = [None] * n_rows
    out_county_flag: list[bool] = [False] * n_rows
    out_ak_cnt: list[int] = [0] * n_rows
    out_ak_langs: list[str | None] = [None] * n_rows

    ak_borough_count = len(ak_boroughs)
    ak_langs_str = _join_sorted_unique(sorted(ak_langs))
    matched_mcd_keys: set[tuple[str, str]] = set()
    seen_state_fips: set[str] = set()

    for i, (st_abbr, fips_code, jname, cid, c2020, c2022, gres) in enumerate(
        zip(states, fips_norm, jnames, cids, c2020_list, c2022_list, geo_res_list, strict=True)
    ):
        st_up = clean_opt_str_scalar(st_abbr)
        code = clean_opt_str_scalar(fips_code)
        cid_str = clean_opt_str_scalar(cid)
        f2020 = clean_opt_str_scalar(c2020)
        f2022 = clean_opt_str_scalar(c2022)
        geo_res = clean_opt_str_scalar(gres)

        st_fips = STATE_ABBR_TO_FIPS.get(st_up) if st_up else None
        if st_fips is None and code and code.isdigit() and len(code) >= 2 and st_up != "WI":
            st_fips = code[:2]
        if st_fips:
            seen_state_fips.add(st_fips)

        matched_langs: set[str] = set()

        # Tier 1: Statewide
        sw_set = state_langs.get(st_fips, set()) if st_fips else set()
        sw_hit = bool(sw_set)
        if sw_hit:
            out_sw_flag[i] = True
            out_sw_langs[i] = _join_sorted_unique(sorted(sw_set))
            matched_langs.update(sw_set)

        # Tier 2: County (non-AK matches county_fips_2020 first, fallback county_fips_2022)
        county_hit = False
        ak_hit = False
        if st_up == "AK" or st_fips == "02":
            if ak_borough_count > 0:
                ak_hit = True
                out_ak_cnt[i] = ak_borough_count
                out_ak_langs[i] = ak_langs_str
                matched_langs.update(ak_langs)
        else:
            c_set = (
                county_langs.get(f2020)
                if (f2020 and f2020 in county_langs)
                else (county_langs.get(f2022) if (f2022 and f2022 in county_langs) else None)
            )
            if c_set:
                county_hit = True
                out_county_flag[i] = True
                matched_langs.update(c_set)

        # Tier 3: MCD exact (ST, MCD) match — strictly skip municipal PLACE boards, synthetic
        # prefixes (23099*), unmapped rows, and statewide/territory rows so PLACE codes never
        # collide with MCD codes.
        is_blocked_for_mcd = (
            (geo_res in _NON_MCD_GEO_RESOLUTIONS)
            or (code is not None and code in PLACE_TO_COUNTY_FIPS)
            or (cid_str is not None and cid_str in PLACE_TO_COUNTY_FIPS)
            or (code is not None and len(code) >= 5 and code[:5] in SYNTHETIC_COUNTY_PREFIXES)
        )

        mcd_hit = False
        if not is_blocked_for_mcd:
            mcd_key: tuple[str, str] | None = None
            if code and code.isdigit() and len(code) == 10 and not code.endswith("00000"):
                mcd_key = (code[:2], code[5:10])
            elif (
                cid_str
                and cid_str.isdigit()
                and len(cid_str) == 10
                and not cid_str.endswith("00000")
            ):
                mcd_key = (cid_str[:2], cid_str[5:10])
            elif st_up == "WI" and code and code.isdigit() and len(code) == 5:
                mcd_key = ("55", code)

            if mcd_key is not None:
                mcd_key = EAVS_TO_CENSUS_MCD_ALIASES.get(mcd_key, mcd_key)
                m_set = mcd_langs.get(mcd_key)
                if m_set:
                    mcd_hit = True
                    matched_mcd_keys.add(mcd_key)
                    matched_langs.update(m_set)
            elif st_fips in {"09", "25", "44"}:
                # Narrow fallback strictly when a legacy 5-digit EAVS snapshot truncated the
                # 10-digit COUSUB code in CT/MA/RI (never invoked on modern 10-digit EAVS rows).
                norm_nm = _normalize_mcd_name_fallback(jname)
                if norm_nm and (st_fips, norm_nm) in mcd_name_fallback_langs:
                    mcd_hit = True
                    matched_mcd_keys.update(mcd_name_fallback_keys.get((st_fips, norm_nm), ()))
                    matched_langs.update(mcd_name_fallback_langs[(st_fips, norm_nm)])

        # Tier 3b: Michigan 4-MCD partial-county rollup onto county rows.
        partial_hit = False
        if not mcd_hit:
            p_fips = (
                f2020
                if (f2020 and f2020 in partial_county_langs)
                else (f2022 if (f2022 and f2022 in partial_county_langs) else None)
            )
            if p_fips is not None:
                partial_hit = True
                out_partial_flag[i] = True
                out_partial_mcds[i] = _join_sorted_unique(
                    sorted(partial_county_mcds.get(p_fips, ()))
                )
                matched_mcd_keys.update(partial_county_keys.get(p_fips, ()))
                matched_langs.update(partial_county_langs[p_fips])

        if sw_hit:
            level = "statewide"
        elif county_hit:
            level = "county"
        elif mcd_hit:
            level = "mcd"
        elif partial_hit:
            level = "partial_county_mcd"
        elif ak_hit:
            level = "statewide_ak_boroughs"
        else:
            level = "none"

        out_level[i] = level
        out_covered[i] = level != "none"
        out_langs[i] = _join_sorted_unique(sorted(matched_langs))

    if n_rows > 0 and mcd_langs:
        unmatched_mcds = sorted(
            key for key in mcd_langs if key[0] in seen_state_fips and key not in matched_mcd_keys
        )
        if unmatched_mcds:
            logger.warning(
                f"{len(unmatched_mcds)} covered VRA Section 203 MCD(s) "
                f"did not match any EAVS row: {unmatched_mcds[:10]}"
            )

    out = attached.copy()
    out["sec203_covered"] = pd.Series(out_covered, index=out.index, dtype=pd.ArrowDtype(pa.bool_()))
    out["sec203_coverage_level"] = pd.Series(
        out_level, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["sec203_languages"] = pd.Series(
        out_langs, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["sec203_partial_county_mcd"] = pd.Series(
        out_partial_flag, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["sec203_partial_county_mcds"] = pd.Series(
        out_partial_mcds, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["sec203_statewide_covered"] = pd.Series(
        out_sw_flag, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["sec203_statewide_languages"] = pd.Series(
        out_sw_langs, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["sec203_county_covered"] = pd.Series(
        out_county_flag, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["sec203_ak_covered_boroughs_count"] = pd.Series(
        out_ak_cnt, index=out.index, dtype=pd.ArrowDtype(pa.int64())
    )
    out["sec203_ak_languages"] = pd.Series(
        out_ak_langs, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    if not include_all_eavs_cols:
        keep_cols = [c for c in _SLIM_EAVS_ID_COLS if c in out.columns] + list(_SEC203_OUTPUT_COLS)
        return out.loc[:, keep_cols]
    return out


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download and build zero-key Census VRA Section 203 language coverage."
    )
    parser.add_argument(
        "--determination-year",
        type=int,
        default=DEFAULT_DETERMINATION_YEAR,
        help=f"Section 203 determination year (default: {DEFAULT_DETERMINATION_YEAR}).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=CENSUS_CONTEXT_RAW_DIR,
        help="Directory for cached raw Census ZIP files.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=SEC203_PARQUET_PATH,
        help="Output VRA Section 203 Parquet path.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=MANIFEST_PATH,
        help="Path to census_context manifest.json.",
    )
    parser.add_argument(
        "--download-only",
        action="store_true",
        help="Download and verify the raw ZIP file without writing Parquet.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached raw Census Section 203 ZIP SHA-256 offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    if args.download_only:
        download_sec203_zip(
            determination_year=args.determination_year,
            raw_dir=args.raw_dir,
            manifest_path=args.manifest,
            offline=args.skip_downloads,
        )
        return
    build_sec203_table(
        determination_year=args.determination_year,
        raw_dir=args.raw_dir,
        out_path=args.out,
        manifest_path=args.manifest,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
