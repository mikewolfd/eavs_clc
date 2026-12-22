"""Verified Voting Verifier CSV ZIP parser, jurisdiction rollup, and EAVS join.

Parses cycle-specific bulk CSV ZIP snapshots from
``api_sandbox.php?advanced&year={YEAR}&download=csv`` containing
``verifier-machines.csv`` and ``verifier-jurisdictions.csv``.

Key guardrails:
- Verifies line-0 snapshot year before ``Data as of`` to prevent silent year-ignore regressions.
- Parses both CSVs with ``skiprows=1, index_col=False, dtype=str`` (handling trailing commas) and
  verifies column 0 is ``"FIPS code"`` with valid 9/10-digit non-zero-state numeric codes.
- Distinguishes standalone paperless DREs (``verifier_has_standalone_paperless_dre``) from hybrid
  optical-scan/assistive-DRE interfaces (``verifier_has_hybrid_paperless_dre``, e.g. Oklahoma's
  77-county Hart InterCivic ``eScan A/T``) alongside their union ``verifier_has_paperless_dre``.
- Recovers consolidated Nantucket MA (``2501943790 -> 2501900000``) and strictly 1:1 unique
  Wisconsin ``(county_fips, normalized_muni_stem)`` fallbacks without ambiguous matches.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import io
from pathlib import Path
import re
from typing import Any
import zipfile

from loguru import logger
import pandas as pd
import pyarrow as pa

from eavs.fips import (
    MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS,
    STATE_FIPS_TO_ABBR,
    normalize_fips_series,
    parse_wi_county_fips,
)
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar, write_parquet_atomic
from verified_voting.config import (
    ALL_VERIFIER_YEARS,
    DEFAULT_VERIFIER_YEARS,
    VV_CLEANED_DIR,
    VV_RAW_DIR,
    verifier_parquet_path,
)
from verified_voting.download import (
    DEFAULT_YEAR,
    REQUIRED_JURISDICTION_COLS,
    REQUIRED_MACHINE_COLS,
    VERIFIER_JURISDICTIONS_MEMBER,
    VERIFIER_MACHINES_MEMBER,
    normalize_fips10_scalar,
    verify_snapshot_header_year,
)

DRE_EQUIPMENT_RE: re.Pattern[str] = re.compile(r"\bDRE\b", re.IGNORECASE)
VERIFIER_JOIN_METHODS: tuple[str, ...] = (
    "exact_10_digit",
    "ma_consolidated_county_alias",
    "municipal_board_place_fips",
    "nh_ward_to_city_fallback",
    "unmatched",
    "wi_county_muni_name_fallback",
    "wi_mcd_5_digit",
)
_NON_VOTING_EQUIP_TYPES: frozenset[str] = frozenset(
    {
        "Paper Poll Book",
        "Commercial Electronic Poll Book",
        "In-House Electronic Poll Book",
        "Internet Voting: Email",
        "Internet Voting: Fax",
        "Internet Voting: Web Portal",
        "Remote Ballot Marking System: Client-Side",
        "Remote Ballot Marking System: Server-Side",
    }
)
_NH_WARD_SUFFIX_RE: re.Pattern[str] = re.compile(r"(?:\bWARD\s+|\s+)0*([1-9]\d?)$")
_WI_MUNI_PREFIX_RE: re.Pattern[str] = re.compile(r"^(?:TOWN|VILLAGE|CITY)\s+OF\s+", re.IGNORECASE)
_WI_EAVS_COUNTY_SUFFIX_RE: re.Pattern[str] = re.compile(
    r"\s*-\s*[^-]+?\s+COUNTY\s*$", re.IGNORECASE
)
_WI_VERIFIER_PAREN_SUFFIX_RE: re.Pattern[str] = re.compile(r"\s*\([^)]*\)\s*$")
_PLACEHOLDER_MFRS: frozenset[str] = frozenset(
    {"", "NOT APPLICABLE", "N/A", "NA", "NONE", "UNKNOWN"}
)

_ROLLUP_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("fips_10_digit", pa.string()),
    ("verifier_state", pa.string()),
    ("verifier_jurisdiction", pa.string()),
    ("verifier_has_paperless_dre", pa.bool_()),
    ("verifier_has_standalone_paperless_dre", pa.bool_()),
    ("verifier_has_hybrid_paperless_dre", pa.bool_()),
    ("verifier_dre_models", pa.string()),
    ("verifier_manufacturers", pa.string()),
    ("verifier_primary_manufacturer", pa.string()),
    ("equipment_types", pa.string()),
    ("verifier_machine_rows", pa.int64()),
)
_CLEAN_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    *_ROLLUP_SCHEMA,
    ("verifier_all_mail_ballot", pa.string()),
    ("verifier_ed_marking_method", pa.string()),
    ("verifier_ed_tabulation", pa.string()),
    ("verifier_snapshot_header", pa.string()),
)

__all__ = [
    "VERIFIER_JURISDICTIONS_MEMBER",
    "VERIFIER_MACHINES_MEMBER",
    "clean_verifier_panel",
    "clean_verifier_zip",
    "join_verifier_to_eavs",
    "main",
    "normalize_verifier_fips10",
]


def _is_valid_manufacturer(name: str | None) -> bool:
    return name is not None and name.strip().upper() not in _PLACEHOLDER_MFRS


def normalize_verifier_fips10(series: pd.Series) -> pd.Series:
    """Normalize Verifier ``FIPS code`` values to exact 10-digit nullable Arrow strings."""
    return pd.Series(
        [normalize_fips10_scalar(v) for v in series.tolist()],
        index=series.index,
        dtype=pd.ArrowDtype(pa.string()),
    )


def _read_verifier_csv_member(
    zf: zipfile.ZipFile,
    member_name: str,
    *,
    expected_year: int,
    required_cols: Sequence[str],
) -> tuple[str, pd.DataFrame]:
    """Read one Verifier CSV member enforcing banner year match and zero column shift."""
    if member_name not in zf.namelist():
        raise ValueError(
            f"Verifier ZIP missing required member {member_name!r} "
            f"(found: {sorted(zf.namelist())})."
        )
    raw_text = zf.read(member_name).decode("utf-8-sig")
    lines = raw_text.splitlines()
    if len(lines) < 2:
        raise ValueError(f"Verifier CSV {member_name!r} has fewer than 2 lines.")

    snapshot_header = lines[0].strip()
    verify_snapshot_header_year(snapshot_header, int(expected_year), member_name=member_name)

    df = pd.read_csv(io.StringIO(raw_text), skiprows=1, index_col=False, dtype=str)
    df.columns = [str(c).strip() for c in df.columns]
    # Drop blank/Unnamed trailing column when upstream headers also carry a trailing comma.
    while (
        len(df.columns) > 0
        and (df.columns[-1] == "" or df.columns[-1].startswith("Unnamed:"))
        and df.iloc[:, -1].isna().all()
    ):
        df = df.iloc[:, :-1]
    if len(df.columns) == 0 or df.columns[0] != "FIPS code":
        raise ValueError(
            f"Column-shift guard failed in {member_name!r}: "
            f"expected column 0 == 'FIPS code', got {list(df.columns[:3])!r}."
        )
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Verifier CSV {member_name!r} missing required column(s): {missing}.")

    df["fips_10_digit"] = normalize_verifier_fips10(df["FIPS code"])
    if df["fips_10_digit"].isna().any():
        raise ValueError(
            f"Verifier CSV {member_name!r} contains {int(df['fips_10_digit'].isna().sum())} "
            "null FIPS code row(s)."
        )
    return snapshot_header, df


def _select_primary_manufacturer(*tiers: set[str]) -> str | None:
    """Resolve primary voting-equipment vendor across priority tiers."""
    for tier in tiers:
        if len(tier) == 1:
            return next(iter(tier))
        if len(tier) > 1:
            return "Multiple"
    return None


def _rollup_machines_by_fips(machines_df: pd.DataFrame) -> pd.DataFrame:
    """Collapse ``verifier-machines.csv`` to one jurisdiction profile row per ``fips_10_digit``."""
    if machines_df.empty:
        return apply_arrow_schema(pd.DataFrame(), _ROLLUP_SCHEMA)

    buckets: dict[str, dict[str, Any]] = {}
    cols = (
        "fips_10_digit",
        "State",
        "Jurisdiction",
        "Equipment Type",
        "Manufacturer",
        "Model",
        "VVPAT",
        "Election Day Standard",
    )
    for fips, state, juris, equip, mfr, model, vvpat, ed_std in zip(
        *(machines_df[c].tolist() for c in cols), strict=True
    ):
        acc = buckets.get(fips)
        if acc is None:
            acc = {
                "fips_10_digit": fips,
                "verifier_state": clean_opt_str_scalar(state),
                "verifier_jurisdiction": clean_opt_str_scalar(juris),
                "has_paperless_dre": False,
                "has_standalone_dre": False,
                "has_hybrid_dre": False,
                "dre_models": set(),
                "all_mfrs": set(),
                "ed_std_voting": set(),
                "all_voting": set(),
                "ed_std_all": set(),
                "equipment_types": set(),
                "machine_rows": 0,
            }
            buckets[fips] = acc

        acc["machine_rows"] += 1
        equip_clean = clean_opt_str_scalar(equip)
        mfr_clean = clean_opt_str_scalar(mfr)
        model_clean = clean_opt_str_scalar(model)
        vvpat_up = (clean_opt_str_scalar(vvpat) or "").upper()
        is_ed_std = (clean_opt_str_scalar(ed_std) or "").upper() == "YES"

        if equip_clean is not None:
            acc["equipment_types"].add(equip_clean)
        if mfr_clean is not None and _is_valid_manufacturer(mfr_clean):
            acc["all_mfrs"].add(mfr_clean)
            if is_ed_std:
                acc["ed_std_all"].add(mfr_clean)
            if equip_clean not in _NON_VOTING_EQUIP_TYPES:
                acc["all_voting"].add(mfr_clean)
                if is_ed_std:
                    acc["ed_std_voting"].add(mfr_clean)

        if equip_clean is not None and DRE_EQUIPMENT_RE.search(equip_clean) and vvpat_up == "NO":
            acc["has_paperless_dre"] = True
            if "HYBRID" in equip_clean.upper():
                acc["has_hybrid_dre"] = True
            else:
                acc["has_standalone_dre"] = True
            parts = [
                p
                for p in (
                    mfr_clean if _is_valid_manufacturer(mfr_clean) else None,
                    model_clean,
                )
                if p
            ]
            if parts:
                acc["dre_models"].add(" ".join(parts))

    records = [
        {
            "fips_10_digit": fips,
            "verifier_state": acc["verifier_state"],
            "verifier_jurisdiction": acc["verifier_jurisdiction"],
            "verifier_has_paperless_dre": acc["has_paperless_dre"],
            "verifier_has_standalone_paperless_dre": acc["has_standalone_dre"],
            "verifier_has_hybrid_paperless_dre": acc["has_hybrid_dre"],
            "verifier_dre_models": "; ".join(sorted(acc["dre_models"])) or None,
            "verifier_manufacturers": "; ".join(sorted(acc["all_mfrs"])) or None,
            "verifier_primary_manufacturer": _select_primary_manufacturer(
                acc["ed_std_voting"],
                acc["all_voting"],
                acc["ed_std_all"],
                acc["all_mfrs"],
            ),
            "equipment_types": "; ".join(sorted(acc["equipment_types"])) or None,
            "verifier_machine_rows": acc["machine_rows"],
        }
        for fips, acc in buckets.items()
    ]
    return apply_arrow_schema(pd.DataFrame(records), _ROLLUP_SCHEMA)


def clean_verifier_zip(
    zip_path: Path,
    *,
    year: int = DEFAULT_YEAR,
    out_path: Path | None = None,
) -> pd.DataFrame:
    """Parse a Verified Voting Verifier ZIP into a clean 1-row-per-jurisdiction DataFrame.

    Separates standalone paperless DREs (``verifier_has_standalone_paperless_dre``, e.g. LA
    64 parishes and TX 17 counties in 2024) from hybrid optical-scan/assistive-DRE interfaces
    (``verifier_has_hybrid_paperless_dre``, e.g. Oklahoma's 77 counties using Hart InterCivic
    ``eScan A/T`` ``Hybrid Optical Scan/DRE`` without VVPAT) while preserving their union in
    ``verifier_has_paperless_dre``.
    """
    year_int = int(year)
    with zipfile.ZipFile(zip_path) as zf:
        machines_header, machines_df = _read_verifier_csv_member(
            zf,
            VERIFIER_MACHINES_MEMBER,
            expected_year=year_int,
            required_cols=REQUIRED_MACHINE_COLS,
        )
        _juris_header, juris_df = _read_verifier_csv_member(
            zf,
            VERIFIER_JURISDICTIONS_MEMBER,
            expected_year=year_int,
            required_cols=REQUIRED_JURISDICTION_COLS,
        )

    if not juris_df["fips_10_digit"].is_unique:
        dups = juris_df.loc[juris_df["fips_10_digit"].duplicated(), "fips_10_digit"].tolist()[:5]
        raise ValueError(f"Duplicate fips_10_digit rows in {VERIFIER_JURISDICTIONS_MEMBER}: {dups}")

    rolled = _rollup_machines_by_fips(machines_df)
    juris_slim = pd.DataFrame(
        {
            "fips_10_digit": juris_df["fips_10_digit"],
            "_j_state": clean_opt_str(juris_df["State"]),
            "_j_jurisdiction": clean_opt_str(juris_df["Jurisdiction"]),
            "verifier_all_mail_ballot": clean_opt_str(juris_df["All Mail Ballot?"]),
            "verifier_ed_marking_method": clean_opt_str(juris_df["Election Day Marking Method"]),
            "verifier_ed_tabulation": clean_opt_str(juris_df["Election Day Tabulation"]),
        }
    )

    merged = rolled.merge(juris_slim, on="fips_10_digit", how="outer", validate="one_to_one")
    merged["verifier_state"] = merged["verifier_state"].fillna(merged["_j_state"])
    merged["verifier_jurisdiction"] = merged["verifier_jurisdiction"].fillna(
        merged["_j_jurisdiction"]
    )
    merged = merged.drop(columns=["_j_state", "_j_jurisdiction"])

    for bcol in (
        "verifier_has_paperless_dre",
        "verifier_has_standalone_paperless_dre",
        "verifier_has_hybrid_paperless_dre",
    ):
        merged[bcol] = merged[bcol].astype("boolean").fillna(False)
    merged["verifier_machine_rows"] = pd.to_numeric(
        merged["verifier_machine_rows"], errors="coerce"
    ).fillna(0)
    merged["State_Abbr"] = [
        STATE_FIPS_TO_ABBR.get(str(f)[:2]) if f is not None and not pd.isna(f) else None
        for f in merged["fips_10_digit"].tolist()
    ]
    merged["Year"] = year_int
    merged["verifier_snapshot_header"] = machines_header

    cleaned = (
        apply_arrow_schema(merged, _CLEAN_SCHEMA)
        .sort_values(["Year", "State_Abbr", "fips_10_digit"], kind="mergesort")
        .reset_index(drop=True)
    )
    if not cleaned["fips_10_digit"].is_unique:
        raise RuntimeError("Cleaned Verifier table has duplicate fips_10_digit.")

    if out_path is not None:
        target = write_parquet_atomic(cleaned, Path(out_path), single_row_group=True)
        logger.info(
            f"Saved cleaned Verified Voting {year_int} parquet ({len(cleaned):,} rows): {target}"
        )
    return cleaned


def clean_verifier_panel(
    years: Sequence[int] = DEFAULT_VERIFIER_YEARS,
    *,
    raw_dir: Path | None = None,
    out_dir: Path | None = None,
    panel_out_path: Path | None = None,
) -> pd.DataFrame:
    """Clean multiple Verifier ZIPs (e.g. 2006-2026) into per-year and/or stacked panel Parquet."""
    unique_years = list(dict.fromkeys(int(y) for y in years))
    if not unique_years:
        raise ValueError("years must contain at least one Verifier election year.")
    raw_root = Path(raw_dir) if raw_dir is not None else VV_RAW_DIR
    frames: list[pd.DataFrame] = []
    for year_int in unique_years:
        zip_path = raw_root / str(year_int) / f"verifier_{year_int}.zip"
        year_out = (
            Path(out_dir) / f"verified_voting_{year_int}.parquet" if out_dir is not None else None
        )
        frames.append(clean_verifier_zip(zip_path, year=year_int, out_path=year_out))

    panel = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), _CLEAN_SCHEMA)
        .sort_values(["Year", "State_Abbr", "fips_10_digit"], kind="mergesort")
        .reset_index(drop=True)
    )
    if panel.duplicated(subset=["Year", "fips_10_digit"]).any():
        raise RuntimeError("Cleaned Verifier panel has duplicate (Year, fips_10_digit) rows.")
    if panel_out_path is not None:
        target = write_parquet_atomic(panel, Path(panel_out_path), single_row_group=True)
        logger.info(
            f"Saved cleaned Verified Voting multi-year panel ({len(panel):,} rows across "
            f"{len(unique_years)} year(s)): {target}"
        )
    return panel


def _normalize_wi_muni_stem(name: object, *, is_verifier: bool) -> str:
    """Normalize a Wisconsin municipality name to its county-scoped stem.

    Strips ``(County)`` from Verifier names or ``- <COUNTY> COUNTY`` from EAVS names and
    removes leading ``TOWN OF `` / ``VILLAGE OF `` / ``CITY OF `` prefixes so newly
    incorporated villages (e.g. Greenville, Salem Lakes, Windsor, Rib Mountain, Raymond,
    Yorkville, Lisbon) resolve cleanly against their unique county-scoped Verifier record.
    """
    if name is None or pd.isna(name):
        return ""
    text = str(name).strip()
    if is_verifier:
        text = _WI_VERIFIER_PAREN_SUFFIX_RE.sub("", text)
    else:
        text = _WI_EAVS_COUNTY_SUFFIX_RE.sub("", text)
    text = _WI_MUNI_PREFIX_RE.sub("", text.strip()).upper()
    text = re.sub(r"\bST\.?\b", "SAINT", text)
    return re.sub(r"[^A-Z0-9]+", " ", text).strip()


def _build_unique_lookup(
    pairs: Sequence[tuple[tuple[str, str], str]],
) -> dict[tuple[str, str], str]:
    counts: dict[tuple[str, str], int] = {}
    values: dict[tuple[str, str], str] = {}
    for key, fips10 in pairs:
        if not key[0] or not key[1]:
            continue
        counts[key] = counts.get(key, 0) + 1
        values[key] = fips10
    return {k: v for k, v in values.items() if counts[k] == 1}


def join_verifier_to_eavs(
    verifier_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    *,
    year: int | None = DEFAULT_YEAR,
) -> pd.DataFrame:
    """Left-join Verifier profiles onto EAVS rows preserving 1:1 row count.

    Join priority:
    1. Exact 10-digit ``EAVS.FIPSCode == verifier.fips_10_digit`` (plus DC ``1100100000`` ->
       ``1100000000`` alias).
    2. Consolidated Nantucket MA alias (``2501943790`` -> ``2501900000``,
       ``"ma_consolidated_county_alias"``).
    3. New Hampshire ward-to-city fallback: EAVS encodes NH city wards as
       ``city_fips_10 + ward_num`` (e.g., Laconia wards ``3300140181..6`` -> ``3300140180``,
       Manchester wards 10..12 ``3301145150..2`` -> ``3301145140``, Concord ward 10
       ``3301314210`` -> ``3301314200``), falling back to the parent city in ``exact_set``.
    4. Wisconsin 5-digit MCD ``EAVS.FIPSCode == verifier.fips_10_digit[-5:]`` (strictly unique).
    5. Wisconsin strictly unique ``(county_fips, normalized_muni_stem)`` fallback
       (``"wi_county_muni_name_fallback"``) for unmatched single-county WI villages/towns whose
       MCD code shifted after incorporation (e.g. Greenville, Salem Lakes, Windsor, Rib
       Mountain, Raymond, Yorkville, Lisbon). Ambiguous stems within the same county (e.g.
       both Town and City sharing a stem) are never matched.
    6. Known IL/MO municipal boards via ``MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS`` (fails closed as
       unmatched when the board PLACE code is absent—never falls through to county matching).
    """
    working = ts_df.copy()
    if year is not None and "Year" in working.columns:
        working = working[pd.to_numeric(working["Year"], errors="coerce") == int(year)].copy()

    v_sub = verifier_df.copy()
    if year is not None and "Year" in v_sub.columns:
        v_sub = v_sub[pd.to_numeric(v_sub["Year"], errors="coerce") == int(year)].copy()
    v_sub["fips_10_digit"] = normalize_verifier_fips10(v_sub["fips_10_digit"])
    if v_sub["fips_10_digit"].isna().any():
        n_null = int(v_sub["fips_10_digit"].isna().sum())
        raise ValueError(
            f"verifier_df contains {n_null} null fips_10_digit value(s); "
            "refusing to join because null keys would match unmatched EAVS rows."
        )
    if not v_sub["fips_10_digit"].is_unique:
        raise ValueError(
            "verifier_df contains duplicate fips_10_digit values for the selected year."
        )

    exact_set: set[str] = set(v_sub["fips_10_digit"].dropna().tolist())
    wi_counts: dict[str, int] = {}
    wi_raw: dict[str, str] = {}
    for fips10 in exact_set:
        if fips10.startswith("55"):
            mcd5 = fips10[-5:]
            wi_counts[mcd5] = wi_counts.get(mcd5, 0) + 1
            wi_raw[mcd5] = fips10
    wi_mcd_map = {k: v for k, v in wi_raw.items() if wi_counts[k] == 1}

    wi_name_pairs: list[tuple[tuple[str, str], str]] = []
    if "verifier_jurisdiction" in v_sub.columns:
        wi_rows = v_sub[v_sub["fips_10_digit"].str.startswith("55")]
        for fips10, jname in zip(
            wi_rows["fips_10_digit"].tolist(),
            wi_rows["verifier_jurisdiction"].tolist(),
            strict=True,
        ):
            wi_name_pairs.append(
                ((fips10[:5], _normalize_wi_muni_stem(jname, is_verifier=True)), fips10)
            )
    wi_name_map = _build_unique_lookup(wi_name_pairs)

    fips_norm = normalize_fips_series(working["FIPSCode"]).tolist()
    states = (
        working["State_Abbr"].tolist() if "State_Abbr" in working.columns else [None] * len(working)
    )
    jnames = (
        working["Jurisdiction_Name"].tolist()
        if "Jurisdiction_Name" in working.columns
        else [None] * len(working)
    )

    matched_fips: list[str | None] = []
    join_methods: list[str] = []
    for code, st, jname in zip(fips_norm, states, jnames, strict=True):
        st_up = str(st).strip().upper() if st is not None and not pd.isna(st) else ""
        jname_up = str(jname).strip().upper() if jname is not None and not pd.isna(jname) else ""
        code_str = str(code).strip() if code is not None and not pd.isna(code) else None

        # 1. Exact 10-digit FIPS match (plus DC 1100100000 -> 1100000000 alias).
        if code_str is not None and len(code_str) == 10:
            if code_str in exact_set:
                matched_fips.append(code_str)
                join_methods.append("exact_10_digit")
                continue
            if st_up == "DC" and code_str == "1100100000" and "1100000000" in exact_set:
                matched_fips.append("1100000000")
                join_methods.append("exact_10_digit")
                continue
            # 2. Consolidated Nantucket MA alias (Town 2501943790 -> Town & County 2501900000).
            if st_up == "MA" and code_str == "2501943790" and "2501900000" in exact_set:
                matched_fips.append("2501900000")
                join_methods.append("ma_consolidated_county_alias")
                continue
            # 3. New Hampshire ward-to-city fallback (wards 01-09 via [:-1]+"0" and wards 10+
            #    via subtracting the parsed ward number from city_fips_10 + ward).
            if st_up == "NH" and code_str.isdigit():
                nh_city: str | None = None
                ward_match = _NH_WARD_SUFFIX_RE.search(jname_up)
                if ward_match is not None:
                    ward_num = int(ward_match.group(1))
                    cand = str(int(code_str) - ward_num).zfill(10)
                    if cand[:5] == code_str[:5] and cand.endswith("0") and cand in exact_set:
                        nh_city = cand
                if nh_city is None and not code_str.endswith("0"):
                    cand = f"{code_str[:-1]}0"
                    if cand in exact_set:
                        nh_city = cand
                if nh_city is not None:
                    matched_fips.append(nh_city)
                    join_methods.append("nh_ward_to_city_fallback")
                    continue

        # 4. Wisconsin 5-digit MCD match on trailing 5 digits.
        if st_up == "WI" and code_str is not None and len(code_str) == 5 and code_str in wi_mcd_map:
            matched_fips.append(wi_mcd_map[code_str])
            join_methods.append("wi_mcd_5_digit")
            continue

        # 5. Wisconsin strictly unique (county_fips, normalized_muni_stem) fallback.
        if st_up == "WI" and jname_up:
            wi_county = parse_wi_county_fips(jname_up)
            if wi_county is not None:
                wi_stem = _normalize_wi_muni_stem(jname_up, is_verifier=False)
                resolved_wi = wi_name_map.get((wi_county, wi_stem))
                if resolved_wi is not None:
                    matched_fips.append(resolved_wi)
                    join_methods.append("wi_county_muni_name_fallback")
                    continue

        # 6. Known IL/MO municipal boards: never fall through to county matching if board is absent.
        board_place = (
            MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS.get((st_up, jname_up))
            if st_up and jname_up
            else None
        )
        if board_place is not None and (
            code_str is None or code_str in (board_place, board_place[:5])
        ):
            if board_place in exact_set:
                matched_fips.append(board_place)
                join_methods.append("municipal_board_place_fips")
            else:
                matched_fips.append(None)
                join_methods.append("unmatched")
            continue

        matched_fips.append(None)
        join_methods.append("unmatched")

    working["fips_10_digit"] = pd.Series(
        matched_fips, index=working.index, dtype=pd.ArrowDtype(pa.string())
    )
    working["verifier_join_method"] = pd.Series(
        join_methods, index=working.index, dtype=pd.ArrowDtype(pa.string())
    )
    working["verifier_matched"] = working["fips_10_digit"].notna().astype(pd.ArrowDtype(pa.bool_()))

    v_right = v_sub.drop(columns=[c for c in ("Year", "State_Abbr") if c in v_sub.columns])
    joined = working.merge(v_right, on="fips_10_digit", how="left", validate="many_to_one")
    if len(joined) != len(working):
        raise RuntimeError(f"Verifier join changed EAVS row count: {len(working)} -> {len(joined)}")
    return joined


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Clean Verified Voting Verifier CSV ZIP(s) into Parquet."
    )
    parser.add_argument("--year", type=int, default=DEFAULT_YEAR, help="Election year snapshot.")
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=None,
        help="Explicit list of Verifier even years to clean into a panel.",
    )
    parser.add_argument(
        "--all-years",
        action="store_true",
        help="Clean all Verifier years across 2006-2026.",
    )
    parser.add_argument("--zip-path", type=Path, default=None, help="Override verifier_{year}.zip.")
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help="Override raw Verifier directory for multi-year panel cleaning.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Override per-year cleaned Parquet directory for multi-year cleaning.",
    )
    parser.add_argument(
        "--panel-out-path",
        type=Path,
        default=None,
        help="Optional stacked panel Parquet output path for multi-year cleaning.",
    )
    parser.add_argument(
        "--out-path",
        type=Path,
        default=None,
        help=(
            "Override output Parquet path "
            "(defaults to data/external/verified_voting/verified_voting_{year}.parquet)."
        ),
    )
    args = parser.parse_args(argv)
    if args.all_years and args.years is not None:
        parser.error("Cannot combine --all-years with --years.")
    if args.all_years or args.years is not None:
        selected = ALL_VERIFIER_YEARS if args.all_years else tuple(args.years)
        clean_verifier_panel(
            years=selected,
            raw_dir=args.raw_dir,
            out_dir=args.out_dir or VV_CLEANED_DIR,
            panel_out_path=args.panel_out_path,
        )
        return

    zip_path = args.zip_path or (VV_RAW_DIR / str(args.year) / f"verifier_{args.year}.zip")
    out_path = args.out_path or verifier_parquet_path(args.year)
    clean_verifier_zip(zip_path, year=args.year, out_path=out_path)


if __name__ == "__main__":
    main()
