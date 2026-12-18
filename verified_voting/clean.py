"""Verified Voting Verifier CSV ZIP parser, jurisdiction rollup, and EAVS join.

Parses cycle-specific bulk CSV ZIP snapshots from
``api_sandbox.php?advanced&year={YEAR}&download=csv`` containing
``verifier-machines.csv`` and ``verifier-jurisdictions.csv``.

Key guardrails:
- Verifies line-0 snapshot year before ``Data as of`` to prevent silent year-ignore regressions.
- Parses both CSVs with ``skiprows=1, index_col=False, dtype=str`` (handling trailing commas) and
  asserts column 0 is ``"FIPS code"`` with valid 9/10-digit non-zero-state numeric codes.
- Distinguishes standalone paperless DREs (``verifier_has_standalone_paperless_dre``) from hybrid
  optical-scan/assistive-DRE interfaces (``verifier_has_hybrid_paperless_dre``, e.g. Oklahoma's
  77-county Hart InterCivic ``eScan A/T``) alongside their union ``verifier_has_paperless_dre``.
- Re-exports ``audit_paperless_dre`` and ``DRE_AGREEMENT_STATUSES`` from
  ``verified_voting.audit`` for single-module convenience.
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
)
from eavs.geo_bridge import CT_TOWN_NAME_TO_COUSUB_FIPS
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar, write_parquet_atomic
from verified_voting.audit import DRE_AGREEMENT_STATUSES, audit_paperless_dre
from verified_voting.config import VV_CLEANED_DIR, VV_RAW_DIR
from verified_voting.download import DEFAULT_YEAR, verify_snapshot_header_year

VERIFIER_MACHINES_MEMBER: str = "verifier-machines.csv"
VERIFIER_JURISDICTIONS_MEMBER: str = "verifier-jurisdictions.csv"
REQUIRED_MACHINE_COLS: tuple[str, ...] = (
    "FIPS code",
    "State",
    "Jurisdiction",
    "Equipment Type",
    "Manufacturer",
    "Model",
    "VVPAT",
    "Election Day Standard",
)
REQUIRED_JURISDICTION_COLS: tuple[str, ...] = (
    "FIPS code",
    "State",
    "Jurisdiction",
    "All Mail Ballot?",
    "Election Day Marking Method",
    "Election Day Tabulation",
)
DRE_EQUIPMENT_RE: re.Pattern[str] = re.compile(r"\bDRE\b", re.IGNORECASE)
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
_NEW_ENGLAND_ABBRS: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT"})
_NE_PREFIX_RE: re.Pattern[str] = re.compile(
    r"^(TOWN\s+AND\s+COUNTY|TOWN|CITY|PLANTATION|VILLAGE|BOROUGH|GORE|GRANT|"
    r"PURCHASE|TOWNSHIP|LOCATION)\s+OF\s+",
    re.IGNORECASE,
)
_NE_SUFFIX_RE: re.Pattern[str] = re.compile(
    r"\s+(TOWN|CITY|PLANTATION|VILLAGE|BOROUGH|GORE|GRANT|PURCHASE|TOWNSHIP|LOCATION|PLT\.?|TWP\.?)$",
    re.IGNORECASE,
)
_NH_WARD_SUFFIX_RE: re.Pattern[str] = re.compile(r"(?:\bWARD\s+|\s+)0*([1-9]\d?)$")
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
    ("has_vvpat_gap", pa.bool_()),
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
    "DRE_AGREEMENT_STATUSES",
    "REQUIRED_JURISDICTION_COLS",
    "REQUIRED_MACHINE_COLS",
    "STATE_FIPS_TO_ABBR",
    "VERIFIER_JURISDICTIONS_MEMBER",
    "VERIFIER_MACHINES_MEMBER",
    "audit_paperless_dre",
    "clean_verifier_zip",
    "join_verifier_to_eavs",
    "main",
    "normalize_verifier_fips10",
]


def _is_valid_manufacturer(name: str | None) -> bool:
    return name is not None and name.strip().upper() not in _PLACEHOLDER_MFRS


def _normalize_fips10_scalar(val: object) -> str | None:
    text = clean_opt_str_scalar(val)
    if text is None:
        return None
    text = re.sub(r"\.0$", "", text)
    if not text.isdigit():
        raise ValueError(
            f"Non-numeric FIPS code {val!r} detected in Verifier CSV "
            "(possible trailing-comma column shift)."
        )
    if len(text) not in (9, 10):
        raise ValueError(f"Expected 9- or 10-digit Verifier FIPS code, got {val!r}.")
    padded = text.zfill(10)
    if padded[:2] == "00":
        raise ValueError(f"Invalid state FIPS prefix '00' in Verifier FIPS code: {val!r}.")
    return padded


def normalize_verifier_fips10(series: pd.Series) -> pd.Series:
    """Normalize Verifier ``FIPS code`` values to exact 10-digit nullable Arrow strings."""
    return pd.Series(
        [_normalize_fips10_scalar(v) for v in series.tolist()],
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
                "has_vvpat_gap": False,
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
        if _is_valid_manufacturer(mfr_clean):
            assert mfr_clean is not None
            acc["all_mfrs"].add(mfr_clean)
            if is_ed_std:
                acc["ed_std_all"].add(mfr_clean)
            if equip_clean not in _NON_VOTING_EQUIP_TYPES:
                acc["all_voting"].add(mfr_clean)
                if is_ed_std:
                    acc["ed_std_voting"].add(mfr_clean)

        if equip_clean is not None and DRE_EQUIPMENT_RE.search(equip_clean):
            if vvpat_up == "NO":
                acc["has_paperless_dre"] = True
                acc["has_vvpat_gap"] = True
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
            elif vvpat_up != "YES":
                acc["has_vvpat_gap"] = True

    records = [
        {
            "fips_10_digit": fips,
            "verifier_state": acc["verifier_state"],
            "verifier_jurisdiction": acc["verifier_jurisdiction"],
            "verifier_has_paperless_dre": acc["has_paperless_dre"],
            "verifier_has_standalone_paperless_dre": acc["has_standalone_dre"],
            "verifier_has_hybrid_paperless_dre": acc["has_hybrid_dre"],
            "has_vvpat_gap": acc["has_vvpat_gap"],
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
        "has_vvpat_gap",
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
    assert cleaned["fips_10_digit"].is_unique, "Cleaned Verifier table has duplicate fips_10_digit."

    if out_path is not None:
        target = write_parquet_atomic(cleaned, Path(out_path), single_row_group=True)
        logger.info(
            f"Saved cleaned Verified Voting {year_int} parquet ({len(cleaned):,} rows): {target}"
        )
    return cleaned


def _normalize_ne_name(name: object, *, keep_type: bool) -> str:
    """Normalize New England municipality names for legacy 5-digit truncated FIPS fallback."""
    if name is None or pd.isna(name):
        return ""
    s = re.sub(r"\([^)]*\)", "", str(name)).upper()
    s = re.sub(r"\b00\b", "", s)
    s = re.sub(r"\bST\.?\b", "SAINT", s)
    s = " ".join(s.split())
    if keep_type:
        m = _NE_PREFIX_RE.match(s)
        if m is not None:
            muni_type = "TOWN" if "COUNTY" in m.group(1).upper() else m.group(1).upper()
            s = f"{_NE_PREFIX_RE.sub('', s).strip()} {muni_type}"
    else:
        s = _NE_SUFFIX_RE.sub("", _NE_PREFIX_RE.sub("", s).strip()).strip()
    return re.sub(r"[^A-Z0-9]+", " ", s).strip()


def _build_unique_lookup(
    pairs: Sequence[tuple[tuple[str, str], str]],
) -> dict[tuple[str, str], str]:
    counts: dict[tuple[str, str], int] = {}
    values: dict[tuple[str, str], str] = {}
    for key, fips10 in pairs:
        if not key[1]:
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
    1. Exact 10-digit ``EAVS.FIPSCode == verifier.fips_10_digit`` (plus DC ``1100100000`` alias).
    2. New Hampshire ward-to-city fallback: EAVS encodes NH city wards as
       ``city_fips_10 + ward_num`` (e.g., Laconia wards ``3300140181..6`` -> ``3300140180``,
       Manchester wards 10..12 ``3301145150..2`` -> ``3301145140``, Concord ward 10
       ``3301314210`` -> ``3301314200``), falling back to the parent city in ``exact_set``.
    3. Wisconsin 5-digit MCD ``EAVS.FIPSCode == verifier.fips_10_digit[-5:]`` (strictly unique).
    4. Known IL/MO municipal boards via ``MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS`` (fails closed as
       unmatched when the board PLACE code is absent—never falls through to county matching).
    5. Legacy 5-digit non-WI, non-New-England county fallback ``FIPSCode + "00000"`` + DC alias.
    6. Legacy 5-digit New England town fallback (CT crosswalk + unique ``(county5, town)``).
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

    ne_typed_pairs: list[tuple[tuple[str, str], str]] = []
    ne_stem_pairs: list[tuple[tuple[str, str], str]] = []
    if "verifier_jurisdiction" in v_sub.columns:
        v_states = (
            v_sub["State_Abbr"]
            if "State_Abbr" in v_sub.columns
            else v_sub["fips_10_digit"].str[:2].map(STATE_FIPS_TO_ABBR)
        )
        ne_rows = v_sub[v_states.isin(_NEW_ENGLAND_ABBRS)]
        for fips10, jname in zip(
            ne_rows["fips_10_digit"].tolist(),
            ne_rows["verifier_jurisdiction"].tolist(),
            strict=True,
        ):
            county5 = fips10[:5]
            ne_typed_pairs.append(((county5, _normalize_ne_name(jname, keep_type=True)), fips10))
            ne_stem_pairs.append(((county5, _normalize_ne_name(jname, keep_type=False)), fips10))
    ne_typed_map = _build_unique_lookup(ne_typed_pairs)
    ne_stem_map = _build_unique_lookup(ne_stem_pairs)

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
            # 2. New Hampshire ward-to-city fallback (wards 01-09 via [:-1]+"0" and wards 10+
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

        # 2. Wisconsin 5-digit MCD match on trailing 5 digits.
        if st_up == "WI" and code_str is not None and len(code_str) == 5 and code_str in wi_mcd_map:
            matched_fips.append(wi_mcd_map[code_str])
            join_methods.append("wi_mcd_5_digit")
            continue

        # 3. Known IL/MO municipal boards: never fall through to county matching if board is absent.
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

        # 4. Legacy 5-digit county fallback (excluded for WI MCDs and New England town states).
        if (
            code_str is not None
            and len(code_str) == 5
            and st_up != "WI"
            and st_up not in _NEW_ENGLAND_ABBRS
        ):
            if st_up == "DC" and code_str == "11001" and "1100000000" in exact_set:
                matched_fips.append("1100000000")
                join_methods.append("legacy_county_5_digit")
                continue
            cand = f"{code_str}00000"
            if cand in exact_set:
                matched_fips.append(cand)
                join_methods.append("legacy_county_5_digit")
                continue

        # 5. Legacy 5-digit New England town fallback (strictly 1:1 unique matches only).
        if code_str is not None and len(code_str) == 5 and st_up in _NEW_ENGLAND_ABBRS and jname_up:
            ct_cand = CT_TOWN_NAME_TO_COUSUB_FIPS.get(jname_up) if st_up == "CT" else None
            resolved = (
                ct_cand
                if ct_cand is not None and ct_cand in exact_set
                else ne_typed_map.get((code_str, _normalize_ne_name(jname_up, keep_type=True)))
                or ne_stem_map.get((code_str, _normalize_ne_name(jname_up, keep_type=False)))
            )
            if resolved is not None:
                matched_fips.append(resolved)
                join_methods.append("legacy_ne_town_fallback")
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
    assert len(joined) == len(working), (
        f"Verifier join changed EAVS row count: {len(working)} -> {len(joined)}"
    )
    return joined


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Clean a Verified Voting Verifier CSV ZIP into Parquet."
    )
    parser.add_argument("--year", type=int, default=DEFAULT_YEAR, help="Election year snapshot.")
    parser.add_argument("--zip-path", type=Path, default=None, help="Override verifier_{year}.zip.")
    parser.add_argument(
        "--out-path",
        type=Path,
        default=None,
        help=(
            "Override output Parquet path "
            "(defaults to data/cleaned/verified_voting_{year}.parquet)."
        ),
    )
    args = parser.parse_args(argv)
    zip_path = args.zip_path or (VV_RAW_DIR / str(args.year) / f"verifier_{args.year}.zip")
    out_path = args.out_path or (VV_CLEANED_DIR / f"verified_voting_{args.year}.parquet")
    clean_verifier_zip(zip_path, year=args.year, out_path=out_path)


if __name__ == "__main__":
    main()
