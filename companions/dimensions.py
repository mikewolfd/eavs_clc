"""Single-column-PK dimension anchors and bitemporal county bridge (`L2` KG spine).

Materializes seven compact, offline-reproducible dimension/bridge Parquet tables under
``data/enriched/companions/dimensions/`` so every Core EAVS table, Companion table, and
Analytical Mart links via clean ``many_to_one`` foreign keys (never M:N joins against
``eavs_geo_bridge``) and activates DDK ``candidate_links()`` / cross-catalog federation:

1. ``dim_state.parquet`` (PK: ``State_Abbr``) — all 56 EAVS states, DC, and territories.
2. ``dim_county_2020.parquet`` (PK: ``county_fips_2020``) — Census 2020 counties (incl. CT legacy
   ``09001-09015`` and historical overrides ``46113``, ``51515``).
3. ``dim_county_2022.parquet`` (PK: ``county_fips_2022``) — Census 2022+ counties / CT Planning
   Regions (``09110-09190``).
4. ``dim_cd_118.parquet`` (PK: ``cd_geoid_118``) — 118th Congress districts (Census-canonical).
5. ``dim_cd_119.parquet`` (PK: ``cd_geoid_119``) — 119th Congress districts (Census-canonical).
6. ``dim_cd_120.parquet`` (PK: ``cd_geoid_120``) — 120th Congress districts (Census-canonical).
7. ``bridge_county_2020_2022.parquet`` (PK: ``county_fips_2020, county_fips_2022``) — explicit
   bitemporal succession bridge (``unchanged``, ``renamed_1to1``, ``split_m2m_ct_towns``,
   ``merged_bedford``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    normalize_county_fips,
    normalize_state_abbr,
    write_parquet_with_receipt,
)
from companions.odcs import (
    CORE_DATASET_SPECS,
    DatasetSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from eavs.config import resolve_data_dir
from eavs.fips import (
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_ABBR,
    TERRITORY_ABBRS,
    load_historical_overrides,
)
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "dimensions"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "dimensions"

_CT_TOWN_BRIDGE_ASSET: Path = (
    Path(__file__).resolve().parents[1] / "eavs" / "assets" / "ct_town_planning_region_fips.csv"
)

_STATE_FULL_NAMES: dict[str, str] = {
    "AL": "Alabama",
    "AK": "Alaska",
    "AZ": "Arizona",
    "AR": "Arkansas",
    "CA": "California",
    "CO": "Colorado",
    "CT": "Connecticut",
    "DE": "Delaware",
    "DC": "District of Columbia",
    "FL": "Florida",
    "GA": "Georgia",
    "HI": "Hawaii",
    "ID": "Idaho",
    "IL": "Illinois",
    "IN": "Indiana",
    "IA": "Iowa",
    "KS": "Kansas",
    "KY": "Kentucky",
    "LA": "Louisiana",
    "ME": "Maine",
    "MD": "Maryland",
    "MA": "Massachusetts",
    "MI": "Michigan",
    "MN": "Minnesota",
    "MS": "Mississippi",
    "MO": "Missouri",
    "MT": "Montana",
    "NE": "Nebraska",
    "NV": "Nevada",
    "NH": "New Hampshire",
    "NJ": "New Jersey",
    "NM": "New Mexico",
    "NY": "New York",
    "NC": "North Carolina",
    "ND": "North Dakota",
    "OH": "Ohio",
    "OK": "Oklahoma",
    "OR": "Oregon",
    "PA": "Pennsylvania",
    "RI": "Rhode Island",
    "SC": "South Carolina",
    "SD": "South Dakota",
    "TN": "Tennessee",
    "TX": "Texas",
    "UT": "Utah",
    "VT": "Vermont",
    "VA": "Virginia",
    "WA": "Washington",
    "WV": "West Virginia",
    "WI": "Wisconsin",
    "WY": "Wyoming",
    "AS": "American Samoa",
    "GU": "Guam",
    "MP": "Northern Mariana Islands",
    "PR": "Puerto Rico",
    "VI": "U.S. Virgin Islands",
}

_CT_LEGACY_COUNTIES: dict[str, str] = {
    "09001": "Fairfield County",
    "09003": "Hartford County",
    "09005": "Litchfield County",
    "09007": "Middlesex County",
    "09009": "New Haven County",
    "09011": "New London County",
    "09013": "Tolland County",
    "09015": "Windham County",
}

_CT_PLANNING_REGIONS: dict[str, str] = {
    "09110": "Capitol Planning Region",
    "09120": "Greater Bridgeport Planning Region",
    "09130": "Lower Connecticut River Valley Planning Region",
    "09140": "Naugatuck Valley Planning Region",
    "09150": "Northeastern Connecticut Planning Region",
    "09160": "Northwest Hills Planning Region",
    "09170": "South Central Connecticut Planning Region",
    "09180": "Southeastern Connecticut Planning Region",
    "09190": "Western Connecticut Planning Region",
}

_NONVOTING_CD_STATES: frozenset[str] = frozenset({"11", "60", "66", "69", "72", "78"})

# Canonical 2020 Census apportionment seat counts across all 50 states (435 voting districts;
# single-seat states AK/DE/ND/SD/VT/WY use Census at-large code "00").
_APPORTIONMENT_2020_SEATS: dict[str, int] = {
    "01": 7,  # AL
    "02": 1,  # AK (at-large: 0200)
    "04": 9,  # AZ
    "05": 4,  # AR
    "06": 52,  # CA
    "08": 8,  # CO
    "09": 5,  # CT
    "10": 1,  # DE (at-large: 1000)
    "12": 28,  # FL
    "13": 14,  # GA
    "15": 2,  # HI
    "16": 2,  # ID
    "17": 17,  # IL
    "18": 9,  # IN
    "19": 4,  # IA
    "20": 4,  # KS
    "21": 6,  # KY
    "22": 6,  # LA
    "23": 2,  # ME
    "24": 8,  # MD
    "25": 9,  # MA
    "26": 13,  # MI
    "27": 8,  # MN
    "28": 4,  # MS
    "29": 8,  # MO
    "30": 2,  # MT
    "31": 3,  # NE
    "32": 4,  # NV
    "33": 2,  # NH
    "34": 12,  # NJ
    "35": 3,  # NM
    "36": 26,  # NY
    "37": 14,  # NC
    "38": 1,  # ND (at-large: 3800)
    "39": 15,  # OH
    "40": 5,  # OK
    "41": 6,  # OR
    "42": 17,  # PA
    "44": 2,  # RI
    "45": 7,  # SC
    "46": 1,  # SD (at-large: 4600)
    "47": 9,  # TN
    "48": 38,  # TX
    "49": 4,  # UT
    "50": 1,  # VT (at-large: 5000)
    "51": 11,  # VA
    "53": 10,  # WA
    "54": 2,  # WV
    "55": 8,  # WI
    "56": 1,  # WY (at-large: 5600)
}

_NONVOTING_DELEGATE_DISTRICTS: dict[str, str] = {
    "11": "Delegate District (at Large)",  # DC -> 1198
    "60": "Delegate District (at Large)",  # AS -> 6098
    "66": "Delegate District (at Large)",  # GU -> 6698
    "69": "Delegate District (at Large)",  # MP -> 6998
    "72": "Resident Commissioner District (at Large)",  # PR -> 7298
    "78": "Delegate District (at Large)",  # VI -> 7898
}

DIM_STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("state_full", pa.string()),
        ("ocd_id", pa.string()),
        ("is_territory", pa.bool_()),
    ]
)

DIM_COUNTY_2020_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2020", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("is_ct_legacy_county", pa.bool_()),
        ("is_historical_override", pa.bool_()),
    ]
)

DIM_COUNTY_2022_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("is_ct_planning_region", pa.bool_()),
    ]
)

DIM_CD_118_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid_118", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("cd_code", pa.string()),
        ("cd_name", pa.string()),
        ("hud_cd_geoid", pa.string()),
    ]
)

DIM_CD_119_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid_119", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("cd_code", pa.string()),
        ("cd_name", pa.string()),
        ("hud_cd_geoid", pa.string()),
    ]
)

DIM_CD_120_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid_120", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("cd_code", pa.string()),
        ("cd_name", pa.string()),
        ("hud_cd_geoid", pa.string()),
    ]
)

BRIDGE_COUNTY_2020_2022_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("State_Abbr", pa.string()),
        ("bitemporal_relation_type", pa.string()),
        ("ct_town_count", pa.int64()),
        ("town_share_of_2020_county", pa.float64()),
        ("voter_share_of_2020_county", pa.float64()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    key: CORE_DATASET_SPECS[key]
    for key in (
        "dim_state",
        "dim_county_2020",
        "dim_county_2022",
        "dim_cd_118",
        "dim_cd_119",
        "dim_cd_120",
        "bridge_county_2020_2022",
    )
}


def default_dimensions_dir(data_dir: Path) -> Path:
    """Return canonical output directory for L2 dimension/bridge anchor Parquets."""
    return Path(data_dir).resolve() / "enriched" / "companions" / CONNECTOR_SUBDIR


def _state_ocd_id(abbr: str) -> str:
    low = abbr.lower()
    if low == "dc":
        return "ocd-division/country:us/district:dc"
    if abbr in TERRITORY_ABBRS:
        return f"ocd-division/country:us/territory:{low}"
    return f"ocd-division/country:us/state:{low}"


def _canonical_census_cd_geoid(raw: str) -> str | None:
    text = str(raw or "").strip().upper()
    if not text:
        return None
    if len(text) < 4 and text.isdigit():
        text = text.zfill(4)
    if len(text) != 4 or not text[:2].isdigit():
        return None
    st_fips, code = text[:2], text[2:]
    if st_fips in _NONVOTING_CD_STATES and code == "00":
        return f"{st_fips}98"
    if code == "ZZ" or code.isdigit():
        return f"{st_fips}{code}"
    return None


def _hud_cd_alias(census_geoid: str) -> str:
    st_fips, code = census_geoid[:2], census_geoid[2:]
    if st_fips in _NONVOTING_CD_STATES and code == "98":
        return f"{st_fips}00"
    return census_geoid


def _discover_first(roots: Sequence[Path], patterns: Sequence[str]) -> Path | None:
    for root in roots:
        if not root.is_dir():
            continue
        for pat in patterns:
            matches = sorted(p for p in root.rglob(pat) if p.is_file())
            if matches:
                return matches[0]
    return None


def build_dim_state() -> pd.DataFrame:
    """Build single-PK ``dim_state`` covering all 56 EAVS states, DC, and territories."""
    rows = [
        {
            "State_Abbr": abbr,
            "state_fips": fips,
            "state_full": _STATE_FULL_NAMES[abbr],
            "ocd_id": _state_ocd_id(abbr),
            "is_territory": abbr in TERRITORY_ABBRS,
        }
        for abbr, fips in sorted(STATE_ABBR_TO_FIPS.items())
    ]
    return apply_arrow_schema(pd.DataFrame(rows), DIM_STATE_SCHEMA)


def _load_ct_town_pairs() -> pd.DataFrame:
    if not _CT_TOWN_BRIDGE_ASSET.is_file():
        return pd.DataFrame(columns=["county_fips_2020", "county_fips_2022", "town_name"])
    df = pd.read_csv(_CT_TOWN_BRIDGE_ASSET, dtype=str)
    out = pd.DataFrame(
        {
            "county_fips_2020": df["legacy_cousub_fips"].astype(str).str.strip().str.slice(0, 5),
            "county_fips_2022": df["planning_region_fips"].astype(str).str.strip().str.zfill(5),
            "town_name": df["town_name"].astype(str).str.strip(),
        }
    )
    return out


def build_county_dimensions_and_bridge(
    data_dir: Path,
    *,
    extra_roots: Sequence[Path] = (),
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build ``dim_county_2020``, ``dim_county_2022``, and ``bridge_county_2020_2022``."""
    base = Path(data_dir).resolve()
    search_roots = [base, *(Path(r).resolve() for r in extra_roots if Path(r).is_dir())]

    names_2020: dict[str, str] = dict(_CT_LEGACY_COUNTIES)
    names_2022: dict[str, str] = dict(_CT_PLANNING_REGIONS)
    codes_2020: set[str] = set(_CT_LEGACY_COUNTIES)
    codes_2022: set[str] = set(_CT_PLANNING_REGIONS)
    override_2020: set[str] = set()
    pair_types: dict[tuple[str, str], str] = {}

    # 1. Packaged historical overrides (Bedford City 51515->51019, Shannon SD 46113->46102, etc.)
    overrides = load_historical_overrides()
    for rec in overrides.to_dict(orient="records"):
        c20 = str(rec.get("county_fips_2020") or "").strip()
        c22 = str(rec.get("county_fips_2022") or "").strip()
        jname = str(rec.get("jurisdiction_name") or "").strip()
        if len(c20) == 5 and c20.isdigit():
            codes_2020.add(c20)
            if jname and c20 not in names_2020:
                names_2020[c20] = jname.title()
        if len(c22) == 5 and c22.isdigit():
            codes_2022.add(c22)
        if len(c20) == 5 and c20.isdigit() and len(c22) == 5 and c22.isdigit():
            if c20 != c22:
                override_2020.add(c20)
                if c20 == "51515" and c22 == "51019":
                    pair_types[(c20, c22)] = "merged_bedford"
                else:
                    pair_types[(c20, c22)] = "renamed_1to1"
            else:
                pair_types.setdefault((c20, c22), "unchanged")

    # 2. Core eavs_geo_bridge.parquet
    geo_bridge_path = base / "cleaned" / "eavs_geo_bridge.parquet"
    if geo_bridge_path.is_file():
        gb = pd.read_parquet(geo_bridge_path)
        c20_s = (
            normalize_county_fips(gb["county_fips_2020"])
            if "county_fips_2020" in gb.columns
            else pd.Series(pd.NA, index=gb.index, dtype="string")
        )
        c22_s = (
            normalize_county_fips(gb["county_fips_2022"])
            if "county_fips_2022" in gb.columns
            else pd.Series(pd.NA, index=gb.index, dtype="string")
        )
        for v20 in c20_s.dropna().unique().tolist():
            codes_2020.add(str(v20))
        for v22 in c22_s.dropna().unique().tolist():
            codes_2022.add(str(v22))
        for v20, v22 in zip(c20_s.tolist(), c22_s.tolist(), strict=True):
            if pd.isna(v20) or pd.isna(v22):
                continue
            k = (str(v20), str(v22))
            if k not in pair_types:
                if k[0] == k[1]:
                    pair_types[k] = "unchanged"
                elif k[0].startswith("09") and k[1].startswith("09"):
                    pair_types[k] = "split_m2m_ct_towns"
                else:
                    pair_types[k] = "renamed_1to1"

    # 3. Enrich county names & coverage from core external Parquets and optional crosswalks
    candidate_sources: tuple[tuple[Path | None, str, str | None], ...] = (
        (base / "external" / "county_cvap_5yr.parquet", "county_fips_2022", None),
        (base / "external" / "openfema_disasters.parquet", "county_fips_2020", None),
        (
            base / "external" / "usda_ers" / "processed" / "RUCC" / "2023.parquet",
            "county_fips",
            "jurisdiction_name",
        ),
        (
            base / "external" / "usda_ers" / "processed" / "UIC" / "2024.parquet",
            "county_fips",
            "jurisdiction_name",
        ),
        (
            _discover_first(search_roots, ("county_to_cd_vap_weights.parquet",)),
            "county_fips_2022",
            "county_name",
        ),
        (
            _discover_first(
                search_roots,
                ("rel2020_cd119_county_2020.parquet", "rel2020_cd118_county_2020.parquet"),
            ),
            "county_fips_2020",
            "county_name",
        ),
    )
    for src_path, fips_col, name_col in candidate_sources:
        if src_path is None or not src_path.is_file():
            continue
        cols_to_read = [fips_col] + ([name_col] if name_col else [])
        try:
            df = pd.read_parquet(src_path, columns=cols_to_read)
        except Exception:
            continue
        fips_norm = normalize_county_fips(df[fips_col])
        name_vals = (
            clean_opt_str(df[name_col]).tolist()
            if (name_col and name_col in df.columns)
            else [None] * len(df)
        )
        is_2020 = fips_col == "county_fips_2020"
        for code, cname in zip(fips_norm.tolist(), name_vals, strict=True):
            if pd.isna(code):
                continue
            code_s = str(code)
            if code_s[:2] not in STATE_FIPS_TO_ABBR:
                continue
            clean_cname = (
                str(cname).replace(" (part)", "").strip() if cname and not pd.isna(cname) else None
            )
            if is_2020:
                codes_2020.add(code_s)
                if clean_cname and code_s not in names_2020:
                    names_2020[code_s] = clean_cname
                if not code_s.startswith("09") and code_s not in override_2020:
                    codes_2022.add(code_s)
                    pair_types.setdefault((code_s, code_s), "unchanged")
                    if clean_cname and code_s not in names_2022:
                        names_2022[code_s] = clean_cname
            else:
                codes_2022.add(code_s)
                if clean_cname and code_s not in names_2022:
                    names_2022[code_s] = clean_cname
                if not code_s.startswith("09"):
                    codes_2020.add(code_s)
                    pair_types.setdefault((code_s, code_s), "unchanged")
                    if clean_cname and code_s not in names_2020:
                        names_2020[code_s] = clean_cname

    # 4. Exact 169-town Connecticut bitemporal bridge (legacy counties <-> Planning Regions)
    ct_towns = _load_ct_town_pairs()
    ct_pair_counts: dict[tuple[str, str], int] = {}
    ct_2020_totals: dict[str, int] = {}
    expected_ct_pairs_by_2020: dict[str, set[str]] = {}
    ct_voter_shares: dict[tuple[str, str], float] = {}
    if not ct_towns.empty:
        grouped = (
            ct_towns.groupby(["county_fips_2020", "county_fips_2022"], as_index=False)
            .size()
            .rename(columns={"size": "n"})
        )
        for rec in grouped.to_dict(orient="records"):
            k = (str(rec["county_fips_2020"]), str(rec["county_fips_2022"]))
            n = int(rec["n"])
            ct_pair_counts[k] = n
            ct_2020_totals[k[0]] = ct_2020_totals.get(k[0], 0) + n
            expected_ct_pairs_by_2020.setdefault(k[0], set()).add(k[1])
            codes_2020.add(k[0])
            codes_2022.add(k[1])
            pair_types[k] = "split_m2m_ct_towns"

    # Compute exact CT town registered-voter weights from latest Core EAVS cycle when available.
    # Require complete town & Planning-Region coverage for a given 2020 legacy county so partial
    # EAVS coverage never mixes voter shares with town shares and violates partition-of-unity.
    ts_path = base / "cleaned" / "timeseries.parquet"
    if ts_path.is_file() and geo_bridge_path.is_file():
        try:
            ts_ct = pd.read_parquet(
                ts_path, columns=["eavs_row_id", "Year", "State_Abbr", "regist_tot"]
            )
            gb_ct = pd.read_parquet(
                geo_bridge_path, columns=["eavs_row_id", "county_fips_2020", "county_fips_2022"]
            )
            ct_m = ts_ct.loc[ts_ct["State_Abbr"].astype("string").str.upper() == "CT"].merge(
                gb_ct, on="eavs_row_id", how="inner"
            )
            if not ct_m.empty:
                ct_m["Year"] = pd.to_numeric(ct_m["Year"], errors="coerce")
                ct_m["regist_tot"] = pd.to_numeric(ct_m["regist_tot"], errors="coerce")
                ct_m = ct_m.dropna(
                    subset=["Year", "county_fips_2020", "county_fips_2022", "regist_tot"]
                )
                ct_m = ct_m.loc[ct_m["regist_tot"] > 0.0]
                if not ct_m.empty:
                    latest_yr = int(ct_m["Year"].max())
                    ct_latest = ct_m.loc[ct_m["Year"] == latest_yr].copy()
                    ct_latest["county_fips_2020"] = normalize_county_fips(
                        ct_latest["county_fips_2020"]
                    )
                    ct_latest["county_fips_2022"] = normalize_county_fips(
                        ct_latest["county_fips_2022"]
                    )
                    ct_latest = ct_latest.dropna(subset=["county_fips_2020", "county_fips_2022"])
                    obs_towns_by_2020 = (
                        ct_latest.groupby("county_fips_2020")["eavs_row_id"].nunique().to_dict()
                    )
                    obs_pairs_by_2020: dict[str, set[str]] = {}
                    for c20_val, c22_val in zip(
                        ct_latest["county_fips_2020"], ct_latest["county_fips_2022"], strict=False
                    ):
                        obs_pairs_by_2020.setdefault(str(c20_val), set()).add(str(c22_val))
                    complete_ct_2020 = {
                        c20
                        for c20, exp_c22 in expected_ct_pairs_by_2020.items()
                        if obs_pairs_by_2020.get(c20) == exp_c22
                        and int(obs_towns_by_2020.get(c20, 0)) >= ct_2020_totals.get(c20, 0)
                    }
                    ct_complete = ct_latest.loc[
                        ct_latest["county_fips_2020"].isin(complete_ct_2020)
                    ]
                    if not ct_complete.empty:
                        vg = ct_complete.groupby(
                            ["county_fips_2020", "county_fips_2022"], as_index=False
                        )["regist_tot"].sum()
                        vtot = vg.groupby("county_fips_2020")["regist_tot"].transform("sum")
                        vg["vshare"] = vg["regist_tot"] / vtot
                        for rec in vg.to_dict(orient="records"):
                            ct_voter_shares[
                                (str(rec["county_fips_2020"]), str(rec["county_fips_2022"]))
                            ] = float(rec["vshare"])
        except Exception:
            pass

    # Build dim_county_2020
    rows_2020 = []
    for code in sorted(c for c in codes_2020 if len(c) == 5 and c[:2] in STATE_FIPS_TO_ABBR):
        st_fips = code[:2]
        rows_2020.append(
            {
                "county_fips_2020": code,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR[st_fips],
                "county_name": names_2020.get(code),
                "is_ct_legacy_county": code in _CT_LEGACY_COUNTIES,
                "is_historical_override": code in override_2020,
            }
        )
    dim_2020 = apply_arrow_schema(pd.DataFrame(rows_2020), DIM_COUNTY_2020_SCHEMA)

    # Build dim_county_2022
    rows_2022 = []
    for code in sorted(c for c in codes_2022 if len(c) == 5 and c[:2] in STATE_FIPS_TO_ABBR):
        st_fips = code[:2]
        rows_2022.append(
            {
                "county_fips_2022": code,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR[st_fips],
                "county_name": names_2022.get(code),
                "is_ct_planning_region": code in _CT_PLANNING_REGIONS,
            }
        )
    dim_2022 = apply_arrow_schema(pd.DataFrame(rows_2022), DIM_COUNTY_2022_SCHEMA)

    # Build bridge_county_2020_2022
    valid_2020 = set(dim_2020["county_fips_2020"].tolist())
    valid_2022 = set(dim_2022["county_fips_2022"].tolist())
    bridge_rows = []
    for (c20, c22), rtype in sorted(pair_types.items()):
        if c20 not in valid_2020 or c22 not in valid_2022:
            continue
        town_cnt = ct_pair_counts.get((c20, c22))
        tot_2020 = ct_2020_totals.get(c20)
        town_share = (
            float(town_cnt) / float(tot_2020)
            if (town_cnt is not None and tot_2020 and tot_2020 > 0)
            else (1.0 if rtype in {"unchanged", "renamed_1to1", "merged_bedford"} else None)
        )
        voter_share = ct_voter_shares[(c20, c22)] if (c20, c22) in ct_voter_shares else town_share
        bridge_rows.append(
            {
                "county_fips_2020": c20,
                "county_fips_2022": c22,
                "State_Abbr": STATE_FIPS_TO_ABBR[c22[:2]],
                "bitemporal_relation_type": rtype,
                "ct_town_count": town_cnt,
                "town_share_of_2020_county": town_share,
                "voter_share_of_2020_county": voter_share,
            }
        )
    bridge_df = apply_arrow_schema(pd.DataFrame(bridge_rows), BRIDGE_COUNTY_2020_2022_SCHEMA)
    return dim_2020, dim_2022, bridge_df


def _seed_statutory_cd_records(col_key: str) -> dict[str, dict[str, Any]]:
    """Seed canonical 2020-apportionment congressional districts (435 voting + 6 non-voting)."""
    records: dict[str, dict[str, Any]] = {}
    for st_fips, seat_count in sorted(_APPORTIONMENT_2020_SEATS.items()):
        abbr = STATE_FIPS_TO_ABBR[st_fips]
        state_full = _STATE_FULL_NAMES[abbr]
        if seat_count == 1:
            canon = f"{st_fips}00"
            records[canon] = {
                col_key: canon,
                "State_Abbr": abbr,
                "state_fips": st_fips,
                "cd_code": "00",
                "cd_name": f"Congressional District (at Large), {state_full}",
                "hud_cd_geoid": _hud_cd_alias(canon),
            }
        else:
            for district_num in range(1, seat_count + 1):
                code = f"{district_num:02d}"
                canon = f"{st_fips}{code}"
                records[canon] = {
                    col_key: canon,
                    "State_Abbr": abbr,
                    "state_fips": st_fips,
                    "cd_code": code,
                    "cd_name": f"Congressional District {district_num}, {state_full}",
                    "hud_cd_geoid": _hud_cd_alias(canon),
                }
    for st_fips, title in sorted(_NONVOTING_DELEGATE_DISTRICTS.items()):
        abbr = STATE_FIPS_TO_ABBR[st_fips]
        state_full = _STATE_FULL_NAMES[abbr]
        canon = f"{st_fips}98"
        records[canon] = {
            col_key: canon,
            "State_Abbr": abbr,
            "state_fips": st_fips,
            "cd_code": "98",
            "cd_name": f"{title}, {state_full}",
            "hud_cd_geoid": _hud_cd_alias(canon),
        }
    return records


def build_cd_dimension(
    congress: int,
    data_dir: Path,
    *,
    extra_roots: Sequence[Path] = (),
) -> pd.DataFrame:
    """Build single-PK ``dim_cd_118``, ``dim_cd_119``, or ``dim_cd_120`` from statutory 441 CDs."""
    if congress not in (118, 119, 120):
        raise ValueError(f"Unsupported congress for CD dimension: {congress!r}")
    col_key = f"cd_geoid_{congress}"
    schema_map = {118: DIM_CD_118_SCHEMA, 119: DIM_CD_119_SCHEMA, 120: DIM_CD_120_SCHEMA}
    schema = schema_map[congress]
    base = Path(data_dir).resolve()
    search_roots = [base, *(Path(r).resolve() for r in extra_roots if Path(r).is_dir())]

    records: dict[str, dict[str, Any]] = _seed_statutory_cd_records(col_key)
    seeded_keys: frozenset[str] = frozenset(records.keys())
    enriched_names: set[str] = set()

    def _ingest_frame(df: pd.DataFrame, cd_col: str, name_col: str | None) -> None:
        if df.empty or cd_col not in df.columns:
            return
        names = (
            clean_opt_str(df[name_col]).tolist()
            if (name_col and name_col in df.columns)
            else [None] * len(df)
        )
        for raw_cd, cname in zip(df[cd_col].tolist(), names, strict=True):
            canon = _canonical_census_cd_geoid(str(raw_cd) if not pd.isna(raw_cd) else "")
            if canon is None or canon.endswith("ZZ") or canon not in seeded_keys:
                continue
            st_fips = canon[:2]
            if st_fips not in STATE_FIPS_TO_ABBR:
                continue
            rec = records[canon]
            clean_name = str(cname).strip() if cname and not pd.isna(cname) else None
            if clean_name and canon not in enriched_names:
                state_full = _STATE_FULL_NAMES[STATE_FIPS_TO_ABBR[st_fips]]
                if state_full.lower() not in clean_name.lower():
                    clean_name = f"{clean_name}, {state_full}"
                rec["cd_name"] = clean_name
                enriched_names.add(canon)

    # Prefer block-VAP crosswalk, then Census rel2020 county-CD crosswalks.
    vap_path = _discover_first(search_roots, ("county_to_cd_vap_weights.parquet",))
    if vap_path is not None:
        vdf = pd.read_parquet(vap_path)
        if "congress" in vdf.columns:
            vdf = vdf.loc[pd.to_numeric(vdf["congress"], errors="coerce") == congress]
        _ingest_frame(vdf, "cd_geoid", "cd_name")

    rel_patterns = (
        ("rel2020_cd118_county_2020.parquet",)
        if congress == 118
        else (
            ("rel2020_cd120_county_2022.parquet", "rel2020_cd120_county_2020.parquet")
            if congress == 120
            else ("rel2020_cd119_county_2022.parquet", "rel2020_cd119_county_2020.parquet")
        )
    )
    for pat in rel_patterns:
        rpath = _discover_first(search_roots, (pat,))
        if rpath is not None:
            rdf = pd.read_parquet(rpath)
            cd_col = col_key if col_key in rdf.columns else "cd_geoid"
            _ingest_frame(rdf, cd_col, "cd_name")

    # Normalize State_Abbr strictly to canonical 56 EAVS units
    rows = [records[k] for k in sorted(records)]
    df_out = apply_arrow_schema(pd.DataFrame(rows), schema)
    if not df_out.empty:
        df_out["State_Abbr"] = normalize_state_abbr(df_out["State_Abbr"])
    return df_out


def build_all_dimensions(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    out_dir: Path | None = None,
    verify_odcs: bool = True,
) -> dict[str, dict[str, Any]]:
    """Build all 7 L2 dimension & bitemporal bridge anchor Parquets with receipts & ODCS checks."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    target_dir = default_dimensions_dir(base) if out_dir is None else Path(out_dir).resolve()
    target_dir.mkdir(parents=True, exist_ok=True)

    dim_state = build_dim_state()
    dim_2020, dim_2022, bridge_df = build_county_dimensions_and_bridge(
        base, extra_roots=extra_roots
    )
    dim_cd118 = build_cd_dimension(118, base, extra_roots=extra_roots)
    dim_cd119 = build_cd_dimension(119, base, extra_roots=extra_roots)
    dim_cd120 = build_cd_dimension(120, base, extra_roots=extra_roots)

    frames: tuple[tuple[str, pd.DataFrame], ...] = (
        ("dim_state", dim_state),
        ("dim_county_2020", dim_2020),
        ("dim_county_2022", dim_2022),
        ("dim_cd_118", dim_cd118),
        ("dim_cd_119", dim_cd119),
        ("dim_cd_120", dim_cd120),
        ("bridge_county_2020_2022", bridge_df),
    )

    results: dict[str, dict[str, Any]] = {}
    for key, df in frames:
        spec = DATASET_SPECS[key]
        pq_path, rec_path = write_parquet_with_receipt(
            df,
            target_dir / (spec.physical_name or f"{spec.table_name}.parquet"),
            source_urls=["local://eavs_geo_bridge+packaged_assets"],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
        )
        if verify_odcs:
            contract = build_odcs_contract_from_parquet(pq_path, spec)
            assert_odcs_arrow_parity(pq_path, contract)
        results[key] = {
            "parquet_path": pq_path,
            "receipt_path": rec_path,
            "row_count": len(df),
            "col_count": len(df.columns),
        }
        logger.info(f"Built {key}: {pq_path} ({len(df):,} rows, {len(df.columns)} cols)")

    logger.success(f"Built 7 L2 dimension/bridge anchor table(s) -> {target_dir}")
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build L2 single-PK dimension anchors and bitemporal county bridge Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--extra-root", dest="extra_roots", action="append", type=Path, default=[])
    parser.add_argument("--out-dir", type=Path, default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    build_all_dimensions(
        data_dir=args.data_dir,
        extra_roots=tuple(args.extra_roots or ()),
        out_dir=args.out_dir,
    )


if __name__ == "__main__":
    main()
