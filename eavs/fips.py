"""FIPS normalization, WI county parsing, row IDs, and geography resolution for EAVS."""

from __future__ import annotations

from collections.abc import Sequence
import csv
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
import re

import pandas as pd
import pyarrow as pa

from eavs.io import clean_opt_str, clean_opt_str_scalar, is_exact_int_array, to_arrow_string

# Canonical 56 EAVS jurisdictions (50 states + DC + PR + AS/GU/MP/VI).
STATE_FIPS_TO_ABBR: dict[str, str] = {
    "01": "AL",
    "02": "AK",
    "04": "AZ",
    "05": "AR",
    "06": "CA",
    "08": "CO",
    "09": "CT",
    "10": "DE",
    "11": "DC",
    "12": "FL",
    "13": "GA",
    "15": "HI",
    "16": "ID",
    "17": "IL",
    "18": "IN",
    "19": "IA",
    "20": "KS",
    "21": "KY",
    "22": "LA",
    "23": "ME",
    "24": "MD",
    "25": "MA",
    "26": "MI",
    "27": "MN",
    "28": "MS",
    "29": "MO",
    "30": "MT",
    "31": "NE",
    "32": "NV",
    "33": "NH",
    "34": "NJ",
    "35": "NM",
    "36": "NY",
    "37": "NC",
    "38": "ND",
    "39": "OH",
    "40": "OK",
    "41": "OR",
    "42": "PA",
    "44": "RI",
    "45": "SC",
    "46": "SD",
    "47": "TN",
    "48": "TX",
    "49": "UT",
    "50": "VT",
    "51": "VA",
    "53": "WA",
    "54": "WV",
    "55": "WI",
    "56": "WY",
    "60": "AS",
    "66": "GU",
    "69": "MP",
    "72": "PR",
    "78": "VI",
}
STATE_ABBR_TO_FIPS: dict[str, str] = {abbr: fips for fips, abbr in STATE_FIPS_TO_ABBR.items()}
EAVS_STATE_ABBRS: frozenset[str] = frozenset(STATE_ABBR_TO_FIPS)

STATE_FULL_FIXES: dict[str, str] = {
    "AMERICAN SAOMOA": "AMERICAN SAMOA",
    "VIRGIN ISLANDS": "U.S. VIRGIN ISLANDS",
}
_NULL_TOKENS = frozenset({"", "nan", "none", "<na>", "0<na>", "na", "null"})
_ASSETS_DIR = Path(__file__).parent / "assets"
_CT_CROSSWALK_PATH = _ASSETS_DIR / "ct_town_planning_region_fips.csv"
HISTORICAL_OVERRIDES_PATH: Path = _ASSETS_DIR / "historical_geo_overrides.csv"

GEO_RESOLUTIONS: frozenset[str] = frozenset(
    {
        "county",
        "municipality_single_county",
        "multi_county",
        "municipal_board",
        "statewide",
        "territory_statewide",
        "unmapped",
    }
)
TERRITORY_ABBRS: frozenset[str] = frozenset({"AS", "GU", "MP", "PR", "VI"})

# Synthetic EAC county prefix for 5 Maine unorganized territories (2309999901..2309999905).
SYNTHETIC_COUNTY_PREFIXES: frozenset[str] = frozenset({"23099"})

_REQUIRED_OVERRIDE_COLS: tuple[str, ...] = (
    "state_abbr",
    "jurisdiction_name",
    "min_year",
    "max_year",
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
    "notes",
)
_FIPS5_RE = re.compile(r"^\d{5}$")


@dataclass(frozen=True)
class GeoOverride:
    """Validated historical geography override entry from `historical_geo_overrides.csv`."""

    min_year: int
    max_year: int
    canonical_geo_id: str
    county_fips_2020: str | None
    county_fips_2022: str | None
    geo_resolution: str


def load_historical_overrides(path: Path = HISTORICAL_OVERRIDES_PATH) -> pd.DataFrame:
    """Load and validate the curated historical EAVS geography override table (single owner)."""
    df = pd.read_csv(path, dtype=str, keep_default_na=True)
    missing = [col for col in _REQUIRED_OVERRIDE_COLS if col not in df.columns]
    if missing:
        raise ValueError(f"historical_geo_overrides CSV missing column(s): {missing}")

    out = df.loc[:, list(_REQUIRED_OVERRIDE_COLS)].copy()
    out["state_abbr"] = out["state_abbr"].astype("string").str.strip().str.upper()
    out["jurisdiction_name"] = out["jurisdiction_name"].astype("string").str.strip().str.upper()
    out["canonical_geo_id"] = out["canonical_geo_id"].astype("string").str.strip()
    out["geo_resolution"] = out["geo_resolution"].astype("string").str.strip()
    out["county_fips_2020"] = clean_opt_str(out["county_fips_2020"])
    out["county_fips_2022"] = clean_opt_str(out["county_fips_2022"])
    out["notes"] = clean_opt_str(out["notes"])
    for ycol in ("min_year", "max_year"):
        raw_y = out[ycol].astype("string").str.strip()
        if raw_y.isna().any() or (raw_y == "").any():
            raise ValueError(
                f"historical_geo_overrides column '{ycol}' contains empty/null values."
            )
        num_y = pd.to_numeric(raw_y, errors="raise")
        if num_y.isna().any() or not is_exact_int_array(num_y):
            raise ValueError(
                f"historical_geo_overrides column '{ycol}' contains non-integer values."
            )
        out[ycol] = num_y.astype("Int64").astype(pd.ArrowDtype(pa.int64()))

    for col in ("state_abbr", "jurisdiction_name", "canonical_geo_id", "geo_resolution"):
        if out[col].isna().any() or (out[col] == "").any():
            raise ValueError(f"historical_geo_overrides column '{col}' contains empty/null values.")
        out[col] = out[col].astype(pd.ArrowDtype(pa.string()))

    if (out["min_year"] > out["max_year"]).any():
        raise ValueError("historical_geo_overrides contains row(s) with min_year > max_year.")

    bad_res = sorted(set(out["geo_resolution"].tolist()) - GEO_RESOLUTIONS)
    if bad_res:
        raise ValueError(f"historical_geo_overrides contains invalid geo_resolution: {bad_res}")

    for fcol in ("county_fips_2020", "county_fips_2022"):
        non_null = out[fcol].dropna().tolist()
        bad_fips = [v for v in non_null if not _FIPS5_RE.match(str(v))]
        if bad_fips:
            raise ValueError(f"historical_geo_overrides '{fcol}' has non-5-digit FIPS: {bad_fips}")

    # Ensure year intervals do not overlap for any (state_abbr, jurisdiction_name).
    for key, grp in out.groupby(["state_abbr", "jurisdiction_name"], sort=False):
        intervals = sorted(zip(grp["min_year"].tolist(), grp["max_year"].tolist(), strict=True))
        for (_, prev_max), (curr_min, _) in zip(intervals, intervals[1:], strict=False):
            if curr_min <= prev_max:
                raise ValueError(f"Overlapping override year intervals for {key}: {intervals}")

    return out


def index_historical_overrides(
    overrides_df: pd.DataFrame,
) -> dict[tuple[str, str], list[GeoOverride]]:
    """Index validated override rows by `(state_abbr, jurisdiction_name)` for O(1) lookup."""
    index: dict[tuple[str, str], list[GeoOverride]] = {}
    for row in overrides_df.itertuples(index=False):
        key = (str(row.state_abbr), str(row.jurisdiction_name))
        entry = GeoOverride(
            min_year=int(row.min_year),
            max_year=int(row.max_year),
            canonical_geo_id=str(row.canonical_geo_id),
            county_fips_2020=clean_opt_str_scalar(row.county_fips_2020),
            county_fips_2022=clean_opt_str_scalar(row.county_fips_2022),
            geo_resolution=str(row.geo_resolution),
        )
        index.setdefault(key, []).append(entry)
    return index


def match_historical_override(
    override_index: dict[tuple[str, str], list[GeoOverride]],
    state_abbr: str,
    jname_upper: str,
    year: int | None = None,
) -> GeoOverride | None:
    """Match an override by `(state_abbr, jname_upper)` and optional `year`."""
    entries = override_index.get((state_abbr, jname_upper), ())
    if not entries:
        return None
    if year is not None:
        for entry in entries:
            if entry.min_year <= year <= entry.max_year:
                return entry
        return None
    if len(entries) == 1 and entries[0].min_year <= 2004 and entries[0].max_year >= 2030:
        return entries[0]
    return None


def _override_code_compatible(override: GeoOverride, code: str | None) -> bool:
    """Return True when `code` is absent or consistent with `override` (prevents 5-digit drift)."""
    if code is None or pd.isna(code):
        return True
    code_str = str(code)
    if code_str == override.canonical_geo_id:
        return True
    if override.geo_resolution == "municipal_board" and code_str == override.canonical_geo_id[:5]:
        return True
    # A town's own entry corrects a town code that belongs to another town in the state.
    if (
        override.geo_resolution == "municipality_single_county"
        and len(code_str) == 10
        and code_str[:2] == override.canonical_geo_id[:2]
        and not code_str.endswith("00000")
    ):
        return True
    if (
        override.geo_resolution in {"statewide", "territory_statewide"}
        and code_str == f"{override.canonical_geo_id}00000"
    ):
        return True
    county_codes = {
        v
        for v in (override.canonical_geo_id, override.county_fips_2020, override.county_fips_2022)
        if v is not None and len(v) == 5
    }
    if override.geo_resolution == "county" and code_str in {f"{v}00000" for v in county_codes}:
        return True
    return code_str in {
        v for v in (override.county_fips_2020, override.county_fips_2022) if v is not None
    }


def _build_override_registries(
    overrides_df: pd.DataFrame,
) -> tuple[dict[str, str | None], dict[tuple[str, str], str], dict[str, str]]:
    """Derive municipal-board and exact 10-digit synthetic-prefix maps from validated overrides."""
    place_to_county: dict[str, str | None] = {}
    name_to_place: dict[tuple[str, str], str] = {}
    synthetic_to_county: dict[str, str] = {}
    for row in overrides_df.itertuples(index=False):
        cid = str(row.canonical_geo_id)
        county_2022 = clean_opt_str_scalar(row.county_fips_2022)
        if str(row.geo_resolution) == "municipal_board" and cid.isdigit() and len(cid) == 10:
            place_to_county[cid] = county_2022
            name_to_place[(str(row.state_abbr), str(row.jurisdiction_name))] = cid
        elif (
            cid.isdigit()
            and len(cid) == 10
            and cid[:5] in SYNTHETIC_COUNTY_PREFIXES
            and county_2022 is not None
            and county_2022.isdigit()
            and len(county_2022) == 5
        ):
            synthetic_to_county[cid] = county_2022
    return place_to_county, name_to_place, synthetic_to_county


_DEFAULT_OVERRIDES_DF: pd.DataFrame = load_historical_overrides()
_DEFAULT_OVERRIDE_INDEX: dict[tuple[str, str], list[GeoOverride]] = index_historical_overrides(
    _DEFAULT_OVERRIDES_DF
)
(
    PLACE_TO_COUNTY_FIPS,
    MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS,
    SYNTHETIC_FIPS_TO_COUNTY_FIPS,
) = _build_override_registries(_DEFAULT_OVERRIDES_DF)

# Official 72 Wisconsin county FIPS codes (Census national_county2020.txt) plus St. Croix aliases.
WI_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADAMS": "55001",
    "ASHLAND": "55003",
    "BARRON": "55005",
    "BAYFIELD": "55007",
    "BROWN": "55009",
    "BUFFALO": "55011",
    "BURNETT": "55013",
    "CALUMET": "55015",
    "CHIPPEWA": "55017",
    "CLARK": "55019",
    "COLUMBIA": "55021",
    "CRAWFORD": "55023",
    "DANE": "55025",
    "DODGE": "55027",
    "DOOR": "55029",
    "DOUGLAS": "55031",
    "DUNN": "55033",
    "EAU CLAIRE": "55035",
    "FLORENCE": "55037",
    "FOND DU LAC": "55039",
    "FOREST": "55041",
    "GRANT": "55043",
    "GREEN": "55045",
    "GREEN LAKE": "55047",
    "IOWA": "55049",
    "IRON": "55051",
    "JACKSON": "55053",
    "JEFFERSON": "55055",
    "JUNEAU": "55057",
    "KENOSHA": "55059",
    "KEWAUNEE": "55061",
    "LA CROSSE": "55063",
    "LAFAYETTE": "55065",
    "LANGLADE": "55067",
    "LINCOLN": "55069",
    "MANITOWOC": "55071",
    "MARATHON": "55073",
    "MARINETTE": "55075",
    "MARQUETTE": "55077",
    "MENOMINEE": "55078",
    "MILWAUKEE": "55079",
    "MONROE": "55081",
    "OCONTO": "55083",
    "ONEIDA": "55085",
    "OUTAGAMIE": "55087",
    "OZAUKEE": "55089",
    "PEPIN": "55091",
    "PIERCE": "55093",
    "POLK": "55095",
    "PORTAGE": "55097",
    "PRICE": "55099",
    "RACINE": "55101",
    "RICHLAND": "55103",
    "ROCK": "55105",
    "RUSK": "55107",
    "ST. CROIX": "55109",
    "SAINT CROIX": "55109",
    "ST CROIX": "55109",
    "SAUK": "55111",
    "SAWYER": "55113",
    "SHAWANO": "55115",
    "SHEBOYGAN": "55117",
    "TAYLOR": "55119",
    "TREMPEALEAU": "55121",
    "VERNON": "55123",
    "VILAS": "55125",
    "WALWORTH": "55127",
    "WASHBURN": "55129",
    "WASHINGTON": "55131",
    "WAUKESHA": "55133",
    "WAUPACA": "55135",
    "WAUSHARA": "55137",
    "WINNEBAGO": "55139",
    "WOOD": "55141",
}
_WI_MULTI_COUNTY_RE = re.compile(r"\bMULTIPLE COUNTIES\b", re.IGNORECASE)
_WI_SINGLE_COUNTY_RE = re.compile(r"\s*-\s*([A-Z.\s']+?)\s+COUNTY\s*$", re.IGNORECASE)
_WI_BARE_COUNTY_RE = re.compile(r"^\s*([A-Z.\s']+?)\s+COUNTY\s*$", re.IGNORECASE)


@lru_cache(maxsize=1)
def load_ct_planning_region_map() -> dict[str, str]:
    """Load official Census mapping from CT 10-digit legacy town FIPS to 5-digit Planning Region."""
    with _CT_CROSSWALK_PATH.open("r", encoding="utf-8", newline="") as f:
        return {row["legacy_cousub_fips"]: row["planning_region_fips"] for row in csv.DictReader(f)}


@lru_cache(maxsize=1)
def load_ct_town_name_map() -> dict[str, str]:
    """Load official Census mapping from CT uppercase town name to 10-digit legacy COUSUB FIPS."""
    with _CT_CROSSWALK_PATH.open("r", encoding="utf-8", newline="") as f:
        return {
            row["town_name"].strip().upper(): row["legacy_cousub_fips"].strip()
            for row in csv.DictReader(f)
        }


def normalize_fips_scalar(raw: object) -> str | None:
    """Normalize a single raw EAVS FIPS value to a 2-, 5-, or 10-digit string or None."""
    if raw is None or pd.isna(raw):
        return None
    text = str(raw).strip()
    if text.lower() in _NULL_TOKENS:
        return None
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    if text.isdigit():
        if len(text) == 9:
            text = text.zfill(10)
        elif len(text) in (3, 4):
            text = text.zfill(5)
    return text


def normalize_fips_series(series: pd.Series) -> pd.Series:
    """Keep valid 2-, 5-, and 10-digit EAVS FIPS codes as nullable Arrow strings."""
    out = [normalize_fips_scalar(raw) for raw in series.tolist()]
    return pd.Series(out, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def parse_wi_county_fips(name: str | None) -> str | None:
    """Extract 5-digit WI county FIPS from single-county MCD or bare county jurisdiction names.

    Returns None for multi-county municipalities (`- MULTIPLE COUNTIES`), bare municipality
    names without a county suffix (e.g., 2004 `ABBOTSFORD`), or null inputs.
    """
    if name is None or pd.isna(name):
        return None
    text = str(name).strip()
    if not text or _WI_MULTI_COUNTY_RE.search(text):
        return None
    match = _WI_SINGLE_COUNTY_RE.search(text) or _WI_BARE_COUNTY_RE.match(text)
    if match is None:
        return None
    stem = " ".join(match.group(1).upper().split())
    return WI_COUNTY_NAME_TO_FIPS.get(stem)


def derive_county_fips(
    fips_series: pd.Series,
    state_abbr: pd.Series | None = None,
    jurisdiction_name: pd.Series | None = None,
    year: pd.Series | None = None,
    *,
    override_index: dict[tuple[str, str], list[GeoOverride]] | None = None,
) -> pd.Series:
    """Derive 5-digit county-equivalent FIPS (SSCCC) for county/ERS joins.

    Consults the single shared `historical_geo_overrides.csv` registry (matching year-bounded
    historical overrides when `year` is supplied and permanent overrides always), maps EAC
    PLACE-coded municipal boards and Maine synthetic `23099*` townships to their counties, maps
    Connecticut's 169 legacy town FIPS codes to 2022+ Census Planning Regions (09110–09190) for
    compatibility with USDA ERS 2023 RUCC / 2024 UIC, parses Wisconsin single-county MCDs
    (`" - <COUNTY> COUNTY"`) and bare WI counties when `jurisdiction_name` is provided, and
    returns NA for WI multi-county MCDs, 5-digit codes lacking state context, unmapped
    synthetic placeholders, and statewide pools.
    """
    active_overrides = _DEFAULT_OVERRIDE_INDEX if override_index is None else override_index
    norm = normalize_fips_series(fips_series)
    states = state_abbr.tolist() if state_abbr is not None else [None] * len(norm)
    jnames = jurisdiction_name.tolist() if jurisdiction_name is not None else [None] * len(norm)
    years_num = (
        pd.to_numeric(year, errors="coerce").tolist() if year is not None else [None] * len(norm)
    )
    ct_map = load_ct_planning_region_map()
    out: list[str | None] = []
    for code, st, jname, yr in zip(norm.tolist(), states, jnames, years_num, strict=True):
        st_up = str(st).strip().upper() if st is not None and not pd.isna(st) else None
        jname_up = str(jname).strip().upper() if jname is not None and not pd.isna(jname) else ""
        yr_int = int(yr) if yr is not None and not pd.isna(yr) else None
        if st_up == "WI":
            # WI uses 5-digit MCDs (and null FIPS for 15 dissolved 2012-2016 towns and
            # 2006-2010 county rows); always resolve via jurisdiction_name first.
            out.append(parse_wi_county_fips(jname))
            continue
        override = (
            match_historical_override(active_overrides, st_up, jname_up, yr_int)
            if st_up and jname_up
            else None
        )
        if override is not None and _override_code_compatible(override, code):
            out.append(override.county_fips_2022)
            continue
        if code is None or pd.isna(code) or not code.isdigit():
            out.append(None)
        elif len(code) == 10:
            if code in PLACE_TO_COUNTY_FIPS:
                out.append(PLACE_TO_COUNTY_FIPS[code])
            elif code in SYNTHETIC_FIPS_TO_COUNTY_FIPS:
                out.append(SYNTHETIC_FIPS_TO_COUNTY_FIPS[code])
            elif code in ct_map:
                out.append(ct_map[code])
            elif code[2:5] == "000" or code[:5] in SYNTHETIC_COUNTY_PREFIXES:
                out.append(None)
            else:
                out.append(code[:5])
        elif len(code) == 5:
            # 5-digit EAVS codes are ambiguous without state_abbr because WI uses 5-digit MCDs.
            out.append(
                None
                if st_up is None
                or code[2:5] == "000"
                or code.startswith("000")
                or code in SYNTHETIC_COUNTY_PREFIXES
                else code
            )
        else:
            out.append(None)
    return pd.Series(out, index=fips_series.index, dtype=pd.ArrowDtype(pa.string()))


def classify_geo_resolution(
    fips_code: str | None,
    state_abbr: str | None,
    jurisdiction_name: str | None = None,
    year: int | None = None,
    *,
    override_index: dict[tuple[str, str], list[GeoOverride]] | None = None,
) -> str:
    """Classify an EAVS jurisdiction into one of the 7 canonical `GEO_RESOLUTIONS` classes."""
    active_overrides = _DEFAULT_OVERRIDE_INDEX if override_index is None else override_index
    st_up = (
        str(state_abbr).strip().upper()
        if state_abbr is not None and not pd.isna(state_abbr)
        else ""
    )
    code = normalize_fips_scalar(fips_code)
    jname = (
        str(jurisdiction_name).strip()
        if jurisdiction_name is not None and not pd.isna(jurisdiction_name)
        else ""
    )

    if st_up in TERRITORY_ABBRS:
        return "territory_statewide"
    override = (
        match_historical_override(active_overrides, st_up, jname.upper(), year)
        if st_up and jname
        else None
    )
    if override is not None and _override_code_compatible(override, code):
        return override.geo_resolution
    if code is not None and code in PLACE_TO_COUNTY_FIPS:
        return "municipal_board"
    if st_up == "AK" or (
        code is not None
        and code.isdigit()
        and (
            len(code) == 2
            or (len(code) == 10 and code[2:5] == "000")
            or (len(code) == 5 and st_up != "WI" and (code[2:5] == "000" or code.startswith("000")))
        )
    ):
        return "statewide"
    if st_up == "WI":
        if jname and _WI_MULTI_COUNTY_RE.search(jname):
            return "multi_county"
        if jname and _WI_SINGLE_COUNTY_RE.search(jname) and parse_wi_county_fips(jname) is not None:
            return "municipality_single_county"
        if jname and _WI_BARE_COUNTY_RE.match(jname) and parse_wi_county_fips(jname) is not None:
            return "county"
        return "unmapped"
    if code is not None and code.isdigit() and len(code) == 10:
        if code in SYNTHETIC_FIPS_TO_COUNTY_FIPS:
            return "municipality_single_county"
        if code[:5] in SYNTHETIC_COUNTY_PREFIXES:
            return "unmapped"
        if code.endswith("00000"):
            return "county"
        return "municipality_single_county"
    if code is not None and code.isdigit() and len(code) == 5:
        if code in SYNTHETIC_COUNTY_PREFIXES:
            return "unmapped"
        return "county"
    return "unmapped"


def _sanitize_row_id_token(val: object, *, uppercase: bool = False) -> str:
    """Normalize a single `eavs_row_id` field before grouping (no blanks, newlines, or pipes)."""
    if val is None or pd.isna(val):
        return "NA"
    text = " ".join(str(val).split())
    if not text:
        return "NA"
    text = text.replace("|", "/").strip()
    if not text:
        return "NA"
    return text.upper() if uppercase else text


def assign_eavs_row_id(df: pd.DataFrame) -> pd.Series:
    """Assign deterministic intra-build 1:1 `eavs_row_id` strings across EAVS rows.

    Formats `{Year}|{State_Abbr}|{FIPSCode_or_NA}|{Jurisdiction_Name}|{occ}` where `occ`
    is a 1-based intra-build occurrence counter over sanitized `(Year, State_Abbr,
    FIPSCode, Jurisdiction_Name)` tokens so null/blank values, whitespace/newlines, and
    literal pipes are normalized before grouping and cannot collide.
    """
    required = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"assign_eavs_row_id missing required column(s): {missing}")
    if df.empty:
        return pd.Series([], index=df.index, dtype=pd.ArrowDtype(pa.string()))

    years_num = pd.to_numeric(df["Year"], errors="coerce").astype(pd.ArrowDtype(pa.int64()))
    year_tokens = [
        str(int(yr)) if yr is not None and not pd.isna(yr) else "NA" for yr in years_num.tolist()
    ]
    state_tokens = [_sanitize_row_id_token(v, uppercase=True) for v in df["State_Abbr"].tolist()]
    fips_norm = normalize_fips_series(df["FIPSCode"])
    fips_tokens = [_sanitize_row_id_token(v) for v in fips_norm.tolist()]
    jname_tokens = [_sanitize_row_id_token(v) for v in df["Jurisdiction_Name"].tolist()]

    key_frame = pd.DataFrame(
        {
            "Year": pd.Series(year_tokens, index=df.index, dtype=pd.ArrowDtype(pa.string())),
            "State_Abbr": pd.Series(state_tokens, index=df.index, dtype=pd.ArrowDtype(pa.string())),
            "FIPSCode": pd.Series(fips_tokens, index=df.index, dtype=pd.ArrowDtype(pa.string())),
            "Jurisdiction_Name": pd.Series(
                jname_tokens, index=df.index, dtype=pd.ArrowDtype(pa.string())
            ),
        },
        index=df.index,
    )
    occ = (
        key_frame.groupby(
            ["Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"],
            dropna=False,
            sort=False,
        ).cumcount()
        + 1
    )

    ids = [
        f"{yr}|{st}|{code}|{jn}|{int(cnt)}"
        for yr, st, code, jn, cnt in zip(
            year_tokens,
            state_tokens,
            fips_tokens,
            jname_tokens,
            occ.tolist(),
            strict=True,
        )
    ]
    return pd.Series(ids, index=df.index, dtype=pd.ArrowDtype(pa.string()))


_WHITESPACE_RE = re.compile(r"\s+")
_FOUR_TUPLE_COLS: tuple[str, ...] = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")


def has_valid_eavs_row_id(df: pd.DataFrame, *, require_unique: bool = True) -> bool:
    """Return True iff `df` has non-null, non-blank (and optionally unique) `eavs_row_id`."""
    if "eavs_row_id" not in df.columns:
        return False
    series = df["eavs_row_id"]
    if series.isna().any():
        return False
    stripped = series.astype("string").str.strip()
    if (stripped == "").any():
        return False
    return not require_unique or bool(stripped.is_unique)


def make_normalized_4tuple_key(df: pd.DataFrame) -> pd.Series:
    """Build canonical key from `(Year, State_Abbr, FIPSCode, Jurisdiction_Name)`."""
    missing = [col for col in _FOUR_TUPLE_COLS if col not in df.columns]
    if missing:
        raise ValueError(f"make_normalized_4tuple_key missing required column(s): {missing}")
    if df.empty:
        return pd.Series([], index=df.index, dtype=pd.ArrowDtype(pa.string()))

    years_num = pd.to_numeric(df["Year"], errors="coerce")
    years = [str(int(v)) if v is not None and not pd.isna(v) else "" for v in years_num.tolist()]
    states = [
        "" if v is None or pd.isna(v) else str(v).strip().upper() for v in df["State_Abbr"].tolist()
    ]
    fips_vals = [normalize_fips_scalar(v) or "" for v in df["FIPSCode"].tolist()]
    jnames = [
        "" if v is None or pd.isna(v) else _WHITESPACE_RE.sub(" ", str(v).strip()).upper()
        for v in df["Jurisdiction_Name"].tolist()
    ]
    keys = [
        f"{yr}\x1f{st}\x1f{code}\x1f{jn}"
        for yr, st, code, jn in zip(years, states, fips_vals, jnames, strict=True)
    ]
    return pd.Series(keys, index=df.index, dtype=pd.ArrowDtype(pa.string()))


def align_by_eavs_row_id_or_4tuple(
    left_df: pd.DataFrame,
    right_df: pd.DataFrame,
    *,
    value_cols: Sequence[str],
    require_unique_right: bool = True,
    allow_left_duplicates: bool = False,
) -> pd.DataFrame:
    """Align `value_cols` from `right_df` onto `left_df.index` via `eavs_row_id` or 4-tuple.

    Uses `eavs_row_id` ONLY when `has_valid_eavs_row_id` holds on both sides (respecting
    `allow_left_duplicates` and `require_unique_right`); otherwise falls back to
    `make_normalized_4tuple_key`, raising `ValueError` on duplicate right keys when
    `require_unique_right=True`.
    """
    cols = list(value_cols)
    missing_vals = [c for c in cols if c not in right_df.columns]
    if missing_vals:
        raise ValueError(f"right_df missing requested value column(s): {missing_vals}")
    if not cols:
        return pd.DataFrame(index=left_df.index)

    use_row_id = has_valid_eavs_row_id(
        left_df, require_unique=not allow_left_duplicates
    ) and has_valid_eavs_row_id(right_df, require_unique=require_unique_right)

    if use_row_id:
        left_keys = left_df["eavs_row_id"].astype("string").str.strip()
        right_keys = right_df["eavs_row_id"].astype("string").str.strip()
    else:
        left_keys = make_normalized_4tuple_key(left_df)
        right_keys = make_normalized_4tuple_key(right_df)
        if require_unique_right and not right_keys.is_unique:
            raise ValueError(
                "right_df contains duplicate normalized 4-tuple keys; cannot align uniquely."
            )

    lookup = right_df.loc[:, cols].copy()
    lookup.index = pd.Index(right_keys.tolist())
    if not require_unique_right:
        lookup = lookup[~lookup.index.duplicated(keep="first")]
    aligned = lookup.reindex(left_keys.tolist())
    aligned.index = left_df.index
    return aligned


def normalize_state_full(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize State_Full spellings and assert one name per State_Abbr."""
    if "State_Full" not in df.columns:
        return df
    df["State_Full"] = to_arrow_string(df["State_Full"]).replace(STATE_FULL_FIXES)
    if "State_Abbr" in df.columns:
        bad = df.groupby("State_Abbr", dropna=True)["State_Full"].nunique()
        bad = bad[bad > 1]
        if not bad.empty:
            raise RuntimeError(f"Inconsistent State_Full for State_Abbr: {bad.to_dict()}")
    return df
