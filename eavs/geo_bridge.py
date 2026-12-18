"""Bitemporal EAVS geography bridge, `regist_tot` jump QA, and Duncan–Davis split bounds.

Maps every EAVS timeseries row (`2004–2024`) to:
- `eavs_row_id`: unique 1:1 intra-build foreign key back to `timeseries.parquet`
- `canonical_geo_id`: stable cross-cycle longitudinal entity identifier
- `county_fips_2020`: pre-2022 legacy/historical 5-digit county FIPS vintage (e.g., CT
  `09001–09015`, VA Bedford City `51515`, SD Shannon County `46113`)
- `county_fips_2022`: 2022+ modern 5-digit county / CT Planning Region vintage (e.g., CT
  `09110–09190`, VA Bedford County `51019`, SD Oglala Lakota County `46102`)
- `geo_resolution`: 7-class granularity enum (`eavs.fips.GEO_RESOLUTIONS`)
- `regist_tot_jump_flag`: consecutive-biennial-cycle (`year_diff == 2`) `regist_tot` jump QA flag
  (`> ±15%`, prior `>= 100`); flags single-cycle denominator jumps that can arise from AVR
  adoption, list maintenance purges, reporting-unit changes, or boundary shifts — NOT confirmed
  geographic boundary changes

Also provides VAP-weighted Duncan–Davis partial-identification bounds for splitting
county-level EAVS counts across congressional or legislative districts.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
import re

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.config import CLEANED_DATA_DIR
from eavs.fips import (
    _SYNTHETIC_COUNTY_PREFIXES,
    GEO_RESOLUTIONS,
    assign_eavs_row_id,
    classify_geo_resolution,
    derive_county_fips,
    load_ct_planning_region_map,
    normalize_fips_series,
)

OVERRIDES_PATH: Path = Path(__file__).parent / "assets" / "historical_geo_overrides.csv"
GEO_BRIDGE_PATH: Path = CLEANED_DATA_DIR / "eavs_geo_bridge.parquet"

PARQUET_KWARGS = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}

_REQUIRED_OVERRIDE_COLS = (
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
_SLUG_RE = re.compile(r"[^A-Z0-9]+")

# Official Census mapping from Connecticut's 169 town names to 10-digit legacy COUSUB GEOIDs
# (Census ct_cou_to_cousub_crosswalk.txt). Used as a fallback ONLY when a legacy input file
# truncated CT town FIPSCode to 5 digits (`09001–09015`) instead of 10-digit COUSUB codes.
CT_TOWN_NAME_TO_COUSUB_FIPS: dict[str, str] = {
    "ANDOVER TOWN": "0901301080",
    "ANSONIA TOWN": "0900901220",
    "ASHFORD TOWN": "0901501430",
    "AVON TOWN": "0900302060",
    "BARKHAMSTED TOWN": "0900502760",
    "BEACON FALLS TOWN": "0900903250",
    "BERLIN TOWN": "0900304300",
    "BETHANY TOWN": "0900904580",
    "BETHEL TOWN": "0900104720",
    "BETHLEHEM TOWN": "0900504930",
    "BLOOMFIELD TOWN": "0900305910",
    "BOLTON TOWN": "0901306260",
    "BOZRAH TOWN": "0901106820",
    "BRANFORD TOWN": "0900907310",
    "BRIDGEPORT TOWN": "0900108070",
    "BRIDGEWATER TOWN": "0900508210",
    "BRISTOL TOWN": "0900308490",
    "BROOKFIELD TOWN": "0900108980",
    "BROOKLYN TOWN": "0901509190",
    "BURLINGTON TOWN": "0900310100",
    "CANAAN TOWN": "0900510940",
    "CANTERBURY TOWN": "0901512130",
    "CANTON TOWN": "0900312270",
    "CHAPLIN TOWN": "0901513810",
    "CHESHIRE TOWN": "0900914160",
    "CHESTER TOWN": "0900714300",
    "CLINTON TOWN": "0900715350",
    "COLCHESTER TOWN": "0901115910",
    "COLEBROOK TOWN": "0900516050",
    "COLUMBIA TOWN": "0901316400",
    "CORNWALL TOWN": "0900517240",
    "COVENTRY TOWN": "0901317800",
    "CROMWELL TOWN": "0900718080",
    "DANBURY TOWN": "0900118500",
    "DARIEN TOWN": "0900118850",
    "DEEP RIVER TOWN": "0900719130",
    "DERBY TOWN": "0900919550",
    "DURHAM TOWN": "0900720810",
    "EAST GRANBY TOWN": "0900322070",
    "EAST HADDAM TOWN": "0900722280",
    "EAST HAMPTON TOWN": "0900722490",
    "EAST HARTFORD TOWN": "0900322630",
    "EAST HAVEN TOWN": "0900922910",
    "EAST LYME TOWN": "0901123400",
    "EAST WINDSOR TOWN": "0900324800",
    "EASTFORD TOWN": "0901521860",
    "EASTON TOWN": "0900123890",
    "ELLINGTON TOWN": "0901325360",
    "ENFIELD TOWN": "0900325990",
    "ESSEX TOWN": "0900726270",
    "FAIRFIELD TOWN": "0900126620",
    "FARMINGTON TOWN": "0900327600",
    "FRANKLIN TOWN": "0901129910",
    "GLASTONBURY TOWN": "0900331240",
    "GOSHEN TOWN": "0900532290",
    "GRANBY TOWN": "0900332640",
    "GREENWICH TOWN": "0900133620",
    "GRISWOLD TOWN": "0901133900",
    "GROTON TOWN": "0901134250",
    "GUILFORD TOWN": "0900934950",
    "HADDAM TOWN": "0900735230",
    "HAMDEN TOWN": "0900935650",
    "HAMPTON TOWN": "0901536000",
    "HARTFORD TOWN": "0900337070",
    "HARTLAND TOWN": "0900337140",
    "HARWINTON TOWN": "0900537280",
    "HEBRON TOWN": "0901337910",
    "KENT TOWN": "0900540290",
    "KILLINGLY TOWN": "0901540500",
    "KILLINGWORTH TOWN": "0900740710",
    "LEBANON TOWN": "0901142390",
    "LEDYARD TOWN": "0901142600",
    "LISBON TOWN": "0901143230",
    "LITCHFIELD TOWN": "0900543370",
    "LYME TOWN": "0901144210",
    "MADISON TOWN": "0900944560",
    "MANCHESTER TOWN": "0900344700",
    "MANSFIELD TOWN": "0901344910",
    "MARLBOROUGH TOWN": "0900345820",
    "MERIDEN TOWN": "0900946520",
    "MIDDLEBURY TOWN": "0900946940",
    "MIDDLEFIELD TOWN": "0900747080",
    "MIDDLETOWN TOWN": "0900747360",
    "MILFORD TOWN": "0900947535",
    "MONROE TOWN": "0900148620",
    "MONTVILLE TOWN": "0901148900",
    "MORRIS TOWN": "0900549460",
    "NAUGATUCK TOWN": "0900949950",
    "NEW BRITAIN TOWN": "0900350440",
    "NEW CANAAN TOWN": "0900150580",
    "NEW FAIRFIELD TOWN": "0900150860",
    "NEW HARTFORD TOWN": "0900551350",
    "NEW HAVEN TOWN": "0900952070",
    "NEW LONDON TOWN": "0901152350",
    "NEW MILFORD TOWN": "0900552630",
    "NEWINGTON TOWN": "0900352140",
    "NEWTOWN TOWN": "0900152980",
    "NORFOLK TOWN": "0900553470",
    "NORTH BRANFORD TOWN": "0900953890",
    "NORTH CANAAN TOWN": "0900554030",
    "NORTH HAVEN TOWN": "0900954870",
    "NORTH STONINGTON TOWN": "0901155500",
    "NORWALK TOWN": "0900156060",
    "NORWICH TOWN": "0901156270",
    "OLD LYME TOWN": "0901157040",
    "OLD SAYBROOK TOWN": "0900757320",
    "ORANGE TOWN": "0900957600",
    "OXFORD TOWN": "0900958300",
    "PLAINFIELD TOWN": "0901559980",
    "PLAINVILLE TOWN": "0900360120",
    "PLYMOUTH TOWN": "0900560750",
    "POMFRET TOWN": "0901561030",
    "PORTLAND TOWN": "0900761800",
    "PRESTON TOWN": "0901162150",
    "PROSPECT TOWN": "0900962290",
    "PUTNAM TOWN": "0901562710",
    "REDDING TOWN": "0900163480",
    "RIDGEFIELD TOWN": "0900163970",
    "ROCKY HILL TOWN": "0900365370",
    "ROXBURY TOWN": "0900565930",
    "SALEM TOWN": "0901166210",
    "SALISBURY TOWN": "0900566420",
    "SCOTLAND TOWN": "0901567400",
    "SEYMOUR TOWN": "0900967610",
    "SHARON TOWN": "0900567960",
    "SHELTON TOWN": "0900168170",
    "SHERMAN TOWN": "0900168310",
    "SIMSBURY TOWN": "0900368940",
    "SOMERS TOWN": "0901369220",
    "SOUTH WINDSOR TOWN": "0900371390",
    "SOUTHBURY TOWN": "0900969640",
    "SOUTHINGTON TOWN": "0900370550",
    "SPRAGUE TOWN": "0901171670",
    "STAFFORD TOWN": "0901372090",
    "STAMFORD TOWN": "0900173070",
    "STERLING TOWN": "0901573420",
    "STONINGTON TOWN": "0901173770",
    "STRATFORD TOWN": "0900174190",
    "SUFFIELD TOWN": "0900374540",
    "THOMASTON TOWN": "0900575730",
    "THOMPSON TOWN": "0901575870",
    "TOLLAND TOWN": "0901376290",
    "TORRINGTON TOWN": "0900576570",
    "TRUMBULL TOWN": "0900177200",
    "UNION TOWN": "0901377830",
    "VERNON TOWN": "0901378250",
    "VOLUNTOWN TOWN": "0901178600",
    "WALLINGFORD TOWN": "0900978740",
    "WARREN TOWN": "0900579510",
    "WASHINGTON TOWN": "0900579720",
    "WATERBURY TOWN": "0900980070",
    "WATERFORD TOWN": "0901180280",
    "WATERTOWN TOWN": "0900580490",
    "WEST HARTFORD TOWN": "0900382590",
    "WEST HAVEN TOWN": "0900982870",
    "WESTBROOK TOWN": "0900781680",
    "WESTON TOWN": "0900183430",
    "WESTPORT TOWN": "0900183500",
    "WETHERSFIELD TOWN": "0900384900",
    "WILLINGTON TOWN": "0901385950",
    "WILTON TOWN": "0900186370",
    "WINCHESTER TOWN": "0900586440",
    "WINDHAM TOWN": "0901586790",
    "WINDSOR LOCKS TOWN": "0900387070",
    "WINDSOR TOWN": "0900387000",
    "WOLCOTT TOWN": "0900987560",
    "WOODBRIDGE TOWN": "0900987700",
    "WOODBURY TOWN": "0900587910",
    "WOODSTOCK TOWN": "0901588190",
}


@dataclass(frozen=True)
class _GeoOverride:
    min_year: int
    max_year: int
    canonical_geo_id: str
    county_fips_2020: str | None
    county_fips_2022: str | None
    geo_resolution: str


def _clean_optional_str(val: object) -> str | None:
    if val is None or pd.isna(val):
        return None
    text = str(val).strip()
    return text if text else None


def load_historical_overrides(path: Path = OVERRIDES_PATH) -> pd.DataFrame:
    """Load and validate the curated historical EAVS geography override table."""
    df = pd.read_csv(path, dtype=str, keep_default_na=True)
    missing = [col for col in _REQUIRED_OVERRIDE_COLS if col not in df.columns]
    if missing:
        raise ValueError(f"historical_geo_overrides CSV missing column(s): {missing}")

    out = df.loc[:, list(_REQUIRED_OVERRIDE_COLS)].copy()
    out["state_abbr"] = out["state_abbr"].astype("string").str.strip().str.upper()
    out["jurisdiction_name"] = out["jurisdiction_name"].astype("string").str.strip().str.upper()
    out["canonical_geo_id"] = out["canonical_geo_id"].astype("string").str.strip()
    out["geo_resolution"] = out["geo_resolution"].astype("string").str.strip()
    out["county_fips_2020"] = pd.Series(
        [_clean_optional_str(v) for v in out["county_fips_2020"].tolist()],
        index=out.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    out["county_fips_2022"] = pd.Series(
        [_clean_optional_str(v) for v in out["county_fips_2022"].tolist()],
        index=out.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    out["notes"] = pd.Series(
        [_clean_optional_str(v) for v in out["notes"].tolist()],
        index=out.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    out["min_year"] = pd.to_numeric(out["min_year"], errors="raise").astype(
        pd.ArrowDtype(pa.int64())
    )
    out["max_year"] = pd.to_numeric(out["max_year"], errors="raise").astype(
        pd.ArrowDtype(pa.int64())
    )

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


def _index_overrides(overrides_df: pd.DataFrame) -> dict[tuple[str, str], list[_GeoOverride]]:
    index: dict[tuple[str, str], list[_GeoOverride]] = {}
    for row in overrides_df.itertuples(index=False):
        key = (str(row.state_abbr), str(row.jurisdiction_name))
        entry = _GeoOverride(
            min_year=int(row.min_year),
            max_year=int(row.max_year),
            canonical_geo_id=str(row.canonical_geo_id),
            county_fips_2020=_clean_optional_str(row.county_fips_2020),
            county_fips_2022=_clean_optional_str(row.county_fips_2022),
            geo_resolution=str(row.geo_resolution),
        )
        index.setdefault(key, []).append(entry)
    return index


def _match_override(
    override_index: dict[tuple[str, str], list[_GeoOverride]],
    state_abbr: str,
    jname_upper: str,
    year: int,
) -> _GeoOverride | None:
    for entry in override_index.get((state_abbr, jname_upper), ()):
        if entry.min_year <= year <= entry.max_year:
            return entry
    return None


def _name_slug(jname_upper: str) -> str:
    slug = _SLUG_RE.sub("_", jname_upper).strip("_")
    return slug or "UNKNOWN"


def flag_regist_tot_jumps(
    bridge_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    *,
    metric_col: str = "regist_tot",
    max_rel_jump: float = 0.15,
    min_prior_value: float = 100.0,
) -> pd.Series:
    """Flag consecutive-biennial-cycle jumps > ±15% in `regist_tot` on `canonical_geo_id`.

    Flags single-cycle jumps in `metric_col` (default `regist_tot`, > ±15% with
    `prior >= min_prior_value`), which can arise from Automatic Voter Registration (AVR)
    adoption, list maintenance purges, reporting-unit changes, or boundary shifts — NOT
    confirmed geographic boundary changes.

    Aggregates non-negative observations of `metric_col` to `(canonical_geo_id, Year)`,
    compares each observed cycle to the immediately preceding observed cycle for the same
    `canonical_geo_id`, and returns `True` ONLY when the two cycles are strictly consecutive
    biennial elections (`current_year - prior_year == 2`), `prior >= min_prior_value`, and
    `abs(current - prior) / prior > max_rel_jump`. Non-consecutive reporting gaps (e.g.,
    `2004 -> 2012` or `2016 -> 2020` with `2018` missing) evaluate to `False`.
    """
    if bridge_df.empty or metric_col not in ts_df.columns:
        return pd.Series(False, index=bridge_df.index, dtype=pd.ArrowDtype(pa.bool_()))

    if (
        "eavs_row_id" in bridge_df.columns
        and "eavs_row_id" in ts_df.columns
        and ts_df["eavs_row_id"].is_unique
    ):
        metric_map = ts_df.set_index("eavs_row_id")[metric_col]
        metric_vals = bridge_df["eavs_row_id"].map(metric_map)
    elif len(bridge_df) == len(ts_df) and bridge_df.index.equals(ts_df.index):
        metric_vals = ts_df[metric_col]
    else:
        raise ValueError(
            "flag_regist_tot_jumps requires unique 'eavs_row_id' in both DataFrames "
            "or identical index alignment between bridge_df and ts_df."
        )

    numeric = pd.to_numeric(metric_vals, errors="coerce").astype("float64")
    numeric = numeric.where(numeric >= 0.0)

    work = pd.DataFrame(
        {
            "canonical_geo_id": bridge_df["canonical_geo_id"].astype("string"),
            "Year": pd.to_numeric(bridge_df["Year"], errors="coerce").astype("Int64"),
            "_val": numeric,
        },
        index=bridge_df.index,
    )

    # Collapse same-(canonical_geo_id, Year) duplicates so same-year rows never compare against
    # each other as consecutive cycles.
    yearly = (
        work.groupby(["canonical_geo_id", "Year"], sort=True, dropna=False)["_val"]
        .sum(min_count=1)
        .reset_index()
    )
    observed = yearly.dropna(subset=["canonical_geo_id", "Year", "_val"]).sort_values(
        ["canonical_geo_id", "Year"], kind="mergesort"
    )
    if observed.empty:
        return pd.Series(False, index=bridge_df.index, dtype=pd.ArrowDtype(pa.bool_()))

    grouped_obs = observed.groupby("canonical_geo_id", sort=False)
    prior = grouped_obs["_val"].shift(1)
    prior_year = grouped_obs["Year"].shift(1)
    # Require strictly consecutive biennial cycles so multi-cycle reporting gaps
    # (e.g., 2004 -> 2012 or 2016 -> 2020) are never treated as single-cycle jumps.
    is_consecutive_biennial = (observed["Year"] - prior_year).eq(2).fillna(False)
    valid_prior = (
        prior.notna() & is_consecutive_biennial & (prior > 0.0) & (prior >= float(min_prior_value))
    )
    with np.errstate(divide="ignore", invalid="ignore"):
        rel_jump = np.where(valid_prior, (observed["_val"] - prior).abs() / prior, np.nan)
    # Guard exact boundary equality (e.g., 15.00% = 0.15) against IEEE-754 rounding drift.
    flagged = valid_prior & (rel_jump > float(max_rel_jump) + 1e-12)
    flag_lookup = pd.Series(
        flagged.fillna(False).to_numpy(dtype=bool),
        index=pd.MultiIndex.from_arrays([observed["canonical_geo_id"], observed["Year"]]),
    )
    row_keys = pd.MultiIndex.from_arrays([work["canonical_geo_id"], work["Year"]])
    mapped = row_keys.map(flag_lookup).fillna(False).astype(bool)
    return pd.Series(
        mapped.to_numpy(dtype=bool), index=bridge_df.index, dtype=pd.ArrowDtype(pa.bool_())
    )


def build_geo_bridge(
    ts: pd.DataFrame | None = None,
    *,
    out_path: Path | None = GEO_BRIDGE_PATH,
    overrides_path: Path = OVERRIDES_PATH,
    metric_col: str = "regist_tot",
    max_rel_jump: float = 0.15,
) -> pd.DataFrame:
    """Build the bitemporal EAVS geography bridge (`eavs_geo_bridge.parquet`)."""
    source_ts = (
        pd.read_parquet(CLEANED_DATA_DIR / "timeseries.parquet") if ts is None else ts.copy()
    )
    required_cols = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
    missing = [col for col in required_cols if col not in source_ts.columns]
    if missing:
        raise ValueError(f"build_geo_bridge input missing required column(s): {missing}")

    overrides_df = load_historical_overrides(overrides_path)
    override_index = _index_overrides(overrides_df)
    ct_map = load_ct_planning_region_map()

    years = pd.to_numeric(source_ts["Year"], errors="coerce").astype(pd.ArrowDtype(pa.int64()))
    states = pd.Series(
        [
            str(v).strip().upper() if v is not None and not pd.isna(v) else None
            for v in source_ts["State_Abbr"].tolist()
        ],
        index=source_ts.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    norm_fips = normalize_fips_series(source_ts["FIPSCode"])
    jnames = pd.Series(
        [
            str(v).strip() if v is not None and not pd.isna(v) else None
            for v in source_ts["Jurisdiction_Name"].tolist()
        ],
        index=source_ts.index,
        dtype=pd.ArrowDtype(pa.string()),
    )

    if (
        "eavs_row_id" in source_ts.columns
        and source_ts["eavs_row_id"].notna().all()
        and source_ts["eavs_row_id"].is_unique
    ):
        row_ids = source_ts["eavs_row_id"].astype(pd.ArrowDtype(pa.string()))
    else:
        row_ids = assign_eavs_row_id(
            pd.DataFrame(
                {
                    "Year": years,
                    "State_Abbr": states,
                    "FIPSCode": norm_fips,
                    "Jurisdiction_Name": jnames,
                },
                index=source_ts.index,
            )
        )

    derived_fips = derive_county_fips(norm_fips, states, jnames)

    canonical_ids: list[str] = []
    fips_2020: list[str | None] = []
    fips_2022: list[str | None] = []
    resolutions: list[str] = []

    for yr, st, code, jname, derived in zip(
        years.tolist(),
        states.tolist(),
        norm_fips.tolist(),
        jnames.tolist(),
        derived_fips.tolist(),
        strict=True,
    ):
        st_up = str(st) if st is not None and not pd.isna(st) else ""
        code_str = None if code is None or pd.isna(code) else str(code)
        jname_str = "" if jname is None or pd.isna(jname) else str(jname)
        jname_up = jname_str.upper()
        derived_str = None if derived is None or pd.isna(derived) else str(derived)
        yr_int = int(yr) if yr is not None and not pd.isna(yr) else -1

        # 1. Historical override match has highest priority.
        override = _match_override(override_index, st_up, jname_up, yr_int)
        if override is not None:
            canonical_ids.append(override.canonical_geo_id)
            fips_2020.append(override.county_fips_2020)
            fips_2022.append(override.county_fips_2022)
            resolutions.append(override.geo_resolution)
            continue

        # 2. Connecticut 169 towns -> dual bitemporal FIPS (2020 county + 2022 Planning Region).
        if code_str is not None and code_str in ct_map:
            canonical_ids.append(code_str)
            fips_2020.append(code_str[:5])
            fips_2022.append(ct_map[code_str])
            resolutions.append("municipality_single_county")
            continue

        if st_up == "CT" and jname_up in CT_TOWN_NAME_TO_COUSUB_FIPS:
            legacy_cousub = CT_TOWN_NAME_TO_COUSUB_FIPS[jname_up]
            if code_str is None or (len(code_str) == 5 and code_str == legacy_cousub[:5]):
                canonical_ids.append(legacy_cousub)
                fips_2020.append(legacy_cousub[:5])
                fips_2022.append(ct_map[legacy_cousub])
                resolutions.append("municipality_single_county")
                continue

        # 3. General resolution + cross-cycle canonical_geo_id.
        res = classify_geo_resolution(code_str, st_up, jname_str)
        c2020 = derived_str
        c2022 = derived_str

        if res == "county" and c2022 is not None:
            cid = c2022
        elif (
            code_str is not None
            and code_str.isdigit()
            and len(code_str) == 10
            and code_str[:5] not in _SYNTHETIC_COUNTY_PREFIXES
        ):
            cid = code_str
        elif (
            code_str is not None
            and code_str.isdigit()
            and len(code_str) == 5
            and code_str not in _SYNTHETIC_COUNTY_PREFIXES
            and not (st_up != "WI" and code_str.startswith("000"))
        ):
            if st_up == "WI":
                cid = f"WI_{code_str}"
            elif c2022 is not None:
                cid = c2022
            else:
                cid = f"{st_up}_{code_str}"
        else:
            cid = f"{st_up}_NAME_{_name_slug(jname_up)}"

        canonical_ids.append(cid)
        fips_2020.append(c2020)
        fips_2022.append(c2022)
        resolutions.append(res)

    bridge = pd.DataFrame(
        {
            "eavs_row_id": row_ids,
            "canonical_geo_id": pd.Series(
                canonical_ids, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "Year": years,
            "State_Abbr": states,
            "FIPSCode": norm_fips,
            "Jurisdiction_Name": jnames,
            "county_fips_2020": pd.Series(
                fips_2020, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "county_fips_2022": pd.Series(
                fips_2022, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "geo_resolution": pd.Series(
                resolutions, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
        },
        index=source_ts.index,
    )

    ts_for_qa = source_ts.assign(eavs_row_id=row_ids)
    bridge["regist_tot_jump_flag"] = flag_regist_tot_jumps(
        bridge,
        ts_for_qa,
        metric_col=metric_col,
        max_rel_jump=max_rel_jump,
    )

    bridge = bridge.sort_values(
        ["Year", "State_Abbr", "eavs_row_id"], kind="mergesort", na_position="last"
    ).reset_index(drop=True)

    if out_path is not None:
        target = Path(out_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        bridge.to_parquet(target, **PARQUET_KWARGS)
        logger.info(f"Saved EAVS geo bridge ({len(bridge):,} rows): {target}")

    return bridge


def allocate_split_district_with_bounds(
    county_df: pd.DataFrame,
    weights_df: pd.DataFrame,
    *,
    county_col: str = "county_fips_2022",
    district_col: str = "cd119",
    weight_col: str = "vap_weight",
    numer_col: str = "numerator",
    denom_col: str = "denominator",
    group_cols: Sequence[str] = ("Year", "State_Abbr"),
    whole_county_tol: float = 1e-6,
) -> pd.DataFrame:
    """Allocate county-level EAVS counts to split districts with Duncan–Davis bounds.

    Methodological Contract (Cho & Manski 2009; Jiang et al. 2019; Elzayn et al. 2025):
    - Point allocations and split-county bounds rely on the VAP-proportional denominator
      assumption `D_{c,d} ≈ w_c^{VAP} * D_c` for county `c` intersected with district `d`
      under block-aggregated VAP share `w_c in (0, 1]`.
    - For each valid binomial fragment (`0 <= N_c <= D_c`), deterministic Duncan–Davis
      partial-identification bounds are:
        `LB_{c,d} = max(0, N_c - (1 - w_c) * D_c)`
        `UB_{c,d} = min(N_c, w_c * D_c)`
      satisfying `0 <= dd_rate_lb <= point_rate <= dd_rate_ub <= 1` with exact equality
      (`dd_bound_width == 0`, `whole_county_denominator_share == 1.0`) when all counties in
      a district are whole (`w_c >= 1 - whole_county_tol`).
    - Point estimates are NEVER emitted without `[dd_rate_lb, dd_rate_ub]` and
      `whole_county_denominator_share`.
    - Partial-coverage fail-closed guard: every active district is left-joined against all of
      its positive-weight constituent counties in `weights_df` before masking incomplete rows.
      If any constituent county is missing from `county_df` or lacks valid non-null
      `numerator` and `denominator > 0`, `has_missing_county` is set `True` and
      `point_numerator`, `point_rate`, `dd_numerator_lb`, `dd_numerator_ub`, `dd_rate_lb`,
      `dd_rate_ub`, `dd_bound_width`, and `whole_county_denominator_share` are set to `NaN`.
    - Invalid binomial guard: if any constituent county in a district violates
      `0 <= N_c <= D_c` (e.g., `N_c > D_c`), `has_invalid_binomial_county` is set `True`
      and `point_numerator`, `point_rate`, `dd_rate_lb`, `dd_rate_ub`, `dd_bound_width`,
      `dd_numerator_lb`, and `dd_numerator_ub` are set to `NaN` for that district.
    """
    group_list = list(group_cols)
    req_county = [county_col, numer_col, denom_col, *group_list]
    missing_county = [c for c in req_county if c not in county_df.columns]
    if missing_county:
        raise ValueError(f"county_df missing required column(s): {missing_county}")

    req_weights = [county_col, district_col, weight_col]
    missing_weights = [c for c in req_weights if c not in weights_df.columns]
    if missing_weights:
        raise ValueError(f"weights_df missing required column(s): {missing_weights}")

    out_cols = [
        *group_list,
        district_col,
        "point_numerator",
        "allocated_denominator",
        "dd_numerator_lb",
        "dd_numerator_ub",
        "point_rate",
        "dd_rate_lb",
        "dd_rate_ub",
        "dd_bound_width",
        "whole_county_denominator_share",
        "n_counties_total",
        "n_counties_reporting",
        "n_counties_missing",
        "n_counties_split",
        "has_missing_county",
        "missing_county_weight_share",
        "has_invalid_binomial_county",
    ]

    w_df = weights_df.copy()
    weights = pd.to_numeric(w_df[weight_col], errors="coerce").astype("float64")
    if weights.isna().any():
        raise ValueError(f"weights_df['{weight_col}'] contains null or non-numeric weights.")
    if ((weights < 0.0) | (weights > 1.0 + 1e-6)).any():
        bad = weights[(weights < 0.0) | (weights > 1.0 + 1e-6)].tolist()
        raise ValueError(
            f"weights_df['{weight_col}'] contains weights outside [0, 1] (+1e-6 tol): {bad[:5]}"
        )
    w_df[weight_col] = weights.clip(upper=1.0)
    w_df = w_df[w_df[weight_col] > 0.0].copy()

    shared_groups = [c for c in group_list if c in w_df.columns]
    merge_keys = [county_col, *shared_groups]
    if w_df.duplicated(subset=[*merge_keys, district_col]).any():
        raise ValueError(
            f"weights_df contains duplicate ({merge_keys}, {district_col}) fragment rows."
        )

    c_df = county_df.loc[:, req_county].copy()
    if c_df.duplicated(subset=[*group_list, county_col]).any():
        raise ValueError(
            f"county_df contains duplicate ({[*group_list, county_col]}) rows; "
            "roll up to county grain before split-district allocation."
        )

    # Identify active (group, district) pairs touched by county_df, then expand to ALL
    # positive-weight constituent counties in weights_df and left-join county_df so missing
    # or null counties are accounted for explicitly rather than silently dropped.
    touched = c_df.loc[:, [*group_list, county_col]].merge(
        w_df.loc[:, [*merge_keys, district_col]],
        on=merge_keys,
        how="inner",
    )
    active_districts = touched.loc[:, [*group_list, district_col]].drop_duplicates()
    if active_districts.empty:
        return pd.DataFrame(columns=out_cols)

    expand_keys = [*shared_groups, district_col]
    full_fragments = active_districts.merge(
        w_df.loc[:, [*merge_keys, district_col, weight_col]],
        on=expand_keys,
        how="left",
    )
    merged = full_fragments.merge(
        c_df,
        on=[*group_list, county_col],
        how="left",
    )

    n_val = pd.to_numeric(merged[numer_col], errors="coerce").astype("float64")
    d_val = pd.to_numeric(merged[denom_col], errors="coerce").astype("float64")
    w_arr = merged[weight_col].to_numpy(dtype=np.float64)
    n_arr = n_val.to_numpy(dtype=np.float64)
    d_arr = d_val.to_numpy(dtype=np.float64)

    n_ok = ~np.isnan(n_arr)
    d_ok = ~np.isnan(d_arr)
    is_reporting = n_ok & d_ok & (d_arr > 0.0)
    is_invalid = (n_ok & (n_arr < 0.0)) | (d_ok & (d_arr < 0.0)) | (n_ok & d_ok & (n_arr > d_arr))
    is_whole = w_arr >= (1.0 - float(whole_county_tol))

    valid_for_bounds = is_reporting & (~is_invalid)
    merged["_w_total"] = w_arr
    merged["_w_missing"] = np.where(is_reporting, 0.0, w_arr)
    merged["_hat_n"] = np.where(is_reporting, w_arr * n_arr, 0.0)
    merged["_hat_d"] = np.where(d_ok & (d_arr >= 0.0), w_arr * d_arr, 0.0)
    merged["_whole_d"] = np.where(is_whole & d_ok & (d_arr >= 0.0), w_arr * d_arr, 0.0)
    merged["_lb_n"] = np.where(
        valid_for_bounds, np.maximum(0.0, n_arr - (1.0 - w_arr) * d_arr), 0.0
    )
    merged["_ub_n"] = np.where(valid_for_bounds, np.minimum(n_arr, w_arr * d_arr), 0.0)
    merged["_is_reporting"] = is_reporting.astype(np.int64)
    merged["_is_split"] = (~is_whole).astype(np.int64)
    merged["_is_invalid"] = is_invalid

    rollup_keys = [*group_list, district_col]
    agg = (
        merged.groupby(rollup_keys, sort=True, dropna=False)
        .agg(
            point_numerator=("_hat_n", "sum"),
            allocated_denominator=("_hat_d", "sum"),
            dd_numerator_lb=("_lb_n", "sum"),
            dd_numerator_ub=("_ub_n", "sum"),
            _whole_denom=("_whole_d", "sum"),
            _w_total=("_w_total", "sum"),
            _w_missing=("_w_missing", "sum"),
            n_counties_total=(county_col, "count"),
            n_counties_reporting=("_is_reporting", "sum"),
            n_counties_split=("_is_split", "sum"),
            has_invalid_binomial_county=("_is_invalid", "any"),
        )
        .reset_index()
    )

    agg["n_counties_total"] = agg["n_counties_total"].astype("int64")
    agg["n_counties_reporting"] = agg["n_counties_reporting"].astype("int64")
    agg["n_counties_missing"] = (agg["n_counties_total"] - agg["n_counties_reporting"]).astype(
        "int64"
    )
    agg["n_counties_split"] = agg["n_counties_split"].astype("int64")
    agg["has_missing_county"] = (agg["n_counties_missing"] > 0).astype(bool)
    agg["has_invalid_binomial_county"] = agg["has_invalid_binomial_county"].astype(bool)

    w_tot = agg["_w_total"].to_numpy(dtype=np.float64)
    w_miss = agg["_w_missing"].to_numpy(dtype=np.float64)
    with np.errstate(divide="ignore", invalid="ignore"):
        missing_w_share = np.where(w_tot > 0.0, w_miss / w_tot, np.nan)
    agg["missing_county_weight_share"] = np.clip(missing_w_share, 0.0, 1.0)

    denom = agg["allocated_denominator"].to_numpy(dtype=np.float64)
    pos_denom = denom > 0.0
    inv_dist = agg["has_invalid_binomial_county"].to_numpy(dtype=bool)
    miss_dist = agg["has_missing_county"].to_numpy(dtype=bool)
    fail_closed = inv_dist | miss_dist

    with np.errstate(divide="ignore", invalid="ignore"):
        point_rate = np.where(pos_denom, agg["point_numerator"].to_numpy() / denom, np.nan)
        dd_rate_lb = np.where(pos_denom, agg["dd_numerator_lb"].to_numpy() / denom, np.nan)
        dd_rate_ub = np.where(pos_denom, agg["dd_numerator_ub"].to_numpy() / denom, np.nan)
        whole_share = np.where(pos_denom, agg["_whole_denom"].to_numpy() / denom, np.nan)

    whole_share = np.clip(whole_share, 0.0, 1.0)
    dd_width = dd_rate_ub - dd_rate_lb

    # Fail closed whenever any constituent county is missing or violates 0 <= N <= D.
    agg["point_numerator"] = np.where(fail_closed, np.nan, agg["point_numerator"])
    agg["dd_numerator_lb"] = np.where(fail_closed, np.nan, agg["dd_numerator_lb"])
    agg["dd_numerator_ub"] = np.where(fail_closed, np.nan, agg["dd_numerator_ub"])
    agg["point_rate"] = np.where(fail_closed, np.nan, point_rate)
    agg["dd_rate_lb"] = np.where(fail_closed, np.nan, dd_rate_lb)
    agg["dd_rate_ub"] = np.where(fail_closed, np.nan, dd_rate_ub)
    agg["dd_bound_width"] = np.where(fail_closed, np.nan, dd_width)
    agg["whole_county_denominator_share"] = np.where(miss_dist, np.nan, whole_share)

    return agg.loc[:, out_cols]


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build the bitemporal EAVS geography bridge (eavs_geo_bridge.parquet)."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Input timeseries Parquet path (defaults to data/cleaned/timeseries.parquet).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=GEO_BRIDGE_PATH,
        help="Output geo bridge Parquet path (defaults to data/cleaned/eavs_geo_bridge.parquet).",
    )
    parser.add_argument(
        "--overrides",
        type=Path,
        default=OVERRIDES_PATH,
        help="Historical geo overrides CSV path.",
    )
    parser.add_argument(
        "--metric-col",
        type=str,
        default="regist_tot",
        help="Denominator column for longitudinal single-cycle jump QA.",
    )
    parser.add_argument(
        "--max-rel-jump",
        type=float,
        default=0.15,
        help="Relative consecutive-biennial-cycle jump threshold for regist_tot jump QA.",
    )
    args = parser.parse_args(argv)
    ts_df = pd.read_parquet(args.input) if args.input is not None else None
    bridge = build_geo_bridge(
        ts_df,
        out_path=args.output,
        overrides_path=args.overrides,
        metric_col=args.metric_col,
        max_rel_jump=args.max_rel_jump,
    )
    logger.info(
        f"Geo bridge built: {len(bridge):,} rows, "
        f"{bridge['canonical_geo_id'].nunique():,} canonical entities, "
        f"{int(bridge['regist_tot_jump_flag'].sum()):,} consecutive-cycle regist_tot jumps flagged."
    )


if __name__ == "__main__":
    main()
