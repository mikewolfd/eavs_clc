"""Paths, Parquet settings, manifest loader, and shared helpers for census_context."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
from pathlib import Path
from urllib import parse

import httpx
import pandas as pd
import pyarrow as pa

from eavs.config import ENRICHED_DATA_DIR, EXTERNAL_DATA_DIR, RAW_DATA_DIR
from eavs.cvap import STATE_CVAP_STATES
from eavs.download import build_http_client, download_verified_file
from eavs.fips import TERRITORY_ABBRS, assign_eavs_row_id, normalize_fips_series

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"

CENSUS_CONTEXT_RAW_DIR: Path = RAW_DATA_DIR / "census_context"
COUNTY_CVAP_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "county_cvap_5yr.parquet"
SEC203_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "vra_sec203.parquet"
OPENFEMA_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "openfema_disasters.parquet"
CD119_WEIGHTS_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "geocorr_cd119_weights.parquet"
CENSUS_CONTEXT_ENRICHED_DIR: Path = ENRICHED_DATA_DIR

PARQUET_KWARGS: dict[str, object] = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}

# 50 states + DC + PR (the 52 jurisdictions supported by ACS B29001 and MCDC Geocorr 2022).
STATE_CVAP_FIPS_TO_ABBR: dict[str, str] = {
    fips: abbr for fips, abbr, _join, _dir in STATE_CVAP_STATES
}
STATE_CVAP_ABBR_TO_FIPS: dict[str, str] = {
    abbr: fips for fips, abbr in STATE_CVAP_FIPS_TO_ABBR.items()
}

# All 56 EAVS jurisdictions (50 states + DC + PR + AS/GU/MP/VI).
_EXTRA_TERRITORY_FIPS: tuple[tuple[str, str], ...] = (
    ("60", "AS"),
    ("66", "GU"),
    ("69", "MP"),
    ("78", "VI"),
)
STATE_FIPS_TO_ABBR: dict[str, str] = {
    **STATE_CVAP_FIPS_TO_ABBR,
    **dict(_EXTRA_TERRITORY_FIPS),
}
STATE_ABBR_TO_FIPS: dict[str, str] = {abbr: fips for fips, abbr in STATE_FIPS_TO_ABBR.items()}
TERRITORY_STATEWIDE_ABBRS: frozenset[str] = TERRITORY_ABBRS

_BRIDGE_ATTACH_COLS: tuple[str, ...] = (
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
    "boundary_changepoint_flag",
)


def clean_opt_str(val: object) -> str | None:
    """Return stripped non-empty string or None for null/blank inputs."""
    if val is None or pd.isna(val):
        return None
    text = str(val).strip()
    return text if text else None


def apply_arrow_schema(
    df: pd.DataFrame,
    schema: Sequence[tuple[str, pa.DataType]],
) -> pd.DataFrame:
    """Order columns and enforce canonical Arrow dtypes on empty or populated DataFrames."""
    if df.empty:
        return pd.DataFrame(
            {col: pd.Series([], dtype=pd.ArrowDtype(pa_type)) for col, pa_type in schema}
        )
    out = df.copy()
    for col, pa_type in schema:
        if col not in out.columns:
            out[col] = pd.Series([None] * len(out), index=out.index, dtype=pd.ArrowDtype(pa_type))
        else:
            out[col] = out[col].astype(pd.ArrowDtype(pa_type))
    return out.loc[:, [col for col, _ in schema]]


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> dict[str, dict[str, object]]:
    """Load and validate the pinned census_context source manifest JSON."""
    data = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(
            f"Invalid census_context manifest in {manifest_path}: expected JSON object."
        )
    return data


def download_manifest_asset(
    *,
    manifest_key: str,
    subdir: str,
    version_subdir: str | None = None,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
    manifest: Mapping[str, Mapping[str, object]] | None = None,
    key_prefix: str | None = None,
    label: str = "",
    transport: httpx.BaseTransport | None = None,
) -> tuple[Path, Mapping[str, object]]:
    """Download and SHA-256-verify a pinned manifest asset, returning `(dest_path, entry)`."""
    loaded = load_manifest(manifest_path) if manifest is None else manifest
    if manifest_key not in loaded:
        available = sorted(k for k in loaded if key_prefix is None or str(k).startswith(key_prefix))
        raise ValueError(
            f"Manifest key {manifest_key!r} not found in {manifest_path}; available: {available}."
        )
    entry = loaded[manifest_key]
    url = str(entry["url"])
    expected_sha = str(entry.get("sha256sum") or "")
    filename = parse.urlparse(url).path.split("/")[-1]
    if not filename:
        raise ValueError(f"Unable to derive filename from manifest URL {url!r}.")

    dest_dir = Path(raw_dir) / subdir
    if version_subdir is not None:
        dest_dir = dest_dir / version_subdir
    dest = dest_dir / filename

    with build_http_client(transport=transport) as client:
        verified = download_verified_file(
            url,
            dest,
            expected_sha,
            client=client,
            label=label or manifest_key,
        )
    return verified, entry


def write_parquet_atomic(
    df: pd.DataFrame,
    out_path: Path,
    *,
    single_row_group: bool = True,
) -> Path:
    """Write a ZSTD-3 Parquet file atomically via a `.tmp` sibling with statistics enabled."""
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(f"{target.suffix}.tmp")
    kwargs: dict[str, object] = dict(PARQUET_KWARGS)
    if single_row_group:
        kwargs["row_group_size"] = max(len(df), 1)
    try:
        df.to_parquet(tmp_path, **kwargs)
        tmp_path.replace(target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return target


def merge_ts_with_geo_bridge(
    ts_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame,
    *,
    bridge_cols: tuple[str, ...] = _BRIDGE_ATTACH_COLS,
) -> pd.DataFrame:
    """Attach bitemporal `eavs_geo_bridge` columns 1:1 onto an EAVS timeseries DataFrame.

    Prefers exact `eavs_row_id` matching (including deriving deterministic `eavs_row_id` via
    `eavs.fips.assign_eavs_row_id` when `ts_df` omits the column but `geo_bridge_df` carries it)
    so historical duplicate 4-tuples never fan out rows, and falls back to the normalized 4-tuple
    `(Year, State_Abbr, FIPSCode, Jurisdiction_Name)` for minimal synthetic bridge fixtures.
    """
    keep_bridge = [c for c in bridge_cols if c in geo_bridge_df.columns]
    if not keep_bridge:
        return ts_df.copy()

    work = ts_df.copy()
    drop_overlap = [c for c in keep_bridge if c in work.columns]
    if drop_overlap:
        work = work.drop(columns=drop_overlap)

    bridge = geo_bridge_df.copy()
    has_bridge_rid = (
        "eavs_row_id" in bridge.columns
        and bridge["eavs_row_id"].notna().all()
        and bridge["eavs_row_id"].is_unique
    )

    if has_bridge_rid:
        bridge_rids = bridge["eavs_row_id"].astype(pd.ArrowDtype(pa.string()))
        if (
            "eavs_row_id" in work.columns
            and work["eavs_row_id"].notna().all()
            and work["eavs_row_id"].is_unique
        ):
            work["_join_rid"] = work["eavs_row_id"].astype(pd.ArrowDtype(pa.string()))
            right = bridge.loc[:, ["eavs_row_id", *keep_bridge]].copy()
            right["_join_rid"] = bridge_rids
            merged = work.merge(
                right.drop(columns=["eavs_row_id"]),
                on="_join_rid",
                how="left",
                validate="one_to_one",
            )
            return merged.drop(columns=["_join_rid"])

        req_id_cols = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
        if all(c in work.columns for c in req_id_cols):
            derived_rid = assign_eavs_row_id(work)
            bridge_rid_set = set(bridge_rids.tolist())
            if work.empty or derived_rid.isin(bridge_rid_set).any():
                work["_join_rid"] = derived_rid
                right = bridge.loc[:, ["eavs_row_id", *keep_bridge]].copy()
                right["_join_rid"] = bridge_rids
                merged = work.merge(
                    right.drop(columns=["eavs_row_id"]),
                    on="_join_rid",
                    how="left",
                    validate="one_to_one",
                )
                return merged.drop(columns=["_join_rid"])

    # Fallback: normalized 4-tuple join for minimal synthetic fixtures without eavs_row_id.
    key_cols = ["Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"]
    missing_left = [c for c in key_cols if c not in work.columns]
    missing_right = [c for c in key_cols if c not in bridge.columns]
    if missing_left or missing_right:
        raise ValueError(
            "Unable to join ts_df with geo_bridge_df: missing eavs_row_id and missing "
            f"4-tuple columns (left={missing_left}, right={missing_right})."
        )

    def _norm_keys(frame: pd.DataFrame) -> pd.DataFrame:
        out = frame.copy()
        out["_k_year"] = pd.to_numeric(out["Year"], errors="coerce").astype("Int64")
        out["_k_st"] = out["State_Abbr"].astype("string").str.strip().str.upper()
        out["_k_fips"] = normalize_fips_series(out["FIPSCode"]).astype("string")
        out["_k_name"] = out["Jurisdiction_Name"].astype("string").str.strip().str.upper()
        return out

    left_k = _norm_keys(work)
    right_k = _norm_keys(bridge)
    right_dedup = right_k.drop_duplicates(
        subset=["_k_year", "_k_st", "_k_fips", "_k_name"], keep="first"
    )
    merged = left_k.merge(
        right_dedup.loc[:, ["_k_year", "_k_st", "_k_fips", "_k_name", *keep_bridge]],
        on=["_k_year", "_k_st", "_k_fips", "_k_name"],
        how="left",
        validate="many_to_one",
    )
    return merged.drop(columns=["_k_year", "_k_st", "_k_fips", "_k_name"])
