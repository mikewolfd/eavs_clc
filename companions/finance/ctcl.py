"""Tier A connector for the CTCL 2020 Election Administration Grants Panel.

Ingests the zero-Guestbook Harvard Dataverse replication archive
(``doi:10.7910/DVN/BZW6AR``, v1.0) by resolving datafile IDs via the Dataverse
dataset metadata API and downloading the two county-year panel tables:

- ``ctcl.tab`` (~7.3 MB; 20,752 rows across 37 states, 1992-2020 presidential cycles)
- ``ctcl_w_small_counties.tab`` (~6.9 MB; 21,202 rows including small counties across 38 states)

Hardened Dataverse & bitemporal geography rules:
- Polite request pacing (default ``sleep_seconds >= 1.5`` between HTTP calls), strict rejection
  of HTTP ``206`` partial responses (``resp.status_code != 200``), and strict rejection of
  HTML/XHTML throttle/WAF responses on both metadata and datafile downloads.
- Bitemporal county FIPS normalization emits BOTH ``county_fips_2020`` and ``county_fips_2022``:
  legacy historical codes (e.g. SD Shannon ``46113 -> 46102``, VA Bedford City ``51515 -> 51019``,
  AK Wade Hampton ``02270 -> 02158``) resolve cleanly across vintages, and legacy CT counties
  (``09001-09015``) retain ``county_fips_2020`` while leaving ``county_fips_2022`` null.
- Promotes canonical CTCL grant funding columns (``grant_amount_usd``,
  ``grant_amount_per_capita``, ``grant_amount_per_capita_post``, ``ctcl_treated``,
  ``received_ctcl_grant``) alongside full panel covariates with deterministic Arrow schemas.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_tier_a_url_safe,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import SYNTHETIC_COUNTY_PREFIXES
from eavs.io import (
    apply_arrow_schema,
    apply_default_file_mode,
    clean_opt_str,
    clean_opt_str_scalar,
    file_sha256,
    is_exact_int_array,
)

CONNECTOR_NAME: str = "finance_ctcl"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/ctcl"

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
CTCL_DOI: str = "doi:10.7910/DVN/BZW6AR"
CTCL_METADATA_URL: str = f"{DATAVERSE_BASE_URL}/api/datasets/:persistentId/?persistentId={CTCL_DOI}"

CTCL_MAIN_TAB: str = "ctcl.tab"
CTCL_SMALL_COUNTIES_TAB: str = "ctcl_w_small_counties.tab"
CTCL_TARGET_FILES: tuple[str, ...] = (CTCL_MAIN_TAB, CTCL_SMALL_COUNTIES_TAB)

DEFAULT_SLEEP_SECONDS: float = 1.5

_THROTTLE_CONTENT_TYPES: tuple[str, ...] = (
    "application/xhtml+xml",
    "application/xhtml",
    "text/html",
)

_THROTTLE_BODY_MARKERS: tuple[bytes, ...] = (
    b"<?xml",
    b"<html",
    b"<!doctype html",
    b"http://www.w3.org/1999/xhtml",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"just a moment...",
    b"too many requests",
    b"access denied",
)

_CT_LEGACY_COUNTY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
_CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)
_HISTORICAL_RENAME_2020_TO_2022: dict[str, str] = {
    "51515": "51019",
    "46113": "46102",
    "02270": "02158",
}
_HISTORICAL_SPLIT_2020_ONLY: frozenset[str] = frozenset({"02261"})
_FIVE_DIGIT_RE = re.compile(r"^\d{5}$")

_COMMON_FLOAT_COVARIATES: tuple[str, ...] = (
    "vap",
    "vs_dem_pres",
    "turnout_pres",
    "lag_vs_dem4_pres",
    "latitude",
    "longitude",
    "eavs_participation",
    "eavs_reg",
    "eavs_reg_removal",
    "eavs_reg_removal_fail",
    "eavs_absentee",
    "eavs_absentee_rejected",
    "prov",
    "prov_rejected",
    "prov_rate",
    "prov_rejection_rate",
    "eavs_absentee_rej_rate",
    "eavs_reg_removal_rate",
    "eavs_reg_removal_fail_rate",
    "lag_prov_rejection_rate4",
    "lag_prov_rate4",
    "lag_eavs_absentee_rej_rate4",
    "lag_eavs_reg_removal_rate4",
    "lag_eavs_reg_removal_fail_rate4",
    "expenditures",
    "dem_margin_clerk",
    "dem_clerk",
    "covid_deaths",
    "v1",
    "pop_acs",
    "share_asian",
    "share_black_nh",
    "share_hisp",
    "share_na",
    "share_white_nh",
    "naco",
    "med_income2019",
    "metro",
    "vbm",
    "vbm_change",
    "soc_dist",
    "nationscape_wt_obs",
    "vbm_obs",
    "soc_dist_obs",
    "mobility_descartes",
    "battleground",
    "ceir",
    "no_excuse",
)

_MAIN_ONLY_FLOAT_COVARIATES: tuple[str, ...] = (
    "obs",
    "amt_tercile",
    "vap2020",
    "vap_tercile",
    "covid_death_rate",
    "expend_pc",
    "expend_pc2016",
)

CTCL_SMALL_COUNTIES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county", pa.string()),
    ("state_id", pa.int64()),
    ("grant_amount_usd", pa.float64()),
    ("grant_amount_per_capita", pa.float64()),
    ("grant_amount_per_capita_post", pa.float64()),
    ("ctcl_treated", pa.int64()),
    ("received_ctcl_grant", pa.bool_()),
    ("comms", pa.string()),
    *((col, pa.float64()) for col in _COMMON_FLOAT_COVARIATES),
)

CTCL_MAIN_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    *CTCL_SMALL_COUNTIES_SCHEMA,
    *((col, pa.float64()) for col in _MAIN_ONLY_FLOAT_COVARIATES),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ctcl_grants_panel": DatasetSpec(
        dataset_id="finance_ctcl_grants_panel",
        table_name="ctcl_grants_panel",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2020"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Bitemporal 2022+ county foreign key to single-PK dim_county_2022.",
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal pre-2022 legacy county foreign key to single-PK dim_county_2020."
                ),
            ),
        ),
        caveats=(
            "CTCL 2020 Grants Replication Panel (doi:10.7910/DVN/BZW6AR v1.0, ctcl.tab) covers "
            "presidential cycles 1992-2020 across 37 county-administered states (excludes small "
            "counties dropped in main estimation sample).",
            "Legacy county FIPS codes (e.g. SD Shannon 46113 -> 46102) are bridged into "
            "county_fips_2022 while preserving exact upstream county_fips_2020.",
        ),
        description=(
            "County-presidential-year panel of 2020 Center for Tech and Civic Life (CTCL) grants, "
            "per-capita grant dollars, turnout, and EAVS administrative indicators (main sample)."
        ),
        physical_name="ctcl_grants_panel.parquet",
        tags=("finance", "ctcl", "grants", "dataverse"),
    ),
    "ctcl_grants_with_small_counties": DatasetSpec(
        dataset_id="finance_ctcl_grants_with_small_counties",
        table_name="ctcl_grants_with_small_counties",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2020"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Bitemporal 2022+ county foreign key to single-PK dim_county_2022.",
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal pre-2022 legacy county foreign key to single-PK dim_county_2020."
                ),
            ),
        ),
        caveats=(
            "CTCL 2020 Grants Replication Panel including small counties "
            "(doi:10.7910/DVN/BZW6AR v1.0, ctcl_w_small_counties.tab) spans 38 states.",
            "Omits 7 main-sample-only derived tercile/per-capita expenditure columns present in "
            "ctcl.tab.",
        ),
        description=(
            "County-presidential-year panel of 2020 CTCL grants including small counties "
            "(1992-2020)."
        ),
        physical_name="ctcl_grants_with_small_counties.parquet",
        tags=("finance", "ctcl", "grants", "dataverse"),
    ),
}


@dataclass(frozen=True)
class DataverseFileSpec:
    """Resolved Harvard Dataverse datafile metadata for one CTCL `.tab` table."""

    filename: str
    file_id: int
    download_url: str
    directory_label: str | None = None
    filesize: int | None = None


@dataclass(frozen=True)
class CtclBuildResult:
    """Outputs and provenance receipts produced by `build_ctcl`."""

    paths: CompanionPaths
    main_parquet: Path
    main_receipt: Path
    main_odcs: Path
    small_counties_parquet: Path
    small_counties_receipt: Path
    small_counties_odcs: Path
    row_counts: dict[str, int]
    file_specs: dict[str, DataverseFileSpec]


def _assert_not_xhtml_or_html_response(resp: httpx.Response, *, context: str) -> None:
    content_type = (resp.headers.get("content-type") or "").lower()
    for bad_ct in _THROTTLE_CONTENT_TYPES:
        if bad_ct in content_type:
            raise ValueError(
                f"Rejected Dataverse throttle/HTML response ({content_type!r}) for {context}."
            )


def _validate_non_xhtml_bytes(path: Path, *, expected: str) -> None:
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"Empty or missing Dataverse {expected} payload at {path}.")
    with path.open("rb") as fh:
        head = fh.read(1024)
    head_nobom = head[3:] if head.startswith(b"\xef\xbb\xbf") else head
    head_low = head_nobom.lstrip().lower()
    for marker in _THROTTLE_BODY_MARKERS:
        if marker in head_low:
            raise ValueError(
                f"Rejected XHTML/HTML throttle page while expecting Dataverse {expected} at {path}."
            )
    if expected == "json" and not (head_low.startswith(b"{") or head_low.startswith(b"[")):
        raise ValueError(f"Expected JSON metadata payload at {path}, got {head[:32]!r}.")


def resolve_ctcl_dataverse_files(
    metadata: Mapping[str, Any],
    *,
    target_files: Sequence[str] = CTCL_TARGET_FILES,
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, DataverseFileSpec]:
    """Resolve target CTCL `.tab` filenames to Dataverse datafile IDs."""
    data = metadata.get("data")
    if not isinstance(data, Mapping):
        raise ValueError("Dataverse metadata JSON missing 'data' object.")
    latest = data.get("latestVersion")
    if not isinstance(latest, Mapping):
        raise ValueError("Dataverse metadata JSON missing 'data.latestVersion' object.")
    files = latest.get("files")
    if not isinstance(files, list):
        raise ValueError("Dataverse metadata JSON missing 'data.latestVersion.files' list.")

    wanted = {name.lower(): name for name in target_files}
    resolved: dict[str, DataverseFileSpec] = {}
    root = base_url.rstrip("/")

    for entry in files:
        if not isinstance(entry, Mapping):
            continue
        df_meta = entry.get("dataFile")
        if not isinstance(df_meta, Mapping):
            continue
        raw_label = entry.get("label") or df_meta.get("filename") or ""
        basename = Path(str(raw_label).strip()).name
        key = basename.lower()
        if key not in wanted:
            continue
        canonical = wanted[key]
        raw_id = df_meta.get("id")
        if isinstance(raw_id, bool) or not isinstance(raw_id, (int, str)):
            raise ValueError(f"Invalid Dataverse file id {raw_id!r} for {canonical}.")
        try:
            file_id = int(str(raw_id).strip())
        except ValueError as exc:
            raise ValueError(f"Non-integer Dataverse file id {raw_id!r} for {canonical}.") from exc
        if file_id <= 0:
            raise ValueError(f"Non-positive Dataverse file id {file_id} for {canonical}.")
        if canonical in resolved:
            raise ValueError(
                f"Duplicate Dataverse metadata entries for {canonical!r}: "
                f"{resolved[canonical].file_id} vs {file_id}."
            )
        dl_url = f"{root}/api/access/datafile/{file_id}"
        assert_tier_a_url_safe(dl_url)
        raw_size = df_meta.get("filesize")
        filesize = (
            int(raw_size) if isinstance(raw_size, int) and not isinstance(raw_size, bool) else None
        )
        resolved[canonical] = DataverseFileSpec(
            filename=canonical,
            file_id=file_id,
            download_url=dl_url,
            directory_label=clean_opt_str_scalar(entry.get("directoryLabel")),
            filesize=filesize,
        )

    missing = [name for name in target_files if name not in resolved]
    if missing:
        raise ValueError(
            f"Dataverse dataset {CTCL_DOI} metadata missing required .tab file(s): {missing}."
        )
    return resolved


def _stream_dataverse_file(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    expected: str,
    timeout: float = 180.0,
) -> tuple[Path, str]:
    """Stream one full Dataverse URL atomically, rejecting HTTP != 200 (incl. 206) and HTML."""
    assert_tier_a_url_safe(url)
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        logger.info(f"Fetching Dataverse {expected}: {url} -> {target}")
        with client.stream("GET", url, timeout=timeout) as resp:
            _assert_not_xhtml_or_html_response(resp, context=url)
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for full Dataverse {expected} download from {url}, "
                    f"got HTTP {resp.status_code}."
                )
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                for chunk in resp.iter_bytes():
                    tmp_file.write(chunk)
        assert tmp_path is not None
        _validate_non_xhtml_bytes(tmp_path, expected=expected)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, file_sha256(target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def download_ctcl_tabs(
    raw_dir: Path,
    *,
    metadata_url: str = CTCL_METADATA_URL,
    base_url: str = DATAVERSE_BASE_URL,
    target_files: Sequence[str] = CTCL_TARGET_FILES,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 180.0,
) -> tuple[dict[str, Path], dict[str, str], dict[str, DataverseFileSpec]]:
    """Resolve and download CTCL `.tab` files with polite pacing, HTTP 206 & XHTML guards."""
    if sleep_seconds < 0:
        raise ValueError(f"sleep_seconds must be non-negative, got {sleep_seconds!r}.")
    assert_tier_a_url_safe(metadata_url)

    out_dir = Path(raw_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    meta_cache = out_dir / "dataset_metadata.json"

    cached_paths: dict[str, Path] = {}
    cached_shas: dict[str, str] = {}
    all_cached = True
    for fname in target_files:
        candidate = out_dir / fname
        if candidate.is_file() and candidate.stat().st_size > 0:
            _validate_non_xhtml_bytes(candidate, expected="tab")
            cached_paths[fname] = candidate
            cached_shas[fname] = file_sha256(candidate)
        else:
            all_cached = False

    if all_cached:
        specs: dict[str, DataverseFileSpec] = {}
        if meta_cache.is_file() and meta_cache.stat().st_size > 0:
            _validate_non_xhtml_bytes(meta_cache, expected="json")
            specs = resolve_ctcl_dataverse_files(
                json.loads(meta_cache.read_text(encoding="utf-8")),
                target_files=target_files,
                base_url=base_url,
            )
        return cached_paths, cached_shas, specs

    if offline:
        missing = [f for f in target_files if f not in cached_paths]
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached CTCL .tab file(s) "
            f"{missing} in {out_dir}."
        )

    eff_transport = blocked_network_transport() if offline else transport
    requests_made = 0

    def _pace() -> None:
        nonlocal requests_made
        if requests_made > 0 and sleep_seconds > 0:
            sleep_fn(sleep_seconds)
        requests_made += 1

    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        if meta_cache.is_file() and meta_cache.stat().st_size > 0:
            _validate_non_xhtml_bytes(meta_cache, expected="json")
            metadata = json.loads(meta_cache.read_text(encoding="utf-8"))
        else:
            _pace()
            meta_path, _ = _stream_dataverse_file(
                metadata_url,
                meta_cache,
                client=client,
                expected="json",
                timeout=timeout,
            )
            metadata = json.loads(meta_path.read_text(encoding="utf-8"))

        specs = resolve_ctcl_dataverse_files(
            metadata,
            target_files=target_files,
            base_url=base_url,
        )

        paths: dict[str, Path] = dict(cached_paths)
        shas: dict[str, str] = dict(cached_shas)
        for fname in target_files:
            if fname in paths:
                continue
            _pace()
            dl_path, sha = _stream_dataverse_file(
                specs[fname].download_url,
                out_dir / fname,
                client=client,
                expected="tab",
                timeout=timeout,
            )
            paths[fname] = dl_path
            shas[fname] = sha

    return paths, shas, specs


def _normalize_ctcl_bitemporal_fips(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Normalize CTCL `fips` (`1001.0`, `46113.0`) to `(county_fips_2020, county_fips_2022)`."""
    c2020_list: list[str | None] = []
    c2022_list: list[str | None] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            c2020_list.append(None)
            c2022_list.append(None)
            continue
        text = str(raw).strip()
        if not text:
            c2020_list.append(None)
            c2022_list.append(None)
            continue
        if text.endswith(".0") and text[:-2].isdigit():
            text = text[:-2]
        elif not text.isdigit():
            try:
                fval = float(text)
            except ValueError as exc:
                raise ValueError(f"Malformed CTCL FIPS value: {raw!r}") from exc
            if not np.isfinite(fval) or fval <= 0 or fval != np.trunc(fval):
                raise ValueError(f"Non-integer CTCL FIPS value: {raw!r}")
            text = str(int(round(fval)))
        if len(text) > 5:
            raise ValueError(f"Unexpected >5-digit CTCL county FIPS value: {raw!r}")
        code5 = text.zfill(5)
        if not _FIVE_DIGIT_RE.match(code5):
            raise ValueError(f"Invalid 5-digit CTCL county FIPS: {code5!r}")
        if code5[2:5] == "000" or code5 in SYNTHETIC_COUNTY_PREFIXES:
            c2020_list.append(None)
            c2022_list.append(None)
        elif code5 in _CT_LEGACY_COUNTY_FIPS:
            c2020_list.append(code5)
            c2022_list.append(None)
        elif code5 in _CT_PLANNING_REGION_FIPS:
            c2020_list.append(None)
            c2022_list.append(code5)
        elif code5 in _HISTORICAL_RENAME_2020_TO_2022:
            c2020_list.append(code5)
            c2022_list.append(_HISTORICAL_RENAME_2020_TO_2022[code5])
        elif code5 in _HISTORICAL_SPLIT_2020_ONLY:
            c2020_list.append(code5)
            c2022_list.append(None)
        else:
            c2020_list.append(code5)
            c2022_list.append(code5)
    return (
        pd.Series(c2020_list, index=series.index, dtype=pd.ArrowDtype(pa.string())),
        pd.Series(c2022_list, index=series.index, dtype=pd.ArrowDtype(pa.string())),
    )


def _coerce_nullable_int(series: pd.Series, *, col_name: str) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        raise ValueError(f"CTCL column {col_name!r} contains non-integer values.")
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def parse_ctcl_tab(
    path: Path,
    *,
    include_main_only_cols: bool = True,
) -> pd.DataFrame:
    """Parse `ctcl.tab` or `ctcl_w_small_counties.tab` into a canonical Arrow DataFrame."""
    tab_path = Path(path)
    _validate_non_xhtml_bytes(tab_path, expected="tab")

    raw = pd.read_csv(
        tab_path,
        sep="\t",
        dtype=str,
        keep_default_na=True,
        na_values=["", ".", "NA", "NaN", "nan"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]
    raw = raw.dropna(how="all").reset_index(drop=True)

    required = {"state", "fips", "policy_year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"CTCL tab {tab_path} missing required column(s): {missing}.")

    c2020, c2022 = _normalize_ctcl_bitemporal_fips(raw["fips"])
    years = _coerce_nullable_int(raw["policy_year"], col_name="policy_year")
    states = normalize_state_abbr(raw["state"])

    def _opt_float(col: str) -> pd.Series:
        if col not in raw.columns:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.float64()))
        return (
            pd.to_numeric(raw[col], errors="coerce")
            .astype("Float64")
            .astype(pd.ArrowDtype(pa.float64()))
        )

    grant_amt = _opt_float("amount")
    grant_pc = _opt_float("amt_pc")
    grant_pc_post = _opt_float("amt_pc_post")
    ctcl_treated = (
        _coerce_nullable_int(raw["treat"], col_name="treat")
        if "treat" in raw.columns
        else pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.int64()))
    )
    received_grant = (grant_amt.fillna(0.0) > 0.0) | (ctcl_treated.fillna(0) == 1)

    out_cols: dict[str, Any] = {
        "Year": years,
        "State_Abbr": states,
        "county_fips_2022": c2022,
        "county_fips_2020": c2020,
        "county": (
            clean_opt_str(raw["county"])
            if "county" in raw.columns
            else pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        ),
        "state_id": (
            _coerce_nullable_int(raw["state_id"], col_name="state_id")
            if "state_id" in raw.columns
            else pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.int64()))
        ),
        "grant_amount_usd": grant_amt,
        "grant_amount_per_capita": grant_pc,
        "grant_amount_per_capita_post": grant_pc_post,
        "ctcl_treated": ctcl_treated,
        "received_ctcl_grant": pd.Series(
            received_grant.to_numpy(dtype=bool),
            index=raw.index,
            dtype=pd.ArrowDtype(pa.bool_()),
        ),
        "comms": (
            clean_opt_str(raw["comms"])
            if "comms" in raw.columns
            else pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        ),
    }

    covs = (
        (*_COMMON_FLOAT_COVARIATES, *_MAIN_ONLY_FLOAT_COVARIATES)
        if include_main_only_cols
        else _COMMON_FLOAT_COVARIATES
    )
    for col in covs:
        out_cols[col] = _opt_float(col)

    out = pd.DataFrame(out_cols, index=raw.index)
    dup_mask = out.duplicated(subset=["Year", "county_fips_2020"], keep=False)
    if dup_mask.any():
        dups = (
            out.loc[dup_mask, ["Year", "county_fips_2020"]]
            .drop_duplicates()
            .head(5)
            .to_dict("records")
        )
        raise ValueError(
            f"CTCL table {tab_path.name} has duplicate (Year, county_fips_2020): {dups}"
        )

    out = out.sort_values(
        by=["Year", "State_Abbr", "county_fips_2020"], kind="mergesort"
    ).reset_index(drop=True)
    target_schema = CTCL_MAIN_SCHEMA if include_main_only_cols else CTCL_SMALL_COUNTIES_SCHEMA
    return apply_arrow_schema(out, target_schema)


def build_ctcl(
    data_dir: Path | None = None,
    *,
    metadata_url: str = CTCL_METADATA_URL,
    base_url: str = DATAVERSE_BASE_URL,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> CtclBuildResult:
    """Download, normalize, and emit Parquet, SHA-256 receipts, and ODCS contracts for CTCL."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    tab_paths, raw_shas, specs = download_ctcl_tabs(
        paths.raw_dir,
        metadata_url=metadata_url,
        base_url=base_url,
        sleep_seconds=sleep_seconds,
        sleep_fn=sleep_fn,
        transport=transport,
        offline=offline,
    )

    main_df = parse_ctcl_tab(tab_paths[CTCL_MAIN_TAB], include_main_only_cols=True)
    small_df = parse_ctcl_tab(tab_paths[CTCL_SMALL_COUNTIES_TAB], include_main_only_cols=False)

    def _urls_for(fname: str) -> list[str]:
        urls = [metadata_url]
        if fname in specs:
            urls.append(specs[fname].download_url)
        return urls

    main_pq, main_rec = write_parquet_with_receipt(
        main_df,
        paths.external_dir / "ctcl_grants_panel.parquet",
        source_urls=_urls_for(CTCL_MAIN_TAB),
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={CTCL_MAIN_TAB: raw_shas[CTCL_MAIN_TAB]},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "doi": CTCL_DOI,
            "source_table": CTCL_MAIN_TAB,
            "treated_rows": int(main_df["received_ctcl_grant"].fillna(False).sum()),
        },
    )
    main_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(main_pq, DATASET_SPECS["ctcl_grants_panel"]),
        main_pq.with_suffix(".odcs.json"),
    )

    small_pq, small_rec = write_parquet_with_receipt(
        small_df,
        paths.external_dir / "ctcl_grants_with_small_counties.parquet",
        source_urls=_urls_for(CTCL_SMALL_COUNTIES_TAB),
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={CTCL_SMALL_COUNTIES_TAB: raw_shas[CTCL_SMALL_COUNTIES_TAB]},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "doi": CTCL_DOI,
            "source_table": CTCL_SMALL_COUNTIES_TAB,
            "treated_rows": int(small_df["received_ctcl_grant"].fillna(False).sum()),
        },
    )
    small_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(
            small_pq, DATASET_SPECS["ctcl_grants_with_small_counties"]
        ),
        small_pq.with_suffix(".odcs.json"),
    )

    row_counts = {
        "ctcl_grants_panel": len(main_df),
        "ctcl_grants_with_small_counties": len(small_df),
    }
    logger.success(f"Built CTCL 2020 grants finance artifacts: {row_counts}")
    return CtclBuildResult(
        paths=paths,
        main_parquet=main_pq,
        main_receipt=main_rec,
        main_odcs=main_odcs,
        small_counties_parquet=small_pq,
        small_counties_receipt=small_rec,
        small_counties_odcs=small_odcs,
        row_counts=row_counts,
        file_specs=specs,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest CTCL 2020 Grants Panel Harvard Dataverse tables."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=DEFAULT_SLEEP_SECONDS,
        help=f"Minimum delay between Dataverse HTTP calls (default: {DEFAULT_SLEEP_SECONDS}s).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw .tab files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_ctcl(
        args.data_dir,
        sleep_seconds=args.sleep_seconds,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "CTCL_DOI",
    "CTCL_MAIN_SCHEMA",
    "CTCL_MAIN_TAB",
    "CTCL_METADATA_URL",
    "CTCL_SMALL_COUNTIES_SCHEMA",
    "CTCL_SMALL_COUNTIES_TAB",
    "CTCL_TARGET_FILES",
    "DATASET_SPECS",
    "DEFAULT_SLEEP_SECONDS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "CtclBuildResult",
    "DataverseFileSpec",
    "build_ctcl",
    "download_ctcl_tabs",
    "main",
    "parse_ctcl_tab",
    "resolve_ctcl_dataverse_files",
]
