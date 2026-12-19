"""Tier A connector for Ferrer, Geyn, & Thompson (2024) Local Election Officials dataset.

Fetches the zero-Guestbook Harvard Dataverse replication archive
(``doi:10.7910/DVN/SHYPDU``, v1.0) by resolving datafile IDs via the Dataverse
dataset metadata API and downloading the three core tab-delimited tables:

- ``county_demographics.tab`` (~9.4 MB)
- ``did_election_analysis_data.tab`` (~6.5 MB)
- ``elec_did_data.tab`` (~3.1 MB)

Hardened Dataverse & schema rules:
1. Polite request pacing (default ``>= 1.5s`` between HTTP calls) and strict
   rejection of ``application/xhtml+xml`` / HTML throttle or WAF responses on
   both metadata and datafile requests.
2. Accurate 5-digit ``county_fips_2022`` normalization from ``fips`` (or
   ``state_fips`` + 3-digit ``county_fips`` fallback—never zero-padding the
   3-digit ``county_fips`` suffix directly!) plus ``(State_Abbr, county)``
   crosswalk backfill for ``elec_did_data.tab`` which omits ``fips`` upstream.
3. ``voter_aggregate`` grain enforcement: computes a non-PII ``clerk_turnover``
   flag from consecutive clerk names within ``(State_Abbr, county, office)``
   and drops personal ``name`` / ``original_name`` columns before Parquet write.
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
    assert_tier_a_url_safe,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.io import (
    apply_default_file_mode,
    clean_opt_str,
    clean_opt_str_scalar,
    file_sha256,
    is_exact_int_array,
    to_arrow_string,
)

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "governance/ferrer"

FERRER_DOI: str = "doi:10.7910/DVN/SHYPDU"
DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
DATAVERSE_METADATA_URL: str = (
    f"{DATAVERSE_BASE_URL}/api/datasets/:persistentId/?persistentId={FERRER_DOI}"
)
DEFAULT_PACE_SECONDS: float = 1.5

TARGET_TAB_FILES: tuple[str, ...] = (
    "county_demographics.tab",
    "did_election_analysis_data.tab",
    "elec_did_data.tab",
)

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
    b"just a moment...",
    b"too many requests",
    b"access denied",
)

_CLERK_NAME_COLS: frozenset[str] = frozenset({"name", "original_name"})

_STRING_COLS: frozenset[str] = frozenset(
    {
        "state",
        "county",
        "party",
        "office",
        "elec_timing",
        "State_Abbr",
        "county_fips_2022",
    }
)

_INT_COLS: frozenset[str] = frozenset(
    {
        "Year",
        "clerk_election_year",
        "policy_year",
        "max_year",
        "next_elec",
        "term",
        "term_length",
        "rank",
        "clerk_tier",
        "state_id",
        "county_fips",
        "vra_covered",
        "vbm",
        "dem",
        "rep",
        "inc",
        "has_inc",
        "first_inc_val",
        "know_winner_only",
        "not_in_scope",
        "unexpected_timing",
        "region_ne",
        "region_mw",
        "region_s",
        "region_w",
    }
)

_FIVE_DIGIT_RE = re.compile(r"^\d{5}$")

FERRER_COUNTY_DEMOGRAPHICS_CORE_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county", pa.string()),
        ("state_fips", pa.string()),
    ]
)

FERRER_DID_ELECTION_ANALYSIS_CORE_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county", pa.string()),
        ("state_fips", pa.string()),
        ("clerk_election_year", pa.int64()),
        ("clerk_turnover", pa.bool_()),
    ]
)

FERRER_ELEC_DID_CORE_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county", pa.string()),
        ("clerk_election_year", pa.int64()),
        ("clerk_turnover", pa.bool_()),
    ]
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

_COUNTY_2022_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_county_2022 (5-digit Census 2022+ county/equivalent FIPS)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ferrer_county_demographics": DatasetSpec(
        dataset_id="governance_ferrer_county_demographics",
        table_name="ferrer_county_demographics",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Ferrer, Geyn, & Thompson (2024) county_demographics.tab (doi:10.7910/DVN/SHYPDU); "
            "county_fips_2022 is constructed from fips or (state_fips, 3-digit county_fips).",
            "state_fips is normalized to canonical 2-digit zero-padded Utf8.",
        ),
        description=(
            "Ferrer-Geyn-Thompson county-year demographic and clerk-tier covariates from Harvard "
            "Dataverse."
        ),
        physical_name="ferrer_county_demographics.parquet",
        tags=("governance", "ferrer", "leo", "dataverse"),
    ),
    "ferrer_did_election_analysis": DatasetSpec(
        dataset_id="governance_ferrer_did_election_analysis",
        table_name="ferrer_did_election_analysis",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        concept_tags={"Year": "calendar-year", "clerk_election_year": "election-year"},
        caveats=(
            "Personal clerk name columns (name, original_name) are dropped after computing the "
            "non-PII boolean clerk_turnover indicator to enforce voter_aggregate grain.",
            "Rows may span multiple offices per county-year; Year records policy_year while "
            "clerk_election_year records the underlying clerk election year.",
        ),
        description=(
            "Ferrer-Geyn-Thompson difference-in-differences election administration analysis "
            "panel (PII-free voter_aggregate grain with clerk_turnover)."
        ),
        physical_name="ferrer_did_election_analysis.parquet",
        tags=("governance", "ferrer", "leo", "did"),
    ),
    "ferrer_elec_did": DatasetSpec(
        dataset_id="governance_ferrer_elec_did",
        table_name="ferrer_elec_did",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        concept_tags={"Year": "calendar-year", "clerk_election_year": "election-year"},
        caveats=(
            "Upstream elec_did_data.tab omits fips; county_fips_2022 is backfilled via "
            "(State_Abbr, county) crosswalk from county_demographics and did_election_analysis.",
            "Personal clerk name columns are dropped after computing clerk_turnover.",
        ),
        description=(
            "Ferrer-Geyn-Thompson county-office election clerk turnover panel with backfilled "
            "5-digit county_fips_2022."
        ),
        physical_name="ferrer_elec_did.parquet",
        tags=("governance", "ferrer", "leo", "turnover"),
    ),
}


@dataclass(frozen=True)
class DataverseFileSpec:
    """Resolved Harvard Dataverse datafile metadata for one target `.tab` table."""

    filename: str
    file_id: int
    download_url: str
    directory_label: str | None = None
    filesize: int | None = None


@dataclass(frozen=True)
class FerrerBuildResult:
    """Outputs and provenance receipts produced by `build_ferrer`."""

    paths: CompanionPaths
    county_demographics_parquet: Path
    county_demographics_receipt: Path
    did_election_analysis_parquet: Path
    did_election_analysis_receipt: Path
    elec_did_parquet: Path
    elec_did_receipt: Path
    row_counts: dict[str, int]
    file_specs: dict[str, DataverseFileSpec]


def _assert_not_xhtml_or_html_response(resp: httpx.Response, *, context: str) -> None:
    """Fail closed if Harvard Dataverse returns an XHTML/HTML throttle or error page."""
    content_type = (resp.headers.get("content-type") or "").lower()
    for bad_ct in _THROTTLE_CONTENT_TYPES:
        if bad_ct in content_type:
            raise ValueError(
                f"Rejected Dataverse throttle/HTML response ({content_type!r}) for {context}."
            )


def _validate_non_xhtml_bytes(path: Path, *, expected: str) -> None:
    """Reject empty files and XML/XHTML/HTML throttle payloads stored or downloaded on disk."""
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


def resolve_dataverse_tab_files(
    metadata: Mapping[str, Any],
    *,
    target_files: Sequence[str] = TARGET_TAB_FILES,
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, DataverseFileSpec]:
    """Resolve target `.tab` filenames to Dataverse datafile IDs from dataset metadata JSON."""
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
        dir_label = clean_opt_str_scalar(entry.get("directoryLabel"))
        resolved[canonical] = DataverseFileSpec(
            filename=canonical,
            file_id=file_id,
            download_url=dl_url,
            directory_label=dir_label,
            filesize=filesize,
        )

    missing = [name for name in target_files if name not in resolved]
    if missing:
        raise ValueError(
            f"Dataverse dataset {FERRER_DOI} metadata missing required .tab file(s): {missing}."
        )
    return resolved


def _stream_dataverse_file(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    expected: str,
    timeout: float = 120.0,
) -> tuple[Path, str]:
    """Stream one Dataverse URL atomically, rejecting XHTML/HTML throttle responses."""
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


def download_ferrer_tabs(
    raw_dir: Path,
    *,
    metadata_url: str = DATAVERSE_METADATA_URL,
    base_url: str = DATAVERSE_BASE_URL,
    target_files: Sequence[str] = TARGET_TAB_FILES,
    pace_seconds: float = DEFAULT_PACE_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 120.0,
) -> tuple[dict[str, Path], dict[str, str], dict[str, DataverseFileSpec]]:
    """Resolve and download the Ferrer `.tab` files with polite pacing and XHTML guard."""
    if pace_seconds < 0:
        raise ValueError(f"pace_seconds must be non-negative, got {pace_seconds!r}.")
    assert_tier_a_url_safe(metadata_url)

    out_dir = Path(raw_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    meta_cache = out_dir / "dataset_metadata.json"

    # Check if every required raw `.tab` file is already cached locally.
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
            specs = resolve_dataverse_tab_files(
                json.loads(meta_cache.read_text(encoding="utf-8")),
                target_files=target_files,
                base_url=base_url,
            )
        return cached_paths, cached_shas, specs

    if offline:
        missing = [f for f in target_files if f not in cached_paths]
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached Ferrer .tab file(s) "
            f"{missing} in {out_dir}."
        )

    eff_transport = blocked_network_transport() if offline else transport
    requests_made = 0

    def _pace() -> None:
        nonlocal requests_made
        if requests_made > 0 and pace_seconds > 0:
            sleep_fn(pace_seconds)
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

        specs = resolve_dataverse_tab_files(
            metadata,
            target_files=target_files,
            base_url=base_url,
        )

        paths: dict[str, Path] = dict(cached_paths)
        shas: dict[str, str] = dict(cached_shas)
        for fname in target_files:
            if fname in paths:
                continue
            spec = specs[fname]
            _pace()
            dl_path, sha = _stream_dataverse_file(
                spec.download_url,
                out_dir / fname,
                client=client,
                expected="tab",
                timeout=timeout,
            )
            paths[fname] = dl_path
            shas[fname] = sha

    return paths, shas, specs


def _coerce_nullable_int_series(series: pd.Series, *, col_name: str) -> pd.Series:
    """Parse integer-valued float/string Series (e.g. '2000.0') into nullable Arrow int64."""
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        raise ValueError(f"Ferrer column {col_name!r} contains non-integer values.")
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def _normalize_county_name_key(series: pd.Series) -> pd.Series:
    """Normalize county names for deterministic `(State_Abbr, county)` crosswalk lookup."""
    s = to_arrow_string(series).str.strip().str.upper()
    s = s.str.replace(r"\s+", " ", regex=True)
    return s


def _extract_ferrer_county_fips(df: pd.DataFrame) -> pd.Series:
    """Derive 5-digit `county_fips_2022` from `fips` or (`state_fips`, 3-digit `county_fips`)."""
    n = len(df)
    if "fips" in df.columns:
        result = normalize_county_fips(df["fips"])
    else:
        result = pd.Series([None] * n, index=df.index, dtype=pd.ArrowDtype(pa.string()))

    if "state_fips" in df.columns and "county_fips" in df.columns and result.isna().any():
        st_num = pd.to_numeric(df["state_fips"], errors="coerce")
        cty_num = pd.to_numeric(df["county_fips"], errors="coerce")
        filled = result.tolist()
        for idx, (cur, st_v, cty_v) in enumerate(zip(filled, st_num.tolist(), cty_num.tolist())):
            if cur is not None and not pd.isna(cur):
                continue
            if pd.isna(st_v) or pd.isna(cty_v):
                continue
            if not (np.isfinite(st_v) and np.isfinite(cty_v)):
                continue
            st_i = int(round(float(st_v)))
            cty_i = int(round(float(cty_v)))
            if 1 <= st_i <= 99 and 1 <= cty_i <= 999:
                code = f"{st_i:02d}{cty_i:03d}"
                if _FIVE_DIGIT_RE.match(code):
                    filled[idx] = code
        result = pd.Series(filled, index=df.index, dtype=pd.ArrowDtype(pa.string()))

    return result


def _normalize_state_fips_series(series: pd.Series) -> pd.Series:
    """Normalize numeric/string state FIPS (e.g. '1.0', '6', '06') to 2-digit zero-padded Utf8."""
    num = pd.to_numeric(series, errors="coerce")
    out_vals: list[str | None] = []
    for raw_val, num_val in zip(series.tolist(), num.tolist()):
        if pd.notna(num_val) and np.isfinite(num_val):
            val_i = int(round(float(num_val)))
            if 1 <= val_i <= 99:
                out_vals.append(f"{val_i:02d}")
                continue
        cleaned = clean_opt_str_scalar(raw_val)
        if cleaned is not None and re.fullmatch(r"\d{1,2}", cleaned):
            val_i = int(cleaned)
            if 1 <= val_i <= 99:
                out_vals.append(f"{val_i:02d}")
                continue
        out_vals.append(None)
    return pd.Series(out_vals, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def build_ferrer_county_crosswalk(
    *tables: pd.DataFrame,
) -> dict[tuple[str, str], str]:
    """Build an unambiguous `(State_Abbr, COUNTY_NAME) -> county_fips_2022` mapping."""
    candidates: dict[tuple[str, str], set[str]] = {}
    for df in tables:
        if not {"State_Abbr", "county", "county_fips_2022"}.issubset(df.columns):
            continue
        sub = df[["State_Abbr", "county", "county_fips_2022"]].dropna()
        if sub.empty:
            continue
        st_vals = sub["State_Abbr"].astype(str).str.strip().str.upper().tolist()
        cty_vals = _normalize_county_name_key(sub["county"]).tolist()
        fips_vals = sub["county_fips_2022"].astype(str).str.strip().tolist()
        for st, cty, fips in zip(st_vals, cty_vals, fips_vals):
            if st and cty and _FIVE_DIGIT_RE.match(fips):
                candidates.setdefault((st, cty), set()).add(fips)
    return {key: next(iter(vals)) for key, vals in candidates.items() if len(vals) == 1}


def _compute_clerk_turnover(df: pd.DataFrame) -> pd.Series:
    """Compute a non-PII boolean turnover indicator from clerk `name` before dropping names."""
    n = len(df)
    if (
        n == 0
        or "name" not in df.columns
        or "State_Abbr" not in df.columns
        or "county" not in df.columns
    ):
        return pd.Series([pd.NA] * n, index=df.index, dtype=pd.ArrowDtype(pa.bool_()))

    work = pd.DataFrame(
        {
            "orig_idx": np.arange(n),
            "state_k": to_arrow_string(df["State_Abbr"]).fillna(""),
            "county_k": _normalize_county_name_key(df["county"]).fillna(""),
            "office_k": (
                to_arrow_string(df["office"]).str.strip().str.upper().fillna("")
                if "office" in df.columns
                else pd.Series([""] * n, index=df.index)
            ),
            "order_year": pd.to_numeric(
                df["clerk_election_year"] if "clerk_election_year" in df.columns else df["Year"],
                errors="coerce",
            ),
            "policy_year": pd.to_numeric(df["Year"], errors="coerce"),
            "clerk_name": clean_opt_str(df["name"]).str.upper(),
        },
        index=df.index,
    )
    work = work.sort_values(
        by=["state_k", "county_k", "office_k", "order_year", "policy_year", "orig_idx"],
        kind="mergesort",
    )

    turnover_out: list[bool | None] = [None] * n
    prev_group: tuple[str, str, str] | None = None
    prev_name: str | None = None
    prev_elec_year: float | None = None

    for row in work.itertuples(index=False):
        grp = (row.state_k, row.county_k, row.office_k)
        cur_name = None if pd.isna(row.clerk_name) else str(row.clerk_name)
        cur_elec = None if pd.isna(row.order_year) else float(row.order_year)
        if grp != prev_group:
            prev_group = grp
            prev_name = cur_name
            prev_elec_year = cur_elec
            turnover_out[row.orig_idx] = None
            continue
        if cur_name is None or prev_name is None:
            turnover_out[row.orig_idx] = None
        elif cur_elec is not None and prev_elec_year is not None and cur_elec == prev_elec_year:
            # Same clerk election replicated across multiple policy years in term.
            turnover_out[row.orig_idx] = False
        else:
            turnover_out[row.orig_idx] = cur_name != prev_name
        if cur_name is not None:
            prev_name = cur_name
        if cur_elec is not None:
            prev_elec_year = cur_elec

    return pd.Series(turnover_out, index=df.index, dtype=pd.ArrowDtype(pa.bool_()))


def parse_ferrer_tab(
    path: Path,
    *,
    table_kind: str,
    county_crosswalk: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse one Ferrer Dataverse `.tab` file into a clean `voter_aggregate` Arrow DataFrame."""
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

    out = raw.copy()

    # 1. Normalize State_Abbr from `state`
    if "state" not in out.columns:
        raise ValueError(
            f"Ferrer table {table_kind!r} ({tab_path}) missing required 'state' column."
        )
    out["State_Abbr"] = normalize_state_abbr(out["state"])

    # 2. Normalize Year (preferring policy_year, falling back to year)
    if "policy_year" in out.columns:
        year_raw = out["policy_year"].copy()
        if "year" in out.columns:
            year_raw = year_raw.where(year_raw.notna(), out["year"])
        out["Year"] = _coerce_nullable_int_series(year_raw, col_name="policy_year")
        if "year" in out.columns:
            out["clerk_election_year"] = _coerce_nullable_int_series(out["year"], col_name="year")
    elif "year" in out.columns:
        out["Year"] = _coerce_nullable_int_series(out["year"], col_name="year")
    else:
        raise ValueError(
            f"Ferrer table {table_kind!r} ({tab_path}) missing both 'policy_year' and 'year'."
        )

    # 3. Normalize 5-digit county_fips_2022 (with crosswalk backfill for elec_did_data.tab)
    out["county_fips_2022"] = _extract_ferrer_county_fips(out)
    if county_crosswalk and "county" in out.columns and out["county_fips_2022"].isna().any():
        filled = out["county_fips_2022"].tolist()
        st_vals = out["State_Abbr"].astype(str).str.strip().str.upper().tolist()
        cty_vals = _normalize_county_name_key(out["county"]).tolist()
        for idx, (cur, st, cty) in enumerate(zip(filled, st_vals, cty_vals)):
            if cur is None or pd.isna(cur):
                mapped = county_crosswalk.get((st, cty))
                if mapped is not None:
                    filled[idx] = mapped
        out["county_fips_2022"] = pd.Series(
            filled, index=out.index, dtype=pd.ArrowDtype(pa.string())
        )
    if "state_fips" in out.columns:
        out["state_fips"] = _normalize_state_fips_series(out["state_fips"])

    # 4. Derive non-PII clerk_turnover flag (when personal clerk names exist), then drop names!
    if _CLERK_NAME_COLS & set(out.columns):
        out["clerk_turnover"] = _compute_clerk_turnover(out)
        drop_cols = [c for c in out.columns if c.lower() in _CLERK_NAME_COLS]
        out = out.drop(columns=drop_cols)

    # Drop redundant raw `state` and `year` columns after promotion to canonical keys
    redundant = [c for c in ("state", "year") if c in out.columns]
    if redundant:
        out = out.drop(columns=redundant)

    # 5. Normalize remaining columns to Arrow dtypes
    for col in list(out.columns):
        if col in {
            "State_Abbr",
            "state_fips",
            "county_fips_2022",
            "Year",
            "clerk_election_year",
            "clerk_turnover",
        }:
            continue
        if col in _STRING_COLS:
            out[col] = clean_opt_str(out[col])
        elif col in _INT_COLS:
            num = pd.to_numeric(out[col], errors="coerce")
            valid = num.dropna()
            if valid.empty or is_exact_int_array(valid):
                out[col] = num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))
            else:
                out[col] = num.astype("Float64").astype(pd.ArrowDtype(pa.float64()))
        else:
            num = pd.to_numeric(out[col], errors="coerce")
            non_null_raw = out[col].dropna()
            if not non_null_raw.empty and num.notna().sum() == 0:
                out[col] = clean_opt_str(out[col])
            else:
                out[col] = num.astype("Float64").astype(pd.ArrowDtype(pa.float64()))

    # Put canonical join keys first
    lead = [
        c
        for c in ("Year", "State_Abbr", "county_fips_2022", "county", "clerk_election_year")
        if c in out.columns
    ]
    rest = [c for c in out.columns if c not in lead]
    return out.loc[:, lead + rest].reset_index(drop=True)


def build_ferrer(
    data_dir: Path | None = None,
    *,
    metadata_url: str = DATAVERSE_METADATA_URL,
    base_url: str = DATAVERSE_BASE_URL,
    pace_seconds: float = DEFAULT_PACE_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> FerrerBuildResult:
    """Download, normalize, and write receipt-backed Parquet files for Ferrer-Geyn-Thompson."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    tab_paths, raw_shas, specs = download_ferrer_tabs(
        paths.raw_dir,
        metadata_url=metadata_url,
        base_url=base_url,
        pace_seconds=pace_seconds,
        sleep_fn=sleep_fn,
        transport=transport,
        offline=offline,
    )

    demo_df = parse_ferrer_tab(
        tab_paths["county_demographics.tab"], table_kind="county_demographics"
    )
    did_df = parse_ferrer_tab(
        tab_paths["did_election_analysis_data.tab"],
        table_kind="did_election_analysis",
    )
    crosswalk = build_ferrer_county_crosswalk(demo_df, did_df)
    elec_df = parse_ferrer_tab(
        tab_paths["elec_did_data.tab"],
        table_kind="elec_did",
        county_crosswalk=crosswalk,
    )

    def _urls_for(fname: str) -> list[str]:
        urls = [metadata_url]
        if fname in specs:
            urls.append(specs[fname].download_url)
        return urls

    demo_pq, demo_rec = write_parquet_with_receipt(
        demo_df,
        paths.external_dir / "ferrer_county_demographics.parquet",
        source_urls=_urls_for("county_demographics.tab"),
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"county_demographics.tab": raw_shas["county_demographics.tab"]},
        extra_meta={"doi": FERRER_DOI, "source_table": "county_demographics.tab"},
    )
    did_pq, did_rec = write_parquet_with_receipt(
        did_df,
        paths.external_dir / "ferrer_did_election_analysis.parquet",
        source_urls=_urls_for("did_election_analysis_data.tab"),
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"did_election_analysis_data.tab": raw_shas["did_election_analysis_data.tab"]},
        extra_meta={"doi": FERRER_DOI, "source_table": "did_election_analysis_data.tab"},
    )
    elec_pq, elec_rec = write_parquet_with_receipt(
        elec_df,
        paths.external_dir / "ferrer_elec_did.parquet",
        source_urls=_urls_for("elec_did_data.tab"),
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={"elec_did_data.tab": raw_shas["elec_did_data.tab"]},
        extra_meta={
            "doi": FERRER_DOI,
            "source_table": "elec_did_data.tab",
            "crosswalk_backfilled_fips_rows": int(elec_df["county_fips_2022"].notna().sum()),
        },
    )

    row_counts = {
        "county_demographics": len(demo_df),
        "did_election_analysis": len(did_df),
        "elec_did": len(elec_df),
    }
    logger.success(f"Built Ferrer governance artifacts: {row_counts}")
    return FerrerBuildResult(
        paths=paths,
        county_demographics_parquet=demo_pq,
        county_demographics_receipt=demo_rec,
        did_election_analysis_parquet=did_pq,
        did_election_analysis_receipt=did_rec,
        elec_did_parquet=elec_pq,
        elec_did_receipt=elec_rec,
        row_counts=row_counts,
        file_specs=specs,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest Ferrer-Geyn-Thompson Local Election Officials Dataverse tables."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--pace-seconds",
        type=float,
        default=DEFAULT_PACE_SECONDS,
        help=f"Minimum delay between Dataverse HTTP calls (default: {DEFAULT_PACE_SECONDS}s).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw .tab files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_ferrer(
        args.data_dir,
        pace_seconds=args.pace_seconds,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
