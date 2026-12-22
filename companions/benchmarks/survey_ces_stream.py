"""Cooperative Election Study (CES) streaming aggregator for Cumulative 2006-2025 & annual waves.

Tier C (`voter_aggregate`) companion benchmark connector.

Key operational and methodological guardrails:
1. **Feather-first zero-Guestbook Harvard Dataverse ingestion + Stata/CSV streaming fallbacks:**
   - Primary cumulative source: ``doi:10.7910/DVN/II2DB6`` (v12.0), preferring native Arrow
     ``cumulative_2006-2025.feather`` (~144 MB, 5x smaller than the 724.8 MB ``.dta``) read
     batch-by-batch via ``pyarrow.ipc`` / ``pyarrow.feather`` with column projection.
   - Optional fallbacks: chunked Stata reader via ``pandas.read_stata(..., chunksize=50_000)``
     (strictly zero ``pyreadstat``) and chunked annual wave CSVs
     (``2022``: ``doi:10.7910/DVN/PR4L8P``, ``2024``: ``doi:10.7910/DVN/X11EP6``,
     ``2025``: ``doi:10.7910/DVN/DFUGJR``).
2. **Dataverse request pacing & XHTML throttle guard:**
   - Enforces configurable pacing (default ``sleep_seconds=1.5``) between Harvard Dataverse
     requests.
   - Rejects ``application/xhtml+xml`` / ``text/html`` throttle or maintenance pages both on
     HTTP ``Content-Type`` headers and on first-chunk payload bytes before persisting.
3. **Disk headroom guard, streaming aggregation, raw shredding, and offline receipt reuse:**
   - Verifies ``assert_disk_headroom`` BEFORE downloading large blobs.
   - Streams chunks directly into compact ``(Year, State_Abbr)`` and pooled
     ``(Year, State_Abbr, county_fips_2022)`` Parquet artifacts with sibling ``.sha256.json``
     receipts recording ``raw_sha256``.
   - When ``shred_raw=True`` (default), verifies the freshly written Parquet receipts via
     :func:`companions.common.verify_parquet_receipt` and immediately deletes transient raw
     blobs ``>= 50 MB`` under ``raw/companions_local/benchmarks/ces_stream/``.
   - In ``offline=True`` mode, verifies and reuses existing receipt-backed Parquet files via
     :func:`companions.common.verify_parquet_receipt` even after raw blobs have been shredded.
4. **PII / entity-grain guard:**
   Never emits respondent-level identifiers or ``birthyr``; enforces
   ``assert_entity_grain_pii_clean(..., entity_grain="voter_aggregate")`` on every output.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any, Literal

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.feather as pf
import pyarrow.ipc as ipc

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.cvap import STATE_FIPS_TO_META
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256

CONNECTOR_NAME: str = "survey_ces_stream"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "benchmarks/ces_stream"

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
CES_CUMULATIVE_DOI: str = "doi:10.7910/DVN/II2DB6"
CES_CUMULATIVE_VERSION: str = "12.0"
CES_CUMULATIVE_FEATHER_FILENAME: str = "cumulative_2006-2025.feather"
CES_CUMULATIVE_DTA_FILENAME: str = "cumulative_2006-2025.dta"

CES_ANNUAL_DOIS: dict[int, str] = {
    2022: "doi:10.7910/DVN/PR4L8P",
    2024: "doi:10.7910/DVN/X11EP6",
    2025: "doi:10.7910/DVN/DFUGJR",
}

DEFAULT_DATAVERSE_SLEEP_SECONDS: float = 1.5
DEFAULT_STATA_CHUNKSIZE: int = 50_000
RAW_SHRED_THRESHOLD_BYTES: int = 50_000_000  # 50 MB

CesFormat = Literal["feather", "dta", "csv"]
PreferredCesFormat = Literal["auto", "feather", "dta", "csv"]

_FEATHER_MAGICS: tuple[bytes, ...] = (b"ARROW1", b"FEA1")
_STATA_XML_MAGIC: bytes = b"<stata_dta>"
_STATA_LEGACY_FIRST_BYTES: frozenset[int] = frozenset(range(0x6C, 0x74))
_XHTML_THROTTLE_MARKERS: tuple[bytes, ...] = (
    b"application/xhtml+xml",
    b"http://www.w3.org/1999/xhtml",
    b"<!doctype html",
    b"<html",
    b"cf-mitigated",
    b"just a moment",
    b"too many requests",
)

_STATE_NAME_TO_ABBR: dict[str, str] = {
    name.upper(): abbr for abbr, name in STATE_FIPS_TO_META.values()
}
_STATE_NAME_TO_ABBR["WASHINGTON DC"] = "DC"
_STATE_NAME_TO_ABBR["WASHINGTON, D.C."] = "DC"
_STATE_NAME_TO_ABBR["DISTRICT OF COLUMBIA"] = "DC"
_VALID_STATE_ABBRS: frozenset[str] = frozenset(STATE_FIPS_TO_ABBR.values())

_WEIGHT_CANDIDATES: tuple[str, ...] = (
    "weight_cumulative",
    "weight",
    "commonweight",
    "commonpostweight",
    "vvweight",
    "vvweight_post",
)
_COUNTY_COL_CANDIDATES: tuple[str, ...] = (
    "county_fips",
    "countyfips",
    "county_fips_2022",
    "countyfips_post",
    "county_fips_post",
)
_VV_TURNOUT_CANDIDATES: tuple[str, ...] = ("vv_turnout_gvm", "vv_turnout_gen")
_SELF_TURNOUT_EXACT_CANDIDATES: tuple[str, ...] = (
    "voted_turnout_self",
    "intent_turnout_self",
)
_MODE_EXACT_CANDIDATES: tuple[str, ...] = ("voted_mode", "mode", "vote_mode")
_CC_401_RE = re.compile(r"^cc\d{2}_401$", re.IGNORECASE)
_CC_403_RE = re.compile(r"^cc\d{2}_403$", re.IGNORECASE)

_CANDIDATE_SOURCE_COLS_LOW: frozenset[str] = frozenset(
    {
        "year",
        "st",
        "state_abbr",
        "state",
        "inputstate",
        "state_fips",
        *_COUNTY_COL_CANDIDATES,
        *_WEIGHT_CANDIDATES,
        *_VV_TURNOUT_CANDIDATES,
        "vv_regstatus",
        *_SELF_TURNOUT_EXACT_CANDIDATES,
        *_MODE_EXACT_CANDIDATES,
        "pid3",
        "race",
        "gender",
        "gender4",
        "educ",
        "age",
        "birthyr",
    }
)

_ACCUM_COLS: tuple[str, ...] = (
    "unweighted_n",
    "weighted_n",
    "weight_sq_sum",
    "county_cov_num",
    "vv_valid_n",
    "vv_den",
    "vv_voted_num",
    "vv_matched_den",
    "vv_reg_den",
    "vv_reg_active_num",
    "self_valid_n",
    "self_den",
    "self_voted_num",
    "mode_valid_n",
    "mode_den",
    "mode_ed_num",
    "mode_early_num",
    "mode_mail_num",
    "pid3_den",
    "pid3_dem_num",
    "pid3_rep_num",
    "pid3_ind_num",
    "race_den",
    "race_white_num",
    "race_black_num",
    "race_hispanic_num",
    "race_asian_num",
    "race_other_num",
    "gender_den",
    "gender_female_num",
    "educ_den",
    "educ_ba_num",
    "age_den",
    "age_num",
)

_SHARED_METRIC_SCHEMA_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("unweighted_n", pa.int64()),
    ("weighted_n", pa.float64()),
    ("effective_n", pa.float64()),
    ("vv_turnout_valid_n", pa.int64()),
    ("vv_turnout_rate", pa.float64()),
    ("vv_turnout_matched_rate", pa.float64()),
    ("vv_file_match_share", pa.float64()),
    ("vv_reg_active_share", pa.float64()),
    ("self_turnout_valid_n", pa.int64()),
    ("self_turnout_rate", pa.float64()),
    ("mode_valid_n", pa.int64()),
    ("mode_in_person_ed_share", pa.float64()),
    ("mode_early_in_person_share", pa.float64()),
    ("mode_mail_absentee_share", pa.float64()),
    ("pid3_dem_share", pa.float64()),
    ("pid3_rep_share", pa.float64()),
    ("pid3_ind_share", pa.float64()),
    ("race_white_share", pa.float64()),
    ("race_black_share", pa.float64()),
    ("race_hispanic_share", pa.float64()),
    ("race_asian_share", pa.float64()),
    ("race_other_share", pa.float64()),
    ("gender_female_share", pa.float64()),
    ("educ_ba_plus_share", pa.float64()),
    ("mean_age", pa.float64()),
)

CES_STATE_YEAR_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_coverage_share", pa.float64()),
        *_SHARED_METRIC_SCHEMA_FIELDS,
    ]
)

CES_COUNTY_YEAR_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        *_SHARED_METRIC_SCHEMA_FIELDS,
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
    description="Foreign key to single-PK dim_county_2022 (Census 2022+ county/equivalent FIPS).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ces_state_year": DatasetSpec(
        dataset_id="benchmarks_ces_state_year",
        table_name="ces_state_year",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Streaming weighted survey aggregates from Cumulative CES (2006-2025) and optional "
            "annual waves; spans both federal election and odd-numbered calendar years.",
            "Drops respondent identifiers and birthyr prior to output; Kish effective_n quantifies "
            "weighted sample precision.",
        ),
        description=(
            "State-by-year Cooperative Election Study (CES) weighted validated turnout, voting "
            "mode, partisan, and demographic survey aggregates."
        ),
        physical_name="ces_state_year.parquet",
        tags=("benchmarks", "ces", "survey", "turnout"),
    ),
    "ces_county_year": DatasetSpec(
        dataset_id="benchmarks_ces_county_year",
        table_name="ces_county_year",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "county_fips_2022"),
        relationships=(
            _STATE_DIM_REL,
            _COUNTY_2022_DIM_REL,
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="ces_state_year",
                to_columns=("Year", "State_Abbr"),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Parent state-year CES survey aggregate.",
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "County-level CES samples can have small unweighted_n / effective_n in rural counties; "
            "filter by effective_n before county-level inference.",
        ),
        description=(
            "County-by-year Cooperative Election Study (CES) weighted validated turnout, voting "
            "mode, and voter-experience survey aggregates."
        ),
        physical_name="ces_county_year.parquet",
        tags=("benchmarks", "ces", "survey", "county"),
    ),
}


@dataclass(frozen=True)
class CesRawAsset:
    """Metadata for one downloaded or locally staged CES microdata file."""

    path: Path
    sha256: str
    source_url: str
    source_format: CesFormat
    dataset_doi: str
    size_bytes: int
    wave_year: int | None = None
    in_managed_raw_dir: bool = False


class _DataversePacer:
    """Rate-limit consecutive Harvard Dataverse requests to `>= sleep_seconds`."""

    def __init__(
        self,
        sleep_seconds: float = DEFAULT_DATAVERSE_SLEEP_SECONDS,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if sleep_seconds < 0:
            raise ValueError(f"sleep_seconds must be >= 0, got {sleep_seconds!r}.")
        self.sleep_seconds = float(sleep_seconds)
        self._sleeper = sleeper
        self._requests_made = 0

    def before_request(self) -> None:
        if self._requests_made > 0 and self.sleep_seconds > 0.0:
            self._sleeper(self.sleep_seconds)
        self._requests_made += 1


def assert_not_dataverse_throttle(
    *,
    content_type: str = "",
    head_bytes: bytes = b"",
    url: str = "",
) -> None:
    """Fail closed if Dataverse returns an `application/xhtml+xml` or HTML throttle page."""
    ctype_low = str(content_type or "").lower()
    if "application/xhtml+xml" in ctype_low or "text/html" in ctype_low:
        raise ValueError(
            f"Rejected Harvard Dataverse XHTML/HTML throttle page "
            f"(Content-Type={content_type!r}) for {url}."
        )
    head_nobom = head_bytes[3:] if head_bytes.startswith(b"\xef\xbb\xbf") else head_bytes
    head_low = head_nobom[:1024].lstrip().lower()
    for marker in _XHTML_THROTTLE_MARKERS:
        if marker in head_low:
            raise ValueError(
                f"Rejected Harvard Dataverse XHTML/HTML throttle payload "
                f"(matched {marker!r}) for {url}."
            )


def _infer_ces_format(path: Path) -> CesFormat:
    suf = Path(path).suffix.lower()
    if suf in {".feather", ".ipc", ".arrow"}:
        return "feather"
    if suf == ".dta":
        return "dta"
    if suf in {".csv", ".tab", ".tsv"}:
        return "csv"
    raise ValueError(f"Unsupported CES file extension {suf!r} for {path}.")


def _validate_ces_raw_bytes(path: Path, expected_format: CesFormat) -> None:
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing CES raw file: {target}")
    size = target.stat().st_size
    if size == 0:
        raise ValueError(f"Empty 0-byte CES raw file: {target}")
    with target.open("rb") as fh:
        head = fh.read(1024)

    assert_not_dataverse_throttle(head_bytes=head, url=str(target))
    if expected_format == "feather":
        if not head.startswith(_FEATHER_MAGICS):
            raise ValueError(
                f"Invalid Feather/Arrow IPC magic for {target}: expected ARROW1/FEA1, "
                f"got {head[:24]!r}."
            )
    elif expected_format == "dta":
        is_xml_stata = head.startswith(_STATA_XML_MAGIC)
        is_legacy_stata = len(head) >= 2 and head[0] in _STATA_LEGACY_FIRST_BYTES
        if not (is_xml_stata or is_legacy_stata):
            raise ValueError(f"Invalid Stata .dta header for {target}: got {head[:24]!r}.")
    elif expected_format == "csv":
        if head.startswith(_FEATHER_MAGICS) or head.startswith(b"PK\x03\x04"):
            raise ValueError(
                f"Expected CSV/TSV text for {target}, got binary header {head[:16]!r}."
            )


def resolve_dataverse_datafile(
    doi: str,
    *,
    preferred_format: PreferredCesFormat = "feather",
    client: httpx.Client,
    pacer: _DataversePacer | None = None,
    dataverse_base_url: str = DATAVERSE_BASE_URL,
    timeout: float = 60.0,
) -> dict[str, Any]:
    """Query Harvard Dataverse dataset metadata and select the preferred CES datafile."""
    meta_url = f"{dataverse_base_url.rstrip('/')}/api/datasets/:persistentId/"
    if pacer is not None:
        pacer.before_request()
    resp = client.get(meta_url, params={"persistentId": doi}, timeout=timeout)
    resp.raise_for_status()
    assert_not_dataverse_throttle(
        content_type=resp.headers.get("content-type", ""),
        head_bytes=resp.content[:1024],
        url=str(resp.url),
    )
    payload = resp.json()
    data = payload.get("data") if isinstance(payload, dict) else None
    latest = data.get("latestVersion") if isinstance(data, dict) else None
    files = latest.get("files") if isinstance(latest, dict) else None
    if not isinstance(files, list) or not files:
        raise ValueError(f"Dataverse dataset {doi} returned no files in metadata.")

    candidates: list[dict[str, Any]] = []
    for entry in files:
        if not isinstance(entry, Mapping):
            continue
        df_meta = entry.get("dataFile")
        if not isinstance(df_meta, Mapping):
            continue
        fid = df_meta.get("id")
        fname = str(df_meta.get("filename") or "").strip()
        orig_name = str(df_meta.get("originalFileName") or fname).strip()
        filesize = int(df_meta.get("filesize") or 0)
        if not fid or not fname:
            continue
        candidates.append(
            {
                "file_id": int(fid),
                "filename": fname,
                "original_filename": orig_name,
                "filesize": filesize,
            }
        )

    def _pick(fmt: CesFormat) -> dict[str, Any] | None:
        if fmt == "feather":
            matches = [
                c
                for c in candidates
                if c["filename"].lower().endswith(".feather")
                or c["original_filename"].lower().endswith(".feather")
            ]
            if not matches:
                return None
            matches.sort(
                key=lambda c: (
                    0 if c["filename"].lower() == CES_CUMULATIVE_FEATHER_FILENAME else 1,
                    -c["filesize"],
                    c["filename"],
                )
            )
            chosen = matches[0]
            return {
                **chosen,
                "format": "feather",
                "target_filename": (
                    chosen["original_filename"]
                    if chosen["original_filename"].lower().endswith(".feather")
                    else chosen["filename"]
                ),
                "download_url": (
                    f"{dataverse_base_url.rstrip('/')}/api/access/datafile/{chosen['file_id']}"
                ),
            }
        if fmt == "dta":
            matches = [
                c
                for c in candidates
                if c["filename"].lower().endswith(".dta")
                or c["original_filename"].lower().endswith(".dta")
            ]
            if not matches:
                return None
            matches.sort(
                key=lambda c: (
                    0 if c["original_filename"].lower() == CES_CUMULATIVE_DTA_FILENAME else 1,
                    -c["filesize"],
                    c["original_filename"],
                )
            )
            chosen = matches[0]
            return {
                **chosen,
                "format": "dta",
                "target_filename": (
                    chosen["original_filename"]
                    if chosen["original_filename"].lower().endswith(".dta")
                    else chosen["filename"]
                ),
                "download_url": (
                    f"{dataverse_base_url.rstrip('/')}/api/access/datafile/"
                    f"{chosen['file_id']}?format=original"
                ),
            }
        # csv / tab annual wave data file (skip codebooks/readmes)
        matches = [
            c
            for c in candidates
            if (
                c["filename"].lower().endswith((".csv", ".tab", ".tsv"))
                or c["original_filename"].lower().endswith((".csv", ".tab", ".tsv"))
            )
            and not any(
                skip in c["filename"].lower()
                for skip in ("codebook", "readme", "guide", "dictionary")
            )
        ]
        if not matches:
            return None
        matches.sort(
            key=lambda c: (
                0 if c["original_filename"].lower().endswith(".csv") else 1,
                -c["filesize"],
                c["filename"],
            )
        )
        chosen = matches[0]
        use_orig = chosen["original_filename"].lower().endswith(".csv") and not chosen[
            "filename"
        ].lower().endswith(".csv")
        return {
            **chosen,
            "format": "csv",
            "target_filename": chosen["original_filename"] if use_orig else chosen["filename"],
            "download_url": (
                f"{dataverse_base_url.rstrip('/')}/api/access/datafile/{chosen['file_id']}"
                + ("?format=original" if use_orig else "")
            ),
        }

    search_order: tuple[CesFormat, ...] = (
        ("feather", "dta", "csv") if preferred_format == "auto" else (preferred_format,)
    )
    for fmt in search_order:
        found = _pick(fmt)
        if found is not None:
            return found
    raise ValueError(
        f"Dataverse dataset {doi} has no file matching preferred_format={preferred_format!r} "
        f"(available={[c['filename'] for c in candidates][:12]!r})."
    )


def _stream_dataverse_file(
    url: str,
    dest: Path,
    *,
    expected_format: CesFormat,
    client: httpx.Client,
    pacer: _DataversePacer | None = None,
    timeout: float = 300.0,
) -> tuple[Path, str]:
    """Stream a large Dataverse blob atomically with immediate XHTML throttle rejection."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    if pacer is not None:
        pacer.before_request()

    logger.info(f"Streaming CES Dataverse asset {url} -> {target}")
    tmp_path: Path | None = None
    hasher = sha256()
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for full Dataverse download {resp.url}, "
                    f"got HTTP {resp.status_code}."
                )
            ctype = resp.headers.get("content-type", "")
            assert_not_dataverse_throttle(content_type=ctype, url=str(resp.url))

            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                first_chunk_checked = False
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    if not first_chunk_checked:
                        assert_not_dataverse_throttle(
                            content_type=ctype,
                            head_bytes=chunk[:1024],
                            url=str(resp.url),
                        )
                        first_chunk_checked = True
                    tmp_file.write(chunk)
                    hasher.update(chunk)
        assert tmp_path is not None
        _validate_ces_raw_bytes(tmp_path, expected_format)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, hasher.hexdigest()
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def download_ces_stream(
    *,
    data_dir: Path | None = None,
    include_cumulative: bool = True,
    preferred_format: PreferredCesFormat = "feather",
    annual_years: Sequence[int] = (),
    sleep_seconds: float = DEFAULT_DATAVERSE_SLEEP_SECONDS,
    sleeper: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    dataverse_base_url: str = DATAVERSE_BASE_URL,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    timeout: float = 300.0,
) -> list[CesRawAsset]:
    """Download Cumulative CES (`.feather` / `.dta`) and optional annual wave CSVs from Dataverse.

    Enforces disk headroom (`assert_disk_headroom`) BEFORE large downloads, paces requests
    `>= sleep_seconds` (default `1.5s`), and rejects `application/xhtml+xml` throttle pages.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)

    for yr in annual_years:
        if int(yr) not in CES_ANNUAL_DOIS:
            raise ValueError(
                f"Unsupported CES annual wave year {yr!r}; supported={sorted(CES_ANNUAL_DOIS)}."
            )

    if offline:
        existing: list[CesRawAsset] = []
        if paths.raw_dir.is_dir():
            for cand in sorted(paths.raw_dir.iterdir()):
                if not cand.is_file() or cand.name.startswith("."):
                    continue
                try:
                    fmt = _infer_ces_format(cand)
                except ValueError:
                    continue
                _validate_ces_raw_bytes(cand, fmt)
                wave_yr: int | None = None
                for yr in CES_ANNUAL_DOIS:
                    if str(yr) in cand.name and "cumulative" not in cand.name.lower():
                        wave_yr = yr
                        break
                doi = (
                    CES_ANNUAL_DOIS.get(wave_yr, CES_CUMULATIVE_DOI)
                    if wave_yr
                    else CES_CUMULATIVE_DOI
                )
                existing.append(
                    CesRawAsset(
                        path=cand,
                        sha256=file_sha256(cand),
                        source_url=f"{dataverse_base_url.rstrip('/')}/dataset.xhtml?persistentId={doi}",
                        source_format=fmt,
                        dataset_doi=doi,
                        size_bytes=int(cand.stat().st_size),
                        wave_year=wave_yr,
                        in_managed_raw_dir=True,
                    )
                )
        if not existing:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): no cached CES raw files in {paths.raw_dir}."
            )
        return existing

    pacer = _DataversePacer(sleep_seconds=sleep_seconds, sleeper=sleeper)
    eff_transport = blocked_network_transport() if offline else transport
    assets: list[CesRawAsset] = []

    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        targets: list[tuple[str, PreferredCesFormat, int | None]] = []
        if include_cumulative:
            targets.append((CES_CUMULATIVE_DOI, preferred_format, None))
        for yr in sorted({int(y) for y in annual_years}):
            targets.append((CES_ANNUAL_DOIS[yr], "csv", yr))

        for doi, fmt_pref, wave_yr in targets:
            meta = resolve_dataverse_datafile(
                doi,
                preferred_format=fmt_pref,
                client=client,
                pacer=pacer,
                dataverse_base_url=dataverse_base_url,
                timeout=min(timeout, 60.0),
            )
            fmt: CesFormat = meta["format"]
            fname = Path(str(meta["target_filename"])).name
            dest = paths.raw_dir / (f"ces_{wave_yr}_{fname}" if wave_yr else fname)
            if dest.is_file() and dest.stat().st_size > 0:
                _validate_ces_raw_bytes(dest, fmt)
                digest = file_sha256(dest)
            else:
                # Re-check disk headroom right before each large file stream.
                assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)
                dest, digest = _stream_dataverse_file(
                    str(meta["download_url"]),
                    dest,
                    expected_format=fmt,
                    client=client,
                    pacer=pacer,
                    timeout=timeout,
                )
            assets.append(
                CesRawAsset(
                    path=dest,
                    sha256=digest,
                    source_url=str(meta["download_url"]),
                    source_format=fmt,
                    dataset_doi=doi,
                    size_bytes=int(dest.stat().st_size),
                    wave_year=wave_yr,
                    in_managed_raw_dir=True,
                )
            )
    return assets


def _is_relevant_ces_col(col: str) -> bool:
    low = str(col).strip().lower()
    return (
        low in _CANDIDATE_SOURCE_COLS_LOW
        or bool(_CC_401_RE.match(low))
        or bool(_CC_403_RE.match(low))
    )


def iter_ces_chunks(
    path: Path,
    *,
    source_format: CesFormat | None = None,
    chunksize: int = DEFAULT_STATA_CHUNKSIZE,
) -> Iterator[pd.DataFrame]:
    """Stream a CES `.feather`, `.dta`, or `.csv`/`.tab` file in bounded-memory chunks.

    - `.feather`: batch-by-batch Arrow IPC reader with column projection (fallback to
      `pyarrow.feather.read_table` for legacy Feather v1).
    - `.dta`: native `pandas.read_stata(..., chunksize=chunksize)` (zero `pyreadstat`).
    - `.csv`/`.tab`: column-projected chunked `pandas.read_csv`.
    """
    target = Path(path)
    fmt: CesFormat = _infer_ces_format(target) if source_format is None else source_format
    _validate_ces_raw_bytes(target, fmt)

    if fmt == "feather":
        try:
            with ipc.open_file(target) as reader:
                avail = list(reader.schema.names)
                selected = [c for c in avail if _is_relevant_ces_col(c)]
                if not selected:
                    selected = avail
                for batch_idx in range(reader.num_record_batches):
                    batch = reader.get_batch(batch_idx).select(selected)
                    total_rows = batch.num_rows
                    for offset in range(0, total_rows, chunksize):
                        sliced = batch.slice(offset, min(chunksize, total_rows - offset))
                        yield sliced.to_pandas(self_destruct=True)
            return
        except pa.ArrowInvalid:
            # Legacy Feather v1 (FEA1) fallback via pyarrow.feather
            schema_cols = pf.read_table(target).column_names
            selected = [c for c in schema_cols if _is_relevant_ces_col(c)] or schema_cols
            table = pf.read_table(target, columns=selected)
            for batch in table.to_batches(max_chunksize=chunksize):
                yield batch.to_pandas()
            return

    if fmt == "dta":
        with pd.read_stata(
            target,
            chunksize=chunksize,
            convert_categoricals=True,
        ) as reader:
            for chunk in reader:
                keep = [c for c in chunk.columns if _is_relevant_ces_col(c)]
                yield chunk.loc[:, keep] if keep else chunk
        return

    # csv / tab / tsv
    with target.open("r", encoding="utf-8", errors="replace") as fh:
        header_line = fh.readline()
    sep = (
        "\t"
        if target.suffix.lower() in {".tab", ".tsv"}
        or header_line.count("\t") > header_line.count(",")
        else ","
    )
    raw_cols = [c.strip().strip('"').strip("'") for c in header_line.rstrip("\r\n").split(sep)]
    keep_cols = [c for c in raw_cols if _is_relevant_ces_col(c)]
    with pd.read_csv(
        target,
        sep=sep,
        usecols=keep_cols if keep_cols else None,
        chunksize=chunksize,
        low_memory=False,
    ) as reader:
        for chunk in reader:
            yield chunk


def _normalize_scalar_text(raw: Any) -> str:
    if raw is None or pd.isna(raw):
        return ""
    text = str(raw).strip().strip('"').strip("'").lower()
    if text.endswith(".0"):
        text = text[:-2]
    return text


def _factorize_map_flags(
    series: pd.Series,
    num_flags: int,
    classifier: Callable[[str], tuple[bool, ...]],
) -> tuple[np.ndarray, ...]:
    """Classify unique values of `series` once via `pd.factorize`, then vector-index flags."""
    codes, uniques = pd.factorize(series, sort=False)
    n_uniq = len(uniques)
    lut = np.zeros((n_uniq + 1, num_flags), dtype=bool)
    for idx, val in enumerate(uniques.tolist()):
        text = _normalize_scalar_text(val)
        if text:
            lut[idx] = classifier(text)
    # Missing values have code == -1, which maps to the all-False sentinel row lut[-1].
    mapped = lut[codes]
    return tuple(mapped[:, j] for j in range(num_flags))


def _normalize_ces_state_series(df: pd.DataFrame) -> pd.Series:
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    for cand in ("st", "state_abbr", "state", "inputstate", "state_fips"):
        if cand not in col_map:
            continue
        raw = df[col_map[cand]]
        codes, uniques = pd.factorize(raw, sort=False)
        lut: list[str | None] = []
        for val in uniques.tolist():
            if val is None or pd.isna(val):
                lut.append(None)
                continue
            text = str(val).strip().strip('"').strip("'")
            if not text:
                lut.append(None)
                continue
            up = text.upper()
            if up in _VALID_STATE_ABBRS:
                lut.append(up)
            elif up in _STATE_NAME_TO_ABBR:
                lut.append(_STATE_NAME_TO_ABBR[up])
            else:
                if text.endswith(".0"):
                    text = text[:-2]
                lut.append(STATE_FIPS_TO_ABBR.get(text.zfill(2)) if text.isdigit() else None)
        lut_arr = np.array([*lut, None], dtype=object)
        s = pd.Series(lut_arr[codes], index=df.index, dtype="string")
        if s.notna().any():
            return normalize_state_abbr(s)
    raise ValueError(
        "CES chunk missing recognizable state column "
        "(expected one of st, state, inputstate, state_abbr)."
    )


def _normalize_ces_county_series(df: pd.DataFrame) -> pd.Series:
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    for cand in _COUNTY_COL_CANDIDATES:
        if cand not in col_map:
            continue
        codes, uniques = pd.factorize(df[col_map[cand]], sort=False)
        lut: list[str | None] = []
        for raw in uniques.tolist():
            if raw is None or pd.isna(raw):
                lut.append(None)
                continue
            text = str(raw).strip().strip('"').strip("'")
            if not text:
                lut.append(None)
                continue
            if text.endswith(".0"):
                text = text[:-2]
            digits = re.sub(r"\D", "", text)
            if not digits or len(digits) > 10:
                lut.append(None)
                continue
            fips = digits.zfill(5) if len(digits) <= 5 else digits[:5]
            if len(fips) == 5 and fips[:2] in STATE_FIPS_TO_ABBR and fips != "00000":
                lut.append(fips)
            else:
                lut.append(None)
        lut_arr = np.array([*lut, None], dtype=object)
        return normalize_county_fips(pd.Series(lut_arr[codes], index=df.index, dtype="string"))
    return pd.Series([pd.NA] * len(df), index=df.index, dtype=pd.ArrowDtype(pa.string()))


def _resolve_ces_weight_series(
    df: pd.DataFrame,
    weight_col: str | None = None,
) -> tuple[pd.Series, str]:
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    if weight_col is not None:
        key = weight_col.strip().lower()
        if key not in col_map:
            raise ValueError(f"Requested CES weight column {weight_col!r} not found in chunk.")
        actual = col_map[key]
        return pd.to_numeric(df[actual], errors="coerce").astype("float64"), actual
    for cand in _WEIGHT_CANDIDATES:
        if cand in col_map:
            actual = col_map[cand]
            return pd.to_numeric(df[actual], errors="coerce").astype("float64"), actual
    return pd.Series(np.ones(len(df), dtype="float64"), index=df.index), "unweighted_1.0"


def _classify_vv_turnout(series: pd.Series) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Classify `vv_turnout_gvm` -> `(voted, matched_to_voter_file, valid)` boolean arrays."""

    def _clf(text: str) -> tuple[bool, bool, bool]:
        if text in {"na", "nan", "none", "<na>", "not applicable", "missing"}:
            return (False, False, False)
        if text == "1" or (
            text.startswith("voted")
            and "did not" not in text
            and "not voted" not in text
            and "no record" not in text
        ):
            return (True, True, True)
        if text == "2" or "no record" in text or "did not vote" in text or "not voted" in text:
            return (False, True, True)
        if text in {"3", "4", "5", "6"} or any(
            tok in text for tok in ("no voter file", "unmatched", "ineligible", "not registered")
        ):
            return (False, False, True)
        return (False, False, False)

    v, m, ok = _factorize_map_flags(series, 3, _clf)
    return v, m, ok


def _classify_vv_regstatus(series: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """Classify `vv_regstatus` -> `(active_registered, valid)` boolean arrays."""

    def _clf(text: str) -> tuple[bool, bool]:
        if text in {"na", "nan", "none", "<na>", "not applicable", "missing"}:
            return (False, False)
        if text == "active":
            return (True, True)
        if any(
            tok in text for tok in ("no record", "inactive", "dropped", "unregistered", "multiple")
        ):
            return (False, True)
        return (False, False)

    active, ok = _factorize_map_flags(series, 2, _clf)
    return active, ok


def _classify_self_turnout(
    df: pd.DataFrame,
) -> tuple[np.ndarray, np.ndarray]:
    """Classify self-reported turnout (`voted_turnout_self`/`CCxx_401`/`intent_turnout_self`)."""
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    n = len(df)
    target_col: str | None = None
    is_cc401 = False
    is_intent = False
    if "voted_turnout_self" in col_map:
        target_col = col_map["voted_turnout_self"]
    else:
        cc_matches = sorted(c for low, c in col_map.items() if _CC_401_RE.match(low))
        if cc_matches:
            target_col = cc_matches[0]
            is_cc401 = True
        elif "intent_turnout_self" in col_map:
            target_col = col_map["intent_turnout_self"]
            is_intent = True

    if target_col is None:
        return np.zeros(n, dtype=bool), np.zeros(n, dtype=bool)

    def _clf(text: str) -> tuple[bool, bool]:
        if text in {"na", "nan", "none", "<na>", "skipped", "not asked"}:
            return (False, False)
        if is_cc401:
            if text == "5" or "definitely voted" in text:
                return (True, True)
            if text in {"1", "2", "3", "4"} or any(
                tok in text
                for tok in ("did not vote", "thought about", "usually vote", "tried to vote")
            ):
                return (False, True)
            return (False, False)
        if is_intent:
            if text in {"1", "2"} or "yes, definitely" in text or "already voted" in text:
                return (True, True)
            if text in {"3", "4", "5"} or any(
                tok in text for tok in ("probably", "no", "undecided")
            ):
                return (False, True)
            return (False, False)
        if text == "1" or text in {"yes", "voted"} or "definitely voted" in text:
            return (True, True)
        if text in {"0", "2"} or text == "no" or "did not" in text or "not vote" in text:
            return (False, True)
        return (False, False)

    voted, ok = _factorize_map_flags(df[target_col], 2, _clf)
    return voted, ok


def _classify_voting_mode(
    df: pd.DataFrame,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Classify voting mode -> `(in_person_ed, early_in_person, mail_absentee, valid)`."""
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    n = len(df)
    target_col: str | None = None
    for cand in _MODE_EXACT_CANDIDATES:
        if cand in col_map:
            target_col = col_map[cand]
            break
    if target_col is None:
        cc_matches = sorted(c for low, c in col_map.items() if _CC_403_RE.match(low))
        if cc_matches:
            target_col = cc_matches[0]
    if target_col is None:
        for cand in _VV_TURNOUT_CANDIDATES:
            if cand in col_map:
                target_col = col_map[cand]
                break

    if target_col is None:
        z = np.zeros(n, dtype=bool)
        return z, z.copy(), z.copy(), z.copy()

    is_vv_fallback = target_col.lower() in _VV_TURNOUT_CANDIDATES

    def _clf(text: str) -> tuple[bool, bool, bool, bool]:
        if text in {"na", "nan", "none", "<na>", "don't know", "not sure", "9"}:
            return (False, False, False, False)
        if is_vv_fallback:
            if "mail" in text or "absentee" in text:
                return (False, False, True, True)
            if "early" in text:
                return (False, True, False, True)
            if "polling" in text or "election day" in text:
                return (True, False, False, True)
            return (False, False, False, False)
        if text == "3" or "mail" in text or "absentee" in text:
            return (False, False, True, True)
        if text == "2" or "early" in text or "before election day" in text:
            return (False, True, False, True)
        if text == "1" or "election day" in text or "polling" in text or "in person" in text:
            return (True, False, False, True)
        return (False, False, False, False)

    ed, early, mail, ok = _factorize_map_flags(df[target_col], 4, _clf)
    return ed, early, mail, ok


def _classify_pid3(series: pd.Series) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    def _clf(text: str) -> tuple[bool, bool, bool, bool]:
        if text in {"na", "nan", "none", "<na>", "not sure", "5", "8", "9"}:
            return (False, False, False, False)
        if text == "1" or text.startswith("dem"):
            return (True, False, False, True)
        if text == "2" or text.startswith("rep"):
            return (False, True, False, True)
        if text == "3" or text.startswith("ind"):
            return (False, False, True, True)
        if text == "4" or "other" in text:
            return (False, False, False, True)
        return (False, False, False, False)

    dem, rep, ind, ok = _factorize_map_flags(series, 4, _clf)
    return dem, rep, ind, ok


def _classify_race(
    series: pd.Series,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    def _clf(text: str) -> tuple[bool, bool, bool, bool, bool, bool]:
        if text in {"na", "nan", "none", "<na>"}:
            return (False, False, False, False, False, False)
        if text == "1" or "white" in text:
            return (True, False, False, False, False, True)
        if text == "2" or "black" in text or "african" in text:
            return (False, True, False, False, False, True)
        if text == "3" or "hispanic" in text or "latino" in text:
            return (False, False, True, False, False, True)
        if text == "4" or "asian" in text:
            return (False, False, False, True, False, True)
        if text in {"5", "6", "7", "8"} or any(
            tok in text for tok in ("native", "mixed", "other", "two", "middle")
        ):
            return (False, False, False, False, True, True)
        return (False, False, False, False, False, False)

    w, b, h, a, o, ok = _factorize_map_flags(series, 6, _clf)
    return w, b, h, a, o, ok


def _classify_female(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Coalesce `gender4` (2021-2025 inclusive) and `gender` (2006-2025) row-by-row."""
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    g4_col = col_map.get("gender4")
    g2_col = col_map.get("gender")
    n = len(df)
    if g4_col is None and g2_col is None:
        return np.zeros(n, dtype=bool), np.zeros(n, dtype=bool)

    if g4_col is not None and g2_col is not None:
        # Prefer gender4 where populated so 2021-2025 non-binary/other rows stay in denominator.
        s = df[g4_col].astype("object").combine_first(df[g2_col].astype("object"))
    else:
        s = df[g4_col or g2_col]

    def _clf(text: str) -> tuple[bool, bool]:
        if text in {"na", "nan", "none", "<na>"}:
            return (False, False)
        if text == "2" or text in {"female", "woman"}:
            return (True, True)
        if text in {"1", "3", "4"} or text in {"male", "man", "non-binary", "other"}:
            return (False, True)
        return (False, False)

    fem, ok = _factorize_map_flags(s, 2, _clf)
    return fem, ok


def _classify_ba_plus(series: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    def _clf(text: str) -> tuple[bool, bool]:
        if text in {"na", "nan", "none", "<na>"}:
            return (False, False)
        if text in {"5", "6"} or any(
            tok in text for tok in ("4-year", "post-grad", "postgrad", "bachelor")
        ):
            return (True, True)
        if text in {"1", "2", "3", "4"} or any(
            tok in text for tok in ("no hs", "high school", "some college", "2-year")
        ):
            return (False, True)
        return (False, False)

    ba, ok = _factorize_map_flags(series, 2, _clf)
    return ba, ok


def _extract_age_array(df: pd.DataFrame, year_arr: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    col_map = {str(c).strip().lower(): str(c) for c in df.columns}
    if "age" in col_map:
        age = pd.to_numeric(df[col_map["age"]], errors="coerce").to_numpy(dtype="float64")
    elif "birthyr" in col_map:
        byr = pd.to_numeric(df[col_map["birthyr"]], errors="coerce").to_numpy(dtype="float64")
        age = year_arr.astype("float64") - byr
    else:
        age = np.full(len(df), np.nan, dtype="float64")
    valid = np.isfinite(age) & (age >= 18.0) & (age <= 120.0)
    return np.where(valid, age, 0.0), valid


class _CesStreamAccumulator:
    """Bounded-memory sufficient-statistic accumulator for chunked CES aggregation."""

    def __init__(self, *, weight_col: str | None = None) -> None:
        self.weight_col = weight_col
        self.weight_cols_used: set[str] = set()
        self.total_rows_seen: int = 0
        self._state_parts: list[pd.DataFrame] = []
        self._county_parts: list[pd.DataFrame] = []

    def add_chunk(self, chunk: pd.DataFrame, *, wave_year: int | None = None) -> None:
        if chunk.empty:
            return
        self.total_rows_seen += int(len(chunk))
        col_map = {str(c).strip().lower(): str(c) for c in chunk.columns}

        if "year" in col_map:
            year_s = pd.to_numeric(chunk[col_map["year"]], errors="coerce")
        elif wave_year is not None:
            year_s = pd.Series(
                np.full(len(chunk), int(wave_year), dtype="int64"), index=chunk.index
            )
        else:
            raise ValueError("CES chunk missing 'year' column and no wave_year provided.")

        state_s = _normalize_ces_state_series(chunk)
        county_s = _normalize_ces_county_series(chunk)
        w_s, used_w_col = _resolve_ces_weight_series(chunk, weight_col=self.weight_col)
        self.weight_cols_used.add(used_w_col)

        valid_row = (
            year_s.notna()
            & np.isfinite(year_s)
            & state_s.notna()
            & w_s.notna()
            & np.isfinite(w_s)
            & (w_s > 0.0)
        )
        if not bool(valid_row.any()):
            return

        sub = chunk.loc[valid_row]
        year_arr = year_s.loc[valid_row].to_numpy(dtype="int64")
        state_arr = state_s.loc[valid_row].to_numpy()
        county_sub = county_s.loc[valid_row]
        w_arr = w_s.loc[valid_row].to_numpy(dtype="float64")
        has_county = county_sub.notna().to_numpy(dtype=bool)

        sub_map = {str(c).strip().lower(): str(c) for c in sub.columns}
        vv_col = next((sub_map[c] for c in _VV_TURNOUT_CANDIDATES if c in sub_map), None)
        if vv_col is not None:
            vv_voted, vv_matched, vv_valid = _classify_vv_turnout(sub[vv_col])
        else:
            vv_voted = vv_matched = vv_valid = np.zeros(len(sub), dtype=bool)

        if "vv_regstatus" in sub_map:
            vv_reg_active, vv_reg_valid = _classify_vv_regstatus(sub[sub_map["vv_regstatus"]])
        else:
            vv_reg_active = vv_reg_valid = np.zeros(len(sub), dtype=bool)

        self_voted, self_valid = _classify_self_turnout(sub)
        mode_ed, mode_early, mode_mail, mode_valid = _classify_voting_mode(sub)

        if "pid3" in sub_map:
            pid_dem, pid_rep, pid_ind, pid_valid = _classify_pid3(sub[sub_map["pid3"]])
        else:
            pid_dem = pid_rep = pid_ind = pid_valid = np.zeros(len(sub), dtype=bool)

        if "race" in sub_map:
            r_w, r_b, r_h, r_a, r_o, r_valid = _classify_race(sub[sub_map["race"]])
        else:
            r_w = r_b = r_h = r_a = r_o = r_valid = np.zeros(len(sub), dtype=bool)

        g_fem, g_valid = _classify_female(sub)
        if "educ" in sub_map:
            e_ba, e_valid = _classify_ba_plus(sub[sub_map["educ"]])
        else:
            e_ba = e_valid = np.zeros(len(sub), dtype=bool)
        age_vals, age_valid = _extract_age_array(sub, year_arr)

        stats = pd.DataFrame(
            {
                "Year": year_arr,
                "State_Abbr": state_arr,
                "unweighted_n": np.ones(len(sub), dtype="int64"),
                "weighted_n": w_arr,
                "weight_sq_sum": w_arr * w_arr,
                "county_cov_num": np.where(has_county, w_arr, 0.0),
                "vv_valid_n": vv_valid.astype("int64"),
                "vv_den": np.where(vv_valid, w_arr, 0.0),
                "vv_voted_num": np.where(vv_voted, w_arr, 0.0),
                "vv_matched_den": np.where(vv_matched, w_arr, 0.0),
                "vv_reg_den": np.where(vv_reg_valid, w_arr, 0.0),
                "vv_reg_active_num": np.where(vv_reg_active, w_arr, 0.0),
                "self_valid_n": self_valid.astype("int64"),
                "self_den": np.where(self_valid, w_arr, 0.0),
                "self_voted_num": np.where(self_voted, w_arr, 0.0),
                "mode_valid_n": mode_valid.astype("int64"),
                "mode_den": np.where(mode_valid, w_arr, 0.0),
                "mode_ed_num": np.where(mode_ed, w_arr, 0.0),
                "mode_early_num": np.where(mode_early, w_arr, 0.0),
                "mode_mail_num": np.where(mode_mail, w_arr, 0.0),
                "pid3_den": np.where(pid_valid, w_arr, 0.0),
                "pid3_dem_num": np.where(pid_dem, w_arr, 0.0),
                "pid3_rep_num": np.where(pid_rep, w_arr, 0.0),
                "pid3_ind_num": np.where(pid_ind, w_arr, 0.0),
                "race_den": np.where(r_valid, w_arr, 0.0),
                "race_white_num": np.where(r_w, w_arr, 0.0),
                "race_black_num": np.where(r_b, w_arr, 0.0),
                "race_hispanic_num": np.where(r_h, w_arr, 0.0),
                "race_asian_num": np.where(r_a, w_arr, 0.0),
                "race_other_num": np.where(r_o, w_arr, 0.0),
                "gender_den": np.where(g_valid, w_arr, 0.0),
                "gender_female_num": np.where(g_fem, w_arr, 0.0),
                "educ_den": np.where(e_valid, w_arr, 0.0),
                "educ_ba_num": np.where(e_ba, w_arr, 0.0),
                "age_den": np.where(age_valid, w_arr, 0.0),
                "age_num": np.where(age_valid, w_arr * age_vals, 0.0),
            }
        )

        st_part = stats.groupby(["Year", "State_Abbr"], as_index=False, sort=False)[
            list(_ACCUM_COLS)
        ].sum()
        self._state_parts.append(st_part)

        if bool(has_county.any()):
            cty_stats = stats.loc[has_county].copy()
            cty_fips = county_sub.loc[has_county].reset_index(drop=True)
            cty_stats = cty_stats.reset_index(drop=True)
            cty_stats["county_fips_2022"] = cty_fips
            # Align State_Abbr to county_fips_2022[:2] so every county key is consistent.
            cty_stats["State_Abbr"] = cty_fips.str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
            cty_part = cty_stats.groupby(
                ["Year", "State_Abbr", "county_fips_2022"], as_index=False, sort=False
            )[list(_ACCUM_COLS)].sum()
            self._county_parts.append(cty_part)

        # Compact partial buffers periodically to keep memory strictly bounded.
        if len(self._state_parts) >= 16:
            self._compact()

    def _compact(self) -> None:
        if len(self._state_parts) > 1:
            merged_st = pd.concat(self._state_parts, ignore_index=True)
            self._state_parts = [
                merged_st.groupby(["Year", "State_Abbr"], as_index=False, sort=False)[
                    list(_ACCUM_COLS)
                ].sum()
            ]
        if len(self._county_parts) > 1:
            merged_cty = pd.concat(self._county_parts, ignore_index=True)
            self._county_parts = [
                merged_cty.groupby(
                    ["Year", "State_Abbr", "county_fips_2022"], as_index=False, sort=False
                )[list(_ACCUM_COLS)].sum()
            ]

    @staticmethod
    def _finalize_group(
        summed: pd.DataFrame,
        *,
        group_cols: Sequence[str],
        include_county_coverage: bool,
    ) -> pd.DataFrame:
        if summed.empty:
            return pd.DataFrame()

        def _ratio(num_col: str, den_col: str) -> pd.Series:
            num = summed[num_col].to_numpy(dtype="float64")
            den = summed[den_col].to_numpy(dtype="float64")
            out = np.full(len(summed), np.nan, dtype="float64")
            mask = den > 0.0
            out[mask] = num[mask] / den[mask]
            return pd.Series(out, index=summed.index, dtype="float64")

        wn = summed["weighted_n"].to_numpy(dtype="float64")
        wsq = summed["weight_sq_sum"].to_numpy(dtype="float64")
        eff_n = np.full(len(summed), np.nan, dtype="float64")
        sq_ok = wsq > 0.0
        eff_n[sq_ok] = (wn[sq_ok] ** 2) / wsq[sq_ok]

        cols: dict[str, Any] = {g: summed[g] for g in group_cols}
        if include_county_coverage:
            cols["county_fips_coverage_share"] = _ratio("county_cov_num", "weighted_n")
        cols.update(
            {
                "unweighted_n": summed["unweighted_n"],
                "weighted_n": summed["weighted_n"],
                "effective_n": eff_n,
                "vv_turnout_valid_n": summed["vv_valid_n"],
                "vv_turnout_rate": _ratio("vv_voted_num", "vv_den"),
                "vv_turnout_matched_rate": _ratio("vv_voted_num", "vv_matched_den"),
                "vv_file_match_share": _ratio("vv_matched_den", "vv_den"),
                "vv_reg_active_share": _ratio("vv_reg_active_num", "vv_reg_den"),
                "self_turnout_valid_n": summed["self_valid_n"],
                "self_turnout_rate": _ratio("self_voted_num", "self_den"),
                "mode_valid_n": summed["mode_valid_n"],
                "mode_in_person_ed_share": _ratio("mode_ed_num", "mode_den"),
                "mode_early_in_person_share": _ratio("mode_early_num", "mode_den"),
                "mode_mail_absentee_share": _ratio("mode_mail_num", "mode_den"),
                "pid3_dem_share": _ratio("pid3_dem_num", "pid3_den"),
                "pid3_rep_share": _ratio("pid3_rep_num", "pid3_den"),
                "pid3_ind_share": _ratio("pid3_ind_num", "pid3_den"),
                "race_white_share": _ratio("race_white_num", "race_den"),
                "race_black_share": _ratio("race_black_num", "race_den"),
                "race_hispanic_share": _ratio("race_hispanic_num", "race_den"),
                "race_asian_share": _ratio("race_asian_num", "race_den"),
                "race_other_share": _ratio("race_other_num", "race_den"),
                "gender_female_share": _ratio("gender_female_num", "gender_den"),
                "educ_ba_plus_share": _ratio("educ_ba_num", "educ_den"),
                "mean_age": _ratio("age_num", "age_den"),
            }
        )
        return pd.DataFrame(cols)

    def finalize(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        self._compact()
        if self._state_parts:
            st_sum = self._state_parts[0].sort_values(["Year", "State_Abbr"]).reset_index(drop=True)
            st_df = self._finalize_group(
                st_sum,
                group_cols=["Year", "State_Abbr"],
                include_county_coverage=True,
            )
        else:
            st_df = pd.DataFrame()

        if self._county_parts:
            cty_sum = (
                self._county_parts[0]
                .sort_values(["Year", "State_Abbr", "county_fips_2022"])
                .reset_index(drop=True)
            )
            cty_df = self._finalize_group(
                cty_sum,
                group_cols=["Year", "State_Abbr", "county_fips_2022"],
                include_county_coverage=False,
            )
        else:
            cty_df = pd.DataFrame()

        state_out = apply_arrow_schema(st_df, CES_STATE_YEAR_SCHEMA)
        county_out = apply_arrow_schema(cty_df, CES_COUNTY_YEAR_SCHEMA)
        assert_entity_grain_pii_clean(
            state_out, entity_grain=ENTITY_GRAIN, context="ces_state_year"
        )
        assert_entity_grain_pii_clean(
            county_out, entity_grain=ENTITY_GRAIN, context="ces_county_year"
        )
        return state_out, county_out


def clean_ces_stream(
    raw_paths: Sequence[Path | tuple[Path, int | None]],
    *,
    weight_col: str | None = None,
    chunksize: int = DEFAULT_STATA_CHUNKSIZE,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """Stream-aggregate one or more CES `.feather`/`.dta`/`.csv` files to state & county tables."""
    accum = _CesStreamAccumulator(weight_col=weight_col)
    formats_seen: list[str] = []
    for item in raw_paths:
        if isinstance(item, tuple):
            path, wave_yr = Path(item[0]), item[1]
        else:
            path, wave_yr = Path(item), None
        fmt = _infer_ces_format(path)
        formats_seen.append(fmt)
        for chunk in iter_ces_chunks(path, source_format=fmt, chunksize=chunksize):
            accum.add_chunk(chunk, wave_year=wave_yr)

    state_df, county_df = accum.finalize()
    diagnostics: dict[str, Any] = {
        "raw_rows_streamed": accum.total_rows_seen,
        "formats_streamed": sorted(set(formats_seen)),
        "weight_cols_used": sorted(accum.weight_cols_used),
        "state_year_rows": int(len(state_df)),
        "county_year_rows": int(len(county_df)),
    }
    return state_df, county_df, diagnostics


def run_ces_stream(
    *,
    data_dir: Path | None = None,
    raw_paths: Sequence[Path | tuple[Path, int | None]] | None = None,
    include_cumulative: bool = True,
    preferred_format: PreferredCesFormat = "feather",
    annual_years: Sequence[int] = (),
    weight_col: str | None = None,
    chunksize: int = DEFAULT_STATA_CHUNKSIZE,
    sleep_seconds: float = DEFAULT_DATAVERSE_SLEEP_SECONDS,
    sleeper: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    dataverse_base_url: str = DATAVERSE_BASE_URL,
    shred_raw: bool = True,
    shred_min_bytes: int = RAW_SHRED_THRESHOLD_BYTES,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    timeout: float = 300.0,
) -> dict[str, Path]:
    """Run Cumulative CES (+ optional annual waves) streaming pipeline with receipts & raw shred.

    - Checks ``assert_disk_headroom`` before downloads and writes.
    - Writes ``ces_state_year.parquet`` and ``ces_county_year.parquet`` with sibling
      ``.sha256.json`` receipts capturing ``raw_sha256``.
    - When ``shred_raw=True``, verifies BOTH Parquet receipts via ``verify_parquet_receipt``
      and immediately deletes transient raw blobs ``>= shred_min_bytes`` (default 50 MB) inside
      ``raw/companions_local/benchmarks/ces_stream/``.
    - When ``offline=True`` and raw blobs were already shredded (absent on disk), verifies and
      reuses the existing receipt-backed Parquet files via ``verify_parquet_receipt``.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_state = paths.external_dir / "ces_state_year.parquet"
    out_county = paths.external_dir / "ces_county_year.parquet"

    # Offline receipt-verified Parquet reuse when no raw input is staged.
    if offline and raw_paths is None:
        has_raw = paths.raw_dir.is_dir() and any(
            p.is_file()
            and not p.name.startswith(".")
            and p.suffix.lower() in {".feather", ".ipc", ".arrow", ".dta", ".csv", ".tab", ".tsv"}
            for p in paths.raw_dir.iterdir()
        )
        if not has_raw:
            verify_parquet_receipt(out_state)
            verify_parquet_receipt(out_county)
            logger.info(
                f"Offline mode reused receipt-verified CES Parquets: {out_state}, {out_county}"
            )
            return {"state": out_state, "county": out_county}

    assert_disk_headroom(paths.external_dir, min_free_gib=min_free_gib)

    assets: list[CesRawAsset] = []
    if raw_paths is not None:
        resolved_raw_dir = paths.raw_dir.resolve()
        for item in raw_paths:
            if isinstance(item, tuple):
                p, wave_yr = Path(item[0]), item[1]
            else:
                p, wave_yr = Path(item), None
            fmt = _infer_ces_format(p)
            _validate_ces_raw_bytes(p, fmt)
            in_managed = False
            try:
                p.resolve().relative_to(resolved_raw_dir)
                in_managed = True
            except ValueError:
                in_managed = False
            doi = (
                CES_ANNUAL_DOIS.get(wave_yr, CES_CUMULATIVE_DOI) if wave_yr else CES_CUMULATIVE_DOI
            )
            assets.append(
                CesRawAsset(
                    path=p,
                    sha256=file_sha256(p),
                    source_url=f"{dataverse_base_url.rstrip('/')}/dataset.xhtml?persistentId={doi}",
                    source_format=fmt,
                    dataset_doi=doi,
                    size_bytes=int(p.stat().st_size),
                    wave_year=wave_yr,
                    in_managed_raw_dir=in_managed,
                )
            )
    else:
        assets = download_ces_stream(
            data_dir=data_dir,
            include_cumulative=include_cumulative,
            preferred_format=preferred_format,
            annual_years=annual_years,
            sleep_seconds=sleep_seconds,
            sleeper=sleeper,
            transport=transport,
            dataverse_base_url=dataverse_base_url,
            offline=offline,
            min_free_gib=min_free_gib,
            timeout=timeout,
        )

    stream_inputs: list[tuple[Path, int | None]] = [(a.path, a.wave_year) for a in assets]
    state_df, county_df, diagnostics = clean_ces_stream(
        stream_inputs,
        weight_col=weight_col,
        chunksize=chunksize,
    )

    raw_sha_map: dict[str, str] = {a.path.name: a.sha256 for a in assets}
    source_urls: list[str] = [a.source_url for a in assets]
    shred_candidates = [
        a for a in assets if shred_raw and a.in_managed_raw_dir and a.size_bytes >= shred_min_bytes
    ]
    extra_meta: dict[str, Any] = {
        "connector": CONNECTOR_NAME,
        "cumulative_doi": CES_CUMULATIVE_DOI,
        "cumulative_version": CES_CUMULATIVE_VERSION,
        "raw_rows_streamed": diagnostics["raw_rows_streamed"],
        "formats_streamed": diagnostics["formats_streamed"],
        "weight_cols_used": diagnostics["weight_cols_used"],
        "raw_shred_planned": [a.path.name for a in shred_candidates],
    }

    state_pq, _ = write_parquet_with_receipt(
        state_df,
        out_state,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta=extra_meta,
    )
    county_pq, _ = write_parquet_with_receipt(
        county_df,
        out_county,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta=extra_meta,
    )

    # Verify BOTH Parquet receipts BEFORE shredding any transient raw blob.
    verify_parquet_receipt(state_pq)
    verify_parquet_receipt(county_pq)

    for asset in shred_candidates:
        if asset.path.is_file():
            asset.path.unlink()
            logger.info(
                f"Shredded transient CES raw blob {asset.path.name} "
                f"({asset.size_bytes / (1024 * 1024):.1f} MiB, sha256={asset.sha256[:12]}...) "
                "after Parquet receipt verification."
            )

    logger.success(
        f"CES streaming build complete: state_year={len(state_df)} rows, "
        f"county_year={len(county_df)} rows (raw_rows={diagnostics['raw_rows_streamed']})."
    )
    return {"state": state_pq, "county": county_pq}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-aggregate Cumulative CES (2006-2025) & annual waves into Parquet."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--format",
        choices=("auto", "feather", "dta", "csv"),
        default="feather",
        help="Preferred Cumulative CES file format (default: feather).",
    )
    parser.add_argument(
        "--annual-year",
        type=int,
        action="append",
        default=[],
        help="Optional CES annual wave CSV year(s) to include (2022, 2024, 2025).",
    )
    parser.add_argument(
        "--no-cumulative",
        action="store_true",
        help="Skip cumulative dataset and stream only --annual-year files.",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient >50 MB raw blobs instead of shredding after Parquet verification.",
    )
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=DEFAULT_DATAVERSE_SLEEP_SECONDS,
        help="Minimum pacing delay between Dataverse requests (default: 1.5s).",
    )
    parser.add_argument(
        "--chunksize",
        type=int,
        default=DEFAULT_STATA_CHUNKSIZE,
        help="Chunk row count for streaming reads (default: 50000).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_ces_stream(
        data_dir=args.data_dir,
        include_cumulative=not args.no_cumulative,
        preferred_format=args.format,
        annual_years=args.annual_year,
        chunksize=args.chunksize,
        sleep_seconds=args.sleep_seconds,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
