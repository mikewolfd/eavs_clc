"""MIT Election Performance Index (EPI) benchmark connector (2008-2024).

Tier A zero-key, zero-guestbook Harvard Dataverse connector fetching the MIT Election Data
and Science Lab (MEDSL) Election Performance Index indicator releases:

- 2020 EPI: ``doi:10.7910/DVN/MRQWAE`` (``all_indicators_epi_2020.tab``)
- 2022 EPI: ``doi:10.7910/DVN/Z1BAQD`` (``all_indicators_epi_2022.tab``)
- 2024 EPI: ``doi:10.7910/DVN/8S3YPX`` (``all_indicators_epi_2024.tab``)

Guards empirically verified Harvard Dataverse and EPI data quirks:
- **Dataverse throttle trap**: rapid requests intermittently return HTTP ``200`` or ``206``
  with ``Content-Type: application/xhtml+xml`` (~6 KB throttle page). Every live request is
  paced by ``sleep_seconds`` (default ``1.5`` seconds; set ``0.0`` in unit tests) and fails
  closed on HTTP ``206``, HTML/XHTML ``Content-Type`` headers, or HTML/XHTML body markers.
- **Single-year vs. multi-year panels**: Dataverse 2020/2022/2024 ``.tab`` releases omit a
  ``year`` column (injected from the DOI release year), whereas historical multi-year CSV
  panels (``epi_indicators-all_years.csv``, 2008-2018) include ``year``, store state names
  inside ``state_fips`` (Stata label export), and encode missing indicators as ``"."``.
  ``clean_mit_epi`` handles both layouts seamlessly and deduplicates overlapping
  ``(Year, State_Abbr)`` rows preferring the latest DOI release.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
import time
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import STATE_ABBR_TO_FIPS
from eavs.io import apply_arrow_schema, file_sha256, is_exact_int_array, normalize_year_state_keys

CONNECTOR_NAME: str = "benchmarks_turnout_mit_epi"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "benchmarks/mit_epi"

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
DEFAULT_SLEEP_SECONDS: float = 1.5

MIT_EPI_DOIS: dict[int, str] = {
    2020: "doi:10.7910/DVN/MRQWAE",
    2022: "doi:10.7910/DVN/Z1BAQD",
    2024: "doi:10.7910/DVN/8S3YPX",
}

_XHTML_THROTTLE_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"http://www.w3.org/1999/xhtml",
    b"<xhtml",
    b"<?xml",
    b"just a moment...",
    b"too many requests",
    b"cf-mitigated",
    b"incapsula",
    b"access denied",
)

_MISSING_TOKENS: frozenset[str] = frozenset({"", ".", "na", "n/a", "nan", "none", "null", "<na>"})
_CORE_SCHEMA_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_fips", pa.string()),
    ("state_name", pa.string()),
    ("epi_release_year", pa.int64()),
    ("epi_release_doi", pa.string()),
    ("epi_index", pa.float64()),
)

MIT_EPI_CORE_SCHEMA: pa.Schema = pa.schema(list(_CORE_SCHEMA_FIELDS))

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mit_epi_indicators": DatasetSpec(
        dataset_id="benchmarks_mit_epi_indicators",
        table_name="mit_epi_indicators",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_state (56 EAVS states, DC, and territories)."
                ),
            ),
        ),
        concept_tags={"epi_release_year": "calendar-year"},
        caveats=(
            "Deduplicates overlapping (Year, State_Abbr) rows across Dataverse releases by "
            "retaining the latest epi_release_year DOI release.",
            "Dynamic float64 EPI component indicator columns vary across 2008-2024 releases.",
        ),
        description=(
            "MIT Election Performance Index (EPI) state-by-election-year composite index and "
            "component election-administration indicators (2008-2024)."
        ),
        physical_name="mit_epi_indicators.parquet",
        tags=("benchmarks", "mit-epi", "performance-index"),
    ),
}


class _DataverseGuardTransport(httpx.BaseTransport):
    """Pacing + HTTP 206 / HTML-XHTML throttle guard wrapping an inner httpx transport."""

    def __init__(
        self,
        inner: httpx.BaseTransport | None = None,
        *,
        sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    ) -> None:
        if sleep_seconds < 0:
            raise ValueError(f"sleep_seconds must be non-negative, got {sleep_seconds!r}.")
        self._owns_inner = inner is None
        self._inner: httpx.BaseTransport = httpx.HTTPTransport() if inner is None else inner
        self._sleep_seconds = float(sleep_seconds)
        self._last_request_ts: float | None = None
        self.request_count: int = 0

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        if self._last_request_ts is not None and self._sleep_seconds > 0:
            elapsed = time.monotonic() - self._last_request_ts
            remaining = self._sleep_seconds - elapsed
            if remaining > 0:
                time.sleep(remaining)
        self._last_request_ts = time.monotonic()
        self.request_count += 1
        response = self._inner.handle_request(request)
        if response.status_code == 206:
            response.close()
            raise ValueError(
                f"Rejected Dataverse HTTP 206 throttle/partial response from {request.url}."
            )
        ctype = response.headers.get("content-type", "").lower()
        if "html" in ctype:
            response.close()
            raise ValueError(
                f"Rejected Dataverse HTML/XHTML throttle response "
                f"(Content-Type={ctype!r}) from {request.url}."
            )
        return response

    def close(self) -> None:
        if self._owns_inner:
            self._inner.close()


def _assert_not_html_or_xhtml(path: Path) -> None:
    """Fail closed if a downloaded or cached file contains HTML/XHTML throttle markup."""
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"Empty or missing Dataverse file: {path}")
    with path.open("rb") as fh:
        head = fh.read(4096)
    head_nobom = head[3:] if head.startswith(b"\xef\xbb\xbf") else head
    head_low = head_nobom.lstrip().lower()
    if any(marker in head_low for marker in _XHTML_THROTTLE_MARKERS):
        raise ValueError(
            f"Rejected Dataverse HTML/XHTML throttle payload at {path}: {head_low[:80]!r}"
        )


def _select_epi_datafile_id(dataset_payload: Mapping[str, Any], *, doi: str) -> tuple[int, str]:
    """Extract the primary EPI `.tab` (or `.csv`/`.tsv`) datafile ID and label from Dataverse."""
    data = dataset_payload.get("data")
    latest = data.get("latestVersion") if isinstance(data, Mapping) else None
    files = latest.get("files") if isinstance(latest, Mapping) else None
    if not isinstance(files, list) or not files:
        raise ValueError(f"Dataverse metadata for {doi} contains no files.")

    candidates: list[tuple[int, int, str, int]] = []
    for entry in files:
        if not isinstance(entry, Mapping):
            continue
        df_info = entry.get("dataFile")
        if not isinstance(df_info, Mapping):
            continue
        file_id = df_info.get("id")
        label = str(entry.get("label") or df_info.get("filename") or "").strip()
        if file_id is None or not label:
            continue
        low = label.lower()
        if low.endswith(".pdf") or low.endswith(".md") or "codebook" in low or "sources-" in low:
            continue
        if not (low.endswith(".tab") or low.endswith(".tsv") or low.endswith(".csv")):
            continue
        # Rank: prefer .tab and names containing epi/indicator.
        ext_rank = 0 if low.endswith(".tab") else 1
        name_rank = 0 if ("epi" in low or "indicator" in low) else 1
        candidates.append((ext_rank, name_rank, label, int(file_id)))

    if not candidates:
        raise ValueError(f"No tabular EPI datafile found in Dataverse metadata for {doi}.")
    candidates.sort()
    _, _, chosen_label, chosen_id = candidates[0]
    return chosen_id, chosen_label


def _resolve_dataverse_epi_datafile_url(
    doi: str,
    *,
    client: httpx.Client,
    base_url: str = DATAVERSE_BASE_URL,
) -> str:
    """Query Dataverse persistentId dataset metadata API and return datafile download URL."""
    meta_url = f"{base_url.rstrip('/')}/api/datasets/:persistentId/?persistentId={doi}"
    assert_tier_a_url_safe(meta_url)
    logger.info(f"Resolving MIT EPI Dataverse metadata: {doi}")
    resp = client.get(meta_url)
    resp.raise_for_status()
    if resp.status_code != 200:
        raise ValueError(
            f"Expected HTTP 200 from Dataverse metadata API for {doi}, got {resp.status_code}."
        )
    raw_head = resp.content[:4096].lstrip().lower()
    if any(marker in raw_head for marker in _XHTML_THROTTLE_MARKERS):
        raise ValueError(f"Rejected Dataverse HTML/XHTML throttle body for metadata {doi}.")
    try:
        payload = resp.json()
    except ValueError as exc:
        raise ValueError(f"Dataverse metadata for {doi} returned non-JSON response.") from exc
    file_id, label = _select_epi_datafile_id(payload, doi=doi)
    logger.info(f"Resolved {doi} -> datafile {file_id} ({label})")
    return f"{base_url.rstrip('/')}/api/access/datafile/{file_id}"


def download_mit_epi(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    dois: Mapping[int, str] | None = None,
    datafile_ids: Mapping[int, int] | None = None,
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, Path]:
    """Download MIT EPI Dataverse `.tab` files for 2020, 2022, and 2024 with throttle guards."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_dois = dict(MIT_EPI_DOIS if dois is None else dois)
    direct_ids = {} if datafile_ids is None else dict(datafile_ids)

    downloaded: dict[str, Path] = {}
    missing_years: list[int] = []
    for release_year in sorted(active_dois):
        dest = cpaths.raw_dir / f"mit_epi_{int(release_year)}.tab"
        if dest.is_file() and dest.stat().st_size > 0:
            _assert_not_html_or_xhtml(dest)
            downloaded[str(release_year)] = dest
        else:
            missing_years.append(int(release_year))

    if not missing_years:
        return downloaded

    if offline:
        missing_paths = [str(cpaths.raw_dir / f"mit_epi_{y}.tab") for y in missing_years]
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached MIT EPI file(s): {missing_paths}"
        )

    guarded_transport = _DataverseGuardTransport(
        blocked_network_transport() if offline else transport,
        sleep_seconds=sleep_seconds,
    )
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=60.0,
        transport=guarded_transport,
    ) as client:
        for release_year in missing_years:
            doi = active_dois[release_year]
            if release_year in direct_ids:
                fid = int(direct_ids[release_year])
                datafile_url = f"{base_url.rstrip('/')}/api/access/datafile/{fid}"
            else:
                datafile_url = _resolve_dataverse_epi_datafile_url(
                    doi,
                    client=client,
                    base_url=base_url,
                )
            dest = cpaths.raw_dir / f"mit_epi_{release_year}.tab"
            path, _ = fetch_with_content_guard(
                datafile_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="text",
                client=client,
                offline=offline,
                label=f"MIT EPI {release_year} ({doi})",
            )
            try:
                _assert_not_html_or_xhtml(path)
            except BaseException:
                path.unlink(missing_ok=True)
                raise
            downloaded[str(release_year)] = path

    return {str(y): downloaded[str(y)] for y in sorted(active_dois)}


def _sniff_delimiter(path: Path) -> str:
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if line.strip():
                if "\t" in line:
                    return "\t"
                return ","
    return "\t" if path.suffix.lower() in {".tab", ".tsv"} else ","


def _parse_single_epi_file(
    raw_path: Path,
    *,
    release_year: int,
    doi: str | None = None,
) -> pd.DataFrame:
    """Parse one MIT EPI TSV/CSV file (single-year Dataverse release or multi-year panel)."""
    path = Path(raw_path)
    _assert_not_html_or_xhtml(path)
    sep = _sniff_delimiter(path)
    raw = pd.read_csv(path, sep=sep, dtype=str, keep_default_na=False)
    if raw.empty:
        return pd.DataFrame()

    raw.columns = [str(c).strip().lower() for c in raw.columns]

    state_col = next(
        (c for c in ("state_abbv", "state_abbr", "state_po", "abbr") if c in raw.columns),
        None,
    )
    if state_col is None:
        raise ValueError(
            f"MIT EPI file {path} missing state abbreviation column "
            f"(expected one of state_abbv/state_abbr/state_po; got {list(raw.columns)})."
        )

    out = pd.DataFrame(index=raw.index)
    if "year" in raw.columns:
        raw_years = raw["year"].astype("string").str.strip()
        num_years = pd.to_numeric(raw_years, errors="raise")
        if num_years.isna().any() or not is_exact_int_array(num_years):
            raise ValueError(f"MIT EPI file {path} contains invalid non-integer 'year' values.")
        out["Year"] = num_years.astype("Int64").astype(pd.ArrowDtype(pa.int64()))
    else:
        if release_year < 1900:
            raise ValueError(
                f"MIT EPI file {path} missing 'year' column and release_year={release_year!r} "
                "is not a valid election year."
            )
        out["Year"] = pd.Series(
            [int(release_year)] * len(raw),
            index=raw.index,
            dtype=pd.ArrowDtype(pa.int64()),
        )

    raw_abbr = (
        raw[state_col].astype("string").str.strip().str.strip('"').str.rstrip("*").str.strip()
    )
    out["State_Abbr"] = normalize_state_abbr(raw_abbr)

    # Historical MIT EPI CSV exports put state names inside `state_fips` (Stata label quirk).
    state_name_vals: list[str | None] = []
    if "state" in raw.columns:
        for v in raw["state"].tolist():
            txt = str(v).strip().strip('"')
            state_name_vals.append(None if txt.lower() in _MISSING_TOKENS else txt)
    elif "state_fips" in raw.columns:
        for v in raw["state_fips"].tolist():
            txt = str(v).strip().strip('"')
            if txt.lower() in _MISSING_TOKENS or txt.isdigit():
                state_name_vals.append(None)
            else:
                state_name_vals.append(txt)
    else:
        state_name_vals = [None] * len(raw)

    out["state_name"] = pd.Series(
        state_name_vals, index=raw.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["state_fips"] = pd.Series(
        [STATE_ABBR_TO_FIPS.get(str(abbr)) for abbr in out["State_Abbr"].tolist()],
        index=raw.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    out["epi_release_year"] = pd.Series(
        [int(release_year)] * len(raw),
        index=raw.index,
        dtype=pd.ArrowDtype(pa.int64()),
    )
    out["epi_release_doi"] = pd.Series(
        [doi] * len(raw),
        index=raw.index,
        dtype=pd.ArrowDtype(pa.string()),
    )

    reserved = {state_col, "year", "state", "state_fips"}
    for col in raw.columns:
        if col in reserved:
            continue
        target_col = "epi_index" if col == "index" else col
        cleaned_vals: list[float | None] = []
        for raw_v in raw[col].tolist():
            txt = str(raw_v).strip().strip('"')
            if txt.lower() in _MISSING_TOKENS:
                cleaned_vals.append(None)
                continue
            try:
                cleaned_vals.append(float(txt))
            except ValueError as exc:
                raise ValueError(
                    f"Non-numeric EPI indicator value {raw_v!r} in column {col!r} of {path}."
                ) from exc
        out[target_col] = pd.Series(
            cleaned_vals, index=raw.index, dtype=pd.ArrowDtype(pa.float64())
        )

    if "epi_index" not in out.columns:
        out["epi_index"] = pd.Series(
            [pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.float64())
        )
    return out


def clean_mit_epi(
    raw_files: Mapping[int | str, Path] | Path,
    *,
    dois: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    """Clean, normalize, and deduplicate MIT EPI releases preferring the latest DOI release."""
    active_dois = dict(MIT_EPI_DOIS if dois is None else dois)
    if isinstance(raw_files, (str, Path)):
        entries: list[tuple[int, Path]] = [(0, Path(raw_files))]
    else:
        entries = sorted((int(k), Path(v)) for k, v in raw_files.items())
    if not entries:
        return apply_arrow_schema(pd.DataFrame(), _CORE_SCHEMA_FIELDS)

    frames: list[pd.DataFrame] = []
    for release_year, path in entries:
        frame = _parse_single_epi_file(
            path,
            release_year=release_year,
            doi=active_dois.get(release_year),
        )
        if not frame.empty:
            frames.append(frame)

    if not frames:
        return apply_arrow_schema(pd.DataFrame(), _CORE_SCHEMA_FIELDS)

    combined = pd.concat(frames, ignore_index=True)
    # Sort ascending by epi_release_year so `keep="last"` retains the latest DOI release.
    combined = combined.sort_values(
        ["Year", "State_Abbr", "epi_release_year"],
        kind="mergesort",
    )
    combined = combined.drop_duplicates(subset=["Year", "State_Abbr"], keep="last")
    combined = combined.reset_index(drop=True)
    combined = normalize_year_state_keys(
        combined, context="MIT EPI indicators", require_unique=True
    )

    core_names = {name for name, _ in _CORE_SCHEMA_FIELDS}
    indicator_cols = sorted(c for c in combined.columns if c not in core_names)
    schema = pa.schema(
        [
            *_CORE_SCHEMA_FIELDS,
            *((col, pa.float64()) for col in indicator_cols),
        ]
    )
    return apply_arrow_schema(combined, schema)


def run_mit_epi(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    dois: Mapping[int, str] | None = None,
    datafile_ids: Mapping[int, int] | None = None,
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, Path]:
    """Download, clean, deduplicate, and write MIT EPI Parquet + provenance receipt."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_dois = dict(MIT_EPI_DOIS if dois is None else dois)
    raw_files = download_mit_epi(
        cpaths.data_dir,
        offline=offline,
        transport=transport,
        sleep_seconds=sleep_seconds,
        dois=active_dois,
        datafile_ids=datafile_ids,
        base_url=base_url,
    )
    cleaned = clean_mit_epi(raw_files, dois=active_dois)
    raw_hashes = {k: file_sha256(p) for k, p in sorted(raw_files.items())}
    source_urls = [
        f"{base_url.rstrip('/')}/api/datasets/:persistentId/?persistentId={active_dois[y]}"
        for y in sorted(active_dois)
    ]
    out_pq = cpaths.external_dir / "mit_epi_indicators.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        cleaned,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "dois": {str(k): v for k, v in sorted(active_dois.items())},
            "years": sorted(int(y) for y in cleaned["Year"].dropna().unique().tolist()),
        },
    )
    logger.success(f"MIT EPI indicators written: {pq_path} ({len(cleaned)} rows)")
    return {"parquet": pq_path, "receipt": rec_path}


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DATAVERSE_BASE_URL",
    "DEFAULT_SLEEP_SECONDS",
    "ENTITY_GRAIN",
    "MIT_EPI_CORE_SCHEMA",
    "MIT_EPI_DOIS",
    "clean_mit_epi",
    "download_mit_epi",
    "run_mit_epi",
]
