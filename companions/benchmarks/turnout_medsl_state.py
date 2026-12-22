"""MIT MEDSL State Presidential & U.S. Senate Returns benchmark connector (1976-2024).

Tier A zero-key, zero-guestbook Harvard Dataverse connector ingesting both state-level
MIT Election Data and Science Lab (MEDSL) certified election return panels:

- **U.S. President (1976-2024)**: ``doi:10.7910/DVN/42MVDX`` (``1976-2024-president.csv``)
- **U.S. Senate (1976-2024)**: ``doi:10.7910/DVN/PEJ5QU`` (``1976-2024-senate-state.tab``
  fetched via ``?format=original`` as CSV)

Guards empirically verified Dataverse and 2024 schema-drift quirks:
- **Dataverse throttle trap**: paces live requests by ``sleep_seconds`` (default ``1.5`` s;
  pass ``0.0`` in unit tests) and fails closed on HTTP ``206``, HTML/XHTML ``Content-Type``
  headers (``application/xhtml+xml``, ``text/html``), or HTML/XHTML throttle body markup.
- **2024 schema drift**:
  - Senate uppercases ``stage`` (``gen`` -> ``GEN``), ``mode`` (``total`` -> ``TOTAL``),
    and ``party_detailed`` (``DEMOCRAT`` -> ``DEMOCRATIC``); all are normalized cleanly
    (``stage``/``mode`` uppercased; exact ``DEMOCRATIC`` -> ``DEMOCRAT``).
  - Flips ``version`` date format across vintages (``20210114``, ``2025-11-20``,
    ``11/20/25``) -> normalized to ISO-8601 ``YYYY-MM-DD`` in ``version_date``.
  - Senate emits float-formatted vote strings (``"1234.0"``) -> safely parsed to nullable
    Arrow ``int64`` (failing closed on fractional values).
  - Both files include unpadded 1-digit ``state_fips`` (``"1"``..``"9"``) -> zero-padded
    via ``zfill(2)`` to canonical 2-digit FIPS strings.
  - Both datasets add ``UNDERVOTES``/``OVERVOTES`` (plus historical ``BLANK VOTE``,
    ``BLANK VOTES``, ``VOID``, ``SPOILED``) rows tagged ``party_simplified="OTHER"``.
    These are classified via ``row_type``, excluded from candidate vote sums and
    ``other_votes``, and aggregated into explicit ``undervotes``, ``overvotes``,
    ``residual_votes``, and ``residual_vote_rate`` metrics in the state-year summary
    (using ``max(total_votes, candidate_votes_sum + residual_votes)`` as the residual-rate
    denominator to handle DC 2024 where MEDSL ``totalvotes`` excludes reported residuals).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
import re
import time
from typing import Any, Literal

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
from eavs.io import apply_arrow_schema, file_sha256, is_exact_int_array

CONNECTOR_NAME: str = "benchmarks_turnout_medsl_state"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "benchmarks/medsl_state"

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
DEFAULT_SLEEP_SECONDS: float = 1.5

MEDSL_PRES_STATE_DOI: str = "doi:10.7910/DVN/42MVDX"
MEDSL_SENATE_STATE_DOI: str = "doi:10.7910/DVN/PEJ5QU"

MEDSL_STATE_DOIS: dict[str, str] = {
    "president": MEDSL_PRES_STATE_DOI,
    "senate": MEDSL_SENATE_STATE_DOI,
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

_NULL_TOKENS: frozenset[str] = frozenset({"", "na", "n/a", "nan", "none", "null", "<na>"})
_UNDERVOTE_LABELS: frozenset[str] = frozenset(
    {"UNDERVOTES", "UNDERVOTE", "BLANK VOTE", "BLANK VOTES"}
)
_OVERVOTE_LABELS: frozenset[str] = frozenset({"OVERVOTES", "OVERVOTE", "VOID", "SPOILED"})
_AGGREGATE_CANDIDATE_BUCKETS: frozenset[str] = frozenset(
    {
        "",
        "OTHER",
        "WRITE-IN",
        "WRITE-INS",
        "WRITEIN",
        "WRITEINS",
        "SCATTERING",
        "SCATTERED",
        "NONE OF THESE CANDIDATES",
    }
)
_EXACT_INT_FLOAT64_LIMIT: float = float(1 << 53)
_DIGITS_RE = re.compile(r"\D+")

MEDSL_STATE_CANDIDATES_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("state_name", pa.string()),
        ("office", pa.string()),
        ("stage", pa.string()),
        ("special", pa.bool_()),
        ("mode", pa.string()),
        ("candidate", pa.string()),
        ("party_detailed", pa.string()),
        ("party_simplified", pa.string()),
        ("writein", pa.bool_()),
        ("unofficial", pa.bool_()),
        ("row_type", pa.string()),
        ("candidatevotes", pa.int64()),
        ("totalvotes", pa.int64()),
        ("version_date", pa.string()),
    ]
)

MEDSL_STATE_SUMMARY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("office", pa.string()),
        ("stage", pa.string()),
        ("special", pa.bool_()),
        ("total_votes", pa.int64()),
        ("candidate_votes_sum", pa.int64()),
        ("dem_votes", pa.int64()),
        ("rep_votes", pa.int64()),
        ("other_votes", pa.int64()),
        ("undervotes", pa.int64()),
        ("overvotes", pa.int64()),
        ("residual_votes", pa.int64()),
        ("residual_vote_rate", pa.float64()),
        ("has_reported_residual", pa.bool_()),
        ("top_candidate", pa.string()),
        ("top_candidate_votes", pa.int64()),
        ("runner_up_candidate", pa.string()),
        ("runner_up_votes", pa.int64()),
        ("margin_votes", pa.int64()),
        ("margin_pct", pa.float64()),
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

DATASET_SPECS: dict[str, DatasetSpec] = {
    "medsl_state_candidates": DatasetSpec(
        dataset_id="benchmarks_medsl_state_candidates",
        table_name="medsl_state_candidates",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Separates undervote/overvote rows via row_type so residual ballots are never "
            "commingled with third-party candidate vote sums.",
            "Normalizes 2024 Dataverse drift (DEMOCRATIC->DEMOCRAT, float-formatted vote counts, "
            "heterogeneous version dates, 2-digit zero-padded state_fips).",
        ),
        description=(
            "Candidate-level MIT MEDSL certified U.S. President and Senate state returns "
            "(1976-2024) from Harvard Dataverse."
        ),
        physical_name="medsl_state_candidates.parquet",
        tags=("benchmarks", "medsl", "state-returns", "candidates"),
    ),
    "medsl_state_summary": DatasetSpec(
        dataset_id="benchmarks_medsl_state_summary",
        table_name="medsl_state_summary",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "office", "stage", "special"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Residual-vote rate denominator uses max(total_votes, candidate_votes_sum + "
            "residual_votes) to guard states such as DC 2024 where totalvotes excludes residuals.",
        ),
        description=(
            "State-by-cycle-and-office MIT MEDSL Presidential/Senate summary with partisan vote "
            "totals, margins, undervotes/overvotes, and residual_vote_rate."
        ),
        physical_name="medsl_state_summary.parquet",
        tags=("benchmarks", "medsl", "state-returns", "residual-votes"),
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


def _select_medsl_datafile(
    dataset_payload: Mapping[str, Any],
    *,
    office_key: str,
    doi: str,
) -> tuple[int, str, bool]:
    """Select MEDSL datafile ID, label, and whether to request ``?format=original``."""
    data = dataset_payload.get("data")
    latest = data.get("latestVersion") if isinstance(data, Mapping) else None
    files = latest.get("files") if isinstance(latest, Mapping) else None
    if not isinstance(files, list) or not files:
        raise ValueError(f"Dataverse metadata for {doi} contains no files.")

    candidates: list[tuple[int, int, str, int, bool]] = []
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
        if (
            low.endswith(".md")
            or low.endswith(".pdf")
            or "codebook" in low
            or low.startswith("sources")
        ):
            continue
        if not (low.endswith(".csv") or low.endswith(".tab") or low.endswith(".tsv")):
            continue
        name_rank = 0 if office_key.lower() in low else 1
        ext_rank = 0 if low.endswith(".csv") else 1
        orig_name = str(df_info.get("originalFileName") or "").strip().lower()
        ctype = str(df_info.get("contentType") or "").strip().lower()
        use_original = bool(
            office_key.lower() == "senate"
            or (
                (low.endswith(".tab") or "tab-separated" in ctype)
                and (orig_name.endswith(".csv") or not orig_name)
            )
        )
        candidates.append((name_rank, ext_rank, label, int(file_id), use_original))

    if not candidates:
        raise ValueError(f"No MEDSL {office_key} datafile found in Dataverse metadata for {doi}.")
    candidates.sort()
    _, _, chosen_label, chosen_id, use_original = candidates[0]
    return chosen_id, chosen_label, use_original


def _resolve_medsl_datafile_url(
    office_key: str,
    doi: str,
    *,
    client: httpx.Client,
    base_url: str = DATAVERSE_BASE_URL,
) -> str:
    """Resolve the MEDSL Dataverse datafile URL from persistentId metadata."""
    meta_url = f"{base_url.rstrip('/')}/api/datasets/:persistentId/?persistentId={doi}"
    assert_tier_a_url_safe(meta_url)
    logger.info(f"Resolving MEDSL {office_key} Dataverse metadata: {doi}")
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
    file_id, label, use_original = _select_medsl_datafile(payload, office_key=office_key, doi=doi)
    suffix = "?format=original" if use_original else ""
    logger.info(f"Resolved {doi} ({office_key}) -> datafile {file_id} ({label}){suffix}")
    return f"{base_url.rstrip('/')}/api/access/datafile/{file_id}{suffix}"


def download_medsl_state(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    dois: Mapping[str, str] | None = None,
    datafile_ids: Mapping[str, int] | None = None,
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, Path]:
    """Download MEDSL state-level President and Senate CSVs from Dataverse with throttle guards."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_dois = dict(MEDSL_STATE_DOIS if dois is None else dois)
    direct_ids = {} if datafile_ids is None else dict(datafile_ids)

    filenames = {
        "president": "medsl_president_state_1976_2024.csv",
        "senate": "medsl_senate_state_1976_2024.csv",
    }
    downloaded: dict[str, Path] = {}
    missing_keys: list[str] = []
    for key in sorted(active_dois):
        dest = cpaths.raw_dir / filenames.get(key, f"medsl_{key}_state.csv")
        if dest.is_file() and dest.stat().st_size > 0:
            _assert_not_html_or_xhtml(dest)
            downloaded[key] = dest
        else:
            missing_keys.append(key)

    if not missing_keys:
        return downloaded

    if offline:
        missing_paths = [
            str(cpaths.raw_dir / filenames.get(k, f"medsl_{k}_state.csv")) for k in missing_keys
        ]
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached MEDSL state file(s): {missing_paths}"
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
        for key in missing_keys:
            doi = active_dois[key]
            if key in direct_ids:
                suffix = "?format=original" if key == "senate" else ""
                datafile_url = (
                    f"{base_url.rstrip('/')}/api/access/datafile/{int(direct_ids[key])}{suffix}"
                )
            else:
                datafile_url = _resolve_medsl_datafile_url(
                    key,
                    doi,
                    client=client,
                    base_url=base_url,
                )
            dest = cpaths.raw_dir / filenames.get(key, f"medsl_{key}_state.csv")
            path, _ = fetch_with_content_guard(
                datafile_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                client=client,
                offline=offline,
                label=f"MEDSL state {key} ({doi})",
            )
            try:
                _assert_not_html_or_xhtml(path)
            except BaseException:
                path.unlink(missing_ok=True)
                raise
            downloaded[key] = path

    return {k: downloaded[k] for k in sorted(active_dois)}


def _sniff_delimiter(path: Path) -> str:
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if line.strip():
                if "\t" in line and "," not in line:
                    return "\t"
                return ","
    return "\t" if path.suffix.lower() in {".tab", ".tsv"} else ","


def _clean_opt_upper(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return None if text.lower() in _NULL_TOKENS else text.upper()


def _normalize_party_token(value: object) -> str | None:
    tok = _clean_opt_upper(value)
    if tok is None:
        return None
    if tok == "DEMOCRATIC":
        return "DEMOCRAT"
    return tok


def _normalize_party_simplified(simplified: object, detailed: str | None) -> str:
    tok = _normalize_party_token(simplified)
    if tok in {"DEMOCRAT", "REPUBLICAN", "LIBERTARIAN", "OTHER"}:
        return tok
    if tok is not None:
        return "OTHER"
    if detailed in {"DEMOCRAT", "REPUBLICAN", "LIBERTARIAN"}:
        return detailed
    return "OTHER"


def _parse_bool_scalar(value: object, *, default: bool | None = None) -> bool | None:
    if value is None or pd.isna(value):
        return default
    text = str(value).strip().lower()
    if text in _NULL_TOKENS:
        return default
    if text in {"true", "t", "1", "yes", "y"}:
        return True
    if text in {"false", "f", "0", "no", "n"}:
        return False
    return default


def _parse_int_from_float_str(value: object, *, field_name: str) -> int | None:
    """Parse integer or float-formatted integer strings (e.g. ``'1234.0'``) safely to ``int``."""
    if value is None or pd.isna(value):
        return None
    text = str(value).strip().replace(",", "").replace(" ", "")
    if text.lower() in _NULL_TOKENS:
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        fval = float(text)
    except ValueError as exc:
        raise ValueError(f"Unable to parse integer for {field_name}: {value!r}") from exc
    if pd.isna(fval):
        return None
    if fval != int(fval) or abs(fval) >= _EXACT_INT_FLOAT64_LIMIT:
        raise ValueError(f"Non-integer numeric value for {field_name}: {value!r}")
    return int(fval)


def _normalize_state_fips_2digit(raw_fips: object, state_abbr: str) -> str:
    """Zero-pad unpadded 1-digit/float ``state_fips`` to canonical 2-digit string."""
    if raw_fips is not None and not pd.isna(raw_fips):
        text = str(raw_fips).strip()
        if text.lower() not in _NULL_TOKENS:
            if text.endswith(".0"):
                text = text[:-2]
            digits = _DIGITS_RE.sub("", text)
            if digits and len(digits) <= 2:
                return digits.zfill(2)
    fallback = STATE_ABBR_TO_FIPS.get(state_abbr)
    if fallback is None:
        raise ValueError(f"Unable to derive 2-digit state_fips for State_Abbr={state_abbr!r}.")
    return fallback


def _normalize_version_date(value: object) -> str | None:
    """Normalize heterogeneous MEDSL version strings (YYYYMMDD, YYYY-MM-DD, MM/DD/YY) to ISO."""
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    if text.lower() in _NULL_TOKENS:
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d", "%m/%d/%y", "%m/%d/%Y"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return text


def _classify_row_type(candidate_upper: str | None) -> str:
    if candidate_upper in _UNDERVOTE_LABELS:
        return "undervote"
    if candidate_upper in _OVERVOTE_LABELS:
        return "overvote"
    return "candidate"


def _clean_single_medsl_state_file(
    raw_path: Path,
    *,
    default_office: Literal["US PRESIDENT", "US SENATE"],
) -> pd.DataFrame:
    """Parse one MEDSL state returns CSV/TSV into canonical candidate-level Arrow schema."""
    path = Path(raw_path)
    _assert_not_html_or_xhtml(path)
    sep = _sniff_delimiter(path)
    raw = pd.read_csv(path, sep=sep, dtype=str, keep_default_na=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), MEDSL_STATE_CANDIDATES_SCHEMA)

    raw.columns = [str(c).strip().lower() for c in raw.columns]
    for req in ("year", "state_po", "candidate", "candidatevotes", "totalvotes"):
        if req not in raw.columns:
            raise ValueError(f"MEDSL state file {path} missing required column {req!r}.")

    raw_years = pd.to_numeric(raw["year"].astype("string").str.strip(), errors="raise")
    if raw_years.isna().any() or not is_exact_int_array(raw_years):
        raise ValueError(f"MEDSL state file {path} contains non-integer 'year' values.")

    abbr_series = normalize_state_abbr(raw["state_po"].astype("string").str.strip())

    records: list[dict[str, object]] = []
    for idx, row in enumerate(raw.to_dict("records")):
        yr = int(raw_years.iloc[idx])
        st_abbr = str(abbr_series.iloc[idx])
        st_fips = _normalize_state_fips_2digit(row.get("state_fips"), st_abbr)
        st_name = _clean_opt_upper(row.get("state"))
        office = _clean_opt_upper(row.get("office")) or default_office
        stage = _clean_opt_upper(row.get("stage")) or "GEN"
        special = bool(_parse_bool_scalar(row.get("special"), default=False))
        mode = _clean_opt_upper(row.get("mode")) or "TOTAL"
        cand = _clean_opt_upper(row.get("candidate"))
        row_type = _classify_row_type(cand)
        party_det = _normalize_party_token(row.get("party_detailed"))
        party_simp = _normalize_party_simplified(row.get("party_simplified"), party_det)
        writein = bool(_parse_bool_scalar(row.get("writein"), default=False))
        unofficial = _parse_bool_scalar(row.get("unofficial"), default=None)
        cand_votes = _parse_int_from_float_str(
            row.get("candidatevotes"), field_name="candidatevotes"
        )
        tot_votes = _parse_int_from_float_str(row.get("totalvotes"), field_name="totalvotes")
        version_date = _normalize_version_date(row.get("version"))

        records.append(
            {
                "Year": yr,
                "State_Abbr": st_abbr,
                "state_fips": st_fips,
                "state_name": st_name,
                "office": office,
                "stage": stage,
                "special": special,
                "mode": mode,
                "candidate": cand,
                "party_detailed": party_det,
                "party_simplified": party_simp,
                "writein": writein,
                "unofficial": unofficial,
                "row_type": row_type,
                "candidatevotes": cand_votes,
                "totalvotes": tot_votes,
                "version_date": version_date,
            }
        )

    out = apply_arrow_schema(pd.DataFrame(records), MEDSL_STATE_CANDIDATES_SCHEMA)
    return out


def _summarize_medsl_state(cand_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate candidate-level MEDSL state rows into explicit state-year-race summaries."""
    if cand_df.empty:
        return apply_arrow_schema(pd.DataFrame(), MEDSL_STATE_SUMMARY_SCHEMA)

    race_keys = ["Year", "State_Abbr", "office", "stage", "special"]
    summary_rows: list[dict[str, object]] = []

    for key_vals, grp in cand_df.groupby(race_keys, sort=True, dropna=False):
        yr, st_abbr, office, stage, special = key_vals

        # Collapse modes if a race has TOTAL among real candidates alongside split modes.
        cand_mask_all = grp["row_type"].eq("candidate")
        has_total_cand = bool((grp["mode"].eq("TOTAL") & cand_mask_all).any())
        race = grp[grp["mode"].eq("TOTAL")] if has_total_cand else grp

        st_fips = str(race["state_fips"].dropna().iloc[0])
        cand_rows = race[race["row_type"] == "candidate"]
        uv_rows = race[race["row_type"] == "undervote"]
        ov_rows = race[race["row_type"] == "overvote"]

        cand_votes_series = cand_rows["candidatevotes"].dropna()
        cand_sum = int(cand_votes_series.sum()) if not cand_votes_series.empty else 0

        dem_votes = int(
            cand_rows.loc[cand_rows["party_simplified"] == "DEMOCRAT", "candidatevotes"]
            .dropna()
            .sum()
        )
        rep_votes = int(
            cand_rows.loc[cand_rows["party_simplified"] == "REPUBLICAN", "candidatevotes"]
            .dropna()
            .sum()
        )
        other_votes = int(
            cand_rows.loc[
                ~cand_rows["party_simplified"].isin(["DEMOCRAT", "REPUBLICAN"]),
                "candidatevotes",
            ]
            .dropna()
            .sum()
        )

        has_uv = bool(uv_rows["candidatevotes"].notna().any())
        has_ov = bool(ov_rows["candidatevotes"].notna().any())
        undervotes = int(uv_rows["candidatevotes"].dropna().sum()) if has_uv else None
        overvotes = int(ov_rows["candidatevotes"].dropna().sum()) if has_ov else None
        has_residual = has_uv or has_ov
        residual_votes = (undervotes or 0) + (overvotes or 0) if has_residual else None

        tv_series = race["totalvotes"].dropna()
        reported_total = int(tv_series.max()) if not tv_series.empty else None
        total_votes = (
            reported_total if reported_total is not None else cand_sum + (residual_votes or 0)
        )

        # Residual-vote denominator uses max(total_votes, cand_sum + residual_votes)
        # to guard states (e.g. DC 2024) where totalvotes excludes reported residuals.
        residual_rate: float | None = None
        if residual_votes is not None:
            denom = max(total_votes, cand_sum + residual_votes)
            if denom > 0:
                residual_rate = residual_votes / denom

        # Sum fusion lines per candidate before ranking named candidates.
        named = cand_rows[
            cand_rows["candidate"].notna()
            & (~cand_rows["candidate"].isin(_AGGREGATE_CANDIDATE_BUCKETS))
            & cand_rows["candidatevotes"].notna()
        ]
        if not named.empty:
            by_cand = (
                named.groupby("candidate", sort=False)["candidatevotes"]
                .sum()
                .reset_index()
                .sort_values(
                    ["candidatevotes", "candidate"],
                    ascending=[False, True],
                    kind="mergesort",
                )
            )
            top_cand = str(by_cand.iloc[0]["candidate"])
            top_votes = int(by_cand.iloc[0]["candidatevotes"])
            if len(by_cand) >= 2:
                ru_cand: str | None = str(by_cand.iloc[1]["candidate"])
                ru_votes: int | None = int(by_cand.iloc[1]["candidatevotes"])
                margin_votes: int | None = top_votes - ru_votes
                margin_pct: float | None = (margin_votes / cand_sum) if cand_sum > 0 else None
            else:
                ru_cand, ru_votes, margin_votes, margin_pct = None, None, None, None
        else:
            top_cand, top_votes = None, None
            ru_cand, ru_votes, margin_votes, margin_pct = None, None, None, None

        summary_rows.append(
            {
                "Year": int(yr),
                "State_Abbr": str(st_abbr),
                "state_fips": st_fips,
                "office": str(office),
                "stage": str(stage),
                "special": bool(special),
                "total_votes": total_votes,
                "candidate_votes_sum": cand_sum,
                "dem_votes": dem_votes,
                "rep_votes": rep_votes,
                "other_votes": other_votes,
                "undervotes": undervotes,
                "overvotes": overvotes,
                "residual_votes": residual_votes,
                "residual_vote_rate": residual_rate,
                "has_reported_residual": has_residual,
                "top_candidate": top_cand,
                "top_candidate_votes": top_votes,
                "runner_up_candidate": ru_cand,
                "runner_up_votes": ru_votes,
                "margin_votes": margin_votes,
                "margin_pct": margin_pct,
            }
        )

    out = apply_arrow_schema(pd.DataFrame(summary_rows), MEDSL_STATE_SUMMARY_SCHEMA)
    out = out.sort_values(race_keys, kind="mergesort").reset_index(drop=True)
    return out


def clean_medsl_state(
    president_path: Path | None = None,
    senate_path: Path | None = None,
) -> dict[str, pd.DataFrame]:
    """Clean MEDSL state President and/or Senate CSVs into candidate-long and summary tables."""
    if president_path is None and senate_path is None:
        raise ValueError(
            "clean_medsl_state requires at least one of president_path or senate_path."
        )

    frames: list[pd.DataFrame] = []
    if president_path is not None:
        frames.append(
            _clean_single_medsl_state_file(Path(president_path), default_office="US PRESIDENT")
        )
    if senate_path is not None:
        frames.append(_clean_single_medsl_state_file(Path(senate_path), default_office="US SENATE"))

    cand_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    cand_df = apply_arrow_schema(cand_df, MEDSL_STATE_CANDIDATES_SCHEMA)
    if not cand_df.empty:
        cand_df = cand_df.sort_values(
            ["Year", "State_Abbr", "office", "stage", "special", "row_type", "candidatevotes"],
            ascending=[True, True, True, True, True, True, False],
            na_position="last",
            kind="mergesort",
        ).reset_index(drop=True)

    summary_df = _summarize_medsl_state(cand_df)
    return {"candidates": cand_df, "summary": summary_df}


def run_medsl_state(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    dois: Mapping[str, str] | None = None,
    datafile_ids: Mapping[str, int] | None = None,
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, Path]:
    """Download, clean, summarize, and write MEDSL state Parquet artifacts + receipts."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_dois = dict(MEDSL_STATE_DOIS if dois is None else dois)
    raw_files = download_medsl_state(
        cpaths.data_dir,
        offline=offline,
        transport=transport,
        sleep_seconds=sleep_seconds,
        dois=active_dois,
        datafile_ids=datafile_ids,
        base_url=base_url,
    )
    tables = clean_medsl_state(
        president_path=raw_files.get("president"),
        senate_path=raw_files.get("senate"),
    )
    raw_hashes = {k: file_sha256(p) for k, p in sorted(raw_files.items())}
    source_urls = [
        f"{base_url.rstrip('/')}/api/datasets/:persistentId/?persistentId={active_dois[k]}"
        for k in sorted(active_dois)
    ]

    cand_pq, cand_rec = write_parquet_with_receipt(
        tables["candidates"],
        cpaths.external_dir / "medsl_state_candidates.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "table": "candidates",
            "dois": dict(sorted(active_dois.items())),
        },
    )
    sum_pq, sum_rec = write_parquet_with_receipt(
        tables["summary"],
        cpaths.external_dir / "medsl_state_summary.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "table": "summary",
            "dois": dict(sorted(active_dois.items())),
        },
    )
    logger.success(
        f"MEDSL state benchmarks written: candidates={len(tables['candidates'])}, "
        f"summary={len(tables['summary'])}"
    )
    return {
        "candidates_parquet": cand_pq,
        "candidates_receipt": cand_rec,
        "summary_parquet": sum_pq,
        "summary_receipt": sum_rec,
    }


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DATAVERSE_BASE_URL",
    "DEFAULT_SLEEP_SECONDS",
    "ENTITY_GRAIN",
    "MEDSL_PRES_STATE_DOI",
    "MEDSL_SENATE_STATE_DOI",
    "MEDSL_STATE_CANDIDATES_SCHEMA",
    "MEDSL_STATE_DOIS",
    "MEDSL_STATE_SUMMARY_SCHEMA",
    "clean_medsl_state",
    "download_medsl_state",
    "run_medsl_state",
]
