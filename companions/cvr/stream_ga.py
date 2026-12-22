"""Georgia per-county Dominion CSV Cast Vote Record (CVR) Tier C stream-and-shred connector.

Ingests local browser-harvested or streamed Georgia per-county Dominion CSV CVR ZIP archives
(including nested statewide ZIP-of-county-ZIPs) into compact county x precinct x contest x
ballot_type (``Election Day``, ``Absentee by Mail``, ``Advance Voting``, ``Provisional``)
undervote, overvote, and residual-vote Parquet.

Operational & security guardrails:
1. **Strict Cloudflare 403 respect (NEVER bypasses WAF/CF):** ``sos.ga.gov/page/cast-vote-records``
   and direct statewide ZIP URLs are gated by Cloudflare ``403`` (``Cf-Mitigated: challenge``).
   When an HTTP fetch receives ``403`` or a Cloudflare/HTML challenge page, this connector fails
   closed immediately with an explicit error instructing the operator to stage browser-harvested
   county ZIPs locally via ``local_paths`` or ``raw/companions_local/cvr/ga/`` — never attempting
   WAF evasion or spoofed retries.
2. **Tier C isolation & disk headroom:** Writes exclusively under
   ``paths_for(data_dir, tier="C", subdir="cvr/ga")`` and verifies
   ``assert_disk_headroom(..., min_free_gib=20.0)`` BEFORE streaming any archive.
3. **Stream-one-archive-at-a-time & shred:** Opens each ZIP and streams CSV rows line-by-line via
   ``zipfile.ZipFile.open()`` (never unpacking multi-GB CSVs to disk), writes atomic ZSTD-3 Parquet
   + ``.sha256.json`` receipt (``raw_sha256``), verifies the receipt via
   :func:`companions.common.verify_parquet_receipt`, and immediately shreds transient managed raw
   downloads when ``shred_downloaded_raw=True`` (pre-staged local ZIPs default to
   ``shred_local_raw=False``).
4. **Zero PII (`voter_aggregate`):** Drops all Dominion ballot/image/session identifiers
   (``CvrNumber``, ``RecordId``, ``ImprintedId``, ``ImagePath``, ``UniqueVotingIdentifier``,
   ``VotingSessionIdentifier``) during streaming aggregation.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from hashlib import sha256
import io
import os
from pathlib import Path
import re
import tempfile
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    load_eavs_county_lookup,
    normalize_county_name,
    safe_shred_raw_file,
)
from eavs.download import DEFAULT_USER_AGENT, build_http_client
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256

CONNECTOR_NAME: str = "cvr_stream_ga"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "cvr/ga"

GA_CVR_PORTAL_URL: str = "https://sos.ga.gov/page/cast-vote-records"
GA_CVR_PARQUET_NAME: str = "ga_cvr_forensics.parquet"

CANONICAL_GA_BALLOT_TYPES: tuple[str, ...] = (
    "Election Day",
    "Absentee by Mail",
    "Advance Voting",
    "Provisional",
)

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_VOTE_FOR_RE = re.compile(r"\(\s*Vote\s+For\s*=\s*(\d+)\s*\)", re.IGNORECASE)
_VOTE_FOR_TRAILING_RE = re.compile(r"\s*\(\s*Vote\s+For\s*=\s*(\d+)\s*\)\s*$", re.IGNORECASE)
_SPANISH_BILINGUAL_RE = re.compile(
    r"[áéíóúñüÁÉÍÓÚÑÜ]|"
    r"\b(?:para|presidente|gobernador|vicegobernador|fiscal|secretario|comisionado|"
    r"condado|distrito|estado|estados|enmienda|referendo|alguacil|suelo|senador|senado|"
    r"superintendente|representantes|tribunal|procurador|impuestos|propuestas?|escuelas|"
    r"ee\.?\s*uu\.?)\b",
    re.IGNORECASE,
)
_COUNTY_FROM_PATH_RE = re.compile(
    r"([A-Za-z][A-Za-z\s._'-]{1,40}?)(?:[\s_-]+(?:county|cvr|export|general|primary|20\d{2}))",
    re.IGNORECASE,
)
_CF_CHALLENGE_MARKERS: tuple[bytes, ...] = (
    b"cf-mitigated",
    b"just a moment",
    b"<!doctype html",
    b"<html",
    b"cloudflare",
    b"access denied",
)

GA_CVR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("precinct_name", pa.string()),
    ("contest_name", pa.string()),
    ("ballot_type", pa.string()),
    ("vote_for", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("valid_ballots", pa.int64()),
    ("undervotes", pa.int64()),
    ("overvotes", pa.int64()),
    ("residual_votes", pa.int64()),
    ("undervote_rate", pa.float64()),
    ("overvote_rate", pa.float64()),
    ("residual_vote_rate", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ga_cvr_forensics": build_state_admin_spec(
        dataset_id="cvr_ga_forensics",
        table_name="ga_cvr_forensics",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=(
            "Year",
            "State_Abbr",
            "county_name",
            "precinct_name",
            "contest_name",
            "ballot_type",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Join Georgia county CVR aggregates to single-PK dim_county_2022.",
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "sos.ga.gov CVR archive endpoints are gated by Cloudflare 403; this connector never "
            "bypasses WAF/CF challenges and expects browser-harvested local county ZIPs or "
            "explicitly permitted direct streams.",
            "Dominion CountingGroup labels are normalized onto Georgia's 4 canonical ballot "
            "types (Election Day, Absentee by Mail, Advance Voting, Provisional), including "
            "fixing plural 'Elections Day' typos.",
            "Dominion Democracy Suite 4-row 0/1 tabulated CSVs zero all candidate columns on "
            "overvoted contests unless an explicit Overvote column, '*'/'overvote' marker, or "
            "marks > vote_for is present. Consequently residual_votes (ballots_cast - "
            "valid_ballots) is exact, while non-separable contests emit NULL for undervotes, "
            "overvotes, undervote_rate, and overvote_rate.",
            "Contest names collapse repeated whitespace and strip trailing VRA Section 203 "
            "Spanish bilingual translations (e.g. Gwinnett County) onto canonical English titles.",
        ),
        description=(
            "Georgia per-county Dominion CSV Cast Vote Record county x precinct x contest x "
            "ballot_type undervote, overvote, and residual-vote aggregates."
        ),
    ),
}


@dataclass(frozen=True)
class _DominionContestSpan:
    name: str
    vote_for: int
    indices: tuple[int, ...]
    overvote_col: int | None = None
    undervote_col: int | None = None


def _unquote_cell(raw: str) -> str:
    """Strip whitespace and optional Dominion Excel-formula quoting (e.g. `=\"1\"` -> `1`)."""
    val = raw.strip()
    if len(val) >= 3 and val.startswith('="') and val.endswith('"'):
        return val[2:-1].replace('""', '"').strip()
    return val


def normalize_ga_contest_name(raw: str | None) -> str:
    """Collapse repeated whitespace and canonicalize bilingual English/Spanish GA contest names."""
    text = _unquote_cell(str(raw or "")).replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return ""
    vf_suffix = ""
    m_vf = _VOTE_FOR_TRAILING_RE.search(text)
    if m_vf:
        vf_suffix = f" (Vote For={int(m_vf.group(1))})"
        body = text[: m_vf.start()].strip()
    else:
        body = text
    if "/" in body:
        segments = body.split("/")
        for idx in range(1, len(segments)):
            left_part = "/".join(segments[:idx]).strip()
            right_seg = segments[idx].strip()
            if (
                left_part
                and not _SPANISH_BILINGUAL_RE.search(left_part)
                and _SPANISH_BILINGUAL_RE.search(right_seg)
            ):
                body = left_part
                break
    body = re.sub(r"\s+", " ", body).strip()
    return f"{body}{vf_suffix}"


def normalize_ga_ballot_type(raw: str | None) -> str:
    """Normalize Dominion CountingGroup text to Georgia's 4 canonical ballot_type labels."""
    text = _unquote_cell(str(raw or ""))
    low = re.sub(r"\s+", " ", text).strip().lower()
    if not low:
        return "Unknown"
    if "provisional" in low or low in {"prov", "pr"}:
        return "Provisional"
    if "absentee" in low or "mail" in low or "uocava" in low or low in {"abm", "abs"}:
        return "Absentee by Mail"
    if "advance" in low or "early" in low or low in {"aip", "ev"}:
        return "Advance Voting"
    if (
        "election day" in low
        or "elections day" in low
        or "eday" in low
        or low in {"ed", "in-person", "precinct"}
    ):
        return "Election Day"
    return text


_GA_COMPACT_COUNTY_ALIASES: dict[str, str] = {
    "BENHILL": "BEN HILL",
    "JEFFDAVIS": "JEFF DAVIS",
}


def infer_ga_county_name(path_or_member: str, explicit_county: str | None = None) -> str:
    """Infer uppercase normalized Georgia county name from explicit metadata or filename."""
    if explicit_county and explicit_county.strip():
        norm = normalize_county_name(explicit_county, state_abbr="GA")
        return _GA_COMPACT_COUNTY_ALIASES.get(norm, norm)
    stem = Path(path_or_member).stem
    parent = Path(path_or_member).parent.name
    for cand in (stem, parent):
        cleaned = cand.replace("_", " ").replace("-", " ").strip()
        if not cleaned or cleaned.lower() in {"cvr", "cvrexport", "export", "cvr export"}:
            continue
        m = _COUNTY_FROM_PATH_RE.match(cleaned)
        if m:
            norm = normalize_county_name(m.group(1), state_abbr="GA")
            if norm:
                return _GA_COMPACT_COUNTY_ALIASES.get(norm, norm)
        norm = normalize_county_name(cleaned, state_abbr="GA")
        if norm and not norm.isdigit():
            return _GA_COMPACT_COUNTY_ALIASES.get(norm, norm)
    return "UNKNOWN"


def _parse_dominion_4row_header(
    row0: Sequence[str],
    row1: Sequence[str],
    row2: Sequence[str],
    row3: Sequence[str],
) -> tuple[int, int, int | None, list[_DominionContestSpan]]:
    """Locate metadata indices and contest spans from Dominion 4-row CVR CSV headers."""
    del row0  # Election title / Dominion version line
    meta_low = [_unquote_cell(c).lower() for c in row3]

    precinct_idx = -1
    group_idx = -1
    county_idx: int | None = None
    for idx, col in enumerate(meta_low):
        if col in {"precinctportion", "precinct_portion", "precinct", "precinctname"}:
            if precinct_idx == -1 or col == "precinctportion":
                precinct_idx = idx
        elif col in {"countinggroup", "counting_group", "ballot_type", "votingmethod"}:
            group_idx = idx
        elif col in {"county", "countyname", "county_name"}:
            county_idx = idx

    if precinct_idx < 0 or group_idx < 0:
        raise ValueError(
            f"Dominion CVR header missing PrecinctPortion/CountingGroup columns: {row3[:20]!r}"
        )

    grouped: dict[str, list[tuple[int, str]]] = {}
    for col_idx in range(len(row1)):
        contest_raw = normalize_ga_contest_name(row1[col_idx])
        if not contest_raw:
            continue
        cand_raw = _unquote_cell(row2[col_idx]) if col_idx < len(row2) else ""
        grouped.setdefault(contest_raw, []).append((col_idx, cand_raw))

    spans: list[_DominionContestSpan] = []
    for contest_raw, cols in grouped.items():
        m_vf = _VOTE_FOR_RE.search(contest_raw)
        vote_for = max(int(m_vf.group(1)), 1) if m_vf else 1
        cand_indices: list[int] = []
        over_col: int | None = None
        under_col: int | None = None
        for idx, cand_name in cols:
            clow = cand_name.strip().lower()
            if clow in {"overvote", "overvotes"}:
                over_col = idx
            elif clow in {"undervote", "undervotes"}:
                under_col = idx
            else:
                cand_indices.append(idx)
        spans.append(
            _DominionContestSpan(
                name=contest_raw,
                vote_for=vote_for,
                indices=tuple(cand_indices),
                overvote_col=over_col,
                undervote_col=under_col,
            )
        )
    if not spans:
        raise ValueError("Dominion CVR 4-row header contained zero contest columns.")
    return precinct_idx, group_idx, county_idx, spans


def _is_mark_active(raw: str) -> bool:
    if not raw:
        return False
    val = _unquote_cell(raw) if raw[0] == "=" else raw.strip()
    if not val or val == "0":
        return False
    if val == "1":
        return True
    try:
        return int(val) > 0
    except ValueError:
        return val.lower() in {"true", "yes", "x", "marked"}


def _cell_present(raw: str) -> bool:
    if not raw:
        return False
    if raw[0] == "=":
        return bool(_unquote_cell(raw))
    return bool(raw.strip())


def _accumulate_dominion_csv_stream(
    text_stream: io.TextIOBase,
    *,
    default_county: str,
    accumulators: dict[tuple[str, str, str, str], list[int]],
    contest_vote_for: dict[str, int],
    separable_contests: set[tuple[str, str]] | None = None,
) -> int:
    """Stream one Dominion CSV file line-by-line into `(county, precinct, contest, mode)` counts."""
    reader = csv.reader(text_stream)
    r0 = next(reader, None)
    r1 = next(reader, None)
    r2 = next(reader, None)
    r3 = next(reader, None)
    if r0 is None or r1 is None or r2 is None or r3 is None:
        raise ValueError("Truncated Georgia Dominion CVR CSV (fewer than 4 header rows).")

    precinct_idx, group_idx, county_idx, spans = _parse_dominion_4row_header(r0, r1, r2, r3)
    header_separable: set[str] = set()
    for sp in spans:
        contest_vote_for[sp.name] = sp.vote_for
        if separable_contests is not None and sp.overvote_col is not None:
            header_separable.add(sp.name)

    rows_read = 0
    for row in reader:
        if not row or len(row) <= max(precinct_idx, group_idx):
            continue
        rows_read += 1
        precinct = _unquote_cell(row[precinct_idx]) or "UNASSIGNED"
        ballot_type = normalize_ga_ballot_type(row[group_idx])
        county = (
            infer_ga_county_name("", explicit_county=_unquote_cell(row[county_idx]))
            if county_idx is not None and county_idx < len(row) and row[county_idx].strip()
            else default_county
        )
        row_len = len(row)

        for sp in spans:
            if not sp.indices:
                continue
            first_idx = sp.indices[0]
            if first_idx >= row_len:
                continue
            # Fast-skip contests absent from this voter's ballot style
            if not _cell_present(row[first_idx]) and not any(
                i < row_len and _cell_present(row[i]) for i in sp.indices[1:]
            ):
                if not (
                    (
                        sp.overvote_col is not None
                        and sp.overvote_col < row_len
                        and _cell_present(row[sp.overvote_col])
                    )
                    or (
                        sp.undervote_col is not None
                        and sp.undervote_col < row_len
                        and _cell_present(row[sp.undervote_col])
                    )
                ):
                    continue

            marks = 0
            explicit_over = False
            explicit_under = False
            for idx in sp.indices:
                if idx >= row_len:
                    continue
                cell = row[idx]
                if not cell or cell == "0":
                    continue
                if cell == "1":
                    marks += 1
                    continue
                low = _unquote_cell(cell).lower()
                if low in {"overvote", "*"}:
                    explicit_over = True
                elif low == "undervote":
                    explicit_under = True
                elif _is_mark_active(cell):
                    marks += 1

            if sp.overvote_col is not None and sp.overvote_col < row_len:
                if _is_mark_active(row[sp.overvote_col]):
                    explicit_over = True
            if sp.undervote_col is not None and sp.undervote_col < row_len:
                if _is_mark_active(row[sp.undervote_col]):
                    explicit_under = True

            key = (county, precinct, sp.name, ballot_type)
            bucket = accumulators.get(key)
            if bucket is None:
                # [ballots_cast, valid_ballots, undervotes, overvotes, residual_votes]
                bucket = [0, 0, 0, 0, 0]
                accumulators[key] = bucket

            if separable_contests is not None and sp.name in header_separable:
                separable_contests.add((county, sp.name))
            bucket[0] += 1
            if explicit_over or marks > sp.vote_for:
                bucket[3] += 1
                bucket[4] += 1
                if separable_contests is not None:
                    separable_contests.add((county, sp.name))
            elif explicit_under or marks == 0:
                bucket[2] += 1
                bucket[4] += 1
            else:
                bucket[1] += 1

    return rows_read


def parse_ga_cvr_zip(
    zip_path: Path,
    *,
    year: int,
    county_name: str | None = None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Stream-parse one Georgia Dominion county (or nested statewide) CVR ZIP archive."""
    src = Path(zip_path)
    if not src.is_file():
        raise FileNotFoundError(f"Missing GA CVR ZIP: {src}")

    accumulators: dict[tuple[str, str, str, str], list[int]] = {}
    contest_vote_for: dict[str, int] = {}
    separable_contests: set[tuple[str, str]] = set()
    csv_members_read = 0
    rows_scanned = 0

    def _walk_zip(zf: zipfile.ZipFile, outer_county_hint: str) -> None:
        nonlocal csv_members_read, rows_scanned
        for member in sorted(zf.namelist()):
            if member.endswith("/") or Path(member).name.startswith("."):
                continue
            low = member.lower()
            if low.endswith(".zip"):
                inner_hint = infer_ga_county_name(member, explicit_county=county_name)
                if inner_hint == "UNKNOWN":
                    inner_hint = outer_county_hint
                with zf.open(member, "r") as inner_fh:
                    # Stream inner ZIP one at a time via BytesIO (only one inner county in RAM)
                    with zipfile.ZipFile(io.BytesIO(inner_fh.read()), "r") as inner_zf:
                        _walk_zip(inner_zf, inner_hint)
            elif low.endswith(".csv"):
                member_county = infer_ga_county_name(member, explicit_county=county_name)
                if member_county == "UNKNOWN":
                    member_county = outer_county_hint
                with zf.open(member, "r") as bin_fh:
                    with io.TextIOWrapper(
                        bin_fh, encoding="utf-8-sig", errors="replace", newline=""
                    ) as txt_fh:
                        rows_scanned += _accumulate_dominion_csv_stream(
                            txt_fh,
                            default_county=member_county,
                            accumulators=accumulators,
                            contest_vote_for=contest_vote_for,
                            separable_contests=separable_contests,
                        )
                        csv_members_read += 1

    outer_hint = infer_ga_county_name(src.name, explicit_county=county_name)
    with zipfile.ZipFile(src, "r") as zf:
        _walk_zip(zf, outer_hint)

    if csv_members_read == 0:
        raise ValueError(f"No Dominion CVR CSV members found inside GA ZIP: {src}")

    df = _accumulators_to_dataframe(
        accumulators,
        contest_vote_for=contest_vote_for,
        year=year,
        county_lookup=county_lookup or {},
        separable_contests=separable_contests,
    )
    return df, {
        "csv_members_read": csv_members_read,
        "rows_scanned": rows_scanned,
        "output_rows": len(df),
    }


def _accumulators_to_dataframe(
    accumulators: Mapping[tuple[str, str, str, str], Sequence[int]],
    *,
    contest_vote_for: Mapping[str, int],
    year: int,
    county_lookup: Mapping[tuple[str, str], str],
    separable_contests: set[tuple[str, str]] | None = None,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for (county, precinct, contest, ballot_type), counts in sorted(accumulators.items()):
        ballots_cast, valid_ballots, undervotes, overvotes = (
            int(counts[0]),
            int(counts[1]),
            int(counts[2]),
            int(counts[3]),
        )
        residual = int(counts[4]) if len(counts) >= 5 else (undervotes + overvotes)
        is_separable = separable_contests is None or (county, contest) in separable_contests
        out_under: int | None = undervotes if is_separable else None
        out_over: int | None = overvotes if is_separable else None
        out_under_rate: float | None = (
            (undervotes / ballots_cast) if (is_separable and ballots_cast > 0) else None
        )
        out_over_rate: float | None = (
            (overvotes / ballots_cast) if (is_separable and ballots_cast > 0) else None
        )
        norm_county = normalize_county_name(county, state_abbr="GA")
        fips = county_lookup.get(("GA", norm_county))
        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "GA",
                "county_fips_2022": fips,
                "county_name": county,
                "precinct_name": precinct,
                "contest_name": contest,
                "ballot_type": ballot_type,
                "vote_for": int(contest_vote_for.get(contest, 1)),
                "ballots_cast": ballots_cast,
                "valid_ballots": valid_ballots,
                "undervotes": out_under,
                "overvotes": out_over,
                "residual_votes": residual,
                "undervote_rate": out_under_rate,
                "overvote_rate": out_over_rate,
                "residual_vote_rate": (residual / ballots_cast) if ballots_cast > 0 else None,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), GA_CVR_SCHEMA)


def _stream_download_ga_zip_fail_closed_cf(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    timeout: float = 180.0,
) -> tuple[Path, str]:
    """Download one GA ZIP if permitted, failing closed immediately on Cloudflare 403/WAF."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    hasher = sha256()
    logger.info(f"Attempting GA CVR download {url} -> {target}")
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            cf_mitigated = str(resp.headers.get("cf-mitigated", "")).strip()
            if resp.status_code == 403 or cf_mitigated:
                raise PermissionError(
                    f"Georgia CVR endpoint {url} returned HTTP {resp.status_code} "
                    f"(Cloudflare WAF challenge; cf-mitigated={cf_mitigated!r}). "
                    "Never bypass CF 403: stage browser-harvested per-county ZIPs locally "
                    "and pass `local_paths=[...]`."
                )
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for GA CVR ZIP {resp.url}, got HTTP {resp.status_code}."
                )
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                first = True
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    if first:
                        low_head = chunk[:512].lower()
                        if any(m in low_head for m in _CF_CHALLENGE_MARKERS):
                            raise PermissionError(
                                f"Rejected Cloudflare/HTML challenge payload from {url}. "
                                "Stage browser-harvested local county ZIPs via `local_paths`."
                            )
                        if not chunk.startswith(_ZIP_MAGIC):
                            raise ValueError(
                                f"Expected ZIP magic PK\\x03\\x04 for {url}, got {chunk[:24]!r}."
                            )
                        first = False
                    tmp_file.write(chunk)
                    hasher.update(chunk)
        assert tmp_path is not None
        if tmp_path.stat().st_size == 0:
            raise ValueError(f"Empty 0-byte payload from {url}.")
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, hasher.hexdigest()
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def stream_ga_cvr(
    *,
    year: int = 2024,
    local_paths: Sequence[Path] | None = None,
    urls: Sequence[str] | None = None,
    data_dir: Path | None = None,
    bridge_df: pd.DataFrame | None = None,
    shred_local_raw: bool = False,
    shred_downloaded_raw: bool = True,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 180.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Stream-aggregate Georgia per-county Dominion CVR ZIPs into Tier C Parquet + receipt.

    - In ``offline=True`` mode with no ``local_paths``, verifies and returns the existing
      receipt-backed Parquet via :func:`companions.common.verify_parquet_receipt` (zero HTTP).
    - When ``local_paths`` is provided (e.g., browser-harvested county ZIPs or a directory of
      ZIPs), streams one ZIP at a time with zero HTTP requests (retaining local ZIPs by default
      when ``shred_local_raw=False``, and never deleting caller files outside managed ``raw_dir``).
    - When pre-staged ZIPs exist under managed ``raw_dir`` (no ``local_paths``/``urls``), retains
      them by default unless ``shred_local_raw=True``.
    - When ``urls`` is provided (and ``offline=False``), streams one ZIP at a time, fails closed
      immediately on Cloudflare ``403`` (never bypasses WAF), and shreds transient downloads when
      ``shred_downloaded_raw=True``.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / GA_CVR_PARQUET_NAME

    # Resolve any directory entries in local_paths into sorted .zip files
    resolved_local: list[Path] = []
    if local_paths:
        for lp in local_paths:
            p = Path(lp)
            if p.is_dir():
                resolved_local.extend(sorted(p.glob("*.zip")))
            elif p.is_file():
                resolved_local.append(p)
            else:
                raise FileNotFoundError(f"Missing local GA CVR path: {p}")

    if offline and not resolved_local:
        verify_parquet_receipt(out_pq)
        return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)

    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)
    county_lookup = load_eavs_county_lookup(data_dir, bridge_df=bridge_df)

    accumulators: dict[tuple[str, str, str, str], list[int]] = {}
    contest_vote_for: dict[str, int] = {}
    separable_contests: set[tuple[str, str]] = set()
    non_separable_contests: set[tuple[str, str]] = set()
    raw_sha_map: dict[str, str] = {}
    source_urls: list[str] = []
    stats = {"archives_processed": 0, "csv_members_read": 0, "rows_scanned": 0}
    managed_to_shred: list[Path] = []

    def _merge_zip(zpath: Path, src_label: str, sha_hex: str) -> None:
        raw_sha_map[zpath.name] = sha_hex
        source_urls.append(src_label)
        df_part, part_stats = parse_ga_cvr_zip(
            zpath,
            year=year,
            county_lookup=county_lookup,
        )
        stats["archives_processed"] += 1
        stats["csv_members_read"] += part_stats["csv_members_read"]
        stats["rows_scanned"] += part_stats["rows_scanned"]
        for row in df_part.itertuples(index=False):
            county_s = str(row.county_name)
            contest_s = str(row.contest_name)
            key = (
                county_s,
                str(row.precinct_name),
                contest_s,
                str(row.ballot_type),
            )
            contest_vote_for[contest_s] = int(row.vote_for)
            bucket = accumulators.get(key)
            if bucket is None:
                # [ballots_cast, valid_ballots, undervotes, overvotes, residual_votes]
                bucket = [0, 0, 0, 0, 0]
                accumulators[key] = bucket
            bucket[0] += int(row.ballots_cast)
            bucket[1] += int(row.valid_ballots)
            bucket[4] += int(row.residual_votes)
            if pd.notna(row.undervotes) and pd.notna(row.overvotes):
                bucket[2] += int(row.undervotes)
                bucket[3] += int(row.overvotes)
                separable_contests.add((county_s, contest_s))
            else:
                non_separable_contests.add((county_s, contest_s))

    if resolved_local:
        for zpath in resolved_local:
            _merge_zip(zpath, f"local://{zpath.name}", file_sha256(zpath))
            # Only shred if the file lives inside managed raw_dir and shred_local_raw=True
            if shred_local_raw and zpath.resolve().is_relative_to(paths.raw_dir.resolve()):
                managed_to_shred.append(zpath)
    else:
        if not urls:
            # Check if operator pre-staged browser-harvested ZIPs inside managed raw_dir
            staged = sorted(paths.raw_dir.glob("*.zip")) if paths.raw_dir.is_dir() else []
            if not staged:
                raise FileNotFoundError(
                    f"No local Georgia CVR ZIPs found under {paths.raw_dir} and no URLs supplied. "
                    f"Because {GA_CVR_PORTAL_URL} is gated by Cloudflare 403, stage "
                    "browser-harvested county ZIPs locally and pass `local_paths`."
                )
            for zpath in staged:
                _merge_zip(zpath, f"local://{zpath.name}", file_sha256(zpath))
                if shred_local_raw and zpath.resolve().is_relative_to(paths.raw_dir.resolve()):
                    managed_to_shred.append(zpath)
        else:
            with build_http_client(transport=transport) as client:
                client.headers["User-Agent"] = DEFAULT_USER_AGENT
                for idx, url in enumerate(urls):
                    zip_dest = paths.raw_dir / f"ga_{year}_cvr_{idx:03d}.zip"
                    try:
                        downloaded, raw_sha = _stream_download_ga_zip_fail_closed_cf(
                            url,
                            zip_dest,
                            client=client,
                            timeout=timeout,
                        )
                        _merge_zip(downloaded, url, raw_sha)
                        if shred_downloaded_raw and len(urls) > 1:
                            safe_shred_raw_file(downloaded, allowed_root=paths.raw_dir)
                        elif shred_downloaded_raw:
                            managed_to_shred.append(downloaded)
                    except BaseException:
                        if shred_downloaded_raw:
                            safe_shred_raw_file(zip_dest, allowed_root=paths.raw_dir)
                        raise

    effective_separable = separable_contests - non_separable_contests
    df = _accumulators_to_dataframe(
        accumulators,
        contest_vote_for=contest_vote_for,
        year=year,
        county_lookup=county_lookup,
        separable_contests=effective_separable,
    )
    target, rec = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta={
            "year": int(year),
            "shred_local_raw": bool(shred_local_raw),
            "shred_downloaded_raw": bool(shred_downloaded_raw),
            **stats,
        },
    )
    verify_parquet_receipt(target)
    for path in managed_to_shred:
        safe_shred_raw_file(path, allowed_root=paths.raw_dir)
    logger.success(f"Saved {len(df):,} GA CVR county/precinct/contest rows to {target}.")
    return df, target, rec


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-aggregate Georgia per-county Dominion CVR ZIPs into Tier C Parquet."
    )
    parser.add_argument("--year", type=int, default=2024, help="Election year (default: 2024).")
    parser.add_argument(
        "--local-paths",
        nargs="+",
        type=Path,
        default=None,
        help="Browser-harvested local GA county CVR ZIP files or directory.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional root data directory override.",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient downloaded ZIPs instead of shredding after receipt verification.",
    )
    parser.add_argument(
        "--shred-local-raw",
        action="store_true",
        help="Also shred pre-staged local ZIPs inside managed raw_dir after receipt verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify and reuse receipt-backed Parquet with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    stream_ga_cvr(
        year=args.year,
        local_paths=args.local_paths,
        data_dir=args.data_dir,
        shred_local_raw=args.shred_local_raw,
        shred_downloaded_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "CANONICAL_GA_BALLOT_TYPES",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "GA_CVR_PARQUET_NAME",
    "GA_CVR_PORTAL_URL",
    "GA_CVR_SCHEMA",
    "infer_ga_county_name",
    "normalize_ga_ballot_type",
    "normalize_ga_contest_name",
    "parse_ga_cvr_zip",
    "stream_ga_cvr",
]

if __name__ == "__main__":
    main()
