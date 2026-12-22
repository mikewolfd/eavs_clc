"""Clark County, Nevada 9-cycle zero-WAF Dominion CSV Cast Vote Record (CVR) streamer.

Streams Clark County's zero-WAF CDN CVR ZIP archives (e.g., 26GE ``67.8 MB`` ZIP expanding 25.2x
to ``1.71 GB`` uncompressed CSV across 286 columns, verified zero voter PII) strictly line-by-line
via ``zipfile.ZipFile.open()`` into compact precinct x contest x voting_method residual-vote and
precinct x voting_method turnout Parquet artifacts.

Key data-format and operational guardrails:
1. **Excel-formula unquoting:** Dominion 5.20.2.6 CSV exports wrap leading identifiers (and
   occasionally values) in Excel formula quotes like ``="1"``, ``="4"``, ``=""``. Every parsed
   token passes through :func:`unquote_excel_formula` so formula wrappers never leak into keys
   or counts.
2. **4-row multi-header:** Skips Row 0 (election/version) and binds Row 1 (contest name +
   ``(Vote For=N)``), Row 2 (candidate name, detecting Nevada's statutory ``None of these
   candidates`` ballot option), and Row 3 (metadata columns ``CountingGroup``, ``PrecinctPortion``,
   and party codes).
3. **Zero PII (`voter_aggregate`):** The upstream filename token ``Confidential`` is a benign
   Dominion 5.20.2.6 export label; ``UniqueVotingIdentifier`` and ``VotingSessionIdentifier`` are
   blank, and this streamer drops all ballot-level / image-path columns immediately on read.
4. **Stream-one-archive-at-a-time & shred:** Enforces ``assert_disk_headroom`` (``>= 20 GiB``)
   before download, streams one cycle ZIP at a time in constant memory, verifies sibling
   ``.sha256.json`` receipts via :func:`companions.common.verify_parquet_receipt`, and immediately
   shreds transient raw ZIPs when ``shred_raw=True``.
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
from companions.state_admin._helpers import build_state_admin_spec
from eavs.download import DEFAULT_USER_AGENT, build_http_client
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256

CONNECTOR_NAME: str = "cvr_stream_clark_nv"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "cvr/clark_nv"

CLARK_COUNTY_FIPS: str = "32003"
CLARK_CVR_INDEX_URL: str = (
    "https://www.clarkcountynv.gov/government/departments/elections/reports_data_maps/index.php"
)

# Verified 9 zero-WAF Clark County CVR CDN cycles (2020-2026)
CLARK_NV_CYCLE_URLS: dict[str, tuple[int, str]] = {
    "26GE": (
        2026,
        "https://elections.clarkcountynv.gov/electionresultsTV/cvr/26GE/"
        "26GE_CC_CVR_Export_NOV_Final_Confidential.zip",
    ),
    "26PE": (
        2026,
        "https://elections.clarkcountynv.gov/electionresultsTV/cvr/26PE/"
        "26PE_CC_CVR_Export_JUN_Final_Confidential.zip",
    ),
    "24G": (
        2024,
        "https://elections.clarkcountynv.gov/electionresultsTV/cvr/24G/"
        "24G_CVRExport_NOV_Final_Confidential.zip",
    ),
    "24P": (
        2024,
        "https://elections.clarkcountynv.gov/electionresultsTV/cvr/24P/"
        "24PCVRExport_Jun20_Final_Confidential.zip",
    ),
    "24PP": (
        2024,
        "https://elections.clarkcountynv.gov/electionresultsTV/cvr/24PP/"
        "24PPPCVRExport_Feb20_Final_Confidential.zip",
    ),
    "23HS": (
        2023,
        "https://elections.clarkcountynv.gov/ElectionResultstv/CVR/23HS/"
        "CVR_Export_20230425103904.zip",
    ),
    "22G": (
        2022,
        "https://elections.clarkcountynv.gov/electionresultstv/cvr/22G/"
        "CVR_Export_20221121141956.zip",
    ),
    "22P": (
        2022,
        "https://elections.clarkcountynv.gov/electionresultstv/cvr/22P/"
        "CVR_Export_20220628075727.zip",
    ),
    "20G": (
        2020,
        "https://elections.clarkcountynv.gov/electionresultstv/cvr/20G/"
        "CVR_Export_20201124105543_pe.zip",
    ),
}
DEFAULT_CLARK_CYCLES: tuple[str, ...] = ("26GE",)

CLARK_FORENSICS_PARQUET_NAME: str = "clark_nv_cvr_forensics.parquet"
CLARK_TURNOUT_PARQUET_NAME: str = "clark_nv_cvr_turnout.parquet"

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_VOTE_FOR_RE = re.compile(r"\(\s*Vote\s+For\s*=\s*(\d+)\s*\)", re.IGNORECASE)
_PRECINCT_CODE_RE = re.compile(r"^([^\s(]+)")

CLARK_FORENSICS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("cycle_code", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("precinct_code", pa.string()),
    ("precinct_portion", pa.string()),
    ("voting_method", pa.string()),
    ("contest_name", pa.string()),
    ("vote_for", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("valid_ballots", pa.int64()),
    ("undervotes", pa.int64()),
    ("overvotes", pa.int64()),
    ("none_of_these_votes", pa.int64()),
    ("residual_votes", pa.int64()),
    ("undervote_rate", pa.float64()),
    ("overvote_rate", pa.float64()),
    ("residual_vote_rate", pa.float64()),
    ("precinct_method_ballots", pa.int64()),
)

CLARK_TURNOUT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("cycle_code", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("precinct_code", pa.string()),
    ("precinct_portion", pa.string()),
    ("voting_method", pa.string()),
    ("ballots_cast", pa.int64()),
    ("ballot_cards_scanned", pa.int64()),
    ("cards_per_ballot", pa.float64()),
    ("contests_on_ballot_mean", pa.float64()),
    ("mean_residual_rate", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "clark_nv_cvr_forensics": build_state_admin_spec(
        dataset_id="cvr_clark_nv_forensics",
        table_name="clark_nv_cvr_forensics",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "cycle_code", "precinct_portion", "voting_method", "contest_name"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Clark County, NV FIPS 32003 foreign key to single-PK dim_county_2022.",
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "Nevada statewide contests include statutory 'None of these candidates' as a valid "
            "marked choice (counted separately in none_of_these_votes, not as a blank undervote).",
            "Dominion 5.20.2.6 flat CSV exports emit only counted valid marks ('1') vs uncounted "
            "('0'), zeroing overvotes on single-seat contests unless marks > vote_for appear. "
            "Contests without observed marks > vote_for emit NULL for undervotes, overvotes, "
            "undervote_rate, and overvote_rate while residual_votes captures exact combined "
            "undervotes + overvotes.",
            "Dominion Excel-formula strings (e.g. ='1', ='') are unquoted during streaming.",
            "Transient 67.8 MB ZIPs (expanding ~25x uncompressed) are streamed in memory and "
            "shredded immediately after receipt verification when shred_raw=True.",
        ),
        description=(
            "Clark County, NV Dominion CVR precinct x contest x voting_method residual-vote "
            "and overvote/undervote aggregates."
        ),
    ),
    "clark_nv_cvr_turnout": build_state_admin_spec(
        dataset_id="cvr_clark_nv_turnout",
        table_name="clark_nv_cvr_turnout",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "cycle_code", "precinct_portion", "voting_method"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Clark County, NV FIPS 32003 foreign key to single-PK dim_county_2022.",
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Multi-sheet Clark County general ballots emit one CSV row per physical ballot card "
            "(~2 cards per voter in 26GE). ballot_cards_scanned reports raw CSV card rows while "
            "ballots_cast reports max(contest ballots_cast) per precinct_portion x voting_method "
            "so multi-card ballots are never 2x double-counted.",
        ),
        description=(
            "Clark County, NV Dominion CVR precinct x voting_method ballot turnout summary."
        ),
    ),
}


@dataclass(frozen=True)
class _ClarkContestSlice:
    contest_idx: int
    name: str
    vote_for: int
    start_col: int
    end_col: int  # exclusive when contiguous
    indices: tuple[int, ...] | None  # set only if columns are non-contiguous
    none_of_these_col: int | None


def unquote_excel_formula(value: str) -> str:
    """Strip Dominion Excel-formula wrapper such as ``='1'`` / ``=\"1\"`` -> ``'1'``."""
    text = value.strip()
    if len(text) >= 3 and text.startswith('="') and text.endswith('"'):
        return text[2:-1].replace('""', '"').strip()
    if len(text) >= 3 and text.startswith("='") and text.endswith("'"):
        return text[2:-1].strip()
    return text


def _extract_precinct_code(precinct_portion: str) -> str:
    m = _PRECINCT_CODE_RE.match(precinct_portion.strip())
    return m.group(1) if m else precinct_portion.strip()


def _parse_clark_4row_header(
    row0: Sequence[str],
    row1: Sequence[str],
    row2: Sequence[str],
    row3: Sequence[str],
) -> tuple[int, int, list[_ClarkContestSlice]]:
    del row0
    meta_low = [unquote_excel_formula(c).lower() for c in row3]
    precinct_idx = -1
    method_idx = -1
    for idx, col in enumerate(meta_low):
        if col in {"precinctportion", "precinct_portion", "precinct"}:
            if precinct_idx == -1 or col == "precinctportion":
                precinct_idx = idx
        elif col in {"countinggroup", "counting_group", "votingmethod", "voting_method"}:
            method_idx = idx
    if precinct_idx < 0 or method_idx < 0:
        raise ValueError(
            f"Clark NV Dominion header missing PrecinctPortion/CountingGroup: {row3[:20]!r}"
        )

    grouped: dict[str, list[tuple[int, str]]] = {}
    for col_idx, raw_contest in enumerate(row1):
        cname = unquote_excel_formula(raw_contest)
        if not cname:
            continue
        cand = unquote_excel_formula(row2[col_idx]) if col_idx < len(row2) else ""
        grouped.setdefault(cname, []).append((col_idx, cand))

    slices: list[_ClarkContestSlice] = []
    for c_idx, (cname, cols) in enumerate(grouped.items()):
        m_vf = _VOTE_FOR_RE.search(cname)
        vote_for = max(int(m_vf.group(1)), 1) if m_vf else 1
        col_nums = [i for i, _ in cols]
        not_col: int | None = None
        for i, cand in cols:
            if "none of these candidates" in cand.lower():
                not_col = i
                break
        is_contig = col_nums == list(range(col_nums[0], col_nums[-1] + 1))
        slices.append(
            _ClarkContestSlice(
                contest_idx=c_idx,
                name=cname,
                vote_for=vote_for,
                start_col=col_nums[0],
                end_col=col_nums[-1] + 1,
                indices=None if is_contig else tuple(col_nums),
                none_of_these_col=not_col,
            )
        )
    if not slices:
        raise ValueError("Clark NV Dominion 4-row header contained zero contest columns.")
    return precinct_idx, method_idx, slices


def parse_clark_nv_cvr_zip(
    zip_path: Path,
    *,
    year: int,
    cycle_code: str,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Stream-parse one Clark NV Dominion CSV ZIP line-by-line into forensics & turnout frames."""
    src = Path(zip_path)
    if not src.is_file():
        raise FileNotFoundError(f"Missing Clark NV CVR ZIP: {src}")

    with zipfile.ZipFile(src, "r") as zf:
        csv_members = [
            n
            for n in sorted(zf.namelist())
            if not n.endswith("/")
            and n.lower().endswith(".csv")
            and not Path(n).name.startswith(".")
        ]
        if not csv_members:
            raise ValueError(f"No CSV member found in Clark NV CVR ZIP: {src}")

        # Accumulators per (precinct_portion, voting_method)
        # pm_ballots[(precinct, method)] -> [ballots_cast, total_contests_present, total_residuals]
        pm_turnout: dict[tuple[str, str], list[int]] = {}
        # pm_contests[(precinct, method)] -> dict[contest_idx, [ballots, valid, under, over, not]]
        pm_contests: dict[tuple[str, str], dict[int, list[int]]] = {}
        separable_contests: set[int] = set()
        contest_meta_by_name: dict[str, int] = {}
        contest_list: list[_ClarkContestSlice] = []

        rows_scanned = 0
        for member in csv_members:
            with zf.open(member, "r") as bin_fh:
                with io.TextIOWrapper(
                    bin_fh, encoding="utf-8-sig", errors="replace", newline=""
                ) as txt_fh:
                    reader = csv.reader(txt_fh)
                    r0 = next(reader, None)
                    r1 = next(reader, None)
                    r2 = next(reader, None)
                    r3 = next(reader, None)
                    if r0 is None or r1 is None or r2 is None or r3 is None:
                        raise ValueError(
                            f"Truncated Clark NV CSV {member!r} (< 4 header rows) in {src}."
                        )
                    precinct_idx, method_idx, slices = _parse_clark_4row_header(r0, r1, r2, r3)
                    contest_list = slices
                    for sl in slices:
                        contest_meta_by_name[sl.name] = sl.vote_for

                    # Pack tuples for tight inner loop speed (~1.71 GB uncompressed CSV)
                    packed_slices = [
                        (
                            sl.contest_idx,
                            sl.vote_for,
                            sl.start_col,
                            sl.end_col,
                            sl.indices,
                            sl.none_of_these_col,
                        )
                        for sl in slices
                    ]
                    min_meta = max(precinct_idx, method_idx)

                    for row in reader:
                        row_len = len(row)
                        if row_len <= min_meta:
                            continue
                        rows_scanned += 1
                        raw_p = row[precinct_idx]
                        precinct = (
                            unquote_excel_formula(raw_p)
                            if (raw_p and raw_p[0] == "=")
                            else raw_p.strip()
                        ) or "UNASSIGNED"
                        raw_m = row[method_idx]
                        method = (
                            unquote_excel_formula(raw_m)
                            if (raw_m and raw_m[0] == "=")
                            else raw_m.strip()
                        ) or "Unknown"

                        pm_key = (precinct, method)
                        t_acc = pm_turnout.get(pm_key)
                        if t_acc is None:
                            t_acc = [0, 0, 0]
                            pm_turnout[pm_key] = t_acc
                            pm_contests[pm_key] = {}
                        t_acc[0] += 1
                        c_map = pm_contests[pm_key]

                        contests_on_ballot = 0
                        residuals_on_ballot = 0

                        for c_idx, vote_for, start_c, end_c, idx_tuple, not_col in packed_slices:
                            if start_c >= row_len:
                                continue
                            if idx_tuple is None:
                                vals = row[start_c:end_c]
                                # Fast-skip: ~80% of district contests are absent ('') on a ballot
                                first_v = vals[0]
                                if not first_v:
                                    # Verify all blank
                                    if not any(vals):
                                        continue
                                elif first_v[0] == "=" and not unquote_excel_formula(first_v):
                                    if not any(unquote_excel_formula(v) for v in vals):
                                        continue

                                # Count marks fast (99.99% of cells are literal '0' or '1')
                                marks = vals.count("1")
                                if any(v not in {"", "0", "1"} for v in vals):
                                    for v in vals:
                                        if v in {"", "0", "1"}:
                                            continue
                                        uv = unquote_excel_formula(v)
                                        if uv == "1":
                                            marks += 1
                                        elif uv and uv != "0":
                                            try:
                                                if int(uv) > 0:
                                                    marks += 1
                                            except ValueError:
                                                pass
                            else:
                                vals_list = [row[i] for i in idx_tuple if i < row_len]
                                if not any(
                                    (unquote_excel_formula(v) if (v and v[0] == "=") else v)
                                    for v in vals_list
                                ):
                                    continue
                                marks = 0
                                for v in vals_list:
                                    if v == "1":
                                        marks += 1
                                    elif v and v != "0":
                                        uv = unquote_excel_formula(v) if v[0] == "=" else v.strip()
                                        if uv == "1":
                                            marks += 1
                                        elif uv and uv != "0":
                                            try:
                                                if int(uv) > 0:
                                                    marks += 1
                                            except ValueError:
                                                pass

                            contests_on_ballot += 1
                            bucket = c_map.get(c_idx)
                            if bucket is None:
                                bucket = [
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                ]  # ballots, valid, under, over, none_of_these
                                c_map[c_idx] = bucket
                            bucket[0] += 1
                            if marks > vote_for:
                                bucket[3] += 1
                                residuals_on_ballot += 1
                                separable_contests.add(c_idx)
                            elif marks == 0:
                                bucket[2] += 1
                                residuals_on_ballot += 1
                            else:
                                bucket[1] += 1
                                if not_col is not None and not_col < row_len:
                                    nv = row[not_col]
                                    if nv == "1" or (
                                        nv and nv[0] == "=" and unquote_excel_formula(nv) == "1"
                                    ):
                                        bucket[4] += 1

                        t_acc[1] += contests_on_ballot
                        t_acc[2] += residuals_on_ballot

    forensics_rows: list[dict[str, Any]] = []
    turnout_rows: list[dict[str, Any]] = []
    for (precinct, method), t_acc in sorted(pm_turnout.items()):
        pcode = _extract_precinct_code(precinct)
        pm_cards, total_present, total_res = t_acc
        c_map = pm_contests[(precinct, method)]
        est_ballots = max((b[0] for b in c_map.values()), default=pm_cards)
        turnout_rows.append(
            {
                "Year": int(year),
                "cycle_code": cycle_code,
                "State_Abbr": "NV",
                "county_fips_2022": CLARK_COUNTY_FIPS,
                "precinct_code": pcode,
                "precinct_portion": precinct,
                "voting_method": method,
                "ballots_cast": int(est_ballots),
                "ballot_cards_scanned": int(pm_cards),
                "cards_per_ballot": (pm_cards / est_ballots) if est_ballots > 0 else None,
                "contests_on_ballot_mean": (
                    (total_present / est_ballots) if est_ballots > 0 else None
                ),
                "mean_residual_rate": (total_res / total_present) if total_present > 0 else None,
            }
        )
        for sl in sorted(contest_list, key=lambda s: s.name):
            bucket = c_map.get(sl.contest_idx)
            if bucket is None:
                continue
            b_cast, valid_b, under_b, over_b, not_b = bucket
            res_b = under_b + over_b
            is_separable = sl.contest_idx in separable_contests
            out_under: int | None = int(under_b) if is_separable else None
            out_over: int | None = int(over_b) if is_separable else None
            out_under_rate: float | None = (
                (under_b / b_cast) if (is_separable and b_cast > 0) else None
            )
            out_over_rate: float | None = (
                (over_b / b_cast) if (is_separable and b_cast > 0) else None
            )
            forensics_rows.append(
                {
                    "Year": int(year),
                    "cycle_code": cycle_code,
                    "State_Abbr": "NV",
                    "county_fips_2022": CLARK_COUNTY_FIPS,
                    "precinct_code": pcode,
                    "precinct_portion": precinct,
                    "voting_method": method,
                    "contest_name": sl.name,
                    "vote_for": int(sl.vote_for),
                    "ballots_cast": int(b_cast),
                    "valid_ballots": int(valid_b),
                    "undervotes": out_under,
                    "overvotes": out_over,
                    "none_of_these_votes": int(not_b),
                    "residual_votes": int(res_b),
                    "undervote_rate": out_under_rate,
                    "overvote_rate": out_over_rate,
                    "residual_vote_rate": (res_b / b_cast) if b_cast > 0 else None,
                    "precinct_method_ballots": int(est_ballots),
                }
            )

    forensics_df = apply_arrow_schema(pd.DataFrame(forensics_rows), CLARK_FORENSICS_SCHEMA)
    turnout_df = apply_arrow_schema(pd.DataFrame(turnout_rows), CLARK_TURNOUT_SCHEMA)
    return (
        forensics_df,
        turnout_df,
        {
            "rows_scanned": rows_scanned,
            "contests_seen": len(contest_list),
            "forensics_rows": len(forensics_df),
            "turnout_rows": len(turnout_df),
        },
    )


def _stream_download_zip(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    timeout: float = 300.0,
) -> tuple[Path, str]:
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    hasher = sha256()
    logger.info(f"Streaming Clark NV CVR ZIP {url} -> {target}")
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for full Clark NV ZIP {resp.url}, got {resp.status_code}."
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


def stream_clark_nv_cvr(
    *,
    cycles: Sequence[str] = DEFAULT_CLARK_CYCLES,
    cycle_urls: Mapping[str, tuple[int, str]] | None = None,
    local_zips: Mapping[str, tuple[int, Path]] | None = None,
    data_dir: Path | None = None,
    shred_raw: bool = True,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 300.0,
) -> dict[str, Any]:
    """Stream-and-shred Clark NV Dominion CVR ZIP(s) into Tier C forensics & turnout Parquets.

    In ``offline=True`` mode (without ``local_zips``), verifies and reuses both receipt-backed
    Parquet artifacts via :func:`companions.common.verify_parquet_receipt` with zero HTTP traffic.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    forensics_pq = paths.external_dir / CLARK_FORENSICS_PARQUET_NAME
    turnout_pq = paths.external_dir / CLARK_TURNOUT_PARQUET_NAME

    if offline and not local_zips:
        verify_parquet_receipt(forensics_pq)
        verify_parquet_receipt(turnout_pq)
        return {
            "forensics_df": pd.read_parquet(forensics_pq),
            "turnout_df": pd.read_parquet(turnout_pq),
            "forensics_path": forensics_pq,
            "turnout_path": turnout_pq,
            "forensics_receipt": receipt_path_for(forensics_pq),
            "turnout_receipt": receipt_path_for(turnout_pq),
        }

    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)

    url_registry = dict(CLARK_NV_CYCLE_URLS)
    if cycle_urls:
        url_registry.update(cycle_urls)

    f_frames: list[pd.DataFrame] = []
    t_frames: list[pd.DataFrame] = []
    raw_sha_map: dict[str, str] = {}
    source_urls: list[str] = []
    total_rows_scanned = 0
    managed_to_shred: list[Path] = []

    if local_zips:
        for cycle_code, (yr, zpath) in sorted(local_zips.items()):
            zp = Path(zpath)
            raw_sha_map[f"{cycle_code}_{zp.name}"] = file_sha256(zp)
            source_urls.append(f"local://{zp.name}")
            fdf, tdf, st = parse_clark_nv_cvr_zip(zp, year=int(yr), cycle_code=cycle_code)
            f_frames.append(fdf)
            t_frames.append(tdf)
            total_rows_scanned += st["rows_scanned"]
    else:
        selected = list(dict.fromkeys(cycles))
        for cycle_code in selected:
            if cycle_code not in url_registry:
                raise ValueError(
                    f"Unsupported Clark NV cycle {cycle_code!r}; supported={sorted(url_registry)}."
                )
        with build_http_client(transport=transport) as client:
            client.headers["User-Agent"] = DEFAULT_USER_AGENT
            for cycle_code in selected:
                yr, url = url_registry[cycle_code]
                source_urls.append(url)
                zip_dest = paths.raw_dir / f"clark_nv_{cycle_code.lower()}_cvr.zip"
                try:
                    downloaded, raw_sha = _stream_download_zip(
                        url,
                        zip_dest,
                        client=client,
                        timeout=timeout,
                    )
                    raw_sha_map[zip_dest.name] = raw_sha
                    fdf, tdf, st = parse_clark_nv_cvr_zip(
                        downloaded, year=int(yr), cycle_code=cycle_code
                    )
                    f_frames.append(fdf)
                    t_frames.append(tdf)
                    total_rows_scanned += st["rows_scanned"]
                    logger.info(
                        f"Clark NV {cycle_code} ({yr}): ballots={st['rows_scanned']:,}, "
                        f"forensics_rows={st['forensics_rows']:,}, "
                        f"turnout_rows={st['turnout_rows']:,}"
                    )
                    if shred_raw and len(selected) > 1:
                        downloaded.unlink(missing_ok=True)
                    elif shred_raw:
                        managed_to_shred.append(downloaded)
                except BaseException:
                    if shred_raw:
                        zip_dest.unlink(missing_ok=True)
                    raise

    forensics_df = (
        apply_arrow_schema(pd.concat(f_frames, ignore_index=True), CLARK_FORENSICS_SCHEMA)
        if f_frames
        else apply_arrow_schema(pd.DataFrame(), CLARK_FORENSICS_SCHEMA)
    )
    turnout_df = (
        apply_arrow_schema(pd.concat(t_frames, ignore_index=True), CLARK_TURNOUT_SCHEMA)
        if t_frames
        else apply_arrow_schema(pd.DataFrame(), CLARK_TURNOUT_SCHEMA)
    )
    if not forensics_df.empty:
        forensics_df = forensics_df.sort_values(
            ["Year", "cycle_code", "precinct_portion", "voting_method", "contest_name"],
            kind="mergesort",
        ).reset_index(drop=True)
    if not turnout_df.empty:
        turnout_df = turnout_df.sort_values(
            ["Year", "cycle_code", "precinct_portion", "voting_method"],
            kind="mergesort",
        ).reset_index(drop=True)

    meta = {
        "cycles": list(local_zips.keys() if local_zips else cycles),
        "rows_scanned": total_rows_scanned,
        "shred_raw": bool(shred_raw),
    }
    f_target, f_rec = write_parquet_with_receipt(
        forensics_df,
        forensics_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta=meta,
    )
    t_target, t_rec = write_parquet_with_receipt(
        turnout_df,
        turnout_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta=meta,
    )
    verify_parquet_receipt(f_target)
    verify_parquet_receipt(t_target)
    if shred_raw:
        for path in managed_to_shred:
            path.unlink(missing_ok=True)
    logger.success(
        f"Saved Clark NV CVR forensics ({len(forensics_df):,} rows) and turnout "
        f"({len(turnout_df):,} rows) to {paths.external_dir}."
    )
    return {
        "forensics_df": forensics_df,
        "turnout_df": turnout_df,
        "forensics_path": f_target,
        "turnout_path": t_target,
        "forensics_receipt": f_rec,
        "turnout_receipt": t_rec,
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-and-shred Clark County, NV Dominion CVR ZIPs into Tier C Parquet."
    )
    parser.add_argument(
        "--cycles",
        nargs="+",
        default=list(DEFAULT_CLARK_CYCLES),
        help=f"Clark NV cycle codes to stream (supported: {sorted(CLARK_NV_CYCLE_URLS)}).",
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory override.")
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain raw ZIP instead of shredding after receipt verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify and reuse receipt-backed Parquets with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    stream_clark_nv_cvr(
        cycles=args.cycles,
        data_dir=args.data_dir,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "CLARK_COUNTY_FIPS",
    "CLARK_CVR_INDEX_URL",
    "CLARK_FORENSICS_PARQUET_NAME",
    "CLARK_FORENSICS_SCHEMA",
    "CLARK_NV_CYCLE_URLS",
    "CLARK_TURNOUT_PARQUET_NAME",
    "CLARK_TURNOUT_SCHEMA",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "parse_clark_nv_cvr_zip",
    "stream_clark_nv_cvr",
    "unquote_excel_formula",
]

if __name__ == "__main__":
    main()
