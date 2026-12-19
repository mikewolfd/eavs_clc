"""Alaska Division of Elections Tier C RCV Cast Vote Record (CVR) stream-and-shred connector.

Streams official multi-JSON Dominion 5.17.18.1 RCV CVR archives (`2024G`/`2026G`, ~1,959 JSON
files inside one ZIP, zero voter PII) member-by-member via ``httpx`` + ``zipfile.ZipFile.open()``
into compact precinct/district x contest x ballot_type residual-vote and RCV-exhaustion Parquet.

Operational & methodological guardrails:
1. **TLS compatibility:** Uses ``httpx`` (never bare stdlib ``urllib``) because Alaska's
   GlobalSign R46 certificate chain fails bare ``.venv`` ``urllib`` verification.
2. **Tier C isolation & disk headroom:** Writes exclusively under
   ``paths_for(data_dir, tier="C", subdir="cvr/ak")`` and enforces
   ``assert_disk_headroom(..., min_free_gib=20.0)`` BEFORE downloading any ZIP.
3. **Stream-one-archive-at-a-time & shred:** Processes one cycle ZIP at a time, writes atomic
   ZSTD-3 Parquet + ``.sha256.json`` receipt recording ``raw_sha256``, verifies the receipt via
   :func:`companions.common.verify_parquet_receipt`, and immediately shreds transient raw ZIPs
   when ``shred_raw=True``.
4. **Zero PII (`voter_aggregate`):** Never retains ``VotingSessionIdentifier``,
   ``UniqueVotingIdentifier``, ``ImageMask``, or individual ballot records.
5. **Exact Alaska RCV IRV exhaustion:** Implements Alaska 15 AAC 15.350 ranking rules (single
   skipped rank advances; two consecutive skipped ranks or an overvoted rank stops advancement)
   using compact preference-profile counters so exact round-by-round exhaustion uses minimal RAM.
6. **Coverage caveat:** Alaska optical-scan CVR exports exclude ~131 rural hand-count precincts;
   EAVS reports Alaska as one statewide row (``0200000000``).
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import json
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
from companions.odcs import DatasetSpec
from companions.state_admin._helpers import build_state_admin_spec
from eavs.download import DEFAULT_USER_AGENT, build_http_client
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256

CONNECTOR_NAME: str = "cvr_stream_ak"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "cvr/ak"

AK_CVR_URLS: dict[int, str] = {
    2026: "https://www.elections.alaska.gov/enr/26GENR/results/CVR_Export.zip",
    2024: "https://www.elections.alaska.gov/results/24GENR/CVR_Export_20241130154411.zip",
}
DEFAULT_AK_YEARS: tuple[int, ...] = (2026,)
AK_CVR_PARQUET_NAME: str = "ak_cvr_rcv_summary.parquet"

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_OVERVOTE_SENTINEL: str = "__OVERVOTE__"
_AK_PRECINCT_CODE_RE = re.compile(r"\b(\d{2})-(\d{3})\b")
_CVR_SHARD_RE = re.compile(r"(?:^|/)CvrExport_\d+\.json$", re.IGNORECASE)

AK_CVR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("district_code", pa.string()),
    ("precinct_code", pa.string()),
    ("precinct_name", pa.string()),
    ("ballot_type", pa.string()),
    ("contest_id", pa.int64()),
    ("contest_name", pa.string()),
    ("is_rcv", pa.bool_()),
    ("num_ranks", pa.int64()),
    ("vote_for", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("valid_round1_ballots", pa.int64()),
    ("undervotes", pa.int64()),
    ("overvotes", pa.int64()),
    ("residual_votes", pa.int64()),
    ("undervote_rate", pa.float64()),
    ("overvote_rate", pa.float64()),
    ("residual_vote_rate", pa.float64()),
    ("rcv_rounds", pa.int64()),
    ("rcv_single_rank_ballots", pa.int64()),
    ("rcv_exhausted_ballots", pa.int64()),
    ("rcv_exhaustion_rate", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ak_cvr_rcv_summary": build_state_admin_spec(
        dataset_id="cvr_ak_rcv_summary",
        table_name="ak_cvr_rcv_summary",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "precinct_code", "ballot_type", "contest_id"),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "Alaska optical-scan CVR ZIPs exclude ~131 rural hand-count precincts.",
            "EAVS reports Alaska as one statewide jurisdiction (0200000000); precinct_code "
            "joins to Alaska Enterprise GIS precinct boundaries via NN-NNN prefix.",
            "RCV exhaustion follows Alaska 15 AAC 15.350 (single skipped rank advances; "
            "two consecutive skipped ranks or an overvoted rank stops advancement).",
            "Transient CVR ZIP blobs are shredded after receipt verification when shred_raw=True.",
        ),
        description=(
            "Alaska Dominion multi-JSON RCV Cast Vote Record precinct/district x contest x "
            "ballot_type residual-vote and IRV exhaustion aggregates."
        ),
    ),
}


@dataclass(frozen=True)
class _ContestMeta:
    contest_id: int
    name: str
    district_id: int | None
    vote_for: int
    num_ranks: int


@dataclass
class _GroupCounts:
    ballots_cast: int = 0
    valid_round1_ballots: int = 0
    undervotes: int = 0
    overvotes: int = 0
    rcv_single_rank_ballots: int = 0


def _load_manifest_list(
    zf: zipfile.ZipFile, member_by_base: Mapping[str, str], name: str
) -> list[dict[str, Any]]:
    member = member_by_base.get(name.lower())
    if member is None:
        return []
    with zf.open(member, "r") as fh:
        payload = json.load(fh)
    items = payload.get("List", []) if isinstance(payload, dict) else []
    return [item for item in items if isinstance(item, dict)]


def _extract_precinct_identity(
    portion_id: int,
    portion_map: Mapping[int, dict[str, Any]],
    precinct_map: Mapping[int, dict[str, Any]],
    portion_to_district: Mapping[int, str],
) -> tuple[str, str, str]:
    """Return `(district_code, precinct_code, precinct_name)` for one Dominion PrecinctPortionId."""
    portion = portion_map.get(portion_id, {})
    desc = str(portion.get("Description") or "").strip()
    if not desc and "PrecinctId" in portion:
        prec = precinct_map.get(int(portion["PrecinctId"]), {})
        desc = str(prec.get("Description") or "").strip()
    if not desc:
        desc = f"PrecinctPortion-{portion_id}"

    match = _AK_PRECINCT_CODE_RE.search(desc)
    if match:
        hd = match.group(1)
        pcode = f"{hd}-{match.group(2)}"
        return f"HD-{hd}", pcode, desc

    dist = portion_to_district.get(portion_id, "UNASSIGNED")
    ext = str(portion.get("ExternalId") or "").strip()
    pcode = ext if ext else str(portion_id)
    return dist, pcode, desc


def _extract_rcv_sequence(
    marks: Sequence[Mapping[str, Any]],
    *,
    num_ranks: int,
    raw_overvotes: int,
) -> tuple[int | str, ...]:
    """Extract canonical Alaska RCV preference tuple under 15 AAC 15.350 rules."""
    by_rank: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
    for mark in marks:
        rank_raw = mark.get("Rank")
        try:
            rank = int(rank_raw) if rank_raw is not None else 1
        except (TypeError, ValueError):
            rank = 1
        if 1 <= rank <= num_ranks:
            by_rank[rank].append(mark)

    if not by_rank:
        if raw_overvotes > 0:
            return (_OVERVOTE_SENTINEL,)
        return ()

    seq: list[int | str] = []
    seen_cands: set[int] = set()
    consecutive_skips = 0

    for rank in range(1, num_ranks + 1):
        rank_marks = by_rank.get(rank)
        if not rank_marks:
            consecutive_skips += 1
            if consecutive_skips >= 2:
                break
            continue

        vote_cands: list[int] = []
        non_ambig_cands: list[int] = []
        for m in rank_marks:
            cid_raw = m.get("CandidateId")
            if cid_raw is None:
                continue
            cid = int(cid_raw)
            if m.get("IsVote") is True:
                vote_cands.append(cid)
            if not m.get("IsAmbiguous", False):
                non_ambig_cands.append(cid)

        uniq_votes = list(dict.fromkeys(vote_cands))
        uniq_non_ambig = list(dict.fromkeys(non_ambig_cands))

        if len(uniq_votes) > 1 or (
            not uniq_votes and len(uniq_non_ambig) > 1 and raw_overvotes > 0
        ):
            seq.append(_OVERVOTE_SENTINEL)
            break

        if len(uniq_votes) == 1:
            consecutive_skips = 0
            cid = uniq_votes[0]
            if cid not in seen_cands:
                seen_cands.add(cid)
                seq.append(cid)
        else:
            # Ambiguous / non-vote mark treated as skipped rank unless raw_overvotes flagged it
            consecutive_skips += 1
            if consecutive_skips >= 2:
                break

    if not seq and raw_overvotes > 0:
        return (_OVERVOTE_SENTINEL,)
    return tuple(seq)


def _tabulate_irv_final_active(
    profiles: Counter[tuple[int | str, ...]],
) -> tuple[frozenset[int], int]:
    """Run deterministic Instant Runoff Voting rounds; return `(final_active_cands, rounds)`."""
    active: set[int] = set()
    for seq in profiles:
        for item in seq:
            if isinstance(item, int):
                active.add(item)
    if not active:
        return frozenset(), 0

    rounds = 0
    while True:
        rounds += 1
        tallies: dict[int, int] = {cid: 0 for cid in active}
        continuing = 0
        for seq, count in profiles.items():
            for item in seq:
                if item == _OVERVOTE_SENTINEL:
                    break
                if isinstance(item, int) and item in active:
                    tallies[item] += count
                    continuing += count
                    break

        if continuing == 0 or len(active) <= 1:
            return frozenset(active), rounds

        top_votes = max(tallies.values())
        if top_votes * 2 > continuing:
            return frozenset(active), rounds

        # Eliminate lowest-vote active candidate (deterministic tie-break by candidate ID)
        min_votes = min(tallies.values())
        elim_cid = min(cid for cid, v in tallies.items() if v == min_votes)
        active.remove(elim_cid)
        if len(active) <= 1:
            return frozenset(active), rounds + 1


def _is_exhausted_in_final_round(
    seq: tuple[int | str, ...],
    final_active: frozenset[int],
) -> bool:
    """Return True if a valid Round-1 ballot has no continuing candidate in `final_active`."""
    for item in seq:
        if item == _OVERVOTE_SENTINEL:
            return True
        if isinstance(item, int) and item in final_active:
            return False
    return True


def _select_active_ballot_version(session: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """Return authoritative adjudicated `Modified` (if IsCurrent) else `Original` ballot card."""
    modified = session.get("Modified")
    original = session.get("Original")
    if isinstance(modified, Mapping) and modified.get("IsCurrent") is True:
        return modified
    if isinstance(original, Mapping) and original.get("IsCurrent", True) is True:
        return original
    if isinstance(modified, Mapping):
        return modified
    if isinstance(original, Mapping):
        return original
    return None


def parse_ak_cvr_zip(zip_path: Path, *, year: int) -> tuple[pd.DataFrame, dict[str, int]]:
    """Stream-parse one Alaska Dominion multi-JSON CVR ZIP into precinct x contest aggregates."""
    src = Path(zip_path)
    if not src.is_file():
        raise FileNotFoundError(f"Missing AK CVR ZIP: {src}")

    with zipfile.ZipFile(src, "r") as zf:
        member_names = [n for n in sorted(zf.namelist()) if not n.endswith("/")]
        member_by_base = {Path(n).name.lower(): n for n in member_names}

        contests: dict[int, _ContestMeta] = {}
        for item in _load_manifest_list(zf, member_by_base, "ContestManifest.json"):
            cid = int(item["Id"])
            contests[cid] = _ContestMeta(
                contest_id=cid,
                name=str(item.get("Description") or f"Contest {cid}").strip(),
                district_id=int(item["DistrictId"]) if item.get("DistrictId") is not None else None,
                vote_for=max(int(item.get("VoteFor") or 1), 1),
                num_ranks=max(int(item.get("NumOfRanks") or 1), 1),
            )

        counting_groups: dict[int, str] = {
            int(item["Id"]): str(item.get("Description") or f"Group {item['Id']}").strip()
            for item in _load_manifest_list(zf, member_by_base, "CountingGroupManifest.json")
            if "Id" in item
        }
        portion_map: dict[int, dict[str, Any]] = {
            int(item["Id"]): item
            for item in _load_manifest_list(zf, member_by_base, "PrecinctPortionManifest.json")
            if "Id" in item
        }
        precinct_map: dict[int, dict[str, Any]] = {
            int(item["Id"]): item
            for item in _load_manifest_list(zf, member_by_base, "PrecinctManifest.json")
            if "Id" in item
        }
        district_map: dict[int, str] = {
            int(item["Id"]): str(item.get("Description") or f"District {item['Id']}").strip()
            for item in _load_manifest_list(zf, member_by_base, "DistrictManifest.json")
            if "Id" in item
        }
        portion_to_district: dict[int, str] = {}
        for item in _load_manifest_list(zf, member_by_base, "DistrictPrecinctPortionManifest.json"):
            pid_raw = item.get("PrecinctPortionId")
            did_raw = item.get("DistrictId")
            if pid_raw is None or did_raw is None:
                continue
            pid = int(pid_raw)
            dname = district_map.get(int(did_raw), str(did_raw))
            if pid not in portion_to_district or "house" in dname.lower():
                portion_to_district[pid] = dname

        cvr_shards = [n for n in member_names if _CVR_SHARD_RE.search(n)]
        if not cvr_shards:
            raise ValueError(f"No CvrExport_*.json shard members found inside AK CVR ZIP: {src}")

        portion_identity_cache: dict[int, tuple[str, str, str]] = {}
        precinct_meta: dict[str, tuple[str, str]] = {}
        group_counts: dict[tuple[str, str, int], _GroupCounts] = {}
        group_profiles: dict[tuple[str, str, int], Counter[tuple[int | str, ...]]] = defaultdict(
            Counter
        )
        contest_profiles: dict[int, Counter[tuple[int | str, ...]]] = defaultdict(Counter)

        shards_read = 0
        sessions_scanned = 0

        for shard_name in cvr_shards:
            with zf.open(shard_name, "r") as fh:
                payload = json.load(fh)
            shards_read += 1
            sessions = payload.get("Sessions", []) if isinstance(payload, dict) else []
            for session in sessions:
                if not isinstance(session, Mapping):
                    continue
                sessions_scanned += 1
                version = _select_active_ballot_version(session)
                if version is None:
                    continue

                pid = int(version.get("PrecinctPortionId") or 0)
                if pid not in portion_identity_cache:
                    portion_identity_cache[pid] = _extract_precinct_identity(
                        pid, portion_map, precinct_map, portion_to_district
                    )
                dist_code, pcode, pname = portion_identity_cache[pid]
                if pcode not in precinct_meta:
                    precinct_meta[pcode] = (dist_code, pname)

                cg_id = int(session.get("CountingGroupId") or 0)
                ballot_type = counting_groups.get(cg_id, f"Group-{cg_id}")

                for card in version.get("Cards", ()):
                    if not isinstance(card, Mapping):
                        continue
                    for contest in card.get("Contests", ()):
                        if not isinstance(contest, Mapping) or "Id" not in contest:
                            continue
                        cid = int(contest["Id"])
                        cmeta = contests.get(cid)
                        if cmeta is None:
                            cmeta = _ContestMeta(
                                contest_id=cid,
                                name=f"Contest {cid}",
                                district_id=None,
                                vote_for=1,
                                num_ranks=1,
                            )
                            contests[cid] = cmeta

                        gkey = (pcode, ballot_type, cid)
                        acc = group_counts.get(gkey)
                        if acc is None:
                            acc = _GroupCounts()
                            group_counts[gkey] = acc
                        acc.ballots_cast += 1

                        marks = contest.get("Marks") or ()
                        raw_under = int(contest.get("Undervotes") or 0)
                        raw_over = int(contest.get("Overvotes") or 0)

                        if cmeta.num_ranks > 1:
                            seq = _extract_rcv_sequence(
                                marks,
                                num_ranks=cmeta.num_ranks,
                                raw_overvotes=raw_over,
                            )
                            if not seq:
                                acc.undervotes += 1
                            elif seq[0] == _OVERVOTE_SENTINEL:
                                acc.overvotes += 1
                            else:
                                acc.valid_round1_ballots += 1
                                valid_cands = [x for x in seq if isinstance(x, int)]
                                if len(valid_cands) == 1:
                                    acc.rcv_single_rank_ballots += 1
                                group_profiles[gkey][seq] += 1
                                contest_profiles[cid][seq] += 1
                        else:
                            valid_marks = [
                                m
                                for m in marks
                                if isinstance(m, Mapping) and m.get("IsVote") is True
                            ]
                            if raw_over > 0 or len(valid_marks) > cmeta.vote_for:
                                acc.overvotes += 1
                            elif len(valid_marks) == 0 or (
                                raw_under >= cmeta.vote_for and not valid_marks
                            ):
                                acc.undervotes += 1
                            else:
                                acc.valid_round1_ballots += 1

    # Tabulate exact IRV final active candidates per RCV contest
    contest_irv: dict[int, tuple[frozenset[int], int]] = {}
    for cid, prof in contest_profiles.items():
        contest_irv[cid] = _tabulate_irv_final_active(prof)

    rows: list[dict[str, Any]] = []
    for (pcode, ballot_type, cid), acc in sorted(group_counts.items()):
        cmeta = contests[cid]
        dist_code, pname = precinct_meta[pcode]
        is_rcv = cmeta.num_ranks > 1
        residual = acc.undervotes + acc.overvotes
        denom = acc.ballots_cast

        rcv_rounds = 0
        exhausted = 0
        exhaust_rate: float | None = None
        if is_rcv:
            final_active, rcv_rounds = contest_irv.get(cid, (frozenset(), 0))
            if rcv_rounds > 1 and acc.valid_round1_ballots > 0:
                for seq, cnt in group_profiles[(pcode, ballot_type, cid)].items():
                    if _is_exhausted_in_final_round(seq, final_active):
                        exhausted += cnt
            if acc.valid_round1_ballots > 0:
                exhaust_rate = exhausted / acc.valid_round1_ballots

        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "AK",
                "district_code": dist_code,
                "precinct_code": pcode,
                "precinct_name": pname,
                "ballot_type": ballot_type,
                "contest_id": int(cid),
                "contest_name": cmeta.name,
                "is_rcv": bool(is_rcv),
                "num_ranks": int(cmeta.num_ranks),
                "vote_for": int(cmeta.vote_for),
                "ballots_cast": int(denom),
                "valid_round1_ballots": int(acc.valid_round1_ballots),
                "undervotes": int(acc.undervotes),
                "overvotes": int(acc.overvotes),
                "residual_votes": int(residual),
                "undervote_rate": (acc.undervotes / denom) if denom > 0 else None,
                "overvote_rate": (acc.overvotes / denom) if denom > 0 else None,
                "residual_vote_rate": (residual / denom) if denom > 0 else None,
                "rcv_rounds": int(rcv_rounds),
                "rcv_single_rank_ballots": int(acc.rcv_single_rank_ballots),
                "rcv_exhausted_ballots": int(exhausted),
                "rcv_exhaustion_rate": exhaust_rate,
            }
        )

    df = apply_arrow_schema(pd.DataFrame(rows), AK_CVR_SCHEMA)
    stats = {
        "shards_read": shards_read,
        "sessions_scanned": sessions_scanned,
        "contests_seen": len(contests),
        "output_rows": len(df),
    }
    return df, stats


def _stream_download_zip(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    timeout: float = 180.0,
) -> tuple[Path, str]:
    """Stream-download a ZIP archive via httpx with ZIP magic check and atomic replace."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    hasher = sha256()
    logger.info(f"Streaming AK CVR ZIP {url} -> {target}")
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for full AK CVR ZIP {resp.url}, "
                    f"got HTTP {resp.status_code}."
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


def stream_ak_cvr(
    *,
    years: Sequence[int] = DEFAULT_AK_YEARS,
    urls: Mapping[int, str] | None = None,
    local_zips: Mapping[int, Path] | None = None,
    data_dir: Path | None = None,
    shred_raw: bool = True,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 180.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Stream-and-shred Alaska multi-JSON RCV CVR ZIP(s) into Tier C Parquet + receipt.

    In ``offline=True`` mode (without ``local_zips``), verifies and reuses the receipt-backed
    Parquet artifact via :func:`companions.common.verify_parquet_receipt` with zero HTTP traffic.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / AK_CVR_PARQUET_NAME

    if offline and not local_zips:
        verify_parquet_receipt(out_pq)
        return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)

    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)

    url_map = dict(AK_CVR_URLS)
    if urls:
        url_map.update({int(k): str(v) for k, v in urls.items()})

    frames: list[pd.DataFrame] = []
    raw_sha_map: dict[str, str] = {}
    source_urls: list[str] = []
    agg_stats: dict[str, int] = {"shards_read": 0, "sessions_scanned": 0}
    managed_to_shred: list[Path] = []

    if local_zips:
        for yr, zpath in sorted((int(k), Path(v)) for k, v in local_zips.items()):
            raw_sha_map[f"ak_{yr}_{zpath.name}"] = file_sha256(zpath)
            source_urls.append(f"local://{zpath.name}")
            df_yr, st = parse_ak_cvr_zip(zpath, year=yr)
            frames.append(df_yr)
            agg_stats["shards_read"] += st["shards_read"]
            agg_stats["sessions_scanned"] += st["sessions_scanned"]
    else:
        target_years = sorted({int(y) for y in years})
        for yr in target_years:
            if yr not in url_map:
                raise ValueError(
                    f"No AK CVR URL configured for year {yr}; available={sorted(url_map)}."
                )
        with build_http_client(transport=transport) as client:
            client.headers["User-Agent"] = DEFAULT_USER_AGENT
            for yr in target_years:
                url = url_map[yr]
                source_urls.append(url)
                zip_dest = paths.raw_dir / f"ak_{yr}_cvr_export.zip"
                try:
                    downloaded, raw_sha = _stream_download_zip(
                        url,
                        zip_dest,
                        client=client,
                        timeout=timeout,
                    )
                    raw_sha_map[f"ak_{yr}_cvr_export.zip"] = raw_sha
                    df_yr, st = parse_ak_cvr_zip(downloaded, year=yr)
                    frames.append(df_yr)
                    agg_stats["shards_read"] += st["shards_read"]
                    agg_stats["sessions_scanned"] += st["sessions_scanned"]
                    logger.info(
                        f"AK CVR {yr}: shards={st['shards_read']:,}, "
                        f"sessions={st['sessions_scanned']:,}, rows={st['output_rows']:,}"
                    )
                    # Shred immediately between archives if multi-year; final archive shredded
                    # right after receipt verification below.
                    if shred_raw and len(target_years) > 1:
                        downloaded.unlink(missing_ok=True)
                    elif shred_raw:
                        managed_to_shred.append(downloaded)
                except BaseException:
                    if shred_raw:
                        zip_dest.unlink(missing_ok=True)
                    raise

    combined = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), AK_CVR_SCHEMA)
        if frames
        else apply_arrow_schema(pd.DataFrame(), AK_CVR_SCHEMA)
    )
    if not combined.empty:
        combined = combined.sort_values(
            ["Year", "precinct_code", "ballot_type", "contest_id"], kind="mergesort"
        ).reset_index(drop=True)

    target, rec = write_parquet_with_receipt(
        combined,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta={
            "shred_raw": bool(shred_raw),
            "years": sorted({int(y) for y in (local_zips.keys() if local_zips else years)}),
            **agg_stats,
        },
    )
    verify_parquet_receipt(target)
    if shred_raw:
        for path in managed_to_shred:
            path.unlink(missing_ok=True)
    logger.success(f"Saved {len(combined):,} AK CVR precinct/contest rows to {target}.")
    return combined, target, rec


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-and-shred Alaska multi-JSON RCV CVR ZIPs into Tier C Parquet."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        default=list(DEFAULT_AK_YEARS),
        help="Alaska general election years to stream (default: 2026).",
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
        help="Retain downloaded raw ZIP instead of shredding after receipt verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify and reuse receipt-backed Parquet with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    stream_ak_cvr(
        years=args.years,
        data_dir=args.data_dir,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "AK_CVR_PARQUET_NAME",
    "AK_CVR_SCHEMA",
    "AK_CVR_URLS",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "parse_ak_cvr_zip",
    "stream_ak_cvr",
]

if __name__ == "__main__":
    main()
