#!/usr/bin/env python3
"""Wave 1 2-Snapshot NC S3 Linkage & BISG/BIRDiE Disparity Oracle (Zero Raw Retention).

Streams a bounded 5-county stratified sample (~300k-500k voters covering urban/rural and
Hispanic/Black/White strata) across two live zero-WAF North Carolina SBE S3 snapshots inside an
ephemeral ``chmod 700`` temporary directory (never unpacking multiple statewide archives
concurrently; enforcing >= 25 GiB free disk headroom).

Benchmarks (holding out ``ncid`` as ground truth for fuzzy methods):
  (a) Exact ``(state_abbr, voter_hmac)`` linkage (keyed HMAC-SHA256).
  (b) Naive unadjusted Jaro-Winkler fuzzy linkage (Lam et al. 2026 baseline).
  (c) TF-adjusted Jaro-Winkler + forename-cluster + compound-surname fuzzy linkage
      calibrated strictly to False Match Rate ``FMR <= 1.0%``.
  (d) Blind Census-2010-surname BISG vs. BIRDiE-style EM removal-rate disparity calibration
      against true NC self-reported race removals.

Zero-overwrites and unlinks EVERY temporary raw NC file inside a ``finally:`` block before exit
and writes ONLY aggregate non-PII benchmark metrics to the output JSON receipt.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import hmac
import io
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import tempfile
import time
from typing import Any
import unicodedata
import zipfile

import httpx
import numpy as np
import pyarrow.parquet as pq

USER_AGENT: str = "eavs-clc-research/0.3 (+https://github.com/civictechdc/eavs_clc)"
NC_S3_BASE: str = "https://s3.amazonaws.com/dl.ncsbe.gov"
NC_T0_SNAPSHOT_KEY: str = "data/Snapshots/VR_Snapshot_20241105.zip"
NC_T0_DATE: str = "2024-11-05"
CENSUS_2010_SURNAMES_URL: str = "https://www2.census.gov/topics/genealogy/2010surnames/names.zip"

# 5 diverse NC counties (~445k total roll rows):
#   26 CUMBERLAND (urban/military, ~38% Black, ~6.8% Hispanic)
#   33 EDGECOMBE  (rural majority-Black, ~50% Black)
#   53 LEE        (highest Hispanic share in NC, ~9.8% Hispanic)
#   82 SAMPSON    (rural agricultural, ~8.5% Hispanic, ~25% Black)
#   95 WATAUGA    (rural Appalachian majority-White)
DEFAULT_SAMPLE_COUNTIES: dict[int, tuple[str, str]] = {
    26: ("37051", "CUMBERLAND"),
    33: ("37065", "EDGECOMBE"),
    53: ("37105", "LEE"),
    82: ("37163", "SAMPSON"),
    95: ("37189", "WATAUGA"),
}

MIN_FREE_DISK_GIB: float = 25.0
KILL_MAX_RACE_GAP_PP: float = 3.0
KILL_MAX_FMR_PCT: float = 1.0
KILL_MAX_BIRDIE_MAE_PP: float = 1.5

RACE_CATS: tuple[str, ...] = ("WHITE", "BLACK", "HISPANIC", "ASIAN", "OTHER_UNK")
EVAL_RACE_CATS: tuple[str, ...] = ("WHITE", "BLACK", "HISPANIC", "ASIAN")

# 2010 Census national race proportions used in Bayes denominator P_us(R=r).
US_2010_RACE_PRIORS: dict[str, float] = {
    "WHITE": 0.637,
    "BLACK": 0.122,
    "HISPANIC": 0.163,
    "ASIAN": 0.049,
    "OTHER_UNK": 0.029,
}

# Common U.S. & Hispanic forename nickname / orthographic equivalence clusters.
_FORENAME_CLUSTERS: dict[str, str] = {
    "BOB": "ROBERT",
    "BOBBY": "ROBERT",
    "ROB": "ROBERT",
    "ROBBIE": "ROBERT",
    "ROBERTO": "ROBERT",
    "BILL": "WILLIAM",
    "BILLY": "WILLIAM",
    "WILL": "WILLIAM",
    "WILLIE": "WILLIAM",
    "LIAM": "WILLIAM",
    "JIM": "JAMES",
    "JIMMY": "JAMES",
    "JAMIE": "JAMES",
    "MIKE": "MICHAEL",
    "MIKEY": "MICHAEL",
    "MIGUEL": "MICHAEL",
    "DAVE": "DAVID",
    "DAVY": "DAVID",
    "CHRIS": "CHRISTOPHER",
    "KRIS": "CHRISTOPHER",
    "MATT": "MATTHEW",
    "MATEO": "MATTHEW",
    "JOE": "JOSEPH",
    "JOEY": "JOSEPH",
    "JOSE": "JOSEPH",
    "TOM": "THOMAS",
    "TOMMY": "THOMAS",
    "TOMAS": "THOMAS",
    "DAN": "DANIEL",
    "DANNY": "DANIEL",
    "RICH": "RICHARD",
    "RICK": "RICHARD",
    "RICKY": "RICHARD",
    "DICK": "RICHARD",
    "RICARDO": "RICHARD",
    "CHUCK": "CHARLES",
    "CHARLIE": "CHARLES",
    "CARLOS": "CHARLES",
    "TONY": "ANTHONY",
    "ANTONIO": "ANTHONY",
    "STEVE": "STEVEN",
    "STEPHEN": "STEVEN",
    "STEVIE": "STEVEN",
    "ESTEBAN": "STEVEN",
    "ANDY": "ANDREW",
    "DREW": "ANDREW",
    "ANDRES": "ANDREW",
    "ALEX": "ALEXANDER",
    "ALEJANDRO": "ALEXANDER",
    "ALEXIS": "ALEXANDER",
    "NICK": "NICHOLAS",
    "NICOLAS": "NICHOLAS",
    "BEN": "BENJAMIN",
    "BENNY": "BENJAMIN",
    "SAM": "SAMUEL",
    "SAMMY": "SAMUEL",
    "JON": "JONATHAN",
    "JOHN": "JONATHAN",
    "JOHNNY": "JONATHAN",
    "JUAN": "JONATHAN",
    "ED": "EDWARD",
    "EDDIE": "EDWARD",
    "TED": "EDWARD",
    "EDUARDO": "EDWARD",
    "KEN": "KENNETH",
    "KENNY": "KENNETH",
    "GREG": "GREGORY",
    "JEFF": "JEFFREY",
    "GEOFF": "JEFFREY",
    "JOSH": "JOSHUA",
    "TIM": "TIMOTHY",
    "TIMMY": "TIMOTHY",
    "PAT": "PATRICK",
    "PATTY": "PATRICIA",
    "TRISH": "PATRICIA",
    "LIZ": "ELIZABETH",
    "BETH": "ELIZABETH",
    "BETTY": "ELIZABETH",
    "LISA": "ELIZABETH",
    "ELIZA": "ELIZABETH",
    "ISABEL": "ELIZABETH",
    "KATE": "KATHERINE",
    "KATIE": "KATHERINE",
    "KATHY": "KATHERINE",
    "CATHY": "KATHERINE",
    "CATHERINE": "KATHERINE",
    "KATHRYN": "KATHERINE",
    "JEN": "JENNIFER",
    "JENNY": "JENNIFER",
    "JESS": "JESSICA",
    "JESSIE": "JESSICA",
    "BECKY": "REBECCA",
    "BECCA": "REBECCA",
    "SUE": "SUSAN",
    "SUSIE": "SUSAN",
    "SUZANNE": "SUSAN",
    "MAGGIE": "MARGARET",
    "MEG": "MARGARET",
    "PEGGY": "MARGARET",
    "MARGARITA": "MARGARET",
    "MARY": "MARIA",
    "MARIE": "MARIA",
    "DEB": "DEBORAH",
    "DEBBIE": "DEBORAH",
    "DEBRA": "DEBORAH",
    "KIM": "KIMBERLY",
    "KIMBERLEY": "KIMBERLY",
    "STEPH": "STEPHANIE",
    "TIFF": "TIFFANY",
    "VICKY": "VICTORIA",
    "VICKI": "VICTORIA",
    "SANDY": "SANDRA",
    "CINDY": "CYNTHIA",
    "PAM": "PAMELA",
    "BARB": "BARBARA",
    "CHRIS_F": "CHRISTINA",
    "TINA": "CHRISTINA",
    "KRISTINA": "CHRISTINA",
    "CRISTINA": "CHRISTINA",
    "CHRISTINE": "CHRISTINA",
    "ANGIE": "ANGELA",
    "ANGELICA": "ANGELA",
    "MANDY": "AMANDA",
    "MEL": "MELISSA",
    "MISSY": "MELISSA",
    "VAL": "VALERIE",
    "GABBY": "GABRIELA",
    "GABRIELLE": "GABRIELA",
    "LUPE": "GUADALUPE",
    "PACO": "FRANCISCO",
    "FRANK": "FRANCISCO",
    "PEPE": "JOSEPH",
    "BETO": "ROBERT",
    "MEMO": "GUILLERMO",
    "CHUY": "JESUS",
    "MANNY": "MANUEL",
    "WILLY": "WILLIAM",
    "RAY": "RAYMOND",
    "RON": "RONALD",
    "RONNIE": "RONALD",
    "DON": "DONALD",
    "DONNIE": "DONALD",
    "LARRY": "LAWRENCE",
    "TERRY": "TERRENCE",
    "JERRY": "GERALD",
    "GERRY": "GERALD",
    "PHIL": "PHILIP",
    "PHILLIP": "PHILIP",
    "PETE": "PETER",
    "PEDRO": "PETER",
    "AL": "ALBERT",
    "ALBERTO": "ALBERT",
    "FRED": "FREDERICK",
    "FREDDY": "FREDERICK",
    "JACK": "JONATHAN",
    "HANK": "HENRY",
    "ENRIQUE": "HENRY",
    "HARRY": "HENRY",
    "ART": "ARTHUR",
    "ARTURO": "ARTHUR",
    "CAROLYN": "CAROL",
    "CAROLINE": "CAROL",
    "CAROLINA": "CAROL",
    "SHARON": "SHARON",
    "SHERRY": "SHARON",
    "TERESA": "THERESA",
    "TERRI": "THERESA",
    "TERRY_F": "THERESA",
    "ANNA": "ANA",
    "ANNE": "ANA",
    "ANN": "ANA",
    "HANNAH": "ANA",
    "SOFIA": "SOPHIA",
    "SARA": "SARAH",
}

_NON_ALNUM_SPACE_RE = re.compile(r"[^A-Z0-9\s]+")
_MULTI_SPACE_RE = re.compile(r"\s+")
_SUFFIX_TOKENS: frozenset[str] = frozenset({"JR", "SR", "II", "III", "IV", "V"})


@dataclass(slots=True)
class VoterRec:
    """Compact in-memory ephemeral voter record (never written to disk)."""

    ncid: str
    county_id: int
    status_cd: str
    last_raw: str
    first_raw: str
    mid_init: str
    last_norm: str
    first_norm: str
    last_tokens: tuple[str, ...]
    first_tokens: tuple[str, ...]
    first_cluster: str
    approx_birth_year: int
    sex: str
    zip5: str
    race_cat: str


def assert_disk_headroom(path: Path, *, min_free_gib: float = MIN_FREE_DISK_GIB) -> float:
    """Fail closed if free disk space drops below `min_free_gib`."""
    probe = Path(path).resolve()
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    free_gib = shutil.disk_usage(probe).free / (1024**3)
    if free_gib < min_free_gib:
        raise RuntimeError(
            f"Disk headroom floor breached at {probe}: {free_gib:.2f} GiB < {min_free_gib:.2f} GiB."
        )
    return free_gib


def secure_shred_file(path: Path, *, chunk_bytes: int = 8 * 1024 * 1024) -> None:
    """Overwrite file bytes with zeros, fsync, and unlink immediately."""
    target = Path(path)
    if not target.exists():
        return
    try:
        size = target.stat().st_size
        if size > 0 and target.is_file():
            zeros = b"\x00" * min(size, chunk_bytes)
            with target.open("r+b") as fh:
                remaining = size
                while remaining > 0:
                    step = min(remaining, len(zeros))
                    fh.write(zeros if step == len(zeros) else b"\x00" * step)
                    remaining -= step
                fh.flush()
                os.fsync(fh.fileno())
    finally:
        target.unlink(missing_ok=True)


def secure_shred_dir(directory: Path) -> None:
    """Zero-overwrite every file inside `directory` and remove the directory tree."""
    root = Path(directory)
    if not root.exists():
        return
    for item in sorted(root.rglob("*"), reverse=True):
        if item.is_file() or item.is_symlink():
            if item.is_symlink():
                item.unlink(missing_ok=True)
            else:
                secure_shred_file(item)
        elif item.is_dir():
            item.rmdir()
    if root.exists():
        root.rmdir()


def normalize_name_text(raw: str) -> str:
    """Strip diacritics, uppercase, convert hyphens/punctuation to space, collapse whitespace."""
    if not raw:
        return ""
    decomposed = unicodedata.normalize("NFKD", raw)
    ascii_only = decomposed.encode("ascii", "ignore").decode("ascii").upper()
    cleaned = _NON_ALNUM_SPACE_RE.sub(" ", ascii_only)
    return _MULTI_SPACE_RE.sub(" ", cleaned).strip()


def tokenize_name(norm: str) -> tuple[str, ...]:
    if not norm:
        return ()
    toks = [t for t in norm.split(" ") if t and t not in _SUFFIX_TOKENS]
    return tuple(toks) if toks else (norm.replace(" ", ""),)


def forename_cluster(first_tokens: tuple[str, ...]) -> str:
    if not first_tokens:
        return ""
    lead = first_tokens[0]
    if lead in _FORENAME_CLUSTERS:
        return _FORENAME_CLUSTERS[lead]
    # Also check second token if first is a common Hispanic compound prefix (MARIA/JOSE).
    if len(first_tokens) > 1 and lead in {"MARIA", "JOSE", "JUAN", "LUIS", "ANA"}:
        return f"{lead[:3]}_{first_tokens[1][:4]}"
    return lead[:5]


def map_nc_race(race_code: str, ethnic_code: str) -> str:
    eth = ethnic_code.strip().upper()
    rc = race_code.strip().upper()
    if eth == "HL":
        return "HISPANIC"
    if rc == "W":
        return "WHITE"
    if rc == "B":
        return "BLACK"
    if rc in {"A", "P"}:
        return "ASIAN"
    return "OTHER_UNK"


def jaro_winkler(s1: str, s2: str, *, p: float = 0.1) -> float:
    """Exact Jaro-Winkler similarity in [0.0, 1.0]."""
    if s1 == s2:
        return 1.0
    len1 = len(s1)
    len2 = len(s2)
    if len1 == 0 or len2 == 0:
        return 0.0
    match_dist = max(len1, len2) // 2 - 1
    if match_dist < 0:
        match_dist = 0

    s1_matches = [False] * len1
    s2_matches = [False] * len2
    matches = 0
    for i in range(len1):
        lo = max(0, i - match_dist)
        hi = min(i + match_dist + 1, len2)
        c1 = s1[i]
        for j in range(lo, hi):
            if not s2_matches[j] and c1 == s2[j]:
                s1_matches[i] = True
                s2_matches[j] = True
                matches += 1
                break
    if matches == 0:
        return 0.0

    transpositions = 0
    k = 0
    for i in range(len1):
        if s1_matches[i]:
            while not s2_matches[k]:
                k += 1
            if s1[i] != s2[k]:
                transpositions += 1
            k += 1

    m = float(matches)
    jaro = (m / len1 + m / len2 + (m - transpositions / 2.0) / m) / 3.0
    prefix = 0
    for i in range(min(4, len1, len2)):
        if s1[i] == s2[i]:
            prefix += 1
        else:
            break
    return jaro + prefix * p * (1.0 - jaro)


def compound_surname_sim(
    norm1: str,
    tok1: tuple[str, ...],
    norm2: str,
    tok2: tuple[str, ...],
) -> float:
    """Compound-surname-aware Jaro-Winkler handling dual Hispanic & hyphenated surnames."""
    if norm1 == norm2:
        return 1.0
    base = jaro_winkler(norm1, norm2)
    if len(tok1) == 1 and len(tok2) == 1:
        return base
    # Check exact or high-JW overlap on any surname token (e.g., GARCIA LOPEZ vs GARCIA).
    best_tok = 0.0
    for a in tok1:
        for b in tok2:
            if a == b:
                best_tok = 1.0
                break
            sim = jaro_winkler(a, b)
            if sim > best_tok:
                best_tok = sim
        if best_tok == 1.0:
            break
    # Slight discount (0.97) for partial token match vs full exact string match so full wins ties.
    return max(base, 0.97 * best_tok)


def forename_cluster_sim(
    norm1: str,
    tok1: tuple[str, ...],
    cl1: str,
    norm2: str,
    tok2: tuple[str, ...],
    cl2: str,
) -> float:
    """Forename-cluster + compound-first-name Jaro-Winkler comparator."""
    if norm1 == norm2:
        return 1.0
    if (
        cl1
        and cl1 == cl2
        and ((tok1 and tok1[0] in _FORENAME_CLUSTERS) or (tok2 and tok2[0] in _FORENAME_CLUSTERS))
    ):
        return 0.98
    base = jaro_winkler(norm1, norm2)
    if len(tok1) > 1 or len(tok2) > 1:
        best_tok = max(jaro_winkler(a, b) for a in tok1 for b in tok2)
        return max(base, 0.96 * best_tok)
    return base


def _download_to_file(client: httpx.Client, url: str, dest: Path) -> str:
    """Stream-download URL to a chmod 600 file in staging and return SHA-256."""
    h = hashlib.sha256()
    with client.stream("GET", url, timeout=300.0) as resp:
        resp.raise_for_status()
        with dest.open("wb") as fh:
            for chunk in resp.iter_bytes(chunk_size=1_048_576):
                fh.write(chunk)
                h.update(chunk)
    os.chmod(dest, 0o600)
    return h.hexdigest()


def _parse_int_or_default(val: str, default: int = -1) -> int:
    s = val.strip()
    if not s:
        return default
    try:
        return int(float(s))
    except ValueError:
        return default


def stream_nc_t0_snapshot(
    zip_path: Path,
    target_county_ids: set[int],
    *,
    snapshot_year: int = 2024,
) -> tuple[list[VoterRec], dict[str, int]]:
    """Stream UTF-16LE VR_Snapshot ZIP directly in memory, keeping only target counties."""
    records: list[VoterRec] = []
    stats = {
        "total_rows_scanned": 0,
        "target_county_rows_all_status": 0,
        "excluded_confidential_or_masked": 0,
        "kept_active_inactive": 0,
    }
    with zipfile.ZipFile(zip_path, "r") as zf:
        txt_members = [n for n in zf.namelist() if n.lower().endswith(".txt")]
        if not txt_members:
            raise ValueError(f"No .txt member found inside {zip_path.name}")
        member = txt_members[0]
        with zf.open(member, "r") as raw_fh:
            head = raw_fh.read(4)
        enc = "utf-16" if head.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
        with zf.open(member, "r") as raw_fh:
            text_fh = io.TextIOWrapper(raw_fh, encoding=enc, errors="replace", newline="")
            header_line = text_fh.readline()
            headers = [h.strip().strip('"').lower() for h in header_line.split("\t")]
            col_idx = {name: i for i, name in enumerate(headers)}
            idx_cid = col_idx["county_id"]
            idx_ncid = col_idx["ncid"]
            idx_stat = col_idx["status_cd"]
            idx_last = col_idx["last_name"]
            idx_first = col_idx["first_name"]
            idx_mid = col_idx.get("midl_name", col_idx.get("middle_name", -1))
            idx_age = col_idx.get("age", col_idx.get("age_at_year_end", -1))
            idx_byr = col_idx.get("birth_year", -1)
            idx_sex = col_idx.get("sex_code", col_idx.get("gender_code", -1))
            idx_zip = col_idx["zip_code"]
            idx_race = col_idx["race_code"]
            idx_eth = col_idx["ethnic_code"]
            idx_conf = col_idx.get("confidential_ind", -1)

            target_strs = {str(c) for c in target_county_ids}
            max_cid_split = idx_cid + 2
            max_needed_idx = max(
                i
                for i in (
                    idx_cid,
                    idx_ncid,
                    idx_stat,
                    idx_last,
                    idx_first,
                    idx_mid,
                    idx_age,
                    idx_byr,
                    idx_sex,
                    idx_zip,
                    idx_race,
                    idx_eth,
                    idx_conf,
                )
                if i >= 0
            )
            for line in text_fh:
                stats["total_rows_scanned"] += 1
                prefix_parts = line.split("\t", max_cid_split)
                if len(prefix_parts) <= idx_cid:
                    continue
                cid_raw = prefix_parts[idx_cid].strip().strip('"')
                if cid_raw not in target_strs:
                    continue
                parts = line.rstrip("\r\n").split("\t")
                if len(parts) <= max_needed_idx:
                    continue
                stats["target_county_rows_all_status"] += 1
                stat = parts[idx_stat].strip().strip('"').upper()
                if stat not in {"A", "I"}:
                    continue
                conf = parts[idx_conf].strip().strip('"').upper() if idx_conf >= 0 else ""
                last_r = parts[idx_last].strip().strip('"')
                first_r = parts[idx_first].strip().strip('"')
                if conf == "Y" or "#" in last_r or "#" in first_r:
                    stats["excluded_confidential_or_masked"] += 1
                    continue
                ncid = parts[idx_ncid].strip().strip('"').upper()
                if not ncid:
                    continue
                byr = _parse_int_or_default(parts[idx_byr].strip('"') if idx_byr >= 0 else "")
                if byr <= 1890:
                    age_v = _parse_int_or_default(parts[idx_age].strip('"') if idx_age >= 0 else "")
                    byr = (snapshot_year - age_v) if 17 <= age_v <= 120 else -1
                mid_r = parts[idx_mid].strip().strip('"') if idx_mid >= 0 else ""
                mid_init = normalize_name_text(mid_r)[:1]
                last_n = normalize_name_text(last_r)
                first_n = normalize_name_text(first_r)
                if not last_n or not first_n:
                    continue
                ltoks = tokenize_name(last_n)
                ftoks = tokenize_name(first_n)
                sex_v = parts[idx_sex].strip().strip('"').upper()[:1] if idx_sex >= 0 else "U"
                zip5 = re.sub(r"\D", "", parts[idx_zip])[:5]
                rcat = map_nc_race(parts[idx_race].strip('"'), parts[idx_eth].strip('"'))
                records.append(
                    VoterRec(
                        ncid=ncid,
                        county_id=int(cid_raw),
                        status_cd=stat,
                        last_raw=last_r.upper(),
                        first_raw=first_r.upper(),
                        mid_init=mid_init,
                        last_norm=last_n,
                        first_norm=first_n,
                        last_tokens=ltoks,
                        first_tokens=ftoks,
                        first_cluster=forename_cluster(ftoks),
                        approx_birth_year=byr,
                        sex=sex_v or "U",
                        zip5=zip5,
                        race_cat=rcat,
                    )
                )
                stats["kept_active_inactive"] += 1
    return records, stats


def stream_nc_t1_county_zip(
    zip_path: Path,
    expected_county_id: int,
    *,
    snapshot_year: int = 2026,
) -> tuple[list[VoterRec], dict[str, int]]:
    """Stream one current NC county ncvoter{id}.zip file directly from ZipFile."""
    records: list[VoterRec] = []
    stats = {"rows_scanned": 0, "excluded_confidential_or_masked": 0, "kept_all_status": 0}
    with zipfile.ZipFile(zip_path, "r") as zf:
        txt_members = [n for n in zf.namelist() if n.lower().endswith(".txt")]
        if not txt_members:
            raise ValueError(f"No .txt member found inside {zip_path.name}")
        with zf.open(txt_members[0], "r") as raw_fh:
            text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace", newline="")
            reader = csv.reader(text_fh, delimiter="\t")
            headers = [h.strip().lower() for h in next(reader)]
            col_idx = {name: i for i, name in enumerate(headers)}
            idx_ncid = col_idx["ncid"]
            idx_stat = col_idx["status_cd"]
            idx_last = col_idx["last_name"]
            idx_first = col_idx["first_name"]
            idx_mid = col_idx.get("middle_name", col_idx.get("midl_name", -1))
            idx_byr = col_idx.get("birth_year", -1)
            idx_age = col_idx.get("age_at_year_end", col_idx.get("birth_age", -1))
            idx_sex = col_idx.get("gender_code", col_idx.get("sex_code", -1))
            idx_zip = col_idx["zip_code"]
            idx_race = col_idx["race_code"]
            idx_eth = col_idx["ethnic_code"]
            idx_conf = col_idx.get("confidential_ind", -1)

            max_needed_idx = max(
                i
                for i in (
                    idx_ncid,
                    idx_stat,
                    idx_last,
                    idx_first,
                    idx_mid,
                    idx_byr,
                    idx_age,
                    idx_sex,
                    idx_zip,
                    idx_race,
                    idx_eth,
                    idx_conf,
                )
                if i >= 0
            )
            for row in reader:
                stats["rows_scanned"] += 1
                if len(row) <= max_needed_idx:
                    continue
                conf = row[idx_conf].strip().upper() if idx_conf >= 0 else ""
                last_r = row[idx_last].strip()
                first_r = row[idx_first].strip()
                if conf == "Y" or "#" in last_r or "#" in first_r:
                    stats["excluded_confidential_or_masked"] += 1
                    continue
                ncid = row[idx_ncid].strip().upper()
                if not ncid:
                    continue
                byr = _parse_int_or_default(row[idx_byr] if idx_byr >= 0 else "")
                if byr <= 1890:
                    age_v = _parse_int_or_default(row[idx_age] if idx_age >= 0 else "")
                    byr = (snapshot_year - age_v) if 17 <= age_v <= 120 else -1
                mid_r = row[idx_mid].strip() if idx_mid >= 0 else ""
                mid_init = normalize_name_text(mid_r)[:1]
                last_n = normalize_name_text(last_r)
                first_n = normalize_name_text(first_r)
                if not last_n or not first_n:
                    continue
                ltoks = tokenize_name(last_n)
                ftoks = tokenize_name(first_n)
                sex_v = row[idx_sex].strip().upper()[:1] if idx_sex >= 0 else "U"
                zip5 = re.sub(r"\D", "", row[idx_zip])[:5]
                rcat = map_nc_race(row[idx_race], row[idx_eth])
                stat = row[idx_stat].strip().upper()
                records.append(
                    VoterRec(
                        ncid=ncid,
                        county_id=expected_county_id,
                        status_cd=stat,
                        last_raw=last_r.upper(),
                        first_raw=first_r.upper(),
                        mid_init=mid_init,
                        last_norm=last_n,
                        first_norm=first_n,
                        last_tokens=ltoks,
                        first_tokens=ftoks,
                        first_cluster=forename_cluster(ftoks),
                        approx_birth_year=byr,
                        sex=sex_v or "U",
                        zip5=zip5,
                        race_cat=rcat,
                    )
                )
                stats["kept_all_status"] += 1
    return records, stats


def _dedup_by_ncid(records: Sequence[VoterRec]) -> list[VoterRec]:
    """Keep one canonical record per NCID (preferring A > I > R)."""
    rank = {"A": 0, "I": 1, "R": 2}
    best: dict[str, VoterRec] = {}
    for rec in records:
        prev = best.get(rec.ncid)
        if prev is None or rank.get(rec.status_cd, 9) < rank.get(prev.status_cd, 9):
            best[rec.ncid] = rec
    return list(best.values())


def evaluate_linkage_matches(
    t0: Sequence[VoterRec],
    t1: Sequence[VoterRec],
    matched_pairs: Mapping[int, int],
) -> dict[str, Any]:
    """Evaluate overall and race-stratified recall, missed-match rate, and FMR."""
    t1_ncid_set = {r.ncid for r in t1}
    overall = {"true_matches": 0, "tp": 0, "fp": 0, "fn": 0}
    by_race: dict[str, dict[str, int]] = {
        cat: {"true_matches": 0, "tp": 0, "fp": 0, "fn": 0} for cat in RACE_CATS
    }

    for i0, r0 in enumerate(t0):
        cat = r0.race_cat
        has_true = r0.ncid in t1_ncid_set
        if has_true:
            overall["true_matches"] += 1
            by_race[cat]["true_matches"] += 1
        j1 = matched_pairs.get(i0)
        if j1 is not None:
            if t1[j1].ncid == r0.ncid:
                overall["tp"] += 1
                by_race[cat]["tp"] += 1
            else:
                overall["fp"] += 1
                by_race[cat]["fp"] += 1
                if has_true:
                    overall["fn"] += 1
                    by_race[cat]["fn"] += 1
        elif has_true:
            overall["fn"] += 1
            by_race[cat]["fn"] += 1

    def _summarize(bucket: Mapping[str, int]) -> dict[str, float | int]:
        tm = bucket["true_matches"]
        tp = bucket["tp"]
        fp = bucket["fp"]
        fn = bucket["fn"]
        recall = (tp / tm) if tm else 0.0
        mmr_pct = 100.0 * (1.0 - recall)
        fmr_pct = (100.0 * fp / (tp + fp)) if (tp + fp) else 0.0
        return {
            "true_matches": tm,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "recall_pct": round(100.0 * recall, 4),
            "missed_match_rate_pct": round(mmr_pct, 4),
            "fmr_pct": round(fmr_pct, 4),
        }

    ov_sum = _summarize(overall)
    race_sum = {cat: _summarize(by_race[cat]) for cat in RACE_CATS}
    w_mmr = float(race_sum["WHITE"]["missed_match_rate_pct"])
    h_mmr = float(race_sum["HISPANIC"]["missed_match_rate_pct"])
    b_mmr = float(race_sum["BLACK"]["missed_match_rate_pct"])
    h_gap = round(h_mmr - w_mmr, 4)
    b_gap = round(b_mmr - w_mmr, 4)
    max_gap = round(max(h_gap, b_gap), 4)
    passes_kill = (
        float(ov_sum["fmr_pct"]) <= KILL_MAX_FMR_PCT
        and h_gap <= KILL_MAX_RACE_GAP_PP
        and b_gap <= KILL_MAX_RACE_GAP_PP
    )

    return {
        "overall": ov_sum,
        "by_race": race_sum,
        "subgroup_fmr_pct": {cat: float(race_sum[cat]["fmr_pct"]) for cat in RACE_CATS},
        "disparity_pp": {
            "hispanic_minus_white_missed_match_pp": h_gap,
            "black_minus_white_missed_match_pp": b_gap,
            "max_hispanic_or_black_gap_pp": max_gap,
        },
        "kill_gate": {
            "fmr_le_1pct": float(ov_sum["fmr_pct"]) <= KILL_MAX_FMR_PCT,
            "race_gap_le_3pp": (h_gap <= KILL_MAX_RACE_GAP_PP and b_gap <= KILL_MAX_RACE_GAP_PP),
            "pass": passes_kill,
        },
    }


def run_exact_hmac_linkage(t0: Sequence[VoterRec], t1: Sequence[VoterRec]) -> dict[int, int]:
    """Method A: Exact keyed HMAC-SHA256 linkage on (state_abbr, ncid)."""
    pepper = secrets.token_bytes(32)

    def _mac(ncid: str) -> str:
        return hmac.new(pepper, f"v1|NC|{ncid}".encode("utf-8"), hashlib.sha256).hexdigest()

    t1_by_hmac = {_mac(r.ncid): idx for idx, r in enumerate(t1)}
    matches: dict[int, int] = {}
    for i0, r0 in enumerate(t0):
        j1 = t1_by_hmac.get(_mac(r0.ncid))
        if j1 is not None:
            matches[i0] = j1
    return matches


def run_naive_jw_linkage(
    t0: Sequence[VoterRec],
    t1: Sequence[VoterRec],
    *,
    threshold: float = 0.88,
) -> dict[int, int]:
    """Method B: Naive unadjusted Jaro-Winkler baseline (Lam et al. 2026 baseline).

    Uses raw unsplit first/last names, uniform Jaro-Winkler weights (no TF adjustment, no
    forename clustering, no compound-surname tokenization), blocked on
    (county_id, approx_birth_year +/- 1, last_raw[:1], first_raw[:1]).
    """
    t1_exact_idx: dict[tuple[int, str, str], list[int]] = defaultdict(list)
    t1_block_idx: dict[tuple[int, int, str, str], list[int]] = defaultdict(list)
    for j1, r1 in enumerate(t1):
        t1_exact_idx[(r1.county_id, r1.last_raw, r1.first_raw)].append(j1)
        if r1.approx_birth_year > 0 and r1.last_raw and r1.first_raw:
            t1_block_idx[
                (r1.county_id, r1.approx_birth_year, r1.last_raw[0], r1.first_raw[0])
            ].append(j1)

    # Symmetric 1-to-1 Pass 1: accept (i0, j1) ONLY when i0 has 1 compatible j1 AND
    # j1 has 1 compatible i0 (eliminating row-order dependence on collisions).
    pass1_edges: list[tuple[int, int]] = []
    deg_t0: Counter[int] = Counter()
    deg_t1: Counter[int] = Counter()
    for i0, r0 in enumerate(t0):
        cands = t1_exact_idx.get((r0.county_id, r0.last_raw, r0.first_raw))
        if not cands:
            continue
        for j1 in cands:
            r1 = t1[j1]
            if abs(r0.approx_birth_year - r1.approx_birth_year) <= 1 and (
                r0.sex == "U" or r1.sex == "U" or r0.sex == r1.sex
            ):
                pass1_edges.append((i0, j1))
                deg_t0[i0] += 1
                deg_t1[j1] += 1

    matched_t0: dict[int, int] = {}
    used_t1: set[int] = set()
    for i0, j1 in pass1_edges:
        if deg_t0[i0] == 1 and deg_t1[j1] == 1:
            matched_t0[i0] = j1
            used_t1.add(j1)
    unmatched_t0 = [i0 for i0 in range(len(t0)) if i0 not in matched_t0]

    # Naive unadjusted Jaro-Winkler pass on remaining records.
    scored_edges: list[tuple[float, int, int]] = []
    for i0 in unmatched_t0:
        r0 = t0[i0]
        if r0.approx_birth_year <= 0 or not r0.last_raw or not r0.first_raw:
            continue
        best_s = 0.0
        best_j = -1
        for dy in (-1, 0, 1):
            cands = t1_block_idx.get(
                (r0.county_id, r0.approx_birth_year + dy, r0.last_raw[0], r0.first_raw[0])
            )
            if not cands:
                continue
            for j1 in cands:
                if j1 in used_t1:
                    continue
                r1 = t1[j1]
                s_last = jaro_winkler(r0.last_raw, r1.last_raw)
                s_first = jaro_winkler(r0.first_raw, r1.first_raw)
                s_zip = 1.0 if (r0.zip5 and r0.zip5 == r1.zip5) else 0.0
                s_sex = 1.0 if (r0.sex == r1.sex) else 0.0
                score = 0.45 * s_last + 0.45 * s_first + 0.05 * s_zip + 0.05 * s_sex
                if score > best_s:
                    best_s = score
                    best_j = j1
        if best_j >= 0 and best_s >= threshold:
            scored_edges.append((best_s, i0, best_j))

    scored_edges.sort(key=lambda x: x[0], reverse=True)
    for _score, i0, j1 in scored_edges:
        if i0 not in matched_t0 and j1 not in used_t1:
            matched_t0[i0] = j1
            used_t1.add(j1)
    return matched_t0


def run_tf_adjusted_cluster_linkage(
    t0: Sequence[VoterRec],
    t1: Sequence[VoterRec],
    *,
    fmr_cap_pct: float = KILL_MAX_FMR_PCT,
) -> tuple[dict[int, int], dict[str, Any]]:
    """Method C: TF-adjusted JW + forename-cluster + compound-surname linkage (FMR <= 1.0%)."""
    n_tot = max(len(t0), 1)
    last_df: Counter[str] = Counter()
    first_df: Counter[str] = Counter()
    for r in t0:
        for tok in r.last_tokens:
            last_df[tok] += 1
        for tok in r.first_tokens:
            first_df[tok] += 1

    max_idf = math.log((n_tot + 1.0) / 2.0)

    def _tf_weight(tok: str, df_map: Mapping[str, int]) -> float:
        df = df_map.get(tok, 1)
        idf = math.log((n_tot + 1.0) / (df + 1.0))
        # Normalized rarity weight in [0.65, 1.45]: rare names gain extra match confidence;
        # high-frequency surnames/forenames require corroborating middle/ZIP/sex evidence.
        return 0.65 + 0.80 * (idf / max(max_idf, 1.0))

    # Build multi-pass indexes on t1.
    t1_exact_norm: dict[tuple[int, str, str], list[int]] = defaultdict(list)
    t1_by_last_tok: dict[tuple[int, int, str], list[int]] = defaultdict(list)
    t1_by_first_cl: dict[tuple[int, int, str], list[int]] = defaultdict(list)
    t1_by_zip_sex: dict[tuple[int, int, str, str], list[int]] = defaultdict(list)

    for j1, r1 in enumerate(t1):
        t1_exact_norm[(r1.county_id, r1.last_norm, r1.first_norm)].append(j1)

    # Symmetric 1-to-1 Pass 1: accept (i0, j1) ONLY when mutually unique within +/- 1 birth year.
    pass1_edges: list[tuple[int, int]] = []
    deg_t0: Counter[int] = Counter()
    deg_t1: Counter[int] = Counter()
    for i0, r0 in enumerate(t0):
        cands = t1_exact_norm.get((r0.county_id, r0.last_norm, r0.first_norm))
        if not cands:
            continue
        for j1 in cands:
            r1 = t1[j1]
            if (
                abs(r0.approx_birth_year - r1.approx_birth_year) <= 1
                and (r0.sex == "U" or r1.sex == "U" or r0.sex == r1.sex)
                and (not r0.mid_init or not r1.mid_init or r0.mid_init == r1.mid_init)
            ):
                pass1_edges.append((i0, j1))
                deg_t0[i0] += 1
                deg_t1[j1] += 1

    matched_t0: dict[int, int] = {}
    used_t1: set[int] = set()
    for i0, j1 in pass1_edges:
        if deg_t0[i0] == 1 and deg_t1[j1] == 1:
            matched_t0[i0] = j1
            used_t1.add(j1)
    unmatched_t0 = [i0 for i0 in range(len(t0)) if i0 not in matched_t0]

    # Index ONLY remaining unused t1 records for Pass 2 multi-blocking (keeps candidate sets tiny!).
    for j1, r1 in enumerate(t1):
        if j1 in used_t1 or r1.approx_birth_year <= 0:
            continue
        for tok in r1.last_tokens:
            t1_by_last_tok[(r1.county_id, r1.approx_birth_year, tok)].append(j1)
        if r1.first_cluster:
            t1_by_first_cl[(r1.county_id, r1.approx_birth_year, r1.first_cluster)].append(j1)
        if r1.zip5:
            t1_by_zip_sex[(r1.county_id, r1.approx_birth_year, r1.zip5, r1.sex)].append(j1)

    def _pair_score(r0: VoterRec, r1: VoterRec) -> float:
        byr_diff = abs(r0.approx_birth_year - r1.approx_birth_year)
        if byr_diff > 1:
            return -10.0

        s_last = compound_surname_sim(r0.last_norm, r0.last_tokens, r1.last_norm, r1.last_tokens)
        s_first = forename_cluster_sim(
            r0.first_norm,
            r0.first_tokens,
            r0.first_cluster,
            r1.first_norm,
            r1.first_tokens,
            r1.first_cluster,
        )
        # Check swapped first/last token edge case (Hispanic / multi-part naming).
        if s_last < 0.75 and s_first < 0.75:
            s_swap_l = compound_surname_sim(
                r0.last_norm, r0.last_tokens, r1.first_norm, r1.first_tokens
            )
            s_swap_f = compound_surname_sim(
                r0.first_norm, r0.first_tokens, r1.last_norm, r1.last_tokens
            )
            if min(s_swap_l, s_swap_f) >= 0.88:
                s_last = 0.94 * s_swap_l
                s_first = 0.94 * s_swap_f

        # TF rarity multipliers on best-matching tokens.
        w_last = max((_tf_weight(tok, last_df) for tok in r0.last_tokens), default=1.0)
        w_first = max((_tf_weight(tok, first_df) for tok in r0.first_tokens), default=1.0)

        # Log-odds style composite score.
        score = 3.2 * w_last * (s_last - 0.65) + 2.8 * w_first * (s_first - 0.65)
        # Marriage / surname-change rescue when first+middle+zip5+sex+birth_year all strongly match.
        if s_first >= 0.94 and s_last < 0.70:
            if (
                r0.zip5
                and r0.zip5 == r1.zip5
                and r0.mid_init
                and r0.mid_init == r1.mid_init
                and r0.sex == r1.sex
                and byr_diff <= 1
            ):
                score += 1.65

        if r0.mid_init and r1.mid_init:
            score += 0.75 if r0.mid_init == r1.mid_init else -1.10
        if r0.sex != "U" and r1.sex != "U":
            score += 0.45 if r0.sex == r1.sex else -1.60
        if r0.zip5 and r1.zip5:
            score += 0.85 if r0.zip5 == r1.zip5 else -0.15
        score += 0.25 if byr_diff == 0 else -0.05
        return score

    # Collect top candidate edge per unmatched t0 voter across multi-blocking passes.
    scored_edges: list[tuple[float, int, int]] = []
    for i0 in unmatched_t0:
        r0 = t0[i0]
        if r0.approx_birth_year <= 0:
            continue
        cands_set: set[int] = set()
        for dy in (-1, 0, 1):
            yr = r0.approx_birth_year + dy
            for tok in r0.last_tokens:
                lst = t1_by_last_tok.get((r0.county_id, yr, tok))
                if lst and len(lst) <= 40:
                    cands_set.update(lst)
            if r0.first_cluster:
                lst = t1_by_first_cl.get((r0.county_id, yr, r0.first_cluster))
                if lst and len(lst) <= 40:
                    cands_set.update(lst)
            if r0.zip5:
                lst = t1_by_zip_sex.get((r0.county_id, yr, r0.zip5, r0.sex))
                if lst and len(lst) <= 60:
                    cands_set.update(lst)
        if not cands_set:
            continue
        best_s = -99.0
        best_j = -1
        for j1 in cands_set:
            sc = _pair_score(r0, t1[j1])
            if sc > best_s:
                best_s = sc
                best_j = j1
        if best_j >= 0 and best_s >= 1.2:
            scored_edges.append((best_s, i0, best_j))

    scored_edges.sort(key=lambda x: x[0], reverse=True)

    # Partition Pass-1 matches and Pass-2 edges by county_id for strict 5-fold
    # Leave-One-County-Out (LOCO) out-of-sample threshold calibration!
    county_ids = sorted({r.county_id for r in t0})
    pass1_by_county: dict[int, dict[int, int]] = defaultdict(dict)
    used1_by_county: dict[int, set[int]] = defaultdict(set)
    for i0, j1 in matched_t0.items():
        cid = t0[i0].county_id
        pass1_by_county[cid][i0] = j1
        used1_by_county[cid].add(j1)

    edges_by_county: dict[int, list[tuple[float, int, int]]] = defaultdict(list)
    for sc, i0, j1 in scored_edges:
        edges_by_county[t0[i0].county_id].append((sc, i0, j1))

    thresholds = [1.4, 1.8, 2.2, 2.6, 3.0, 3.4, 3.8, 4.2]

    def _county_matches_at_thr(cid: int, thr: float) -> dict[int, int]:
        m = dict(pass1_by_county[cid])
        u = set(used1_by_county[cid])
        for sc, i0, j1 in edges_by_county.get(cid, ()):
            if sc < thr:
                break
            if i0 not in m and j1 not in u:
                m[i0] = j1
                u.add(j1)
        return m

    # Precompute (tp, fp, true_matches) per (county_id, thr) for exact fast LOCO CV.
    t1_ncid_by_county: dict[int, set[str]] = defaultdict(set)
    for r1 in t1:
        t1_ncid_by_county[r1.county_id].add(r1.ncid)
    t0_indices_by_county: dict[int, list[int]] = defaultdict(list)
    for i0, r0 in enumerate(t0):
        t0_indices_by_county[r0.county_id].append(i0)

    county_thr_matches: dict[tuple[int, float], dict[int, int]] = {}
    county_thr_counts: dict[tuple[int, float], tuple[int, int, int]] = {}
    for cid in county_ids:
        t1_set = t1_ncid_by_county[cid]
        c_t0 = t0_indices_by_county[cid]
        tm_c = sum(1 for i0 in c_t0 if t0[i0].ncid in t1_set)
        for thr in thresholds:
            m_c = _county_matches_at_thr(cid, thr)
            tp_c = sum(1 for i0, j1 in m_c.items() if t1[j1].ncid == t0[i0].ncid)
            fp_c = len(m_c) - tp_c
            county_thr_matches[(cid, thr)] = m_c
            county_thr_counts[(cid, thr)] = (tm_c, tp_c, fp_c)

    # 5-fold Leave-One-County-Out CV: pick threshold strictly on the other 4 counties.
    oos_matches: dict[int, int] = {}
    loco_folds: list[dict[str, Any]] = []
    for held_cid in county_ids:
        train_cids = [c for c in county_ids if c != held_cid]
        chosen_thr = thresholds[-1]
        train_fmr_at_chosen = 0.0
        for thr in thresholds:
            tr_tp = sum(county_thr_counts[(c, thr)][1] for c in train_cids)
            tr_fp = sum(county_thr_counts[(c, thr)][2] for c in train_cids)
            tr_fmr = (100.0 * tr_fp / (tr_tp + tr_fp)) if (tr_tp + tr_fp) else 0.0
            if tr_fmr <= fmr_cap_pct:
                chosen_thr = thr
                train_fmr_at_chosen = tr_fmr
                break
        else:
            tr_tp = sum(county_thr_counts[(c, chosen_thr)][1] for c in train_cids)
            tr_fp = sum(county_thr_counts[(c, chosen_thr)][2] for c in train_cids)
            train_fmr_at_chosen = (100.0 * tr_fp / (tr_tp + tr_fp)) if (tr_tp + tr_fp) else 0.0

        held_m = county_thr_matches[(held_cid, chosen_thr)]
        oos_matches.update(held_m)
        h_tm, h_tp, h_fp = county_thr_counts[(held_cid, chosen_thr)]
        h_recall = (100.0 * h_tp / h_tm) if h_tm else 0.0
        h_fmr = (100.0 * h_fp / (h_tp + h_fp)) if (h_tp + h_fp) else 0.0
        loco_folds.append(
            {
                "held_out_county_id": held_cid,
                "train_calibrated_threshold": chosen_thr,
                "train_fmr_pct": round(train_fmr_at_chosen, 4),
                "held_out_recall_pct": round(h_recall, 4),
                "held_out_fmr_pct": round(h_fmr, 4),
            }
        )

    # Also log full-grid diagnostic curve for transparency (distinct from OOS LOCO eval).
    sweep_log: list[dict[str, float]] = []
    for thr in thresholds:
        all_tm = sum(county_thr_counts[(c, thr)][0] for c in county_ids)
        all_tp = sum(county_thr_counts[(c, thr)][1] for c in county_ids)
        all_fp = sum(county_thr_counts[(c, thr)][2] for c in county_ids)
        sweep_log.append(
            {
                "threshold": thr,
                "recall_pct": round((100.0 * all_tp / all_tm) if all_tm else 0.0, 4),
                "fmr_pct": round(
                    (100.0 * all_fp / (all_tp + all_fp)) if (all_tp + all_fp) else 0.0, 4
                ),
            }
        )

    return oos_matches, {
        "calibration_method": "5_fold_leave_one_county_out_cv",
        "pass1_symmetric_exact_matches": len(matched_t0),
        "pass2_candidate_edges": len(scored_edges),
        "loco_folds": loco_folds,
        "diagnostic_full_grid_sweep": sweep_log,
    }


def load_external_census_county_vap_priors(
    parquet_path: Path,
    counties: Mapping[int, tuple[str, str]],
) -> dict[int, np.ndarray]:
    """Load strictly external Census 2020 P.L. 94-171 county VAP race priors (ZERO true_r)."""
    target = Path(parquet_path).resolve()
    if not target.is_file():
        raise FileNotFoundError(f"Missing external Census 2020 county VAP parquet: {target}")
    fips_to_cid = {fips: cid for cid, (fips, _name) in counties.items()}
    cols = [
        "county_fips_2020",
        "vap",
        "vap_white",
        "vap_black",
        "vap_hisp",
        "vap_asian",
        "vap_nhpi",
        "vap_aian",
        "vap_other",
        "vap_two",
    ]
    tbl = pq.read_table(target, columns=cols)
    priors: dict[int, np.ndarray] = {}
    for row in tbl.to_pylist():
        fips = str(row["county_fips_2020"] or "").strip().zfill(5)
        cid = fips_to_cid.get(fips)
        if cid is None:
            continue
        vap_w = max(float(row["vap_white"] or 0.0), 0.0)
        vap_b = max(float(row["vap_black"] or 0.0), 0.0)
        vap_h = max(float(row["vap_hisp"] or 0.0), 0.0)
        vap_a = max(float(row["vap_asian"] or 0.0), 0.0) + max(float(row["vap_nhpi"] or 0.0), 0.0)
        vap_o = (
            max(float(row["vap_aian"] or 0.0), 0.0)
            + max(float(row["vap_other"] or 0.0), 0.0)
            + max(float(row["vap_two"] or 0.0), 0.0)
        )
        vec = np.array([vap_w, vap_b, vap_h, vap_a, vap_o], dtype=np.float64)
        tot = float(vec.sum())
        if tot <= 0.0:
            raise ValueError(f"Zero total Census 2020 VAP for county FIPS {fips}")
        priors[cid] = vec / tot

    missing = sorted(set(counties.keys()) - set(priors.keys()))
    if missing:
        raise ValueError(f"External Census 2020 VAP parquet missing county IDs: {missing}")
    return priors


def load_census_2010_surnames(zip_path: Path) -> dict[str, np.ndarray]:
    """Load official Census 2010 surname race probabilities (5-cat: W, B, H, A, O)."""
    out: dict[str, np.ndarray] = {}
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise ValueError(f"No CSV found inside {zip_path.name}")
        with zf.open(csv_names[0], "r") as raw_fh:
            reader = csv.DictReader(
                io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace")
            )

            def _pct(val: str | None) -> float:
                if not val:
                    return 0.0
                s = val.strip()
                if not s or s == "(S)":
                    return 0.0
                try:
                    return max(float(s) / 100.0, 0.0)
                except ValueError:
                    return 0.0

            for row in reader:
                name = normalize_name_text(row.get("name", ""))
                if not name or name == "ALL OTHER NAMES":
                    continue
                pw = _pct(row.get("pctwhite"))
                pb = _pct(row.get("pctblack"))
                ph = _pct(row.get("pcthispanic"))
                pa_ = _pct(row.get("pctapi"))
                po = _pct(row.get("pctaian")) + _pct(row.get("pct2prace"))
                tot = pw + pb + ph + pa_ + po
                if tot <= 0.0:
                    continue
                vec = np.array([pw, pb, ph, pa_, po], dtype=np.float64) / tot
                # Tiny Laplace floor avoids exact-zero Bayesian collapse on suppressed Census cells.
                vec = 0.995 * vec + 0.005 * np.array(
                    [US_2010_RACE_PRIORS[c] for c in RACE_CATS], dtype=np.float64
                )
                out[name] = vec / vec.sum()
    return out


def _evaluate_bisg_and_birdie_on_cohort(
    cohort_recs: Sequence[VoterRec],
    outcomes: Sequence[int],
    surname_probs: Mapping[str, np.ndarray],
    external_county_priors: Mapping[int, np.ndarray],
    *,
    cohort_label: str,
    max_em_iter: int = 500,
    em_tol: float = 1e-7,
) -> dict[str, Any]:
    """Run strictly blind BISG + BIRDiE-style hierarchical EM on one labeled cohort.

    Uses true Imai & Khanna (2016) Bayes rule ``(s_vec / us_prior) * p_r_given_county`` with
    100% external Census 2020 county VAP priors (ZERO use of ``true_r`` in prior construction).
    """
    cat_to_idx = {c: i for i, c in enumerate(RACE_CATS)}
    us_prior = np.array([US_2010_RACE_PRIORS[c] for c in RACE_CATS], dtype=np.float64)

    n = len(cohort_recs)
    y = np.array(outcomes, dtype=np.float64)
    true_r = np.array([cat_to_idx[r.race_cat] for r in cohort_recs], dtype=np.int64)
    counties = np.array([r.county_id for r in cohort_recs], dtype=np.int64)
    uniq_counties = sorted(set(counties.tolist()))
    county_to_g = {c: g for g, c in enumerate(uniq_counties)}
    g_idx = np.array([county_to_g[c] for c in counties], dtype=np.int64)

    # Strictly blind BISG posteriors using Census 2010 surnames + external Census 2020 county VAP.
    p_bisg = np.zeros((n, 5), dtype=np.float64)
    surname_hits = 0
    for idx_i, rec in enumerate(cohort_recs):
        p_r_given_g = external_county_priors[rec.county_id]
        s_vec = surname_probs.get(rec.last_norm)
        if s_vec is None and rec.last_tokens:
            tok_vecs = [surname_probs[t] for t in rec.last_tokens if t in surname_probs]
            if tok_vecs:
                s_vec = np.mean(tok_vecs, axis=0)
        if s_vec is not None:
            surname_hits += 1
            # True Imai & Khanna (2016) Bayes rule:
            # P(R | S, G) \propto P(S | R) * P(R | G) \propto (P_census(R | S) / P_us(R)) * P(R | G)
            unnorm = (s_vec / us_prior) * p_r_given_g
        else:
            unnorm = p_r_given_g
        denom = float(unnorm.sum())
        p_bisg[idx_i] = (unnorm / denom) if denom > 0.0 else p_r_given_g

    # 1. Ground-truth self-reported outcome rates.
    true_rates: dict[str, float] = {}
    true_counts: dict[str, int] = {}
    for c in RACE_CATS:
        ci = cat_to_idx[c]
        mask = true_r == ci
        true_counts[c] = int(mask.sum())
        true_rates[c] = float(y[mask].mean()) if mask.any() else 0.0
    grand_mean_pct = 100.0 * float(y.mean())

    # 2. Naive weighted BISG estimator: sum(p_ir * y_i) / sum(p_ir).
    bisg_mass = p_bisg.sum(axis=0)
    bisg_rates_arr = (p_bisg * y[:, None]).sum(axis=0) / np.maximum(bisg_mass, 1e-9)

    # 3. BIRDiE-style hierarchical outcome-conditioned EM (McCartan et al. 2024).
    n_g = len(uniq_counties)
    theta_global = np.clip(bisg_rates_arr.copy(), 1e-4, 1.0 - 1e-4)
    theta_gr = np.tile(theta_global, (n_g, 1))
    shrinkage_strength = 50.0
    em_iters = 0
    em_converged = False
    final_max_delta = float("inf")
    q_post = p_bisg.copy()

    for it in range(1, max_em_iter + 1):
        em_iters = it
        th = theta_gr[g_idx]
        like = np.where(y[:, None] > 0.5, th, 1.0 - th)
        unnorm_q = p_bisg * like
        q_post = unnorm_q / np.maximum(unnorm_q.sum(axis=1, keepdims=True), 1e-12)

        q_sum_global = q_post.sum(axis=0)
        new_global = np.clip(
            (q_post * y[:, None]).sum(axis=0) / np.maximum(q_sum_global, 1e-9),
            1e-4,
            1.0 - 1e-4,
        )
        new_gr = np.zeros_like(theta_gr)
        for g in range(n_g):
            mask_g = g_idx == g
            qg = q_post[mask_g]
            yg = y[mask_g][:, None]
            num_g = (qg * yg).sum(axis=0) + shrinkage_strength * new_global
            den_g = qg.sum(axis=0) + shrinkage_strength
            new_gr[g] = np.clip(num_g / np.maximum(den_g, 1e-9), 1e-4, 1.0 - 1e-4)

        final_max_delta = float(np.max(np.abs(new_gr - theta_gr)))
        theta_global = new_global
        theta_gr = new_gr
        if final_max_delta < em_tol:
            em_converged = True
            break

    birdie_mass = q_post.sum(axis=0)
    birdie_rates_arr = (q_post * y[:, None]).sum(axis=0) / np.maximum(birdie_mass, 1e-9)

    per_race: dict[str, dict[str, float | int]] = {}
    const_errs_4: list[float] = []
    bisg_errs_4: list[float] = []
    birdie_errs_4: list[float] = []
    const_errs_5: list[float] = []
    bisg_errs_5: list[float] = []
    birdie_errs_5: list[float] = []

    for c in RACE_CATS:
        ci = cat_to_idx[c]
        tr_pct = 100.0 * true_rates[c]
        bi_pct = 100.0 * float(bisg_rates_arr[ci])
        br_pct = 100.0 * float(birdie_rates_arr[ci])
        co_err = abs(grand_mean_pct - tr_pct)
        bi_err = abs(bi_pct - tr_pct)
        br_err = abs(br_pct - tr_pct)
        const_errs_5.append(co_err)
        bisg_errs_5.append(bi_err)
        birdie_errs_5.append(br_err)
        if c in EVAL_RACE_CATS:
            const_errs_4.append(co_err)
            bisg_errs_4.append(bi_err)
            birdie_errs_4.append(br_err)
        per_race[c] = {
            "n_voters": true_counts[c],
            "true_rate_pct": round(tr_pct, 4),
            "constant_baseline_rate_pct": round(grand_mean_pct, 4),
            "raw_bisg_rate_pct": round(bi_pct, 4),
            "raw_bisg_abs_err_pp": round(bi_err, 4),
            "birdie_em_rate_pct": round(br_pct, 4),
            "birdie_em_abs_err_pp": round(br_err, 4),
        }

    const_mae_4 = round(float(np.mean(const_errs_4)), 4)
    bisg_mae_4 = round(float(np.mean(bisg_errs_4)), 4)
    birdie_mae_4 = round(float(np.mean(birdie_errs_4)), 4)
    const_mae_5 = round(float(np.mean(const_errs_5)), 4)
    bisg_mae_5 = round(float(np.mean(bisg_errs_5)), 4)
    birdie_mae_5 = round(float(np.mean(birdie_errs_5)), 4)

    def _disparity_block(group_a: str, group_b: str) -> dict[str, float | None]:
        ia, ib = cat_to_idx[group_a], cat_to_idx[group_b]
        tr_g = 100.0 * (true_rates[group_a] - true_rates[group_b])
        bi_g = 100.0 * float(bisg_rates_arr[ia] - bisg_rates_arr[ib])
        br_g = 100.0 * float(birdie_rates_arr[ia] - birdie_rates_arr[ib])
        bi_att = round(100.0 * (1.0 - (bi_g / tr_g)), 2) if abs(tr_g) >= 0.05 else None
        br_att = round(100.0 * (1.0 - (br_g / tr_g)), 2) if abs(tr_g) >= 0.05 else None
        return {
            "true_pp": round(tr_g, 4),
            "raw_bisg_pp": round(bi_g, 4),
            "birdie_em_pp": round(br_g, 4),
            "raw_bisg_bias_pp": round(bi_g - tr_g, 4),
            "birdie_em_bias_pp": round(br_g - tr_g, 4),
            "raw_bisg_attenuation_pct": bi_att,
            "birdie_em_attenuation_pct": br_att,
        }

    bw_disp = _disparity_block("BLACK", "WHITE")
    hw_disp = _disparity_block("HISPANIC", "WHITE")

    # Honest gate: requires EM convergence, MAE <= 1.5 pp, beating the constant grand-mean
    # baseline on 4-cat MAE, and both B-W and H-W disparity errors <= 1.5 pp + no severe (>50%)
    # attenuation on large (>= 0.5 pp) true disparities.
    def _disp_recovery_ok(disp: Mapping[str, float | None], key_prefix: str) -> bool:
        tr = float(disp["true_pp"] or 0.0)
        bias = abs(float(disp[f"{key_prefix}_bias_pp"] or 0.0))
        att = disp[f"{key_prefix}_attenuation_pct"]
        if bias > KILL_MAX_BIRDIE_MAE_PP:
            return False
        if abs(tr) >= 0.5 and att is not None and float(att) > 50.0:
            return False
        return True

    raw_bisg_pass = (
        bisg_mae_4 <= KILL_MAX_BIRDIE_MAE_PP
        and bisg_mae_4 < const_mae_4
        and _disp_recovery_ok(bw_disp, "raw_bisg")
        and _disp_recovery_ok(hw_disp, "raw_bisg")
    )
    birdie_em_pass = (
        em_converged
        and birdie_mae_4 <= KILL_MAX_BIRDIE_MAE_PP
        and birdie_mae_4 < const_mae_4
        and _disp_recovery_ok(bw_disp, "birdie_em")
        and _disp_recovery_ok(hw_disp, "birdie_em")
    )

    return {
        "cohort_label": cohort_label,
        "cohort_voters_evaluated": n,
        "overall_true_rate_pct": round(grand_mean_pct, 4),
        "census_surname_match_rate_pct": round(100.0 * surname_hits / max(n, 1), 3),
        "birdie_em_iterations": em_iters,
        "birdie_em_max_iter": max_em_iter,
        "birdie_em_converged": em_converged,
        "birdie_em_final_max_delta": float(f"{final_max_delta:.3e}"),
        "per_race_rates": per_race,
        "disparities_pp": {
            "black_minus_white": bw_disp,
            "hispanic_minus_white": hw_disp,
        },
        "mae_4cat_pp": {
            "constant_baseline_mae_pp": const_mae_4,
            "raw_bisg_mae_pp": bisg_mae_4,
            "birdie_em_mae_pp": birdie_mae_4,
            "birdie_vs_constant_delta_pp": round(birdie_mae_4 - const_mae_4, 4),
            "birdie_vs_bisg_error_reduction_pct": round(
                100.0 * (bisg_mae_4 - birdie_mae_4) / max(bisg_mae_4, 1e-6), 2
            ),
        },
        "mae_5cat_pp": {
            "constant_baseline_mae_pp": const_mae_5,
            "raw_bisg_mae_pp": bisg_mae_5,
            "birdie_em_mae_pp": birdie_mae_5,
        },
        "kill_gate": {
            "threshold_mae_pp": KILL_MAX_BIRDIE_MAE_PP,
            "em_converged": em_converged,
            "birdie_beats_constant_baseline_4cat": birdie_mae_4 < const_mae_4,
            "birdie_bw_disparity_ok": _disp_recovery_ok(bw_disp, "birdie_em"),
            "birdie_hw_disparity_ok": _disp_recovery_ok(hw_disp, "birdie_em"),
            "raw_bisg_pass": raw_bisg_pass,
            "birdie_em_pass": birdie_em_pass,
        },
    }


def run_blind_bisg_and_birdie_validation(
    t0: Sequence[VoterRec],
    t1: Sequence[VoterRec],
    surname_probs: Mapping[str, np.ndarray],
    external_county_priors: Mapping[int, np.ndarray],
) -> dict[str, Any]:
    """Run strictly blind BISG vs BIRDiE validation on BOTH matched R and full t0 attrition."""
    t1_status_by_ncid = {r.ncid: r.status_cd for r in t1}

    matched_recs: list[VoterRec] = []
    matched_y: list[int] = []
    full_y: list[int] = []
    for r0 in t0:
        s1 = t1_status_by_ncid.get(r0.ncid)
        if s1 is not None:
            matched_recs.append(r0)
            matched_y.append(1 if s1 == "R" else 0)
            full_y.append(1 if s1 == "R" else 0)
        else:
            # Dropped from file (moved out of county, purged >10 yrs, or cancelled off roll).
            full_y.append(1)

    explicit_removed = _evaluate_bisg_and_birdie_on_cohort(
        matched_recs,
        matched_y,
        surname_probs,
        external_county_priors,
        cohort_label="matched_t0_explicit_removed_status_R",
    )
    full_attrition = _evaluate_bisg_and_birdie_on_cohort(
        t0,
        full_y,
        surname_probs,
        external_county_priors,
        cohort_label="full_t0_cohort_attrition_R_or_dropped_from_file",
    )
    return {
        "geographic_prior_source": "external_census_2020_pl94171_county_vap",
        "bayes_formula": (
            "P(R | S, G) proportional to (P_census2010(R | S) / P_us2010(R)) "
            "* P_census2020_vap(R | county)"
        ),
        "zero_true_race_prior_leakage": True,
        "explicit_removed_matched_cohort": explicit_removed,
        "full_t0_cohort_attrition": full_attrition,
        "kill_gate": {
            "explicit_removed_birdie_pass": bool(explicit_removed["kill_gate"]["birdie_em_pass"]),
            "full_attrition_birdie_pass": bool(full_attrition["kill_gate"]["birdie_em_pass"]),
            "raw_bisg_pass": bool(
                explicit_removed["kill_gate"]["raw_bisg_pass"]
                and full_attrition["kill_gate"]["raw_bisg_pass"]
            ),
            "birdie_em_pass": bool(
                explicit_removed["kill_gate"]["birdie_em_pass"]
                and full_attrition["kill_gate"]["birdie_em_pass"]
            ),
        },
    }


def _redact_small_count(val: int, *, min_k: int = 11) -> int | str:
    """Never emit exact positive confidential/masked voter counts below k=11."""
    if 1 <= val < min_k:
        return f"<{min_k}"
    return val


def run_oracle(
    output_json: Path,
    *,
    county_vap_parquet: Path,
    counties: Mapping[int, tuple[str, str]] = DEFAULT_SAMPLE_COUNTIES,
    t0_key: str = NC_T0_SNAPSHOT_KEY,
    t0_date: str = NC_T0_DATE,
) -> dict[str, Any]:
    """Execute full ephemeral 2-snapshot NC oracle with guaranteed raw-file shredding."""
    started = time.monotonic()
    free_before_gib = assert_disk_headroom(Path("/private/tmp"), min_free_gib=MIN_FREE_DISK_GIB)
    external_county_priors = load_external_census_county_vap_priors(county_vap_parquet, counties)
    vap_parquet_sha = hashlib.sha256(Path(county_vap_parquet).read_bytes()).hexdigest()

    stage_root = Path(tempfile.mkdtemp(prefix="w1_d6_nc_oracle_", dir="/private/tmp"))
    os.chmod(stage_root, 0o700)
    shredded_files: list[str] = []
    min_free_seen_gib = free_before_gib

    try:
        with httpx.Client(
            headers={"User-Agent": USER_AGENT},
            follow_redirects=True,
            timeout=300.0,
        ) as client:
            # 1. Stream t0 historical snapshot ZIP -> extract ONLY 5 counties -> shred immediately!
            t0_url = f"{NC_S3_BASE}/{t0_key}"
            t0_zip = stage_root / "t0_snapshot.zip"
            t0_sha = _download_to_file(client, t0_url, t0_zip)
            min_free_seen_gib = min(
                min_free_seen_gib, assert_disk_headroom(stage_root, min_free_gib=MIN_FREE_DISK_GIB)
            )
            t0_raw, t0_stats = stream_nc_t0_snapshot(t0_zip, set(counties.keys()))
            secure_shred_file(t0_zip)
            shredded_files.append("t0_snapshot.zip")
            assert not t0_zip.exists()

            # 2. Stream t1 current 5 county ZIPs one by one -> shred each immediately!
            t1_raw: list[VoterRec] = []
            t1_hashes: dict[str, str] = {}
            t1_last_modified = ""
            t1_stats_agg = {
                "rows_scanned": 0,
                "excluded_confidential_or_masked": 0,
                "kept_all_status": 0,
            }
            for cid in sorted(counties.keys()):
                c_url = f"{NC_S3_BASE}/data/ncvoter{cid}.zip"
                c_zip = stage_root / f"ncvoter{cid}.zip"
                head_resp = client.head(c_url, timeout=30.0)
                if head_resp.is_success and not t1_last_modified:
                    t1_last_modified = head_resp.headers.get("last-modified", "")
                t1_hashes[f"ncvoter{cid}.zip"] = _download_to_file(client, c_url, c_zip)
                recs, c_stats = stream_nc_t1_county_zip(c_zip, cid)
                t1_raw.extend(recs)
                for k in t1_stats_agg:
                    t1_stats_agg[k] += c_stats[k]
                secure_shred_file(c_zip)
                shredded_files.append(f"ncvoter{cid}.zip")
                assert not c_zip.exists()

            # 3. Fetch public non-PII Census 2010 surnames table for blind BISG/BIRDiE validation.
            census_zip = stage_root / "census_2010_surnames.zip"
            census_sha = _download_to_file(client, CENSUS_2010_SURNAMES_URL, census_zip)
            surname_probs = load_census_2010_surnames(census_zip)
            secure_shred_file(census_zip)
            shredded_files.append("census_2010_surnames.zip")

        t0 = _dedup_by_ncid(t0_raw)
        t1 = _dedup_by_ncid(t1_raw)
        del t0_raw, t1_raw

        # Run all 3 linkage methods (holding out ncid for B and C).
        t_a0 = time.monotonic()
        matches_hmac = run_exact_hmac_linkage(t0, t1)
        eval_hmac = evaluate_linkage_matches(t0, t1, matches_hmac)
        eval_hmac["runtime_sec"] = round(time.monotonic() - t_a0, 3)

        t_b0 = time.monotonic()
        matches_naive = run_naive_jw_linkage(t0, t1, threshold=0.88)
        eval_naive = evaluate_linkage_matches(t0, t1, matches_naive)
        eval_naive["runtime_sec"] = round(time.monotonic() - t_b0, 3)

        t_c0 = time.monotonic()
        matches_tf, tf_meta = run_tf_adjusted_cluster_linkage(t0, t1, fmr_cap_pct=KILL_MAX_FMR_PCT)
        eval_tf = evaluate_linkage_matches(t0, t1, matches_tf)
        eval_tf["runtime_sec"] = round(time.monotonic() - t_c0, 3)
        eval_tf["calibration"] = tf_meta

        # Run strictly blind BISG vs BIRDiE validation using external Census 2020 county VAP.
        t_d0 = time.monotonic()
        bisg_birdie = run_blind_bisg_and_birdie_validation(
            t0, t1, surname_probs, external_county_priors
        )
        bisg_birdie["runtime_sec"] = round(time.monotonic() - t_d0, 3)

        # Redact small (<11) confidential/masked row counts before writing JSON receipt (MAJOR-3).
        t0_stats_safe = {
            **t0_stats,
            "confidential_filter_applied": True,
            "excluded_confidential_or_masked": _redact_small_count(
                int(t0_stats["excluded_confidential_or_masked"])
            ),
        }
        t1_stats_safe = {
            **t1_stats_agg,
            "confidential_filter_applied": True,
            "excluded_confidential_or_masked": _redact_small_count(
                int(t1_stats_agg["excluded_confidential_or_masked"])
            ),
        }

        # County composition summary (aggregate only, zero PII).
        county_summary: dict[str, dict[str, int]] = {}
        for cid, (fips, cname) in sorted(counties.items()):
            c_t0 = [r for r in t0 if r.county_id == cid]
            c_t1 = [r for r in t1 if r.county_id == cid]
            county_summary[fips] = {
                "county_id": cid,
                "county_name": cname,
                "t0_active_inactive": len(c_t0),
                "t1_all_status": len(c_t1),
                "t0_black": sum(1 for r in c_t0 if r.race_cat == "BLACK"),
                "t0_hispanic": sum(1 for r in c_t0 if r.race_cat == "HISPANIC"),
                "t0_white": sum(1 for r in c_t0 if r.race_cat == "WHITE"),
                "t0_asian": sum(1 for r in c_t0 if r.race_cat == "ASIAN"),
            }
    finally:
        secure_shred_dir(stage_root)

    assert not stage_root.exists(), f"Ephemeral staging dir survived cleanup: {stage_root}"
    free_after_gib = assert_disk_headroom(Path("/private/tmp"), min_free_gib=20.0)

    fuzzy_pass = bool(eval_tf["kill_gate"]["pass"])
    birdie_pass = bool(bisg_birdie["kill_gate"]["birdie_em_pass"])

    receipt: dict[str, Any] = {
        "oracle_id": "w1_d6_nc_two_snapshot_linkage_and_birdie_oracle",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "total_runtime_sec": round(time.monotonic() - started, 2),
        "sources": {
            "t0_snapshot_url": f"{NC_S3_BASE}/{t0_key}",
            "t0_snapshot_date": t0_date,
            "t0_zip_sha256": t0_sha,
            "t1_county_zip_pattern": f"{NC_S3_BASE}/data/ncvoter{{county_id}}.zip",
            "t1_last_modified_header": t1_last_modified,
            "t1_county_zip_sha256": t1_hashes,
            "census_2010_surnames_url": CENSUS_2010_SURNAMES_URL,
            "census_2010_surnames_sha256": census_sha,
            "census_surnames_loaded": len(surname_probs),
            "external_census_2020_county_vap_artifact": Path(county_vap_parquet).name,
            "external_census_2020_county_vap_sha256": vap_parquet_sha,
        },
        "sample_design": {
            "state_abbr": "NC",
            "county_count": len(counties),
            "counties": county_summary,
            "t0_stream_stats": t0_stats_safe,
            "t1_stream_stats": t1_stats_safe,
            "t0_dedup_active_inactive_voters": len(t0),
            "t1_dedup_all_status_voters": len(t1),
        },
        "linkage_benchmarks": {
            "method_a_exact_voter_hmac": eval_hmac,
            "method_b_naive_jaro_winkler": eval_naive,
            "method_c_tf_jw_forename_cluster": eval_tf,
        },
        "bisg_birdie_validation": bisg_birdie,
        "kill_gate_summary": {
            "thresholds": {
                "max_hispanic_or_black_missed_match_gap_pp": KILL_MAX_RACE_GAP_PP,
                "max_fmr_pct": KILL_MAX_FMR_PCT,
                "max_birdie_mae_pp": KILL_MAX_BIRDIE_MAE_PP,
            },
            "exact_voter_hmac_pass": bool(eval_hmac["kill_gate"]["pass"]),
            "naive_jw_pass": bool(eval_naive["kill_gate"]["pass"]),
            "tf_jw_cluster_fuzzy_pass": fuzzy_pass,
            "raw_bisg_pass": bool(bisg_birdie["kill_gate"]["raw_bisg_pass"]),
            "birdie_em_pass": birdie_pass,
            "recommended_wave2_linkage_policy": (
                "exact_voter_hmac_primary_with_tf_cluster_fuzzy_fallback_cleared"
                if fuzzy_pass
                else "exact_voter_hmac_only_KILL_fuzzy_matching"
            ),
            "recommended_wave2_birdie_policy": (
                "birdie_em_cleared_for_race_free_states"
                if birdie_pass
                else "KILL_birdie_race_disparity_publishing_self_reported_only"
            ),
        },
        "pii_and_disk_safety": {
            "raw_files_retained": 0,
            "ephemeral_stage_dir_removed": not stage_root.exists(),
            "shredded_temp_files": shredded_files,
            "disk_free_before_gib": round(free_before_gib, 2),
            "disk_free_min_observed_gib": round(min_free_seen_gib, 2),
            "disk_free_after_gib": round(free_after_gib, 2),
        },
    }

    target = Path(output_json).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(receipt, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    os.chmod(target, 0o644)
    return receipt


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Run Wave 1 ephemeral 2-snapshot NC S3 linkage & BISG/BIRDiE oracle "
            "(strictly zero raw voter-file retention)."
        )
    )
    p.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Output path for aggregate zero-PII JSON oracle report.",
    )
    p.add_argument(
        "--county-vap-parquet",
        type=Path,
        required=True,
        help="External Census 2020 P.L. 94-171 county VAP Parquet for blind BISG priors.",
    )
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    res = run_oracle(args.output, county_vap_parquet=args.county_vap_parquet)
    print(json.dumps(res["kill_gate_summary"], indent=2))
    print(json.dumps(res["pii_and_disk_safety"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
