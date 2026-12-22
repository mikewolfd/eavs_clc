"""Kuriwaki et al. (2020) Standardized Cast Vote Records Tier C stream-and-shred connector.

Streams Harvard Dataverse ``doi:10.7910/DVN/PQQ3KV`` v3.0 (``548.5 MB`` zero-Guestbook
``cvrs.zip`` covering 42.7M ballots across 20 states as a Hive-partitioned Parquet database
``state=<STATE>/county_name=<COUNTY>/part-*.parquet``, with fallback CSV-member support)
member-by-member straight from the ZIP archive into compact county x state x contest
(``president``, ``us_senate``, ``us_house``) ballot counts, undervotes, overvotes, split-ticket
rates, and residual-vote rates, then immediately shreds the ``548.5 MB`` ZIP after receipt
verification.

Harvard Dataverse & Tier C safety guardrails:
1. **Strict Dataverse pacing (`>= 1.5s`):** Enforces a minimum delay of ``1.5`` seconds between
   consecutive Dataverse HTTP requests (rejecting ``sleep_seconds < 1.5``).
2. **HTTP 206 & XHTML throttle rejection:** Fails closed on HTTP ``206 Partial Content`` (or any
   non-200 status) AND rejects ``application/xhtml+xml`` / ``text/html`` throttle pages on both
   response headers and first-chunk payload bytes.
3. **Disk headroom guard:** Calls ``assert_disk_headroom(..., min_free_gib=20.0)`` BEFORE
   downloading the ``548.5 MB`` archive.
4. **Member-by-member streaming & immediate shredding:** Processes strictly ONE county partition
   at a time directly from ``zipfile.ZipFile.open()`` (never extracting the archive to disk),
   verifies the output Parquet + sibling ``.sha256.json`` receipt via
   :func:`companions.common.verify_parquet_receipt`, and immediately unlinks ``cvrs.zip`` when
   ``shred_raw=True``.
5. **Fail-closed `offline=True` & zero PII:** In ``offline=True`` mode, verifies and reuses the
   receipt-backed Parquet with zero HTTP traffic. Never emits ballot-level ``cvr_id`` records.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
import csv
from hashlib import sha256
import io
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any
from urllib import parse
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    normalize_county_fips,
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
)
from eavs.cvap import STATE_FIPS_TO_META
from eavs.download import DEFAULT_USER_AGENT, build_http_client
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256

CONNECTOR_NAME: str = "cvr_stream_kuriwaki"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "cvr/kuriwaki"

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
KURIWAKI_DOI: str = "doi:10.7910/DVN/PQQ3KV"
KURIWAKI_VERSION: str = "3.0"
KURIWAKI_ZIP_FILENAME: str = "cvrs.zip"
KURIWAKI_PARQUET_NAME: str = "kuriwaki_2020_cvr_county.parquet"

MIN_DATAVERSE_SLEEP_SECONDS: float = 1.5
DEFAULT_DATAVERSE_SLEEP_SECONDS: float = 1.5
FEDERAL_CONTESTS: tuple[str, ...] = ("president", "us_senate", "us_house")

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_XHTML_THROTTLE_MARKERS: tuple[bytes, ...] = (
    b"application/xhtml+xml",
    b"http://www.w3.org/1999/xhtml",
    b"<!doctype html",
    b"<html",
    b"cf-mitigated",
    b"just a moment",
    b"too many requests",
)
_HIVE_STATE_RE = re.compile(r"(?:^|/)state=([^/]+)", re.IGNORECASE)
_HIVE_COUNTY_RE = re.compile(r"(?:^|/)county_name=([^/]+)", re.IGNORECASE)

_STATE_NAME_TO_ABBR: dict[str, str] = {
    name.upper(): abbr for abbr, name in STATE_FIPS_TO_META.values()
}
_STATE_NAME_TO_ABBR.update(
    {
        "DISTRICT OF COLUMBIA": "DC",
        "WASHINGTON DC": "DC",
        "WASHINGTON, D.C.": "DC",
    }
)
_VALID_STATE_ABBRS: frozenset[str] = frozenset(STATE_FIPS_TO_ABBR.values())

_UNDERVOTE_TOKENS: frozenset[str] = frozenset(
    {"UNDERVOTE", "UNDER VOTE", "UNDERVOTES", "BLANK", "NO VOTE", "NONE"}
)
_OVERVOTE_TOKENS: frozenset[str] = frozenset({"OVERVOTE", "OVER VOTE", "OVERVOTES"})
_DEM_PARTY_TOKENS: frozenset[str] = frozenset({"DEM", "DEMOCRAT", "DEMOCRATIC", "D"})
_REP_PARTY_TOKENS: frozenset[str] = frozenset({"REP", "REPUBLICAN", "R"})

KURIWAKI_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("contest", pa.string()),
    ("ballots_cast", pa.int64()),
    ("valid_votes", pa.int64()),
    ("undervotes", pa.int64()),
    ("overvotes", pa.int64()),
    ("residual_votes", pa.int64()),
    ("dem_votes", pa.int64()),
    ("rep_votes", pa.int64()),
    ("other_votes", pa.int64()),
    ("two_party_paired_ballots", pa.int64()),
    ("split_ticket_ballots", pa.int64()),
    ("undervote_rate", pa.float64()),
    ("overvote_rate", pa.float64()),
    ("residual_vote_rate", pa.float64()),
    ("split_ticket_rate", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "kuriwaki_2020_cvr_county": build_state_admin_spec(
        dataset_id="cvr_kuriwaki_2020_county",
        table_name="kuriwaki_2020_cvr_county",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "county_name", "contest"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Join Kuriwaki 2020 CVR county aggregates via Census 2020 county_fips_2020 "
                    "to single-PK dim_county_2020 (preserves 2020 geography)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "Covers 42.7M standardized 2020 general election cast vote records across 20 states "
            "from Harvard Dataverse doi:10.7910/DVN/PQQ3KV v3.0 (not a complete 50-state census).",
            "split_ticket_rate compares major-party (DEM vs REP) choices on the same ballot "
            "between president and us_house/us_senate.",
            "Transient 548.5 MB cvrs.zip is streamed member-by-member and shredded immediately "
            "after receipt verification when shred_raw=True.",
        ),
        description=(
            "Kuriwaki et al. 2020 Standardized Cast Vote Records county x state x federal contest "
            "(president, us_senate, us_house) residual-vote and split-ticket aggregates."
        ),
    ),
}


class _DataversePacer:
    """Enforce `>= 1.5s` pacing between consecutive Harvard Dataverse requests."""

    def __init__(
        self,
        sleep_seconds: float = DEFAULT_DATAVERSE_SLEEP_SECONDS,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if sleep_seconds < MIN_DATAVERSE_SLEEP_SECONDS:
            raise ValueError(
                f"Dataverse pacing sleep_seconds must be >= {MIN_DATAVERSE_SLEEP_SECONDS}, "
                f"got {sleep_seconds!r}."
            )
        self.sleep_seconds = float(sleep_seconds)
        self._sleeper = sleeper
        self._requests_made = 0

    def before_request(self) -> None:
        if self._requests_made > 0:
            self._sleeper(self.sleep_seconds)
        self._requests_made += 1


def assert_not_dataverse_throttle(
    *,
    content_type: str = "",
    head_bytes: bytes = b"",
    url: str = "",
) -> None:
    """Fail closed if Dataverse returns an XHTML/HTML throttle or maintenance page."""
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


def normalize_kuriwaki_state(raw: str | None) -> str | None:
    """Normalize Kuriwaki state name or abbreviation to 2-letter uppercase `State_Abbr`."""
    if raw is None or pd.isna(raw):
        return None
    text = parse.unquote(str(raw)).strip().upper()
    if not text:
        return None
    if text in _VALID_STATE_ABBRS:
        return text
    if text in _STATE_NAME_TO_ABBR:
        return _STATE_NAME_TO_ABBR[text]
    return None


def map_federal_office(raw_office: str | None) -> str | None:
    """Map Kuriwaki `office` string onto `president`, `us_senate`, `us_house`, or None."""
    if raw_office is None or pd.isna(raw_office):
        return None
    text = re.sub(r"\s+", " ", str(raw_office).strip()).upper()
    if not text:
        return None
    if text in {"US PRESIDENT", "U.S. PRESIDENT", "PRESIDENT", "PRESIDENT AND VICE PRESIDENT"}:
        return "president"
    if text.startswith("US PRESIDENT") or text.startswith("U.S. PRESIDENT"):
        return "president"
    if text in {
        "US SENATE",
        "U.S. SENATE",
        "US SENATOR",
        "U.S. SENATOR",
        "UNITED STATES SENATE",
        "UNITED STATES SENATOR",
    } or text.startswith(("US SENATE ", "U.S. SENATE ", "US SENATOR ", "U.S. SENATOR ")):
        return "us_senate"
    if text in {
        "US HOUSE",
        "U.S. HOUSE",
        "US REPRESENTATIVE",
        "U.S. REPRESENTATIVE",
        "REPRESENTATIVE IN CONGRESS",
        "UNITED STATES HOUSE",
    } or text.startswith(("US HOUSE ", "U.S. HOUSE ", "US REPRESENTATIVE ")):
        return "us_house"
    return None


def _normalize_party_bucket(raw_party: str | None) -> str:
    if raw_party is None or pd.isna(raw_party):
        return "OTHER"
    tok = str(raw_party).strip().upper()
    if tok in _DEM_PARTY_TOKENS:
        return "DEM"
    if tok in _REP_PARTY_TOKENS:
        return "REP"
    return "OTHER"


def resolve_kuriwaki_zip_file(
    *,
    client: httpx.Client,
    pacer: _DataversePacer | None = None,
    doi: str = KURIWAKI_DOI,
    dataverse_base_url: str = DATAVERSE_BASE_URL,
    timeout: float = 60.0,
) -> dict[str, Any]:
    """Resolve `cvrs.zip` file ID and download URL from Harvard Dataverse metadata API."""
    meta_url = f"{dataverse_base_url.rstrip('/')}/api/datasets/:persistentId/"
    if pacer is not None:
        pacer.before_request()
    resp = client.get(meta_url, params={"persistentId": doi}, timeout=timeout)
    if resp.status_code == 206:
        raise ValueError(
            f"Rejected Dataverse HTTP 206 Partial Content on metadata lookup for {doi}."
        )
    resp.raise_for_status()
    if resp.status_code != 200:
        raise ValueError(f"Expected HTTP 200 from Dataverse metadata API, got {resp.status_code}.")
    assert_not_dataverse_throttle(
        content_type=resp.headers.get("content-type", ""),
        head_bytes=resp.content[:1024],
        url=str(resp.url),
    )
    payload = resp.json()
    files = (
        payload.get("data", {}).get("latestVersion", {}).get("files", [])
        if isinstance(payload, dict)
        else []
    )
    for entry in files:
        if not isinstance(entry, Mapping):
            continue
        df_meta = entry.get("dataFile")
        if not isinstance(df_meta, Mapping):
            continue
        fname = str(df_meta.get("filename") or "").strip()
        if fname.lower() == KURIWAKI_ZIP_FILENAME or fname.lower().endswith(".zip"):
            fid = int(df_meta["id"])
            return {
                "file_id": fid,
                "filename": fname,
                "filesize": int(df_meta.get("filesize") or 0),
                "download_url": (f"{dataverse_base_url.rstrip('/')}/api/access/datafile/{fid}"),
            }
    raise ValueError(f"Dataverse dataset {doi} does not list {KURIWAKI_ZIP_FILENAME!r}.")


def _stream_download_dataverse_zip(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    pacer: _DataversePacer | None = None,
    timeout: float = 600.0,
) -> tuple[Path, str]:
    """Stream-download `cvrs.zip` rejecting HTTP 206, XHTML throttles, and non-ZIP payloads."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    if pacer is not None:
        pacer.before_request()

    logger.info(f"Streaming Kuriwaki Dataverse ZIP {url} -> {target}")
    tmp_path: Path | None = None
    hasher = sha256()
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            if resp.status_code == 206:
                raise ValueError(
                    f"Rejected Dataverse HTTP 206 Partial Content for {resp.url}; "
                    "full HTTP 200 download is required."
                )
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for Dataverse ZIP {resp.url}, got HTTP {resp.status_code}."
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
                first = True
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    if first:
                        assert_not_dataverse_throttle(
                            content_type=ctype,
                            head_bytes=chunk[:1024],
                            url=str(resp.url),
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


def _aggregate_single_county_federal_df(
    df: pd.DataFrame,
    *,
    state_abbr: str,
    county_name: str,
    county_fips: str | None,
) -> list[dict[str, Any]]:
    """Aggregate one county's federal CVR rows into contest counts + ballot split-ticket rates."""
    if df.empty:
        return []

    work = df.copy()
    work["contest"] = work["office"].map(map_federal_office)
    work = work[work["contest"].notna()].copy()
    if work.empty:
        return []

    work["cvr_id_str"] = work["cvr_id"].astype(str).str.strip()
    if "district" in work.columns:
        work["district_key"] = work["district"].fillna("").astype(str).str.strip()
    else:
        work["district_key"] = ""
    work["cand_up"] = work["candidate"].fillna("").astype(str).str.strip().str.upper()
    work["party_up"] = (
        work["party"].fillna("").astype(str).str.strip().str.upper()
        if "party" in work.columns
        else ""
    )

    is_under = work["cand_up"].isin(_UNDERVOTE_TOKENS) | (work["party_up"] == "UNDERVOTE")
    is_over = work["cand_up"].isin(_OVERVOTE_TOKENS) | (work["party_up"] == "OVERVOTE")
    is_valid = (~is_under) & (~is_over) & (work["cand_up"] != "")

    work["is_under"] = is_under
    work["is_over"] = is_over
    work["is_valid"] = is_valid
    work["party_bucket"] = work["party_up"].map(_normalize_party_bucket)

    # Collapse per (cvr_id, contest, district_key) so multiple valid marks in a single Vote-For-1
    # federal race count as an overvote (and GA regular + special Senate districts stay separate).
    work = work.drop_duplicates(
        subset=["cvr_id_str", "contest", "district_key", "cand_up", "party_bucket"]
    )

    # Fast split: identify keys appearing >1 time (rare overvote / multi-row ballots) vs unique keys
    key_cols = ["cvr_id_str", "contest", "district_key"]
    dup_mask = work.duplicated(subset=key_cols, keep=False)

    if not dup_mask.any():
        ballot_df = work.loc[
            :,
            [
                "cvr_id_str",
                "contest",
                "district_key",
                "is_valid",
                "is_under",
                "is_over",
                "party_bucket",
            ],
        ].copy()
        ballot_df["status"] = "under"
        ballot_df.loc[ballot_df["is_valid"], "status"] = "valid"
        ballot_df.loc[ballot_df["is_over"], "status"] = "over"
        ballot_df.loc[ballot_df["status"] != "valid", "party_bucket"] = "NONE"
    else:
        single_df = work.loc[
            ~dup_mask,
            [
                "cvr_id_str",
                "contest",
                "district_key",
                "is_valid",
                "is_under",
                "is_over",
                "party_bucket",
            ],
        ].copy()
        single_df["status"] = "under"
        single_df.loc[single_df["is_valid"], "status"] = "valid"
        single_df.loc[single_df["is_over"], "status"] = "over"
        single_df.loc[single_df["status"] != "valid", "party_bucket"] = "NONE"

        multi = work.loc[dup_mask]
        agg_rows: list[dict[str, Any]] = []
        for (cid_s, cont, dist_k), grp in multi.groupby(key_cols, sort=False):
            n_valid = int(grp["is_valid"].sum())
            has_over = bool(grp["is_over"].any())
            if has_over or n_valid > 1:
                status = "over"
                pbucket = "NONE"
            elif n_valid == 1:
                status = "valid"
                pbucket = str(grp.loc[grp["is_valid"], "party_bucket"].iloc[0])
            else:
                status = "under"
                pbucket = "NONE"
            agg_rows.append(
                {
                    "cvr_id_str": cid_s,
                    "contest": cont,
                    "district_key": dist_k,
                    "status": status,
                    "party_bucket": pbucket,
                }
            )
        multi_df = pd.DataFrame(agg_rows)
        ballot_df = pd.concat(
            [
                single_df.loc[
                    :, ["cvr_id_str", "contest", "district_key", "status", "party_bucket"]
                ],
                multi_df,
            ],
            ignore_index=True,
        )

    # Major-party per-ballot maps for split-ticket calculation
    major = ballot_df[
        (ballot_df["status"] == "valid") & ballot_df["party_bucket"].isin({"DEM", "REP"})
    ]
    pres_major = (
        major.loc[major["contest"] == "president", ["cvr_id_str", "party_bucket"]]
        .drop_duplicates(subset=["cvr_id_str"], keep="first")
        .rename(columns={"party_bucket": "pres_party"})
    )
    house_major = (
        major.loc[major["contest"] == "us_house", ["cvr_id_str", "party_bucket"]]
        .drop_duplicates(subset=["cvr_id_str"], keep="first")
        .rename(columns={"party_bucket": "house_party"})
    )
    senate_major = (
        major.loc[major["contest"] == "us_senate", ["cvr_id_str", "party_bucket"]]
        .drop_duplicates(subset=["cvr_id_str"], keep="first")
        .rename(columns={"party_bucket": "senate_party"})
    )

    out_rows: list[dict[str, Any]] = []
    for contest in FEDERAL_CONTESTS:
        cdf = ballot_df[ballot_df["contest"] == contest]
        if cdf.empty:
            continue
        ballots_cast = int(len(cdf))
        valid_mask = cdf["status"] == "valid"
        valid_votes = int(valid_mask.sum())
        undervotes = int((cdf["status"] == "under").sum())
        overvotes = int((cdf["status"] == "over").sum())
        residual = undervotes + overvotes

        valid_only = cdf.loc[valid_mask]
        dem_votes = int((valid_only["party_bucket"] == "DEM").sum())
        rep_votes = int((valid_only["party_bucket"] == "REP").sum())
        other_votes = int((valid_only["party_bucket"] == "OTHER").sum())

        # Split-ticket calculation against major-party benchmark
        paired = 0
        split = 0
        if contest == "president" and not pres_major.empty:
            down = house_major.rename(columns={"house_party": "down_party"})
            if not senate_major.empty:
                missing_sen = senate_major[
                    ~senate_major["cvr_id_str"].isin(set(down["cvr_id_str"]))
                ].rename(columns={"senate_party": "down_party"})
                if not missing_sen.empty:
                    down = pd.concat([down, missing_sen], ignore_index=True)
            if not down.empty:
                merged = pres_major.merge(down, on="cvr_id_str", how="inner")
                paired = int(len(merged))
                split = int((merged["pres_party"] != merged["down_party"]).sum())
        elif contest == "us_house" and not pres_major.empty and not house_major.empty:
            merged = house_major.merge(pres_major, on="cvr_id_str", how="inner")
            paired = int(len(merged))
            split = int((merged["house_party"] != merged["pres_party"]).sum())
        elif contest == "us_senate" and not pres_major.empty and not senate_major.empty:
            # Compare every valid major-party US Senate choice (handles regular + special)
            sen_all = major.loc[major["contest"] == "us_senate", ["cvr_id_str", "party_bucket"]]
            merged = sen_all.merge(pres_major, on="cvr_id_str", how="inner")
            paired = int(len(merged))
            split = int((merged["party_bucket"] != merged["pres_party"]).sum())

        out_rows.append(
            {
                "Year": 2020,
                "State_Abbr": state_abbr,
                "county_fips_2020": county_fips,
                "county_name": county_name,
                "contest": contest,
                "ballots_cast": ballots_cast,
                "valid_votes": valid_votes,
                "undervotes": undervotes,
                "overvotes": overvotes,
                "residual_votes": residual,
                "dem_votes": dem_votes,
                "rep_votes": rep_votes,
                "other_votes": other_votes,
                "two_party_paired_ballots": paired,
                "split_ticket_ballots": split,
                "undervote_rate": (undervotes / ballots_cast) if ballots_cast > 0 else None,
                "overvote_rate": (overvotes / ballots_cast) if ballots_cast > 0 else None,
                "residual_vote_rate": (residual / ballots_cast) if ballots_cast > 0 else None,
                "split_ticket_rate": (split / paired) if paired > 0 else None,
            }
        )
    return out_rows


def _read_parquet_member_federal(raw_bytes: bytes) -> tuple[pd.DataFrame, str | None, int]:
    """Read only federal-contest rows from one county Parquet member with column projection."""
    pf = pq.ParquetFile(io.BytesIO(raw_bytes))
    schema_names = pf.schema_arrow.names
    name_low_map = {n.lower(): n for n in schema_names}

    wanted_map: dict[str, str] = {}
    for canonical, candidates in (
        ("cvr_id", ("cvr_id", "ballot_id", "id")),
        ("office", ("office", "contest", "office_name")),
        ("district", ("district",)),
        ("candidate", ("candidate", "choice")),
        ("party", ("party", "party_detailed")),
        ("state", ("state", "state_abbr")),
        ("county_name", ("county_name", "county")),
        ("county_fips", ("county_fips", "fips", "county_fips_2020")),
    ):
        for cand in candidates:
            if cand in name_low_map:
                wanted_map[canonical] = name_low_map[cand]
                break

    if "cvr_id" not in wanted_map or "office" not in wanted_map or "candidate" not in wanted_map:
        return pd.DataFrame(), None, 0

    proj_cols = list(dict.fromkeys(wanted_map.values()))
    office_col = wanted_map["office"]
    fips_col = wanted_map.get("county_fips")
    detected_fips: str | None = None
    chunks: list[pd.DataFrame] = []
    total_rows = 0

    for batch in pf.iter_batches(batch_size=250_000, columns=proj_cols):
        total_rows += batch.num_rows
        if fips_col and detected_fips is None and batch.num_rows > 0:
            col_arr = batch.column(fips_col)
            non_null = pc.drop_null(col_arr)
            if len(non_null) > 0:
                val = str(non_null[0].as_py()).strip()
                if val:
                    detected_fips = val
        # Fast Arrow pre-filter before exact federal-office matching in map_federal_office
        off_arr = pc.utf8_upper(
            pc.utf8_trim_whitespace(pc.cast(batch.column(office_col), pa.string()))
        )
        mask = pc.match_substring_regex(off_arr, r"PRESIDENT|SENAT|HOUSE|REPRESENTATIVE")
        filtered = batch.filter(mask)
        if filtered.num_rows > 0:
            part_df = filtered.to_pandas()
            rename_dict = {src: dst for dst, src in wanted_map.items() if src in part_df.columns}
            chunks.append(part_df.rename(columns=rename_dict))

    if not chunks:
        return pd.DataFrame(), detected_fips, total_rows
    return pd.concat(chunks, ignore_index=True), detected_fips, total_rows


def _read_csv_member_federal(raw_stream: io.TextIOBase) -> tuple[pd.DataFrame, str | None, int]:
    """Stream one county CSV member filtering strictly to federal contests."""
    reader = csv.DictReader(raw_stream)
    if not reader.fieldnames:
        return pd.DataFrame(), None, 0
    low_map = {f.strip().lower(): f for f in reader.fieldnames if f}
    cvr_col = low_map.get("cvr_id") or low_map.get("ballot_id")
    off_col = low_map.get("office") or low_map.get("contest")
    cand_col = low_map.get("candidate") or low_map.get("choice")
    if not (cvr_col and off_col and cand_col):
        return pd.DataFrame(), None, 0
    dist_col = low_map.get("district")
    party_col = low_map.get("party") or low_map.get("party_detailed")
    state_col = low_map.get("state") or low_map.get("state_abbr")
    county_col = low_map.get("county_name") or low_map.get("county")
    fips_col = low_map.get("county_fips") or low_map.get("fips")

    rows: list[dict[str, Any]] = []
    detected_fips: str | None = None
    total_rows = 0
    for rec in reader:
        total_rows += 1
        if fips_col and detected_fips is None and rec.get(fips_col):
            detected_fips = str(rec[fips_col]).strip()
        off_raw = rec.get(off_col)
        if map_federal_office(off_raw) is None:
            continue
        rows.append(
            {
                "cvr_id": rec.get(cvr_col),
                "office": off_raw,
                "district": rec.get(dist_col, "") if dist_col else "",
                "candidate": rec.get(cand_col, ""),
                "party": rec.get(party_col, "") if party_col else "",
                "state": rec.get(state_col, "") if state_col else "",
                "county_name": rec.get(county_col, "") if county_col else "",
            }
        )
    return pd.DataFrame(rows), detected_fips, total_rows


def _parse_hive_state_county(member_name: str) -> tuple[str | None, str | None]:
    m_st = _HIVE_STATE_RE.search(member_name)
    m_co = _HIVE_COUNTY_RE.search(member_name)
    st = parse.unquote(m_st.group(1)).strip() if m_st else None
    co = parse.unquote(m_co.group(1)).strip() if m_co else None
    return st, co


def _resolve_county_fips(
    raw_fips: str | None,
    *,
    state_abbr: str,
    county_name: str,
    county_lookup: Mapping[tuple[str, str], str],
) -> str | None:
    if raw_fips:
        try:
            norm = normalize_county_fips(pd.Series([raw_fips])).iloc[0]
            if norm is not None and not pd.isna(norm):
                return str(norm)
        except ValueError:
            pass
    norm_co = normalize_county_name(county_name, state_abbr=state_abbr)
    return county_lookup.get((state_abbr, norm_co))


def parse_kuriwaki_cvr_zip(
    zip_path: Path,
    *,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
    max_counties: int | None = None,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Stream-parse Kuriwaki `cvrs.zip` member-by-member (Hive Parquet or CSV) into county rows."""
    src = Path(zip_path)
    if not src.is_file():
        raise FileNotFoundError(f"Missing Kuriwaki CVR ZIP: {src}")

    lookup = county_lookup or {}
    grouped_members: dict[tuple[str | None, str | None, str], list[str]] = defaultdict(list)

    with zipfile.ZipFile(src, "r") as zf:
        for member in sorted(zf.namelist()):
            if member.endswith("/") or Path(member).name.startswith("."):
                continue
            low = member.lower()
            if not (low.endswith(".parquet") or low.endswith(".csv")):
                continue
            st_hive, co_hive = _parse_hive_state_county(member)
            kind = "parquet" if low.endswith(".parquet") else "csv"
            group_key = (
                (st_hive, co_hive, kind)
                if (st_hive is not None and co_hive is not None)
                else (None, member, kind)
            )
            grouped_members[group_key].append(member)

        if not grouped_members:
            raise ValueError(f"No .parquet or .csv CVR members found inside {src}.")

        all_rows: list[dict[str, Any]] = []
        counties_processed = 0
        members_read = 0
        raw_rows_scanned = 0

        for (st_hive, co_hive, kind), members in sorted(
            grouped_members.items(), key=lambda kv: (kv[0][0] or "", kv[0][1] or "", kv[0][2])
        ):
            if max_counties is not None and counties_processed >= max_counties:
                break

            part_frames: list[pd.DataFrame] = []
            detected_fips: str | None = None
            for member in members:
                members_read += 1
                if kind == "parquet":
                    raw_bytes = zf.read(member)
                    part_df, fips_hit, n_rows = _read_parquet_member_federal(raw_bytes)
                    del raw_bytes
                else:
                    with zf.open(member, "r") as bin_fh:
                        with io.TextIOWrapper(
                            bin_fh, encoding="utf-8-sig", errors="replace", newline=""
                        ) as txt_fh:
                            part_df, fips_hit, n_rows = _read_csv_member_federal(txt_fh)
                raw_rows_scanned += n_rows
                if fips_hit and detected_fips is None:
                    detected_fips = fips_hit
                if not part_df.empty:
                    part_frames.append(part_df)

            if not part_frames:
                continue
            county_df = pd.concat(part_frames, ignore_index=True)
            del part_frames

            if st_hive is not None and co_hive is not None:
                st_abbr = normalize_kuriwaki_state(st_hive)
                if not st_abbr:
                    continue
                co_clean = co_hive.strip().upper()
                fips = _resolve_county_fips(
                    detected_fips,
                    state_abbr=st_abbr,
                    county_name=co_clean,
                    county_lookup=lookup,
                )
                all_rows.extend(
                    _aggregate_single_county_federal_df(
                        county_df,
                        state_abbr=st_abbr,
                        county_name=co_clean,
                        county_fips=fips,
                    )
                )
                counties_processed += 1
            else:
                # Flat file containing state/county_name columns inside rows
                if "state" not in county_df.columns or "county_name" not in county_df.columns:
                    continue
                for (st_val, co_val), sub_df in county_df.groupby(
                    ["state", "county_name"], sort=True
                ):
                    st_abbr = normalize_kuriwaki_state(str(st_val))
                    if not st_abbr:
                        continue
                    co_clean = str(co_val).strip().upper()
                    sub_fips = (
                        str(sub_df["county_fips"].dropna().iloc[0])
                        if "county_fips" in sub_df.columns
                        and not sub_df["county_fips"].dropna().empty
                        else detected_fips
                    )
                    fips = _resolve_county_fips(
                        sub_fips,
                        state_abbr=st_abbr,
                        county_name=co_clean,
                        county_lookup=lookup,
                    )
                    all_rows.extend(
                        _aggregate_single_county_federal_df(
                            sub_df,
                            state_abbr=st_abbr,
                            county_name=co_clean,
                            county_fips=fips,
                        )
                    )
                    counties_processed += 1
            del county_df

    out_df = apply_arrow_schema(pd.DataFrame(all_rows), KURIWAKI_COUNTY_SCHEMA)
    if not out_df.empty:
        out_df = out_df.sort_values(
            ["State_Abbr", "county_name", "contest"], kind="mergesort"
        ).reset_index(drop=True)
    return out_df, {
        "counties_processed": counties_processed,
        "members_read": members_read,
        "raw_rows_scanned": raw_rows_scanned,
        "output_rows": len(out_df),
    }


def stream_kuriwaki_cvr(
    *,
    data_dir: Path | None = None,
    local_zip_path: Path | None = None,
    bridge_df: pd.DataFrame | None = None,
    doi: str = KURIWAKI_DOI,
    dataverse_base_url: str = DATAVERSE_BASE_URL,
    sleep_seconds: float = DEFAULT_DATAVERSE_SLEEP_SECONDS,
    sleeper: Callable[[float], None] = time.sleep,
    shred_raw: bool = True,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    max_counties: int | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 600.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Stream-and-shred Kuriwaki 2020 Standardized CVRs (`cvrs.zip`) into Tier C county Parquet.

    In ``offline=True`` mode (without ``local_zip_path``), verifies and reuses the existing
    receipt-backed Parquet via :func:`companions.common.verify_parquet_receipt` with zero HTTP.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / KURIWAKI_PARQUET_NAME

    if offline and local_zip_path is None:
        verify_parquet_receipt(out_pq)
        return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)

    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)
    county_lookup = load_eavs_county_lookup(data_dir, bridge_df=bridge_df)

    raw_sha_map: dict[str, str] = {}
    source_urls: list[str] = []
    managed_zip: Path | None = None

    if local_zip_path is not None:
        zpath = Path(local_zip_path)
        raw_sha_map[zpath.name] = file_sha256(zpath)
        source_urls.append(f"local://{zpath.name}")
        df, stats = parse_kuriwaki_cvr_zip(
            zpath, county_lookup=county_lookup, max_counties=max_counties
        )
        if shred_raw and zpath.resolve().is_relative_to(paths.raw_dir.resolve()):
            managed_zip = zpath
    else:
        pacer = _DataversePacer(sleep_seconds=sleep_seconds, sleeper=sleeper)
        zip_dest = paths.raw_dir / KURIWAKI_ZIP_FILENAME
        with build_http_client(transport=transport) as client:
            client.headers["User-Agent"] = DEFAULT_USER_AGENT
            meta = resolve_kuriwaki_zip_file(
                client=client,
                pacer=pacer,
                doi=doi,
                dataverse_base_url=dataverse_base_url,
                timeout=min(timeout, 60.0),
            )
            dl_url = str(meta["download_url"])
            source_urls.extend(
                [f"{dataverse_base_url.rstrip('/')}/dataset.xhtml?persistentId={doi}", dl_url]
            )
            try:
                downloaded, raw_sha = _stream_download_dataverse_zip(
                    dl_url,
                    zip_dest,
                    client=client,
                    pacer=pacer,
                    timeout=timeout,
                )
                raw_sha_map[KURIWAKI_ZIP_FILENAME] = raw_sha
                df, stats = parse_kuriwaki_cvr_zip(
                    downloaded, county_lookup=county_lookup, max_counties=max_counties
                )
                if shred_raw:
                    managed_zip = downloaded
            except BaseException:
                if shred_raw:
                    zip_dest.unlink(missing_ok=True)
                raise

    target, rec = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta={"doi": doi, "shred_raw": bool(shred_raw), **stats},
    )
    verify_parquet_receipt(target)
    if managed_zip is not None:
        managed_zip.unlink(missing_ok=True)
        logger.info(f"Shredded transient raw archive {managed_zip} after receipt verification.")
    logger.success(
        f"Saved {len(df):,} Kuriwaki 2020 CVR county x contest rows "
        f"({stats['counties_processed']:,} counties) to {target}."
    )
    return df, target, rec


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-and-shred Kuriwaki 2020 Standardized CVRs from Harvard Dataverse."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory override.")
    parser.add_argument(
        "--local-zip",
        type=Path,
        default=None,
        help="Optional local cvrs.zip path to parse without downloading.",
    )
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=DEFAULT_DATAVERSE_SLEEP_SECONDS,
        help=f"Minimum delay between Dataverse requests (>= {MIN_DATAVERSE_SLEEP_SECONDS}s).",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain downloaded 548.5 MB cvrs.zip instead of shredding after verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify and reuse receipt-backed Parquet with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    stream_kuriwaki_cvr(
        data_dir=args.data_dir,
        local_zip_path=args.local_zip,
        sleep_seconds=args.sleep_seconds,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DATAVERSE_BASE_URL",
    "DEFAULT_DATAVERSE_SLEEP_SECONDS",
    "ENTITY_GRAIN",
    "FEDERAL_CONTESTS",
    "KURIWAKI_COUNTY_SCHEMA",
    "KURIWAKI_DOI",
    "KURIWAKI_PARQUET_NAME",
    "KURIWAKI_VERSION",
    "KURIWAKI_ZIP_FILENAME",
    "MIN_DATAVERSE_SLEEP_SECONDS",
    "assert_not_dataverse_throttle",
    "map_federal_office",
    "normalize_kuriwaki_state",
    "parse_kuriwaki_cvr_zip",
    "resolve_kuriwaki_zip_file",
    "stream_kuriwaki_cvr",
]

if __name__ == "__main__":
    main()
