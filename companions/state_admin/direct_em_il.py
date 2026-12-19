"""Tier A connector for Chicago/Cook SODA precincts and Chicago Elections Archive (1983-2023).

Combines:
1. City of Chicago SODA precincts (``i8fv-xe4b.json``, Chicago PLACE ``1703114000``).
2. Suburban Cook County SODA precincts (``k7sw-w3b8.json``, Cook County ``17031``).
3. Graduated zero-WAF Chicago Elections Archive index (``chicagoelectionsarchive.org/download/``)
   and static gzipped CSVs on ``chicago-elections-archive.us-east-1.linodeobjects.com/results/``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import gzip
import io
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_socrata_paginated,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import build_state_admin_spec
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import (
    apply_arrow_schema,
    apply_default_file_mode,
    clean_opt_str_scalar,
    file_sha256,
    write_text_atomic,
)

CONNECTOR_NAME: str = "state_admin_il_chicago_cook"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/il"

IL_COOK_COUNTY_FIPS: str = "17031"
IL_CHICAGO_PLACE_FIPS: str = "1703114000"

CHICAGO_PRECINCTS_SODA_URL: str = "https://data.cityofchicago.org/resource/i8fv-xe4b.json"
COOK_PRECINCTS_SODA_URL: str = "https://datacatalog.cookcountyil.gov/resource/k7sw-w3b8.json"
CHICAGO_ARCHIVE_INDEX_URL: str = "https://chicagoelectionsarchive.org/download/"
CHICAGO_ARCHIVE_LINODE_BASE: str = (
    "https://chicago-elections-archive.us-east-1.linodeobjects.com/results"
)

_GZIP_MAGIC: bytes = b"\x1f\x8b"
_ARCHIVE_SCRIPT_RE = re.compile(r"<script[^>]*>(.*?)</script>", re.DOTALL | re.IGNORECASE)
_SOFT_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)

IL_PRECINCTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("authority", pa.string()),
    ("jurisdiction_fips_10", pa.string()),
    ("precinct_id", pa.string()),
    ("ward", pa.string()),
    ("precinct", pa.string()),
    ("township_name", pa.string()),
    ("precinct_name", pa.string()),
    ("centroid_lon", pa.float64()),
    ("centroid_lat", pa.float64()),
)

IL_CHICAGO_ARCHIVE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_fips_10", pa.string()),
    ("election_id", pa.string()),
    ("election_date", pa.string()),
    ("election_label", pa.string()),
    ("race_id", pa.string()),
    ("race_label", pa.string()),
    ("ward_precinct", pa.string()),
    ("ward", pa.string()),
    ("precinct", pa.string()),
    ("candidate_or_metric", pa.string()),
    ("votes", pa.int64()),
    ("registered_voters", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("turnout_pct", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "il_chicago_cook_precincts": build_state_admin_spec(
        dataset_id="loc_il_chicago_cook_precincts",
        table_name="il_chicago_cook_precincts",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("authority", "precinct_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Cook County FIPS 17031 (Chicago Board 1703114000 + Suburban Cook).",
            ),
        ),
        description="Combined Chicago (i8fv-xe4b) and Suburban Cook County (k7sw-w3b8) precincts.",
    ),
    "il_chicago_archive_results": build_state_admin_spec(
        dataset_id="loc_il_chicago_elections_archive",
        table_name="il_chicago_archive_results",
        tier="A",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("election_id", "race_id", "ward_precinct", "candidate_or_metric"),
        caveats=(
            "Chicago Elections Archive spans 1983-2023 (frozen at 2023; ideal for 2016-2022 EAVS).",
        ),
        description="Chicago Elections Archive precinct turnout & race results (Linode S3).",
    ),
}


@dataclass(frozen=True)
class IlBuildResult:
    """Artifacts produced by `build_il_chicago_cook`."""

    paths: CompanionPaths
    precincts_parquet: Path
    archive_parquet: Path
    row_counts: dict[str, int]


def _geom_centroid(geom: object) -> tuple[float | None, float | None]:
    if not isinstance(geom, Mapping):
        return None, None
    coords = geom.get("coordinates")
    xs: list[float] = []
    ys: list[float] = []

    def _walk(obj: Any) -> None:
        if isinstance(obj, (list, tuple)) and obj:
            if isinstance(obj[0], (int, float)) and len(obj) >= 2:
                xs.append(float(obj[0]))
                ys.append(float(obj[1]))
            else:
                for item in obj:
                    _walk(item)

    _walk(coords)
    if not xs:
        return None, None
    return (min(xs) + max(xs)) / 2.0, (min(ys) + max(ys)) / 2.0


def parse_chicago_cook_precincts(
    chicago_rows: Sequence[Mapping[str, Any]],
    cook_rows: Sequence[Mapping[str, Any]],
) -> pd.DataFrame:
    """Normalize Chicago (`i8fv-xe4b`) and Suburban Cook (`k7sw-w3b8`) SODA precinct feeds."""
    records: list[dict[str, Any]] = []
    for row in chicago_rows:
        wp = clean_opt_str_scalar(row.get("ward_precinct"))
        ward = clean_opt_str_scalar(row.get("ward")) or ""
        prec = clean_opt_str_scalar(row.get("precinct")) or ""
        pid = wp or f"{ward.zfill(2)}{prec.zfill(3)}"
        lon, lat = _geom_centroid(row.get("the_geom"))
        records.append(
            {
                "State_Abbr": "IL",
                "county_fips_2022": IL_COOK_COUNTY_FIPS,
                "county_fips_2020": IL_COOK_COUNTY_FIPS,
                "authority": "CHICAGO_BOE",
                "jurisdiction_fips_10": IL_CHICAGO_PLACE_FIPS,
                "precinct_id": pid,
                "ward": ward,
                "precinct": prec,
                "township_name": "CHICAGO",
                "precinct_name": f"Ward {ward} Precinct {prec}".strip(),
                "centroid_lon": lon,
                "centroid_lat": lat,
            }
        )
    for row in cook_rows:
        pid = clean_opt_str_scalar(row.get("precinctid") or row.get("objectid")) or ""
        lon, lat = _geom_centroid(row.get("the_geom"))
        records.append(
            {
                "State_Abbr": "IL",
                "county_fips_2022": IL_COOK_COUNTY_FIPS,
                "county_fips_2020": IL_COOK_COUNTY_FIPS,
                "authority": "COOK_COUNTY_CLERK",
                "jurisdiction_fips_10": f"{IL_COOK_COUNTY_FIPS}00000",
                "precinct_id": pid,
                "ward": clean_opt_str_scalar(row.get("township_number")) or "",
                "precinct": clean_opt_str_scalar(row.get("precinct_number")) or "",
                "township_name": clean_opt_str_scalar(row.get("township_name")),
                "precinct_name": clean_opt_str_scalar(row.get("name")),
                "centroid_lon": lon,
                "centroid_lat": lat,
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["authority", "precinct_id"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, IL_PRECINCTS_SCHEMA)


def parse_chicago_archive_index(html: str) -> dict[str, dict[str, Any]]:
    """Extract embedded `{"elections": {...}}` catalog JSON from `/download/` HTML."""
    for script_body in _ARCHIVE_SCRIPT_RE.findall(html):
        text = script_body.strip()
        if '"elections"' not in text:
            continue
        start = text.find("{")
        end = text.rfind("}")
        if start == -1 or end <= start:
            continue
        try:
            payload = json.loads(text[start : end + 1])
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and isinstance(payload.get("elections"), dict):
            return payload["elections"]
    raise ValueError("Unable to locate embedded elections index JSON in Chicago Archive HTML.")


def decode_maybe_gzip_bytes(raw: bytes) -> str:
    """Decode plain UTF-8 CSV or raw gzipped Linode S3 CSV bytes using stdlib `gzip`."""
    data = gzip.decompress(raw) if raw.startswith(_GZIP_MAGIC) else raw
    return data.decode("utf-8-sig")


def parse_chicago_archive_csv(
    raw_bytes: bytes,
    *,
    election_id: str,
    race_id: str,
    year: int,
    election_date: str = "",
    election_label: str = "",
    race_label: str = "",
) -> pd.DataFrame:
    """Parse one Chicago Elections Archive Linode CSV (turnout race 0 or candidate race)."""
    text = decode_maybe_gzip_bytes(raw_bytes)
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames:
        return apply_arrow_schema(pd.DataFrame(), IL_CHICAGO_ARCHIVE_SCHEMA)

    fields = [f.strip() for f in reader.fieldnames if f is not None]
    meta_cols = {"id", "ward", "precinct", "registered", "ballots", "turnout"}
    cand_cols = [c for c in fields if c.lower() not in meta_cols]
    is_turnout = len(cand_cols) == 0

    def _to_int(val: object) -> int | None:
        s = clean_opt_str_scalar(val)
        return int(float(s.replace(",", ""))) if s is not None else None

    def _to_float(val: object) -> float | None:
        s = clean_opt_str_scalar(val)
        return float(s.replace("%", "").replace(",", "")) if s is not None else None

    records: list[dict[str, Any]] = []
    for raw_row in reader:
        row = {str(k or "").strip(): v for k, v in raw_row.items()}
        wp = clean_opt_str_scalar(row.get("id")) or ""
        ward = clean_opt_str_scalar(row.get("ward")) or ""
        prec = clean_opt_str_scalar(row.get("precinct")) or ""
        if not wp and not ward:
            continue
        reg = _to_int(row.get("registered"))
        bal = _to_int(row.get("ballots"))
        to = _to_float(row.get("turnout"))
        if is_turnout:
            records.append(
                {
                    "Year": int(year),
                    "State_Abbr": "IL",
                    "county_fips_2022": IL_COOK_COUNTY_FIPS,
                    "jurisdiction_fips_10": IL_CHICAGO_PLACE_FIPS,
                    "election_id": str(election_id),
                    "election_date": election_date,
                    "election_label": election_label,
                    "race_id": str(race_id),
                    "race_label": race_label or "Registered Voters/Ballots/Turnout",
                    "ward_precinct": wp,
                    "ward": ward,
                    "precinct": prec,
                    "candidate_or_metric": "TURNOUT",
                    "votes": bal,
                    "registered_voters": reg,
                    "ballots_cast": bal,
                    "turnout_pct": to,
                }
            )
        else:
            for ccol in cand_cols:
                records.append(
                    {
                        "Year": int(year),
                        "State_Abbr": "IL",
                        "county_fips_2022": IL_COOK_COUNTY_FIPS,
                        "jurisdiction_fips_10": IL_CHICAGO_PLACE_FIPS,
                        "election_id": str(election_id),
                        "election_date": election_date,
                        "election_label": election_label,
                        "race_id": str(race_id),
                        "race_label": race_label,
                        "ward_precinct": wp,
                        "ward": ward,
                        "precinct": prec,
                        "candidate_or_metric": ccol,
                        "votes": _to_int(row.get(ccol)),
                        "registered_voters": reg,
                        "ballots_cast": bal,
                        "turnout_pct": to,
                    }
                )
    return apply_arrow_schema(pd.DataFrame(records), IL_CHICAGO_ARCHIVE_SCHEMA)


def _validate_and_write_archive_bytes(raw_bytes: bytes, dest: Path) -> None:
    """Validate non-empty non-HTML archive CSV/gzip bytes and write atomically (`0o644`)."""
    if not raw_bytes:
        raise ValueError(f"Downloaded empty 0-byte Chicago Archive payload for {dest}.")
    sample = (
        gzip.decompress(raw_bytes)[:512] if raw_bytes.startswith(_GZIP_MAGIC) else raw_bytes[:512]
    )
    head_nobom = sample[3:] if sample.startswith(b"\xef\xbb\xbf") else sample
    head_low = head_nobom.lstrip().lower()
    if any(marker in head_low for marker in _SOFT_HTML_WAF_MARKERS):
        raise ValueError(f"Rejected soft-200 HTML/WAF challenge for Chicago Archive CSV {dest}.")
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=dest.parent,
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as tf:
            tmp_path = Path(tf.name)
            tf.write(raw_bytes)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, dest)
        tmp_path = None
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def build_il_chicago_cook(
    data_dir: Path | None = None,
    *,
    chicago_soda_url: str = CHICAGO_PRECINCTS_SODA_URL,
    cook_soda_url: str = COOK_PRECINCTS_SODA_URL,
    archive_index_url: str = CHICAGO_ARCHIVE_INDEX_URL,
    linode_base_url: str = CHICAGO_ARCHIVE_LINODE_BASE,
    archive_targets: Sequence[tuple[str, str]] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> IlBuildResult:
    """Fetch (or read cached) Chicago/Cook precincts and Chicago Elections Archive CSVs."""
    for u in (chicago_soda_url, cook_soda_url, archive_index_url, linode_base_url):
        assert_tier_a_url_safe(u)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    chi_json = paths.raw_dir / "chicago_precincts_i8fv_xe4b.json"
    cook_json = paths.raw_dir / "cook_precincts_k7sw_w3b8.json"
    idx_html = paths.raw_dir / "chicago_archive_download.html"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        if offline:
            for req in (chi_json, cook_json, idx_html):
                if not req.is_file():
                    raise FileNotFoundError(
                        f"Offline mode (--skip-downloads): missing cached {req}."
                    )
            chi_rows = json.loads(chi_json.read_text(encoding="utf-8"))
            cook_rows = json.loads(cook_json.read_text(encoding="utf-8"))
            html = idx_html.read_text(encoding="utf-8")
        else:
            chi_rows = fetch_socrata_paginated(
                chicago_soda_url, client=client, params={"$order": ":id"}, page_size=50_000
            )
            write_text_atomic(json.dumps(chi_rows) + "\n", chi_json)
            cook_rows = fetch_socrata_paginated(
                cook_soda_url, client=client, params={"$order": ":id"}, page_size=50_000
            )
            write_text_atomic(json.dumps(cook_rows) + "\n", cook_json)
            r_idx = client.get(archive_index_url)
            r_idx.raise_for_status()
            html = r_idx.text
            write_text_atomic(html, idx_html)

        elections = parse_chicago_archive_index(html)
        if archive_targets is None:
            # Default: turnout race "0" for the most recent elections (up to 4)
            sorted_eids = sorted(
                elections.keys(),
                key=lambda k: int(elections[k].get("year", 0)),
                reverse=True,
            )[:4]
            targets = [
                (eid, "0") for eid in sorted_eids if "0" in (elections[eid].get("races") or {})
            ]
        else:
            targets = list(archive_targets)

        arch_frames: list[pd.DataFrame] = []
        arch_shas: dict[str, str] = {idx_html.name: file_sha256(idx_html)}
        arch_urls: list[str] = [archive_index_url]
        for eid, rid in targets:
            meta = elections.get(str(eid), {})
            races = meta.get("races") or {}
            csv_url = f"{linode_base_url.rstrip('/')}/{eid}/{rid}.csv"
            assert_tier_a_url_safe(csv_url)
            dest = paths.raw_dir / "archive" / f"e{eid}_r{rid}.csv"
            if dest.is_file() and dest.stat().st_size > 0:
                raw_bytes = dest.read_bytes()
            elif offline:
                raise FileNotFoundError(f"Offline mode (--skip-downloads): missing cached {dest}.")
            else:
                resp = client.get(csv_url)
                resp.raise_for_status()
                raw_bytes = resp.content
                _validate_and_write_archive_bytes(raw_bytes, dest)
            arch_shas[dest.name] = file_sha256(dest)
            arch_urls.append(csv_url)
            arch_frames.append(
                parse_chicago_archive_csv(
                    raw_bytes,
                    election_id=str(eid),
                    race_id=str(rid),
                    year=int(meta.get("year") or 0),
                    election_date=str(meta.get("date") or ""),
                    election_label=str(meta.get("label") or ""),
                    race_label=str(races.get(str(rid)) or ""),
                )
            )

    prec_df = parse_chicago_cook_precincts(chi_rows, cook_rows)
    arch_df = (
        pd.concat(arch_frames, ignore_index=True)
        if arch_frames
        else apply_arrow_schema(pd.DataFrame(), IL_CHICAGO_ARCHIVE_SCHEMA)
    )
    arch_df = apply_arrow_schema(arch_df, IL_CHICAGO_ARCHIVE_SCHEMA)

    prec_pq, _ = write_parquet_with_receipt(
        prec_df,
        paths.external_dir / "il_chicago_cook_precincts.parquet",
        source_urls=[chicago_soda_url, cook_soda_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={
            chi_json.name: file_sha256(chi_json),
            cook_json.name: file_sha256(cook_json),
        },
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(prec_pq, DATASET_SPECS["il_chicago_cook_precincts"]),
        prec_pq.with_suffix(".odcs.json"),
    )

    arch_pq, _ = write_parquet_with_receipt(
        arch_df,
        paths.external_dir / "il_chicago_archive_results.parquet",
        source_urls=arch_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=arch_shas,
        extra_meta={"connector": CONNECTOR_NAME, "archive_races": len(targets)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(arch_pq, DATASET_SPECS["il_chicago_archive_results"]),
        arch_pq.with_suffix(".odcs.json"),
    )

    counts = {
        "il_chicago_cook_precincts": len(prec_df),
        "il_chicago_archive_results": len(arch_df),
    }
    logger.success(f"Built IL Chicago/Cook artifacts: {counts}")
    return IlBuildResult(
        paths=paths,
        precincts_parquet=prec_pq,
        archive_parquet=arch_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build IL Chicago/Cook precincts & archive.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_il_chicago_cook(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CHICAGO_ARCHIVE_INDEX_URL",
    "CHICAGO_ARCHIVE_LINODE_BASE",
    "CHICAGO_PRECINCTS_SODA_URL",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "COOK_PRECINCTS_SODA_URL",
    "DATASET_SPECS",
    "IL_CHICAGO_ARCHIVE_SCHEMA",
    "IL_CHICAGO_PLACE_FIPS",
    "IL_COOK_COUNTY_FIPS",
    "IL_PRECINCTS_SCHEMA",
    "SUBDIR",
    "IlBuildResult",
    "build_il_chicago_cook",
    "decode_maybe_gzip_bytes",
    "main",
    "parse_chicago_archive_csv",
    "parse_chicago_archive_index",
    "parse_chicago_cook_precincts",
]
