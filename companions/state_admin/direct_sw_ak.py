"""Tier A connector for Alaska precinct election results (2024G/2026G) & Enterprise GIS precincts.

Sources:
- 2026G precinct CSV: ``https://www.elections.alaska.gov/enr/26GENR/results/GA_ENR_Precinct_State_of_Alaska.csv``
- 2024G precinct CSV: ``https://www.elections.alaska.gov/results/24GENR/ENRbyPrecinct.csv``
- Enterprise GIS MapServer/4 (401 precinct polygons):
  ``https://maps.commerce.alaska.gov/server/rest/services/Govt_Related/Govt_House_and_Senate_Districts/MapServer/4``

Notes:
- Every row in Alaska ENR precinct CSVs ends with a trailing comma creating an empty 42nd column.
- ``Pct_Id`` (e.g. ``01-600``) joins cleanly to GIS ``Precinct_Name`` prefix
  (``08-035 Bear Creek``).
- EAVS reports Alaska as a single statewide jurisdiction (no county FIPS); ``State_Abbr="AK"`` is
  the canonical EAVS join key.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_arcgis_paginated,
    fetch_with_content_guard,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import build_state_admin_spec, detect_text_encoding
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/ak"

AK_2026G_CSV_URL: str = (
    "https://www.elections.alaska.gov/enr/26GENR/results/GA_ENR_Precinct_State_of_Alaska.csv"
)
AK_2024G_CSV_URL: str = "https://www.elections.alaska.gov/results/24GENR/ENRbyPrecinct.csv"
AK_PRECINCT_CSV_URLS: dict[int, str] = {
    2024: AK_2024G_CSV_URL,
    2026: AK_2026G_CSV_URL,
}
AK_GIS_PRECINCTS_URL: str = (
    "https://maps.commerce.alaska.gov/server/rest/services/"
    "Govt_Related/Govt_House_and_Senate_Districts/MapServer/4"
)

_PCT_ID_PREFIX_RE = re.compile(r"^(\d{2}-\d{3})\b")
_HOUSE_DIST_RE = re.compile(r"^(\d{2})-")

AK_PRECINCT_RESULTS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("pct_id", pa.string()),
        ("precinct_name", pa.string()),
        ("house_district", pa.int64()),
        ("pct_seq_nbr", pa.int64()),
        ("reporting_flag", pa.int64()),
        ("reg_voters", pa.int64()),
        ("contest_id", pa.int64()),
        ("contest_seq_nbr", pa.int64()),
        ("contest_title", pa.string()),
        ("contest_party_name", pa.string()),
        ("candidate_id", pa.int64()),
        ("candidate_name", pa.string()),
        ("candidate_type", pa.string()),
        ("party_code", pa.string()),
        ("total_ballots", pa.int64()),
        ("total_votes", pa.int64()),
        ("total_under_votes", pa.int64()),
        ("total_over_votes", pa.int64()),
        ("election_day_ballots", pa.int64()),
        ("election_day_votes", pa.int64()),
        ("election_day_under_votes", pa.int64()),
        ("election_day_over_votes", pa.int64()),
        ("absentee_ballots", pa.int64()),
        ("absentee_votes", pa.int64()),
        ("absentee_under_votes", pa.int64()),
        ("absentee_over_votes", pa.int64()),
        ("early_voting_ballots", pa.int64()),
        ("early_voting_votes", pa.int64()),
        ("early_voting_under_votes", pa.int64()),
        ("early_voting_over_votes", pa.int64()),
        ("question_ballots", pa.int64()),
        ("question_votes", pa.int64()),
        ("question_under_votes", pa.int64()),
        ("question_over_votes", pa.int64()),
        ("remote_ballots", pa.int64()),
        ("remote_votes", pa.int64()),
        ("remote_under_votes", pa.int64()),
        ("remote_over_votes", pa.int64()),
    ]
)

AK_GIS_PRECINCTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("object_id", pa.int64()),
        ("pct_id", pa.string()),
        ("precinct_name", pa.string()),
        ("house_district", pa.int64()),
        ("senate_district", pa.string()),
        ("election_region", pa.int64()),
        ("as_of_date", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ak_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_ak_precinct_results",
        table_name="ak_precinct_results",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "pct_id", "contest_id", "candidate_id"),
        caveats=(
            "EAVS reports Alaska as one statewide jurisdiction; join via State_Abbr='AK'.",
            "Raw AK ENR CSV rows carry a trailing comma (dropped empty 42nd column).",
            "Pct_Id ('01-600') joins cleanly to GIS Precinct_Name prefix in ak_gis_precincts.",
        ),
        description=(
            "Alaska Division of Elections 2024G/2026G precinct-level results with 5 ballot-mode "
            "splits (Election Day, Absentee, Early Voting, Question, Remote)."
        ),
    ),
    "ak_gis_precincts": build_state_admin_spec(
        dataset_id="state_admin_ak_gis_precincts",
        table_name="ak_gis_precincts",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "object_id"),
        caveats=(
            "Alaska Commerce Enterprise GIS MapServer/4 precinct-to-House/Senate/Region crosswalk.",
        ),
        description="Alaska Enterprise GIS election precinct and House/Senate district summary.",
    ),
}


@dataclass(frozen=True)
class AkDirectBuildResult:
    """Outputs and receipts produced by `build_ak_direct`."""

    paths: CompanionPaths
    results_parquet: Path
    results_receipt: Path
    results_odcs: Path
    gis_parquet: Path | None
    gis_receipt: Path | None
    gis_odcs: Path | None
    row_counts: dict[str, int]


def _extract_house_district(pct_id: str | None) -> int | None:
    if not pct_id:
        return None
    m = _HOUSE_DIST_RE.match(pct_id.strip())
    return int(m.group(1)) if m else None


def _extract_gis_pct_id(precinct_name: str | None) -> str | None:
    if not precinct_name:
        return None
    m = _PCT_ID_PREFIX_RE.match(precinct_name.strip())
    return m.group(1) if m else None


def parse_ak_precinct_csv(csv_path: Path, *, year: int) -> pd.DataFrame:
    """Parse an AK 2024G or 2026G ENR precinct CSV, stripping the trailing empty column."""
    enc = detect_text_encoding(csv_path)
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        encoding=enc,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
        low_memory=False,
    )
    # Drop trailing empty column caused by trailing comma on every line
    keep_cols = [
        c for c in raw.columns if str(c).strip() and not str(c).strip().startswith("Unnamed:")
    ]
    raw = raw.loc[:, keep_cols].copy()
    raw.columns = [str(c).strip() for c in raw.columns]

    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), AK_PRECINCT_RESULTS_SCHEMA)

    col_lut = {c.lower(): c for c in raw.columns}
    for req in ("precinct_name", "pct_id", "contest_id", "contest_title", "total_votes"):
        if req not in col_lut:
            raise ValueError(f"AK precinct CSV {csv_path} missing required column {req!r}.")

    def _s(name: str) -> pd.Series:
        col = col_lut.get(name.lower())
        if col is None:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        return clean_opt_str(raw[col])

    pct_ids = _s("pct_id")
    house_dists = [_extract_house_district(v if pd.notna(v) else None) for v in pct_ids.tolist()]

    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(raw),
            "State_Abbr": ["AK"] * len(raw),
            "pct_id": pct_ids,
            "precinct_name": _s("precinct_name"),
            "house_district": house_dists,
            "pct_seq_nbr": _s("pct_seq_nbr"),
            "reporting_flag": _s("reporting_flag"),
            "reg_voters": _s("reg_voters"),
            "contest_id": _s("contest_id"),
            "contest_seq_nbr": _s("contest_seq_nbr"),
            "contest_title": _s("contest_title"),
            "contest_party_name": _s("contest_party_name"),
            "candidate_id": _s("candidate_id"),
            "candidate_name": _s("candidate_name"),
            "candidate_type": _s("candidate_type"),
            "party_code": _s("party_code"),
            "total_ballots": _s("total_ballots"),
            "total_votes": _s("total_votes"),
            "total_under_votes": _s("total_under_votes"),
            "total_over_votes": _s("total_over_votes"),
            "election_day_ballots": _s("election day_ballots"),
            "election_day_votes": _s("election day_votes"),
            "election_day_under_votes": _s("election day_under_votes"),
            "election_day_over_votes": _s("election day_over_votes"),
            "absentee_ballots": _s("absentee_ballots"),
            "absentee_votes": _s("absentee_votes"),
            "absentee_under_votes": _s("absentee_under_votes"),
            "absentee_over_votes": _s("absentee_over_votes"),
            "early_voting_ballots": _s("early voting_ballots"),
            "early_voting_votes": _s("early voting_votes"),
            "early_voting_under_votes": _s("early voting_under_votes"),
            "early_voting_over_votes": _s("early voting_over_votes"),
            "question_ballots": _s("question_ballots"),
            "question_votes": _s("question_votes"),
            "question_under_votes": _s("question_under_votes"),
            "question_over_votes": _s("question_over_votes"),
            "remote_ballots": _s("remote_ballots"),
            "remote_votes": _s("remote_votes"),
            "remote_under_votes": _s("remote_under_votes"),
            "remote_over_votes": _s("remote_over_votes"),
        }
    )
    return apply_arrow_schema(out, AK_PRECINCT_RESULTS_SCHEMA).reset_index(drop=True)


def parse_ak_gis_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize AK Enterprise GIS MapServer/4 precinct features."""
    rows: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        pname = attrs.get("Precinct_Name")
        pname_str = str(pname).strip() if pname is not None and str(pname).strip() else None
        as_of_raw = attrs.get("AsOfDate")
        as_of_iso: str | None = None
        if isinstance(as_of_raw, (int, float)) and not pd.isna(as_of_raw):
            as_of_iso = datetime.fromtimestamp(float(as_of_raw) / 1000.0, tz=UTC).strftime(
                "%Y-%m-%d"
            )
        elif as_of_raw is not None and str(as_of_raw).strip():
            as_of_iso = str(as_of_raw).strip()

        rows.append(
            {
                "State_Abbr": "AK",
                "object_id": attrs.get("OBJECTID"),
                "pct_id": _extract_gis_pct_id(pname_str),
                "precinct_name": pname_str,
                "house_district": attrs.get("HouseDistrict"),
                "senate_district": (
                    str(attrs["SenateDistrict"]).strip()
                    if attrs.get("SenateDistrict") is not None
                    else None
                ),
                "election_region": attrs.get("ElectionRegion"),
                "as_of_date": as_of_iso,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), AK_GIS_PRECINCTS_SCHEMA).reset_index(drop=True)


def build_ak_direct(
    data_dir: Path | None = None,
    *,
    years: Sequence[int] = (2024, 2026),
    csv_urls: Mapping[int, str] | None = None,
    gis_url: str = AK_GIS_PRECINCTS_URL,
    include_gis: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> AkDirectBuildResult:
    """Fetch, parse, and write receipt-backed AK precinct results & GIS district summary."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    url_map = dict(AK_PRECINCT_CSV_URLS)
    if csv_urls:
        url_map.update(csv_urls)

    frames: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    used_urls: list[str] = []
    for yr in sorted({int(y) for y in years}):
        if yr not in url_map:
            raise ValueError(f"Unsupported AK election year {yr}; available: {sorted(url_map)}.")
        url = url_map[yr]
        dest = paths.raw_dir / f"ak_{yr}g_precinct.csv"
        csv_path, sha = fetch_with_content_guard(
            url,
            dest,
            tier=TIER,
            expected_kind="csv",
            transport=eff_transport,
            offline=offline,
            label=f"AK {yr}G precinct CSV",
        )
        raw_shas[dest.name] = sha
        used_urls.append(url)
        frames.append(parse_ak_precinct_csv(csv_path, year=yr))

    combined = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), AK_PRECINCT_RESULTS_SCHEMA)
        if frames
        else apply_arrow_schema(pd.DataFrame(), AK_PRECINCT_RESULTS_SCHEMA)
    )
    res_pq, res_rec = write_parquet_with_receipt(
        combined,
        paths.external_dir / "ak_precinct_results.parquet",
        source_urls=used_urls,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_shas,
        extra_meta={"years": sorted({int(y) for y in years})},
    )
    res_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(res_pq, DATASET_SPECS["ak_precinct_results"]),
        res_pq.with_suffix(".odcs.json"),
    )

    gis_pq: Path | None = None
    gis_rec: Path | None = None
    gis_odcs: Path | None = None
    row_counts: dict[str, int] = {"ak_precinct_results": len(combined)}

    if include_gis:
        gis_cache = paths.raw_dir / "ak_gis_precincts.json"
        if gis_cache.is_file() and gis_cache.stat().st_size > 0:
            features = json.loads(gis_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached AK GIS file {gis_cache}."
            )
        else:
            features = fetch_arcgis_paginated(
                gis_url,
                transport=eff_transport,
                out_fields="*",
                page_size=1_000,
            )
            write_text_atomic(json.dumps(features, indent=2) + "\n", gis_cache)
        gis_df = parse_ak_gis_features(features)
        gis_pq, gis_rec = write_parquet_with_receipt(
            gis_df,
            paths.external_dir / "ak_gis_precincts.parquet",
            source_urls=[gis_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={gis_cache.name: file_sha256(gis_cache)},
        )
        gis_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(gis_pq, DATASET_SPECS["ak_gis_precincts"]),
            gis_pq.with_suffix(".odcs.json"),
        )
        row_counts["ak_gis_precincts"] = len(gis_df)

    logger.success(f"Built AK direct state_admin artifacts: {row_counts}")
    return AkDirectBuildResult(
        paths=paths,
        results_parquet=res_pq,
        results_receipt=res_rec,
        results_odcs=res_odcs,
        gis_parquet=gis_pq,
        gis_receipt=gis_rec,
        gis_odcs=gis_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest AK precinct CSVs & GIS precinct summary.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--skip-gis", action="store_true", help="Skip AK GIS MapServer/4 fetch.")
    args = parser.parse_args(argv)
    build_ak_direct(args.data_dir, include_gis=not args.skip_gis, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "AK_2024G_CSV_URL",
    "AK_2026G_CSV_URL",
    "AK_GIS_PRECINCTS_SCHEMA",
    "AK_GIS_PRECINCTS_URL",
    "AK_PRECINCT_CSV_URLS",
    "AK_PRECINCT_RESULTS_SCHEMA",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "TIER",
    "AkDirectBuildResult",
    "build_ak_direct",
    "main",
    "parse_ak_gis_features",
    "parse_ak_precinct_csv",
]
