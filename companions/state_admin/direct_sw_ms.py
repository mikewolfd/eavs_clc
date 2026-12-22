"""Tier A connector for Mississippi 2024 Election Recap CSV & resurrected MARIS voting precincts.

Sources:
- 2024 Election Recap Sheets CSV (6-col PII-free, 82 MS counties ``28001..28163``):
  ``https://www.sos.ms.gov/elections/electionresults/2024ElectionRecapSheets.csv``
- MARIS 2020 Voting Precincts ArcGIS 11.5 REST (1,834 precincts):
  ``https://gis.mississippi.edu/server/rest/services/Political/MS_VotingPrecincts_2020/MapServer/0``
- Direct shapefile ZIP fallback reference:
  ``https://maris.mississippi.edu/MARISdata/Political/MS_VotingPrecincts_2020.zip``

Critical pagination detail:
- MARIS ``MapServer/0`` sets ``supportsPagination=False`` with ``maxRecordCount=1000`` across
  1,834 precincts, so offset pagination (``resultOffset``) fails silently. This connector queries
  ``returnIdsOnly=true`` and chunks ``objectIds`` into batches of 500 to capture all 1,834
  precincts cleanly.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    load_eavs_county_lookup,
    normalize_county_name,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/ms"

MS_2024_RECAP_CSV_URL: str = (
    "https://www.sos.ms.gov/elections/electionresults/2024ElectionRecapSheets.csv"
)
MS_MARIS_GIS_URL: str = (
    "https://gis.mississippi.edu/server/rest/services/Political/MS_VotingPrecincts_2020/MapServer/0"
)
MS_MARIS_ZIP_URL: str = (
    "https://maris.mississippi.edu/MARISdata/Political/MS_VotingPrecincts_2020.zip"
)

MS_COUNTY_TO_FIPS: dict[str, str] = {
    "ADAMS": "28001",
    "ALCORN": "28003",
    "AMITE": "28005",
    "ATTALA": "28007",
    "BENTON": "28009",
    "BOLIVAR": "28011",
    "CALHOUN": "28013",
    "CARROLL": "28015",
    "CHICKASAW": "28017",
    "CHOCTAW": "28019",
    "CLAIBORNE": "28021",
    "CLARKE": "28023",
    "CLAY": "28025",
    "COAHOMA": "28027",
    "COPIAH": "28029",
    "COVINGTON": "28031",
    "DESOTO": "28033",
    "DE SOTO": "28033",
    "FORREST": "28035",
    "FRANKLIN": "28037",
    "GEORGE": "28039",
    "GREENE": "28041",
    "GRENADA": "28043",
    "HANCOCK": "28045",
    "HARRISON": "28047",
    "HINDS": "28049",
    "HOLMES": "28051",
    "HUMPHREYS": "28053",
    "ISSAQUENA": "28055",
    "ITAWAMBA": "28057",
    "JACKSON": "28059",
    "JASPER": "28061",
    "JEFFERSON": "28063",
    "JEFFERSON DAVIS": "28065",
    "JEFF DAVIS": "28065",
    "JONES": "28067",
    "KEMPER": "28069",
    "LAFAYETTE": "28071",
    "LAMAR": "28073",
    "LAUDERDALE": "28075",
    "LAWRENCE": "28077",
    "LEAKE": "28079",
    "LEE": "28081",
    "LEFLORE": "28083",
    "LE FLORE": "28083",
    "LINCOLN": "28085",
    "LOWNDES": "28087",
    "MADISON": "28089",
    "MARION": "28091",
    "MARSHALL": "28093",
    "MONROE": "28095",
    "MONTGOMERY": "28097",
    "NESHOBA": "28099",
    "NEWTON": "28101",
    "NOXUBEE": "28103",
    "OKTIBBEHA": "28105",
    "PANOLA": "28107",
    "PEARL RIVER": "28109",
    "PERRY": "28111",
    "PIKE": "28113",
    "PONTOTOC": "28115",
    "PRENTISS": "28117",
    "QUITMAN": "28119",
    "RANKIN": "28121",
    "SCOTT": "28123",
    "SHARKEY": "28125",
    "SIMPSON": "28127",
    "SMITH": "28129",
    "STONE": "28131",
    "SUNFLOWER": "28133",
    "TALLAHATCHIE": "28135",
    "TATE": "28137",
    "TIPPAH": "28139",
    "TISHOMINGO": "28141",
    "TUNICA": "28143",
    "UNION": "28145",
    "WALTHALL": "28147",
    "WARREN": "28149",
    "WASHINGTON": "28151",
    "WAYNE": "28153",
    "WEBSTER": "28155",
    "WILKINSON": "28157",
    "WINSTON": "28159",
    "YALOBUSHA": "28161",
    "YAZOO": "28163",
}

MS_RECAP_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("office", pa.string()),
        ("candidate_name", pa.string()),
        ("party", pa.string()),
        ("county_total", pa.int64()),
        ("state_total", pa.int64()),
    ]
)

MS_MARIS_PRECINCTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("fid", pa.int64()),
        ("county_fips_2022", pa.string()),
        ("vtdst20", pa.string()),
        ("geoid20", pa.string()),
        ("name20", pa.string()),
        ("namelsad20", pa.string()),
        ("aland20", pa.int64()),
        ("awater20", pa.int64()),
        ("intptlat20", pa.float64()),
        ("intptlon20", pa.float64()),
    ]
)

_MS_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Mississippi 82-county foreign key to dim_county_2022 (28001-28163).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ms_2024_recap_results": build_state_admin_spec(
        dataset_id="state_admin_ms_2024_recap_results",
        table_name="ms_2024_recap_results",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "office", "candidate_name"),
        relationships=_MS_COUNTY_REL,
        caveats=(
            "6-column PII-free official 2024 general election recap CSV across 82 MS counties.",
            "2026 recap CSV is 404 upstream.",
        ),
        description="Mississippi Secretary of State 2024 county election recap results.",
    ),
    "ms_maris_precincts": build_state_admin_spec(
        dataset_id="state_admin_ms_maris_precincts",
        table_name="ms_maris_precincts",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "geoid20"),
        relationships=_MS_COUNTY_REL,
        caveats=(
            "Resurrected MARIS ArcGIS 11.5 REST layer (1,834 voting precincts across 82 counties).",
            "Fetched via returnIdsOnly=true + chunked objectIds (supportsPagination=False).",
        ),
        description="Mississippi MARIS 2020 Census voting precinct boundaries attribute table.",
    ),
}


@dataclass(frozen=True)
class MsDirectBuildResult:
    """Outputs and provenance receipts produced by `build_ms_direct`."""

    paths: CompanionPaths
    recap_parquet: Path
    recap_receipt: Path
    recap_odcs: Path
    maris_parquet: Path | None
    maris_receipt: Path | None
    maris_odcs: Path | None
    row_counts: dict[str, int]


def map_ms_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map a Mississippi county name to 5-digit FIPS (all 82 counties 28001..28163)."""
    norm = normalize_county_name(name, state_abbr="MS")
    if not norm:
        return None
    if eavs_lookup and ("MS", norm) in eavs_lookup:
        return eavs_lookup[("MS", norm)]
    return MS_COUNTY_TO_FIPS.get(norm)


def parse_ms_recap_csv(
    csv_path: Path,
    *,
    year: int = 2024,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse MS `2024ElectionRecapSheets.csv` across all 82 counties."""
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), MS_RECAP_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}
    for req in ("county", "office", "candidate", "county total"):
        if req not in lut:
            raise ValueError(f"MS recap CSV {path} missing required column {req!r}.")

    counties = clean_opt_str(raw[lut["county"]])
    fips_vals = [
        map_ms_county_to_fips(v if pd.notna(v) else None, eavs_lookup=eavs_lookup)
        for v in counties.tolist()
    ]

    def _s(key: str) -> pd.Series:
        col = lut.get(key)
        if col is None:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        return clean_opt_str(raw[col])

    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(raw),
            "State_Abbr": ["MS"] * len(raw),
            "county_fips_2022": fips_vals,
            "county_name": counties,
            "office": _s("office"),
            "candidate_name": _s("candidate"),
            "party": _s("party"),
            "county_total": _s("county total").str.replace(",", "", regex=False),
            "state_total": _s("state total").str.replace(",", "", regex=False),
        }
    )
    return apply_arrow_schema(out, MS_RECAP_SCHEMA).reset_index(drop=True)


def fetch_ms_maris_features(
    layer_url: str = MS_MARIS_GIS_URL,
    *,
    batch_size: int = 500,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Fetch all 1,834 MARIS precincts using `returnIdsOnly=true` + `objectIds` batching."""
    query_url = layer_url.rstrip("/")
    if not query_url.endswith("/query"):
        query_url = f"{query_url}/query"
    with build_http_client(transport=transport) as client:
        r_ids = client.get(
            query_url,
            params={"where": "1=1", "returnIdsOnly": "true", "f": "json"},
            timeout=timeout,
        )
        r_ids.raise_for_status()
        id_payload = r_ids.json()
        if isinstance(id_payload, dict) and "error" in id_payload:
            raise RuntimeError(f"MARIS ArcGIS error: {id_payload['error']}")
        oids = id_payload.get("objectIds") if isinstance(id_payload, dict) else None
        if not isinstance(oids, list):
            # Fallback if simplified server returned features directly
            feats = id_payload.get("features", []) if isinstance(id_payload, dict) else []
            return list(feats)
        oids_sorted = sorted(int(oid) for oid in oids)
        all_features: list[dict[str, Any]] = []
        for start in range(0, len(oids_sorted), batch_size):
            chunk = oids_sorted[start : start + batch_size]
            resp = client.post(
                query_url,
                data={
                    "objectIds": ",".join(str(x) for x in chunk),
                    "outFields": "*",
                    "returnGeometry": "false",
                    "f": "json",
                },
                timeout=timeout,
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, dict) and "error" in payload:
                raise RuntimeError(f"MARIS ArcGIS chunk error: {payload['error']}")
            all_features.extend(payload.get("features", []))
        return all_features


def parse_ms_maris_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize MARIS 2020 voting precinct ArcGIS features into Arrow table."""
    rows: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        st_fp = str(attrs.get("STATEFP20") or "28").strip().zfill(2)
        co_raw = str(attrs.get("COUNTYFP20") or "").strip()
        co_fp = co_raw.zfill(3) if co_raw and co_raw.isdigit() else ""
        fips5 = f"{st_fp}{co_fp}" if len(co_fp) == 3 and co_fp != "000" else None
        rows.append(
            {
                "State_Abbr": "MS",
                "fid": attrs.get("FID"),
                "county_fips_2022": fips5,
                "vtdst20": str(attrs["VTDST20"]).strip() if attrs.get("VTDST20") else None,
                "geoid20": str(attrs["GEOID20"]).strip() if attrs.get("GEOID20") else None,
                "name20": str(attrs["NAME20"]).strip() if attrs.get("NAME20") else None,
                "namelsad20": (
                    str(attrs["NAMELSAD20"]).strip() if attrs.get("NAMELSAD20") else None
                ),
                "aland20": attrs.get("ALAND20"),
                "awater20": attrs.get("AWATER20"),
                "intptlat20": attrs.get("INTPTLAT20"),
                "intptlon20": attrs.get("INTPTLON20"),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), MS_MARIS_PRECINCTS_SCHEMA).reset_index(drop=True)


def build_ms_direct(
    data_dir: Path | None = None,
    *,
    recap_url: str = MS_2024_RECAP_CSV_URL,
    maris_url: str = MS_MARIS_GIS_URL,
    include_maris: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MsDirectBuildResult:
    """Fetch, parse, and write MS 2024 recap results & MARIS 1,834 voting precincts."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    eavs_lookup = load_eavs_county_lookup(data_dir)

    csv_path, csv_sha = fetch_with_content_guard(
        recap_url,
        paths.raw_dir / "2024ElectionRecapSheets.csv",
        tier=TIER,
        expected_kind="csv",
        transport=eff_transport,
        offline=offline,
        label="MS 2024ElectionRecapSheets.csv",
    )
    recap_df = parse_ms_recap_csv(csv_path, year=2024, eavs_lookup=eavs_lookup)
    recap_pq, recap_rec = write_parquet_with_receipt(
        recap_df,
        paths.external_dir / "ms_2024_recap_results.parquet",
        source_urls=[recap_url],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={csv_path.name: csv_sha},
        extra_meta={"unique_counties": int(recap_df["county_fips_2022"].nunique())},
    )
    recap_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(recap_pq, DATASET_SPECS["ms_2024_recap_results"]),
        recap_pq.with_suffix(".odcs.json"),
    )
    row_counts: dict[str, int] = {"ms_2024_recap_results": len(recap_df)}

    maris_pq = maris_rec = maris_odcs = None
    if include_maris:
        maris_cache = paths.raw_dir / "ms_maris_precincts.json"
        if maris_cache.is_file() and maris_cache.stat().st_size > 0:
            features = json.loads(maris_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached MS MARIS file {maris_cache}."
            )
        else:
            features = fetch_ms_maris_features(maris_url, transport=eff_transport)
            write_text_atomic(json.dumps(features, indent=2) + "\n", maris_cache)
        maris_df = parse_ms_maris_features(features)
        maris_pq, maris_rec = write_parquet_with_receipt(
            maris_df,
            paths.external_dir / "ms_maris_precincts.parquet",
            source_urls=[maris_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={maris_cache.name: file_sha256(maris_cache)},
            extra_meta={"unique_counties": int(maris_df["county_fips_2022"].nunique())},
        )
        maris_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(maris_pq, DATASET_SPECS["ms_maris_precincts"]),
            maris_pq.with_suffix(".odcs.json"),
        )
        row_counts["ms_maris_precincts"] = len(maris_df)

    logger.success(f"Built MS direct state_admin artifacts: {row_counts}")
    return MsDirectBuildResult(
        paths=paths,
        recap_parquet=recap_pq,
        recap_receipt=recap_rec,
        recap_odcs=recap_odcs,
        maris_parquet=maris_pq,
        maris_receipt=maris_rec,
        maris_odcs=maris_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest MS 2024 recap CSV & MARIS precincts.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--skip-maris", action="store_true", help="Skip MARIS GIS fetch.")
    args = parser.parse_args(argv)
    build_ms_direct(args.data_dir, include_maris=not args.skip_maris, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "MS_2024_RECAP_CSV_URL",
    "MS_COUNTY_TO_FIPS",
    "MS_MARIS_GIS_URL",
    "MS_MARIS_PRECINCTS_SCHEMA",
    "MS_MARIS_ZIP_URL",
    "MS_RECAP_SCHEMA",
    "SUBDIR",
    "TIER",
    "MsDirectBuildResult",
    "build_ms_direct",
    "fetch_ms_maris_features",
    "main",
    "map_ms_county_to_fips",
    "parse_ms_maris_features",
    "parse_ms_recap_csv",
]
