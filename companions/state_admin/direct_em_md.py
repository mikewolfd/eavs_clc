"""Tier A connector for Maryland PG24 VR XLSXs, SODA `mcyz-p6xd`, and MD iMAP Precincts.

Covers all 24 Maryland EAVS jurisdictions (23 counties ``24001``-``24047`` + Baltimore City
``24510``):
1. MD SBE VR `.xlsx` files discovered from ``elections.maryland.gov/voter_registration/stats.html``
   (skipping 6+ banner rows and empty spacer columns via ``calamine``).
2. MD Open Data SODA ``mcyz-p6xd.json`` AND relocated MD iMAP
   ``mdgeodata.md.gov/imap/rest/services/Boundaries/MD_ElectionBoundaries/FeatureServer/2``
   (2,040 2026 precincts including 304 Baltimore City precincts with ``COUNTY='24510'``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any
from urllib.parse import unquote, urljoin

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
    normalize_county_name,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_md"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/md"

MD_VR_STATS_URL: str = "https://elections.maryland.gov/voter_registration/stats.html"
MD_SODA_PRECINCTS_URL: str = "https://opendata.maryland.gov/resource/mcyz-p6xd.json"
MD_IMAP_PRECINCTS_URL: str = (
    "https://mdgeodata.md.gov/imap/rest/services/Boundaries/MD_ElectionBoundaries/FeatureServer/2"
)

# Official Census 24 MD jurisdictions (note Census skips 24007; Baltimore City is 24510).
MD_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALLEGANY": "24001",
    "ANNE ARUNDEL": "24003",
    "BALTIMORE": "24005",
    "BALTIMORE COUNTY": "24005",
    "BALTIMORE CITY": "24510",
    "CALVERT": "24009",
    "CAROLINE": "24011",
    "CARROLL": "24013",
    "CECIL": "24015",
    "CHARLES": "24017",
    "DORCHESTER": "24019",
    "FREDERICK": "24021",
    "GARRETT": "24023",
    "HARFORD": "24025",
    "HOWARD": "24027",
    "KENT": "24029",
    "MONTGOMERY": "24031",
    "PRINCE GEORGES": "24033",
    "QUEEN ANNES": "24035",
    "ST MARYS": "24037",
    "STMARYS": "24037",
    "SAINT MARYS": "24037",
    "SOMERSET": "24039",
    "TALBOT": "24041",
    "WASHINGTON": "24043",
    "WICOMICO": "24045",
    "WORCESTER": "24047",
}

_XLSX_LINK_RE = re.compile(r"href=['\"]([^'\"]+\.xlsx?)['\"]", re.IGNORECASE)

MD_VR_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("source_file", pa.string()),
    ("dem", pa.int64()),
    ("rep", pa.int64()),
    ("lib", pa.int64()),
    ("grn", pa.int64()),
    ("nlm", pa.int64()),
    ("una", pa.int64()),
    ("oth", pa.int64()),
    ("total_active", pa.int64()),
)

MD_PRECINCTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("jurs_code", pa.string()),
    ("vtd", pa.string()),
    ("precinct_label", pa.string()),
    ("precinct_name", pa.string()),
    ("date_aggregated", pa.string()),
    ("source_feed", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "md_pg24_vr_county": build_state_admin_spec(
        dataset_id="st_md_pg24_vr_county",
        table_name="md_pg24_vr_county",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "source_file", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Maryland 23 counties + Baltimore City (24510).",
            ),
        ),
        caveats=("Discovers PG24/historical VR .xlsx files; 2026 monthly MD VR is PDF-only.",),
        description="Maryland SBE Eligible Active Voters by County (23 counties + Baltimore City).",
    ),
    "md_2026_precincts": build_state_admin_spec(
        dataset_id="st_md_2026_precincts",
        table_name="md_2026_precincts",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("source_feed", "vtd"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Maryland 2,040 precincts incl. 304 Baltimore City (24510).",
            ),
        ),
        description="Maryland 2026 statewide precincts from relocated mdgeodata.md.gov + SODA.",
    ),
}


@dataclass(frozen=True)
class MdBuildResult:
    """Artifacts produced by `build_md_admin`."""

    paths: CompanionPaths
    vr_parquet: Path
    precincts_parquet: Path
    row_counts: dict[str, int]


def map_md_county_fips(name: object) -> str:
    """Map Maryland county or Baltimore City (`24510`) to 5-digit Census FIPS."""
    norm = normalize_county_name(str(name or ""), state_abbr="MD")
    if norm not in MD_COUNTY_NAME_TO_FIPS:
        raise ValueError(f"Unmatched Maryland jurisdiction: {name!r} (normalized={norm!r}).")
    return MD_COUNTY_NAME_TO_FIPS[norm]


def discover_md_vr_xlsx_links(html: str, *, base_url: str = MD_VR_STATS_URL) -> list[str]:
    """Extract unique `.xls`/`.xlsx` URLs from MD SBE `voter_registration/stats.html`."""
    seen: set[str] = set()
    urls: list[str] = []
    for rel in _XLSX_LINK_RE.findall(html):
        full = urljoin(base_url, rel.replace(" ", "%20"))
        if full not in seen:
            seen.add(full)
            urls.append(full)
    return urls


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None:
        return None
    s = s.replace(",", "").strip()
    return int(float(s)) if s else None


def parse_md_vr_county_xlsx(xlsx_path: Path, *, default_year: int = 2024) -> pd.DataFrame:
    """Parse MD PG24 Eligible Active Voters by County XLSX (skips banners & spacer cols)."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), MD_VR_COUNTY_SCHEMA)

    year = default_year
    hdr_idx: int | None = None
    for idx, vals in enumerate(raw.itertuples(index=False, name=None)):
        texts = [clean_opt_str_scalar(v) for v in vals]
        joined = " ".join(t for t in texts if t)
        if "ELECTION:" in joined.upper() or "ELECTION DATE" in joined.upper():
            m = re.search(r"\b(20\d{2})\b", joined)
            if m:
                year = int(m.group(1))
        if any((t or "").strip().lower() == "county" for t in texts) and any(
            (t or "").strip().upper() == "DEM" for t in texts
        ):
            hdr_idx = idx
            break

    if hdr_idx is None:
        return apply_arrow_schema(pd.DataFrame(), MD_VR_COUNTY_SCHEMA)

    # Drop empty spacer columns by indexing only non-blank header positions.
    col_pos: dict[str, int] = {}
    for col_i, cell in enumerate(raw.iloc[hdr_idx].tolist()):
        h = clean_opt_str_scalar(cell)
        if h:
            col_pos[h.upper()] = col_i

    records: list[dict[str, Any]] = []
    for vals in raw.iloc[hdr_idx + 1 :].itertuples(index=False, name=None):
        c_idx = col_pos.get("COUNTY", 0)
        cname = clean_opt_str_scalar(vals[c_idx] if c_idx < len(vals) else None)
        if not cname:
            continue
        up = cname.upper()
        if up.startswith(("TOTAL", "STATE", "*")) or "AS OF" in up:
            continue
        fips = map_md_county_fips(cname)

        def _val(key: str) -> int | None:
            ci = col_pos.get(key)
            return _parse_int(vals[ci]) if ci is not None and ci < len(vals) else None

        records.append(
            {
                "Year": year,
                "State_Abbr": "MD",
                "county_fips_2022": fips,
                "county_fips_2020": fips,
                "county_name": cname,
                "source_file": xlsx_path.name,
                "dem": _val("DEM"),
                "rep": _val("REP"),
                "lib": _val("LIB"),
                "grn": _val("GRN"),
                "nlm": _val("NLM"),
                "una": _val("UNA"),
                "oth": _val("OTH"),
                "total_active": _val("TOTAL"),
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["Year", "county_fips_2022"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, MD_VR_COUNTY_SCHEMA)


def parse_md_precinct_records(
    rows: Sequence[Mapping[str, Any]],
    *,
    source_feed: str,
    year: int = 2026,
) -> pd.DataFrame:
    """Normalize MD precinct rows from either MD iMAP FeatureServer/2 or SODA `mcyz-p6xd`."""
    records: list[dict[str, Any]] = []
    for item in rows:
        attrs = item.get("attributes") if isinstance(item.get("attributes"), Mapping) else item
        if not isinstance(attrs, Mapping):
            continue
        low = {str(k).lower(): v for k, v in attrs.items()}
        county_raw = clean_opt_str_scalar(low.get("county"))
        cname = clean_opt_str_scalar(low.get("countyname"))
        if county_raw and re.fullmatch(r"\d{5}", county_raw):
            fips = county_raw
        elif cname:
            fips = map_md_county_fips(cname)
        else:
            fips = None
        vtd = clean_opt_str_scalar(low.get("vtd")) or ""
        if not vtd:
            continue
        records.append(
            {
                "Year": int(year),
                "State_Abbr": "MD",
                "county_fips_2022": fips,
                "county_fips_2020": fips,
                "county_name": cname,
                "jurs_code": clean_opt_str_scalar(low.get("jurscode")),
                "vtd": vtd,
                "precinct_label": clean_opt_str_scalar(low.get("label")),
                "precinct_name": clean_opt_str_scalar(low.get("name")),
                "date_aggregated": clean_opt_str_scalar(low.get("date_aggregated")),
                "source_feed": source_feed,
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(
            ["source_feed", "county_fips_2022", "vtd"], kind="mergesort"
        ).reset_index(drop=True)
    return apply_arrow_schema(df, MD_PRECINCTS_SCHEMA)


def _fetch_md_imap_attributes(
    layer_url: str,
    *,
    client: httpx.Client,
    page_size: int = 1_000,
    max_pages: int = 50,
) -> list[dict[str, Any]]:
    """Paginate MD iMAP FeatureServer attributes with `returnGeometry=false` (avoids 500 OOM)."""
    query_url = layer_url.rstrip("/")
    if not query_url.endswith("/query"):
        query_url = f"{query_url}/query"
    features: list[dict[str, Any]] = []
    offset = 0
    for _ in range(max_pages):
        resp = client.get(
            query_url,
            params={
                "where": "1=1",
                "outFields": "*",
                "returnGeometry": "false",
                "f": "json",
                "resultOffset": str(offset),
                "resultRecordCount": str(page_size),
            },
            timeout=60.0,
        )
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, dict) and "error" in payload:
            raise RuntimeError(f"ArcGIS error from {query_url}: {payload['error']}")
        batch = payload.get("features", []) if isinstance(payload, dict) else []
        features.extend(batch)
        exceeded = (
            bool(payload.get("exceededTransferLimit", False))
            if isinstance(payload, dict)
            else False
        )
        if not batch or (not exceeded and len(batch) < page_size):
            break
        offset += len(batch)
    return features


def build_md_admin(
    data_dir: Path | None = None,
    *,
    vr_stats_url: str = MD_VR_STATS_URL,
    imap_url: str = MD_IMAP_PRECINCTS_URL,
    soda_url: str = MD_SODA_PRECINCTS_URL,
    include_soda: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MdBuildResult:
    """Fetch (or read cached) MD PG24 VR county XLSX, relocated MD iMAP FS/2, & SODA mcyz-p6xd."""
    for u in (vr_stats_url, imap_url, soda_url):
        assert_tier_a_url_safe(u)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    stats_html = paths.raw_dir / "md_vr_stats.html"
    imap_json = paths.raw_dir / "md_imap_precincts_2026.json"
    soda_json = paths.raw_dir / "md_soda_mcyz_p6xd.json"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        if offline:
            if not stats_html.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {stats_html}."
                )
            html = stats_html.read_text(encoding="utf-8")
        else:
            r_html = client.get(vr_stats_url)
            r_html.raise_for_status()
            html = r_html.text
            write_text_atomic(html, stats_html)

        all_links = discover_md_vr_xlsx_links(html, base_url=vr_stats_url)
        county_links = [
            u
            for u in all_links
            if "by county" in unquote(u).lower() and "active" in unquote(u).lower()
        ]
        if not county_links:
            county_links = [u for u in all_links if "county" in unquote(u).lower()][:1]

        vr_frames: list[pd.DataFrame] = []
        vr_shas: dict[str, str] = {}
        vr_urls: list[str] = [vr_stats_url]
        for idx, xurl in enumerate(county_links):
            fname = re.sub(r"[^A-Za-z0-9._-]+", "_", unquote(xurl.rsplit("/", 1)[-1]))
            dest = paths.raw_dir / "vr_xlsx" / f"{idx:02d}_{fname}"
            kind = "xls" if dest.suffix.lower() == ".xls" else "xlsx"
            _, xsha = fetch_with_content_guard(
                xurl,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                client=client,
                offline=offline,
                label=f"MD VR {fname}",
            )
            vr_shas[dest.name] = xsha
            vr_urls.append(xurl)
            vr_frames.append(parse_md_vr_county_xlsx(dest))

        if offline:
            if not imap_json.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {imap_json}."
                )
            imap_feats = json.loads(imap_json.read_text(encoding="utf-8"))
        else:
            imap_feats = _fetch_md_imap_attributes(
                imap_url, client=client, page_size=1_000, max_pages=50
            )
            write_text_atomic(json.dumps(imap_feats) + "\n", imap_json)

        prec_frames = [parse_md_precinct_records(imap_feats, source_feed="md_imap_fs2")]
        prec_shas = {imap_json.name: file_sha256(imap_json)}
        prec_urls = [imap_url]

        if include_soda:
            if offline:
                if not soda_json.is_file():
                    raise FileNotFoundError(
                        f"Offline mode (--skip-downloads): missing cached {soda_json}."
                    )
                soda_rows = json.loads(soda_json.read_text(encoding="utf-8"))
            else:
                soda_rows = fetch_socrata_paginated(
                    soda_url, client=client, params={"$order": ":id"}, page_size=50_000
                )
                write_text_atomic(json.dumps(soda_rows) + "\n", soda_json)
            prec_frames.append(parse_md_precinct_records(soda_rows, source_feed="md_soda_mcyz"))
            prec_shas[soda_json.name] = file_sha256(soda_json)
            prec_urls.append(soda_url)

    vr_df = (
        pd.concat(vr_frames, ignore_index=True)
        if vr_frames
        else apply_arrow_schema(pd.DataFrame(), MD_VR_COUNTY_SCHEMA)
    )
    vr_df = apply_arrow_schema(vr_df, MD_VR_COUNTY_SCHEMA)
    prec_df = apply_arrow_schema(pd.concat(prec_frames, ignore_index=True), MD_PRECINCTS_SCHEMA)

    vr_pq, _ = write_parquet_with_receipt(
        vr_df,
        paths.external_dir / "md_pg24_vr_county.parquet",
        source_urls=vr_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=vr_shas,
        extra_meta={"connector": CONNECTOR_NAME, "discovered_xlsx_count": len(all_links)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(vr_pq, DATASET_SPECS["md_pg24_vr_county"]),
        vr_pq.with_suffix(".odcs.json"),
    )

    prec_pq, _ = write_parquet_with_receipt(
        prec_df,
        paths.external_dir / "md_2026_precincts.parquet",
        source_urls=prec_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=prec_shas,
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(prec_pq, DATASET_SPECS["md_2026_precincts"]),
        prec_pq.with_suffix(".odcs.json"),
    )

    counts = {"md_pg24_vr_county": len(vr_df), "md_2026_precincts": len(prec_df)}
    logger.success(f"Built Maryland admin artifacts: {counts}")
    return MdBuildResult(
        paths=paths,
        vr_parquet=vr_pq,
        precincts_parquet=prec_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build MD PG24 VR & 2026 precinct tables.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_md_admin(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "MD_COUNTY_NAME_TO_FIPS",
    "MD_IMAP_PRECINCTS_URL",
    "MD_PRECINCTS_SCHEMA",
    "MD_SODA_PRECINCTS_URL",
    "MD_VR_COUNTY_SCHEMA",
    "MD_VR_STATS_URL",
    "SUBDIR",
    "MdBuildResult",
    "build_md_admin",
    "discover_md_vr_xlsx_links",
    "main",
    "map_md_county_fips",
    "parse_md_precinct_records",
    "parse_md_vr_county_xlsx",
]
