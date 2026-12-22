"""Tier A connector for Arkansas precinct election archive (1992-2024) & GIS precincts.

Sources:
- SOS Election Results archive (34+ files back to 1992):
  ``https://www.sos.arkansas.gov/elections/research/election-results``
- 2024G precinct results XLSX (4 ballot modes, ALL-CAPS county names):
  ``https://www.sos.arkansas.gov/uploads/elections/2024_General_Election_and_Nonpartisan_Judicial_Runoff_Election_Precinct_Level_Results.xlsx``
- Summary CSV with overvotes/undervotes:
  ``http://www.sos.arkansas.gov/uploads/elections/summary.csv``
- Arkansas GIS FeatureServer/11 (2,928 precinct polygons, ``maxRecordCount=200``):
  ``https://gis.arkansas.gov/arcgis/rest/services/FEATURESERVICES/Boundaries/FeatureServer/11``

Critical implementation details:
- Paginates AR GIS FeatureServer/11 with ``page_size=200`` for ``maxRecordCount=200``.
- Prepends 2-digit ``state_fips`` (``05``) to 3-digit ``county_fips`` -> ``county_fips_2022``.
- Normalizes all 75 Arkansas counties (``05001..05149``) from ALL-CAPS names in the 2024G workbook.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any
from urllib import parse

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
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    load_eavs_county_lookup,
    normalize_county_name,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/ar"

AR_RESULTS_INDEX_URL: str = "https://www.sos.arkansas.gov/elections/research/election-results"
AR_2024G_XLSX_URL: str = (
    "https://www.sos.arkansas.gov/uploads/elections/"
    "2024_General_Election_and_Nonpartisan_Judicial_Runoff_Election_Precinct_Level_Results.xlsx"
)
AR_SUMMARY_CSV_URL: str = "http://www.sos.arkansas.gov/uploads/elections/summary.csv"
AR_GIS_PRECINCTS_URL: str = (
    "https://gis.arkansas.gov/arcgis/rest/services/FEATURESERVICES/Boundaries/FeatureServer/11"
)
AR_GIS_PAGE_SIZE: int = 200

AR_COUNTY_TO_FIPS: dict[str, str] = {
    "ARKANSAS": "05001",
    "ASHLEY": "05003",
    "BAXTER": "05005",
    "BENTON": "05007",
    "BOONE": "05009",
    "BRADLEY": "05011",
    "CALHOUN": "05013",
    "CARROLL": "05015",
    "CHICOT": "05017",
    "CLARK": "05019",
    "CLAY": "05021",
    "CLEBURNE": "05023",
    "CLEVELAND": "05025",
    "COLUMBIA": "05027",
    "CONWAY": "05029",
    "CRAIGHEAD": "05031",
    "CRAWFORD": "05033",
    "CRITTENDEN": "05035",
    "CROSS": "05037",
    "DALLAS": "05039",
    "DESHA": "05041",
    "DREW": "05043",
    "FAULKNER": "05045",
    "FRANKLIN": "05047",
    "FULTON": "05049",
    "GARLAND": "05051",
    "GRANT": "05053",
    "GREENE": "05055",
    "HEMPSTEAD": "05057",
    "HOT SPRING": "05059",
    "HOWARD": "05061",
    "INDEPENDENCE": "05063",
    "IZARD": "05065",
    "JACKSON": "05067",
    "JEFFERSON": "05069",
    "JOHNSON": "05071",
    "LAFAYETTE": "05073",
    "LAWRENCE": "05075",
    "LEE": "05077",
    "LINCOLN": "05079",
    "LITTLE RIVER": "05081",
    "LOGAN": "05083",
    "LONOKE": "05085",
    "MADISON": "05087",
    "MARION": "05089",
    "MILLER": "05091",
    "MISSISSIPPI": "05093",
    "MONROE": "05095",
    "MONTGOMERY": "05097",
    "NEVADA": "05099",
    "NEWTON": "05101",
    "OUACHITA": "05103",
    "PERRY": "05105",
    "PHILLIPS": "05107",
    "PIKE": "05109",
    "POINSETT": "05111",
    "POLK": "05113",
    "POPE": "05115",
    "PRAIRIE": "05117",
    "PULASKI": "05119",
    "RANDOLPH": "05121",
    "SAINT FRANCIS": "05123",
    "ST FRANCIS": "05123",
    "SALINE": "05125",
    "SCOTT": "05127",
    "SEARCY": "05129",
    "SEBASTIAN": "05131",
    "SEVIER": "05133",
    "SHARP": "05135",
    "STONE": "05137",
    "UNION": "05139",
    "VAN BUREN": "05141",
    "WASHINGTON": "05143",
    "WHITE": "05145",
    "WOODRUFF": "05147",
    "YELL": "05149",
}

_ARCHIVE_LINK_RE = re.compile(
    r'href=["\']([^"\']+\.(?:xlsx|xls|csv|zip)(?:\?[^"\']*)?)["\']', re.IGNORECASE
)
_YEAR_RE = re.compile(r"(199\d|20[0-2]\d)")

AR_PRECINCT_RESULTS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct", pa.string()),
        ("contest", pa.string()),
        ("choice", pa.string()),
        ("party", pa.string()),
        ("election_day_votes", pa.int64()),
        ("early_vote_votes", pa.int64()),
        ("absentee_votes", pa.int64()),
        ("provisional_votes", pa.int64()),
        ("total_votes", pa.int64()),
    ]
)

AR_SUMMARY_RESULTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("line_number", pa.int64()),
        ("contest_name", pa.string()),
        ("choice_name", pa.string()),
        ("party_name", pa.string()),
        ("total_votes", pa.int64()),
        ("percent_of_votes", pa.float64()),
        ("registered_voters", pa.int64()),
        ("ballots_cast", pa.int64()),
        ("num_county_total", pa.int64()),
        ("num_county_reporting", pa.int64()),
        ("over_votes", pa.int64()),
        ("under_votes", pa.int64()),
    ]
)

AR_ARCHIVE_CATALOG_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("inferred_year", pa.int64()),
        ("filename", pa.string()),
        ("file_ext", pa.string()),
        ("url", pa.string()),
    ]
)

AR_GIS_PRECINCTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("object_id", pa.int64()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct", pa.string()),
        ("precinct_code", pa.string()),
        ("vtdst10", pa.string()),
        ("vtdst20", pa.string()),
        ("vtdst30", pa.string()),
        ("edit_date", pa.string()),
        ("acres", pa.float64()),
    ]
)

_AR_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Arkansas 75-county foreign key to dim_county_2022 (05001-05149).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ar_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_ar_precinct_results",
        table_name="ar_precinct_results",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "precinct", "contest", "choice"),
        relationships=_AR_COUNTY_REL,
        caveats=(
            "AR 2024G XLSX has 4 ballot modes (Election Day, Early Vote, Absentee, Provisional).",
            "Upstream link text may say CSV for .xlsx files; parsed via python-calamine.",
        ),
        description="Arkansas 2024G precinct-level election results with 4 ballot-mode splits.",
    ),
    "ar_summary_results": build_state_admin_spec(
        dataset_id="state_admin_ar_summary_results",
        table_name="ar_summary_results",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "line_number", "contest_name", "choice_name"),
        caveats=("Served over HTTP by AR SOS with contest-level overvotes and undervotes.",),
        description="Arkansas SOS summary.csv contest results with overvote/undervote counts.",
    ),
    "ar_archive_catalog": build_state_admin_spec(
        dataset_id="state_admin_ar_archive_catalog",
        table_name="ar_archive_catalog",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "url"),
        caveats=("Discovered 1992-2024 archive links from AR SOS election-results index page.",),
        description="Catalog of Arkansas SOS 1992-2024 downloadable election archive files.",
    ),
    "ar_gis_precincts": build_state_admin_spec(
        dataset_id="state_admin_ar_gis_precincts",
        table_name="ar_gis_precincts",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "object_id"),
        relationships=_AR_COUNTY_REL,
        caveats=(
            "Paginated strictly at page_size=200 for AR GIS FeatureServer/11 maxRecordCount=200.",
            "vtdst30 and edit_date are nullable upstream.",
        ),
        description="Arkansas GIS FeatureServer/11 voting precincts (2,928 polygons).",
    ),
}


@dataclass(frozen=True)
class ArDirectBuildResult:
    """Outputs and receipts produced by `build_ar_direct`."""

    paths: CompanionPaths
    results_parquet: Path
    results_receipt: Path
    results_odcs: Path
    summary_parquet: Path | None
    summary_receipt: Path | None
    summary_odcs: Path | None
    catalog_parquet: Path | None
    catalog_receipt: Path | None
    catalog_odcs: Path | None
    gis_parquet: Path | None
    gis_receipt: Path | None
    gis_odcs: Path | None
    row_counts: dict[str, int]


def map_ar_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map an Arkansas county name (e.g. 'ST. FRANCIS', 'PULASKI') to 5-digit FIPS."""
    norm = normalize_county_name(name, state_abbr="AR")
    if not norm:
        return None
    if eavs_lookup and ("AR", norm) in eavs_lookup:
        return eavs_lookup[("AR", norm)]
    return AR_COUNTY_TO_FIPS.get(norm)


def discover_ar_archive_links(
    html: str,
    *,
    base_url: str = AR_RESULTS_INDEX_URL,
) -> pd.DataFrame:
    """Extract all 1992-2024 `.xlsx`/`.xls`/`.csv`/`.zip` archive URLs from AR SOS HTML."""
    seen: set[str] = set()
    rows: list[dict[str, Any]] = []
    for raw_href in _ARCHIVE_LINK_RE.findall(html):
        full_url = parse.urljoin(base_url, raw_href.strip())
        if full_url in seen:
            continue
        seen.add(full_url)
        fname = Path(parse.urlparse(full_url).path).name
        ext = Path(fname).suffix.lstrip(".").lower()
        m = _YEAR_RE.search(fname)
        inferred_year = int(m.group(1)) if m else None
        rows.append(
            {
                "State_Abbr": "AR",
                "inferred_year": inferred_year,
                "filename": fname,
                "file_ext": ext,
                "url": full_url,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), AR_ARCHIVE_CATALOG_SCHEMA).reset_index(drop=True)


def parse_ar_2024g_xlsx(
    xlsx_path: Path,
    *,
    year: int = 2024,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse AR 2024G precinct results XLSX via `calamine` with 4 ballot-mode splits."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=0, dtype=str)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), AR_PRECINCT_RESULTS_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}
    for req in ("county", "precinct", "contest", "choice"):
        if req not in lut:
            raise ValueError(f"AR precinct XLSX {xlsx_path} missing required column {req!r}.")

    def _s(name: str) -> pd.Series:
        col = lut.get(name.lower())
        if col is None:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        return clean_opt_str(raw[col])

    counties = _s("county")
    fips_vals = [
        map_ar_county_to_fips(v if pd.notna(v) else None, eavs_lookup=eavs_lookup)
        for v in counties.tolist()
    ]
    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(raw),
            "State_Abbr": ["AR"] * len(raw),
            "county_fips_2022": fips_vals,
            "county_name": counties,
            "precinct": _s("precinct"),
            "contest": _s("contest"),
            "choice": _s("choice"),
            "party": _s("party"),
            "election_day_votes": _s("election day"),
            "early_vote_votes": _s("early vote"),
            "absentee_votes": _s("absentee"),
            "provisional_votes": _s("provisional"),
            "total_votes": _s("total votes"),
        }
    )
    return apply_arrow_schema(out, AR_PRECINCT_RESULTS_SCHEMA).reset_index(drop=True)


def parse_ar_summary_csv(csv_path: Path) -> pd.DataFrame:
    """Parse AR SOS `summary.csv` including overvotes and undervotes."""
    enc = detect_text_encoding(csv_path)
    raw = pd.read_csv(Path(csv_path), dtype=str, encoding=enc)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), AR_SUMMARY_RESULTS_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}

    def _s(name: str) -> pd.Series:
        col = lut.get(name.lower())
        if col is None:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        return clean_opt_str(raw[col])

    out = pd.DataFrame(
        {
            "State_Abbr": ["AR"] * len(raw),
            "line_number": _s("line number"),
            "contest_name": _s("contest name"),
            "choice_name": _s("choice name"),
            "party_name": _s("party name"),
            "total_votes": _s("total votes"),
            "percent_of_votes": _s("percent of votes"),
            "registered_voters": _s("registered voters"),
            "ballots_cast": _s("ballots cast"),
            "num_county_total": _s("num county total"),
            "num_county_reporting": _s("num county rptg"),
            "over_votes": _s("over votes"),
            "under_votes": _s("under votes"),
        }
    )
    return apply_arrow_schema(out, AR_SUMMARY_RESULTS_SCHEMA).reset_index(drop=True)


def parse_ar_gis_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize AR GIS FeatureServer/11 precincts, prepending state_fips to 3-digit county_fips."""
    rows: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        st_fp = str(attrs.get("state_fips") or "05").strip().zfill(2)
        co_fp_raw = attrs.get("county_fips")
        fips5: str | None = None
        if co_fp_raw is not None and str(co_fp_raw).strip():
            digits = re.sub(r"\D", "", str(co_fp_raw))
            if len(digits) == 5:
                fips5 = digits
            elif digits:
                fips5 = f"{st_fp}{digits.zfill(3)}"
        rows.append(
            {
                "State_Abbr": "AR",
                "object_id": attrs.get("objectid"),
                "county_fips_2022": fips5,
                "county_name": (
                    str(attrs["county_name"]).strip()
                    if attrs.get("county_name") is not None
                    else None
                ),
                "precinct": (
                    str(attrs["precinct"]).strip() if attrs.get("precinct") is not None else None
                ),
                "precinct_code": (
                    str(attrs["precinct_code_1"]).strip()
                    if attrs.get("precinct_code_1") is not None
                    else None
                ),
                "vtdst10": (
                    str(attrs["vtdst10"]).strip() if attrs.get("vtdst10") is not None else None
                ),
                "vtdst20": (
                    str(attrs["vtdst20"]).strip() if attrs.get("vtdst20") is not None else None
                ),
                "vtdst30": (
                    str(attrs["vtdst30"]).strip() if attrs.get("vtdst30") is not None else None
                ),
                "edit_date": (
                    str(attrs["edit_date"]).strip() if attrs.get("edit_date") is not None else None
                ),
                "acres": attrs.get("acres"),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), AR_GIS_PRECINCTS_SCHEMA).reset_index(drop=True)


def build_ar_direct(
    data_dir: Path | None = None,
    *,
    xlsx_url: str = AR_2024G_XLSX_URL,
    summary_url: str = AR_SUMMARY_CSV_URL,
    index_url: str = AR_RESULTS_INDEX_URL,
    gis_url: str = AR_GIS_PRECINCTS_URL,
    include_summary: bool = True,
    include_catalog: bool = True,
    include_gis: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> ArDirectBuildResult:
    """Fetch, parse, and write AR precinct results, archive catalog, summary, and GIS precincts."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    eavs_lookup = load_eavs_county_lookup(data_dir)

    xlsx_path, xlsx_sha = fetch_with_content_guard(
        xlsx_url,
        paths.raw_dir / "ar_2024g_precinct_results.xlsx",
        tier=TIER,
        expected_kind="xlsx",
        transport=eff_transport,
        offline=offline,
        label="AR 2024G precinct results XLSX",
    )
    res_df = parse_ar_2024g_xlsx(xlsx_path, year=2024, eavs_lookup=eavs_lookup)
    res_pq, res_rec = write_parquet_with_receipt(
        res_df,
        paths.external_dir / "ar_precinct_results.parquet",
        source_urls=[xlsx_url],
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256={xlsx_path.name: xlsx_sha},
    )
    res_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(res_pq, DATASET_SPECS["ar_precinct_results"]),
        res_pq.with_suffix(".odcs.json"),
    )
    row_counts: dict[str, int] = {"ar_precinct_results": len(res_df)}

    summary_pq = summary_rec = summary_odcs = None
    if include_summary:
        sum_path, sum_sha = fetch_with_content_guard(
            summary_url,
            paths.raw_dir / "ar_summary.csv",
            tier=TIER,
            expected_kind="csv",
            transport=eff_transport,
            offline=offline,
            label="AR summary.csv",
        )
        sum_df = parse_ar_summary_csv(sum_path)
        summary_pq, summary_rec = write_parquet_with_receipt(
            sum_df,
            paths.external_dir / "ar_summary_results.parquet",
            source_urls=[summary_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={sum_path.name: sum_sha},
        )
        summary_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(summary_pq, DATASET_SPECS["ar_summary_results"]),
            summary_pq.with_suffix(".odcs.json"),
        )
        row_counts["ar_summary_results"] = len(sum_df)

    catalog_pq = catalog_rec = catalog_odcs = None
    if include_catalog:
        idx_path, idx_sha = fetch_with_content_guard(
            index_url,
            paths.raw_dir / "ar_results_index.html",
            tier=TIER,
            expected_kind="binary",
            transport=eff_transport,
            offline=offline,
            label="AR SOS election-results archive page",
        )
        cat_df = discover_ar_archive_links(
            idx_path.read_text(encoding="utf-8", errors="replace"),
            base_url=index_url,
        )
        catalog_pq, catalog_rec = write_parquet_with_receipt(
            cat_df,
            paths.external_dir / "ar_archive_catalog.parquet",
            source_urls=[index_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={idx_path.name: idx_sha},
        )
        catalog_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(catalog_pq, DATASET_SPECS["ar_archive_catalog"]),
            catalog_pq.with_suffix(".odcs.json"),
        )
        row_counts["ar_archive_catalog"] = len(cat_df)

    gis_pq = gis_rec = gis_odcs = None
    if include_gis:
        gis_cache = paths.raw_dir / "ar_gis_precincts.json"
        if gis_cache.is_file() and gis_cache.stat().st_size > 0:
            features = json.loads(gis_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached AR GIS file {gis_cache}."
            )
        else:
            features = fetch_arcgis_paginated(
                gis_url,
                transport=eff_transport,
                out_fields="*",
                page_size=AR_GIS_PAGE_SIZE,
            )
            write_text_atomic(json.dumps(features, indent=2) + "\n", gis_cache)
        gis_df = parse_ar_gis_features(features)
        gis_pq, gis_rec = write_parquet_with_receipt(
            gis_df,
            paths.external_dir / "ar_gis_precincts.parquet",
            source_urls=[gis_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={gis_cache.name: file_sha256(gis_cache)},
            extra_meta={"page_size": AR_GIS_PAGE_SIZE},
        )
        gis_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(gis_pq, DATASET_SPECS["ar_gis_precincts"]),
            gis_pq.with_suffix(".odcs.json"),
        )
        row_counts["ar_gis_precincts"] = len(gis_df)

    logger.success(f"Built AR direct state_admin artifacts: {row_counts}")
    return ArDirectBuildResult(
        paths=paths,
        results_parquet=res_pq,
        results_receipt=res_rec,
        results_odcs=res_odcs,
        summary_parquet=summary_pq,
        summary_receipt=summary_rec,
        summary_odcs=summary_odcs,
        catalog_parquet=catalog_pq,
        catalog_receipt=catalog_rec,
        catalog_odcs=catalog_odcs,
        gis_parquet=gis_pq,
        gis_receipt=gis_rec,
        gis_odcs=gis_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest AR precinct archive & GIS precincts.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--skip-gis", action="store_true", help="Skip AR GIS pagination.")
    args = parser.parse_args(argv)
    build_ar_direct(args.data_dir, include_gis=not args.skip_gis, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "AR_2024G_XLSX_URL",
    "AR_ARCHIVE_CATALOG_SCHEMA",
    "AR_COUNTY_TO_FIPS",
    "AR_GIS_PAGE_SIZE",
    "AR_GIS_PRECINCTS_SCHEMA",
    "AR_GIS_PRECINCTS_URL",
    "AR_PRECINCT_RESULTS_SCHEMA",
    "AR_RESULTS_INDEX_URL",
    "AR_SUMMARY_CSV_URL",
    "AR_SUMMARY_RESULTS_SCHEMA",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "TIER",
    "ArDirectBuildResult",
    "build_ar_direct",
    "discover_ar_archive_links",
    "main",
    "map_ar_county_to_fips",
    "parse_ar_2024g_xlsx",
    "parse_ar_gis_features",
    "parse_ar_summary_csv",
]
