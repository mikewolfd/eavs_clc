"""Tier A connector for Tennessee SOS graduated zero-WAF S3 precinct results & indexes.

Connects to relocated ``sos.tn.gov/elections/results`` & ``/elections/statistics`` (explicit
browser User-Agent) and direct zero-WAF S3 ``sos-prod.tnsosgovfiles.com`` precinct workbooks
(e.g., ``20261103ResultsbyPrecinct.xlsx``), unpivoting the 10-slot wide candidate layout via
``calamine`` across all 95 Tennessee counties (``47001``-``47189``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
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
    assert_disk_headroom,
    assert_tier_a_url_safe,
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
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "state_admin_tn"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/tn"

TN_BROWSER_USER_AGENT: str = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
TN_RESULTS_INDEX_URL: str = "https://sos.tn.gov/elections/results"
TN_STATS_INDEX_URL: str = "https://sos.tn.gov/elections/statistics"
TN_2026G_PRECINCT_XLSX_URL: str = (
    "https://sos-prod.tnsosgovfiles.com/s3fs-public/document/20261103ResultsbyPrecinct.xlsx"
)
_TN_S3_LINK_RE = re.compile(
    r"https?://[^\s'\"<>]*tnsosgovfiles\.com[^\s'\"<>]+\.(?:xlsx?|pdf)", re.IGNORECASE
)

# Complete Census-verified 95 Tennessee counties (47001..47189).
TN_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ANDERSON": "47001",
    "BEDFORD": "47003",
    "BENTON": "47005",
    "BLEDSOE": "47007",
    "BLOUNT": "47009",
    "BRADLEY": "47011",
    "CAMPBELL": "47013",
    "CANNON": "47015",
    "CARROLL": "47017",
    "CARTER": "47019",
    "CHEATHAM": "47021",
    "CHESTER": "47023",
    "CLAIBORNE": "47025",
    "CLAY": "47027",
    "COCKE": "47029",
    "COFFEE": "47031",
    "CROCKETT": "47033",
    "CUMBERLAND": "47035",
    "DAVIDSON": "47037",
    "DECATUR": "47039",
    "DEKALB": "47041",
    "DE KALB": "47041",
    "DICKSON": "47043",
    "DYER": "47045",
    "FAYETTE": "47047",
    "FENTRESS": "47049",
    "FRANKLIN": "47051",
    "GIBSON": "47053",
    "GILES": "47055",
    "GRAINGER": "47057",
    "GREENE": "47059",
    "GRUNDY": "47061",
    "HAMBLEN": "47063",
    "HAMILTON": "47065",
    "HANCOCK": "47067",
    "HARDEMAN": "47069",
    "HARDIN": "47071",
    "HAWKINS": "47073",
    "HAYWOOD": "47075",
    "HENDERSON": "47077",
    "HENRY": "47079",
    "HICKMAN": "47081",
    "HOUSTON": "47083",
    "HUMPHREYS": "47085",
    "JACKSON": "47087",
    "JEFFERSON": "47089",
    "JOHNSON": "47091",
    "KNOX": "47093",
    "LAKE": "47095",
    "LAUDERDALE": "47097",
    "LAWRENCE": "47099",
    "LEWIS": "47101",
    "LINCOLN": "47103",
    "LOUDON": "47105",
    "MCMINN": "47107",
    "MC MINN": "47107",
    "MCNAIRY": "47109",
    "MC NAIRY": "47109",
    "MACON": "47111",
    "MADISON": "47113",
    "MARION": "47115",
    "MARSHALL": "47117",
    "MAURY": "47119",
    "MEIGS": "47121",
    "MONROE": "47123",
    "MONTGOMERY": "47125",
    "MOORE": "47127",
    "MORGAN": "47129",
    "OBION": "47131",
    "OVERTON": "47133",
    "PERRY": "47135",
    "PICKETT": "47137",
    "POLK": "47139",
    "PUTNAM": "47141",
    "RHEA": "47143",
    "ROANE": "47145",
    "ROBERTSON": "47147",
    "RUTHERFORD": "47149",
    "SCOTT": "47151",
    "SEQUATCHIE": "47153",
    "SEVIER": "47155",
    "SHELBY": "47157",
    "SMITH": "47159",
    "STEWART": "47161",
    "SULLIVAN": "47163",
    "SUMNER": "47165",
    "TIPTON": "47167",
    "TROUSDALE": "47169",
    "UNICOI": "47171",
    "UNION": "47173",
    "VAN BUREN": "47175",
    "WARREN": "47177",
    "WASHINGTON": "47179",
    "WAYNE": "47181",
    "WEAKLEY": "47183",
    "WHITE": "47185",
    "WILLIAMSON": "47187",
    "WILSON": "47189",
}

TN_PRECINCT_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("precinct_seq", pa.string()),
    ("precinct_name", pa.string()),
    ("ballot_seq_id", pa.string()),
    ("juris_id", pa.string()),
    ("sec_juris_id", pa.string()),
    ("cand_group", pa.string()),
    ("office_name", pa.string()),
    ("election_date", pa.string()),
    ("election_type", pa.string()),
    ("candidate_slot", pa.int64()),
    ("candidate_name", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
)

TN_COUNTY_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("election_date", pa.string()),
    ("office_name", pa.string()),
    ("candidate_name", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
    ("precinct_count", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "tn_precinct_results": build_state_admin_spec(
        dataset_id="st_tn_precinct_results",
        table_name="tn_precinct_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "election_date",
            "county_fips_2022",
            "precinct_seq",
            "office_name",
            "cand_group",
            "candidate_slot",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Tennessee 95 counties (47001-47189).",
            ),
        ),
        description="Tennessee SOS graduated zero-WAF S3 precinct-level election results.",
    ),
    "tn_county_results": build_state_admin_spec(
        dataset_id="st_tn_county_results",
        table_name="tn_county_results",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("election_date", "county_fips_2022", "office_name", "candidate_name", "party"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Tennessee 95 counties (47001-47189).",
            ),
        ),
        description="County-level rollup of Tennessee SOS precinct election results.",
    ),
}


@dataclass(frozen=True)
class TnBuildResult:
    """Artifacts produced by `build_tn_results`."""

    paths: CompanionPaths
    precinct_parquet: Path
    county_parquet: Path
    row_counts: dict[str, int]


def map_tn_county_fips(name: object) -> str:
    """Map one of the 95 Tennessee counties to 5-digit Census FIPS (`47001`..`47189`)."""
    norm = normalize_county_name(str(name or ""), state_abbr="TN")
    if norm not in TN_COUNTY_NAME_TO_FIPS:
        raise ValueError(f"Unmatched Tennessee county: {name!r} (normalized={norm!r}).")
    return TN_COUNTY_NAME_TO_FIPS[norm]


def discover_tn_s3_links(html: str) -> list[str]:
    """Discover zero-WAF `sos-prod.tnsosgovfiles.com` asset links from relocated TN SOS pages."""
    return sorted(set(_TN_S3_LINK_RE.findall(html)))


def parse_tn_precinct_results_xlsx(xlsx_path: Path, *, default_year: int = 2026) -> pd.DataFrame:
    """Unpivot wide 10-slot Tennessee S3 `ResultsbyPrecinct.xlsx` via `calamine`."""
    df_raw = read_excel_calamine(xlsx_path, sheet_name=0, header=0)
    if df_raw.empty:
        return apply_arrow_schema(pd.DataFrame(), TN_PRECINCT_RESULTS_SCHEMA)

    col_map = {str(c).strip().upper(): c for c in df_raw.columns}
    slots = [i for i in range(1, 21) if f"RNAME{i}" in col_map and f"PVTALLY{i}" in col_map]
    if not slots:
        raise ValueError(
            f"TN precinct XLSX missing RNAME*/PVTALLY* columns: {list(df_raw.columns)}"
        )

    def _s(row: dict[str, Any], key: str) -> str:
        orig = col_map.get(key)
        return clean_opt_str_scalar(row.get(orig)) or "" if orig is not None else ""

    records: list[dict[str, Any]] = []
    for row in df_raw.to_dict("records"):
        cname = _s(row, "COUNTY")
        if not cname or cname.upper() in {"TOTAL", "STATEWIDE"}:
            continue
        fips = map_tn_county_fips(cname)
        edate = _s(row, "ELECTDATE")[:10]
        m_yr = re.search(r"(19|20)\d{2}", edate + xlsx_path.name)
        yr = int(m_yr.group(0)) if m_yr else default_year
        pseq = _s(row, "PRCTSEQ").zfill(4)
        pname = _s(row, "PRECINCT")
        bseq = _s(row, "BALSEQID")
        jid = _s(row, "JURISID")
        sjid = _s(row, "SECJURISID")
        cg = _s(row, "CANDGROUP")
        office = _s(row, "OFFICENAME")
        etype = _s(row, "ELECTTYPE")

        for slot in slots:
            rname = _s(row, f"RNAME{slot}")
            if not rname:
                continue
            tally_raw = row.get(col_map[f"PVTALLY{slot}"])
            if tally_raw is None or pd.isna(tally_raw) or str(tally_raw).strip() == "":
                continue
            votes = int(float(str(tally_raw).replace(",", "").strip()))
            party = _s(row, f"PARTY{slot}")
            records.append(
                {
                    "Year": yr,
                    "State_Abbr": "TN",
                    "county_fips_2022": fips,
                    "county_fips_2020": fips,
                    "county_name": cname,
                    "precinct_seq": pseq,
                    "precinct_name": pname,
                    "ballot_seq_id": bseq,
                    "juris_id": jid,
                    "sec_juris_id": sjid,
                    "cand_group": cg,
                    "office_name": office,
                    "election_date": edate,
                    "election_type": etype,
                    "candidate_slot": slot,
                    "candidate_name": rname,
                    "party": party,
                    "votes": votes,
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), TN_PRECINCT_RESULTS_SCHEMA)


def summarize_tn_county_results(precinct_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate Tennessee precinct results to county x office x candidate totals."""
    if precinct_df.empty:
        return apply_arrow_schema(pd.DataFrame(), TN_COUNTY_RESULTS_SCHEMA)
    grouped = (
        precinct_df.groupby(
            [
                "Year",
                "State_Abbr",
                "county_fips_2022",
                "county_fips_2020",
                "county_name",
                "election_date",
                "office_name",
                "candidate_name",
                "party",
            ],
            as_index=False,
            sort=True,
        )
        .agg(
            votes=("votes", "sum"),
            precinct_count=("precinct_seq", "nunique"),
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(grouped, TN_COUNTY_RESULTS_SCHEMA)


def build_tn_results(
    data_dir: Path | None = None,
    *,
    xlsx_url: str = TN_2026G_PRECINCT_XLSX_URL,
    year: int = 2026,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> TnBuildResult:
    """Fetch (or read cached) TN S3 precinct XLSX and write precinct & county Parquets."""
    assert_tier_a_url_safe(xlsx_url)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    raw_xlsx = paths.raw_dir / f"tn_precinct_results_{year}g.xlsx"
    eff_transport = blocked_network_transport() if offline else transport
    with httpx.Client(
        headers={"User-Agent": TN_BROWSER_USER_AGENT},
        follow_redirects=True,
        timeout=90.0,
        transport=eff_transport,
    ) as client:
        _, xsha = fetch_with_content_guard(
            xlsx_url,
            raw_xlsx,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            client=client,
            offline=offline,
            label=f"TN {year}G Precinct XLSX",
        )

    prec_df = parse_tn_precinct_results_xlsx(raw_xlsx, default_year=year)
    cnty_df = summarize_tn_county_results(prec_df)

    prec_pq, _ = write_parquet_with_receipt(
        prec_df,
        paths.external_dir / "tn_precinct_results.parquet",
        source_urls=[xlsx_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={raw_xlsx.name: xsha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "county_count": int(prec_df["county_fips_2022"].nunique()) if not prec_df.empty else 0,
        },
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(prec_pq, DATASET_SPECS["tn_precinct_results"]),
        prec_pq.with_suffix(".odcs.json"),
    )

    cnty_pq, _ = write_parquet_with_receipt(
        cnty_df,
        paths.external_dir / "tn_county_results.parquet",
        source_urls=[xlsx_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={raw_xlsx.name: xsha},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(cnty_pq, DATASET_SPECS["tn_county_results"]),
        cnty_pq.with_suffix(".odcs.json"),
    )

    counts = {"tn_precinct_results": len(prec_df), "tn_county_results": len(cnty_df)}
    logger.success(f"Built Tennessee S3 election results artifacts: {counts}")
    return TnBuildResult(
        paths=paths,
        precinct_parquet=prec_pq,
        county_parquet=cnty_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Tennessee S3 precinct & county results.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--year", type=int, default=2026)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_tn_results(args.data_dir, year=args.year, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "SUBDIR",
    "TN_2026G_PRECINCT_XLSX_URL",
    "TN_BROWSER_USER_AGENT",
    "TN_COUNTY_NAME_TO_FIPS",
    "TN_COUNTY_RESULTS_SCHEMA",
    "TN_PRECINCT_RESULTS_SCHEMA",
    "TN_RESULTS_INDEX_URL",
    "TN_STATS_INDEX_URL",
    "TnBuildResult",
    "build_tn_results",
    "discover_tn_s3_links",
    "main",
    "map_tn_county_fips",
    "parse_tn_precinct_results_xlsx",
    "summarize_tn_county_results",
]
