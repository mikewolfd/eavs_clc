"""Tier A connector for Michigan MVIC `VoterCount.txt` and 3,895 Voting Precincts GIS.

1. MVIC fixed-width ``VoterCount/DownloadFile`` (83 Michigan counties ``26001``-``26165``,
   no header row, parsed via ``line.rsplit(None, 1)`` to preserve multi-word county names
   like ``Grand Traverse``, ``St. Clair``, ``St. Joseph``, and ``Van Buren``).
2. Michigan GIS Open Data ``VotingPrecinct/FeatureServer/0`` (3,895 precincts with
   ``RegisteredVoters``, ``ActiveVoters``, and ``TabulatorVoterAssist`` voting equipment model).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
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
    assert_disk_headroom,
    assert_tier_a_url_safe,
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
    normalize_county_name,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_mi"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/mi"

MI_VOTER_COUNT_URL: str = "https://mvic.sos.state.mi.us/VoterCount/DownloadFile"
MI_PRECINCTS_GIS_URL: str = (
    "https://services3.arcgis.com/dxRQUfTDNtfqZ301/arcgis/rest/services/"
    "VotingPrecinct/FeatureServer/0"
)

# Complete Census-verified 83 Michigan counties (26001..26165).
MI_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALCONA": "26001",
    "ALGER": "26003",
    "ALLEGAN": "26005",
    "ALPENA": "26007",
    "ANTRIM": "26009",
    "ARENAC": "26011",
    "BARAGA": "26013",
    "BARRY": "26015",
    "BAY": "26017",
    "BENZIE": "26019",
    "BERRIEN": "26021",
    "BRANCH": "26023",
    "CALHOUN": "26025",
    "CASS": "26027",
    "CHARLEVOIX": "26029",
    "CHEBOYGAN": "26031",
    "CHIPPEWA": "26033",
    "CLARE": "26035",
    "CLINTON": "26037",
    "CRAWFORD": "26039",
    "DELTA": "26041",
    "DICKINSON": "26043",
    "EATON": "26045",
    "EMMET": "26047",
    "GENESEE": "26049",
    "GLADWIN": "26051",
    "GOGEBIC": "26053",
    "GRAND TRAVERSE": "26055",
    "GRATIOT": "26057",
    "HILLSDALE": "26059",
    "HOUGHTON": "26061",
    "HURON": "26063",
    "INGHAM": "26065",
    "IONIA": "26067",
    "IOSCO": "26069",
    "IRON": "26071",
    "ISABELLA": "26073",
    "JACKSON": "26075",
    "KALAMAZOO": "26077",
    "KALKASKA": "26079",
    "KENT": "26081",
    "KEWEENAW": "26083",
    "LAKE": "26085",
    "LAPEER": "26087",
    "LEELANAU": "26089",
    "LENAWEE": "26091",
    "LIVINGSTON": "26093",
    "LUCE": "26095",
    "MACKINAC": "26097",
    "MACOMB": "26099",
    "MANISTEE": "26101",
    "MARQUETTE": "26103",
    "MASON": "26105",
    "MECOSTA": "26107",
    "MENOMINEE": "26109",
    "MIDLAND": "26111",
    "MISSAUKEE": "26113",
    "MONROE": "26115",
    "MONTCALM": "26117",
    "MONTMORENCY": "26119",
    "MUSKEGON": "26121",
    "NEWAYGO": "26123",
    "OAKLAND": "26125",
    "OCEANA": "26127",
    "OGEMAW": "26129",
    "ONTONAGON": "26131",
    "OSCEOLA": "26133",
    "OSCODA": "26135",
    "OTSEGO": "26137",
    "OTTAWA": "26139",
    "PRESQUE ISLE": "26141",
    "ROSCOMMON": "26143",
    "SAGINAW": "26145",
    "ST CLAIR": "26147",
    "STCLAIR": "26147",
    "SAINT CLAIR": "26147",
    "ST JOSEPH": "26149",
    "STJOSEPH": "26149",
    "SAINT JOSEPH": "26149",
    "SANILAC": "26151",
    "SCHOOLCRAFT": "26153",
    "SHIAWASSEE": "26155",
    "TUSCOLA": "26157",
    "VAN BUREN": "26159",
    "WASHTENAW": "26161",
    "WAYNE": "26163",
    "WEXFORD": "26165",
}

MI_VOTER_COUNT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("registered_voters", pa.int64()),
)

MI_PRECINCTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("mcd_fips_5", pa.string()),
    ("precinct_id", pa.string()),
    ("precinct_code", pa.string()),
    ("vtd", pa.string()),
    ("ward", pa.string()),
    ("precinct", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("precinct_long_name", pa.string()),
    ("registered_voters", pa.int64()),
    ("active_voters", pa.int64()),
    ("tabulator_voter_assist", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mi_mvic_voter_count": build_state_admin_spec(
        dataset_id="st_mi_mvic_voter_count",
        table_name="mi_mvic_voter_count",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Michigan 83 counties (26001-26165).",
            ),
        ),
        caveats=("Parsed with rsplit(None, 1) to preserve multi-word county names.",),
        description="Michigan MVIC county registered voter counts (83 counties).",
    ),
    "mi_voting_precincts": build_state_admin_spec(
        dataset_id="st_mi_voting_precincts",
        table_name="mi_voting_precincts",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "precinct_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Michigan 83 counties (26001-26165).",
            ),
        ),
        description="Michigan 3,895 precincts with RegisteredVoters, ActiveVoters, & equipment.",
    ),
}


@dataclass(frozen=True)
class MiBuildResult:
    """Artifacts produced by `build_mi_admin`."""

    paths: CompanionPaths
    voter_count_parquet: Path
    precincts_parquet: Path
    row_counts: dict[str, int]


def map_mi_county_fips(name: object) -> str:
    """Map a Michigan county name to its 5-digit Census FIPS (`26001`..`26165`)."""
    norm = normalize_county_name(str(name or ""), state_abbr="MI")
    if norm not in MI_COUNTY_NAME_TO_FIPS:
        raise ValueError(f"Unmatched Michigan county name: {name!r} (normalized={norm!r}).")
    return MI_COUNTY_NAME_TO_FIPS[norm]


def parse_mi_voter_count_txt(txt_path: Path, *, year: int = 2026) -> pd.DataFrame:
    """Parse headerless fixed-width MI `VoterCount.txt` using `rsplit(None, 1)`."""
    enc = detect_text_encoding(txt_path)
    records: list[dict[str, Any]] = []
    for raw_line in Path(txt_path).read_text(encoding=enc).splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.rsplit(None, 1)
        if len(parts) != 2:
            raise ValueError(f"Malformed MI VoterCount line: {raw_line!r}")
        cname, cnt_raw = parts[0].strip(), parts[1].strip().replace(",", "")
        if cname.upper() in {"COUNTY", "TOTAL", "STATEWIDE", "STATEWIDE TOTAL"}:
            continue
        fips = map_mi_county_fips(cname)
        records.append(
            {
                "Year": int(year),
                "State_Abbr": "MI",
                "county_fips_2022": fips,
                "county_fips_2020": fips,
                "county_name": cname,
                "registered_voters": int(cnt_raw),
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values("county_fips_2022", kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, MI_VOTER_COUNT_SCHEMA)


def parse_mi_voting_precincts(
    features: Sequence[Mapping[str, Any]], *, default_year: int = 2026
) -> pd.DataFrame:
    """Parse Michigan VotingPrecinct ArcGIS features (incl. `TabulatorVoterAssist`)."""
    records: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat.get("attributes"), Mapping) else feat
        if not isinstance(attrs, Mapping):
            continue
        cfp_raw = clean_opt_str_scalar(attrs.get("CountyFIPS"))
        fips5: str | None = None
        if cfp_raw:
            digits = re.sub(r"\D", "", cfp_raw)
            if len(digits) == 3:
                fips5 = f"26{digits}"
            elif len(digits) == 5 and digits.startswith("26"):
                fips5 = digits
        eyr_raw = attrs.get("ElectionYear")
        yr = int(eyr_raw) if eyr_raw is not None and str(eyr_raw).strip() else int(default_year)
        pid = clean_opt_str_scalar(attrs.get("PrecinctID") or attrs.get("PrecinctCode")) or ""
        if not pid:
            continue
        reg = attrs.get("RegisteredVoters")
        act = attrs.get("ActiveVoters")
        records.append(
            {
                "Year": yr,
                "State_Abbr": "MI",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "mcd_fips_5": (clean_opt_str_scalar(attrs.get("MCDFIPS")) or "").zfill(5) or None,
                "precinct_id": pid,
                "precinct_code": clean_opt_str_scalar(attrs.get("PrecinctCode")),
                "vtd": clean_opt_str_scalar(attrs.get("VTD")),
                "ward": clean_opt_str_scalar(attrs.get("Ward")),
                "precinct": clean_opt_str_scalar(attrs.get("Precinct")),
                "jurisdiction_name": clean_opt_str_scalar(attrs.get("JurisdictionName")),
                "precinct_long_name": clean_opt_str_scalar(attrs.get("PrecinctLongName")),
                "registered_voters": int(reg) if reg is not None else None,
                "active_voters": int(act) if act is not None else None,
                "tabulator_voter_assist": clean_opt_str_scalar(attrs.get("TabulatorVoterAssist")),
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["county_fips_2022", "precinct_id"], kind="mergesort").reset_index(
            drop=True
        )
    return apply_arrow_schema(df, MI_PRECINCTS_SCHEMA)


def build_mi_admin(
    data_dir: Path | None = None,
    *,
    voter_count_url: str = MI_VOTER_COUNT_URL,
    precincts_url: str = MI_PRECINCTS_GIS_URL,
    year: int = 2026,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MiBuildResult:
    """Fetch (or read cached) MI MVIC VoterCount & 3,895 Voting Precincts into Parquet."""
    assert_tier_a_url_safe(voter_count_url)
    assert_tier_a_url_safe(precincts_url)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    vc_txt = paths.raw_dir / f"mi_voter_count_{year}.txt"
    prec_json = paths.raw_dir / f"mi_voting_precincts_{year}.json"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        _, vc_sha = fetch_with_content_guard(
            voter_count_url,
            vc_txt,
            tier=CONNECTOR_TIER,
            expected_kind="text",
            client=client,
            offline=offline,
            label="MI MVIC VoterCount.txt",
        )
        if offline:
            if not prec_json.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {prec_json}."
                )
            features = json.loads(prec_json.read_text(encoding="utf-8"))
        else:
            features = fetch_arcgis_paginated(
                precincts_url, client=client, page_size=2_000, max_pages=50
            )
            write_text_atomic(json.dumps(features) + "\n", prec_json)

    vc_df = parse_mi_voter_count_txt(vc_txt, year=year)
    prec_df = parse_mi_voting_precincts(features, default_year=year)

    vc_pq, _ = write_parquet_with_receipt(
        vc_df,
        paths.external_dir / "mi_mvic_voter_count.parquet",
        source_urls=[voter_count_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={vc_txt.name: vc_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "county_count": int(vc_df["county_fips_2022"].nunique()),
        },
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(vc_pq, DATASET_SPECS["mi_mvic_voter_count"]),
        vc_pq.with_suffix(".odcs.json"),
    )

    prec_pq, _ = write_parquet_with_receipt(
        prec_df,
        paths.external_dir / "mi_voting_precincts.parquet",
        source_urls=[precincts_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={prec_json.name: file_sha256(prec_json)},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(prec_pq, DATASET_SPECS["mi_voting_precincts"]),
        prec_pq.with_suffix(".odcs.json"),
    )

    counts = {"mi_mvic_voter_count": len(vc_df), "mi_voting_precincts": len(prec_df)}
    logger.success(f"Built Michigan admin artifacts: {counts}")
    return MiBuildResult(
        paths=paths,
        voter_count_parquet=vc_pq,
        precincts_parquet=prec_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build MI VoterCount & voting precincts tables.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--year", type=int, default=2026)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_mi_admin(args.data_dir, year=args.year, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "MI_COUNTY_NAME_TO_FIPS",
    "MI_PRECINCTS_GIS_URL",
    "MI_PRECINCTS_SCHEMA",
    "MI_VOTER_COUNT_SCHEMA",
    "MI_VOTER_COUNT_URL",
    "SUBDIR",
    "MiBuildResult",
    "build_mi_admin",
    "main",
    "map_mi_county_fips",
    "parse_mi_voter_count_txt",
    "parse_mi_voting_precincts",
]
