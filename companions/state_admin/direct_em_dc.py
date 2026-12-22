"""Tier A connector for DC Board of Elections (DCBOE) Certified Results CSVs & XML.

Ingests graduated zero-WAF precinct-and-ward certified general election results directly from
``electionresults.dcboe.org/Downloads/Reports/`` across 2020G-2026G (CSV and XML via stdlib
``xml.etree.ElementTree``), tagging all rows with DC FIPS ``11001`` and classifying contest
sentinels ``-2`` (Registered Voters Total) and ``-1`` (Ballots Cast Total).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any
import xml.etree.ElementTree as ET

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
from companions.state_admin._helpers import build_state_admin_spec, detect_text_encoding
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "state_admin_dc_dcboe"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/dc"
DC_COUNTY_FIPS: str = "11001"

DC_CERTIFIED_CSV_URLS: dict[int, str] = {
    2020: "https://electionresults.dcboe.org/Downloads/Reports/November_3_2020_General_Election_Certified_Results.csv",
    2022: "https://electionresults.dcboe.org/Downloads/Reports/November_8_2022_General_Election_Certified_Results.csv",
    2024: "https://electionresults.dcboe.org/Downloads/Reports/November_5_2024_General_Election_Certified_Results.csv",
    2026: "https://electionresults.dcboe.org/Downloads/Reports/November_3_2026_General_Election_Certified_Results.csv",
}

DC_CERTIFIED_XML_URLS: dict[int, str] = {
    yr: url.removesuffix(".csv") + ".xml" for yr, url in DC_CERTIFIED_CSV_URLS.items()
}

DC_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("election_date", pa.string()),
    ("election_name", pa.string()),
    ("contest_number", pa.int64()),
    ("contest_name", pa.string()),
    ("row_kind", pa.string()),
    ("ward_number", pa.string()),
    ("precinct_number", pa.string()),
    ("candidate", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
    ("source_format", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "dc_certified_results": build_state_admin_spec(
        dataset_id="st_dc_dcboe_certified_results",
        table_name="dc_certified_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "Year",
            "contest_number",
            "ward_number",
            "precinct_number",
            "candidate",
            "party",
            "source_format",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="District of Columbia county-equivalent FIPS 11001.",
            ),
        ),
        caveats=(
            "ContestNumber -2 encodes Registered Voters Total and -1 encodes Ballots Cast Total.",
        ),
        description="DCBOE 2020G-2026G precinct-and-ward certified general election results.",
    ),
}


@dataclass(frozen=True)
class DcResultsBuildResult:
    """Artifacts produced by `build_dc_results`."""

    paths: CompanionPaths
    results_parquet: Path
    results_receipt: Path
    results_odcs: Path
    row_counts: dict[str, int]


def _classify_row_kind(contest_num: int | None, contest_name: str | None) -> str:
    if contest_num == -2 or (contest_name and "REGISTERED VOTERS" in contest_name.upper()):
        return "registered_voters"
    if contest_num == -1 or (contest_name and "BALLOTS CAST" in contest_name.upper()):
        return "ballots_cast"
    return "contest_result"


def _extract_year(date_text: str | None, fallback: int | None) -> int:
    if fallback is not None:
        return int(fallback)
    m = re.search(r"\b(19|20)\d{2}\b", date_text or "")
    if m:
        return int(m.group(0))
    raise ValueError(f"Unable to determine election year from {date_text!r}.")


def parse_dc_certified_csv(csv_path: Path, *, year: int | None = None) -> pd.DataFrame:
    """Parse one DCBOE Certified Results CSV file into canonical Arrow schema."""
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            edate = clean_opt_str_scalar(row.get("ElectionDate"))
            ename = clean_opt_str_scalar(row.get("ElectionName"))
            cnum_raw = clean_opt_str_scalar(row.get("ContestNumber"))
            cnum = int(float(cnum_raw)) if cnum_raw is not None else None
            cname = clean_opt_str_scalar(row.get("ContestName"))
            votes_raw = clean_opt_str_scalar(row.get("Votes"))
            votes = int(float(votes_raw.replace(",", ""))) if votes_raw is not None else 0
            records.append(
                {
                    "Year": _extract_year(edate, year),
                    "State_Abbr": "DC",
                    "county_fips_2022": DC_COUNTY_FIPS,
                    "county_fips_2020": DC_COUNTY_FIPS,
                    "election_date": edate,
                    "election_name": ename,
                    "contest_number": cnum,
                    "contest_name": cname,
                    "row_kind": _classify_row_kind(cnum, cname),
                    "ward_number": clean_opt_str_scalar(row.get("WardNumber")) or "",
                    "precinct_number": clean_opt_str_scalar(row.get("PrecinctNumber")) or "",
                    "candidate": clean_opt_str_scalar(row.get("Candidate")) or "",
                    "party": clean_opt_str_scalar(row.get("Party")) or "",
                    "votes": votes,
                    "source_format": "csv",
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), DC_RESULTS_SCHEMA)


def _xml_child_text(elem: ET.Element, *names: str) -> str | None:
    for name in names:
        node = elem.find(name)
        if node is not None and node.text is not None:
            cleaned = clean_opt_str_scalar(node.text)
            if cleaned is not None:
                return cleaned
    return None


_XML_DTD_ENTITY_RE = re.compile(rb"<!\s*(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)


def parse_dc_certified_xml(xml_path: Path, *, year: int | None = None) -> pd.DataFrame:
    """Parse DCBOE `XmlExportViewModel` XML via stdlib ElementTree (rejects DTD/ENTITY)."""
    raw_bytes = Path(xml_path).read_bytes()
    if _XML_DTD_ENTITY_RE.search(raw_bytes):
        raise ValueError(f"Rejected XML containing unsafe <!DOCTYPE/<!ENTITY in {xml_path}.")
    root = ET.fromstring(raw_bytes)
    ename = _xml_child_text(root, "ElectionName")
    edate = _xml_child_text(root, "ElectionDate")
    eff_year = _extract_year(edate, year)

    records: list[dict[str, Any]] = []
    for contest in root.findall(".//ContestDataExportViewModel"):
        cname = _xml_child_text(contest, "ContestName")
        cnum_raw = _xml_child_text(contest, "ContestNumber")
        cnum = int(float(cnum_raw)) if cnum_raw is not None else None
        for item in contest.findall("./ElectionData/*"):
            votes_raw = _xml_child_text(item, "Votes", "TotalVotes")
            if votes_raw is None:
                continue
            records.append(
                {
                    "Year": eff_year,
                    "State_Abbr": "DC",
                    "county_fips_2022": DC_COUNTY_FIPS,
                    "county_fips_2020": DC_COUNTY_FIPS,
                    "election_date": edate,
                    "election_name": ename,
                    "contest_number": cnum,
                    "contest_name": cname,
                    "row_kind": _classify_row_kind(cnum, cname),
                    "ward_number": _xml_child_text(item, "WardNumber", "Ward") or "",
                    "precinct_number": _xml_child_text(item, "PrecinctNumber", "Precinct") or "",
                    "candidate": _xml_child_text(item, "Candidate", "CandidateName") or "",
                    "party": _xml_child_text(item, "Party", "PartyName") or "",
                    "votes": int(float(votes_raw.replace(",", ""))),
                    "source_format": "xml",
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), DC_RESULTS_SCHEMA)


def build_dc_results(
    data_dir: Path | None = None,
    *,
    years: Sequence[int] = (2020, 2022, 2024, 2026),
    include_xml: bool = False,
    csv_urls: Mapping[int, str] | None = None,
    xml_urls: Mapping[int, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> DcResultsBuildResult:
    """Fetch (or read cached) DCBOE Certified Results CSVs/XML and write Parquet + ODCS."""
    url_map = dict(DC_CERTIFIED_CSV_URLS if csv_urls is None else csv_urls)
    xml_map = dict(DC_CERTIFIED_XML_URLS if xml_urls is None else xml_urls)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    frames: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    used_urls: list[str] = []
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        for yr in sorted(int(y) for y in years):
            if yr not in url_map:
                raise ValueError(f"Unsupported DCBOE election year {yr!r}.")
            url = url_map[yr]
            assert_tier_a_url_safe(url)
            dest = paths.raw_dir / f"dc_certified_results_{yr}g.csv"
            _, sha = fetch_with_content_guard(
                url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                client=client,
                offline=offline,
                label=f"DCBOE {yr}G CSV",
            )
            raw_shas[dest.name] = sha
            used_urls.append(url)
            frames.append(parse_dc_certified_csv(dest, year=yr))

            if include_xml and yr in xml_map:
                xurl = xml_map[yr]
                assert_tier_a_url_safe(xurl)
                xdest = paths.raw_dir / f"dc_certified_results_{yr}g.xml"
                _, xsha = fetch_with_content_guard(
                    xurl,
                    xdest,
                    tier=CONNECTOR_TIER,
                    expected_kind="xml",
                    client=client,
                    offline=offline,
                    label=f"DCBOE {yr}G XML",
                )
                raw_shas[xdest.name] = xsha
                used_urls.append(xurl)
                frames.append(parse_dc_certified_xml(xdest, year=yr))

    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), DC_RESULTS_SCHEMA)
    )
    if not combined.empty:
        combined = combined.sort_values(
            ["Year", "source_format", "contest_number", "ward_number", "precinct_number"],
            kind="mergesort",
        ).reset_index(drop=True)
        combined = apply_arrow_schema(combined, DC_RESULTS_SCHEMA)

    pq_path, rec_path = write_parquet_with_receipt(
        combined,
        paths.external_dir / "dc_certified_results.parquet",
        source_urls=used_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={"connector": CONNECTOR_NAME, "years": sorted(int(y) for y in years)},
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["dc_certified_results"]),
        pq_path.with_suffix(".odcs.json"),
    )
    counts = {"dc_certified_results": len(combined)}
    logger.success(f"Built DCBOE certified results artifacts: {counts}")
    return DcResultsBuildResult(
        paths=paths,
        results_parquet=pq_path,
        results_receipt=rec_path,
        results_odcs=odcs_path,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build DCBOE certified election results.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--years", nargs="+", type=int, default=[2020, 2022, 2024, 2026])
    parser.add_argument("--include-xml", action="store_true")
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_dc_results(
        args.data_dir,
        years=args.years,
        include_xml=args.include_xml,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DC_CERTIFIED_CSV_URLS",
    "DC_CERTIFIED_XML_URLS",
    "DC_COUNTY_FIPS",
    "DC_RESULTS_SCHEMA",
    "SUBDIR",
    "DcResultsBuildResult",
    "build_dc_results",
    "main",
    "parse_dc_certified_csv",
    "parse_dc_certified_xml",
]
