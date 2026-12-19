"""Tier A connector for Delaware VR monthly CSVs, 530-ED JSON, and SODA `4hbv-7brf`.

Covers all 3 Delaware counties (Kent ``10001``, New Castle ``10003``, Sussex ``10005``):
1. 36 monthly VR CSVs linked from ``elections.delaware.gov/candidates/regtotals.html``
   (normalizing the upstream ``vrt_SD*.csv`` header typo ``RespresentativeDistrict``).
2. 530-ED Official JSON (``Election_ByElectionDistrict_ID_GE2026.json``), casting stringified
   vote integers and attaching county FIPS via the RD-ED crosswalk from monthly VR when available.
3. Socrata SODA ``4hbv-7brf.json`` (statewide/district office grain only — zero county column).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any
from urllib.parse import urljoin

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
    detect_text_encoding,
    normalize_county_name,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_de"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/de"

DE_VR_INDEX_URL: str = "https://elections.delaware.gov/candidates/regtotals.html"
DE_ED_JSON_URL: str = (
    "https://elections.delaware.gov/results/enr/Election_ByElectionDistrict_ID_GE2026.json"
)
DE_SODA_RESULTS_URL: str = "https://data.delaware.gov/resource/4hbv-7brf.json"

DE_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "KENT": "10001",
    "NEW CASTLE": "10003",
    "SUSSEX": "10005",
}

_VR_LINK_RE = re.compile(r"href=['\"]([^'\"]*vrt_(PP|RD|SD)(\d{8})\.csv)['\"]", re.IGNORECASE)
_ED_PAIR_RE = re.compile(r"(\d{2})-(\d{2})")

DE_VR_MONTHLY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("report_kind", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("senate_district", pa.string()),
    ("representative_district", pa.string()),
    ("election_district", pa.string()),
    ("party_name", pa.string()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("others", pa.int64()),
    ("registered_voters", pa.int64()),
)

DE_ED_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("election_id", pa.string()),
    ("election_name", pa.string()),
    ("results_type", pa.string()),
    ("election_district", pa.string()),
    ("representative_district", pa.string()),
    ("ed_code", pa.string()),
    ("contest_title", pa.string()),
    ("candidate_name", pa.string()),
    ("party_name", pa.string()),
    ("machine_votes", pa.int64()),
    ("absentee_votes", pa.int64()),
    ("early_voting_votes", pa.int64()),
    ("total_votes", pa.int64()),
    ("vote_pct", pa.float64()),
)

DE_SODA_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_date", pa.string()),
    ("election_name", pa.string()),
    ("office", pa.string()),
    ("candidate_name", pa.string()),
    ("party_name", pa.string()),
    ("machine_votes", pa.int64()),
    ("absentee_votes", pa.int64()),
    ("early_voting_votes", pa.int64()),
    ("total_votes", pa.int64()),
    ("vote_pct", pa.float64()),
    ("xml_report_time", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "de_vr_monthly": build_state_admin_spec(
        dataset_id="st_de_vr_monthly",
        table_name="de_vr_monthly",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "snapshot_date",
            "report_kind",
            "county_fips_2022",
            "senate_district",
            "representative_district",
            "election_district",
            "party_name",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Delaware 3-county FIPS join (10001, 10003, 10005).",
            ),
        ),
        caveats=(
            "Fixes upstream misspelling RespresentativeDistrict in vrt_SD*.csv exports.",
            "PP files report county x political party; RD/SD files report county x district x ED.",
        ),
        description="Delaware Dept. of Elections monthly voter registration totals CSVs.",
    ),
    "de_ed_results": build_state_admin_spec(
        dataset_id="st_de_ed_results",
        table_name="de_ed_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "election_id",
            "election_district",
            "contest_title",
            "candidate_name",
            "party_name",
        ),
        description="Delaware 530-ED official mode-split election results JSON.",
    ),
    "de_soda_statewide_results": build_state_admin_spec(
        dataset_id="st_de_soda_statewide_results",
        table_name="de_soda_statewide_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("election_date", "office", "candidate_name", "party_name"),
        caveats=("SODA 4hbv-7brf has ZERO county column (statewide/district office grain only).",),
        description="Delaware Open Data SODA 4hbv-7brf statewide/district mode-split results.",
    ),
}


@dataclass(frozen=True)
class DeBuildResult:
    """Artifacts produced by `build_de_admin`."""

    paths: CompanionPaths
    vr_parquet: Path
    ed_parquet: Path
    soda_parquet: Path
    row_counts: dict[str, int]


def map_de_county_fips(name: object) -> str:
    """Map Kent/New Castle/Sussex to 5-digit DE FIPS (`10001`, `10003`, `10005`)."""
    norm = normalize_county_name(str(name or ""), state_abbr="DE")
    if norm not in DE_COUNTY_NAME_TO_FIPS:
        raise ValueError(f"Unmatched Delaware county name: {name!r} (normalized={norm!r}).")
    return DE_COUNTY_NAME_TO_FIPS[norm]


def discover_de_vr_csv_links(html: str, *, base_url: str = DE_VR_INDEX_URL) -> list[dict[str, str]]:
    """Extract sorted monthly `vrt_{PP,RD,SD}YYYYMM01.csv` links from Delaware `regtotals.html`."""
    seen: set[str] = set()
    found: list[dict[str, str]] = []
    for rel, kind, ymd in _VR_LINK_RE.findall(html):
        url = urljoin(base_url, rel)
        if url in seen:
            continue
        seen.add(url)
        found.append(
            {
                "url": url,
                "report_kind": kind.upper(),
                "snapshot_date": f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}",
                "filename": f"vrt_{kind.upper()}{ymd}.csv",
            }
        )
    return sorted(found, key=lambda x: (x["snapshot_date"], x["report_kind"]))


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None:
        return None
    s = s.replace(",", "").strip()
    return int(float(s)) if s else None


def parse_de_vr_csv(
    csv_path: Path,
    *,
    report_kind: str,
    snapshot_date: str,
) -> pd.DataFrame:
    """Parse one Delaware `vrt_{PP,RD,SD}YYYYMM01.csv` file, fixing `RespresentativeDistrict`."""
    kind = report_kind.upper()
    year = int(snapshot_date[:4])
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []

    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        reader = csv.DictReader(fh)
        for raw_row in reader:
            row = {str(k or "").strip(): v for k, v in raw_row.items()}
            if kind == "PP":
                party = clean_opt_str_scalar(row.get("PoliticalPartyName"))
                if not party:
                    continue
                for cname in ("KENT", "NEW CASTLE", "SUSSEX"):
                    if cname not in row:
                        continue
                    cnt = _parse_int(row.get(cname))
                    fips = DE_COUNTY_NAME_TO_FIPS[cname]
                    records.append(
                        {
                            "Year": year,
                            "snapshot_date": snapshot_date,
                            "report_kind": kind,
                            "State_Abbr": "DE",
                            "county_fips_2022": fips,
                            "county_fips_2020": fips,
                            "county_name": cname,
                            "senate_district": "",
                            "representative_district": "",
                            "election_district": "",
                            "party_name": party,
                            "democratic": None,
                            "republican": None,
                            "others": None,
                            "registered_voters": cnt,
                        }
                    )
            else:
                cname = clean_opt_str_scalar(row.get("County"))
                if not cname or cname.upper() in {"STATEWIDE", "TOTAL", "STATE TOTAL"}:
                    continue
                fips = map_de_county_fips(cname)
                # Fix upstream typo RespresentativeDistrict in vrt_SD*.csv
                rd = (
                    clean_opt_str_scalar(
                        row.get("RepresentativeDistrict") or row.get("RespresentativeDistrict")
                    )
                    or ""
                )
                sd = clean_opt_str_scalar(row.get("SenateDistrict")) or ""
                ed = clean_opt_str_scalar(row.get("ElectionDistrict")) or ""
                dem = _parse_int(row.get("DEMOCRATIC")) or 0
                rep = _parse_int(row.get("REPUBLICAN")) or 0
                oth = _parse_int(row.get("OTHERS")) or 0
                records.append(
                    {
                        "Year": year,
                        "snapshot_date": snapshot_date,
                        "report_kind": kind,
                        "State_Abbr": "DE",
                        "county_fips_2022": fips,
                        "county_fips_2020": fips,
                        "county_name": normalize_county_name(cname, state_abbr="DE"),
                        "senate_district": sd,
                        "representative_district": rd,
                        "election_district": ed,
                        "party_name": "",
                        "democratic": dem,
                        "republican": rep,
                        "others": oth,
                        "registered_voters": dem + rep + oth,
                    }
                )
    return apply_arrow_schema(pd.DataFrame(records), DE_VR_MONTHLY_SCHEMA)


def parse_de_ed_json(
    payload: Sequence[Mapping[str, Any]],
    *,
    rd_ed_county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse Delaware 530-ED official JSON, casting stringified vote counts to Arrow int64."""
    lkp = rd_ed_county_lookup or {}
    records: list[dict[str, Any]] = []
    for row in payload:
        ed_raw = clean_opt_str_scalar(row.get("Election District")) or ""
        m_pair = _ED_PAIR_RE.search(ed_raw)
        rd_code = f"RD{m_pair.group(1)}" if m_pair else ""
        ed_code = f"ED{m_pair.group(2)}" if m_pair else ""
        fips = lkp.get((rd_code, ed_code))
        eid = clean_opt_str_scalar(row.get("Election Id")) or ""
        ename = clean_opt_str_scalar(row.get("Election Name")) or ""
        m_yr = re.search(r"(19|20)\d{2}", f"{eid} {ename}")
        yr = int(m_yr.group(0)) if m_yr else 2026
        pct_raw = row.get("Percentage")
        pct = float(pct_raw) if pct_raw is not None and str(pct_raw).strip() != "" else None
        records.append(
            {
                "Year": yr,
                "State_Abbr": "DE",
                "county_fips_2022": fips,
                "election_id": eid,
                "election_name": ename,
                "results_type": clean_opt_str_scalar(row.get("Results Type")),
                "election_district": ed_raw,
                "representative_district": rd_code,
                "ed_code": ed_code,
                "contest_title": clean_opt_str_scalar(row.get("Contest Title")) or "",
                "candidate_name": clean_opt_str_scalar(row.get("Candidate Name")) or "",
                "party_name": clean_opt_str_scalar(row.get("Party Name")) or "",
                "machine_votes": _parse_int(row.get("Machine Votes")),
                "absentee_votes": _parse_int(row.get("Absentee Votes")),
                "early_voting_votes": _parse_int(row.get("Early Voting Votes")),
                "total_votes": _parse_int(row.get("Total Votes")),
                "vote_pct": pct,
            }
        )
    return apply_arrow_schema(pd.DataFrame(records), DE_ED_RESULTS_SCHEMA)


def parse_de_soda_results(raw_rows: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Parse Delaware SODA `4hbv-7brf` rows (statewide/district office grain; no county col)."""
    records: list[dict[str, Any]] = []
    for row in raw_rows:
        edate = clean_opt_str_scalar(row.get("electiondate")) or ""
        m_yr = re.search(r"\b(19|20)\d{2}\b", edate)
        yr = int(m_yr.group(0)) if m_yr else 2026
        pct_raw = clean_opt_str_scalar(row.get("totalvotespercentage"))
        records.append(
            {
                "Year": yr,
                "State_Abbr": "DE",
                "election_date": edate[:10] if edate else "",
                "election_name": clean_opt_str_scalar(row.get("electionname")),
                "office": clean_opt_str_scalar(row.get("office")) or "",
                "candidate_name": clean_opt_str_scalar(row.get("candidatename")) or "",
                "party_name": clean_opt_str_scalar(row.get("partyname")) or "",
                "machine_votes": _parse_int(row.get("machinevotessum")),
                "absentee_votes": _parse_int(row.get("absenteevotessum")),
                "early_voting_votes": _parse_int(row.get("earlyvotessum")),
                "total_votes": _parse_int(row.get("totalvotessum")),
                "vote_pct": float(pct_raw) if pct_raw is not None else None,
                "xml_report_time": clean_opt_str_scalar(row.get("xmlreporttime")),
            }
        )
    return apply_arrow_schema(pd.DataFrame(records), DE_SODA_RESULTS_SCHEMA)


def build_de_admin(
    data_dir: Path | None = None,
    *,
    vr_index_url: str = DE_VR_INDEX_URL,
    ed_json_url: str = DE_ED_JSON_URL,
    soda_url: str = DE_SODA_RESULTS_URL,
    max_vr_files: int | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> DeBuildResult:
    """Fetch (or read cached) DE VR CSVs, 530-ED JSON, and SODA 4hbv-7brf into Parquet."""
    for u in (vr_index_url, ed_json_url, soda_url):
        assert_tier_a_url_safe(u)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    index_html_path = paths.raw_dir / "de_regtotals.html"
    ed_json_path = paths.raw_dir / "de_ed_results_ge2026.json"
    soda_json_path = paths.raw_dir / "de_soda_4hbv_7brf.json"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        if offline:
            if not index_html_path.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {index_html_path}."
                )
            html = index_html_path.read_text(encoding="utf-8")
        else:
            r_idx = client.get(vr_index_url)
            r_idx.raise_for_status()
            html = r_idx.text
            write_text_atomic(html, index_html_path)

        vr_links = discover_de_vr_csv_links(html, base_url=vr_index_url)
        if max_vr_files is not None:
            vr_links = vr_links[:max_vr_files]

        vr_frames: list[pd.DataFrame] = []
        vr_shas: dict[str, str] = {}
        vr_urls: list[str] = [vr_index_url]
        for entry in vr_links:
            dest = paths.raw_dir / "vr_monthly" / entry["filename"]
            _, sha = fetch_with_content_guard(
                entry["url"],
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                client=client,
                offline=offline,
                label=f"DE VR {entry['filename']}",
            )
            vr_shas[entry["filename"]] = sha
            vr_urls.append(entry["url"])
            vr_frames.append(
                parse_de_vr_csv(
                    dest,
                    report_kind=entry["report_kind"],
                    snapshot_date=entry["snapshot_date"],
                )
            )

        _, ed_sha = fetch_with_content_guard(
            ed_json_url,
            ed_json_path,
            tier=CONNECTOR_TIER,
            expected_kind="json",
            client=client,
            offline=offline,
            label="DE 530-ED JSON",
        )
        ed_payload = json.loads(ed_json_path.read_text(encoding="utf-8"))

        if offline:
            if not soda_json_path.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {soda_json_path}."
                )
            soda_rows = json.loads(soda_json_path.read_text(encoding="utf-8"))
        else:
            soda_rows = fetch_socrata_paginated(
                soda_url, client=client, params={"$order": ":id"}, page_size=50_000
            )
            write_text_atomic(
                json.dumps(soda_rows, indent=2, sort_keys=True) + "\n", soda_json_path
            )
        soda_sha = file_sha256(soda_json_path)

    vr_df = (
        pd.concat(vr_frames, ignore_index=True)
        if vr_frames
        else apply_arrow_schema(pd.DataFrame(), DE_VR_MONTHLY_SCHEMA)
    )
    vr_df = apply_arrow_schema(vr_df, DE_VR_MONTHLY_SCHEMA)

    # Derive RD-ED -> County FIPS crosswalk from RD/SD VR files (zero fabrication on split RDs).
    rd_ed_lkp: dict[tuple[str, str], str] = {}
    if not vr_df.empty:
        sub = vr_df.loc[vr_df["report_kind"].isin(["RD", "SD"])]
        for r in sub.itertuples(index=False):
            if r.representative_district and r.election_district and r.county_fips_2022:
                rd_ed_lkp[(str(r.representative_district), str(r.election_district))] = str(
                    r.county_fips_2022
                )

    ed_df = parse_de_ed_json(ed_payload, rd_ed_county_lookup=rd_ed_lkp)
    soda_df = parse_de_soda_results(soda_rows)

    vr_pq, _ = write_parquet_with_receipt(
        vr_df,
        paths.external_dir / "de_vr_monthly.parquet",
        source_urls=vr_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=vr_shas,
        extra_meta={"connector": CONNECTOR_NAME, "vr_file_count": len(vr_links)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(vr_pq, DATASET_SPECS["de_vr_monthly"]),
        vr_pq.with_suffix(".odcs.json"),
    )

    ed_pq, _ = write_parquet_with_receipt(
        ed_df,
        paths.external_dir / "de_ed_results.parquet",
        source_urls=[ed_json_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={ed_json_path.name: ed_sha},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(ed_pq, DATASET_SPECS["de_ed_results"]),
        ed_pq.with_suffix(".odcs.json"),
    )

    soda_pq, _ = write_parquet_with_receipt(
        soda_df,
        paths.external_dir / "de_soda_statewide_results.parquet",
        source_urls=[soda_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={soda_json_path.name: soda_sha},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(soda_pq, DATASET_SPECS["de_soda_statewide_results"]),
        soda_pq.with_suffix(".odcs.json"),
    )

    counts = {
        "de_vr_monthly": len(vr_df),
        "de_ed_results": len(ed_df),
        "de_soda_statewide_results": len(soda_df),
    }
    logger.success(f"Built Delaware admin artifacts: {counts}")
    return DeBuildResult(
        paths=paths,
        vr_parquet=vr_pq,
        ed_parquet=ed_pq,
        soda_parquet=soda_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Delaware VR, ED JSON, and SODA tables.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--max-vr-files", type=int, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_de_admin(args.data_dir, max_vr_files=args.max_vr_files, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DE_COUNTY_NAME_TO_FIPS",
    "DE_ED_JSON_URL",
    "DE_ED_RESULTS_SCHEMA",
    "DE_SODA_RESULTS_SCHEMA",
    "DE_SODA_RESULTS_URL",
    "DE_VR_INDEX_URL",
    "DE_VR_MONTHLY_SCHEMA",
    "SUBDIR",
    "DeBuildResult",
    "build_de_admin",
    "discover_de_vr_csv_links",
    "main",
    "map_de_county_fips",
    "parse_de_ed_json",
    "parse_de_soda_results",
    "parse_de_vr_csv",
]
