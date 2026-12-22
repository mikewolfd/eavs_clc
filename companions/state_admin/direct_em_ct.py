"""Tier A connector for Connecticut EMS dynamic JSON results and CTData crosswalk.

Resolves the active CT EMS election version dynamically through
``ng-app/data/election/{id}/Version.json`` (following the ``pcctg.net`` -> ``tgstg.net``
redirect), parses town mode-split turnout from ``Electiondata.json`` while filtering
aggregate key ``"170"`` (``Total``) to prevent 2x double-counting, strips candidate street
addresses (``AD``) from ``Lookupdata.json``, and builds the 169-town legacy county
(``09001``-``09015``) to 2022 Planning Region (``09110``-``09190``) crosswalk.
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
from companions.state_admin._helpers import build_state_admin_spec
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_ct_ems"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/ct"

CT_EMS_ELECTIONS_URL: str = "https://ctemspublic.pcctg.net/ng-app/data/Elections.json"
CT_CTDATA_CROSSWALK_URL: str = (
    "https://raw.githubusercontent.com/CT-Data-Collaborative/"
    "2022-block-crosswalk/main/2022blockcrosswalk.csv"
)
_CT_TOTAL_KEYS: frozenset[str] = frozenset({"170", "TOTAL", "STATEWIDE", "STATEWIDE TOTAL"})
_CANDIDATE_PII_KEYS: frozenset[str] = frozenset(
    {"AD", "ADDRESS", "ADDRESS1", "ADDRESS2", "STREET", "EMAIL", "PHONE", "DOB"}
)
_BUNDLED_CT_CROSSWALK: Path = (
    Path(__file__).resolve().parents[2] / "eavs" / "assets" / "ct_town_planning_region_fips.csv"
)

CT_TURNOUT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_id", pa.string()),
    ("election_name", pa.string()),
    ("ems_version", pa.string()),
    ("town_id", pa.string()),
    ("town_name", pa.string()),
    ("ct_town_fips", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_fips_2022", pa.string()),
    ("precincts_reporting_raw", pa.string()),
    ("eligible_voters", pa.int64()),
    ("voters_voted", pa.int64()),
    ("absentee_received", pa.int64()),
    ("absentee_counted", pa.int64()),
    ("early_received", pa.int64()),
    ("early_counted", pa.int64()),
    ("edr_received", pa.int64()),
    ("edr_counted", pa.int64()),
    ("turnout_pct", pa.float64()),
)

CT_CANDIDATES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_id", pa.string()),
    ("candidate_id", pa.string()),
    ("candidate_name", pa.string()),
    ("party_id", pa.string()),
    ("party_name", pa.string()),
)

CT_CROSSWALK_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("town_name", pa.string()),
    ("town_fips_2020", pa.string()),
    ("ct_town_fips", pa.string()),
    ("county_name_legacy", pa.string()),
    ("county_fips_2020", pa.string()),
    ("planning_region_name", pa.string()),
    ("county_fips_2022", pa.string()),
    ("block_count_2020", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ct_ems_turnout": build_state_admin_spec(
        dataset_id="st_ct_ems_turnout",
        table_name="ct_ems_turnout",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("election_id", "town_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "CT 2022 Planning Region foreign key to single-PK dim_county_2022 "
                    "(09110-09190); never owl:sameAs."
                ),
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "CT 2020 legacy county foreign key to single-PK dim_county_2020 (09001-09015)."
                ),
            ),
        ),
        caveats=(
            "Filters voterTurnout key '170' ('Total' row) to prevent 2x double-counting.",
            "Bridges 169 CT towns to both legacy counties (09001-09015) and 2022 Planning Regions.",
        ),
        description="Connecticut EMS town-level turnout and absentee/early/EDR ballot counts.",
    ),
    "ct_ems_candidates": build_state_admin_spec(
        dataset_id="st_ct_ems_candidates",
        table_name="ct_ems_candidates",
        tier="A",
        origin="publisher",
        entity_grain="public_official",
        primary_key=("election_id", "candidate_id"),
        caveats=(
            "Strips candidateIds[].AD residential street addresses at ingest from Lookupdata.json.",
        ),
        description="Connecticut EMS public candidate roster with residential addresses stripped.",
    ),
    "ct_town_planning_crosswalk": build_state_admin_spec(
        dataset_id="acad_ct_ctdata_town_crosswalk",
        table_name="ct_town_planning_crosswalk",
        tier="A",
        origin="third_party",
        entity_grain="voter_aggregate",
        primary_key=("ct_town_fips",),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal CT town foreign key to 2022 Planning Regions (dim_county_2022)."
                ),
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal CT town foreign key to 2020 legacy counties (dim_county_2020)."
                ),
            ),
        ),
        description="CTData 169-town crosswalk to legacy counties & 2022 Planning Regions.",
    ),
}


@dataclass(frozen=True)
class CtEmsBuildResult:
    """Artifacts produced by `build_ct_ems`."""

    paths: CompanionPaths
    turnout_parquet: Path
    candidates_parquet: Path
    crosswalk_parquet: Path
    row_counts: dict[str, int]


def _norm_town_key(name: str | None) -> str:
    cleaned = clean_opt_str_scalar(name) or ""
    up = re.sub(r"\s+", " ", cleaned.upper()).strip()
    return re.sub(r"\s+TOWN$", "", up).strip()


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None:
        return None
    s = s.replace(",", "").strip()
    return int(float(s)) if s else None


def _parse_pct(val: object) -> float | None:
    s = clean_opt_str_scalar(val)
    if s is None:
        return None
    s = s.replace("%", "").replace(",", "").strip()
    return float(s) if s else None


def _extract_year(election_name: str | None, fallback: int = 2026) -> int:
    m = re.search(r"\b(19|20)\d{2}\b", election_name or "")
    return int(m.group(0)) if m else fallback


def _load_bundled_town_lookup() -> dict[str, tuple[str, str, str]]:
    if not _BUNDLED_CT_CROSSWALK.is_file():
        return {}
    out: dict[str, tuple[str, str, str]] = {}
    with _BUNDLED_CT_CROSSWALK.open("r", encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            key = _norm_town_key(row.get("town_name"))
            leg10 = (clean_opt_str_scalar(row.get("legacy_cousub_fips")) or "").zfill(10)
            pr5 = (clean_opt_str_scalar(row.get("planning_region_fips")) or "").zfill(5)
            if key and len(leg10) == 10 and len(pr5) == 5:
                town22 = f"{pr5}{leg10[5:]}"
                out[key] = (town22, leg10[:5], pr5)
    return out


def parse_ctdata_block_crosswalk(csv_path: Path) -> pd.DataFrame:
    """Stream CTData 2022 block crosswalk CSV (UTF-8 BOM) into 169-town crosswalk table."""
    towns: dict[str, dict[str, Any]] = {}
    with Path(csv_path).open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            town_name = clean_opt_str_scalar(row.get("town_name"))
            t22 = clean_opt_str_scalar(row.get("town_fips_2022"))
            t20 = clean_opt_str_scalar(row.get("town_fips_2020"))
            c20 = clean_opt_str_scalar(row.get("county_fips_2020"))
            c22 = clean_opt_str_scalar(row.get("ce_fips_2022") or row.get("county_fips_2022"))
            if not town_name or not t22:
                continue
            key = t22.zfill(10)
            if key not in towns:
                towns[key] = {
                    "State_Abbr": "CT",
                    "town_name": town_name,
                    "town_fips_2020": t20.zfill(10) if t20 else None,
                    "ct_town_fips": key,
                    "county_name_legacy": clean_opt_str_scalar(row.get("county_name")),
                    "county_fips_2020": c20.zfill(5) if c20 else None,
                    "planning_region_name": clean_opt_str_scalar(row.get("ce_name_2022")),
                    "county_fips_2022": c22.zfill(5) if c22 else None,
                    "block_count_2020": 0,
                }
            towns[key]["block_count_2020"] += 1
    df = pd.DataFrame(list(towns.values()))
    if not df.empty:
        df = df.sort_values("ct_town_fips", kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, CT_CROSSWALK_SCHEMA)


def parse_ct_ems_turnout(
    election_data: Mapping[str, Any],
    *,
    election_id: str,
    election_name: str,
    ems_version: str,
    crosswalk_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Parse CT EMS `voterTurnout`, strictly filtering key `'170'` / `'Total'` to prevent 2x."""
    vt = election_data.get("voterTurnout")
    if not isinstance(vt, Mapping):
        return apply_arrow_schema(pd.DataFrame(), CT_TURNOUT_SCHEMA)

    town_lkp = _load_bundled_town_lookup()
    if crosswalk_df is not None and not crosswalk_df.empty:
        for r in crosswalk_df.itertuples(index=False):
            k = _norm_town_key(getattr(r, "town_name", None))
            if k:
                town_lkp[k] = (
                    str(r.ct_town_fips),
                    str(r.county_fips_2020),
                    str(r.county_fips_2022),
                )

    year = _extract_year(election_name)
    records: list[dict[str, Any]] = []
    for raw_key, payload in vt.items():
        if not isinstance(payload, Mapping):
            continue
        key_str = str(raw_key).strip()
        nm = clean_opt_str_scalar(payload.get("NM")) or ""
        if key_str.upper() in _CT_TOTAL_KEYS or nm.upper() in _CT_TOTAL_KEYS:
            continue
        ct_town_fips, c20, c22 = town_lkp.get(_norm_town_key(nm), (None, None, None))
        records.append(
            {
                "Year": year,
                "State_Abbr": "CT",
                "election_id": str(election_id),
                "election_name": election_name,
                "ems_version": str(ems_version),
                "town_id": key_str,
                "town_name": nm,
                "ct_town_fips": ct_town_fips,
                "county_fips_2020": c20,
                "county_fips_2022": c22,
                "precincts_reporting_raw": clean_opt_str_scalar(payload.get("PR")),
                "eligible_voters": _parse_int(payload.get("EV")),
                "voters_voted": _parse_int(payload.get("VV")),
                "absentee_received": _parse_int(payload.get("ABR")),
                "absentee_counted": _parse_int(payload.get("ABC")),
                "early_received": _parse_int(payload.get("EBR")),
                "early_counted": _parse_int(payload.get("EBC")),
                "edr_received": _parse_int(payload.get("EDR")),
                "edr_counted": _parse_int(payload.get("EDC")),
                "turnout_pct": _parse_pct(payload.get("TO")),
            }
        )

    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["election_id", "town_name"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, CT_TURNOUT_SCHEMA)


def _scrub_ct_lookup_pii(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Strip candidate residential addresses (`AD`) in memory before caching raw JSON."""
    cleaned: dict[str, Any] = dict(payload)
    raw_cands = payload.get("candidateIds")
    if isinstance(raw_cands, Mapping):
        cleaned["candidateIds"] = {
            cid: (
                {k: v for k, v in entry.items() if str(k).upper() not in _CANDIDATE_PII_KEYS}
                if isinstance(entry, Mapping)
                else entry
            )
            for cid, entry in raw_cands.items()
        }
    return cleaned


def parse_ct_ems_candidates(
    lookup_data: Mapping[str, Any],
    *,
    election_id: str,
    election_name: str,
) -> pd.DataFrame:
    """Parse CT EMS `Lookupdata.json` candidates while strictly stripping `AD` home addresses."""
    cands = lookup_data.get("candidateIds")
    if not isinstance(cands, Mapping):
        return apply_arrow_schema(pd.DataFrame(), CT_CANDIDATES_SCHEMA)
    parties_raw = lookup_data.get("partyIds")
    parties: Mapping[str, Any] = parties_raw if isinstance(parties_raw, Mapping) else {}
    year = _extract_year(election_name)

    records: list[dict[str, Any]] = []
    for cid, raw_entry in cands.items():
        if not isinstance(raw_entry, Mapping):
            continue
        # Strip AD (street address) and any residential/contact keys before touching fields.
        safe = {k: v for k, v in raw_entry.items() if str(k).upper() not in _CANDIDATE_PII_KEYS}
        pid = clean_opt_str_scalar(safe.get("P"))
        pinfo = parties.get(pid or "") if pid else None
        pname = (
            clean_opt_str_scalar(pinfo.get("NM") if isinstance(pinfo, Mapping) else pinfo)
            if pinfo is not None
            else None
        )
        records.append(
            {
                "Year": year,
                "State_Abbr": "CT",
                "election_id": str(election_id),
                "candidate_id": str(cid).strip(),
                "candidate_name": clean_opt_str_scalar(safe.get("NM")),
                "party_id": pid,
                "party_name": pname,
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["election_id", "candidate_id"], kind="mergesort").reset_index(
            drop=True
        )
    return apply_arrow_schema(df, CT_CANDIDATES_SCHEMA)


def _select_election(
    elections: Sequence[Mapping[str, Any]],
    election_id: str | None,
) -> tuple[str, str]:
    if not elections:
        raise ValueError("CT EMS Elections.json payload is empty.")
    if election_id is not None:
        for row in elections:
            if str(row.get("ID") or row.get("id") or "") == str(election_id):
                return str(election_id), str(row.get("Name") or row.get("name") or "")
        raise ValueError(f"CT EMS election_id {election_id!r} not found in Elections.json.")
    for row in elections:
        if str(row.get("DefaultElection") or "").upper() == "Y":
            return str(row.get("ID") or row.get("id")), str(row.get("Name") or "")
    first = elections[0]
    return str(first.get("ID") or first.get("id")), str(first.get("Name") or "")


def build_ct_ems(
    data_dir: Path | None = None,
    *,
    elections_url: str = CT_EMS_ELECTIONS_URL,
    crosswalk_url: str = CT_CTDATA_CROSSWALK_URL,
    election_id: str | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> CtEmsBuildResult:
    """Fetch (or read cached), normalize, and write CT EMS + CTData Parquet artifacts."""
    assert_tier_a_url_safe(elections_url)
    assert_tier_a_url_safe(crosswalk_url)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    elections_path = paths.raw_dir / "ct_elections.json"
    crosswalk_csv_path = paths.raw_dir / "ct_ctdata_block_crosswalk.csv"

    if offline:
        if not elections_path.is_file():
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached {elections_path}."
            )
        elections_payload = json.loads(elections_path.read_text(encoding="utf-8"))
        eid, ename = _select_election(elections_payload, election_id)
        ver_path = paths.raw_dir / f"ct_version_{eid}.json"
        ed_path = paths.raw_dir / f"ct_electiondata_{eid}.json"
        ld_path = paths.raw_dir / f"ct_lookupdata_{eid}.json"
        for req in (ver_path, ed_path, ld_path, crosswalk_csv_path):
            if not req.is_file():
                raise FileNotFoundError(f"Offline mode (--skip-downloads): missing cached {req}.")
        ver_payload = json.loads(ver_path.read_text(encoding="utf-8"))
        version_str = str(ver_payload.get("Version") or ver_payload.get("version"))
        ed_payload = json.loads(ed_path.read_text(encoding="utf-8"))
        ld_payload = json.loads(ld_path.read_text(encoding="utf-8"))
        source_urls = [elections_url, crosswalk_url]
    else:
        eff_transport = blocked_network_transport() if offline else transport
        with build_http_client(transport=eff_transport) as client:
            r_el = client.get(elections_url)
            r_el.raise_for_status()
            elections_payload = r_el.json()
            write_text_atomic(json.dumps(elections_payload, indent=2) + "\n", elections_path)
            base_origin = str(r_el.url).rsplit("/ng-app/", 1)[0]
            eid, ename = _select_election(elections_payload, election_id)

            ver_url = f"{base_origin}/ng-app/data/election/{eid}/Version.json"
            assert_tier_a_url_safe(ver_url)
            r_ver = client.get(ver_url)
            r_ver.raise_for_status()
            ver_payload = r_ver.json()
            version_str = str(ver_payload.get("Version") or ver_payload.get("version"))
            ver_path = paths.raw_dir / f"ct_version_{eid}.json"
            write_text_atomic(json.dumps(ver_payload, indent=2) + "\n", ver_path)

            ed_url = f"{base_origin}/ng-app/data/election/{eid}/{version_str}/Electiondata.json"
            ld_url = f"{base_origin}/ng-app/data/election/{eid}/{version_str}/Lookupdata.json"
            ed_path = paths.raw_dir / f"ct_electiondata_{eid}.json"
            ld_path = paths.raw_dir / f"ct_lookupdata_{eid}.json"
            fetch_with_content_guard(
                ed_url, ed_path, tier=CONNECTOR_TIER, expected_kind="json", client=client
            )
            assert_tier_a_url_safe(ld_url)
            r_ld = client.get(ld_url)
            r_ld.raise_for_status()
            ld_head = r_ld.content[:512].lstrip().lower()
            if not ld_head.startswith((b"{", b"[")):
                raise ValueError(
                    f"Expected JSON payload from CT Lookupdata {ld_url}, got {ld_head[:32]!r}."
                )
            raw_ld = r_ld.json()
            if not isinstance(raw_ld, Mapping):
                raise ValueError(f"Expected JSON object from CT Lookupdata {ld_url}.")
            ld_payload = _scrub_ct_lookup_pii(raw_ld)
            write_text_atomic(json.dumps(ld_payload, indent=2) + "\n", ld_path)
            fetch_with_content_guard(
                crosswalk_url,
                crosswalk_csv_path,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                client=client,
            )
            ed_payload = json.loads(ed_path.read_text(encoding="utf-8"))
            source_urls = [elections_url, ver_url, ed_url, ld_url, crosswalk_url]

    crosswalk_df = parse_ctdata_block_crosswalk(crosswalk_csv_path)
    turnout_df = parse_ct_ems_turnout(
        ed_payload,
        election_id=eid,
        election_name=ename,
        ems_version=version_str,
        crosswalk_df=crosswalk_df,
    )
    cands_df = parse_ct_ems_candidates(ld_payload, election_id=eid, election_name=ename)

    raw_shas = {
        elections_path.name: file_sha256(elections_path),
        ed_path.name: file_sha256(ed_path),
        ld_path.name: file_sha256(ld_path),
        crosswalk_csv_path.name: file_sha256(crosswalk_csv_path),
    }

    t_pq, _ = write_parquet_with_receipt(
        turnout_df,
        paths.external_dir / "ct_ems_turnout.parquet",
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={"connector": CONNECTOR_NAME, "election_id": eid, "ems_version": version_str},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(t_pq, DATASET_SPECS["ct_ems_turnout"]),
        t_pq.with_suffix(".odcs.json"),
    )

    c_pq, _ = write_parquet_with_receipt(
        cands_df,
        paths.external_dir / "ct_ems_candidates.parquet",
        source_urls=source_urls,
        entity_grain="public_official",
        tier=CONNECTOR_TIER,
        raw_sha256={ld_path.name: raw_shas[ld_path.name]},
        extra_meta={"connector": CONNECTOR_NAME, "election_id": eid, "ad_stripped": True},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(c_pq, DATASET_SPECS["ct_ems_candidates"]),
        c_pq.with_suffix(".odcs.json"),
    )

    x_pq, _ = write_parquet_with_receipt(
        crosswalk_df,
        paths.external_dir / "ct_town_planning_crosswalk.parquet",
        source_urls=[crosswalk_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={crosswalk_csv_path.name: raw_shas[crosswalk_csv_path.name]},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(x_pq, DATASET_SPECS["ct_town_planning_crosswalk"]),
        x_pq.with_suffix(".odcs.json"),
    )

    counts = {
        "ct_ems_turnout": len(turnout_df),
        "ct_ems_candidates": len(cands_df),
        "ct_town_planning_crosswalk": len(crosswalk_df),
    }
    logger.success(f"Built CT EMS & CTData artifacts: {counts}")
    return CtEmsBuildResult(
        paths=paths,
        turnout_parquet=t_pq,
        candidates_parquet=c_pq,
        crosswalk_parquet=x_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build CT EMS turnout and CTData crosswalk.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--election-id", default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_ct_ems(args.data_dir, election_id=args.election_id, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "CT_CANDIDATES_SCHEMA",
    "CT_CROSSWALK_SCHEMA",
    "CT_CTDATA_CROSSWALK_URL",
    "CT_EMS_ELECTIONS_URL",
    "CT_TURNOUT_SCHEMA",
    "DATASET_SPECS",
    "SUBDIR",
    "CtEmsBuildResult",
    "build_ct_ems",
    "main",
    "parse_ct_ems_candidates",
    "parse_ct_ems_turnout",
    "parse_ctdata_block_crosswalk",
]
