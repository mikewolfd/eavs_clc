"""Tier A connector for MT MSL MSDI GIS/BlockList (56 counties) & NM RGIS/RealFile (33 counties).

Sources:
- Montana MSL MSDI Administrative Boundaries MapServer (Layers 10 Precincts & 36 Wards):
  - ``https://gisservice.mt.gov/arcgis/rest/services/msdi_administrative_boundaries_map_v1/MapServer/10``
  - ``https://gisservice.mt.gov/arcgis/rest/services/msdi_administrative_boundaries_map_v1/MapServer/36``
- Montana Legislative Districts BlockList ZIP (2 XLSXs x 88,418 blocks, 56 counties):
  - ``https://ftpgeoinfo.msl.mt.gov/Data/Spatial/MSDI/AdministrativeBoundaries/MontanaLegislativeDistricts_2024_2032_BlockList.zip``
- New Mexico RGIS ``.original.zip`` ONLY (2,177 precincts across 33 counties ``35001..35061``;
  parsed via pure-stdlib DBF reader with zero extra dependencies):
  - ``https://gstore.unm.edu/apps/rgis/datasets/297dcb42-ac88-4026-abda-f1e614e79e8a/New_Mexico_Voting_Precinct_20260717_FGDC.original.zip``
- New Mexico SOS prod AWS RealFile JSON catalog (zero-WAF, 2026 monthly VR & 18 audit PDFs):
  - ``https://klvg4oyd4j.execute-api.us-west-2.amazonaws.com/prod/GetWidgetFiles``
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
import io
import json
from pathlib import Path
import struct
from typing import Any
import zipfile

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
    load_eavs_county_lookup,
    normalize_county_name,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/mt_nm"

MT_GIS_PRECINCTS_URL: str = "https://gisservice.mt.gov/arcgis/rest/services/msdi_administrative_boundaries_map_v1/MapServer/10"
MT_GIS_WARDS_URL: str = "https://gisservice.mt.gov/arcgis/rest/services/msdi_administrative_boundaries_map_v1/MapServer/36"
MT_BLOCKLIST_ZIP_URL: str = (
    "https://ftpgeoinfo.msl.mt.gov/Data/Spatial/MSDI/AdministrativeBoundaries/"
    "MontanaLegislativeDistricts_2024_2032_BlockList.zip"
)

NM_RGIS_ORIGINAL_ZIP_URL: str = (
    "https://gstore.unm.edu/apps/rgis/datasets/297dcb42-ac88-4026-abda-f1e614e79e8a/"
    "New_Mexico_Voting_Precinct_20260717_FGDC.original.zip"
)
NM_REALFILE_API_URL: str = (
    "https://klvg4oyd4j.execute-api.us-west-2.amazonaws.com/prod/GetWidgetFiles"
)
NM_REALFILE_ACCOUNT_GUID: str = "ee3072ab0d43456cb15a51f7d82c77a2"

# Discovered public NM SOS RealFile widgets (Jan-Nov 2026 VR + Post-Election Audits)
NM_REALFILE_WIDGETS: tuple[tuple[str, str, str], ...] = (
    ("vr_2026_01", "213f0dc1-cde9-4ae8-855d-16935b64c1fb", "63faa50f-7ce1-459b-815a-3d89ef2b7b42"),
    ("vr_2026_02", "e6fd3f18-f502-4329-bdd9-61471b60c182", "bf9a6b0c-ecf9-4a2a-9fb5-9b1866d9745f"),
    ("vr_2026_03", "83eacc6b-1d0b-4913-a744-419c923eb504", "012f4146-5aed-4f22-a61f-7a9001a6cc6e"),
    ("vr_2026_04", "a60d9cd2-d6aa-4a6a-af04-8b93856cd67e", "e36b3bcd-3f00-478c-b57d-5abbfac7d63c"),
    ("vr_2026_05", "34f76289-cd28-4e61-a8e2-c91233a164fa", "0a85e21f-96b7-4c2d-ba5a-6349109e0007"),
    ("vr_2026_06", "bc8490c8-a294-42bf-9daa-680f33687a28", "fc8053af-373b-492b-8080-fb76704598d2"),
    ("vr_2026_07", "d93dba08-3ae8-4ce1-8143-ae5073d93e55", "c736629c-fbc4-4b5d-aa7f-242310705ca4"),
    ("vr_2026_08", "401f1421-c838-4ef4-8ccb-62096b9a0599", "b6caf2cf-3eef-4e3e-8fb8-7de3493b81bf"),
    ("vr_2026_09", "d1bcb2c6-3f54-4f0d-85b1-8e470477a62b", "40bbc0f7-0e59-47df-9f91-be7efdbd9dae"),
    ("vr_2026_10", "90cd0d96-46d6-4a27-a7ff-2938d786edcf", "cc36d663-7f7c-4e77-9b60-82250deca4f8"),
    ("vr_2026_11", "62890047-886e-471e-a847-2cdd2612d15a", "d37b12c5-5225-4256-b16b-3e323e98ec36"),
    (
        "post_election_audits",
        "cc00a8ae-ac60-4aa6-92cc-42e621086513",
        "9874e1c9-ad72-4445-b4a3-d7851a875df9",
    ),
)

MT_COUNTY_TO_FIPS: dict[str, str] = {
    "BEAVERHEAD": "30001",
    "BIG HORN": "30003",
    "BLAINE": "30005",
    "BROADWATER": "30007",
    "CARBON": "30009",
    "CARTER": "30011",
    "CASCADE": "30013",
    "CHOUTEAU": "30015",
    "CUSTER": "30017",
    "DANIELS": "30019",
    "DAWSON": "30021",
    "DEER LODGE": "30023",
    "FALLON": "30025",
    "FERGUS": "30027",
    "FLATHEAD": "30029",
    "GALLATIN": "30031",
    "GARFIELD": "30033",
    "GLACIER": "30035",
    "GOLDEN VALLEY": "30037",
    "GRANITE": "30039",
    "HILL": "30041",
    "JEFFERSON": "30043",
    "JUDITH BASIN": "30045",
    "LAKE": "30047",
    "LEWIS AND CLARK": "30049",
    "LIBERTY": "30051",
    "LINCOLN": "30053",
    "MCCONE": "30055",
    "MC CONE": "30055",
    "MADISON": "30057",
    "MEAGHER": "30059",
    "MINERAL": "30061",
    "MISSOULA": "30063",
    "MUSSELSHELL": "30065",
    "PARK": "30067",
    "PETROLEUM": "30069",
    "PHILLIPS": "30071",
    "PONDERA": "30073",
    "POWDER RIVER": "30075",
    "POWELL": "30077",
    "PRAIRIE": "30079",
    "RAVALLI": "30081",
    "RICHLAND": "30083",
    "ROOSEVELT": "30085",
    "ROSEBUD": "30087",
    "SANDERS": "30089",
    "SHERIDAN": "30091",
    "SILVER BOW": "30093",
    "STILLWATER": "30095",
    "SWEET GRASS": "30097",
    "TETON": "30099",
    "TOOLE": "30101",
    "TREASURE": "30103",
    "VALLEY": "30105",
    "WHEATLAND": "30107",
    "WIBAUX": "30109",
    "YELLOWSTONE": "30111",
}

NM_COUNTY_TO_FIPS: dict[str, str] = {
    "BERNALILLO": "35001",
    "CATRON": "35003",
    "CHAVES": "35005",
    "CIBOLA": "35006",
    "COLFAX": "35007",
    "CURRY": "35009",
    "DE BACA": "35011",
    "DEBACA": "35011",
    "DONA ANA": "35013",
    "DOÑA ANA": "35013",
    "EDDY": "35015",
    "GRANT": "35017",
    "GUADALUPE": "35019",
    "HARDING": "35021",
    "HIDALGO": "35023",
    "LEA": "35025",
    "LINCOLN": "35027",
    "LOS ALAMOS": "35028",
    "LUNA": "35029",
    "MCKINLEY": "35031",
    "MC KINLEY": "35031",
    "MORA": "35033",
    "OTERO": "35035",
    "QUAY": "35037",
    "RIO ARRIBA": "35039",
    "ROOSEVELT": "35041",
    "SANDOVAL": "35043",
    "SAN JUAN": "35045",
    "SAN MIGUEL": "35047",
    "SANTA FE": "35049",
    "SIERRA": "35051",
    "SOCORRO": "35053",
    "TAOS": "35055",
    "TORRANCE": "35057",
    "UNION": "35059",
    "VALENCIA": "35061",
}

MT_MSDI_GIS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("layer_kind", pa.string()),
        ("object_id", pa.int64()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("unit_code", pa.string()),
        ("unit_name", pa.string()),
        ("house_district", pa.string()),
        ("senate_district", pa.string()),
        ("area_sq_mi", pa.float64()),
    ]
)

MT_BLOCKLIST_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("block_geoid20", pa.string()),
        ("county_fips_2022", pa.string()),
        ("house_district", pa.int64()),
        ("senate_district", pa.int64()),
    ]
)

NM_RGIS_PRECINCTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("geocode", pa.string()),
        ("vtd", pa.string()),
        ("vtd_num", pa.int64()),
        ("population", pa.int64()),
        ("shape_area", pa.float64()),
        ("shape_length", pa.float64()),
    ]
)

NM_REALFILE_CATALOG_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("category", pa.string()),
        ("widget_id", pa.string()),
        ("folder_id", pa.string()),
        ("file_id", pa.string()),
        ("file_name", pa.string()),
        ("file_type", pa.string()),
        ("title", pa.string()),
        ("description", pa.string()),
        ("uploaded_utc", pa.string()),
    ]
)

_MT_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Montana 56-county foreign key to dim_county_2022 (30001-30111).",
    ),
)
_NM_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="New Mexico 33-county foreign key to dim_county_2022 (35001-35061).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mt_msdi_precincts_wards": build_state_admin_spec(
        dataset_id="state_admin_mt_msdi_precincts_wards",
        table_name="mt_msdi_precincts_wards",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "layer_kind", "object_id"),
        relationships=_MT_COUNTY_REL,
        caveats=("Combines MT MSL MSDI Layer 10 (precincts) & Layer 36 (wards).",),
        description="Montana MSL MSDI voting precincts & wards attribute crosswalk (56 counties).",
    ),
    "mt_legislative_block_crosswalk": build_state_admin_spec(
        dataset_id="state_admin_mt_legislative_block_crosswalk",
        table_name="mt_legislative_block_crosswalk",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("block_geoid20",),
        relationships=_MT_COUNTY_REL,
        caveats=(
            "Parsed from MontanaLegislativeDistricts_2024_2032_BlockList.zip (88,418 blocks).",
        ),
        description="Montana 2024-2032 Census block to State House/Senate district crosswalk.",
    ),
    "nm_rgis_precincts": build_state_admin_spec(
        dataset_id="state_admin_nm_rgis_precincts",
        table_name="nm_rgis_precincts",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "geocode"),
        relationships=_NM_COUNTY_REL,
        caveats=(
            "Uses UNM RGIS .original.zip ONLY (.derived.* returns HTTP 520; WFS is 404).",
            "Parsed via pure-stdlib DBF reader across all 33 NM counties (35001-35061).",
        ),
        description="New Mexico RGIS 2026 voting precinct VTD attribute table (33 counties).",
    ),
    "nm_realfile_catalog": build_state_admin_spec(
        dataset_id="state_admin_nm_realfile_catalog",
        table_name="nm_realfile_catalog",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "widget_id", "file_id"),
        caveats=(
            "Prod AWS RealFile JSON catalog (zero-WAF) indexing 2026 monthly VR & audit PDFs.",
        ),
        description=(
            "New Mexico Secretary of State prod AWS RealFile JSON catalog of 2026 monthly VR "
            "and post-election audit PDFs."
        ),
    ),
}


@dataclass(frozen=True)
class MtNmDirectBuildResult:
    """Outputs and provenance receipts produced by `build_mt_nm_direct`."""

    paths: CompanionPaths
    mt_gis_parquet: Path | None
    mt_gis_receipt: Path | None
    mt_gis_odcs: Path | None
    mt_blocks_parquet: Path | None
    mt_blocks_receipt: Path | None
    mt_blocks_odcs: Path | None
    nm_rgis_parquet: Path | None
    nm_rgis_receipt: Path | None
    nm_rgis_odcs: Path | None
    nm_realfile_parquet: Path | None
    nm_realfile_receipt: Path | None
    nm_realfile_odcs: Path | None
    row_counts: dict[str, int]


def map_mt_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    norm = normalize_county_name(name, state_abbr="MT")
    if not norm:
        return None
    if eavs_lookup and ("MT", norm) in eavs_lookup:
        return eavs_lookup[("MT", norm)]
    return MT_COUNTY_TO_FIPS.get(norm)


def map_nm_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    norm = normalize_county_name(name, state_abbr="NM")
    if not norm:
        return None
    if eavs_lookup and ("NM", norm) in eavs_lookup:
        return eavs_lookup[("NM", norm)]
    return NM_COUNTY_TO_FIPS.get(norm)


def parse_mt_msdi_features(
    precinct_features: Sequence[Mapping[str, Any]],
    ward_features: Sequence[Mapping[str, Any]] = (),
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Normalize MT MSL MSDI Layer 10 (precincts) and Layer 36 (wards) features."""
    rows: list[dict[str, Any]] = []
    for feat in precinct_features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        st_fp = str(attrs.get("STATEFP20") or "30").strip().zfill(2)
        co_fp = str(attrs.get("COUNTYFP20") or "").strip().zfill(3)
        cname = str(attrs.get("COUNTY") or "").strip() or None
        fips5 = (
            f"{st_fp}{co_fp}"
            if co_fp.isdigit() and len(co_fp) == 3 and co_fp != "000"
            else map_mt_county_to_fips(cname, eavs_lookup=eavs_lookup)
        )
        rows.append(
            {
                "State_Abbr": "MT",
                "layer_kind": "precinct",
                "object_id": attrs.get("OBJECTID"),
                "county_fips_2022": fips5,
                "county_name": cname,
                "unit_code": (
                    str(attrs.get("PRECINCT_CODE") or attrs.get("NUMBER") or "").strip() or None
                ),
                "unit_name": (
                    str(attrs.get("PrecinctName") or attrs.get("NAME") or "").strip() or None
                ),
                "house_district": str(attrs["HOUSE"]).strip() if attrs.get("HOUSE") else None,
                "senate_district": str(attrs["SENATE"]).strip() if attrs.get("SENATE") else None,
                "area_sq_mi": attrs.get("AreaSqMi"),
            }
        )
    for feat in ward_features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        cname = str(attrs.get("CountyName") or "").strip() or None
        rows.append(
            {
                "State_Abbr": "MT",
                "layer_kind": "ward",
                "object_id": attrs.get("OBJECTID"),
                "county_fips_2022": map_mt_county_to_fips(cname, eavs_lookup=eavs_lookup),
                "county_name": cname,
                "unit_code": (
                    str(attrs.get("DistrictCode") or attrs.get("DistrictNumber") or "").strip()
                    or None
                ),
                "unit_name": (
                    str(attrs.get("DistrictName") or attrs.get("Ward") or "").strip() or None
                ),
                "house_district": None,
                "senate_district": None,
                "area_sq_mi": attrs.get("AreaSqMi"),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), MT_MSDI_GIS_SCHEMA).reset_index(drop=True)


def parse_mt_blocklist_zip(zip_path: Path) -> pd.DataFrame:
    """Parse MT `MontanaLegislativeDistricts_2024_2032_BlockList.zip` via `calamine`."""
    house_df: pd.DataFrame | None = None
    senate_df: pd.DataFrame | None = None
    with zipfile.ZipFile(Path(zip_path), "r") as zf:
        for member in sorted(zf.namelist()):
            if member.endswith("/") or not member.lower().endswith(".xlsx"):
                continue
            with pd.ExcelFile(io.BytesIO(zf.read(member)), engine="calamine") as xl:
                df = pd.read_excel(xl, sheet_name=0, dtype=str)
            if df.empty or df.shape[1] < 2:
                continue
            blk = df.iloc[:, 0].astype("string").str.strip()
            dist = pd.to_numeric(df.iloc[:, 1], errors="coerce")
            low = member.lower()
            if "house" in low:
                house_df = pd.DataFrame({"block_geoid20": blk, "house_district": dist})
            elif "senate" in low:
                senate_df = pd.DataFrame({"block_geoid20": blk, "senate_district": dist})

    if house_df is None and senate_df is None:
        return apply_arrow_schema(pd.DataFrame(), MT_BLOCKLIST_SCHEMA)
    if house_df is not None and senate_df is not None:
        merged = pd.merge(house_df, senate_df, on="block_geoid20", how="outer")
    elif house_df is not None:
        merged = house_df.assign(senate_district=pd.NA)
    else:
        assert senate_df is not None
        merged = senate_df.assign(house_district=pd.NA)

    merged = merged.dropna(subset=["block_geoid20"]).reset_index(drop=True)
    merged["State_Abbr"] = "MT"
    merged["county_fips_2022"] = merged["block_geoid20"].astype("string").str.slice(0, 5)
    return apply_arrow_schema(merged, MT_BLOCKLIST_SCHEMA).reset_index(drop=True)


def read_dbf_bytes(data: bytes) -> list[dict[str, str]]:
    """Pure-stdlib dBASE III/IV (.dbf) binary attribute reader (zero GIS library deps)."""
    if len(data) < 32:
        raise ValueError("Truncated DBF header (<32 bytes).")
    num_rec, hdr_len, rec_len = struct.unpack("<IHH", data[4:12])
    fields: list[tuple[str, int]] = []
    pos = 32
    while pos + 32 <= hdr_len and data[pos] != 0x0D:
        fname = data[pos : pos + 11].split(b"\x00", 1)[0].decode("ascii", errors="replace").strip()
        flen = data[pos + 16]
        fields.append((fname, flen))
        pos += 32

    records: list[dict[str, str]] = []
    offset = hdr_len
    for _ in range(num_rec):
        if offset + rec_len > len(data):
            break
        rec = data[offset : offset + rec_len]
        offset += rec_len
        if rec[0:1] == b"*":  # deleted DBF record marker
            continue
        cursor = 1
        row: dict[str, str] = {}
        for fname, flen in fields:
            row[fname] = rec[cursor : cursor + flen].decode("latin-1", errors="replace").strip()
            cursor += flen
        records.append(row)
    return records


def parse_nm_rgis_original_zip(
    zip_path: Path,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse NM RGIS `.original.zip` DBF voting precinct attributes across all 33 NM counties."""
    with zipfile.ZipFile(Path(zip_path), "r") as zf:
        dbf_members = sorted(
            n for n in zf.namelist() if not n.endswith("/") and n.lower().endswith(".dbf")
        )
        if not dbf_members:
            raise ValueError(f"No .dbf member found inside NM RGIS ZIP {zip_path}.")
        raw_rows = read_dbf_bytes(zf.read(dbf_members[0]))

    rows: list[dict[str, Any]] = []
    for rec in raw_rows:
        lut = {k.upper(): v for k, v in rec.items()}
        st_fp = (lut.get("STATE") or "35").strip().zfill(2)
        co_fp = (lut.get("COUNTY_FIP") or "").strip().zfill(3)
        cname = (lut.get("COUNTY_NAM") or "").strip() or None
        fips5 = (
            f"{st_fp}{co_fp}"
            if co_fp.isdigit() and len(co_fp) == 3 and co_fp != "000"
            else map_nm_county_to_fips(cname, eavs_lookup=eavs_lookup)
        )
        rows.append(
            {
                "State_Abbr": "NM",
                "county_fips_2022": fips5,
                "county_name": cname,
                "geocode": lut.get("GEOCODE") or None,
                "vtd": lut.get("VTD") or None,
                "vtd_num": lut.get("VTD_NUM") or None,
                "population": lut.get("POP") or None,
                "shape_area": lut.get("SHAPE_AREA") or None,
                "shape_length": lut.get("SHAPE_LENG") or None,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), NM_RGIS_PRECINCTS_SCHEMA).reset_index(drop=True)


def fetch_nm_realfile_catalog(
    *,
    api_url: str = NM_REALFILE_API_URL,
    account_guid: str = NM_REALFILE_ACCOUNT_GUID,
    widgets: Sequence[tuple[str, str, str]] = NM_REALFILE_WIDGETS,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 30.0,
) -> list[dict[str, Any]]:
    """Query NM SOS prod AWS RealFile `GetWidgetFiles` API for all configured VR/audit widgets."""
    headers = {
        "Origin": "https://www.sos.nm.gov",
        "Referer": "https://www.sos.nm.gov/",
    }
    raw_entries: list[dict[str, Any]] = []
    with build_http_client(transport=transport) as client:
        for category, folder_id, widget_id in widgets:
            resp = client.get(
                api_url,
                params={
                    "widgetId": widget_id,
                    "folderId": folder_id,
                    "rootFolderId": folder_id,
                    "accountGUID": account_guid,
                },
                headers=headers,
                timeout=timeout,
            )
            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, dict) or payload.get("status") != "ok":
                raise RuntimeError(
                    f"NM RealFile GetWidgetFiles refused widget {widget_id}: {payload!r}"
                )
            data = payload.get("data") or {}
            files = data.get("files") or []
            raw_entries.append(
                {
                    "category": category,
                    "widget_id": widget_id,
                    "folder_id": folder_id,
                    "files": files,
                }
            )
    return raw_entries


def parse_nm_realfile_catalog(raw_entries: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize NM SOS prod AWS RealFile JSON catalog entries into Arrow table."""
    rows: list[dict[str, Any]] = []
    for entry in raw_entries:
        category = str(entry.get("category") or "")
        widget_id = str(entry.get("widget_id") or "")
        folder_id = str(entry.get("folder_id") or "")
        for fobj in entry.get("files") or []:
            if not isinstance(fobj, Mapping):
                continue
            meta = fobj.get("metadata") if isinstance(fobj.get("metadata"), Mapping) else {}
            up_ms = fobj.get("uploaded")
            up_utc: str | None = None
            if isinstance(up_ms, (int, float)) and not pd.isna(up_ms):
                up_utc = datetime.fromtimestamp(float(up_ms) / 1000.0, tz=UTC).isoformat()
            rows.append(
                {
                    "State_Abbr": "NM",
                    "category": category or None,
                    "widget_id": widget_id or None,
                    "folder_id": folder_id or None,
                    "file_id": str(fobj.get("fileId") or "").strip() or None,
                    "file_name": str(fobj.get("name") or "").strip() or None,
                    "file_type": str(fobj.get("type") or "").strip() or None,
                    "title": (str(meta.get("4") or fobj.get("title") or "").strip() or None),
                    "description": str(meta.get("5") or "").strip() or None,
                    "uploaded_utc": up_utc,
                }
            )
    return apply_arrow_schema(pd.DataFrame(rows), NM_REALFILE_CATALOG_SCHEMA).reset_index(drop=True)


def build_mt_nm_direct(
    data_dir: Path | None = None,
    *,
    include_mt_gis: bool = True,
    include_mt_blocks: bool = True,
    include_nm_rgis: bool = True,
    include_nm_realfile: bool = True,
    mt_precincts_url: str = MT_GIS_PRECINCTS_URL,
    mt_wards_url: str = MT_GIS_WARDS_URL,
    mt_blocklist_url: str = MT_BLOCKLIST_ZIP_URL,
    nm_rgis_url: str = NM_RGIS_ORIGINAL_ZIP_URL,
    nm_realfile_url: str = NM_REALFILE_API_URL,
    nm_widgets: Sequence[tuple[str, str, str]] = NM_REALFILE_WIDGETS,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MtNmDirectBuildResult:
    """Build MT MSL MSDI GIS + BlockList & NM RGIS .original.zip + RealFile JSON catalog."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    eavs_lookup = load_eavs_county_lookup(data_dir)
    row_counts: dict[str, int] = {}

    mt_gis_pq = mt_gis_rec = mt_gis_odcs = None
    if include_mt_gis:
        p_cache = paths.raw_dir / "mt_msdi_precincts.json"
        w_cache = paths.raw_dir / "mt_msdi_wards.json"
        if p_cache.is_file() and w_cache.is_file():
            p_feats = json.loads(p_cache.read_text(encoding="utf-8"))
            w_feats = json.loads(w_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached MT GIS files in {paths.raw_dir}."
            )
        else:
            p_feats = fetch_arcgis_paginated(mt_precincts_url, transport=eff_transport)
            w_feats = fetch_arcgis_paginated(mt_wards_url, transport=eff_transport)
            write_text_atomic(json.dumps(p_feats, indent=2) + "\n", p_cache)
            write_text_atomic(json.dumps(w_feats, indent=2) + "\n", w_cache)
        mt_gis_df = parse_mt_msdi_features(p_feats, w_feats, eavs_lookup=eavs_lookup)
        mt_gis_pq, mt_gis_rec = write_parquet_with_receipt(
            mt_gis_df,
            paths.external_dir / "mt_msdi_precincts_wards.parquet",
            source_urls=[mt_precincts_url, mt_wards_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={p_cache.name: file_sha256(p_cache), w_cache.name: file_sha256(w_cache)},
        )
        mt_gis_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(mt_gis_pq, DATASET_SPECS["mt_msdi_precincts_wards"]),
            mt_gis_pq.with_suffix(".odcs.json"),
        )
        row_counts["mt_msdi_precincts_wards"] = len(mt_gis_df)

    mt_blk_pq = mt_blk_rec = mt_blk_odcs = None
    if include_mt_blocks:
        blk_zip, blk_sha = fetch_with_content_guard(
            mt_blocklist_url,
            paths.raw_dir / "MontanaLegislativeDistricts_2024_2032_BlockList.zip",
            tier=TIER,
            expected_kind="zip",
            transport=eff_transport,
            offline=offline,
            label="MT Legislative BlockList ZIP",
        )
        blk_df = parse_mt_blocklist_zip(blk_zip)
        mt_blk_pq, mt_blk_rec = write_parquet_with_receipt(
            blk_df,
            paths.external_dir / "mt_legislative_block_crosswalk.parquet",
            source_urls=[mt_blocklist_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={blk_zip.name: blk_sha},
            extra_meta={"unique_counties": int(blk_df["county_fips_2022"].nunique())},
        )
        mt_blk_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(
                mt_blk_pq, DATASET_SPECS["mt_legislative_block_crosswalk"]
            ),
            mt_blk_pq.with_suffix(".odcs.json"),
        )
        row_counts["mt_legislative_block_crosswalk"] = len(blk_df)

    nm_rgis_pq = nm_rgis_rec = nm_rgis_odcs = None
    if include_nm_rgis:
        rgis_zip, rgis_sha = fetch_with_content_guard(
            nm_rgis_url,
            paths.raw_dir / "New_Mexico_Voting_Precinct_20260717_FGDC.original.zip",
            tier=TIER,
            expected_kind="zip",
            transport=eff_transport,
            offline=offline,
            label="NM RGIS .original.zip",
        )
        nm_rgis_df = parse_nm_rgis_original_zip(rgis_zip, eavs_lookup=eavs_lookup)
        nm_rgis_pq, nm_rgis_rec = write_parquet_with_receipt(
            nm_rgis_df,
            paths.external_dir / "nm_rgis_precincts.parquet",
            source_urls=[nm_rgis_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={rgis_zip.name: rgis_sha},
            extra_meta={"unique_counties": int(nm_rgis_df["county_fips_2022"].nunique())},
        )
        nm_rgis_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(nm_rgis_pq, DATASET_SPECS["nm_rgis_precincts"]),
            nm_rgis_pq.with_suffix(".odcs.json"),
        )
        row_counts["nm_rgis_precincts"] = len(nm_rgis_df)

    nm_rf_pq = nm_rf_rec = nm_rf_odcs = None
    if include_nm_realfile:
        rf_cache = paths.raw_dir / "nm_realfile_catalog.json"
        if rf_cache.is_file() and rf_cache.stat().st_size > 0:
            raw_entries = json.loads(rf_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached NM RealFile catalog {rf_cache}."
            )
        else:
            raw_entries = fetch_nm_realfile_catalog(
                api_url=nm_realfile_url,
                widgets=nm_widgets,
                transport=eff_transport,
            )
            write_text_atomic(json.dumps(raw_entries, indent=2) + "\n", rf_cache)
        rf_df = parse_nm_realfile_catalog(raw_entries)
        nm_rf_pq, nm_rf_rec = write_parquet_with_receipt(
            rf_df,
            paths.external_dir / "nm_realfile_catalog.parquet",
            source_urls=[nm_realfile_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={rf_cache.name: file_sha256(rf_cache)},
        )
        nm_rf_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(nm_rf_pq, DATASET_SPECS["nm_realfile_catalog"]),
            nm_rf_pq.with_suffix(".odcs.json"),
        )
        row_counts["nm_realfile_catalog"] = len(rf_df)

    logger.success(f"Built MT/NM direct state_admin artifacts: {row_counts}")
    return MtNmDirectBuildResult(
        paths=paths,
        mt_gis_parquet=mt_gis_pq,
        mt_gis_receipt=mt_gis_rec,
        mt_gis_odcs=mt_gis_odcs,
        mt_blocks_parquet=mt_blk_pq,
        mt_blocks_receipt=mt_blk_rec,
        mt_blocks_odcs=mt_blk_odcs,
        nm_rgis_parquet=nm_rgis_pq,
        nm_rgis_receipt=nm_rgis_rec,
        nm_rgis_odcs=nm_rgis_odcs,
        nm_realfile_parquet=nm_rf_pq,
        nm_realfile_receipt=nm_rf_rec,
        nm_realfile_odcs=nm_rf_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest MT GIS/BlockList & NM RGIS/RealFile.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    args = parser.parse_args(argv)
    build_mt_nm_direct(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "MT_BLOCKLIST_SCHEMA",
    "MT_BLOCKLIST_ZIP_URL",
    "MT_COUNTY_TO_FIPS",
    "MT_GIS_PRECINCTS_URL",
    "MT_GIS_WARDS_URL",
    "MT_MSDI_GIS_SCHEMA",
    "NM_COUNTY_TO_FIPS",
    "NM_REALFILE_ACCOUNT_GUID",
    "NM_REALFILE_API_URL",
    "NM_REALFILE_CATALOG_SCHEMA",
    "NM_REALFILE_WIDGETS",
    "NM_RGIS_ORIGINAL_ZIP_URL",
    "NM_RGIS_PRECINCTS_SCHEMA",
    "SUBDIR",
    "TIER",
    "MtNmDirectBuildResult",
    "build_mt_nm_direct",
    "fetch_nm_realfile_catalog",
    "main",
    "map_mt_county_to_fips",
    "map_nm_county_to_fips",
    "parse_mt_blocklist_zip",
    "parse_mt_msdi_features",
    "parse_nm_realfile_catalog",
    "parse_nm_rgis_original_zip",
    "read_dbf_bytes",
]
