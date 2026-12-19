"""Tier A + Tier C connector for Iowa monthly VR (`idh-be.iowa.gov` 1013/1014) & NVRA agency XLSXs.

Strict Tier isolation:
- **Tier A** (``companions/state_admin/ia/``):
  - ``ia_idh_county_vr.parquet`` from ``https://idh-be.iowa.gov/api/v1/datasets/1013/rows.csv``
    (chunked ``application/zip`` -> CSV, all 99 IA counties ``19001..19197`` since 2000).
  - ``ia_idh_house_vr.parquet`` from ``https://idh-be.iowa.gov/api/v1/datasets/1014/rows.csv``
    (harmonizes ``democratic_active``/``republican_active`` drift to match dataset 1013).
- **Tier C** (``companions_local/state_admin/ia/``):
  - ``ia_nvra_agency_reports.parquet`` from local harvested ``ia_nvra/`` 4 NVRA agency workbooks
    (``dhs_nvra.xlsx``, ``vocrehab_nvra.xlsx``, ``blind_nvra.xlsx``, ``wic_nvra.xlsx``) parsed
    via ``python-calamine`` across all monthly tabs (handling historical layout shifts & typos).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import io
from pathlib import Path
import re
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
    fetch_with_content_guard,
    normalize_county_fips,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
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
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256

TIER_A: ConnectorTier = "A"
TIER_C: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/ia"

IA_IDH_COUNTY_VR_URL: str = "https://idh-be.iowa.gov/api/v1/datasets/1013/rows.csv"
IA_IDH_HOUSE_VR_URL: str = "https://idh-be.iowa.gov/api/v1/datasets/1014/rows.csv"
IA_NVRA_SOURCE_URL: str = "https://sos.iowa.gov/voters/national-voter-registration-act"

IA_COUNTY_TO_FIPS: dict[str, str] = {
    "ADAIR": "19001",
    "ADAMS": "19003",
    "ALLAMAKEE": "19005",
    "APPANOOSE": "19007",
    "AUDUBON": "19009",
    "BENTON": "19011",
    "BLACK HAWK": "19013",
    "BOONE": "19015",
    "BREMER": "19017",
    "BUCHANAN": "19019",
    "BUENA VISTA": "19021",
    "BUTLER": "19023",
    "CALHOUN": "19025",
    "CARROLL": "19027",
    "CASS": "19029",
    "CEDAR": "19031",
    "CERRO GORDO": "19033",
    "CHEROKEE": "19035",
    "CHICKASAW": "19037",
    "CLARKE": "19039",
    "CLAY": "19041",
    "CLAYTON": "19043",
    "CLINTON": "19045",
    "CRAWFORD": "19047",
    "DALLAS": "19049",
    "DAVIS": "19051",
    "DECATUR": "19053",
    "DELAWARE": "19055",
    "DES MOINES": "19057",
    "DICKINSON": "19059",
    "DUBUQUE": "19061",
    "EMMET": "19063",
    "FAYETTE": "19065",
    "FLOYD": "19067",
    "FRANKLIN": "19069",
    "FREMONT": "19071",
    "GREENE": "19073",
    "GRUNDY": "19075",
    "GUTHRIE": "19077",
    "HAMILTON": "19079",
    "HANCOCK": "19081",
    "HARDIN": "19083",
    "HARRISON": "19085",
    "HENRY": "19087",
    "HOWARD": "19089",
    "HUMBOLDT": "19091",
    "IDA": "19093",
    "IOWA": "19095",
    "JACKSON": "19097",
    "JASPER": "19099",
    "JEFFERSON": "19101",
    "JOHNSON": "19103",
    "JONES": "19105",
    "KEOKUK": "19107",
    "KOSSUTH": "19109",
    "LEE": "19111",
    "LINN": "19113",
    "LOUISA": "19115",
    "LUCAS": "19117",
    "LYON": "19119",
    "MADISON": "19121",
    "MAHASKA": "19123",
    "MARION": "19125",
    "MARSHALL": "19127",
    "MILLS": "19129",
    "MITCHELL": "19131",
    "MONONA": "19133",
    "MONROE": "19135",
    "MONTGOMERY": "19137",
    "MUSCATINE": "19139",
    "OBRIEN": "19141",
    "O BRIEN": "19141",
    "OSCEOLA": "19143",
    "PAGE": "19145",
    "PALO ALTO": "19147",
    "PLYMOUTH": "19149",
    "POCAHONTAS": "19151",
    "POLK": "19153",
    "POTTAWATTAMIE": "19155",
    "POWESHIEK": "19157",
    "RINGGOLD": "19159",
    "SAC": "19161",
    "SCOTT": "19163",
    "SHELBY": "19165",
    "SIOUX": "19167",
    "STORY": "19169",
    "TAMA": "19171",
    "TAYLOR": "19173",
    "UNION": "19175",
    "VAN BUREN": "19177",
    "WAPELLO": "19179",
    "WARREN": "19181",
    "WASHINGTON": "19183",
    "WAYNE": "19185",
    "WEBSTER": "19187",
    "WINNEBAGO": "19189",
    "WINNESHIEK": "19191",
    "WOODBURY": "19193",
    "WORTH": "19195",
    "WRIGHT": "19197",
}

_MONTH_LUT: dict[str, int] = {
    "jan": 1,
    "january": 1,
    "jauary": 1,
    "feb": 2,
    "february": 2,
    "feburary": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}
_SHEET_DATE_RE = re.compile(r"([A-Za-z]+)\s+(20\d{2})")
_YEAR_RE = re.compile(r"(20\d{2})")
_INT_TOKEN_RE = re.compile(r"(-?\d[\d,]*)")

IA_IDH_COUNTY_VR_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("record_id", pa.string()),
        ("report_date", pa.string()),
        ("dem_active", pa.int64()),
        ("rep_active", pa.int64()),
        ("lib_active", pa.int64()),
        ("other_active", pa.int64()),
        ("no_party_active", pa.int64()),
        ("total_active", pa.int64()),
        ("dem_inactive", pa.int64()),
        ("rep_inactive", pa.int64()),
        ("lib_inactive", pa.int64()),
        ("other_inactive", pa.int64()),
        ("no_party_inactive", pa.int64()),
        ("total_inactive", pa.int64()),
        ("grand_total", pa.int64()),
    ]
)

IA_IDH_HOUSE_VR_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_house_district", pa.string()),
        ("record_id", pa.string()),
        ("report_date", pa.string()),
        ("dem_active", pa.int64()),
        ("rep_active", pa.int64()),
        ("lib_active", pa.int64()),
        ("other_active", pa.int64()),
        ("no_party_active", pa.int64()),
        ("total_active", pa.int64()),
        ("dem_inactive", pa.int64()),
        ("rep_inactive", pa.int64()),
        ("lib_inactive", pa.int64()),
        ("other_inactive", pa.int64()),
        ("no_party_inactive", pa.int64()),
        ("total_inactive", pa.int64()),
        ("grand_total", pa.int64()),
    ]
)

IA_NVRA_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("report_month", pa.int64()),
        ("State_Abbr", pa.string()),
        ("agency", pa.string()),
        ("county_fips_2022", pa.string()),
        ("reporting_unit", pa.string()),
        ("sheet_name", pa.string()),
        ("registered_yes", pa.int64()),
        ("registered_no", pa.int64()),
        ("form_yes", pa.int64()),
        ("form_no", pa.int64()),
        ("blank_or_no_info", pa.int64()),
        ("sent_to_auditor", pa.int64()),
        ("total_responses", pa.int64()),
        ("source_file", pa.string()),
    ]
)

_IA_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Iowa 99-county foreign key to dim_county_2022 (19001-19197).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ia_idh_county_vr": build_state_admin_spec(
        dataset_id="state_admin_ia_idh_county_vr",
        table_name="ia_idh_county_vr",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("record_id",),
        relationships=_IA_COUNTY_REL,
        caveats=(
            "idh-be.iowa.gov dataset 1013 returns chunked application/zip containing CSV.",
            "Covers all 99 Iowa counties (19001-19197) monthly since January 2000.",
        ),
        description="Iowa Data Hub monthly county voter registration totals by party and status.",
    ),
    "ia_idh_house_vr": build_state_admin_spec(
        dataset_id="state_admin_ia_idh_house_vr",
        table_name="ia_idh_house_vr",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("record_id",),
        caveats=(
            "Harmonizes dataset 1014 democratic_active/republican_active drift to dem/rep_active.",
        ),
        description="Iowa Data Hub monthly State House district voter registration totals.",
    ),
    "ia_nvra_agency_reports": build_state_admin_spec(
        dataset_id="state_admin_ia_nvra_agency_reports",
        table_name="ia_nvra_agency_reports",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "agency", "sheet_name", "reporting_unit"),
        relationships=_IA_COUNTY_REL,
        caveats=(
            "Tier C local-harvested Iowa NVRA agency workbooks (DHS, VocRehab, Blind, WIC).",
            "county_fips_2022 is populated for DHS (99 counties) and null for regional/statewide "
            "agencies (VocRehab, Blind, WIC).",
        ),
        description=(
            "Iowa NVRA Section 7 voter registration agency reports (DHS, VocRehab, Blind, WIC)."
        ),
    ),
}


@dataclass(frozen=True)
class IaIdhBuildResult:
    """Tier A outputs produced by `build_ia_idh_vr`."""

    paths: CompanionPaths
    county_parquet: Path
    county_receipt: Path
    county_odcs: Path
    house_parquet: Path | None
    house_receipt: Path | None
    house_odcs: Path | None
    row_counts: dict[str, int]


@dataclass(frozen=True)
class IaNvraBuildResult:
    """Tier C output produced by `build_ia_nvra_local`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    source_files: tuple[str, ...]
    row_count: int


def map_ia_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map an Iowa county name to 5-digit FIPS (all 99 counties 19001..19197)."""
    norm = normalize_county_name(name, state_abbr="IA")
    if not norm:
        return None
    if eavs_lookup and ("IA", norm) in eavs_lookup:
        return eavs_lookup[("IA", norm)]
    return IA_COUNTY_TO_FIPS.get(norm)


def _read_csv_or_zip(path: Path) -> pd.DataFrame:
    target = Path(path)
    with target.open("rb") as fh:
        magic = fh.read(4)
    if magic.startswith(b"PK\x03\x04"):
        with zipfile.ZipFile(target, "r") as zf:
            csv_members = sorted(
                n for n in zf.namelist() if not n.endswith("/") and n.lower().endswith(".csv")
            )
            if not csv_members:
                raise ValueError(f"No .csv member inside IA IDH archive {target}.")
            data = zf.read(csv_members[0])
        return pd.read_csv(io.BytesIO(data), dtype=str, low_memory=False)
    return pd.read_csv(target, dtype=str, low_memory=False)


def parse_ia_idh_county_vr(path: Path) -> pd.DataFrame:
    """Parse Iowa Data Hub dataset 1013 (county monthly VR, ZIP or CSV)."""
    raw = _read_csv_or_zip(path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), IA_IDH_COUNTY_VR_SCHEMA)
    raw.columns = [str(c).strip().lower() for c in raw.columns]

    def _pick(*names: str) -> pd.Series:
        for nm in names:
            if nm in raw.columns:
                return clean_opt_str(raw[nm])
        return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))

    report_date = _pick("report_date")
    years = [
        int(str(d)[:4]) if d is not None and pd.notna(d) and str(d)[:4].isdigit() else None
        for d in report_date.tolist()
    ]
    fips_ser = normalize_county_fips(_pick("county_fips_code"))
    out = pd.DataFrame(
        {
            "Year": years,
            "State_Abbr": ["IA"] * len(raw),
            "county_fips_2022": fips_ser,
            "county_name": _pick("county"),
            "record_id": _pick("record_id"),
            "report_date": report_date,
            "dem_active": _pick("dem_active", "democratic_active"),
            "rep_active": _pick("rep_active", "republican_active"),
            "lib_active": _pick("lib_active", "libertarian_active"),
            "other_active": _pick("other_active"),
            "no_party_active": _pick("no_party_active"),
            "total_active": _pick("total_active"),
            "dem_inactive": _pick("dem_inactive", "democratic_inactive"),
            "rep_inactive": _pick("rep_inactive", "republican_inactive"),
            "lib_inactive": _pick("lib_inactive", "libertarian_inactive"),
            "other_inactive": _pick("other_inactive"),
            "no_party_inactive": _pick("no_party_inactive"),
            "total_inactive": _pick("total_inactive"),
            "grand_total": _pick("grand_total"),
        }
    )
    return apply_arrow_schema(out, IA_IDH_COUNTY_VR_SCHEMA).reset_index(drop=True)


def parse_ia_idh_house_vr(path: Path) -> pd.DataFrame:
    """Parse Iowa Data Hub dataset 1014 (State House VR, harmonizing party column names)."""
    raw = _read_csv_or_zip(path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), IA_IDH_HOUSE_VR_SCHEMA)
    raw.columns = [str(c).strip().lower() for c in raw.columns]

    def _pick(*names: str) -> pd.Series:
        for nm in names:
            if nm in raw.columns:
                return clean_opt_str(raw[nm])
        return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))

    report_date = _pick("report_date")
    years = [
        int(str(d)[:4]) if d is not None and pd.notna(d) and str(d)[:4].isdigit() else None
        for d in report_date.tolist()
    ]
    out = pd.DataFrame(
        {
            "Year": years,
            "State_Abbr": ["IA"] * len(raw),
            "state_house_district": _pick("state_house_district"),
            "record_id": _pick("record_id"),
            "report_date": report_date,
            "dem_active": _pick("democratic_active", "dem_active"),
            "rep_active": _pick("republican_active", "rep_active"),
            "lib_active": _pick("lib_active", "libertarian_active"),
            "other_active": _pick("other_active"),
            "no_party_active": _pick("no_party_active"),
            "total_active": _pick("total_active"),
            "dem_inactive": _pick("democratic_inactive", "dem_inactive"),
            "rep_inactive": _pick("republican_inactive", "rep_inactive"),
            "lib_inactive": _pick("lib_inactive", "libertarian_inactive"),
            "other_inactive": _pick("other_inactive"),
            "no_party_inactive": _pick("no_party_inactive"),
            "total_inactive": _pick("total_inactive"),
            "grand_total": _pick("grand_total"),
        }
    )
    return apply_arrow_schema(out, IA_IDH_HOUSE_VR_SCHEMA).reset_index(drop=True)


def _parse_sheet_year_month(sheet_name: str) -> tuple[int | None, int | None]:
    txt = sheet_name.strip()
    m = _SHEET_DATE_RE.search(txt)
    if m:
        mon = _MONTH_LUT.get(m.group(1).lower())
        yr = int(m.group(2))
        if mon is not None:
            return yr, mon
    m_yr = _YEAR_RE.search(txt)
    return (int(m_yr.group(1)) if m_yr else None), None


def _opt_int_cell(val: Any) -> int | None:
    if val is None or pd.isna(val):
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return int(round(val))
    txt = str(val).replace("\xa0", " ").strip()
    if not txt or txt.lower() in {"none", "na", "n/a", "-", "--"}:
        return None
    m = _INT_TOKEN_RE.search(txt)
    return int(m.group(1).replace(",", "")) if m else None


def _parse_ia_dhs_sheet(
    df: pd.DataFrame,
    *,
    sheet_name: str,
    source_file: str,
    eavs_lookup: Mapping[tuple[str, str], str] | None,
) -> list[dict[str, Any]]:
    yr, mon = _parse_sheet_year_month(sheet_name)
    hdr_row = col_county = col_yes = col_no = col_blank = col_sent = None
    for r_idx in range(min(12, len(df))):
        row_vals = [str(v).strip().lower() if pd.notna(v) else "" for v in df.iloc[r_idx].tolist()]
        for c_idx, cell in enumerate(row_vals):
            if "county" in cell:
                hdr_row = r_idx
                col_county = c_idx
                break
        if hdr_row is not None:
            for c_idx, cell in enumerate(row_vals):
                if "yes" in cell and col_yes is None:
                    col_yes = c_idx
                elif "no" in cell and "county" not in cell and col_no is None:
                    col_no = c_idx
                elif "blank" in cell and col_blank is None:
                    col_blank = c_idx
                elif "auditor" in cell or "sent" in cell:
                    col_sent = c_idx
            break

    if hdr_row is None or col_county is None:
        return []

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_row + 1, len(df)):
        raw_nm = df.iat[r_idx, col_county]
        if pd.isna(raw_nm):
            continue
        unit = str(raw_nm).strip()
        if not unit or unit.lower().startswith(("total", "grand total", "state total")):
            continue
        fips = map_ia_county_to_fips(unit, eavs_lookup=eavs_lookup)
        if fips is None:
            continue
        yes_v = _opt_int_cell(df.iat[r_idx, col_yes]) if col_yes is not None else None
        no_v = _opt_int_cell(df.iat[r_idx, col_no]) if col_no is not None else None
        blank_v = _opt_int_cell(df.iat[r_idx, col_blank]) if col_blank is not None else None
        sent_v = _opt_int_cell(df.iat[r_idx, col_sent]) if col_sent is not None else None
        tot = (yes_v or 0) + (no_v or 0) + (blank_v or 0)
        rows.append(
            {
                "Year": yr,
                "report_month": mon,
                "State_Abbr": "IA",
                "agency": "DHS",
                "county_fips_2022": fips,
                "reporting_unit": unit,
                "sheet_name": sheet_name.strip(),
                "registered_yes": None,
                "registered_no": None,
                "form_yes": yes_v,
                "form_no": no_v,
                "blank_or_no_info": blank_v,
                "sent_to_auditor": sent_v,
                "total_responses": tot,
                "source_file": source_file,
            }
        )
    return rows


def _parse_ia_vocrehab_sheet(
    df: pd.DataFrame, *, sheet_name: str, source_file: str
) -> list[dict[str, Any]]:
    yr, mon = _parse_sheet_year_month(sheet_name)
    hdr_row = col_unit = col_blank = col_no = col_yes = col_tot = None
    for r_idx in range(min(10, len(df))):
        row_vals = [str(v).strip().lower() if pd.notna(v) else "" for v in df.iloc[r_idx].tolist()]
        for c_idx, cell in enumerate(row_vals):
            if "areaoffice" in cell.replace(" ", ""):
                hdr_row = r_idx
                col_unit = c_idx
                break
        if hdr_row is not None:
            for c_idx in range(col_unit + 1, len(row_vals)):
                cell = row_vals[c_idx]
                if cell == "no":
                    col_no = c_idx
                elif cell == "yes":
                    col_yes = c_idx
                elif "total" in cell:
                    col_tot = c_idx
                elif cell == "" and col_blank is None and (col_no is None):
                    col_blank = c_idx
            break

    if hdr_row is None or col_unit is None:
        return []

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_row + 1, len(df)):
        raw_u = df.iat[r_idx, col_unit]
        if pd.isna(raw_u):
            continue
        unit = str(raw_u).strip()
        if not unit or unit.lower().startswith(("grand total", "total")):
            continue
        no_v = _opt_int_cell(df.iat[r_idx, col_no]) if col_no is not None else None
        yes_v = _opt_int_cell(df.iat[r_idx, col_yes]) if col_yes is not None else None
        blank_v = _opt_int_cell(df.iat[r_idx, col_blank]) if col_blank is not None else None
        tot_v = _opt_int_cell(df.iat[r_idx, col_tot]) if col_tot is not None else None
        if no_v is None and yes_v is None and blank_v is None and tot_v is None:
            continue
        rows.append(
            {
                "Year": yr,
                "report_month": mon,
                "State_Abbr": "IA",
                "agency": "VOCREHAB",
                "county_fips_2022": None,
                "reporting_unit": unit,
                "sheet_name": sheet_name.strip(),
                "registered_yes": None,
                "registered_no": None,
                "form_yes": yes_v,
                "form_no": no_v,
                "blank_or_no_info": blank_v,
                "sent_to_auditor": None,
                "total_responses": tot_v
                if tot_v is not None
                else ((yes_v or 0) + (no_v or 0) + (blank_v or 0)),
                "source_file": source_file,
            }
        )
    return rows


def _parse_ia_blind_sheet(
    df: pd.DataFrame, *, sheet_name: str, source_file: str
) -> list[dict[str, Any]]:
    yr, mon = _parse_sheet_year_month(sheet_name)
    completed: int | None = None
    declined: int | None = None
    no_info: int | None = None
    total: int | None = None

    for r_idx in range(len(df)):
        cells = [
            str(v).replace("\xa0", " ").strip()
            for v in df.iloc[r_idx].tolist()
            if pd.notna(v) and str(v).replace("\xa0", " ").strip()
        ]
        if not cells:
            continue
        joined = " ".join(cells)
        low = joined.lower()
        val = _opt_int_cell(cells[1]) if len(cells) >= 2 else _opt_int_cell(cells[0])
        if "completed" in low:
            completed = val if val is not None else 0
        elif "declined" in low:
            declined = val if val is not None else 0
        elif "no info" in low:
            no_info = val if val is not None else 0
        elif low.startswith("total"):
            total = val

    if completed is None and declined is None and no_info is None and total is None:
        return []

    tot_final = (
        total if total is not None else ((completed or 0) + (declined or 0) + (no_info or 0))
    )
    return [
        {
            "Year": yr,
            "report_month": mon,
            "State_Abbr": "IA",
            "agency": "BLIND",
            "county_fips_2022": None,
            "reporting_unit": "STATEWIDE",
            "sheet_name": sheet_name.strip(),
            "registered_yes": None,
            "registered_no": None,
            "form_yes": completed,
            "form_no": declined,
            "blank_or_no_info": no_info,
            "sent_to_auditor": None,
            "total_responses": tot_final,
            "source_file": source_file,
        }
    ]


def _parse_ia_wic_sheet(
    df: pd.DataFrame, *, sheet_name: str, source_file: str
) -> list[dict[str, Any]]:
    yr, mon = _parse_sheet_year_month(sheet_name)
    hdr_row = col_unit = col_ry = col_rn = col_fy = col_fn = None
    for r_idx in range(min(10, len(df))):
        row_vals = [str(v).strip().lower() if pd.notna(v) else "" for v in df.iloc[r_idx].tolist()]
        for c_idx, cell in enumerate(row_vals):
            if cell == "agency":
                hdr_row = r_idx
                col_unit = c_idx
                break
        if hdr_row is not None:
            for c_idx, cell in enumerate(row_vals):
                if "registered_yes" in cell:
                    col_ry = c_idx
                elif "registered_no" in cell:
                    col_rn = c_idx
                elif "form_yes" in cell:
                    col_fy = c_idx
                elif "form_no" in cell:
                    col_fn = c_idx
            break

    if hdr_row is None or col_unit is None:
        return []

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_row + 1, len(df)):
        raw_u = df.iat[r_idx, col_unit]
        if pd.isna(raw_u):
            continue
        unit = str(raw_u).strip()
        if not unit or unit.lower().startswith(("total", "grand total")):
            continue
        ry = _opt_int_cell(df.iat[r_idx, col_ry]) if col_ry is not None else None
        rn = _opt_int_cell(df.iat[r_idx, col_rn]) if col_rn is not None else None
        fy = _opt_int_cell(df.iat[r_idx, col_fy]) if col_fy is not None else None
        fn = _opt_int_cell(df.iat[r_idx, col_fn]) if col_fn is not None else None
        if ry is None and rn is None and fy is None and fn is None:
            continue
        rows.append(
            {
                "Year": yr,
                "report_month": mon,
                "State_Abbr": "IA",
                "agency": "WIC",
                "county_fips_2022": None,
                "reporting_unit": unit,
                "sheet_name": sheet_name.strip(),
                "registered_yes": ry,
                "registered_no": rn,
                "form_yes": fy,
                "form_no": fn,
                "blank_or_no_info": None,
                "sent_to_auditor": None,
                "total_responses": (fy or 0) + (fn or 0),
                "source_file": source_file,
            }
        )
    return rows


def parse_ia_nvra_workbook(
    xlsx_path: Path,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse one Iowa NVRA agency workbook (`dhs`, `vocrehab`, `blind`, or `wic`) via `calamine`."""
    path = Path(xlsx_path)
    low_name = path.name.lower()
    if "dhs" in low_name:
        kind = "dhs"
    elif "vocrehab" in low_name:
        kind = "vocrehab"
    elif "blind" in low_name:
        kind = "blind"
    elif "wic" in low_name:
        kind = "wic"
    else:
        raise ValueError(f"Unrecognized Iowa NVRA agency workbook name: {path.name!r}")

    records: list[dict[str, Any]] = []
    with pd.ExcelFile(path, engine="calamine") as xl:
        for sh in xl.sheet_names:
            df = pd.read_excel(xl, sheet_name=sh, header=None)
            if df.empty:
                continue
            if kind == "dhs":
                records.extend(
                    _parse_ia_dhs_sheet(
                        df, sheet_name=str(sh), source_file=path.name, eavs_lookup=eavs_lookup
                    )
                )
            elif kind == "vocrehab":
                records.extend(
                    _parse_ia_vocrehab_sheet(df, sheet_name=str(sh), source_file=path.name)
                )
            elif kind == "blind":
                records.extend(_parse_ia_blind_sheet(df, sheet_name=str(sh), source_file=path.name))
            else:
                records.extend(_parse_ia_wic_sheet(df, sheet_name=str(sh), source_file=path.name))
    return apply_arrow_schema(pd.DataFrame(records), IA_NVRA_SCHEMA).reset_index(drop=True)


def build_ia_idh_vr(
    data_dir: Path | None = None,
    *,
    county_url: str = IA_IDH_COUNTY_VR_URL,
    house_url: str = IA_IDH_HOUSE_VR_URL,
    include_house: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> IaIdhBuildResult:
    """Fetch and normalize Tier A Iowa Data Hub datasets 1013 (county) & 1014 (House) VR."""
    paths = paths_for(data_dir, tier=TIER_A, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport

    c_raw, c_sha = fetch_with_content_guard(
        county_url,
        paths.raw_dir / "ia_idh_1013_county_vr.zip",
        tier=TIER_A,
        expected_kind="zip",
        transport=eff_transport,
        offline=offline,
        label="IA IDH dataset 1013 county VR",
    )
    c_df = parse_ia_idh_county_vr(c_raw)
    c_pq, c_rec = write_parquet_with_receipt(
        c_df,
        paths.external_dir / "ia_idh_county_vr.parquet",
        source_urls=[county_url],
        entity_grain=ENTITY_GRAIN,
        tier=TIER_A,
        raw_sha256={c_raw.name: c_sha},
        extra_meta={"unique_counties": int(c_df["county_fips_2022"].nunique())},
    )
    c_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(c_pq, DATASET_SPECS["ia_idh_county_vr"]),
        c_pq.with_suffix(".odcs.json"),
    )
    row_counts: dict[str, int] = {"ia_idh_county_vr": len(c_df)}

    h_pq = h_rec = h_odcs = None
    if include_house:
        h_raw, h_sha = fetch_with_content_guard(
            house_url,
            paths.raw_dir / "ia_idh_1014_house_vr.zip",
            tier=TIER_A,
            expected_kind="zip",
            transport=eff_transport,
            offline=offline,
            label="IA IDH dataset 1014 House VR",
        )
        h_df = parse_ia_idh_house_vr(h_raw)
        h_pq, h_rec = write_parquet_with_receipt(
            h_df,
            paths.external_dir / "ia_idh_house_vr.parquet",
            source_urls=[house_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER_A,
            raw_sha256={h_raw.name: h_sha},
        )
        h_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(h_pq, DATASET_SPECS["ia_idh_house_vr"]),
            h_pq.with_suffix(".odcs.json"),
        )
        row_counts["ia_idh_house_vr"] = len(h_df)

    logger.success(f"Built IA Tier A IDH VR artifacts: {row_counts}")
    return IaIdhBuildResult(
        paths=paths,
        county_parquet=c_pq,
        county_receipt=c_rec,
        county_odcs=c_odcs,
        house_parquet=h_pq,
        house_receipt=h_rec,
        house_odcs=h_odcs,
        row_counts=row_counts,
    )


def build_ia_nvra_local(
    data_dir: Path | None = None,
    *,
    local_dir: Path | None = None,
    offline: bool = False,
) -> IaNvraBuildResult:
    """Normalize local harvested Iowa NVRA agency XLSXs under Tier C `companions_local/`.

    When ``offline=True`` and the raw local harvest directory is absent or empty, verifies and
    reuses the existing receipt-backed Parquet artifact in ``companions_local/`` (failing closed
    on missing or tampered receipts).
    """
    paths = paths_for(data_dir, tier=TIER_C, subdir=SUBDIR)
    src_dir = Path(local_dir) if local_dir is not None else paths.raw_dir
    xlsx_files = (
        sorted(p for p in src_dir.glob("*.xlsx") if p.is_file() and p.stat().st_size > 0)
        if src_dir.is_dir()
        else []
    )
    if not xlsx_files:
        if offline:
            pq_path = paths.external_dir / "ia_nvra_agency_reports.parquet"
            rec_meta = verify_parquet_receipt(pq_path)
            odcs_path = pq_path.with_suffix(".odcs.json")
            if not odcs_path.is_file():
                write_odcs_contract(
                    build_odcs_contract_from_parquet(
                        pq_path, DATASET_SPECS["ia_nvra_agency_reports"]
                    ),
                    odcs_path,
                )
            raw_meta = rec_meta.get("raw_sha256")
            src_names = tuple(sorted(raw_meta)) if isinstance(raw_meta, Mapping) else ()
            return IaNvraBuildResult(
                paths=paths,
                parquet_path=pq_path,
                receipt_path=receipt_path_for(pq_path),
                odcs_path=odcs_path,
                source_files=src_names,
                row_count=int(rec_meta["row_count"]),
            )
        if not src_dir.is_dir():
            raise FileNotFoundError(
                f"Missing Tier C IA NVRA harvest directory: {src_dir}. Stage agency XLSXs first."
            )
        raise FileNotFoundError(f"No harvested IA NVRA .xlsx files found in {src_dir}.")

    eavs_lookup = load_eavs_county_lookup(data_dir)
    frames: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    for xf in xlsx_files:
        raw_shas[xf.name] = file_sha256(xf)
        frames.append(parse_ia_nvra_workbook(xf, eavs_lookup=eavs_lookup))

    combined = apply_arrow_schema(pd.concat(frames, ignore_index=True), IA_NVRA_SCHEMA)
    pq_path, rec_path = write_parquet_with_receipt(
        combined,
        paths.external_dir / "ia_nvra_agency_reports.parquet",
        source_urls=[IA_NVRA_SOURCE_URL],
        entity_grain=ENTITY_GRAIN,
        tier=TIER_C,
        raw_sha256=raw_shas,
        extra_meta={
            "agencies": sorted(combined["agency"].dropna().unique().tolist()),
            "dhs_unique_counties": int(
                combined.loc[combined["agency"] == "DHS", "county_fips_2022"].nunique()
            ),
        },
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["ia_nvra_agency_reports"]),
        pq_path.with_suffix(".odcs.json"),
    )
    logger.success(
        f"Built IA Tier C NVRA artifact: {len(combined)} rows from {len(xlsx_files)} XLSXs"
    )
    return IaNvraBuildResult(
        paths=paths,
        parquet_path=pq_path,
        receipt_path=rec_path,
        odcs_path=odcs_path,
        source_files=tuple(p.name for p in xlsx_files),
        row_count=len(combined),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build IA Tier A IDH VR & Tier C NVRA tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--nvra-dir", type=Path, default=None, help="Local IA NVRA XLSX dir.")
    args = parser.parse_args(argv)
    build_ia_idh_vr(args.data_dir, offline=args.skip_downloads)
    if args.nvra_dir is not None or args.skip_downloads:
        build_ia_nvra_local(args.data_dir, local_dir=args.nvra_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "IA_COUNTY_TO_FIPS",
    "IA_IDH_COUNTY_VR_SCHEMA",
    "IA_IDH_COUNTY_VR_URL",
    "IA_IDH_HOUSE_VR_SCHEMA",
    "IA_IDH_HOUSE_VR_URL",
    "IA_NVRA_SCHEMA",
    "IA_NVRA_SOURCE_URL",
    "SUBDIR",
    "TIER_A",
    "TIER_C",
    "IaIdhBuildResult",
    "IaNvraBuildResult",
    "build_ia_idh_vr",
    "build_ia_nvra_local",
    "main",
    "map_ia_county_to_fips",
    "parse_ia_idh_county_vr",
    "parse_ia_idh_house_vr",
    "parse_ia_nvra_workbook",
]
