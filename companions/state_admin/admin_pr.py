"""Tier A zero-key connector for Puerto Rico CEE Sumarias workbooks and ISO-8859-1 static XML.

Covers all 78 Puerto Rico municipios (``72001``-``72153``, including Florida ``72054``) with
``State_Abbr="PR"`` and accent-insensitive Spanish municipio normalization:
1. CEE ``sumarias-*.xlsx`` (100+ live files indexed at ``ww2.ceepur.org/Home/Estadisticas``):
   - Parses the built-in Spanish ``LEYENDA`` codebook sheet decoding ``A`` (Activos),
     ``I`` (Inactivos by general election purge cycle 1980-2024 + voluntary/dual jurisdiction),
     and ``E`` (Excluidos: administrative, non-citizen, duplicate, deceased, etc.).
   - Parses ``PRECINTO`` counts into summary precinct totals and decoded long status details.
   - Read strictly via ``python-calamine`` (zero ``openpyxl``/``xlrd``).
2. CEE static XML results (e.g. ``elecciones2024.ceepur.org/.../GOBERNADOR_Resumen.xml``):
   - Explicitly decodes ``ISO-8859-1`` XML bytes (not UTF-8), rejects ``<!DOCTYPE`` / ``<!ENTITY``
     declarations safely, and parses via Python stdlib ``xml.etree.ElementTree`` (zero
     ``defusedxml``).
   - Captures candidate votes (including ``JAVAA`` / ``añadido a mano`` / ``nominación directa``),
     blank ballots (``EN BLANCO``), overvotes (``MAL VOTADO``), undervotes (``NO VOTADO``),
     and turnout/reporting tables.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any
import unicodedata
from urllib import parse
import xml.etree.ElementTree as ET

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    list_excel_sheets_calamine,
    read_excel_calamine,
)
from eavs.download import build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "state_admin_pr"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_pr"

STATE_ABBR: str = "PR"
STATE_FIPS: str = "72"

PR_SUMARIAS_INDEX_URL: str = "https://ww2.ceepur.org/Home/Estadisticas"
PR_SUMARIAS_2026_11_URL: str = (
    "https://ww2.ceepur.org/sites/ComisionEE/es-pr/Informe%20Estadstico/Sumarias/2026/"
    "sumarias-2026-11.xlsx"
)
PR_2024G_GOBERNADOR_XML_URL: str = (
    "https://elecciones2024.ceepur.org/Escrutinio_General_123/data/GOBERNADOR_Resumen.xml"
)

# Official 78 Puerto Rico municipios (Census national_county2020.txt, incl. 72054 Florida).
PR_MUNICIPIO_NAME_TO_FIPS: dict[str, str] = {
    "ADJUNTAS": "72001",
    "AGUADA": "72003",
    "AGUADILLA": "72005",
    "AGUAS BUENAS": "72007",
    "AIBONITO": "72009",
    "ANASCO": "72011",
    "ARECIBO": "72013",
    "ARROYO": "72015",
    "BARCELONETA": "72017",
    "BARRANQUITAS": "72019",
    "BAYAMON": "72021",
    "CABO ROJO": "72023",
    "CAGUAS": "72025",
    "CAMUY": "72027",
    "CANOVANAS": "72029",
    "CAROLINA": "72031",
    "CATANO": "72033",
    "CAYEY": "72035",
    "CEIBA": "72037",
    "CIALES": "72039",
    "CIDRA": "72041",
    "COAMO": "72043",
    "COMERIO": "72045",
    "COROZAL": "72047",
    "CULEBRA": "72049",
    "DORADO": "72051",
    "FAJARDO": "72053",
    "FLORIDA": "72054",
    "GUANICA": "72055",
    "GUAYAMA": "72057",
    "GUAYANILLA": "72059",
    "GUAYNABO": "72061",
    "GURABO": "72063",
    "HATILLO": "72065",
    "HORMIGUEROS": "72067",
    "HUMACAO": "72069",
    "ISABELA": "72071",
    "JAYUYA": "72073",
    "JUANA DIAZ": "72075",
    "JUNCOS": "72077",
    "LAJAS": "72079",
    "LARES": "72081",
    "LAS MARIAS": "72083",
    "LAS PIEDRAS": "72085",
    "LOIZA": "72087",
    "LUQUILLO": "72089",
    "MANATI": "72091",
    "MARICAO": "72093",
    "MAUNABO": "72095",
    "MAYAGUEZ": "72097",
    "MOCA": "72099",
    "MOROVIS": "72101",
    "NAGUABO": "72103",
    "NARANJITO": "72105",
    "OROCOVIS": "72107",
    "PATILLAS": "72109",
    "PENUELAS": "72111",
    "PONCE": "72113",
    "QUEBRADILLAS": "72115",
    "RINCON": "72117",
    "RIO GRANDE": "72119",
    "SABANA GRANDE": "72121",
    "SALINAS": "72123",
    "SAN GERMAN": "72125",
    "SAN JUAN": "72127",
    "SAN LORENZO": "72129",
    "SAN SEBASTIAN": "72131",
    "SANTA ISABEL": "72133",
    "TOA ALTA": "72135",
    "TOA BAJA": "72137",
    "TRUJILLO ALTO": "72139",
    "UTUADO": "72141",
    "VEGA ALTA": "72143",
    "VEGA BAJA": "72145",
    "VIEQUES": "72147",
    "VILLALBA": "72149",
    "YABUCOA": "72151",
    "YAUCO": "72153",
}

_SUMARIAS_HREF_RE = re.compile(r'href=["\']([^"\']+?sumarias[^"\']*\.xlsx?)["\']', re.I)
_XML_ENCODING_RE = re.compile(rb'encoding=["\']([^"\']+)["\']', re.I)
_XML_DECL_RE = re.compile(r"^\s*<\?xml[^?]*\?>\s*", re.I)
_XML_STYLESHEET_RE = re.compile(r"<\?xml-stylesheet[^?]*\?>\s*", re.I)
_XML_DANGEROUS_RE = re.compile(r"<!\s*(?:DOCTYPE|ENTITY)\b", re.I)
_PURGE_YEAR_RE = re.compile(r"\b(19\d{2}|20\d{2})\b")
_STATUS_CODE_COL_RE = re.compile(r"^([AIE])([0-9A-Z])$", re.I)

PR_LEYENDA_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("status_group", pa.string()),
        ("status_group_label", pa.string()),
        ("status_code", pa.string()),
        ("spanish_description", pa.string()),
        ("purge_cycle_year", pa.int64()),
    ]
)

PR_SUMARIAS_PRECINCT_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_label", pa.string()),
        ("report_year", pa.int64()),
        ("report_month", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("municipio_name", pa.string()),
        ("precinct_code", pa.string()),
        ("total_activos", pa.int64()),
        ("total_inactivos", pa.int64()),
        ("total_excluidos", pa.int64()),
        ("total_precinto", pa.int64()),
    ]
)

PR_SUMARIAS_DETAIL_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_label", pa.string()),
        ("report_year", pa.int64()),
        ("report_month", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("municipio_name", pa.string()),
        ("precinct_code", pa.string()),
        ("status_group", pa.string()),
        ("status_code", pa.string()),
        ("spanish_description", pa.string()),
        ("purge_cycle_year", pa.int64()),
        ("voter_count", pa.int64()),
    ]
)

PR_XML_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_label", pa.string()),
        ("contest_es", pa.string()),
        ("contest_en", pa.string()),
        ("record_type", pa.string()),
        ("option_name_es", pa.string()),
        ("option_name_en", pa.string()),
        ("party_es", pa.string()),
        ("votes", pa.int64()),
        ("straight_votes", pa.int64()),
        ("split_votes", pa.int64()),
        ("candidacy_votes", pa.int64()),
        ("pct", pa.float64()),
        ("reported_units", pa.int64()),
        ("total_units", pa.int64()),
        ("total_regular_units", pa.int64()),
        ("total_special_units", pa.int64()),
        ("as_of_raw", pa.string()),
        ("is_javaa_or_write_in", pa.bool_()),
        ("source_url", pa.string()),
    ]
)

_PR_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Puerto Rico 78-municipio FIPS join (72001-72153; null for island-wide/000).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "pr_sumarias_leyenda": build_state_admin_spec(
        dataset_id="state_admin_pr_sumarias_leyenda",
        table_name="pr_sumarias_leyenda",
        tier=CONNECTOR_TIER,
        primary_key=("status_code",),
        caveats=("Decoded from Spanish LEYENDA tab inside CEE sumarias-*.xlsx workbooks.",),
        description="Puerto Rico CEE Sumarias Spanish voter status & purge-cycle codebook.",
    ),
    "pr_sumarias_precinct": build_state_admin_spec(
        dataset_id="state_admin_pr_sumarias_precinct",
        table_name="pr_sumarias_precinct",
        tier=CONNECTOR_TIER,
        primary_key=("report_label", "precinct_code"),
        relationships=_PR_BRIDGE_REL,
        caveats=("Precinct '000' represents unassigned pending registrations (county_fips=null).",),
        description=(
            "Puerto Rico CEE Sumarias precinct active, inactive, and excluded voter totals."
        ),
    ),
    "pr_sumarias_status_detail": build_state_admin_spec(
        dataset_id="state_admin_pr_sumarias_status_detail",
        table_name="pr_sumarias_status_detail",
        tier=CONNECTOR_TIER,
        primary_key=("report_label", "precinct_code", "status_code"),
        relationships=_PR_BRIDGE_REL,
        caveats=(
            "Long status breakdown joined with Spanish LEYENDA codebook (includes 1980-2024 "
            "inactive purge cycles and exclusion reasons).",
        ),
        description="Puerto Rico CEE Sumarias voter counts by precinct and decoded status code.",
    ),
    "pr_cee_xml_results": build_state_admin_spec(
        dataset_id="state_admin_pr_cee_xml_results",
        table_name="pr_cee_xml_results",
        tier=CONNECTOR_TIER,
        primary_key=(
            "election_year",
            "jurisdiction_label",
            "contest_es",
            "record_type",
            "option_name_es",
        ),
        relationships=_PR_BRIDGE_REL,
        caveats=(
            "Parsed from ISO-8859-1 static XML via stdlib xml.etree.ElementTree; includes "
            "JAVAA/añadido a mano, EN BLANCO, MAL VOTADO, and NO VOTADO.",
        ),
        description="Puerto Rico CEE static XML election results, residual votes, and turnout.",
    ),
}


@dataclass(frozen=True)
class PrAdminBuildResult:
    """Outputs and diagnostics from :func:`run_admin_pr`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]


def normalize_pr_municipio_name(name: str | None) -> str:
    """Normalize a Puerto Rico municipio name stripping accents and 'MUNICIPIO' suffix."""
    text = clean_opt_str_scalar(name)
    if text is None:
        return ""
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_str = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    cleaned = re.sub(r"[^A-Za-z0-9\s]", " ", ascii_str).upper()
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = re.sub(r"\bMUNICIPIO\s*$", "", cleaned).strip()
    return cleaned


def resolve_pr_municipio_fips(name: str | None) -> str | None:
    """Resolve a Spanish Puerto Rico municipio name to its 5-digit ``72xxx`` Census FIPS."""
    norm = normalize_pr_municipio_name(name)
    if not norm:
        return None
    if norm in PR_MUNICIPIO_NAME_TO_FIPS:
        return PR_MUNICIPIO_NAME_TO_FIPS[norm]
    # Handle hyphenated/precinct-qualified labels like "SAN JUAN 1"
    for cand_name, fips in PR_MUNICIPIO_NAME_TO_FIPS.items():
        if norm.startswith(f"{cand_name} "):
            return fips
    return None


def _opt_int(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").replace("%", "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    return int(round(val)) if abs(val - round(val)) < 1e-6 else None


def _opt_float(raw: object) -> float | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").replace("%", "").strip()
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_pr_leyenda_sheet(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Parse the Spanish ``LEYENDA`` codebook sheet from a CEE ``sumarias-*.xlsx`` workbook."""
    rows: list[dict[str, Any]] = []
    cur_group: str | None = None
    cur_group_label: str | None = None

    for r_idx in range(len(raw_df)):
        cells = [
            clean_opt_str_scalar(v)
            for v in raw_df.iloc[r_idx].tolist()
            if clean_opt_str_scalar(v) is not None
        ]
        if not cells:
            continue
        first = cells[0]
        m_grp = re.match(r"^([AIE])\s*\(([^)]+)\)", first, re.I)
        if m_grp:
            cur_group = m_grp.group(1).upper()
            cur_group_label = m_grp.group(2).strip().upper()
            continue
        if first.upper().startswith("CATEGOR") or first.upper().startswith("CÓDIGO"):
            continue
        if cur_group is not None and len(cells) >= 2 and re.match(r"^[0-9A-Z]{1,2}$", first, re.I):
            suffix = first.upper()
            full_code = (
                suffix
                if suffix.startswith(cur_group) and len(suffix) == 2
                else f"{cur_group}{suffix}"
            )
            desc = " ".join(cells[1:]).strip()
            m_yr = _PURGE_YEAR_RE.search(desc)
            purge_yr = int(m_yr.group(1)) if m_yr else None
            rows.append(
                {
                    "State_Abbr": STATE_ABBR,
                    "status_group": cur_group,
                    "status_group_label": cur_group_label,
                    "status_code": full_code,
                    "spanish_description": desc,
                    "purge_cycle_year": purge_yr,
                }
            )

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.drop_duplicates(subset=["status_code"], keep="first").reset_index(drop=True)
    return apply_arrow_schema(df, PR_LEYENDA_SCHEMA)


def infer_pr_sumarias_period(filename_or_label: str) -> tuple[str, int | None, int | None]:
    """Extract ``(report_label, year, month)`` from a CEE ``sumarias-YYYY-MM.xlsx`` name."""
    stem = parse.unquote(Path(filename_or_label).stem).strip()
    m = re.search(r"(20\d{2})[-_](\d{1,2})", stem)
    if m:
        return stem, int(m.group(1)), int(m.group(2))
    m_yr = re.search(r"(20\d{2})", stem)
    return stem, (int(m_yr.group(1)) if m_yr else None), None


def parse_pr_sumarias_xlsx(
    xlsx_path: Path,
    *,
    report_label: str | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Parse one PR CEE ``sumarias-*.xlsx`` into ``(leyenda_df, precinct_df, detail_df)``."""
    path = Path(xlsx_path)
    label, yr, mo = infer_pr_sumarias_period(report_label or path.name)
    sheets = list_excel_sheets_calamine(path)
    sheets_by_low = {s.strip().lower(): s for s in sheets}

    if "leyenda" in sheets_by_low:
        ley_raw = read_excel_calamine(path, sheet_name=sheets_by_low["leyenda"], header=None)
        leyenda_df = parse_pr_leyenda_sheet(ley_raw)
    else:
        leyenda_df = apply_arrow_schema(pd.DataFrame(), PR_LEYENDA_SCHEMA)

    ley_lookup: dict[str, tuple[str, str | None, int | None]] = {}
    for rec in leyenda_df.to_dict("records"):
        ley_lookup[str(rec["status_code"])] = (
            str(rec["status_group"]),
            clean_opt_str_scalar(rec["spanish_description"]),
            None if pd.isna(rec["purge_cycle_year"]) else int(rec["purge_cycle_year"]),
        )

    prec_sheet = sheets_by_low.get("precinto") or sheets[0]
    raw_pr = read_excel_calamine(path, sheet_name=prec_sheet, header=0)
    raw_pr.columns = [str(c).strip() for c in raw_pr.columns]
    cols_low = {c.lower(): c for c in raw_pr.columns}

    pre_col = cols_low.get("pre") or cols_low.get("precinto") or raw_pr.columns[0]
    name_col = cols_low.get("nombre")
    act_col = cols_low.get("total activos")
    inact_col = cols_low.get("total inactivos")
    excl_col = cols_low.get("total excluidos")
    tot_col = cols_low.get("total precinto") or cols_low.get("total")

    status_cols: list[tuple[str, str, str]] = []
    for col in raw_pr.columns:
        m_sc = _STATUS_CODE_COL_RE.match(col.strip())
        if m_sc:
            code = f"{m_sc.group(1).upper()}{m_sc.group(2).upper()}"
            status_cols.append((col, m_sc.group(1).upper(), code))

    precinct_rows: list[dict[str, Any]] = []
    detail_rows: list[dict[str, Any]] = []
    for rec in raw_pr.to_dict("records"):
        pre_raw = clean_opt_str_scalar(rec.get(pre_col))
        if pre_raw is None:
            continue
        if pre_raw.upper().startswith("TOTAL"):
            continue
        pcode = (
            pre_raw.removesuffix(".0").zfill(3) if pre_raw.removesuffix(".0").isdigit() else pre_raw
        )
        muni_name = clean_opt_str_scalar(rec.get(name_col)) if name_col else None
        fips = resolve_pr_municipio_fips(muni_name)

        precinct_rows.append(
            {
                "report_label": label,
                "report_year": yr,
                "report_month": mo,
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "municipio_name": muni_name,
                "precinct_code": pcode,
                "total_activos": _opt_int(rec.get(act_col)) if act_col else None,
                "total_inactivos": _opt_int(rec.get(inact_col)) if inact_col else None,
                "total_excluidos": _opt_int(rec.get(excl_col)) if excl_col else None,
                "total_precinto": _opt_int(rec.get(tot_col)) if tot_col else None,
            }
        )

        for col_name, grp, code in status_cols:
            cnt = _opt_int(rec.get(col_name))
            if cnt is None:
                continue
            l_grp, desc, purge_yr = ley_lookup.get(code, (grp, None, None))
            detail_rows.append(
                {
                    "report_label": label,
                    "report_year": yr,
                    "report_month": mo,
                    "State_Abbr": STATE_ABBR,
                    "county_fips_2022": fips,
                    "municipio_name": muni_name,
                    "precinct_code": pcode,
                    "status_group": l_grp,
                    "status_code": code,
                    "spanish_description": desc,
                    "purge_cycle_year": purge_yr,
                    "voter_count": cnt,
                }
            )

    return (
        leyenda_df,
        apply_arrow_schema(pd.DataFrame(precinct_rows), PR_SUMARIAS_PRECINCT_SCHEMA),
        apply_arrow_schema(pd.DataFrame(detail_rows), PR_SUMARIAS_DETAIL_SCHEMA),
    )


def discover_pr_sumarias_urls(
    index_html: str,
    *,
    base_url: str = PR_SUMARIAS_INDEX_URL,
) -> list[str]:
    """Extract deduplicated absolute ``sumarias-*.xlsx`` URLs from CEE Estadisticas HTML."""
    found: list[str] = []
    seen: set[str] = set()
    for match in _SUMARIAS_HREF_RE.finditer(index_html):
        abs_url = parse.urljoin(base_url, match.group(1).strip())
        if abs_url not in seen:
            seen.add(abs_url)
            found.append(abs_url)
    return found


def _xml_lang_text(parent: ET.Element | None, lang: str) -> str | None:
    if parent is None:
        return None
    child = parent.find(lang)
    if child is not None and child.text:
        return clean_opt_str_scalar(child.text)
    return clean_opt_str_scalar(parent.text)


def parse_pr_cee_xml_bytes(
    raw_bytes: bytes,
    *,
    election_year: int = 2024,
    source_url: str = PR_2024G_GOBERNADOR_XML_URL,
) -> pd.DataFrame:
    """Decode ``ISO-8859-1`` PR CEE XML bytes safely and parse via stdlib ``ElementTree``."""
    m_enc = _XML_ENCODING_RE.search(raw_bytes[:256])
    declared_enc = m_enc.group(1).decode("ascii", errors="ignore") if m_enc else "iso-8859-1"
    try:
        xml_text = raw_bytes.decode(declared_enc)
    except (LookupError, UnicodeDecodeError):
        xml_text = raw_bytes.decode("iso-8859-1")

    if _XML_DANGEROUS_RE.search(xml_text):
        raise ValueError("Rejected PR CEE XML containing disallowed DOCTYPE or ENTITY directive.")

    # Strip encoding declaration & XSL stylesheet PI so ElementTree parses decoded Unicode str.
    xml_clean = _XML_DECL_RE.sub("", xml_text, count=1)
    xml_clean = _XML_STYLESHEET_RE.sub("", xml_clean)
    root = ET.fromstring(xml_clean)

    contest_es = _xml_lang_text(root.find("title"), "es") or "UNKNOWN_CONTEST"
    contest_en = _xml_lang_text(root.find("title"), "en")
    subtitle_es = _xml_lang_text(root.find("subtitle"), "es") or "RESULTADOS ISLA"
    as_of_raw = clean_opt_str_scalar(root.findtext("date"))
    fips = resolve_pr_municipio_fips(subtitle_es)

    rep_el = root.find("report")
    rep_qty = _opt_int(rep_el.findtext("qty")) if rep_el is not None else None
    rep_tot = _opt_int(rep_el.findtext("total")) if rep_el is not None else None
    rep_reg = _opt_int(rep_el.findtext("totalRegular")) if rep_el is not None else None
    rep_spc = _opt_int(rep_el.findtext("totalSpecial")) if rep_el is not None else None

    rows: list[dict[str, Any]] = []
    for opt in root.findall("option"):
        name_es = _xml_lang_text(opt.find("name"), "es")
        name_en = _xml_lang_text(opt.find("name"), "en")
        party_es = _xml_lang_text(opt.find("pe"), "es")
        votes = _opt_int(opt.findtext("votes"))
        if name_es is None and votes is None:
            continue
        combined_label = f"{name_es or ''} {name_en or ''} {party_es or ''}".upper()
        is_special = any(
            tok in normalize_pr_municipio_name(combined_label)
            for tok in ("JAVAA", "ANADIDO A MANO", "NOMINACION DIRECTA", "WRITE IN")
        )
        rows.append(
            {
                "election_year": int(election_year),
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "jurisdiction_label": subtitle_es,
                "contest_es": contest_es,
                "contest_en": contest_en,
                "record_type": "candidate",
                "option_name_es": name_es or "UNKNOWN",
                "option_name_en": name_en,
                "party_es": party_es,
                "votes": votes,
                "straight_votes": _opt_int(opt.findtext("straightvotes")),
                "split_votes": _opt_int(opt.findtext("splitvotes")),
                "candidacy_votes": _opt_int(opt.findtext("candidacyvotes")),
                "pct": _opt_float(opt.findtext("pct")),
                "reported_units": rep_qty,
                "total_units": rep_tot,
                "total_regular_units": rep_reg,
                "total_special_units": rep_spc,
                "as_of_raw": as_of_raw,
                "is_javaa_or_write_in": is_special,
                "source_url": source_url,
            }
        )

    table_type_map = (
        ("table1", "other_vote"),
        ("table2", "turnout"),
        ("table3", "turnout"),
        ("table4", "other_vote"),
        ("table5", "residual_vote"),
    )
    for tag, rec_type in table_type_map:
        tbl = root.find(tag)
        if tbl is None:
            continue
        for r_el in tbl.findall("row"):
            desc_es = _xml_lang_text(r_el.find("desc"), "es")
            desc_en = _xml_lang_text(r_el.find("desc"), "en")
            qty_raw = clean_opt_str_scalar(r_el.findtext("qty"))
            if desc_es is None:
                continue
            is_pct_val = qty_raw is not None and "%" in qty_raw
            votes_val = None if is_pct_val else _opt_int(qty_raw)
            pct_val = _opt_float(qty_raw) if is_pct_val else _opt_float(r_el.findtext("pct"))
            norm_desc = normalize_pr_municipio_name(f"{desc_es} {desc_en or ''}")
            is_special = any(
                tok in norm_desc
                for tok in ("JAVAA", "ANADIDO A MANO", "NOMINACION DIRECTA", "WRITE IN")
            )
            rows.append(
                {
                    "election_year": int(election_year),
                    "State_Abbr": STATE_ABBR,
                    "county_fips_2022": fips,
                    "jurisdiction_label": subtitle_es,
                    "contest_es": contest_es,
                    "contest_en": contest_en,
                    "record_type": rec_type,
                    "option_name_es": desc_es,
                    "option_name_en": desc_en,
                    "party_es": None,
                    "votes": votes_val,
                    "straight_votes": None,
                    "split_votes": None,
                    "candidacy_votes": None,
                    "pct": pct_val,
                    "reported_units": rep_qty,
                    "total_units": rep_tot,
                    "total_regular_units": rep_reg,
                    "total_special_units": rep_spc,
                    "as_of_raw": as_of_raw,
                    "is_javaa_or_write_in": is_special,
                    "source_url": source_url,
                }
            )

    return apply_arrow_schema(pd.DataFrame(rows), PR_XML_RESULTS_SCHEMA)


def parse_pr_cee_xml_file(
    xml_path: Path,
    *,
    election_year: int = 2024,
    source_url: str = PR_2024G_GOBERNADOR_XML_URL,
) -> pd.DataFrame:
    """Read raw bytes from ``xml_path`` and parse via :func:`parse_pr_cee_xml_bytes`."""
    return parse_pr_cee_xml_bytes(
        Path(xml_path).read_bytes(),
        election_year=election_year,
        source_url=source_url,
    )


def run_admin_pr(
    *,
    data_dir: Path | None = None,
    sumarias_urls: Sequence[str] | None = None,
    discover_sumarias: bool = False,
    sumarias_index_url: str = PR_SUMARIAS_INDEX_URL,
    max_sumarias_files: int | None = None,
    xml_urls: Sequence[str] | None = None,
    xml_election_year: int = 2024,
    datasets: Sequence[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> PrAdminBuildResult:
    """Fetch (or read cached) Puerto Rico CEE Sumarias workbooks and ISO-8859-1 XML feeds."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    selected = set(datasets if datasets is not None else ("sumarias", "xml_results"))

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    if "sumarias" in selected:
        urls_to_fetch: list[str]
        if sumarias_urls is not None:
            urls_to_fetch = list(sumarias_urls)
        elif discover_sumarias:
            if offline:
                cached = sorted(paths.raw_dir.glob("sumarias*.xls*"))
                if not cached:
                    raise FileNotFoundError(
                        "Offline mode (--skip-downloads): no cached PR sumarias .xlsx files."
                    )
                urls_to_fetch = [f"https://ww2.ceepur.org/{p.name}" for p in cached]
            else:
                assert_tier_a_url_safe(sumarias_index_url)
                with build_http_client(transport=transport) as client:
                    resp = client.get(sumarias_index_url, timeout=timeout)
                    resp.raise_for_status()
                urls_to_fetch = discover_pr_sumarias_urls(resp.text, base_url=sumarias_index_url)
        else:
            urls_to_fetch = [PR_SUMARIAS_2026_11_URL]

        if max_sumarias_files is not None:
            urls_to_fetch = urls_to_fetch[: max(0, int(max_sumarias_files))]

        ley_parts: list[pd.DataFrame] = []
        prec_parts: list[pd.DataFrame] = []
        det_parts: list[pd.DataFrame] = []
        raw_shas: dict[str, str] = {}
        for u in urls_to_fetch:
            fname = parse.unquote(Path(parse.urlparse(u).path).name)
            safe_fname = re.sub(r"[^A-Za-z0-9._-]+", "_", fname)
            dest = paths.raw_dir / safe_fname
            expected = "xlsx" if safe_fname.lower().endswith(".xlsx") else "xls"
            raw_p, raw_sha = fetch_with_content_guard(
                u,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=expected,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label=f"PR Sumarias {fname}",
            )
            ley_df, prec_df, det_df = parse_pr_sumarias_xlsx(raw_p, report_label=fname)
            if not ley_df.empty:
                ley_parts.append(ley_df)
            prec_parts.append(prec_df)
            det_parts.append(det_df)
            raw_shas[raw_p.name] = raw_sha

        ley_all = (
            apply_arrow_schema(
                pd.concat(ley_parts, ignore_index=True).drop_duplicates(
                    subset=["status_code"], keep="last"
                ),
                PR_LEYENDA_SCHEMA,
            )
            if ley_parts
            else apply_arrow_schema(pd.DataFrame(), PR_LEYENDA_SCHEMA)
        )
        prec_all = (
            apply_arrow_schema(
                pd.concat(prec_parts, ignore_index=True), PR_SUMARIAS_PRECINCT_SCHEMA
            )
            if prec_parts
            else apply_arrow_schema(pd.DataFrame(), PR_SUMARIAS_PRECINCT_SCHEMA)
        )
        det_all = (
            apply_arrow_schema(pd.concat(det_parts, ignore_index=True), PR_SUMARIAS_DETAIL_SCHEMA)
            if det_parts
            else apply_arrow_schema(pd.DataFrame(), PR_SUMARIAS_DETAIL_SCHEMA)
        )

        for key, df_part in (
            ("pr_sumarias_leyenda", ley_all),
            ("pr_sumarias_precinct", prec_all),
            ("pr_sumarias_status_detail", det_all),
        ):
            pq_p, rec_p = write_parquet_with_receipt(
                df_part,
                paths.external_dir / f"{key}.parquet",
                source_urls=urls_to_fetch,
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256=raw_shas,
                extra_meta={"connector": CONNECTOR_NAME, "table": key},
            )
            verify_parquet_receipt(pq_p)
            parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, len(df_part)

    if "xml_results" in selected:
        targets = list(xml_urls) if xml_urls is not None else [PR_2024G_GOBERNADOR_XML_URL]
        xml_parts: list[pd.DataFrame] = []
        xml_shas: dict[str, str] = {}
        for u in targets:
            fname = parse.unquote(Path(parse.urlparse(u).path).name)
            safe_fname = re.sub(r"[^A-Za-z0-9._-]+", "_", fname)
            dest = paths.raw_dir / safe_fname
            raw_p, raw_sha = fetch_with_content_guard(
                u,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="xml",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label=f"PR CEE XML {fname}",
            )
            xml_parts.append(
                parse_pr_cee_xml_file(raw_p, election_year=xml_election_year, source_url=u)
            )
            xml_shas[raw_p.name] = raw_sha

        xml_all = (
            apply_arrow_schema(pd.concat(xml_parts, ignore_index=True), PR_XML_RESULTS_SCHEMA)
            if xml_parts
            else apply_arrow_schema(pd.DataFrame(), PR_XML_RESULTS_SCHEMA)
        )
        pq_p, rec_p = write_parquet_with_receipt(
            xml_all,
            paths.external_dir / "pr_cee_xml_results.parquet",
            source_urls=targets,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=xml_shas,
            extra_meta={"connector": CONNECTOR_NAME, "table": "pr_cee_xml_results"},
        )
        verify_parquet_receipt(pq_p)
        parquets["pr_cee_xml_results"] = pq_p
        receipts["pr_cee_xml_results"] = rec_p
        row_counts["pr_cee_xml_results"] = len(xml_all)

    logger.success(f"Puerto Rico admin build complete: {row_counts}")
    return PrAdminBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Puerto Rico CEE Sumarias & XML tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        choices=("sumarias", "xml_results"),
        help="Subset of PR datasets to build.",
    )
    parser.add_argument(
        "--discover-sumarias",
        action="store_true",
        help="Discover all sumarias-*.xlsx URLs from CEE Estadisticas index.",
    )
    parser.add_argument("--max-sumarias", type=int, default=None, help="Cap sumarias files.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: fail closed unless cached raw files exist.",
    )
    args = parser.parse_args(argv)
    run_admin_pr(
        data_dir=args.data_dir,
        datasets=args.datasets,
        discover_sumarias=args.discover_sumarias,
        max_sumarias_files=args.max_sumarias,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "PR_2024G_GOBERNADOR_XML_URL",
    "PR_LEYENDA_SCHEMA",
    "PR_MUNICIPIO_NAME_TO_FIPS",
    "PR_SUMARIAS_2026_11_URL",
    "PR_SUMARIAS_DETAIL_SCHEMA",
    "PR_SUMARIAS_INDEX_URL",
    "PR_SUMARIAS_PRECINCT_SCHEMA",
    "PR_XML_RESULTS_SCHEMA",
    "PrAdminBuildResult",
    "STATE_ABBR",
    "discover_pr_sumarias_urls",
    "infer_pr_sumarias_period",
    "normalize_pr_municipio_name",
    "parse_pr_cee_xml_bytes",
    "parse_pr_cee_xml_file",
    "parse_pr_leyenda_sheet",
    "parse_pr_sumarias_xlsx",
    "resolve_pr_municipio_fips",
    "run_admin_pr",
]

if __name__ == "__main__":
    main()
