"""Shared Poppler subprocess wrappers, county FIPS registries, and hard reconciliation gates.

All offline PDF extractors under ``scripts/pdf_extract/`` share this module to guarantee:
1. Validated atomic PDF/ZIP downloads with realistic browser User-Agent and soft-WAF rejection.
2. Deterministic layout-preserving text extraction via ``pdftotext -layout`` and QA page
   rendering via ``pdftoppm -png``.
3. Verified 2020/2022 Census county/LEA FIPS resolution across FL (67), NJ (21), NM (33),
   MD (24 including Baltimore City 24510), AL (67), and TN (95).
4. Two mandatory hard reconciliation gates before emitting any Parquet:
   - Universe completeness gate (expected county/LEA coverage; explicit documented gaps only).
   - Numeric / row-sum reconciliation gate (county sums vs. reported statewide/subtotals).
5. Canonical emission of ZSTD-3 Parquet + enriched ``.sha256.json`` receipt + ``.odcs.json``
   contract, immediately self-verified through :func:`companions.pdf_ingest.load_pdf_dataset`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import Any, Literal
import unicodedata

import httpx
from loguru import logger
import pandas as pd

from companions.common import (
    assert_entity_grain_pii_clean,
    receipt_path_for,
    write_parquet_with_receipt,
)
from companions.odcs import build_odcs_contract_from_parquet, write_odcs_contract
from companions.pdf_ingest import (
    DATASET_SCHEMAS,
    DATASET_SPECS,
    load_pdf_dataset,
    odcs_path_for,
    pdf_extract_paths,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256, write_text_atomic

PDF_USER_AGENT: str = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_PDF_MAGIC: bytes = b"%PDF-"
_ZIP_MAGIC: bytes = b"PK\x03\x04"
_WAF_HTML_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"access denied",
    b"just a moment...",
)
_ZIP5_RE = re.compile(r"\b(\d{5})(?:-\d{4})?\b")
_WS_RE = re.compile(r"\s+")
_COUNTY_SUFFIX_RE = re.compile(r"\s+COUNTY\s*$", re.IGNORECASE)
_PAGE_COUNT_RE = re.compile(r"^Pages:\s*(\d+)\s*$", re.MULTILINE)

AssetKind = Literal["pdf", "zip", "json", "html", "text"]

# ---------------------------------------------------------------------------
# Canonical Verified Census 2020/2022 County/LEA FIPS Registries (307 units)
# ---------------------------------------------------------------------------

FL_COUNTY_FIPS: dict[str, str] = {
    "Alachua": "12001",
    "Baker": "12003",
    "Bay": "12005",
    "Bradford": "12007",
    "Brevard": "12009",
    "Broward": "12011",
    "Calhoun": "12013",
    "Charlotte": "12015",
    "Citrus": "12017",
    "Clay": "12019",
    "Collier": "12021",
    "Columbia": "12023",
    "DeSoto": "12027",
    "Dixie": "12029",
    "Duval": "12031",
    "Escambia": "12033",
    "Flagler": "12035",
    "Franklin": "12037",
    "Gadsden": "12039",
    "Gilchrist": "12041",
    "Glades": "12043",
    "Gulf": "12045",
    "Hamilton": "12047",
    "Hardee": "12049",
    "Hendry": "12051",
    "Hernando": "12053",
    "Highlands": "12055",
    "Hillsborough": "12057",
    "Holmes": "12059",
    "Indian River": "12061",
    "Jackson": "12063",
    "Jefferson": "12065",
    "Lafayette": "12067",
    "Lake": "12069",
    "Lee": "12071",
    "Leon": "12073",
    "Levy": "12075",
    "Liberty": "12077",
    "Madison": "12079",
    "Manatee": "12081",
    "Marion": "12083",
    "Martin": "12085",
    "Miami-Dade": "12086",
    "Monroe": "12087",
    "Nassau": "12089",
    "Okaloosa": "12091",
    "Okeechobee": "12093",
    "Orange": "12095",
    "Osceola": "12097",
    "Palm Beach": "12099",
    "Pasco": "12101",
    "Pinellas": "12103",
    "Polk": "12105",
    "Putnam": "12107",
    "St. Johns": "12109",
    "St. Lucie": "12111",
    "Santa Rosa": "12113",
    "Sarasota": "12115",
    "Seminole": "12117",
    "Sumter": "12119",
    "Suwannee": "12121",
    "Taylor": "12123",
    "Union": "12125",
    "Volusia": "12127",
    "Wakulla": "12129",
    "Walton": "12131",
    "Washington": "12133",
}

FL_CODE_TO_FIPS: dict[str, str] = {
    "ALA": "12001",
    "BAK": "12003",
    "BAY": "12005",
    "BRA": "12007",
    "BRE": "12009",
    "BRO": "12011",
    "CAL": "12013",
    "CHA": "12015",
    "CIT": "12017",
    "CLA": "12019",
    "CLL": "12021",
    "CLM": "12023",
    "DES": "12027",
    "DIX": "12029",
    "DUV": "12031",
    "ESC": "12033",
    "FLA": "12035",
    "FRA": "12037",
    "GAD": "12039",
    "GIL": "12041",
    "GLA": "12043",
    "GUL": "12045",
    "HAM": "12047",
    "HAR": "12049",
    "HEN": "12051",
    "HER": "12053",
    "HIG": "12055",
    "HIL": "12057",
    "HOL": "12059",
    "IND": "12061",
    "JAC": "12063",
    "JEF": "12065",
    "LAF": "12067",
    "LAK": "12069",
    "LEE": "12071",
    "LEO": "12073",
    "LEV": "12075",
    "LIB": "12077",
    "MAD": "12079",
    "MAN": "12081",
    "MRN": "12083",
    "MRT": "12085",
    "DAD": "12086",
    "MON": "12087",
    "NAS": "12089",
    "OKA": "12091",
    "OKE": "12093",
    "ORA": "12095",
    "OSC": "12097",
    "PAL": "12099",
    "PAS": "12101",
    "PIN": "12103",
    "POL": "12105",
    "PUT": "12107",
    "STJ": "12109",
    "STL": "12111",
    "SAN": "12113",
    "SAR": "12115",
    "SEM": "12117",
    "SUM": "12119",
    "SUW": "12121",
    "TAY": "12123",
    "UNI": "12125",
    "VOL": "12127",
    "WAK": "12129",
    "WAL": "12131",
    "WAS": "12133",
}

NJ_COUNTY_FIPS: dict[str, str] = {
    "Atlantic": "34001",
    "Bergen": "34003",
    "Burlington": "34005",
    "Camden": "34007",
    "Cape May": "34009",
    "Cumberland": "34011",
    "Essex": "34013",
    "Gloucester": "34015",
    "Hudson": "34017",
    "Hunterdon": "34019",
    "Mercer": "34021",
    "Middlesex": "34023",
    "Monmouth": "34025",
    "Morris": "34027",
    "Ocean": "34029",
    "Passaic": "34031",
    "Salem": "34033",
    "Somerset": "34035",
    "Sussex": "34037",
    "Union": "34039",
    "Warren": "34041",
}

NM_COUNTY_FIPS: dict[str, str] = {
    "Bernalillo": "35001",
    "Catron": "35003",
    "Chaves": "35005",
    "Cibola": "35006",
    "Colfax": "35007",
    "Curry": "35009",
    "De Baca": "35011",
    "Doña Ana": "35013",
    "Eddy": "35015",
    "Grant": "35017",
    "Guadalupe": "35019",
    "Harding": "35021",
    "Hidalgo": "35023",
    "Lea": "35025",
    "Lincoln": "35027",
    "Los Alamos": "35028",
    "Luna": "35029",
    "McKinley": "35031",
    "Mora": "35033",
    "Otero": "35035",
    "Quay": "35037",
    "Rio Arriba": "35039",
    "Roosevelt": "35041",
    "Sandoval": "35043",
    "San Juan": "35045",
    "San Miguel": "35047",
    "Santa Fe": "35049",
    "Sierra": "35051",
    "Socorro": "35053",
    "Taos": "35055",
    "Torrance": "35057",
    "Union": "35059",
    "Valencia": "35061",
}

MD_LEA_FIPS: dict[str, str] = {
    "Allegany": "24001",
    "Anne Arundel": "24003",
    "Baltimore County": "24005",
    "Calvert": "24009",
    "Caroline": "24011",
    "Carroll": "24013",
    "Cecil": "24015",
    "Charles": "24017",
    "Dorchester": "24019",
    "Frederick": "24021",
    "Garrett": "24023",
    "Harford": "24025",
    "Howard": "24027",
    "Kent": "24029",
    "Montgomery": "24031",
    "Prince George's": "24033",
    "Queen Anne's": "24035",
    "St. Mary's": "24037",
    "Somerset": "24039",
    "Talbot": "24041",
    "Washington": "24043",
    "Wicomico": "24045",
    "Worcester": "24047",
    "Baltimore City": "24510",
}

AL_COUNTY_FIPS: dict[str, str] = {
    "Autauga": "01001",
    "Baldwin": "01003",
    "Barbour": "01005",
    "Bibb": "01007",
    "Blount": "01009",
    "Bullock": "01011",
    "Butler": "01013",
    "Calhoun": "01015",
    "Chambers": "01017",
    "Cherokee": "01019",
    "Chilton": "01021",
    "Choctaw": "01023",
    "Clarke": "01025",
    "Clay": "01027",
    "Cleburne": "01029",
    "Coffee": "01031",
    "Colbert": "01033",
    "Conecuh": "01035",
    "Coosa": "01037",
    "Covington": "01039",
    "Crenshaw": "01041",
    "Cullman": "01043",
    "Dale": "01045",
    "Dallas": "01047",
    "DeKalb": "01049",
    "Elmore": "01051",
    "Escambia": "01053",
    "Etowah": "01055",
    "Fayette": "01057",
    "Franklin": "01059",
    "Geneva": "01061",
    "Greene": "01063",
    "Hale": "01065",
    "Henry": "01067",
    "Houston": "01069",
    "Jackson": "01071",
    "Jefferson": "01073",
    "Lamar": "01075",
    "Lauderdale": "01077",
    "Lawrence": "01079",
    "Lee": "01081",
    "Limestone": "01083",
    "Lowndes": "01085",
    "Macon": "01087",
    "Madison": "01089",
    "Marengo": "01091",
    "Marion": "01093",
    "Marshall": "01095",
    "Mobile": "01097",
    "Monroe": "01099",
    "Montgomery": "01101",
    "Morgan": "01103",
    "Perry": "01105",
    "Pickens": "01107",
    "Pike": "01109",
    "Randolph": "01111",
    "Russell": "01113",
    "St. Clair": "01115",
    "Shelby": "01117",
    "Sumter": "01119",
    "Talladega": "01121",
    "Tallapoosa": "01123",
    "Tuscaloosa": "01125",
    "Walker": "01127",
    "Washington": "01129",
    "Wilcox": "01131",
    "Winston": "01133",
}

TN_COUNTY_FIPS: dict[str, str] = {
    "Anderson": "47001",
    "Bedford": "47003",
    "Benton": "47005",
    "Bledsoe": "47007",
    "Blount": "47009",
    "Bradley": "47011",
    "Campbell": "47013",
    "Cannon": "47015",
    "Carroll": "47017",
    "Carter": "47019",
    "Cheatham": "47021",
    "Chester": "47023",
    "Claiborne": "47025",
    "Clay": "47027",
    "Cocke": "47029",
    "Coffee": "47031",
    "Crockett": "47033",
    "Cumberland": "47035",
    "Davidson": "47037",
    "Decatur": "47039",
    "DeKalb": "47041",
    "Dickson": "47043",
    "Dyer": "47045",
    "Fayette": "47047",
    "Fentress": "47049",
    "Franklin": "47051",
    "Gibson": "47053",
    "Giles": "47055",
    "Grainger": "47057",
    "Greene": "47059",
    "Grundy": "47061",
    "Hamblen": "47063",
    "Hamilton": "47065",
    "Hancock": "47067",
    "Hardeman": "47069",
    "Hardin": "47071",
    "Hawkins": "47073",
    "Haywood": "47075",
    "Henderson": "47077",
    "Henry": "47079",
    "Hickman": "47081",
    "Houston": "47083",
    "Humphreys": "47085",
    "Jackson": "47087",
    "Jefferson": "47089",
    "Johnson": "47091",
    "Knox": "47093",
    "Lake": "47095",
    "Lauderdale": "47097",
    "Lawrence": "47099",
    "Lewis": "47101",
    "Lincoln": "47103",
    "Loudon": "47105",
    "McMinn": "47107",
    "McNairy": "47109",
    "Macon": "47111",
    "Madison": "47113",
    "Marion": "47115",
    "Marshall": "47117",
    "Maury": "47119",
    "Meigs": "47121",
    "Monroe": "47123",
    "Montgomery": "47125",
    "Moore": "47127",
    "Morgan": "47129",
    "Obion": "47131",
    "Overton": "47133",
    "Perry": "47135",
    "Pickett": "47137",
    "Polk": "47139",
    "Putnam": "47141",
    "Rhea": "47143",
    "Roane": "47145",
    "Robertson": "47147",
    "Rutherford": "47149",
    "Scott": "47151",
    "Sequatchie": "47153",
    "Sevier": "47155",
    "Shelby": "47157",
    "Smith": "47159",
    "Stewart": "47161",
    "Sullivan": "47163",
    "Sumner": "47165",
    "Tipton": "47167",
    "Trousdale": "47169",
    "Unicoi": "47171",
    "Union": "47173",
    "Van Buren": "47175",
    "Warren": "47177",
    "Washington": "47179",
    "Wayne": "47181",
    "Weakley": "47183",
    "White": "47185",
    "Williamson": "47187",
    "Wilson": "47189",
}

STATE_COUNTY_MAPS: dict[str, dict[str, str]] = {
    "FL": FL_COUNTY_FIPS,
    "NJ": NJ_COUNTY_FIPS,
    "NM": NM_COUNTY_FIPS,
    "MD": MD_LEA_FIPS,
    "AL": AL_COUNTY_FIPS,
    "TN": TN_COUNTY_FIPS,
}

STATE_EXPECTED_FIPS: dict[str, frozenset[str]] = {
    st: frozenset(cmap.values()) for st, cmap in STATE_COUNTY_MAPS.items()
}

STATE_FIPS_TO_NAME: dict[str, dict[str, str]] = {
    st: {fips: name for name, fips in cmap.items()} for st, cmap in STATE_COUNTY_MAPS.items()
}


def _norm_key(raw: str) -> str:
    """Fold Unicode accents, punctuation, underscores, and extra spaces to uppercase ASCII key."""
    decomposed = unicodedata.normalize("NFKD", str(raw))
    ascii_str = decomposed.encode("ascii", "ignore").decode("ascii")
    text = ascii_str.upper().replace("_", " ").replace("-", " ")
    text = re.sub(r"[.'`’*]", "", text)
    text = _WS_RE.sub(" ", text).strip()
    return text


_STATE_NORMALIZED_LOOKUP: dict[str, dict[str, tuple[str, str]]] = {}
for _st, _cmap in STATE_COUNTY_MAPS.items():
    _tbl: dict[str, tuple[str, str]] = {}
    for _cname, _fips in _cmap.items():
        _k = _norm_key(_cname)
        _tbl[_k] = (_fips, _cname)
        _tbl[_k.replace(" ", "")] = (_fips, _cname)
        if _k.endswith(" COUNTY"):
            _stem = _k[: -len(" COUNTY")].strip()
            if _st != "MD" or _stem != "BALTIMORE":
                _tbl[_stem] = (_fips, _cname)
    _STATE_NORMALIZED_LOOKUP[_st] = _tbl

# Explicit aliases & documented upstream PDF spelling variations
_EXTRA_ALIASES: dict[str, dict[str, str]] = {
    "FL": {
        "DADE": "12086",
        "MIAMI DADE": "12086",
        "DE SOTO": "12027",
        "SAINT JOHNS": "12109",
        "SAINT LUCIE": "12111",
    },
    "NJ": {
        "CAPEMAY": "34009",
    },
    "NM": {
        "DONA ANA": "35013",
        "DEBACA": "35011",
        "LOSALAMOS": "35028",
        "RIOARRIBA": "35039",
        "SANJUAN": "35045",
        "SANMIGUEL": "35047",
        "SANTAFE": "35049",
    },
    "MD": {
        "BALTIMORE CO": "24005",
        "BALTIMORE COUNTY": "24005",
        "BALTIMORE CITY": "24510",
        "PRINCE GEORGES": "24033",
        "PRINCE GEORGES COUNTY": "24033",
        "QUEEN ANNES": "24035",
        "QUEEN ANNES COUNTY": "24035",
        "ST MARYS": "24037",
        "SAINT MARYS": "24037",
        "ST MARYS COUNTY": "24037",
    },
    "AL": {
        "ST CLAIR": "01115",
        "SAINT CLAIR": "01115",
        "DE KALB": "01049",
        "TUCSALOOSA": "01125",  # Documented upstream typo in AL 2026G Ballots Cast PDF
    },
    "TN": {
        "PUTNUM": "47141",  # Documented upstream typo in 1997 TN PDF
        "CUMBERLAN": "47035",  # Documented 9-char Crystal Reports truncations in TN PDFs
        "LAUDERDAL": "47097",
        "MONTGOMER": "47125",
        "RUTHERFOR": "47149",
        "SEQUATCHI": "47153",
        "WASHINGTO": "47179",
        "WILLIAMSO": "47187",
        "DE KALB": "47041",
        "MC MINN": "47107",
        "MC NAIRY": "47109",
        "VANBUREN": "47175",
    },
}

for _st, _aliases in _EXTRA_ALIASES.items():
    for _alias, _fips in _aliases.items():
        _cname = STATE_FIPS_TO_NAME[_st][_fips]
        _STATE_NORMALIZED_LOOKUP[_st][_norm_key(_alias)] = (_fips, _cname)
        _STATE_NORMALIZED_LOOKUP[_st][_norm_key(_alias).replace(" ", "")] = (_fips, _cname)


def resolve_state_county_fips(state_abbr: str, raw_name: str) -> tuple[str, str] | None:
    """Resolve `(county_fips_2022, canonical_name)` for one state county/LEA string."""
    st = str(state_abbr).strip().upper()
    if st not in _STATE_NORMALIZED_LOOKUP:
        raise ValueError(f"Unsupported PDF extractor state {state_abbr!r}.")
    key = _norm_key(raw_name)
    if not key:
        return None
    tbl = _STATE_NORMALIZED_LOOKUP[st]
    if key in tbl:
        return tbl[key]
    stripped = _COUNTY_SUFFIX_RE.sub("", key).strip()
    if st != "MD" or stripped != "BALTIMORE":
        if stripped in tbl:
            return tbl[stripped]
        compact = stripped.replace(" ", "")
        if compact in tbl:
            return tbl[compact]
    return None


# ---------------------------------------------------------------------------
# Poppler Subprocess Wrappers
# ---------------------------------------------------------------------------


def find_poppler_tool(tool_name: str) -> str:
    """Locate a Poppler binary (`pdftotext`, `pdfinfo`, `pdftoppm`) without user-specific paths."""
    found = shutil.which(tool_name)
    if found:
        return found
    for prefix in ("/opt/homebrew/bin", "/usr/local/bin", "/usr/bin"):
        cand = Path(prefix) / tool_name
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    raise FileNotFoundError(
        f"Required Poppler binary {tool_name!r} not found on PATH or standard system paths."
    )


def assert_valid_pdf_bytes(path: Path) -> None:
    """Verify `path` is a non-empty file starting with `%PDF-` magic bytes."""
    target = Path(path)
    if not target.is_file() or target.stat().st_size == 0:
        raise ValueError(f"Missing or empty PDF file: {target}")
    with target.open("rb") as fh:
        head = fh.read(512)
    if _PDF_MAGIC not in head[:32]:
        raise ValueError(f"Invalid PDF magic header for {target}: got {head[:32]!r}.")


def extract_pdf_layout_text(
    pdf_path: Path,
    *,
    first_page: int | None = None,
    last_page: int | None = None,
) -> tuple[str, str]:
    """Extract layout-preserving text via `pdftotext -layout` and return `(text, tool_id)`."""
    target = Path(pdf_path)
    assert_valid_pdf_bytes(target)
    exe = find_poppler_tool("pdftotext")
    cmd: list[str] = [exe, "-layout"]
    if first_page is not None:
        cmd.extend(["-f", str(int(first_page))])
    if last_page is not None:
        cmd.extend(["-l", str(int(last_page))])
    cmd.extend([str(target), "-"])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return proc.stdout, "pdftotext -layout (poppler)"


def get_pdf_page_count(pdf_path: Path) -> int:
    """Return total PDF page count via `pdfinfo`."""
    target = Path(pdf_path)
    assert_valid_pdf_bytes(target)
    exe = find_poppler_tool("pdfinfo")
    proc = subprocess.run([exe, str(target)], capture_output=True, text=True, check=True)
    match = _PAGE_COUNT_RE.search(proc.stdout)
    if match is None:
        raise ValueError(f"Unable to parse page count from pdfinfo output for {target}.")
    return int(match.group(1))


def render_visual_qa_pages(
    pdf_path: Path,
    qa_dir: Path,
    *,
    prefix: str,
    pages: Sequence[int] = (1,),
    dpi: int = 150,
    relative_to: Path | None = None,
) -> list[str]:
    """Render selected PDF pages to PNGs via `pdftoppm` and return clean relative QA paths."""
    target = Path(pdf_path)
    assert_valid_pdf_bytes(target)
    total_pages = get_pdf_page_count(target)
    exe = find_poppler_tool("pdftoppm")
    out_dir = Path(qa_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    rendered: list[str] = []
    for page_no in pages:
        pnum = int(page_no)
        if pnum < 1 or pnum > total_pages:
            continue
        out_prefix = out_dir / f"{prefix}_p{pnum}"
        subprocess.run(
            [
                exe,
                "-png",
                "-r",
                str(int(dpi)),
                "-f",
                str(pnum),
                "-l",
                str(pnum),
                "-singlefile",
                str(target),
                str(out_prefix),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        png_path = Path(f"{out_prefix}.png")
        if png_path.is_file():
            apply_default_file_mode(png_path)
            if relative_to is not None:
                try:
                    rendered.append(
                        png_path.resolve().relative_to(Path(relative_to).resolve()).as_posix()
                    )
                except ValueError:
                    rendered.append(png_path.name)
            else:
                rendered.append(png_path.name)
    return rendered


# ---------------------------------------------------------------------------
# Atomic Zero-WAF Download Helpers
# ---------------------------------------------------------------------------


def _validate_asset_bytes(path: Path, expected_kind: AssetKind) -> None:
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"Empty 0-byte download at {path}.")
    with path.open("rb") as fh:
        head = fh.read(512)
    head_low = head.lstrip().lower()
    if expected_kind == "pdf":
        if _PDF_MAGIC not in head[:32]:
            raise ValueError(f"Expected %PDF- header for {path}, got {head[:32]!r}.")
        return
    if expected_kind == "zip":
        if not head.startswith(_ZIP_MAGIC):
            raise ValueError(f"Expected ZIP magic PK\\x03\\x04 for {path}, got {head[:24]!r}.")
        return
    if expected_kind == "json":
        if any(m in head_low for m in _WAF_HTML_MARKERS):
            raise ValueError(f"Rejected soft-200 WAF/HTML response expecting JSON at {path}.")
        if not (head_low.startswith(b"{") or head_low.startswith(b"[")):
            raise ValueError(f"Expected JSON object/array for {path}, got {head[:32]!r}.")


def build_pdf_http_client(
    *,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 90.0,
    offline: bool = False,
) -> httpx.Client:
    """Create an `httpx.Client` configured with a realistic browser User-Agent."""
    eff_transport = blocked_network_transport() if offline else transport
    return httpx.Client(
        headers={"User-Agent": PDF_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    )


def download_pdf_asset(
    url: str,
    dest: Path,
    *,
    expected_kind: AssetKind = "pdf",
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 90.0,
) -> tuple[Path, str]:
    """Download and cache a raw PDF/ZIP/JSON asset atomically with magic-header validation."""
    target = Path(dest)
    if target.is_file() and target.stat().st_size > 0:
        _validate_asset_bytes(target, expected_kind)
        return target, file_sha256(target)
    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached raw asset {target} ({url})."
        )
    target.parent.mkdir(parents=True, exist_ok=True)
    own_client = client is None
    active_client = (
        build_pdf_http_client(transport=transport, timeout=timeout, offline=offline)
        if own_client
        else client
    )
    assert active_client is not None
    tmp_path: Path | None = None
    try:
        logger.info(f"Downloading {url} -> {target}")
        with active_client.stream("GET", url, timeout=timeout) as resp:
            resp.raise_for_status()
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_fh:
                tmp_path = Path(tmp_fh.name)
                for chunk in resp.iter_bytes():
                    tmp_fh.write(chunk)
        assert tmp_path is not None
        _validate_asset_bytes(tmp_path, expected_kind)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, file_sha256(target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    finally:
        if own_client:
            active_client.close()


# ---------------------------------------------------------------------------
# Parsing & Hard Reconciliation Gates
# ---------------------------------------------------------------------------


def parse_int_token(raw: str | None) -> int | None:
    """Parse an integer token with optional commas/spaces; return None for blank/dash."""
    if raw is None:
        return None
    text = str(raw).strip().replace(",", "")
    if not text or text in {"-", "--", "N/A", "NA", "*"}:
        return None
    return int(text)


def parse_float_pct(raw: str | None) -> float | None:
    """Parse a percentage string like '43.96 %' or '61.33%' into a float."""
    if raw is None:
        return None
    text = str(raw).strip().replace("%", "").replace(",", "").strip()
    if not text or text in {"-", "--", "N/A", "NA"}:
        return None
    return float(text)


def parse_us_address_components(
    raw_address: str | None,
    *,
    default_state: str | None = None,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Split a US facility address into `(street, city, state, zip5)` best-effort cleanly."""
    if not raw_address:
        return None, None, default_state, None
    clean = _WS_RE.sub(" ", str(raw_address)).strip(" ,")
    if not clean:
        return None, None, default_state, None

    zip_match = _ZIP5_RE.search(clean)
    zip5 = zip_match.group(1) if zip_match else None

    state_pattern = r"\b(FL|Florida|MD|Maryland|NJ|NM|AL|TN)\b"
    # Typical format: "123 Main St, City, FL 32601" or "123 Main St City FL 32601"
    m_comma = re.match(
        r"^(?P<street>.+?),\s*(?P<city>[A-Za-z0-9 .'\-/]+?)(?:,\s*|\s+)"
        r"(?P<st>FL|Florida|MD|Maryland|NJ|NM|AL|TN)\b(?:\s+(?P<zip>\d{5})(?:-\d{4})?)?.*$",
        clean,
        re.IGNORECASE,
    )
    if m_comma:
        street = m_comma.group("street").strip(" ,")
        city = m_comma.group("city").strip(" ,")
        st_tok = m_comma.group("st").upper()
        st = {"FLORIDA": "FL", "MARYLAND": "MD"}.get(st_tok, st_tok)
        z = m_comma.group("zip") or zip5
        return street or None, city or None, st, z

    # Fallback without comma before city: strip trailing state + zip
    m_tail = re.search(
        rf"(?:,\s*|\s+){state_pattern}(?:\s+(\d{{5}})(?:-\d{{4}})?)?$",
        clean,
        re.IGNORECASE,
    )
    if m_tail:
        st_tok = m_tail.group(1).upper()
        st = {"FLORIDA": "FL", "MARYLAND": "MD"}.get(st_tok, st_tok)
        z = m_tail.group(2) or zip5
        head = clean[: m_tail.start()].strip(" ,")
        if "," in head:
            street_part, city_part = head.rsplit(",", 1)
            return street_part.strip(" ,") or None, city_part.strip(" ,") or None, st, z
        return head or None, None, st, z

    return clean, None, default_state, zip5


@dataclass(frozen=True)
class UniverseCheckResult:
    """Audit outcome of Hard Gate 1: expected county/LEA universe completeness."""

    label: str
    expected_count: int
    observed_count: int
    missing_fips: list[str]
    unexpected_fips: list[str]
    allow_documented_gaps: bool
    passed: bool


def assert_universe_completeness(
    observed_fips: Iterable[str],
    expected_fips: frozenset[str],
    *,
    label: str,
    allow_documented_gaps: bool = False,
) -> UniverseCheckResult:
    """Enforce Hard Gate 1 (county/LEA universe completeness); fail closed on silent drops."""
    obs = {str(f).strip().zfill(5) for f in observed_fips if f is not None and str(f).strip()}
    missing = sorted(expected_fips - obs)
    unexpected = sorted(obs - expected_fips)
    if unexpected:
        raise ValueError(
            f"Universe completeness gate FAILED for {label}: unexpected FIPS {unexpected[:10]}."
        )
    if missing and not allow_documented_gaps:
        raise ValueError(
            f"Universe completeness gate FAILED for {label}: "
            f"{len(obs)}/{len(expected_fips)} counties present; missing FIPS {missing[:15]}."
        )
    if missing and allow_documented_gaps:
        logger.warning(
            f"Universe gate documented gap for {label}: {len(obs)}/{len(expected_fips)} units "
            f"present (explicitly logged missing={len(missing)})."
        )
    return UniverseCheckResult(
        label=label,
        expected_count=len(expected_fips),
        observed_count=len(obs),
        missing_fips=missing,
        unexpected_fips=unexpected,
        allow_documented_gaps=allow_documented_gaps,
        passed=True,
    )


@dataclass(frozen=True)
class NumericReconciliationCheck:
    """One deterministic numeric or structural reconciliation assertion."""

    name: str
    computed: int
    reported: int
    tolerance: int = 1

    @property
    def diff(self) -> int:
        return int(self.computed) - int(self.reported)

    @property
    def passed(self) -> bool:
        return abs(self.diff) <= int(self.tolerance)


def assert_numeric_reconciliation(
    checks: Sequence[NumericReconciliationCheck],
    *,
    context: str,
) -> list[dict[str, Any]]:
    """Enforce Hard Gate 2 (row-sum / subtotal numeric reconciliation); fail closed on drift."""
    if not checks:
        raise ValueError(f"Numeric reconciliation gate FAILED for {context}: zero checks recorded.")
    failures: list[str] = []
    serialized: list[dict[str, Any]] = []
    for chk in checks:
        ok = chk.passed
        serialized.append(
            {
                "name": chk.name,
                "computed": int(chk.computed),
                "reported": int(chk.reported),
                "diff": int(chk.diff),
                "tolerance": int(chk.tolerance),
                "passed": ok,
            }
        )
        if not ok:
            failures.append(
                f"{chk.name}: computed={chk.computed:,} vs reported={chk.reported:,} "
                f"(diff={chk.diff:+d}, tol={chk.tolerance})"
            )
    if failures:
        raise ValueError(
            f"Numeric reconciliation gate FAILED for {context} ({len(failures)} violation(s)):\n- "
            + "\n- ".join(failures[:20])
        )
    return serialized


# ---------------------------------------------------------------------------
# Artifact Emission + Receipt Enrichment + Self-Verification
# ---------------------------------------------------------------------------


def emit_pdf_extract_artifact(
    df: pd.DataFrame,
    *,
    dataset_key: str,
    data_dir: Path | None,
    source_urls: Sequence[str],
    raw_pdf_sha256: str | Mapping[str, str],
    extractor_tool: str,
    universe_results: Sequence[UniverseCheckResult],
    reconciliation_results: Sequence[Mapping[str, Any]],
    visual_qa_pages: Sequence[str] = (),
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path, Path]:
    """Write Arrow-typed Parquet, enriched `.sha256.json`, and `.odcs.json`, then self-verify."""
    if dataset_key not in DATASET_SPECS:
        raise KeyError(f"Unknown PDF dataset_key: {dataset_key!r}")
    spec = DATASET_SPECS[dataset_key]
    schema = DATASET_SCHEMAS[dataset_key]

    if not universe_results or not all(u.passed for u in universe_results):
        raise ValueError(f"Cannot emit {dataset_key}: universe completeness gate did not pass.")
    if not reconciliation_results or not all(bool(r.get("passed")) for r in reconciliation_results):
        raise ValueError(f"Cannot emit {dataset_key}: numeric reconciliation gate did not pass.")

    typed_df = apply_arrow_schema(df, schema)
    assert_entity_grain_pii_clean(
        typed_df,
        entity_grain=spec.entity_grain,
        context=f"emit_pdf_extract_artifact({dataset_key})",
    )

    paths = pdf_extract_paths(data_dir)
    out_pq = paths.external_dir / (spec.physical_name or f"{spec.table_name}.parquet")
    qa_list = [str(p) for p in visual_qa_pages]
    meta_payload: dict[str, Any] = {
        "raw_pdf_sha256": (
            dict(raw_pdf_sha256) if isinstance(raw_pdf_sha256, Mapping) else str(raw_pdf_sha256)
        ),
        "extractor_tool": str(extractor_tool),
        "reconciliation_passed": True,
        "visual_qa_pages": qa_list,
        "universe_coverage": [asdict(u) for u in universe_results],
        "reconciliation_checks_count": len(reconciliation_results),
        "reconciliation_checks_sample": list(reconciliation_results[:25]),
    }
    if extra_meta:
        meta_payload.update(dict(extra_meta))

    pq_path, rec_path = write_parquet_with_receipt(
        typed_df,
        out_pq,
        source_urls=list(dict.fromkeys(str(u) for u in source_urls)),
        entity_grain=spec.entity_grain,
        tier="C",
        raw_sha256=raw_pdf_sha256,
        extra_meta=meta_payload,
    )

    # Promote mandatory PDF provenance keys to top-level of .sha256.json while keeping full schema.
    receipt = json.loads(rec_path.read_text(encoding="utf-8"))
    receipt["raw_pdf_sha256"] = meta_payload["raw_pdf_sha256"]
    receipt["extractor_tool"] = meta_payload["extractor_tool"]
    receipt["reconciliation_passed"] = True
    receipt["visual_qa_pages"] = qa_list
    write_text_atomic(
        json.dumps(receipt, indent=2, sort_keys=True) + "\n", receipt_path_for(pq_path)
    )

    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, spec),
        odcs_path_for(pq_path),
    )

    # Immediate fail-closed roundtrip verification through the pure 8-dep reader!
    load_pdf_dataset(dataset_key, data_dir=data_dir, offline=True, verify_odcs=True)
    return pq_path, rec_path, odcs_path
