"""Tier A connector for post-2020 IRS 990 election grants and Dataverse finance panels.

Combines two zero-key election finance and administration evidence pillars using ONLY Python
stdlib and the 8 pinned runtime dependencies:

1. **Post-2020 Philanthropic Election Grants (IRS Form 990 / 990-PF TEOS + ProPublica API v2)**
   - Targets four major election-administration funders across FY 2021-2025:
     * Center for Tech and Civic Life (CTCL, EIN ``472158694``)
     * Center for Election Innovation and Research (CEIR, EIN ``813815137``)
     * Democracy Fund (EIN ``383926408``, Form 990-PF)
     * Verified Voting Foundation (EIN ``200765743``)
   - Pulls ProPublica Nonprofit Explorer API v2 summary financials, streams official IRS
     ``index_{2022..2026}.csv`` manifests from ``apps.irs.gov`` to resolve every ``OBJECT_ID``
     and ``XML_BATCH_ID``, records explicit ``batch_unavailable_irs_404`` ledger status when
     an ``apps.irs.gov`` TEOS ZIP batch returns HTTP 404/302-404, and resolves the exact
     matching IRS ``{OBJECT_ID}_public.xml`` either from the IRS TEOS ZIP (stream-and-shred
     guarded by ``>= 21.5 GiB`` free disk) or from the public GivingTuesday IRS 990 Open Data
     Lake mirror (verified on internal ``<Filer><EIN>`` match).
   - Parses every organizational/governmental grantee row from **Schedule I
     (``RecipientTable``)** and **Form 990-PF Part XV (``GrantOrContributionPdDurYrGrp``)**,
     stripping street addresses and omitting any individual-person grantee rows for strict PII
     cleanliness, and attaches ``county_fips_2022`` where uniquely mappable via HUD USPS
     ZIP-county crosswalk (``res_ratio >= 0.90``) or exact county government name.

2. **Three Open Academic Election Finance & Administration Dataverse Panels**
   - ``dataverse_pope_mohr_nc_spending.parquet`` (``doi:10.7910/DVN/8KNF3I``, Pope/Kropf/
     Shepherd/Mohr 2019 AJPS Strategic Spending, NC counties 1994-2014).
   - ``dataverse_hill_ca_election_finance.parquet`` (``doi:10.7910/DVN/ITG1TE``, Hill 2012
     CA pre-2017 county election operating/capital finance, 1992-2003).
   - ``dataverse_ritter_tolbert_cea_index.parquet`` (``doi:10.7910/DVN/FLWCVT``, Ritter/
     Tolbert 2024 County Election Administration Index, 2016-2020).
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
import csv
from dataclasses import dataclass
from hashlib import sha256
import io
from pathlib import Path
import re
import tempfile
import time
from typing import Any
import xml.etree.ElementTree as ET
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
import python_calamine

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.finance.ca_sco import CA_COUNTY_NAME_TO_FIPS
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport, build_http_client
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "finance_irs_990_grants"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/irs_990_grants"

MIN_FREE_DISK_GIB_W7C: float = 21.5
MAX_IRS_ZIP_SCRATCH_BYTES: int = 250 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS: float = 120.0
DEFAULT_DATAVERSE_SLEEP: float = 1.5

PROPUBLICA_ORG_URL_TEMPLATE: str = (
    "https://projects.propublica.org/nonprofits/api/v2/organizations/{ein}.json"
)
IRS_INDEX_URL_TEMPLATE: str = "https://apps.irs.gov/pub/epostcard/990/xml/{year}/index_{year}.csv"
IRS_TEOS_ZIP_URL_TEMPLATE: str = "https://apps.irs.gov/pub/epostcard/990/xml/{year}/{batch_id}.zip"
GT990_XML_URL_TEMPLATE: str = (
    "https://gt990datalake-rawdata.s3.amazonaws.com/EfileData/XmlFiles/{object_id}_public.xml"
)
DEFAULT_IRS_INDEX_YEARS: tuple[int, ...] = (2022, 2023, 2024, 2025, 2026)

TARGET_FUNDER_EINS: dict[str, str] = {
    "472158694": "Center for Tech and Civic Life",
    "813815137": "Center for Election Innovation and Research",
    "383926408": "Democracy Fund",
    "200765743": "Verified Voting Foundation",
}

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
POPE_MOHR_DOI: str = "doi:10.7910/DVN/8KNF3I"
POPE_MOHR_FILE_ID: int = 3242641
HILL_CA_DOI: str = "doi:10.7910/DVN/ITG1TE"
HILL_CA_FILE_ID: int = 2414337
RITTER_TOLBERT_DOI: str = "doi:10.7910/DVN/FLWCVT"
RITTER_TOLBERT_FILE_ID: int = 10214610

_CT_LEGACY_COUNTY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
_HISTORICAL_RENAME_2020_TO_2022: dict[str, str] = {
    "51515": "51019",
    "46113": "46102",
    "02270": "02158",
}
_HISTORICAL_SPLIT_2020_ONLY: frozenset[str] = frozenset({"02261"})
# IL/MO independent municipal Boards of Election Commissioners (non-county EAVS codes).
_INDEPENDENT_CITY_BOEC_FIPS: frozenset[str] = frozenset(
    {"17030", "17066", "17140", "17222", "17283", "17650", "29380"}
)
# Maine EAVS statewide / unorganized UOCAVA pseudo-county codes.
_STATEWIDE_UOCAVA_FIPS: frozenset[str] = frozenset({"23000", "23099"})
_NON_DIM_COUNTY_2022_FIPS: frozenset[str] = (
    _CT_LEGACY_COUNTY_FIPS
    | _HISTORICAL_SPLIT_2020_ONLY
    | _INDEPENDENT_CITY_BOEC_FIPS
    | _STATEWIDE_UOCAVA_FIPS
    | frozenset(_HISTORICAL_RENAME_2020_TO_2022.keys())
)
_LITERAL_NULL_TOKENS: frozenset[str] = frozenset({"nan", "none", "<na>", "null", "nat"})
_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
_UTF8_BOM: bytes = b"\xef\xbb\xbf"
IRS990_NONPROFIT_IRC_RE = re.compile(
    r"501\s*\(\s*C\s*\)\s*\(\s*[3456]\s*\)|^PC$",
    re.IGNORECASE,
)
IRS990_WATCHDOG_NONPROFIT_NAME_RE = re.compile(
    r"\b(?:PROJECT ON GOVERNMENT OVERSIGHT|POGO|GOVERNMENT ACCOUNTABILITY PROJECT|"
    r"FUND FOR CONSTITUTIONAL GOVERNMENT|FUND FOR THE CITY OF NEW YORK|"
    r"ASSOCIATION OF THE BAR|CLERKS ASSOCIATION|INSTITUTE FOR RESPONSIVE GOVERNMENT)\b",
    re.IGNORECASE,
)
_GOV_GRANTEE_RE = re.compile(
    r"\b(?:COUNTY|CITY\s+OF|TOWN\s+OF|TOWNSHIP|VILLAGE\s+OF|BOROUGH|PARISH|"
    r"BOARD\s+OF\s+ELECTIONS|ELECTION\s+(?:COMMISSION|BOARD|OFFICE|DEPT|DEPARTMENT)|"
    r"REGISTRAR\s+OF\s+VOTERS|SECRETARY\s+OF\s+STATE|SUPERVISOR\s+OF\s+ELECTIONS|"
    r"COUNTY\s+CLERK|MUNICIPALITY|STATE\s+OF|COMMONWEALTH\s+OF|"
    r"(?:COUNTY|LOCAL|MUNICIPAL|CITY|TOWN|STATE)\s+GOVERNMENT)\b",
    re.IGNORECASE,
)
_COUNTY_SUFFIX_STRIP_RE = re.compile(
    r"\s+(?:COUNTY|PARISH|BOROUGH|CENSUS\s+AREA|MUNICIPALITY|CITY\s+AND\s+BOROUGH|"
    r"PLANNING\s+REGION)$",
    re.IGNORECASE,
)
_COUNTY_OF_NAME_RE = re.compile(
    r"\b(?:COUNTY|PARISH|BOROUGH)\s+OF\s+([A-Z][A-Z\.\-\'\s]{1,35}?)"
    r"(?:\s+(?:BOARD|ELECTIONS|CLERK|TREASURER|COMMISSION(?:ERS)?|REGISTRAR|VOTER|"
    r"FISCAL|AUDITOR|SUPERVISOR|GOVERNMENT)|,|$)",
    re.IGNORECASE,
)
_COUNTY_SUFFIX_NAME_RE = re.compile(
    r"\b([A-Z][A-Z\.\-\'\s]{1,35}?)\s+(?:COUNTY|PARISH|BOROUGH)\b",
    re.IGNORECASE,
)
# Deterministic known IRS Form 990 XML ZIP5 typo fixes scoped by (state_abbr, typo_zip5) ->
# (corrected_zip5, required_recipient_name_token, verified_county_fips_2022).
IRS990_KNOWN_ZIP5_TYPOS: dict[tuple[str, str], tuple[str, str, str]] = {
    ("WI", "05314"): ("53140", "KENOSHA", "55059"),
}
_WI_COUNTY_TAG_RE = re.compile(
    r"\s*-\s*(?:[A-Z\.\s]+COUNTY|MULTIPLE\s+COUNTIES)\s*$", re.IGNORECASE
)
_MUNI_OFFICE_SUFFIX_RE = re.compile(
    r"\s+(?:ELECTION(?:S)?\s+(?:COMMISSION|DEPARTMENT|DEPT|OFFICE|BOARD|DIVISION)|"
    r"BOARD\s+OF\s+(?:ELECTIONS|ELECTION\s+COMMISSIONERS|REGISTRARS)|"
    r"(?:CITY|TOWN|TOWNSHIP|VILLAGE|MUNICIPAL)\s+CLERK(?:'S)?(?:\s+OFFICE)?|"
    r"CLERK(?:'S)?\s+OFFICE|REGISTRAR\s+OF\s+VOTERS|MUNICIPAL\s+GOVERNMENT|GOVERNMENT)$",
    re.IGNORECASE,
)
_MUNI_PREFIX_RE = re.compile(
    r"^(CHARTER\s+TOWNSHIP|TOWNSHIP|CITY|TOWN|VILLAGE|BOROUGH|MUNICIPALITY)\s+OF\s+(.+)$",
    re.IGNORECASE,
)
_MUNI_INVERTED_RE = re.compile(
    r"^(.+?),\s*(CHARTER\s+TOWNSHIP|TOWNSHIP|CITY|TOWN|VILLAGE|BOROUGH|MUNICIPALITY)\s+OF$",
    re.IGNORECASE,
)
_MUNI_SUFFIX_RE = re.compile(
    r"^(.+?)\s+(CHARTER\s+TOWNSHIP|TOWNSHIP|TWP|CITY|TOWN|VILLAGE|BOROUGH|MUNICIPALITY|PLT|PLANTATION)$",
    re.IGNORECASE,
)
_MUNI_TYPE_CANONICAL: dict[str, str] = {
    "CHARTER TOWNSHIP": "TOWNSHIP",
    "TOWNSHIP": "TOWNSHIP",
    "TWP": "TOWNSHIP",
    "CITY": "CITY",
    "TOWN": "TOWN",
    "VILLAGE": "VILLAGE",
    "BOROUGH": "BOROUGH",
    "MUNICIPALITY": "MUNICIPALITY",
    "PLT": "PLANTATION",
    "PLANTATION": "PLANTATION",
}


def _saint_variants(key: str) -> list[str]:
    out = [key]
    if re.match(r"^ST\.?\s+", key):
        for repl in ("ST. ", "ST ", "SAINT "):
            cand = re.sub(r"^ST\.?\s+", repl, key)
            if cand not in out:
                out.append(cand)
    elif key.startswith("SAINT "):
        for repl in ("ST. ", "ST "):
            cand = re.sub(r"^SAINT\s+", repl, key)
            if cand not in out:
                out.append(cand)
    return out


def _split_vcu_muni_name_and_type(name: str | None) -> tuple[str, str | None]:
    """Return ``(normalized_base_name, canonical_muni_type_or_None)`` for a municipal name."""
    cleaned = clean_opt_str_scalar(name)
    if not cleaned:
        return "", None
    up = re.sub(r"\s+", " ", cleaned.upper().strip())
    up = _WI_COUNTY_TAG_RE.sub("", up).strip()
    # Strip trailing election-office qualifiers before parsing municipal prefix/suffix.
    prev = None
    while prev != up:
        prev = up
        up = _MUNI_OFFICE_SUFFIX_RE.sub("", up).strip(" ,")

    muni_type: str | None = None
    core = up
    m_inv = _MUNI_INVERTED_RE.match(core)
    if m_inv:
        core = m_inv.group(1).strip()
        muni_type = _MUNI_TYPE_CANONICAL.get(re.sub(r"\s+", " ", m_inv.group(2).upper()))
    else:
        m_pre = _MUNI_PREFIX_RE.match(core)
        if m_pre:
            muni_type = _MUNI_TYPE_CANONICAL.get(re.sub(r"\s+", " ", m_pre.group(1).upper()))
            core = m_pre.group(2).strip()
        else:
            m_suf = _MUNI_SUFFIX_RE.match(core)
            if m_suf:
                core = m_suf.group(1).strip()
                muni_type = _MUNI_TYPE_CANONICAL.get(re.sub(r"\s+", " ", m_suf.group(2).upper()))

    core = re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9\s\.\-\']", " ", core)).strip()
    return core, muni_type


def normalize_irs990_muni_name(name: str | None) -> str:
    """Normalize a municipal government name (e.g. 'CITY OF BOSTON' -> 'BOSTON')."""
    base, _ = _split_vcu_muni_name_and_type(name)
    return base


def build_vcu_name_lookup(
    vcu_df: pd.DataFrame,
    *,
    state_col: str = "State_Abbr",
    name_col: str = "Jurisdiction_Name",
    county_fips_col: str = "county_fips_2022",
) -> dict[str, dict[str, str]]:
    """Build per-state unambiguous municipality-name -> ``county_fips_2022`` lookup.

    Indexes typed keys (e.g. ``'CANTON TOWNSHIP'``, ``'BOSTON CITY'``) and unambiguous bare
    keys (e.g. ``'BOSTON'``, ``'KENOSHA'``), dropping any key that collides across two
    different counties in the same state.
    """
    lookup: dict[str, dict[str, str]] = {}
    ambiguous: dict[str, set[str]] = {}
    if vcu_df.empty:
        return lookup
    has_res = "geo_resolution" in vcu_df.columns
    for row in vcu_df.itertuples(index=False):
        if has_res:
            res = clean_opt_str_scalar(getattr(row, "geo_resolution", None))
            if res and res.lower() in {"multi_county", "statewide", "territory_statewide"}:
                continue
        st = clean_opt_str_scalar(getattr(row, state_col, None))
        nm = clean_opt_str_scalar(getattr(row, name_col, None))
        fips = clean_opt_str_scalar(getattr(row, county_fips_col, None))
        if (
            not st
            or not nm
            or not fips
            or not _FIVE_DIGIT_FIPS_RE.match(fips)
            or fips in _NON_DIM_COUNTY_2022_FIPS
        ):
            continue
        st_up = st.upper()
        base, mtype = _split_vcu_muni_name_and_type(nm)
        if not base:
            continue
        keys: set[str] = set()
        for b_var in _saint_variants(base):
            keys.add(b_var)
            if mtype:
                keys.add(f"{b_var} {mtype}")
                if mtype == "TOWNSHIP":
                    keys.add(f"{b_var} TWP")
                    keys.add(f"{b_var} CHARTER TOWNSHIP")
        st_map = lookup.setdefault(st_up, {})
        st_amb = ambiguous.setdefault(st_up, set())
        for k in keys:
            if not k or k in st_amb:
                continue
            prev = st_map.get(k)
            if prev is not None and prev != fips:
                del st_map[k]
                st_amb.add(k)
            else:
                st_map[k] = fips
    return lookup


def _extract_vcu_fips_from_grantee_name(
    recipient_name: str | None,
    recipient_state: str | None,
    vcu_lookup: Mapping[str, Mapping[str, str]] | None,
) -> str | None:
    """Resolve municipal/VCU government grantees (e.g. City of Boston) via ``vcu_lookup``."""
    if not recipient_name or not recipient_state or not vcu_lookup:
        return None
    st_up = recipient_state.strip().upper()
    vmap = vcu_lookup.get(st_up)
    if not vmap:
        return None
    raw_up = re.sub(r"\s+", " ", recipient_name.strip().upper())
    base, mtype = _split_vcu_muni_name_and_type(recipient_name)
    candidates: list[str] = [raw_up]
    if base:
        for b_var in _saint_variants(base):
            if mtype:
                candidates.append(f"{b_var} {mtype}")
                if mtype == "TOWNSHIP":
                    candidates.append(f"{b_var} CHARTER TOWNSHIP")
                    candidates.append(f"{b_var} TWP")
        for b_var in _saint_variants(base):
            candidates.append(b_var)
    for cand in candidates:
        fips = vmap.get(cand)
        if fips and _FIVE_DIGIT_FIPS_RE.match(fips):
            if STATE_FIPS_TO_ABBR.get(fips[:2]) == st_up:
                return fips
    return None


def classify_irs990_government_grantee(
    recipient_name: str | None,
    irc_section: str | None,
) -> bool:
    """Return True strictly for governmental grantees (excluding 501(c)/watchdog NGOs)."""
    name_s = clean_opt_str_scalar(recipient_name) or ""
    irc_s = clean_opt_str_scalar(irc_section) or ""
    if IRS990_NONPROFIT_IRC_RE.search(irc_s) or IRS990_WATCHDOG_NONPROFIT_NAME_RE.search(name_s):
        return False
    return bool(
        _GOV_GRANTEE_RE.search(name_s)
        or (irc_s and "GOV" in irc_s.upper())
        or (irc_s and "170(C)(1)" in irc_s.upper())
    )


def build_county_name_lookup(dim_county_2022_df: pd.DataFrame) -> dict[str, dict[str, str]]:
    """Build per-state county-only name->FIPS lookup, excluding independent cities."""
    lookup: dict[str, dict[str, str]] = {}
    ambiguous: dict[str, set[str]] = {}
    if dim_county_2022_df.empty:
        return lookup
    for row in dim_county_2022_df.itertuples(index=False):
        st = clean_opt_str_scalar(getattr(row, "State_Abbr", None))
        nm = clean_opt_str_scalar(getattr(row, "county_name", None))
        fips = clean_opt_str_scalar(getattr(row, "county_fips_2022", None))
        if not st or not nm or not fips or not _FIVE_DIGIT_FIPS_RE.match(fips):
            continue
        st_up = st.upper()
        nm_up = re.sub(r"\s+", " ", nm.upper().strip())
        # Strictly exclude independent cities (e.g. Baltimore City 24510, Williamsburg City 51830)
        # while retaining consolidated / county-named units (e.g. James City County 51095).
        if nm_up.endswith(" CITY") and "COUNTY" not in nm_up:
            continue
        st_map = lookup.setdefault(st_up, {})
        st_amb = ambiguous.setdefault(st_up, set())
        base = _COUNTY_SUFFIX_STRIP_RE.sub("", nm_up).strip()
        keys = {nm_up, base}
        for k in list(keys):
            if re.match(r"^ST\.?\s+", k):
                keys.add(re.sub(r"^ST\.?\s+", "ST. ", k))
                keys.add(re.sub(r"^ST\.?\s+", "ST ", k))
                keys.add(re.sub(r"^ST\.?\s+", "SAINT ", k))
            elif k.startswith("SAINT "):
                keys.add(re.sub(r"^SAINT\s+", "ST. ", k))
                keys.add(re.sub(r"^SAINT\s+", "ST ", k))
        for k in keys:
            if not k or k in st_amb:
                continue
            prev = st_map.get(k)
            if prev is not None and prev != fips:
                del st_map[k]
                st_amb.add(k)
            else:
                st_map[k] = fips
    return lookup


def _extract_county_fips_from_grantee_name(
    recipient_name: str | None,
    recipient_state: str | None,
    county_lookup: Mapping[str, Mapping[str, str]] | None,
) -> str | None:
    """Resolve explicit ``<County> County`` / ``County of <X>`` phrases via ``county_lookup``."""
    if not recipient_name or not recipient_state or not county_lookup:
        return None
    st_up = recipient_state.strip().upper()
    cmap = county_lookup.get(st_up)
    if not cmap:
        return None
    matches = list(_COUNTY_OF_NAME_RE.finditer(recipient_name)) + list(
        _COUNTY_SUFFIX_NAME_RE.finditer(recipient_name)
    )
    for m in matches:
        raw = re.sub(r"[^A-Z\s\.\-\']", " ", m.group(1).upper()).strip()
        raw = re.sub(r"\s+", " ", raw)
        parts = raw.split()
        for start in range(len(parts)):
            sub = " ".join(parts[start:])
            if sub in cmap:
                return cmap[sub]
    return None


def resolve_irs990_county_fips(
    recipient_name: str | None,
    recipient_state: str | None,
    recipient_zip5: str | None,
    *,
    zip_to_county: Mapping[str, str] | None = None,
    county_lookup: Mapping[str, Mapping[str, str]] | None = None,
    vcu_lookup: Mapping[str, Mapping[str, str]] | None = None,
    existing_county_fips: str | None = None,
    existing_match_method: str | None = None,
) -> tuple[str | None, str | None]:
    """Resolve grantee county FIPS, prioritizing county name, VCU name, then ZIP5."""
    st_up = clean_opt_str_scalar(recipient_state)
    st_up = st_up.upper() if st_up and len(st_up) == 2 else None
    name_fips = _extract_county_fips_from_grantee_name(recipient_name, st_up, county_lookup)
    if name_fips is not None:
        return name_fips, "exact_county_gov_name"

    vcu_fips = _extract_vcu_fips_from_grantee_name(recipient_name, st_up, vcu_lookup)
    if vcu_fips is not None:
        return vcu_fips, "vcu_name_exact"

    eff_zip5 = clean_opt_str_scalar(recipient_zip5)
    if eff_zip5 is not None:
        z_digits = re.sub(r"\D", "", eff_zip5)
        eff_zip5 = z_digits[:5] if len(z_digits) >= 5 else None

    zip_typo_corrected = False
    zip_typo_fallback_fips: str | None = None
    if st_up and eff_zip5:
        typo = IRS990_KNOWN_ZIP5_TYPOS.get((st_up, eff_zip5))
        if typo is not None:
            fixed_zip, required_token, fallback_fips = typo
            if required_token in (recipient_name or "").upper():
                eff_zip5 = fixed_zip
                zip_typo_corrected = True
                zip_typo_fallback_fips = fallback_fips

    if eff_zip5 and zip_to_county and eff_zip5 in zip_to_county:
        cand = zip_to_county[eff_zip5]
        if st_up is None or STATE_FIPS_TO_ABBR.get(cand[:2]) == st_up:
            method = (
                "known_zip_typo_res_ratio_ge90"
                if zip_typo_corrected
                else "unique_zip_res_ratio_ge90"
            )
            return cand, method

    if zip_typo_corrected and zip_typo_fallback_fips is not None and zip_to_county is None:
        return zip_typo_fallback_fips, "known_zip_typo_corrected"

    cur = clean_opt_str_scalar(existing_county_fips)
    if cur and _FIVE_DIGIT_FIPS_RE.match(cur):
        if st_up is None or STATE_FIPS_TO_ABBR.get(cur[:2]) == st_up:
            return cur, clean_opt_str_scalar(existing_match_method) or "unique_zip_res_ratio_ge90"
    return None, None


IRS_990_GRANTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("grant_uid", pa.string()),
    ("funder_ein", pa.string()),
    ("funder_name", pa.string()),
    ("form_type", pa.string()),
    ("tax_year", pa.int64()),
    ("tax_period", pa.string()),
    ("object_id", pa.string()),
    ("xml_batch_id", pa.string()),
    ("grant_schedule", pa.string()),
    ("recipient_name", pa.string()),
    ("recipient_ein", pa.string()),
    ("recipient_irc_section", pa.string()),
    ("recipient_city", pa.string()),
    ("recipient_state", pa.string()),
    ("recipient_zip5", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_match_method", pa.string()),
    ("cash_grant_usd", pa.float64()),
    ("noncash_assistance_usd", pa.float64()),
    ("total_grant_usd", pa.float64()),
    ("purpose_text", pa.string()),
    ("is_government_grantee", pa.bool_()),
    ("xml_source_url", pa.string()),
)
IRS_990_GRANTS_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in IRS_990_GRANTS_SCHEMA)

IRS_990_FUNDER_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("summary_uid", pa.string()),
    ("funder_ein", pa.string()),
    ("funder_name", pa.string()),
    ("tax_year", pa.int64()),
    ("tax_period", pa.string()),
    ("form_type", pa.string()),
    ("index_year", pa.int64()),
    ("object_id", pa.string()),
    ("xml_batch_id", pa.string()),
    ("irs_teos_batch_status", pa.string()),
    ("xml_fetch_source", pa.string()),
    ("xml_verified_ein_match", pa.bool_()),
    ("xml_grants_extracted_count", pa.int64()),
    ("xml_grants_extracted_usd", pa.float64()),
    ("propublica_totrevenue_usd", pa.float64()),
    ("propublica_totfuncexpns_usd", pa.float64()),
    ("propublica_totassetsend_usd", pa.float64()),
    ("propublica_totliabend_usd", pa.float64()),
    ("propublica_totnetassetend_usd", pa.float64()),
    ("source_url", pa.string()),
)
IRS_990_FUNDER_SUMMARY_ALLOWLIST: tuple[str, ...] = tuple(
    name for name, _ in IRS_990_FUNDER_SUMMARY_SCHEMA
)

POPE_MOHR_NC_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("electwages_usd", pa.float64()),
    ("electother_usd", pa.float64()),
    ("electfixed_usd", pa.float64()),
    ("electconst_usd", pa.float64()),
    ("electop_usd", pa.float64()),
    ("cpi", pa.float64()),
    ("registered_voters", pa.float64()),
    ("vap", pa.float64()),
    ("totpop", pa.float64()),
    ("votespres", pa.float64()),
    ("votesreppres", pa.float64()),
    ("votepct", pa.float64()),
    ("partcommrep", pa.float64()),
    ("section5", pa.int64()),
    ("vemodel", pa.string()),
    ("vemodelcode", pa.int64()),
    ("votequip", pa.int64()),
    ("msacategory2", pa.int64()),
    ("totpropval000", pa.float64()),
    ("whitevap", pa.float64()),
    ("nonwhitevap", pa.float64()),
    ("pubhsenroll", pa.float64()),
    ("pubshgrads", pa.float64()),
    ("source_doi", pa.string()),
)
POPE_MOHR_NC_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in POPE_MOHR_NC_SCHEMA)

HILL_CA_FINANCE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("expenditures_usd", pa.float64()),
    ("operating_expenses_usd", pa.float64()),
    ("capital_outlays_usd", pa.float64()),
    ("deflator", pa.float64()),
    ("pop", pa.float64()),
    ("registered_voters", pa.float64()),
    ("general_system", pa.string()),
    ("specific_system", pa.string()),
    ("switch_flag", pa.int64()),
    ("assessed_value", pa.float64()),
    ("black_pop", pa.float64()),
    ("hispanic_pop", pa.float64()),
    ("pop_65plus", pa.float64()),
    ("rural_pop", pa.float64()),
    ("def_operating_per_voter", pa.float64()),
    ("def_capital_per_voter", pa.float64()),
    ("lag_operating", pa.float64()),
    ("lag_capital", pa.float64()),
    ("primary_flag", pa.int64()),
    ("mark_sense", pa.int64()),
    ("punch_card", pa.int64()),
    ("touch_screen", pa.int64()),
    ("voting_machine", pa.int64()),
    ("source_doi", pa.string()),
)
HILL_CA_FINANCE_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in HILL_CA_FINANCE_SCHEMA)

RITTER_TOLBERT_CEA_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("source_fip_code", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("geo_resolution", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("eric_score", pa.float64()),
    ("audit_score", pa.float64()),
    ("risk_limiting_score", pa.float64()),
    ("ovr_score", pa.float64()),
    ("look_up_score", pa.float64()),
    ("disability_access_score", pa.float64()),
    ("illness_score", pa.float64()),
    ("res_vtg_score", pa.float64()),
    ("wait_time_score", pa.float64()),
    ("prov_ballots_rej_score", pa.float64()),
    ("prov_ballots_cast_score", pa.float64()),
    ("uocava_ret_score", pa.float64()),
    ("uocava_rej_score", pa.float64()),
    ("mballots_nonret_score", pa.float64()),
    ("mballots_rej_score", pa.float64()),
    ("completion_score", pa.float64()),
    ("reg_rej_score", pa.float64()),
    ("reg_prob_score", pa.float64()),
    ("reg_score", pa.float64()),
    ("cea", pa.float64()),
    ("source_doi", pa.string()),
)
RITTER_TOLBERT_CEA_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in RITTER_TOLBERT_CEA_SCHEMA)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "irs_990_election_grants_2021_2025": DatasetSpec(
        dataset_id="finance_irs_990_election_grants_2021_2025",
        table_name="irs_990_election_grants_2021_2025",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("grant_uid",),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County foreign key populated ONLY when recipient ZIP uniquely maps to one "
                    "county (HUD res_ratio >= 0.90) or recipient is an exact-matched county "
                    "government; null for ambiguous multi-county ZIPs."
                ),
            ),
            RelationshipSpec(
                from_columns=("object_id",),
                to_dataset="irs_990_funder_filings_summary",
                to_columns=("object_id",),
                cardinality="many_to_one",
                description="The IRS filing that reported this grant, by its unique IRS object ID.",
            ),
        ),
        concept_tags={
            "funder_ein": "ein",
            "recipient_ein": "ein",
            "tax_year": "calendar-year",
            "recipient_state": "state-abbr",
            "recipient_zip5": "zip5",
        },
        caveats=(
            "Extracted from official IRS Form 990 Schedule I (RecipientTable) and Form 990-PF "
            "Part XV (GrantOrContributionPdDurYrGrp) XML filings indexed in IRS index_2022..2026 "
            "for CTCL (472158694), CEIR (813815137), Democracy Fund (383926408), and Verified "
            "Voting Foundation (200765743).",
            "Street addresses and individual-person grantee rows are stripped prior to Parquet "
            "write so only organizational and governmental grantees are retained.",
            "Democracy Fund grants include both election-administration and broader civic/"
            "journalism nonprofits; filter is_government_grantee or purpose_text as needed.",
        ),
        description=(
            "Post-2020 philanthropic election grant awards extracted from IRS Form 990 Schedule I "
            "and Form 990-PF Part XV XML filings across CTCL, CEIR, Democracy Fund, and Verified "
            "Voting Foundation."
        ),
        physical_name="irs_990_election_grants_2021_2025.parquet",
        tags=("finance", "irs_990", "philanthropy", "grants", "ctcl", "ceir", "democracy_fund"),
    ),
    "irs_990_funder_filings_summary": DatasetSpec(
        dataset_id="finance_irs_990_funder_filings_summary",
        table_name="irs_990_funder_filings_summary",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("summary_uid",),
        unique_keys=(("object_id",),),
        concept_tags={"funder_ein": "ein", "tax_year": "calendar-year"},
        caveats=(
            "Reconciles ProPublica Nonprofit Explorer API v2 summary financials with IRS "
            "index_2022..2026.csv OBJECT_ID manifests and TEOS batch availability status "
            "(recording batch_unavailable_irs_404 explicitly when apps.irs.gov returns 404).",
        ),
        description=(
            "Filing-level IRS Form 990 / 990-PF summary financials and TEOS batch provenance "
            "ledger for CTCL, CEIR, Democracy Fund, and Verified Voting Foundation."
        ),
        physical_name="irs_990_funder_filings_summary.parquet",
        tags=("finance", "irs_990", "propublica", "provenance_ledger"),
    ),
    "dataverse_pope_mohr_nc_spending": DatasetSpec(
        dataset_id="finance_dataverse_pope_mohr_nc_spending",
        table_name="dataverse_pope_mohr_nc_spending",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="North Carolina county foreign key (37001-37199) to dim_county_2022.",
            ),
        ),
        concept_tags={"Year": "calendar-year", "State_Abbr": "state-abbr"},
        caveats=(
            "Replication panel from Pope, Kropf, Shepherd, and Mohr (2019, AJPS, "
            "doi:10.7910/DVN/8KNF3I) covering 100 North Carolina counties across 1994-2014.",
        ),
        description=(
            "North Carolina county election spending and partisan governance panel (1994-2014) "
            "from Pope, Kropf, Shepherd, and Mohr (2019 AJPS, Harvard Dataverse DVN/8KNF3I)."
        ),
        physical_name="dataverse_pope_mohr_nc_spending.parquet",
        tags=("finance", "dataverse", "academic_panel", "north_carolina", "mohr"),
    ),
    "dataverse_hill_ca_election_finance": DatasetSpec(
        dataset_id="finance_dataverse_hill_ca_election_finance",
        table_name="dataverse_hill_ca_election_finance",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="California county foreign key (06001-06115) to dim_county_2022.",
            ),
        ),
        concept_tags={"Year": "calendar-year", "State_Abbr": "state-abbr"},
        caveats=(
            "Pre-2017 California county election operating and capital expenditure panel "
            "(1992-2003, 57 counties excluding San Francisco) from Hill (2012, Harvard Dataverse "
            "doi:10.7910/DVN/ITG1TE); redundant year and county fixed-effect dummy columns are "
            "omitted.",
        ),
        description=(
            "California county election operating and capital expenditure panel (1992-2003) "
            "with voting-system technology transitions from Hill (2012, DVN/ITG1TE)."
        ),
        physical_name="dataverse_hill_ca_election_finance.parquet",
        tags=("finance", "dataverse", "academic_panel", "california", "hill"),
    ),
    "dataverse_ritter_tolbert_cea_index": DatasetSpec(
        dataset_id="finance_dataverse_ritter_tolbert_cea_index",
        table_name="dataverse_ritter_tolbert_cea_index",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "source_fip_code"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal 2022+ county foreign key (null for statewide Alaska and legacy "
                    "pre-2022 Connecticut counties 09001-09015)."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year", "State_Abbr": "state-abbr"},
        caveats=(
            "County Election Administration (CEA) Index (2016, 2018, 2020) from Ritter and "
            "Tolbert (2024, Harvard Dataverse doi:10.7910/DVN/FLWCVT).",
            "Alaska is reported statewide (fip_code=2, county_fips_2022=None); Connecticut uses "
            "legacy 2020 counties (09001-09015, county_fips_2022=None); IL/MO independent "
            "municipal BoECs (17030, 17066, 17140, 17222, 17283, 17650, 29380) and ME EAVS "
            "UOCAVA pseudo-codes (23000, 23099) preserve source_fip_code with null "
            "county_fips_2022 and county_fips_2020 to keep dim_county_2022 FKs 100% clean.",
        ),
        description=(
            "County Election Administration (CEA) Index and 19 administrative performance "
            "component scores across U.S. counties (2016-2020, Ritter & Tolbert 2024 DVN/FLWCVT)."
        ),
        physical_name="dataverse_ritter_tolbert_cea_index.parquet",
        tags=("finance", "admin_index", "dataverse", "academic_panel", "ritter_tolbert"),
    ),
}


@dataclass(frozen=True)
class Irs990AndDataverseBuildResult:
    """Outputs and provenance summary produced by ``build_irs_990_and_dataverse``."""

    paths: CompanionPaths
    grants_parquet_path: Path
    summary_parquet_path: Path
    pope_mohr_parquet_path: Path
    hill_ca_parquet_path: Path
    ritter_tolbert_parquet_path: Path
    grants_row_count: int
    summary_row_count: int
    pope_mohr_row_count: int
    hill_ca_row_count: int
    ritter_tolbert_row_count: int
    funder_grant_totals_usd: dict[str, float]
    irs_batch_status_counts: dict[str, int]


def _parse_float(val: Any) -> float:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return float("nan")
    if isinstance(val, (int, float)):
        return float(val)
    text = str(val).strip().replace(",", "").replace("$", "")
    if not text or text.lower() in {"na", "n/a", "null", "none", "nan", "."}:
        return float("nan")
    try:
        return float(text)
    except ValueError:
        return float("nan")


def _parse_opt_int(val: Any) -> int | None:
    num = _parse_float(val)
    if pd.isna(num):
        return None
    return int(round(num))


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


def _hash_uid(*parts: Any) -> str:
    payload = "|".join("" if p is None else str(p).upper() for p in parts)
    return sha256(payload.encode("utf-8")).hexdigest()[:24]


def _strip_utf8_bom(xml_bytes: bytes) -> bytes:
    """Strip a leading UTF-8 BOM (0xEF 0xBB 0xBF) if present on IRS XML payloads."""
    if xml_bytes.startswith(_UTF8_BOM):
        return xml_bytes[len(_UTF8_BOM) :]
    return xml_bytes


def _safe_parse_xml(xml_bytes: bytes) -> ET.Element:
    """Parse XML bytes using pure-stdlib ElementTree while rejecting DTD/ENTITY declarations."""
    cleaned = _strip_utf8_bom(xml_bytes).lstrip()
    head = cleaned[:4096].upper()
    if b"<!DOCTYPE" in head or b"<!ENTITY" in head:
        raise ValueError("Rejected XML containing forbidden DOCTYPE/ENTITY declaration.")
    return ET.fromstring(cleaned)


def _validate_table_contract(
    df: pd.DataFrame,
    *,
    spec_key: str,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed PK uniqueness/non-null, literal-null-string, and dim_county_2022 FK validator."""
    spec = DATASET_SPECS[spec_key]
    pk_cols = list(spec.primary_key)
    missing_pk = [c for c in pk_cols if c not in df.columns]
    if missing_pk:
        raise ValueError(f"{spec_key}: missing primary key column(s): {missing_pk}")

    for col in pk_cols:
        if df[col].isna().any():
            n_null = int(df[col].isna().sum())
            raise ValueError(f"{spec_key}: primary key column {col!r} has {n_null} null value(s).")
    if not df.empty and df.duplicated(subset=pk_cols, keep=False).any():
        n_dup = int(df.duplicated(subset=pk_cols, keep=False).sum())
        raise ValueError(f"{spec_key}: {n_dup} duplicate primary key row(s) on {pk_cols}.")

    for uk in spec.unique_keys:
        uk_cols = list(uk)
        missing_uk = [c for c in uk_cols if c not in df.columns]
        if missing_uk:
            raise ValueError(f"{spec_key}: missing unique key column(s): {missing_uk}")
        for col in uk_cols:
            if df[col].isna().any():
                n_null = int(df[col].isna().sum())
                raise ValueError(
                    f"{spec_key}: unique key column {col!r} has {n_null} null value(s)."
                )
        if not df.empty and df.duplicated(subset=uk_cols, keep=False).any():
            n_dup = int(df.duplicated(subset=uk_cols, keep=False).sum())
            raise ValueError(f"{spec_key}: {n_dup} duplicate unique key row(s) on {uk_cols}.")

    # Reject literal 'nan'/'None'/'<NA>'/'null' tokens in any string/object column.
    for col in df.columns:
        dtype = df[col].dtype
        if pd.api.types.is_string_dtype(dtype) or pd.api.types.is_object_dtype(dtype):
            non_null = df[col].dropna()
            if non_null.empty:
                continue
            bad_toks = [
                str(v)
                for v in non_null.astype(str).unique().tolist()
                if str(v).strip().lower() in _LITERAL_NULL_TOKENS
            ]
            if bad_toks:
                raise ValueError(
                    f"{spec_key}: column {col!r} contains literal null token(s): {bad_toks[:5]}"
                )

    if "county_fips_2022" in df.columns:
        non_null_fips = df["county_fips_2022"].dropna().astype(str).unique().tolist()
        valid_set = set(valid_county_fips) if valid_county_fips is not None else None
        bad_fips: list[str] = []
        for fips in non_null_fips:
            if (
                not _FIVE_DIGIT_FIPS_RE.match(fips)
                or fips[:2] not in STATE_FIPS_TO_ABBR
                or fips.endswith("000")
                or fips in _NON_DIM_COUNTY_2022_FIPS
                or (valid_set is not None and fips not in valid_set)
            ):
                bad_fips.append(fips)
        if bad_fips:
            raise ValueError(
                f"{spec_key}: invalid/non-dim_county_2022 county_fips_2022 value(s): "
                f"{sorted(bad_fips)[:10]}"
            )


def validate_irs_990_grants(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``irs_990_election_grants_2021_2025``."""
    _validate_table_contract(
        df, spec_key="irs_990_election_grants_2021_2025", valid_county_fips=valid_county_fips
    )


def validate_irs_990_funder_summary(df: pd.DataFrame) -> None:
    """Fail-closed validation for ``irs_990_funder_filings_summary``."""
    _validate_table_contract(df, spec_key="irs_990_funder_filings_summary")


def validate_pope_mohr_nc_spending(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``dataverse_pope_mohr_nc_spending``."""
    _validate_table_contract(
        df, spec_key="dataverse_pope_mohr_nc_spending", valid_county_fips=valid_county_fips
    )


def validate_hill_ca_election_finance(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``dataverse_hill_ca_election_finance``."""
    _validate_table_contract(
        df, spec_key="dataverse_hill_ca_election_finance", valid_county_fips=valid_county_fips
    )


def validate_ritter_tolbert_cea_index(
    df: pd.DataFrame,
    *,
    valid_county_fips: Collection[str] | None = None,
) -> None:
    """Fail-closed validation for ``dataverse_ritter_tolbert_cea_index``."""
    _validate_table_contract(
        df, spec_key="dataverse_ritter_tolbert_cea_index", valid_county_fips=valid_county_fips
    )


def load_unique_zip_county_map(hud_parquet_path: Path | None) -> dict[str, str]:
    """Build ZIP5 -> county_fips_2022 lookup for ZIPs with unambiguous >= 90% county share."""
    if hud_parquet_path is None or not Path(hud_parquet_path).is_file():
        return {}
    hud = pd.read_parquet(hud_parquet_path)
    if not {"zip", "county_fips_2022", "res_ratio"}.issubset(hud.columns):
        return {}
    top = hud.sort_values("res_ratio", ascending=False).drop_duplicates(
        subset=["zip"], keep="first"
    )
    unambig = top[pd.to_numeric(top["res_ratio"], errors="coerce") >= 0.90]
    out: dict[str, str] = {}
    for row in unambig.itertuples(index=False):
        z5 = re.sub(r"\D", "", str(row.zip))[:5].zfill(5)
        fp = str(row.county_fips_2022).strip().zfill(5)
        if len(z5) == 5 and len(fp) == 5 and fp.isdigit():
            out[z5] = fp
    return out


def parse_irs_990_xml_grants(
    xml_bytes: bytes,
    *,
    expected_ein: str,
    funder_name: str,
    object_id: str,
    xml_batch_id: str | None = None,
    xml_source_url: str = "",
    zip_to_county: Mapping[str, str] | None = None,
    county_lookup: Mapping[str, Mapping[str, str]] | None = None,
    vcu_lookup: Mapping[str, Mapping[str, str]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse Schedule I & 990-PF Part XV institutional/governmental grants from one IRS 990 XML."""
    root = _safe_parse_xml(xml_bytes)
    rh = next((el for el in root if _strip_ns(el.tag) == "ReturnHeader"), None)
    rd = next((el for el in root if _strip_ns(el.tag) == "ReturnData"), None)

    xml_ein: str | None = None
    tax_yr: int | None = None
    tax_period: str | None = None
    return_type: str | None = None
    if rh is not None:
        for el in rh.iter():
            t = _strip_ns(el.tag)
            txt = (el.text or "").strip()
            if not txt:
                continue
            if t == "EIN" and xml_ein is None:
                xml_ein = re.sub(r"\D", "", txt).zfill(9)
            elif t == "TaxYr" and tax_yr is None:
                tax_yr = _parse_opt_int(txt)
            elif t == "TaxPeriodEndDt" and tax_period is None:
                tax_period = txt[:7].replace("-", "")
            elif t == "ReturnTypeCd" and return_type is None:
                return_type = txt

    norm_expected = re.sub(r"\D", "", str(expected_ein)).zfill(9)
    ein_match = bool(xml_ein == norm_expected)
    if not ein_match:
        raise ValueError(
            f"IRS XML EIN mismatch for object_id={object_id}: "
            f"expected={norm_expected}, got={xml_ein}"
        )

    grants: list[dict[str, Any]] = []
    seen_base: dict[str, int] = {}
    if rd is None:
        return grants, {
            "xml_ein": xml_ein,
            "tax_year": tax_yr,
            "tax_period": tax_period,
            "form_type": return_type or "990",
            "ein_match": ein_match,
        }

    for el in rd.iter():
        tag = _strip_ns(el.tag)
        if tag not in {"RecipientTable", "GrantOrContributionPdDurYrGrp"}:
            continue

        # Collect leaf tag values within this grantee block (excluding street address PII).
        fields: dict[str, str] = {}
        has_person_only = False
        for ch in el.iter():
            if ch is el:
                continue
            ctag = _strip_ns(ch.tag)
            txt = (ch.text or "").strip()
            if not txt:
                continue
            if ctag == "RecipientPersonNm":
                has_person_only = True
            if ctag not in fields:
                fields[ctag] = txt

        # Build institutional/organization name; skip individual-person-only grants (PII guard).
        b1 = fields.get("BusinessNameLine1Txt") or fields.get("BusinessNameLine1")
        b2 = fields.get("BusinessNameLine2Txt") or fields.get("BusinessNameLine2")
        recip_name = " ".join(p for p in (b1, b2) if p).strip()
        if not recip_name:
            if has_person_only:
                continue
            continue

        recip_ein_raw = fields.get("RecipientEIN") or fields.get("EINOfRecipient")
        recip_ein = re.sub(r"\D", "", recip_ein_raw).zfill(9) if recip_ein_raw else None
        irc_sec = (
            fields.get("IRCSectionDesc")
            or fields.get("RecipientFoundationStatusCd")
            or fields.get("RecipientRelationshipTxt")
        )
        city = fields.get("CityNm") or fields.get("City")
        state = (fields.get("StateAbbreviationCd") or fields.get("State") or "").strip().upper()
        if len(state) != 2:
            state = None
        zip_raw = fields.get("ZIPCd") or fields.get("ZIPCode") or ""
        zip_digits = re.sub(r"\D", "", zip_raw)
        zip5 = zip_digits[:5] if len(zip_digits) >= 5 else None

        if tag == "RecipientTable":
            schedule = "990_Schedule_I"
            cash_amt = _parse_float(fields.get("CashGrantAmt") or fields.get("AmountOfCashGrant"))
            noncash_amt = _parse_float(
                fields.get("NonCashAssistanceAmt") or fields.get("AmountOfNonCashAssistance")
            )
            if pd.isna(cash_amt):
                cash_amt = 0.0
            if pd.isna(noncash_amt):
                noncash_amt = 0.0
            total_amt = cash_amt + noncash_amt
            purpose = fields.get("PurposeOfGrantTxt") or fields.get("PurposeOfGrant")
        else:
            schedule = "990PF_Part_XV"
            amt_val = _parse_float(fields.get("Amt") or fields.get("Amount"))
            cash_amt = 0.0 if pd.isna(amt_val) else amt_val
            noncash_amt = 0.0
            total_amt = cash_amt
            purpose = fields.get("GrantOrContributionPurposeTxt") or fields.get("PurposeOfGrant")

        county_fips, match_method = resolve_irs990_county_fips(
            recip_name,
            state,
            zip5,
            zip_to_county=zip_to_county,
            county_lookup=county_lookup,
            vcu_lookup=vcu_lookup,
        )
        is_gov = classify_irs990_government_grantee(recip_name, irc_sec)

        base_key = "|".join(
            [
                object_id,
                schedule,
                recip_name.upper(),
                zip5 or "",
                f"{total_amt:.2f}",
            ]
        )
        occ = seen_base.get(base_key, 0) + 1
        seen_base[base_key] = occ

        grants.append(
            {
                "grant_uid": _hash_uid(base_key, occ),
                "funder_ein": norm_expected,
                "funder_name": funder_name,
                "form_type": return_type or ("990PF" if tag != "RecipientTable" else "990"),
                "tax_year": tax_yr,
                "tax_period": tax_period,
                "object_id": object_id,
                "xml_batch_id": xml_batch_id,
                "grant_schedule": schedule,
                "recipient_name": recip_name,
                "recipient_ein": recip_ein,
                "recipient_irc_section": irc_sec,
                "recipient_city": city,
                "recipient_state": state,
                "recipient_zip5": zip5,
                "county_fips_2022": county_fips,
                "county_match_method": match_method,
                "cash_grant_usd": float(cash_amt),
                "noncash_assistance_usd": float(noncash_amt),
                "total_grant_usd": float(total_amt),
                "purpose_text": purpose,
                "is_government_grantee": is_gov,
                "xml_source_url": xml_source_url,
            }
        )

    return grants, {
        "xml_ein": xml_ein,
        "tax_year": tax_yr,
        "tax_period": tax_period,
        "form_type": return_type or "990",
        "ein_match": ein_match,
    }


def _scan_irs_indexes_for_eins(
    target_eins: set[str],
    *,
    years: Sequence[int] = DEFAULT_IRS_INDEX_YEARS,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Stream IRS official ``index_{YYYY}.csv`` files in memory without writing CSVs to disk."""
    own = client is None
    active = build_http_client(transport=transport) if own else client
    assert active is not None
    matches: list[dict[str, Any]] = []
    try:
        for yr in sorted(int(y) for y in years):
            url = IRS_INDEX_URL_TEMPLATE.format(year=yr)
            assert_tier_a_url_safe(url)
            logger.info(f"Streaming IRS 990 index_{yr}.csv for {len(target_eins)} funder EINs...")
            with active.stream("GET", url, timeout=timeout) as resp:
                resp.raise_for_status()
                lines = resp.iter_lines()
                header_line = next(lines)
                cols = next(csv.reader([header_line]))
                ein_idx = cols.index("EIN")
                for line in lines:
                    if not any(ein in line for ein in target_eins):
                        continue
                    row = next(csv.reader([line]))
                    if len(row) <= ein_idx:
                        continue
                    ein_norm = re.sub(r"\D", "", row[ein_idx]).zfill(9)
                    if ein_norm in target_eins:
                        rec = dict(zip(cols, row, strict=False))
                        rec["EIN"] = ein_norm
                        rec["index_year"] = yr
                        rec["index_url"] = url
                        matches.append(rec)
    finally:
        if own:
            active.close()
    return matches


def _fetch_propublica_org(
    ein: str,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    url = PROPUBLICA_ORG_URL_TEMPLATE.format(ein=ein)
    assert_tier_a_url_safe(url)
    own = client is None
    active = build_http_client(transport=transport) if own else client
    assert active is not None
    try:
        resp = active.get(url, timeout=timeout)
        resp.raise_for_status()
        return dict(resp.json())
    finally:
        if own:
            active.close()


def _fetch_irs_xml_with_teos_check(
    *,
    object_id: str,
    index_year: int,
    xml_batch_id: str | None,
    scratch_dir: Path,
    client: httpx.Client,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7C,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[bytes | None, str, str, str]:
    """Try IRS TEOS batch ZIP first (recording 404 lag), then fall back to GivingTuesday open XML.

    Returns ``(xml_bytes, irs_teos_batch_status, xml_fetch_source, xml_source_url)``.
    """
    target_member = f"{object_id}_public.xml"
    batch_status = "no_batch_id_pre2024_index"

    if xml_batch_id:
        batch_norm = xml_batch_id.strip().upper()
        zip_url = IRS_TEOS_ZIP_URL_TEMPLATE.format(year=index_year, batch_id=batch_norm)
        assert_tier_a_url_safe(zip_url)
        # Probe GET directly (HEAD can return 200 on apps.irs.gov even when GET redirects to /404).
        try:
            with client.stream("GET", zip_url, timeout=timeout) as resp:
                if resp.status_code == 404 or "/404" in str(resp.url):
                    batch_status = "batch_unavailable_irs_404"
                elif resp.status_code == 200:
                    cl_raw = resp.headers.get("content-length")
                    cl_bytes = int(cl_raw) if cl_raw and cl_raw.isdigit() else 0
                    if cl_bytes > MAX_IRS_ZIP_SCRATCH_BYTES:
                        batch_status = "batch_exceeds_300mb_scratch_cap"
                    else:
                        assert_disk_headroom(scratch_dir, min_free_gib=min_free_gib)
                        tmp_zip: Path | None = None
                        try:
                            with tempfile.NamedTemporaryFile(
                                dir=scratch_dir,
                                prefix=f".teos_{batch_norm}_",
                                suffix=".zip",
                                delete=False,
                            ) as tf:
                                tmp_zip = Path(tf.name)
                                for chunk in resp.iter_bytes(65_536):
                                    tf.write(chunk)
                            with zipfile.ZipFile(tmp_zip, "r") as zf:
                                if target_member in zf.namelist():
                                    data = zf.read(target_member)
                                    return data, "batch_available", "irs_teos_zip", zip_url
                            batch_status = "batch_missing_object_id"
                        finally:
                            if tmp_zip is not None and tmp_zip.exists():
                                tmp_zip.unlink(missing_ok=True)
                else:
                    batch_status = f"batch_http_{resp.status_code}"
        except httpx.HTTPError:
            batch_status = "batch_unavailable_http_error"

    # Official GivingTuesday AWS Open Data IRS 990 XML Lake (single-filing XML, zero ZIP scratch).
    gt_url = GT990_XML_URL_TEMPLATE.format(object_id=object_id)
    assert_tier_a_url_safe(gt_url)
    resp_gt = client.get(gt_url, timeout=timeout)
    if resp_gt.status_code == 200 and _strip_utf8_bom(resp_gt.content).lstrip().startswith(b"<"):
        return resp_gt.content, batch_status, "gt990_open_xml_mirror", gt_url
    return None, batch_status, "unavailable", gt_url


def parse_pope_mohr_nc_tab(raw_bytes: bytes) -> pd.DataFrame:
    """Normalize Pope/Kropf/Shepherd/Mohr 2019 AJPS NC strategic spending panel."""
    raw = pd.read_csv(io.BytesIO(raw_bytes), sep="\t", low_memory=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), POPE_MOHR_NC_SCHEMA)

    records: list[dict[str, Any]] = []
    for row in raw.to_dict("records"):
        yr = _parse_opt_int(row.get("year"))
        fips_int = _parse_opt_int(row.get("fips"))
        if yr is None or fips_int is None:
            continue
        fips5 = str(fips_int).zfill(5)
        if not fips5.startswith("37"):
            raise ValueError(f"Unexpected non-NC FIPS in Pope/Mohr panel: {fips5!r}")
        records.append(
            {
                "Year": yr,
                "State_Abbr": "NC",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "county_name": clean_opt_str_scalar(row.get("counties")),
                "electwages_usd": _parse_float(row.get("electwages")),
                "electother_usd": _parse_float(row.get("electother")),
                "electfixed_usd": _parse_float(row.get("electfixed")),
                "electconst_usd": _parse_float(row.get("electconst")),
                "electop_usd": _parse_float(row.get("electop")),
                "cpi": _parse_float(row.get("cpi")),
                "registered_voters": _parse_float(row.get("registered")),
                "vap": _parse_float(row.get("vap")),
                "totpop": _parse_float(row.get("totpop")),
                "votespres": _parse_float(row.get("votespres")),
                "votesreppres": _parse_float(row.get("votesreppres")),
                "votepct": _parse_float(row.get("votepct")),
                "partcommrep": _parse_float(row.get("partcommrep")),
                "section5": _parse_opt_int(row.get("section5")),
                "vemodel": clean_opt_str_scalar(row.get("vemodel")),
                "vemodelcode": _parse_opt_int(row.get("vemodelcode")),
                "votequip": _parse_opt_int(row.get("votequip")),
                "msacategory2": _parse_opt_int(row.get("msacategory2")),
                "totpropval000": _parse_float(row.get("totpropval000")),
                "whitevap": _parse_float(row.get("whitevap")),
                "nonwhitevap": _parse_float(row.get("nonwhitevap")),
                "pubhsenroll": _parse_float(row.get("pubhsenroll")),
                "pubshgrads": _parse_float(row.get("pubshgrads")),
                "source_doi": POPE_MOHR_DOI,
            }
        )
    df = pd.DataFrame(records).sort_values(["Year", "county_fips_2022"]).reset_index(drop=True)
    proj = project_allowlist_columns(df, POPE_MOHR_NC_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context="pope_mohr_nc_spending")
    return apply_arrow_schema(proj, POPE_MOHR_NC_SCHEMA)


def parse_hill_ca_csv(raw_bytes: bytes) -> pd.DataFrame:
    """Normalize Hill 2012 California pre-2017 county election finance panel."""
    raw = pd.read_csv(io.BytesIO(raw_bytes), low_memory=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), HILL_CA_FINANCE_SCHEMA)

    records: list[dict[str, Any]] = []
    for row in raw.to_dict("records"):
        yr = _parse_opt_int(row.get("year"))
        cname = clean_opt_str_scalar(row.get("county"))
        if yr is None or cname is None:
            continue
        key = " ".join(cname.upper().split())
        fips5 = CA_COUNTY_NAME_TO_FIPS.get(key)
        if fips5 is None:
            raise ValueError(f"Unmatched CA county in Hill 2012 panel: {cname!r}")
        records.append(
            {
                "Year": yr,
                "State_Abbr": "CA",
                "county_fips_2022": fips5,
                "county_fips_2020": fips5,
                "county_name": cname,
                "expenditures_usd": _parse_float(row.get("expenditures")),
                "operating_expenses_usd": _parse_float(row.get("operating_expenses")),
                "capital_outlays_usd": _parse_float(row.get("capital_outlays")),
                "deflator": _parse_float(row.get("deflator")),
                "pop": _parse_float(row.get("pop")),
                "registered_voters": _parse_float(row.get("registered_voters")),
                "general_system": clean_opt_str_scalar(row.get("general_system")),
                "specific_system": clean_opt_str_scalar(row.get("specific_system")),
                "switch_flag": _parse_opt_int(row.get("switch")),
                "assessed_value": _parse_float(row.get("assessed_value")),
                "black_pop": _parse_float(row.get("black_pop")),
                "hispanic_pop": _parse_float(row.get("hispanic_pop")),
                "pop_65plus": _parse_float(row.get("pop_65plus")),
                "rural_pop": _parse_float(row.get("rural_pop")),
                "def_operating_per_voter": _parse_float(row.get("def_operating_per_voter")),
                "def_capital_per_voter": _parse_float(row.get("def_capital_per_voter")),
                "lag_operating": _parse_float(row.get("lag_operating")),
                "lag_capital": _parse_float(row.get("lag_capital")),
                "primary_flag": _parse_opt_int(row.get("primary")),
                "mark_sense": _parse_opt_int(row.get("mark_sense")),
                "punch_card": _parse_opt_int(row.get("punch_card")),
                "touch_screen": _parse_opt_int(row.get("touch_screen")),
                "voting_machine": _parse_opt_int(row.get("voting_machine")),
                "source_doi": HILL_CA_DOI,
            }
        )
    df = pd.DataFrame(records).sort_values(["Year", "county_fips_2022"]).reset_index(drop=True)
    proj = project_allowlist_columns(df, HILL_CA_FINANCE_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context="hill_ca_finance")
    return apply_arrow_schema(proj, HILL_CA_FINANCE_SCHEMA)


def parse_ritter_tolbert_cea_xls(xls_path: Path) -> pd.DataFrame:
    """Normalize Ritter/Tolbert 2024 County Election Administration Index (2016-2020)."""
    wb = python_calamine.CalamineWorkbook.from_path(str(xls_path))
    rows = wb.get_sheet_by_name(wb.sheet_names[0]).to_python()
    if not rows or len(rows) < 2:
        return apply_arrow_schema(pd.DataFrame(), RITTER_TOLBERT_CEA_SCHEMA)

    hdr = [str(c).strip().lower() for c in rows[0]]
    score_cols = [
        "eric_score",
        "audit_score",
        "risk_limiting_score",
        "ovr_score",
        "look_up_score",
        "disability_access_score",
        "illness_score",
        "res_vtg_score",
        "wait_time_score",
        "prov_ballots_rej_score",
        "prov_ballots_cast_score",
        "uocava_ret_score",
        "uocava_rej_score",
        "mballots_nonret_score",
        "mballots_rej_score",
        "completion_score",
        "reg_rej_score",
        "reg_prob_score",
        "reg_score",
        "cea",
    ]
    idx_map = {name: i for i, name in enumerate(hdr)}

    records: list[dict[str, Any]] = []
    for row in rows[1:]:
        if not row or len(row) < 3:
            continue
        yr = _parse_opt_int(row[idx_map["year"]])
        fp_int = _parse_opt_int(row[idx_map["fip_code"]])
        jname = clean_opt_str_scalar(row[idx_map["jurisdiction_name"]])
        if yr is None or fp_int is None:
            continue

        raw_fp = str(fp_int)
        if fp_int == 2:
            st_abbr = "AK"
            fips20: str | None = None
            fips22: str | None = None
            geo_res = "statewide"
            src_fp = "02"
        else:
            fips5 = raw_fp.zfill(5)
            st_abbr = STATE_FIPS_TO_ABBR.get(fips5[:2])
            src_fp = fips5
            if fips5 in _INDEPENDENT_CITY_BOEC_FIPS:
                fips20 = None
                fips22 = None
                geo_res = "independent_city_boec"
            elif fips5 in _STATEWIDE_UOCAVA_FIPS:
                fips20 = None
                fips22 = None
                geo_res = "statewide_uocava"
            elif fips5 in _CT_LEGACY_COUNTY_FIPS:
                fips20 = fips5
                fips22 = None
                geo_res = "legacy_county_2020"
            elif fips5 in _HISTORICAL_SPLIT_2020_ONLY:
                fips20 = fips5
                fips22 = None
                geo_res = "historical_split_2020"
            else:
                fips20 = fips5
                fips22 = _HISTORICAL_RENAME_2020_TO_2022.get(fips5, fips5)
                geo_res = "county"

        rec: dict[str, Any] = {
            "Year": yr,
            "State_Abbr": st_abbr,
            "source_fip_code": src_fp,
            "county_fips_2022": fips22,
            "county_fips_2020": fips20,
            "geo_resolution": geo_res,
            "jurisdiction_name": jname,
            "source_doi": RITTER_TOLBERT_DOI,
        }
        for col in score_cols:
            c_idx = idx_map.get(col)
            rec[col] = (
                _parse_float(row[c_idx]) if c_idx is not None and len(row) > c_idx else float("nan")
            )
        records.append(rec)

    df = pd.DataFrame(records).sort_values(["Year", "source_fip_code"]).reset_index(drop=True)
    proj = project_allowlist_columns(df, RITTER_TOLBERT_CEA_ALLOWLIST, strict=True)
    assert_entity_grain_pii_clean(proj, entity_grain=ENTITY_GRAIN, context="ritter_tolbert_cea")
    return apply_arrow_schema(proj, RITTER_TOLBERT_CEA_SCHEMA)


def build_irs_990_and_dataverse(
    data_dir: Path | None = None,
    *,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    hud_zip_county_parquet: Path | None = None,
    valid_county_fips: Collection[str] | None = None,
    irs_index_years: Sequence[int] = DEFAULT_IRS_INDEX_YEARS,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    dataverse_sleep: float = DEFAULT_DATAVERSE_SLEEP,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB_W7C,
) -> Irs990AndDataverseBuildResult:
    """Harvest IRS 990/990-PF election grants (FY2021-2025) and 3 Dataverse finance/admin panels."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    eff_out_dir.mkdir(parents=True, exist_ok=True)
    eff_raw_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)

    eff_transport = blocked_network_transport() if offline else transport
    zip_to_county = load_unique_zip_county_map(hud_zip_county_parquet)
    logger.info(f"Loaded {len(zip_to_county)} unambiguous ZIP5 -> county_fips_2022 bridges.")

    # --- Part A: ProPublica metadata + IRS 990 TEOS index + XML Schedule I / 990-PF Part XV ---
    pp_by_ein_period: dict[tuple[str, str], dict[str, Any]] = {}
    pp_urls: list[str] = []
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        for ein in TARGET_FUNDER_EINS:
            pp_urls.append(PROPUBLICA_ORG_URL_TEMPLATE.format(ein=ein))
            pp_payload = _fetch_propublica_org(ein, client=client, timeout=timeout)
            for filing in pp_payload.get("filings_with_data", []):
                tp = str(filing.get("tax_prd") or "").strip()
                if tp:
                    pp_by_ein_period[(ein, tp)] = filing

        irs_matches = _scan_irs_indexes_for_eins(
            set(TARGET_FUNDER_EINS.keys()),
            years=irs_index_years,
            client=client,
            timeout=timeout,
        )

        grant_rows: list[dict[str, Any]] = []
        summary_rows: list[dict[str, Any]] = []
        seen_object_ids: set[str] = set()
        xml_shas: dict[str, str] = {}
        batch_status_counts: dict[str, int] = {}

        for match in irs_matches:
            oid = clean_opt_str_scalar(match.get("OBJECT_ID"))
            if not oid or oid in seen_object_ids:
                continue
            seen_object_ids.add(oid)
            ein = str(match["EIN"]).zfill(9)
            fname = TARGET_FUNDER_EINS.get(ein, str(match.get("TAXPAYER_NAME") or ein))
            idx_yr = int(match["index_year"])
            tp = clean_opt_str_scalar(match.get("TAX_PERIOD")) or ""
            batch_id = clean_opt_str_scalar(match.get("XML_BATCH_ID"))
            ret_type = clean_opt_str_scalar(match.get("RETURN_TYPE")) or "990"

            assert_disk_headroom(eff_out_dir, min_free_gib=min_free_gib)
            xml_bytes, batch_status, fetch_src, xml_url = _fetch_irs_xml_with_teos_check(
                object_id=oid,
                index_year=idx_yr,
                xml_batch_id=batch_id,
                scratch_dir=eff_raw_dir,
                client=client,
                min_free_gib=min_free_gib,
                timeout=timeout,
            )
            batch_status_counts[batch_status] = batch_status_counts.get(batch_status, 0) + 1

            parsed_grants: list[dict[str, Any]] = []
            xml_meta: dict[str, Any] = {"ein_match": False, "tax_year": None}
            if xml_bytes is not None:
                xml_shas[f"{oid}_public.xml"] = sha256(xml_bytes).hexdigest()
                parsed_grants, xml_meta = parse_irs_990_xml_grants(
                    xml_bytes,
                    expected_ein=ein,
                    funder_name=fname,
                    object_id=oid,
                    xml_batch_id=batch_id,
                    xml_source_url=xml_url,
                    zip_to_county=zip_to_county,
                )
                grant_rows.extend(parsed_grants)

            pp_rec = pp_by_ein_period.get((ein, tp), {})
            eff_tax_yr = xml_meta.get("tax_year") or _parse_opt_int(pp_rec.get("tax_prd_yr"))
            if eff_tax_yr is None and len(tp) >= 4 and tp[:4].isdigit():
                eff_tax_yr = int(tp[:4])
            grants_cnt: int | None = len(parsed_grants) if xml_bytes is not None else None
            grants_usd: float = (
                round(float(sum(float(g["total_grant_usd"]) for g in parsed_grants)), 2)
                if xml_bytes is not None
                else float("nan")
            )

            summary_rows.append(
                {
                    "summary_uid": _hash_uid(ein, oid, tp),
                    "funder_ein": ein,
                    "funder_name": fname,
                    "tax_year": eff_tax_yr,
                    "tax_period": tp or None,
                    "form_type": str(xml_meta.get("form_type") or ret_type),
                    "index_year": idx_yr,
                    "object_id": oid,
                    "xml_batch_id": batch_id,
                    "irs_teos_batch_status": batch_status,
                    "xml_fetch_source": fetch_src,
                    "xml_verified_ein_match": bool(xml_meta.get("ein_match", False)),
                    "xml_grants_extracted_count": grants_cnt,
                    "xml_grants_extracted_usd": grants_usd,
                    "propublica_totrevenue_usd": _parse_float(pp_rec.get("totrevenue")),
                    "propublica_totfuncexpns_usd": _parse_float(pp_rec.get("totfuncexpns")),
                    "propublica_totassetsend_usd": _parse_float(pp_rec.get("totassetsend")),
                    "propublica_totliabend_usd": _parse_float(pp_rec.get("totliabend")),
                    "propublica_totnetassetend_usd": _parse_float(pp_rec.get("totnetassetend")),
                    "source_url": xml_url,
                }
            )

        # --- Part B: 3 Open Academic Finance / Admin Dataverse Panels ---
        dv_urls: dict[str, str] = {
            "pope_mohr": f"{DATAVERSE_BASE_URL}/api/access/datafile/{POPE_MOHR_FILE_ID}",
            "hill_ca": f"{DATAVERSE_BASE_URL}/api/access/datafile/{HILL_CA_FILE_ID}",
            "ritter_tolbert": f"{DATAVERSE_BASE_URL}/api/access/datafile/{RITTER_TOLBERT_FILE_ID}",
        }
        dv_shas: dict[str, str] = {}

        r_pm = client.get(dv_urls["pope_mohr"], timeout=timeout)
        r_pm.raise_for_status()
        dv_shas["AJPS_strategic_spending_original.tab"] = sha256(r_pm.content).hexdigest()
        pope_mohr_df = parse_pope_mohr_nc_tab(r_pm.content)
        if dataverse_sleep > 0 and transport is None:
            time.sleep(dataverse_sleep)

        r_hc = client.get(dv_urls["hill_ca"], timeout=timeout)
        r_hc.raise_for_status()
        dv_shas["election_finance_data.csv"] = sha256(r_hc.content).hexdigest()
        hill_ca_df = parse_hill_ca_csv(r_hc.content)
        if dataverse_sleep > 0 and transport is None:
            time.sleep(dataverse_sleep)

        r_rt = client.get(dv_urls["ritter_tolbert"], timeout=timeout)
        r_rt.raise_for_status()
        dv_shas["cea_with_components_2016_2018_2020.xls"] = sha256(r_rt.content).hexdigest()
        tmp_xls: Path | None = None
        try:
            ext = ".xlsx" if r_rt.content[:2] == b"PK" else ".xls"
            with tempfile.NamedTemporaryFile(
                dir=eff_raw_dir, prefix=".cea_", suffix=ext, delete=False
            ) as tf:
                tmp_xls = Path(tf.name)
                tf.write(r_rt.content)
            ritter_df = parse_ritter_tolbert_cea_xls(tmp_xls)
        finally:
            if tmp_xls is not None and tmp_xls.exists():
                tmp_xls.unlink(missing_ok=True)

    grants_df = (
        pd.DataFrame(grant_rows)
        .sort_values(
            ["funder_ein", "tax_year", "total_grant_usd", "grant_uid"],
            ascending=[True, True, False, True],
        )
        .reset_index(drop=True)
        if grant_rows
        else apply_arrow_schema(pd.DataFrame(), IRS_990_GRANTS_SCHEMA)
    )
    grants_df = apply_arrow_schema(
        project_allowlist_columns(grants_df, IRS_990_GRANTS_ALLOWLIST, strict=True),
        IRS_990_GRANTS_SCHEMA,
    )

    summary_df = (
        pd.DataFrame(summary_rows)
        .sort_values(["funder_ein", "tax_year", "object_id"])
        .reset_index(drop=True)
        if summary_rows
        else apply_arrow_schema(pd.DataFrame(), IRS_990_FUNDER_SUMMARY_SCHEMA)
    )
    summary_df = apply_arrow_schema(
        project_allowlist_columns(summary_df, IRS_990_FUNDER_SUMMARY_ALLOWLIST, strict=True),
        IRS_990_FUNDER_SUMMARY_SCHEMA,
    )

    # Fail-closed contract validation across all 5 tables BEFORE Parquet emission.
    validate_irs_990_grants(grants_df, valid_county_fips=valid_county_fips)
    validate_irs_990_funder_summary(summary_df)
    validate_pope_mohr_nc_spending(pope_mohr_df, valid_county_fips=valid_county_fips)
    validate_hill_ca_election_finance(hill_ca_df, valid_county_fips=valid_county_fips)
    validate_ritter_tolbert_cea_index(ritter_df, valid_county_fips=valid_county_fips)

    funder_usd = (
        {
            str(k): round(float(v), 2)
            for k, v in grants_df.groupby("funder_name", dropna=True)["total_grant_usd"]
            .sum()
            .items()
        }
        if not grants_df.empty
        else {}
    )

    irs_urls = [
        *pp_urls,
        *(IRS_INDEX_URL_TEMPLATE.format(year=y) for y in irs_index_years),
    ]

    grants_pq, _ = write_parquet_with_receipt(
        grants_df,
        eff_out_dir / "irs_990_election_grants_2021_2025.parquet",
        source_urls=irs_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=xml_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "funder_grant_totals_usd": funder_usd,
            "irs_batch_status_counts": batch_status_counts,
        },
    )
    verify_parquet_receipt(grants_pq)
    write_odcs_contract(
        build_odcs_contract_from_parquet(
            grants_pq, DATASET_SPECS["irs_990_election_grants_2021_2025"]
        ),
        grants_pq.with_suffix(".odcs.json"),
    )

    summary_pq, _ = write_parquet_with_receipt(
        summary_df,
        eff_out_dir / "irs_990_funder_filings_summary.parquet",
        source_urls=irs_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=xml_shas,
        extra_meta={"connector": CONNECTOR_NAME, "irs_batch_status_counts": batch_status_counts},
    )
    verify_parquet_receipt(summary_pq)
    write_odcs_contract(
        build_odcs_contract_from_parquet(
            summary_pq, DATASET_SPECS["irs_990_funder_filings_summary"]
        ),
        summary_pq.with_suffix(".odcs.json"),
    )

    pm_pq, _ = write_parquet_with_receipt(
        pope_mohr_df,
        eff_out_dir / "dataverse_pope_mohr_nc_spending.parquet",
        source_urls=[dv_urls["pope_mohr"]],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={
            "AJPS_strategic_spending_original.tab": dv_shas["AJPS_strategic_spending_original.tab"]
        },
        extra_meta={"connector": CONNECTOR_NAME, "doi": POPE_MOHR_DOI},
    )
    verify_parquet_receipt(pm_pq)
    write_odcs_contract(
        build_odcs_contract_from_parquet(pm_pq, DATASET_SPECS["dataverse_pope_mohr_nc_spending"]),
        pm_pq.with_suffix(".odcs.json"),
    )

    hc_pq, _ = write_parquet_with_receipt(
        hill_ca_df,
        eff_out_dir / "dataverse_hill_ca_election_finance.parquet",
        source_urls=[dv_urls["hill_ca"]],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={"election_finance_data.csv": dv_shas["election_finance_data.csv"]},
        extra_meta={"connector": CONNECTOR_NAME, "doi": HILL_CA_DOI},
    )
    verify_parquet_receipt(hc_pq)
    write_odcs_contract(
        build_odcs_contract_from_parquet(
            hc_pq, DATASET_SPECS["dataverse_hill_ca_election_finance"]
        ),
        hc_pq.with_suffix(".odcs.json"),
    )

    rt_pq, _ = write_parquet_with_receipt(
        ritter_df,
        eff_out_dir / "dataverse_ritter_tolbert_cea_index.parquet",
        source_urls=[dv_urls["ritter_tolbert"]],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={
            "cea_with_components_2016_2018_2020.xls": dv_shas[
                "cea_with_components_2016_2018_2020.xls"
            ]
        },
        extra_meta={"connector": CONNECTOR_NAME, "doi": RITTER_TOLBERT_DOI},
    )
    verify_parquet_receipt(rt_pq)
    write_odcs_contract(
        build_odcs_contract_from_parquet(
            rt_pq, DATASET_SPECS["dataverse_ritter_tolbert_cea_index"]
        ),
        rt_pq.with_suffix(".odcs.json"),
    )

    logger.success(
        f"Built IRS 990 grants ({len(grants_df)} rows across {len(summary_df)} filings) and "
        f"3 Dataverse panels (NC={len(pope_mohr_df)}, CA={len(hill_ca_df)}, CEA={len(ritter_df)})."
    )
    return Irs990AndDataverseBuildResult(
        paths=paths,
        grants_parquet_path=grants_pq,
        summary_parquet_path=summary_pq,
        pope_mohr_parquet_path=pm_pq,
        hill_ca_parquet_path=hc_pq,
        ritter_tolbert_parquet_path=rt_pq,
        grants_row_count=len(grants_df),
        summary_row_count=len(summary_df),
        pope_mohr_row_count=len(pope_mohr_df),
        hill_ca_row_count=len(hill_ca_df),
        ritter_tolbert_row_count=len(ritter_df),
        funder_grant_totals_usd=funder_usd,
        irs_batch_status_counts=batch_status_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Harvest post-2020 IRS 990 election grants and 3 Dataverse finance panels."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--hud-zip-county-parquet", type=Path, default=None)
    args = parser.parse_args(argv)
    build_irs_990_and_dataverse(
        args.data_dir,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        hud_zip_county_parquet=args.hud_zip_county_parquet,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DATAVERSE_BASE_URL",
    "DEFAULT_IRS_INDEX_YEARS",
    "ENTITY_GRAIN",
    "GT990_XML_URL_TEMPLATE",
    "HILL_CA_DOI",
    "HILL_CA_FINANCE_ALLOWLIST",
    "HILL_CA_FINANCE_SCHEMA",
    "IRS_990_FUNDER_SUMMARY_ALLOWLIST",
    "IRS_990_FUNDER_SUMMARY_SCHEMA",
    "IRS_990_GRANTS_ALLOWLIST",
    "IRS_990_GRANTS_SCHEMA",
    "IRS_INDEX_URL_TEMPLATE",
    "IRS_TEOS_ZIP_URL_TEMPLATE",
    "POPE_MOHR_DOI",
    "POPE_MOHR_NC_ALLOWLIST",
    "POPE_MOHR_NC_SCHEMA",
    "PROPUBLICA_ORG_URL_TEMPLATE",
    "RITTER_TOLBERT_CEA_ALLOWLIST",
    "RITTER_TOLBERT_CEA_SCHEMA",
    "RITTER_TOLBERT_DOI",
    "SUBDIR",
    "TARGET_FUNDER_EINS",
    "Irs990AndDataverseBuildResult",
    "build_irs_990_and_dataverse",
    "load_unique_zip_county_map",
    "main",
    "parse_hill_ca_csv",
    "parse_irs_990_xml_grants",
    "parse_pope_mohr_nc_tab",
    "parse_ritter_tolbert_cea_xls",
    "validate_hill_ca_election_finance",
    "validate_irs_990_funder_summary",
    "validate_irs_990_grants",
    "validate_pope_mohr_nc_spending",
    "validate_ritter_tolbert_cea_index",
]
