"""Decides which election grants went to governments, and finds each one's county by its name."""

from __future__ import annotations

from collections.abc import Mapping
import re

import pandas as pd

from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import clean_opt_str_scalar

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
_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")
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
    r"(?:COUNTY|LOCAL|MUNICIPAL|CITY|TOWN|STATE)\s+GOVERNMENT|"
    # State election offices. Tax filings cut long names at 35 characters.
    r"DEPARTMENT\s+OF\s+STATE(?:DIVISION)?|SECRETARY\s+OF\s+(?:THE\s+)?(?:STA(?:TE)?|COMMONWEALTHS?)|"
    r"STATE\s+BOARD\s+OF\s+ELECT|STATE\s+ELECTION\s+COMMI|"
    r"OFFICE\s+OF\s+THE\s+(?:MINNESOTA\s+)?SECRETARY)\b",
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
