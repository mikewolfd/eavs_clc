"""Deterministic bitemporal state-specific precinct canonicalizer and non-geo quarantine engine.

Design invariants:
1. Bitemporal identity: every ``precinct_id_canonical`` embeds ``election_year`` so precincts
   across redistricting or renumbering cycles are never falsely equated via ``owl:sameAs``.
2. Mandatory non-geographic quarantine: administrative vote buckets (absentee, mail, one-stop,
   early voting, provisional, UOCAVA, countywide, central count, curbside, postal, federal-only,
   transfer/supplemental) are tagged ``is_geographic_precinct = False`` with an explicit
   ``non_geo_bucket_reason`` and canonical key prefix ``NONGEO:`` so they are never silently
   dropped and never falsely forced onto geographic polygons.
3. Place-name false-positive guards: real geographic place names such as ``CENTRAL VALLEY``,
   ``CENTRAL PRICE``, ``CENTRAL BELMONT``, ``ROCK CENTRAL``, ``CENTRAL HARNETT``,
   ``FEDERAL WAY``, and Henderson County NC's ``EV`` (Edneyville) are preserved as geographic.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

import pandas as pd

# Geographic place-name whitelist patterns that contain admin-adjacent words ("CENTRAL",
# "FEDERAL", "EARLY", "MAIL", etc.) but denote genuine geographic precincts.
_GEO_PLACE_GUARD_RE = re.compile(
    r"\b("
    r"CENTRAL\s+(?:VALLEY|PRICE|BELMONT|HARNETT|CITY|PARK|POINT|SQUARE|HILLS?|VIEW|PLAINS?|"
    r"LAKE|HEIGHTS|SCHOOL|HIGH|TOWN|VILLAGE|WARD|FORK|CREEK|RIVER|FALLS)|"
    r"ROCK\s+CENTRAL|"
    r"FEDERAL\s+(?:WAY|HEIGHTS|HILL|PARK|RESERVE)|"
    r"EARLYSVILLE|"
    r"MAIL\s+ROUTE"
    r")\b",
    re.IGNORECASE,
)

# Ordered non-geographic administrative bucket matchers: (reason, regex).
_NON_GEO_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "uocava_overseas_military",
        re.compile(r"\b(UOCAVA|OVERSEAS|MILITARY|FPCA|FWAB)\b", re.IGNORECASE),
    ),
    (
        "federal_only",
        re.compile(
            r"^(?:FEDERAL|FED)$|"
            r"\bFEDERAL[-_\s]+(?:ONLY|BALLOT|ABSENTEE|DISTRICT|VOTER|PRECINCT|WRITE)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "provisional",
        re.compile(
            r"\bPROVISIONAL\b|\bPROVSIONAL\b|^PROV(?:ISIONAL)?(?:[-_\s0-9]|$)|\bPROV\b",
            re.IGNORECASE,
        ),
    ),
    (
        "curbside",
        re.compile(r"\bCURBSIDE\b|^CURB(?:[-_\s0-9]|$)|\bCURB\b", re.IGNORECASE),
    ),
    (
        "absentee_mail",
        re.compile(
            r"\bABSENTEE\b|^ABSEN\w*$|^ABS(?:[-_\s]|$)|\bABS\b|"
            r"\b(?:BY\s+)?MAIL(?:\s+BALLOT|\s+IN|\s+ONLY|\s+VOTING)?\b|"
            r"\bPOSTAL\b|\bVBM\b|\bVOTE[-_\s]?BY[-_\s]?MAIL\b",
            re.IGNORECASE,
        ),
    ),
    (
        "early_voting_one_stop",
        re.compile(
            r"\bONE[-_\s]?STOP\b|^OS[-_\s0-9]|^OS$|\bEARLY[-_\s]?VOT\w*\b|\bEARLYVOTE\w*\b|"
            r"^EARLY(?:[-_\s0-9]|$)|\bEARLY\b|"
            r"^EV[-_\s]|[-_\s]EV$|^EV\d+$|^EV[A-Z]{2,}$",
            re.IGNORECASE,
        ),
    ),
    (
        "transfer_supplemental",
        re.compile(
            r"\bTRANSFER\b|^TRANS?\b|^TRAN(?:SFER)?(?:[-_\s0-9]|$)|"
            r"\bSUPPLEMENTAL\b|\bHAND[-_\s]?TO[-_\s]?EYE\b",
            re.IGNORECASE,
        ),
    ),
    (
        "countywide_central_admin",
        re.compile(
            r"\bCOUNTY[-_\s]?WIDE\b|\bSTATEWIDE\b|\bACCUM(?:ULATED)?\b|^BOE$|\bBOARD\s+OF\s+ELECTIONS\b|"
            r"^CENTRAL$|"
            r"\bCENTRAL[-_\s]+(?:COUNT|TAB\w*|ABSENTEE|BALLOT|PRECINCT|VOTING|SCAN|POLL|OFFICE|SITE|TALLY)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "unassigned_misc",
        re.compile(
            r"\bUNASSIGNED\b|^MISC(?:ELLANEOUS)?(?:[-_\s0-9]|$)|\bWRITE[-_\s]?IN\b|"
            r"^SPECIAL(?:[-_\s]+(?:BALLOT|PRECINCT|ADMIN))?$|^TOTAL$",
            re.IGNORECASE,
        ),
    ),
)

_LEAD_PREFIX_RE = re.compile(
    r"^(?:PRECINCT|PREC|PCT|VTD|ELECTION\s+DISTRICT|ED)[\s#:\-]+",
    re.IGNORECASE,
)
_WARD_PREC_RE = re.compile(
    r"^(?:WARD|WD|W)[\s.\-]*0*(\d+)[\s,\-/]+(?:PRECINCT|PREC|PCT|DIV(?:ISION)?|P|D)[\s.\-]*0*([A-Z0-9]+)$",
    re.IGNORECASE,
)
_SPACE_COLLAPSE_RE = re.compile(r"\s+")
_SLUG_RE = re.compile(r"[^A-Z0-9]+")
_PURE_DIGITS_RE = re.compile(r"^0*(\d+)$")
_MIAMIDADE_DEC_RE = re.compile(r"^0*(\d+)\.([A-Z0-9]+)$", re.IGNORECASE)
_FL_ZERO_ALPHA_RE = re.compile(r"^0+([A-Z][A-Z0-9]*)$", re.IGNORECASE)
_UT_COUNTY_PREFIX_RE = re.compile(r"^\d{2}([A-Z][A-Z0-9\-]+)(?::([A-Z0-9]+))?$", re.IGNORECASE)
_UT_COLON_SPLIT_RE = re.compile(r"^([A-Z0-9\-\s]+):([A-Z0-9]+)$", re.IGNORECASE)
_CA_VBM_SUFFIX_RE = re.compile(r"^(.+?)(_A|A)$", re.IGNORECASE)


@dataclass(frozen=True)
class CanonicalPrecinct:
    """Deterministic bitemporal canonical resolution for one raw precinct identifier."""

    election_year: int
    state_abbr: str
    county_fips_2022: str
    precinct_raw: str
    precinct_core: str
    sub_precinct_token: str | None
    precinct_id_canonical: str
    is_geographic_precinct: bool
    non_geo_bucket_reason: str | None
    canonicalizer_rule: str


def _normalize_county_fips_scalar(raw_fips: Any) -> str:
    text = str(raw_fips or "").strip()
    if text.endswith(".0"):
        text = text[:-2]
    digits = re.sub(r"\D", "", text)
    if not digits:
        return "00000"
    if len(digits) <= 5:
        return digits.zfill(5)
    return digits[:5]


def _slugify(text: str) -> str:
    slug = _SLUG_RE.sub("_", text.upper()).strip("_")
    return slug or "EMPTY"


def classify_non_geographic_bucket(
    precinct_raw: str,
    *,
    state_abbr: str = "",
    county_fips_2022: str = "",
) -> tuple[bool, str | None]:
    """Return ``(is_non_geo, reason)`` without falsely quarantining real geographic place names."""
    clean = _SPACE_COLLAPSE_RE.sub(" ", str(precinct_raw or "").strip())
    if not clean:
        return True, "unassigned_misc"
    upper = clean.upper()

    # Preserve verified geographic place names that contain admin-adjacent words.
    if _GEO_PLACE_GUARD_RE.search(upper):
        return False, None

    # Verified real NC geographic precinct: Henderson County (37089) "EV" = Edneyville.
    st = str(state_abbr).strip().upper()
    fips = _normalize_county_fips_scalar(county_fips_2022)
    if st == "NC" and upper == "EV" and fips in {"37089", "00000"}:
        return False, None

    # County-scoped NC administrative buckets verified against 2024 NC SBE GIS & voting modes:
    # - NC "PROVI" is provisional everywhere except Caswell County (37033) geographic Providence.
    # - Hoke County (37093) uses numeric GIS IDs ("01".."65"); bare "ROCKFISH" is a One-Stop
    #   Early Voting site (7,427 early votes, 0 Election Day votes).
    if st == "NC":
        if upper == "PROVI":
            if fips == "37033":
                return False, None
            return True, "provisional"
        if upper == "ROCKFISH" and fips == "37093":
            return True, "early_voting_one_stop"

    # County-scoped CA administrative sentinel bucket: Orange County (06059) 99999 / 99999A
    # (unallocated administrative returns with zero geometry in CA SWDB 2024 SRPREC GIS).
    if st == "CA" and fips == "06059" and upper in {"99999", "99999A"}:
        return True, "countywide_central_admin"

    for reason, pattern in _NON_GEO_PATTERNS:
        if pattern.search(upper):
            return True, reason
    return False, None


def _strip_county_prefix(token: str, county_fips_2022: str) -> tuple[str, bool]:
    """Strip explicit 5-digit county FIPS or 3-digit county code prefix when delimited."""
    if len(county_fips_2022) == 5 and county_fips_2022 != "00000":
        if token.startswith(f"{county_fips_2022}-") or token.startswith(f"{county_fips_2022}_"):
            return token[6:].strip(), True
        if token.startswith(county_fips_2022) and len(token) > 7 and token[5:].isalnum():
            return token[5:].strip(), True
    return token, False


def canonicalize_precinct(
    precinct_raw: Any,
    *,
    state_abbr: str,
    county_fips_2022: str,
    election_year: int,
    strip_ca_vbm_suffix: bool = True,
) -> CanonicalPrecinct:
    """Canonicalize one raw precinct string into a bitemporal ``precinct_id_canonical``.

    Parameters
    ----------
    precinct_raw:
        Raw precinct string from returns or GIS layers.
    state_abbr:
        Two-letter USPS state abbreviation (e.g. ``"CA"``, ``"FL"``, ``"NC"``, ``"PA"``, ``"UT"``).
    county_fips_2022:
        5-digit county FIPS code.
    election_year:
        Election vintage year (baked into ``precinct_id_canonical`` for bitemporal safety).
    strip_ca_vbm_suffix:
        When True (default), strips CA SWDB ``SVPREC`` trailing ``_A`` or single ``A`` VBM
        split suffix when canonicalizing onto geographic ``SRPREC`` keys (recording
        ``sub_precinct_token="A"``). Set False when canonicalizing GIS ``SRPREC`` polygons
        so legitimate ``SRPREC`` codes ending in ``A`` (e.g. LA ``5150001A``) stay intact.
    """
    st = str(state_abbr).strip().upper()
    fips = _normalize_county_fips_scalar(county_fips_2022)
    year = int(election_year)
    raw = str("" if precinct_raw is None else precinct_raw).strip()
    norm = _SPACE_COLLAPSE_RE.sub(" ", raw).upper()

    is_non_geo, reason = classify_non_geographic_bucket(norm, state_abbr=st, county_fips_2022=fips)
    if is_non_geo:
        slug = _slugify(norm)
        return CanonicalPrecinct(
            election_year=year,
            state_abbr=st,
            county_fips_2022=fips,
            precinct_raw=raw,
            precinct_core=f"NONGEO:{slug}",
            sub_precinct_token=None,
            precinct_id_canonical=f"{year}:{st}:{fips}:NONGEO:{slug}",
            is_geographic_precinct=False,
            non_geo_bucket_reason=reason,
            canonicalizer_rule=f"nongeo_{reason}",
        )

    token = _LEAD_PREFIX_RE.sub("", norm).strip()
    token, stripped_county = _strip_county_prefix(token, fips)
    sub_token: str | None = None
    rule = "generic_normalize"

    # State-specific deterministic canonicalization rules
    if st == "PA":
        m_wp = _WARD_PREC_RE.match(token)
        if m_wp:
            w_num, d_tok = int(m_wp.group(1)), m_wp.group(2).lstrip("0") or "0"
            core = f"W{w_num}-P{d_tok}"
            rule = "pa_ward_division_normalize"
        else:
            m_dig = _PURE_DIGITS_RE.match(token)
            if m_dig:
                core = str(int(m_dig.group(1)))
                rule = "pa_strip_leading_zeros"
            else:
                core = token
                rule = "pa_alphanumeric_preserve"

    elif st == "CA":
        core = token
        if stripped_county:
            rule = "ca_strip_county_fips_prefix"
        if strip_ca_vbm_suffix:
            m_vbm = _CA_VBM_SUFFIX_RE.match(core)
            if m_vbm and len(m_vbm.group(1)) >= 2:
                core = m_vbm.group(1)
                sub_token = "A"
                rule = "ca_svprec_strip_vbm_suffix"
        else:
            rule = "ca_srprec_preserve"

    elif st == "FL":
        m_dec = _MIAMIDADE_DEC_RE.match(token)
        m_za = _FL_ZERO_ALPHA_RE.match(token)
        m_dig = _PURE_DIGITS_RE.match(token)
        if m_dec:
            core = str(int(m_dec.group(1)))
            sub_token = m_dec.group(2).upper()
            rule = "fl_decimal_subprecinct_parent"
        elif m_za:
            # Unifies Census BAF "00A001" with Broward GIS/MEDSL "A001".
            core = m_za.group(1).upper()
            rule = "fl_strip_leading_zeros_alnum"
        elif m_dig:
            # Unifies FL Official "051" / Census BAF "000005" with Miami-Dade GIS "51"/"5".
            core = str(int(m_dig.group(1)))
            rule = "fl_strip_leading_zeros_numeric"
        else:
            core = token
            rule = "fl_alphanumeric_preserve"

    elif st == "NC":
        # Preserve NC SBE hyphenated precinct IDs (e.g. Wake "01-05", Cabarrus "02-10") and
        # zero-padded alphanumeric county codes ("0003" in Stanly/Burke, "PR07" in Harnett).
        core = _SPACE_COLLAPSE_RE.sub(" ", token).strip()
        if "-" in core:
            core = re.sub(r"\s*-\s*", "-", core)
            rule = "nc_preserve_hyphenated_precinct"
        else:
            rule = "nc_sbe_prec_id_preserve"

    elif st == "UT":
        # Normalize UT VISTA IDs ("01ML02:1" -> "ML02", sub "1") and MEDSL ("HYR05:I", "CC 25").
        m_pref = _UT_COUNTY_PREFIX_RE.match(token)
        m_col = _UT_COLON_SPLIT_RE.match(token)
        if m_pref:
            core = m_pref.group(1).replace(" ", "")
            sub_token = m_pref.group(2)
            rule = "ut_vista_strip_county_prefix"
        elif m_col:
            core = m_col.group(1).replace(" ", "")
            sub_token = m_col.group(2)
            rule = "ut_split_subprecinct_colon"
        else:
            core = token.replace(" ", "")
            rule = "ut_compact_alphanumeric"

    else:
        m_wp = _WARD_PREC_RE.match(token)
        m_dig = _PURE_DIGITS_RE.match(token)
        if m_wp:
            w_num, p_tok = int(m_wp.group(1)), m_wp.group(2).lstrip("0") or "0"
            core = f"W{w_num}-P{p_tok}"
            rule = "generic_ward_precinct_normalize"
        elif m_dig:
            core = str(int(m_dig.group(1)))
            rule = "generic_strip_leading_zeros"
        else:
            core = token
            rule = "generic_strip_county_prefix" if stripped_county else "generic_normalize"

    return CanonicalPrecinct(
        election_year=year,
        state_abbr=st,
        county_fips_2022=fips,
        precinct_raw=raw,
        precinct_core=core,
        sub_precinct_token=sub_token,
        precinct_id_canonical=f"{year}:{st}:{fips}:{core}",
        is_geographic_precinct=True,
        non_geo_bucket_reason=None,
        canonicalizer_rule=rule,
    )


def canonicalize_precincts_df(
    df: pd.DataFrame,
    *,
    precinct_col: str,
    state_abbr: str,
    county_fips_col: str,
    election_year: int,
    strip_ca_vbm_suffix: bool = True,
) -> pd.DataFrame:
    """Vector-friendly wrapper adding canonical precinct columns to a DataFrame."""
    records = [
        canonicalize_precinct(
            raw_p,
            state_abbr=state_abbr,
            county_fips_2022=str(fips),
            election_year=election_year,
            strip_ca_vbm_suffix=strip_ca_vbm_suffix,
        )
        for raw_p, fips in zip(df[precinct_col].tolist(), df[county_fips_col].tolist(), strict=True)
    ]
    out = df.copy()
    out["election_year"] = int(election_year)
    out["precinct_raw"] = [r.precinct_raw for r in records]
    out["precinct_core"] = [r.precinct_core for r in records]
    out["sub_precinct_token"] = [r.sub_precinct_token for r in records]
    out["precinct_id_canonical"] = [r.precinct_id_canonical for r in records]
    out["is_geographic_precinct"] = [r.is_geographic_precinct for r in records]
    out["non_geo_bucket_reason"] = [r.non_geo_bucket_reason for r in records]
    out["canonicalizer_rule"] = [r.canonicalizer_rule for r in records]
    return out
