"""Statutory and judicial citation parser built on eyecite v2.7.8 + citeurl + shorthand aliases.

Normalizes state-practitioner statutory shorthands (e.g., ``A.R.S.``, ``O.C.G.A.``, ``N.R.S.``,
``25 P.S.``, ``MCL``, ``RCW``, ``K.S.A.``, ``C.R.S.``, ``10 ILCS``, ``G.S.``, ``N.J.S.A.``,
``NMSA 1978``, ``ORS``, ``SDCL``, ``RSA``, ``RSMo``, ``MCA``, ``17 V.S.A.``, ``21-A M.R.S.``,
``26 O.S.``, ``W.S.``) into Bluebook statutory forms before running ``eyecite`` (backed by
``reporters-db`` ``laws.json`` covering 51/51 jurisdictions) and ``citeurl`` URL resolution.

Tracks parser provenance transparently (``eyecite``, ``eyecite+alias``, ``eyecite+citeurl``,
``citeurl``, ``structured_statute_regex``, or ``unparsed``) and never inflates narrative prose
entries lacking a statutory or case citation.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache
import importlib.metadata
import re
from typing import Any

import citeurl
import eyecite
from eyecite.models import FullCaseCitation, FullLawCitation

# ~40 practitioner shorthand -> Bluebook statutory normalization patterns (order-sensitive).
# Every entry maps real state election-code shorthand onto forms recognized by eyecite/citeurl.
PRACTITIONER_SHORTHAND_ALIASES: tuple[tuple[re.Pattern[str], str], ...] = (
    # Arizona
    (re.compile(r"\bA\.R\.S\.\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "Ariz. Rev. Stat. Ann. § "),
    # Georgia
    (re.compile(r"\bO\.C\.G\.A\.\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "Ga. Code Ann. § "),
    # Nevada
    (re.compile(r"\bN\.?R\.?S\.?\s*(?:§§?\s*)?(?=\d)"), "Nev. Rev. Stat. § "),
    # Colorado
    (re.compile(r"\bC\.R\.S\.\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "Colo. Rev. Stat. § "),
    # Hawaii
    (re.compile(r"\bH\.?R\.?S\.?\s*(?:§§?\s*)?(?=\d)"), "Haw. Rev. Stat. § "),
    (
        re.compile(r"\bHaw\.\s+Rev\.\s+Stat\.\s+ch\.\s*(\d+)", re.IGNORECASE),
        r"Haw. Rev. Stat. § \1",
    ),
    # Indiana
    (re.compile(r"\bI\.?C\.?\s+(?=\d+-\d+)"), "Ind. Code § "),
    (re.compile(r"\bInd\.\s+Code\s+ch\.\s*(\d+-\d+-\d+)", re.IGNORECASE), r"Ind. Code § \1"),
    # Kansas
    (
        re.compile(r"\bK\.S\.A\.\s*(?:Supp\.\s*\d{4},?\s*)?(?:§§?\s*)?(?=\d)", re.IGNORECASE),
        "Kan. Stat. Ann. § ",
    ),
    # Kentucky
    (
        re.compile(r"\bKy\.\s+Rev\.\s+Stat\.(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"),
        "Ky. Rev. Stat. Ann. § ",
    ),
    (re.compile(r"\bK\.?R\.?S\.?\s*(?:§§?\s*)?(?=\d)"), "Ky. Rev. Stat. Ann. § "),
    # Louisiana
    (
        re.compile(r"\bLa\.\s+Rev\.\s+Stat\.(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"),
        "La. Stat. Ann. § ",
    ),
    (re.compile(r"\bLa\.\s+R\.S\.\s*(?:§§?\s*)?(?=\d)"), "La. Stat. Ann. § "),
    # Michigan
    (re.compile(r"\bM\.?C\.?L\.?A?\.?\s*(?:§§?\s*)?(?=\d)"), "Mich. Comp. Laws § "),
    # Minnesota
    (re.compile(r"\bMinn\.\s+Stat\.(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"), "Minn. Stat. Ann. § "),
    # Missouri
    (re.compile(r"\bRSMo\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "Mo. Rev. Stat. § "),
    # Montana
    (re.compile(r"\bM\.?C\.?A\.?\s*(?:§§?\s*)?(?=\d+-\d+)"), "Mont. Code Ann. § "),
    # North Carolina
    (re.compile(r"\b(?:N\.C\.\s*)?G\.S\.\s*(?:§§?\s*)?(?=\d)"), "N.C. Gen. Stat. § "),
    # New Hampshire
    (re.compile(r"\b(?:N\.H\.\s*)?RSA\s*(?:§§?\s*)?(?=\d)"), "N.H. Rev. Stat. Ann. § "),
    (
        re.compile(r"\bN\.H\.\s+Rev\.\s+Stat\.(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"),
        "N.H. Rev. Stat. Ann. § ",
    ),
    # New Jersey
    (re.compile(r"\bN\.J\.S\.A\.\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "N.J. Stat. Ann. § "),
    # New Mexico
    (re.compile(r"\bNMSA\s+1978,?\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "N.M. Stat. Ann. § "),
    (re.compile(r"\bN\.M\.\s+Stat\.(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"), "N.M. Stat. Ann. § "),
    # Ohio
    (
        re.compile(r"\bOhio\s+Rev\.\s+Code(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"),
        "Ohio Rev. Code Ann. § ",
    ),
    (re.compile(r"\bO\.R\.C\.\s*(?:§§?\s*)?(?=\d)"), "Ohio Rev. Code Ann. § "),
    # Oklahoma
    (
        re.compile(r"\b(\d+)\s+O\.S\.(?:\s+Supp\.\s*\d{4})?,?\s*(?:§§?\s*)?(?=\d)"),
        r"Okla. Stat. tit. \1, § ",
    ),
    # Oregon
    (re.compile(r"\bO\.?R\.?S\.?\s*(?:§§?\s*)?(?=\d)"), "Or. Rev. Stat. § "),
    # Pennsylvania
    (
        re.compile(r"\b(\d+)\s+P\.S\.\s*(?:§§?\s*)?(?=\d)"),
        r"Pa. Stat. and Cons. Stat. Ann. tit. \1, § ",
    ),
    (
        re.compile(r"\b(\d+)\s+Pa\.\s*C\.S\.A?\.?\s*(?:§§?\s*)?(?=\d)"),
        r"Pa. Cons. Stat. tit. \1, § ",
    ),
    # Rhode Island
    (
        re.compile(r"\bR\.I\.\s+Gen\.\s+Laws(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"),
        "R.I. Gen. Laws Ann. § ",
    ),
    (
        re.compile(r"\bR\.I\.\s+Gen\.\s+Laws(?!\s+Ann\.)\s+ch\.\s*"),
        "R.I. Gen. Laws Ann. ch. ",
    ),
    # South Carolina
    (re.compile(r"\bS\.C\.\s+Code(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"), "S.C. Code Ann. § "),
    # South Dakota
    (re.compile(r"\bSDCL\s*(?:§§?\s*)?(?=\d)", re.IGNORECASE), "S.D. Codified Laws § "),
    # Texas
    (
        re.compile(r"\bTex\.\s+Elec\.\s+Code(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"),
        "Tex. Elec. Code Ann. § ",
    ),
    # Virginia
    (re.compile(r"\bVa\.\s+Code(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"), "Va. Code Ann. § "),
    # Vermont
    (re.compile(r"\b(\d+)\s+V\.S\.A\.\s*(?:§§?\s*)?(?=\d)"), r"Vt. Stat. Ann. tit. \1, § "),
    # Maine
    (
        re.compile(r"\b([0-9A-Za-z-]+)\s+M\.R\.S\.A?\.?\s*(?:§§?\s*)?(?=\d)"),
        r"Me. Rev. Stat. Ann. tit. \1, § ",
    ),
    (
        re.compile(
            r"\bMe\.\s+Rev\.\s+Stat\.(?!\s+Ann\.)\s+tit\.\s*([0-9A-Za-z-]+),?\s*(?:§§?\s*)?(?=\d)"
        ),
        r"Me. Rev. Stat. Ann. tit. \1, § ",
    ),
    # Delaware
    (
        re.compile(r"\b(\d+)\s+Del\.\s*C\.\s*(?:§§?\s*)?(?=\d)"),
        r"Del. Code Ann. tit. \1, § ",
    ),
    (
        re.compile(r"\b(\d+)\s+Del\.\s*C\.\s+ch\.\s*"),
        r"Del. Code Ann. tit. \1, ch. ",
    ),
    (
        re.compile(r"\bDel\.\s+Code(?!\s+Ann\.)\s+tit\.\s*(\d+),?\s*(?:§§?\s*)?(?=\d)"),
        r"Del. Code Ann. tit. \1, § ",
    ),
    # Maryland
    (
        re.compile(r"\bMd\.\s+Code(?!\s+Ann\.),\s*Elec\.\s+Law\s*(?:§§?\s*)?(?=\d)"),
        "Md. Code Ann., Elec. Law § ",
    ),
    # Massachusetts
    (
        re.compile(r"\bG\.L\.\s+c\.\s*(\d+),?\s*(?:§§?\s*)?(?=\d)"),
        r"Mass. Gen. Laws ch. \1, § ",
    ),
    (
        re.compile(r"\bMass\.\s+Gen\.\s+Laws(?!\s+Ann\.)\s+ch\.\s*(\d+),?\s*(?:§§?\s*)?(?=\d)"),
        r"Mass. Gen. Laws Ann. ch. \1, § ",
    ),
    # Washington
    (re.compile(r"\bRev\.\s+Code\s+Wash\.\s*(?:§§?\s*)?(?=\d)"), "Wash. Rev. Code § "),
    (re.compile(r"\bR\.?C\.?W\.?\s*(?:§§?\s*)?(?=\d)"), "Wash. Rev. Code § "),
    # Wyoming
    (re.compile(r"\bWyo\.\s+Stat\.(?!\s+Ann\.)\s*(?:§§?\s*)?(?=\d)"), "Wyo. Stat. Ann. § "),
    (re.compile(r"\bW\.S\.\s*(?:§§?\s*)?(?=\d)"), "Wyo. Stat. Ann. § "),
    # Illinois
    (re.compile(r"\b(\d+)\s+ILCS\s+"), r"\1 Ill. Comp. Stat. "),
    # Double section mark cleanup so eyecite sees clean single section symbol
    (re.compile(r"§§\s*"), "§ "),
    # Replace Unicode dashes inside citation ranges with ASCII hyphens for parser consistency
    (re.compile(r"[\u2013\u2014]"), "-"),
)

# Structured legal-citation patterns for genuine statutory, constitutional, regulatory, and
# session-law references that eyecite/citeurl miss due to alphanumeric section IDs or session-law
# syntax (e.g., 20A-2-204, 17-9.1-7, Ark. Const. amend. 51, Conn. Pub. Act 23-5, D.C. Law 23-36).
_STRUCTURED_STATUTE_PATTERNS: tuple[re.Pattern[str], ...] = (
    # State codified statutes with explicit code name + title/chapter/section
    re.compile(
        r"\b(?:[A-Z][A-Za-z.']+\s+){1,4}(?:Code|Stat\.|Laws|Comp\.\s+Laws|Rev\.\s+Stat\.)"
        r"(?:\s+Ann\.)?(?:,\s*[A-Za-z.\s]{2,25})?"
        r"(?:\s+(?:tit\.|ch\.)\s*[0-9A-Za-z-]+,?)?"
        r"(?:\s*§+\s*[0-9A-Za-z.:/-]+|\s+ch\.\s*[0-9A-Za-z-]+)",
    ),
    # State or federal constitution articles / amendments / sections
    re.compile(
        r"\b(?:U\.S\.|[A-Z][A-Za-z.]{1,12})\s+Const\.?\s+"
        r"(?:art\.?\s*[IVXLCDM0-9]+|amend\.?\s*[IVXLCDM0-9]+)"
        r"(?:,?\s*§+\s*[0-9A-Za-z()-]+)?",
        re.IGNORECASE,
    ),
    # Session laws, public acts, D.C. Laws/Acts, N.J. P.L., N.C. S.L., N.Y. L., Mass. St., S.C. Acts
    re.compile(
        r"\b(?:"
        r"D\.C\.\s+(?:Law|Act)\s+\d+-\d+"
        r"|[A-Z][A-Za-z.]+\s+Pub\.\s+Act\s+\d+-\d+"
        r"|P\.L\.\s*\d{4},?\s*c\.\s*\d+"
        r"|S\.L\.\s*\d{4}-\d+"
        r"|St\.\s*\d{4},?\s*c\.\s*\d+"
        r"|L\.\s*\d{4},?\s*ch\.\s*\d+"
        r"|\d{4}\s+[A-Z][A-Za-z.]+\s+(?:Acts|Sess\.\s+Laws|Laws|Stat\.)"
        r"(?:\s+(?:No\.|ch\.)\s*[0-9A-Za-z-]+|\s+[0-9A-Za-z-]+)"
        r"|\d{4}\s+Wis\.\s+Act\s+\d+"
        r"|Act\s+\d+(?:,\s*SLH\s*\d{4}|\s+of\s+\d{4})"
        r"|Acts\s+\d{4},\s*No\.\s*\d+"
        r"|(?:H\.B\.|S\.B\.|A\.B\.|S\.F\.|H\.F\.)\s*\d+[\w-]*"
        r")",
    ),
    # State administrative codes & executive orders
    re.compile(
        r"\b(?:"
        r"[A-Z][a-z.]+\s+Admin\.\s+Code\s+r\.?\s*[0-9A-Za-z.-]+"
        r"|\d+\s+(?:CCR|KAR|AAC|GAR|MAC|NAC|NMAC|NYCRR|Pa\.\s*Code|TAC)\s+[0-9A-Za-z.:/-]+"
        r"|[A-Z][a-z.]+\s+Comp\.\s+R\.\s*&\s*Regs\.\s*[0-9A-Za-z.-]+"
        r"|[A-Z][a-z.]+\s+Exec\.\s+Order\s+No\.\s*[0-9A-Za-z-]+"
        r")",
    ),
    # Federal or state court case captions with docket numbers (e.g. X v. Y, No. 20-1234)
    re.compile(
        r"\b[A-Z][A-Za-z0-9.&'\s-]{1,50}\s+v\.\s+[A-Z][A-Za-z0-9.&'\s-]{1,50},?\s+No\.\s*[0-9A-Za-z:.-]+",
    ),
)

# Heuristic to identify narrative-only strings that genuinely lack any legal citation
# (used strictly for diagnostic reporting, NEVER to fake parsed=True).
_PROSE_ONLY_PREFIX_RE = re.compile(
    r"^(?:no\s+(?:express|state|automatic|drop|online)|[A-Z][a-z]+(?:\s+[A-Z][a-z]+)?:\s+no\s+)",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ParsedCitationResult:
    """Normalized citation extraction result for one raw citation text."""

    raw_text: str | None
    normalized_primary: str | None
    all_parsed: tuple[str, ...]
    parser: str
    parsed_flag: bool
    citation_url: str | None
    all_urls: tuple[str, ...]
    raw_eyecite_hit: bool
    eyecite_or_citeurl_hit: bool


@lru_cache(maxsize=1)
def _get_citator() -> citeurl.Citator:
    return citeurl.Citator()


def normalize_shorthand_text(text: str) -> str:
    """Apply state-practitioner statutory shorthand normalization aliases."""
    out = text
    for pattern, repl in PRACTITIONER_SHORTHAND_ALIASES:
        out = pattern.sub(repl, out)
    # Collapse duplicate section symbols introduced if input already had §
    out = re.sub(r"§\s*§+", "§", out)
    return out


def _extract_eyecite_cites(text: str) -> list[str]:
    found: list[str] = []
    for cite in eyecite.get_citations(text):
        if isinstance(cite, (FullLawCitation, FullCaseCitation)):
            val = " ".join(cite.matched_text().split())
            if val and val not in found:
                found.append(val)
    return found


def _extract_citeurl_cites(text: str) -> tuple[list[str], list[str]]:
    citator = _get_citator()
    cites: list[str] = []
    urls: list[str] = []
    for item in citator.list_cites(text):
        txt = " ".join(str(item.text).split())
        if txt and txt not in cites:
            cites.append(txt)
        url = str(item.URL).strip() if item.URL else ""
        if url and url not in urls:
            urls.append(url)
    return cites, urls


def _extract_structured_fallback(text: str) -> list[str]:
    found: list[str] = []
    for pat in _STRUCTURED_STATUTE_PATTERNS:
        for match in pat.finditer(text):
            val = " ".join(match.group(0).split()).rstrip(",.;")
            if val and val not in found:
                found.append(val)
    return found


def parse_legal_citations(raw_text: str | None) -> ParsedCitationResult:
    """Parse statutory and case citations using eyecite + alias map + citeurl."""
    if raw_text is None:
        return ParsedCitationResult(None, None, (), "none", False, None, (), False, False)
    cleaned = " ".join(str(raw_text).split())
    if not cleaned:
        return ParsedCitationResult(None, None, (), "none", False, None, (), False, False)

    norm_text = normalize_shorthand_text(cleaned)
    raw_ec = _extract_eyecite_cites(cleaned)
    alias_ec = _extract_eyecite_cites(norm_text) if norm_text != cleaned else raw_ec

    cu_raw_cites, cu_raw_urls = _extract_citeurl_cites(cleaned)
    if norm_text != cleaned:
        cu_norm_cites, cu_norm_urls = _extract_citeurl_cites(norm_text)
    else:
        cu_norm_cites, cu_norm_urls = cu_raw_cites, cu_raw_urls

    urls: list[str] = []
    for u in cu_norm_urls + cu_raw_urls:
        if u not in urls:
            urls.append(u)

    merged: list[str] = []
    for item in alias_ec + raw_ec + cu_norm_cites + cu_raw_cites:
        if item not in merged:
            merged.append(item)

    raw_ec_hit = bool(raw_ec)

    if merged:
        if raw_ec and (cu_norm_cites or cu_raw_cites):
            parser = "eyecite+citeurl"
        elif raw_ec:
            parser = "eyecite"
        elif alias_ec and (cu_norm_cites or cu_raw_cites):
            parser = "eyecite+alias+citeurl"
        elif alias_ec:
            parser = "eyecite+alias"
        else:
            parser = "citeurl"
        return ParsedCitationResult(
            raw_text=cleaned,
            normalized_primary=merged[0],
            all_parsed=tuple(merged),
            parser=parser,
            parsed_flag=True,
            citation_url=urls[0] if urls else None,
            all_urls=tuple(urls),
            raw_eyecite_hit=raw_ec_hit,
            eyecite_or_citeurl_hit=True,
        )

    fallback = _extract_structured_fallback(norm_text)
    if fallback:
        return ParsedCitationResult(
            raw_text=cleaned,
            normalized_primary=fallback[0],
            all_parsed=tuple(fallback),
            parser="structured_statute_regex",
            parsed_flag=True,
            citation_url=urls[0] if urls else None,
            all_urls=tuple(urls),
            raw_eyecite_hit=False,
            eyecite_or_citeurl_hit=False,
        )

    return ParsedCitationResult(
        raw_text=cleaned,
        normalized_primary=None,
        all_parsed=(),
        parser="unparsed",
        parsed_flag=False,
        citation_url=None,
        all_urls=(),
        raw_eyecite_hit=False,
        eyecite_or_citeurl_hit=False,
    )


def summarize_citation_parse_metrics(
    records: Sequence[tuple[str, ParsedCitationResult]],
    *,
    statutory_source_types: frozenset[str] = frozenset(
        {"statute", "constitution", "ballot_measure"}
    ),
) -> dict[str, Any]:
    """Compute honest parse-rate diagnostics for receipts and the >= 95% statutory gate."""
    total_non_null = 0
    total_parsed = 0
    stat_non_null = 0
    stat_parsed = 0
    stat_raw_eyecite = 0
    stat_eyecite_citeurl = 0
    stat_prose_only = 0
    parser_counts: dict[str, int] = {}
    unparsed_statutory_samples: list[str] = []

    for source_type, res in records:
        if res.raw_text is None:
            continue
        total_non_null += 1
        parser_counts[res.parser] = parser_counts.get(res.parser, 0) + 1
        if res.parsed_flag:
            total_parsed += 1
        if source_type in statutory_source_types:
            stat_non_null += 1
            if res.parsed_flag:
                stat_parsed += 1
            else:
                if _PROSE_ONLY_PREFIX_RE.search(res.raw_text):
                    stat_prose_only += 1
                if len(unparsed_statutory_samples) < 20:
                    unparsed_statutory_samples.append(res.raw_text[:140])
            if res.raw_eyecite_hit:
                stat_raw_eyecite += 1
            if res.eyecite_or_citeurl_hit:
                stat_eyecite_citeurl += 1

    stat_excl_prose = max(stat_non_null - stat_prose_only, 0)
    return {
        "eyecite_version": importlib.metadata.version("eyecite"),
        "citeurl_version": importlib.metadata.version("citeurl"),
        "shorthand_alias_count": len(PRACTITIONER_SHORTHAND_ALIASES),
        "total_non_null_citations": total_non_null,
        "total_parsed_citations": total_parsed,
        "overall_parse_rate": round(total_parsed / total_non_null, 4) if total_non_null else None,
        "statutory_non_null_citations": stat_non_null,
        "statutory_parsed_citations": stat_parsed,
        "statutory_parse_rate": round(stat_parsed / stat_non_null, 4) if stat_non_null else None,
        "statutory_raw_eyecite_rate": round(stat_raw_eyecite / stat_non_null, 4)
        if stat_non_null
        else None,
        "statutory_eyecite_alias_citeurl_rate": round(stat_eyecite_citeurl / stat_non_null, 4)
        if stat_non_null
        else None,
        "statutory_narrative_only_unparsed_count": stat_prose_only,
        "statutory_parse_rate_excl_narrative": round(stat_parsed / stat_excl_prose, 4)
        if stat_excl_prose
        else None,
        "parser_breakdown": dict(sorted(parser_counts.items())),
        "unparsed_statutory_samples": unparsed_statutory_samples,
    }
