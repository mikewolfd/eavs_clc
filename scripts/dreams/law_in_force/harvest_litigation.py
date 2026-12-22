"""Litigation harvesters for Dream #1 (Purcell & Shadow Docket Litigation Engine).

Harvests, normalizes, and enforces strict disk-budget stream-and-shred guardrails (>= 21.5 GiB
free) across six live zero-auth judicial sources:

1. Democracy Docket WP-JSON (~1,250 election cases, 2019-2026, Purcell mentions & order PDFs)
2. Stanford/MIT Healthy Elections 2020 COVID Case Tracker (628 structured 2020 cases)
3. Supreme Court Database (SCDB 2026_01, strict UTF-8 & 53-column contract) voting/VRA/ballot/
   reapportionment + Purcell landmarks (delegates to ``spicy_docs.sources.scdb`` when installed)
4. Federal Judicial Center (FJC) Integrated Database civil cases filtered to NOS == 441
   (Civil Rights: Voting), stream-and-shredding the 333 MB zip inside ``try/finally``
5. SCOTUS Shadow Docket Database v2.0 (doi:10.7910/DVN/89VEX8, 278 MB CSV streamed strictly
   in memory with ZERO raw write to disk -> filtered election/Purcell orders + annual rollup)
6. CourtListener citation network citing Purcell v. Gonzalez (549 U.S. 1) + 17 voting-rights
   Supreme Court landmarks (reuses verified local CourtListener Parquets when present; delegates
   S3 streaming to ``spicy_docs.sources.courtlistener`` when installed, with a lean multi-stream
   bzip2 + RFC-4180 CSV standalone fallback)
"""

from __future__ import annotations

import bz2
from collections.abc import Iterator
import csv
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
import html
import io
from pathlib import Path
import posixpath
import re
import shutil
import tempfile
import time
from typing import Any
from urllib.parse import urlsplit
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow.compute as pc
import pyarrow.dataset as ds

from companions.common import normalize_state_abbr
from companions.litigation.courtlistener import resolve_court_geography
from companions.litigation.purcell_shadow_docket import (
    CL_PURCELL_CITATIONS_SCHEMA,
    PURCELL_CASES_SCHEMA,
    SHADOW_ANNUAL_SUMMARY_SCHEMA,
    SHADOW_ELECTIONS_SCHEMA,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

try:
    from ._text_helpers import STATE_NAME_TO_ABBR, sanitize_ascii_dashes
except ImportError:
    from _text_helpers import STATE_NAME_TO_ABBR, sanitize_ascii_dashes

MIN_FREE_DISK_GIB_W7A: float = 21.5

DD_API_BASE: str = "https://www.democracydocket.com/wp-json/wp/v2"
HE_HOME_URL: str = "https://healthyelections-case-tracker.stanford.edu/"
HE_AJAX_URL: str = "https://healthyelections-case-tracker.stanford.edu/ajax.json"
SCDB_ZIP_URL: str = (
    "http://scdb.wustl.edu/_brickFiles/2026_01/SCDB_2026_01_caseCentered_Citation.csv.zip"
)
SCDB_EDITION_KEY: str = "modern_case_centered"
SCDB_2026_01_MEMBER_NAME: str = "SCDB_2026_01_caseCentered_Citation.csv"
SCDB_2026_01_EXPECTED_ZIP_SHA256: str = (
    "4d8f34d56363f8c140917bb556c530ee120aaaed6ed564a27866c0e5155e73f7"
)
SCDB_MAX_ZIP_BYTES: int = 16 * 1024 * 1024
SCDB_MAX_CSV_BYTES: int = 128 * 1024 * 1024
SCDB_MAX_RECORDS: int = 500_000
SCDB_CASE_CENTERED_HEADERS: tuple[str, ...] = tuple(
    (
        "caseId docketId caseIssuesId voteId dateDecision decisionType usCite sctCite ledCite "
        "lexisCite term naturalCourt chief docket caseName dateArgument dateRearg petitioner "
        "petitionerState respondent respondentState jurisdiction adminAction adminActionState "
        "threeJudgeFdc caseOrigin caseOriginState caseSource caseSourceState lcDisagreement "
        "certReason lcDisposition lcDispositionDirection declarationUncon caseDisposition "
        "caseDispositionUnusual partyWinning precedentAlteration voteUnclear issue issueArea "
        "decisionDirection decisionDirectionDissent authorityDecision1 authorityDecision2 "
        "lawType lawSupp lawMinor majOpinWriter majOpinAssigner splitVote majVotes minVotes"
    ).split()
)
SCDB_REQUIRED_HEADERS: frozenset[str] = frozenset(
    "caseId dateDecision usCite sctCite term docket caseName caseOriginState issue majVotes minVotes".split()
)
FJC_CV88_ZIP_URL: str = "https://www.fjc.gov/sites/default/files/idb/textfiles/cv88on_0.zip"
SHADOW_DOCKET_CSV_URL: str = "https://dataverse.harvard.edu/api/access/datafile/13204527"
SHADOW_DOCKET_DOI_URL: str = "https://doi.org/10.7910/DVN/89VEX8"
CL_S3_CITATION_MAP_KEY: str = "bulk-data/citation-map-2026-09-30.csv.bz2"
CL_S3_CITATION_MAP_URL: str = (
    f"https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/{CL_S3_CITATION_MAP_KEY}"
)
CL_BZ2_DECOMPRESSED_CHUNK: int = 64 * 1024
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")

# Verified SCDB voting/election/reapportionment issue codes (excluding housing/employment/debtors):
# 20010=Voting, 20020=Voting Rights Act, 20030=Ballot access, 20090=Reapportionment.
SCDB_VOTING_ISSUES: frozenset[int] = frozenset({20010, 20020, 20030, 20090})
# Landmark election-law SCOTUS U.S. Reporter citations coded outside 20010/20020/20030/20090
# (e.g. Purcell v. Gonzalez 549 U.S. 1 is coded under 90330 Judicial Administration).
SCDB_EXTRA_ELECTION_US_CITES: frozenset[str] = frozenset(
    {
        "549 U.S. 1",  # Purcell v. Gonzalez (2006)
        "531 U.S. 98",  # Bush v. Gore (2000)
        "553 U.S. 181",  # Crawford v. Marion County Election Board (2008)
        "589 U.S. 423",  # RNC v. DNC (2020)
        "504 U.S. 428",  # Burdick v. Takushi (1992)
        "460 U.S. 780",  # Anderson v. Celebrezze (1983)
        "591 U.S. 578",  # Chiafalo v. Washington (2020)
    }
)

# Verified SCDB caseOriginState numeric code -> USPS 2-letter State_Abbr (empirically audited).
SCDB_STATE_CODE_TO_ABBR: dict[int, str] = {
    1: "AL",
    2: "AK",
    3: "AS",
    4: "AZ",
    5: "AR",
    6: "CA",
    7: "CO",
    8: "CT",
    9: "DE",
    10: "DC",
    12: "FL",
    13: "GA",
    14: "GU",
    15: "HI",
    16: "ID",
    17: "IL",
    18: "IN",
    19: "IA",
    20: "KS",
    21: "KY",
    22: "LA",
    23: "ME",
    25: "MD",
    26: "MA",
    27: "MI",
    28: "MN",
    29: "MS",
    30: "MO",
    31: "MT",
    32: "NE",
    33: "NV",
    34: "NH",
    35: "NJ",
    36: "NM",
    37: "NY",
    38: "NC",
    39: "ND",
    40: "MP",
    41: "OH",
    42: "OK",
    43: "OR",
    45: "PA",
    46: "PR",
    47: "RI",
    48: "SC",
    49: "SD",
    50: "TN",
    51: "TX",
    52: "UT",
    53: "VT",
    54: "VI",
    55: "VA",
    56: "WA",
    57: "WV",
    58: "WI",
    59: "WY",
}

# Official FJC / Administrative Office 2-char DISTRICT code -> (State_Abbr, federal_circuit, label).
FJC_DISTRICT_TO_GEO: dict[str, tuple[str, str, str]] = {
    "00": ("ME", "1", "D. Me."),
    "01": ("MA", "1", "D. Mass."),
    "02": ("NH", "1", "D.N.H."),
    "03": ("RI", "1", "D.R.I."),
    "04": ("PR", "1", "D.P.R."),
    "05": ("CT", "2", "D. Conn."),
    "06": ("NY", "2", "N.D.N.Y."),
    "07": ("NY", "2", "E.D.N.Y."),
    "08": ("NY", "2", "S.D.N.Y."),
    "09": ("NY", "2", "W.D.N.Y."),
    "10": ("VT", "2", "D. Vt."),
    "11": ("DE", "3", "D. Del."),
    "12": ("NJ", "3", "D.N.J."),
    "13": ("PA", "3", "E.D. Pa."),
    "14": ("PA", "3", "M.D. Pa."),
    "15": ("PA", "3", "W.D. Pa."),
    "16": ("MD", "4", "D. Md."),
    "17": ("NC", "4", "E.D.N.C."),
    "18": ("NC", "4", "M.D.N.C."),
    "19": ("NC", "4", "W.D.N.C."),
    "20": ("SC", "4", "D.S.C."),
    "22": ("VA", "4", "E.D. Va."),
    "23": ("VA", "4", "W.D. Va."),
    "24": ("WV", "4", "N.D.W. Va."),
    "25": ("WV", "4", "S.D.W. Va."),
    "26": ("AL", "11", "N.D. Ala."),
    "27": ("AL", "11", "M.D. Ala."),
    "28": ("AL", "11", "S.D. Ala."),
    "29": ("FL", "11", "N.D. Fla."),
    "3A": ("FL", "11", "M.D. Fla."),
    "3C": ("FL", "11", "S.D. Fla."),
    "3E": ("GA", "11", "N.D. Ga."),
    "3G": ("GA", "11", "M.D. Ga."),
    "3J": ("GA", "11", "S.D. Ga."),
    "3L": ("LA", "5", "E.D. La."),
    "3N": ("LA", "5", "M.D. La."),
    "36": ("LA", "5", "W.D. La."),
    "37": ("MS", "5", "N.D. Miss."),
    "38": ("MS", "5", "S.D. Miss."),
    "39": ("TX", "5", "N.D. Tex."),
    "40": ("TX", "5", "E.D. Tex."),
    "41": ("TX", "5", "S.D. Tex."),
    "42": ("TX", "5", "W.D. Tex."),
    "43": ("KY", "6", "E.D. Ky."),
    "44": ("KY", "6", "W.D. Ky."),
    "45": ("MI", "6", "E.D. Mich."),
    "46": ("MI", "6", "W.D. Mich."),
    "47": ("OH", "6", "N.D. Ohio"),
    "48": ("OH", "6", "S.D. Ohio"),
    "49": ("TN", "6", "E.D. Tenn."),
    "50": ("TN", "6", "M.D. Tenn."),
    "51": ("TN", "6", "W.D. Tenn."),
    "52": ("IL", "7", "N.D. Ill."),
    "53": ("IL", "7", "C.D. Ill."),
    "54": ("IL", "7", "S.D. Ill."),
    "55": ("IN", "7", "N.D. Ind."),
    "56": ("IN", "7", "S.D. Ind."),
    "57": ("WI", "7", "E.D. Wis."),
    "58": ("WI", "7", "W.D. Wis."),
    "60": ("AR", "8", "E.D. Ark."),
    "61": ("AR", "8", "W.D. Ark."),
    "62": ("IA", "8", "N.D. Iowa"),
    "63": ("IA", "8", "S.D. Iowa"),
    "64": ("MN", "8", "D. Minn."),
    "65": ("MO", "8", "E.D. Mo."),
    "66": ("MO", "8", "W.D. Mo."),
    "67": ("NE", "8", "D. Neb."),
    "68": ("ND", "8", "D.N.D."),
    "69": ("SD", "8", "D.S.D."),
    "70": ("AZ", "9", "D. Ariz."),
    "71": ("CA", "9", "N.D. Cal."),
    "72": ("CA", "9", "E.D. Cal."),
    "73": ("CA", "9", "C.D. Cal."),
    "74": ("CA", "9", "S.D. Cal."),
    "75": ("HI", "9", "D. Haw."),
    "76": ("ID", "9", "D. Idaho"),
    "77": ("MT", "9", "D. Mont."),
    "78": ("NV", "9", "D. Nev."),
    "79": ("OR", "9", "D. Or."),
    "80": ("WA", "9", "E.D. Wash."),
    "81": ("WA", "9", "W.D. Wash."),
    "82": ("CO", "10", "D. Colo."),
    "83": ("KS", "10", "D. Kan."),
    "84": ("NM", "10", "D.N.M."),
    "85": ("OK", "10", "N.D. Okla."),
    "86": ("OK", "10", "E.D. Okla."),
    "87": ("OK", "10", "W.D. Okla."),
    "88": ("UT", "10", "D. Utah"),
    "89": ("WY", "10", "D. Wyo."),
    "90": ("DC", "DC", "D.D.C."),
    "91": ("VI", "3", "D.V.I."),
    "93": ("GU", "9", "D. Guam"),
    "94": ("MP", "9", "D.N.M.I."),
    "7-": ("AK", "9", "D. Alaska"),
}

# Landmark Supreme Court voting-rights & Purcell decisions for CourtListener citation network.
COURTLISTENER_LANDMARK_CASES: tuple[tuple[str, str, str, str, bool], ...] = (
    ("Purcell v. Gonzalez", "549", "U.S.", "1", True),
    ("RNC v. DNC", "589", "U.S.", "423", True),
    ("Shelby County v. Holder", "570", "U.S.", "529", False),
    ("Brnovich v. DNC", "594", "U.S.", "647", False),
    ("Allen v. Milligan", "599", "U.S.", "1", False),
    ("Moore v. Harper", "600", "U.S.", "1", False),
    ("Crawford v. Marion County Election Board", "553", "U.S.", "181", False),
    ("Bush v. Gore", "531", "U.S.", "98", False),
    ("Thornburg v. Gingles", "478", "U.S.", "30", False),
    ("Anderson v. Celebrezze", "460", "U.S.", "780", False),
    ("Burdick v. Takushi", "504", "U.S.", "428", False),
    ("Shaw v. Reno", "509", "U.S.", "630", False),
    ("Rucho v. Common Cause", "588", "U.S.", "684", False),
    ("Reynolds v. Sims", "377", "U.S.", "533", False),
    ("Harper v. Virginia Board of Elections", "383", "U.S.", "663", False),
    ("Abbott v. Perez", "585", "U.S.", "579", False),
    ("Husted v. A. Philip Randolph Institute", "584", "U.S.", "756", False),
    ("Arizona v. Inter Tribal Council of Arizona", "570", "U.S.", "1", False),
)

# Pre-resolved fallback opinion IDs for direct S3 streaming when local CourtListener is absent.
COURTLISTENER_S3_FALLBACK_OIDS: dict[str, tuple[str, str, str, bool]] = {
    "145774": ("Purcell v. Gonzalez", "549 U.S. 1", "145774", True),
    "9435151": ("Purcell v. Gonzalez", "549 U.S. 1", "145774", True),
    "9435152": ("Purcell v. Gonzalez", "549 U.S. 1", "145774", True),
    "4523017": ("RNC v. DNC", "589 U.S. 423", "4742670", True),
    "9226125": ("RNC v. DNC", "589 U.S. 423", "9231314", True),
    "931614": ("Shelby County v. Holder", "570 U.S. 529", "931614", False),
    "4700327": ("Brnovich v. DNC", "594 U.S. 647", "4896548", False),
    "9400446": ("Allen v. Milligan", "599 U.S. 1", "9404970", False),
    "9405081": ("Moore v. Harper", "600 U.S. 1", "9409605", False),
    "145813": ("Crawford v. Marion County Election Board", "553 U.S. 181", "145813", False),
    "118395": ("Bush v. Gore", "531 U.S. 98", "118395", False),
    "111736": ("Thornburg v. Gingles", "478 U.S. 30", "111736", False),
    "110904": ("Anderson v. Celebrezze", "460 U.S. 780", "110904", False),
    "112743": ("Burdick v. Takushi", "504 U.S. 428", "112743", False),
}

# Require doctrine/citation context for Purcell mentions (prevents party-name false positives
# such as REED v. PURCELL 2010 or prisoner IFP petitioner Purcell Bronson).
_PURCELL_RE = re.compile(
    r"\b(?:purcell\s+(?:principle|doctrine|rule|bar|factor|v\.\s+gonzalez|stay|limit|restraint|"
    r"exception|concern|standard|rationale|precedent)|"
    r"(?:citing|under|invok(?:e|ed|es|ing)|barred\s+by|pursuant\s+to)\s+purcell|"
    r"549\s+u\.s\.\s+1|"
    r"helen\s+purcell.{0,80}gonzalez)\b",
    re.IGNORECASE,
)
_EMERGENCY_RELIEF_RE = re.compile(
    r"\b(?:emergency\s+(?:stay|application|injunction|relief)|preliminary\s+injunction|"
    r"temporary\s+restraining\s+order|writ\s+of\s+injunction|stay\s+(?:granted|denied|pending)|"
    r"enjoined|vacate\s+stay|shadow\s+docket)\b",
    re.IGNORECASE,
)
# Hard exclusions for SCOTUS Shadow Docket non-election federal/prison/DMV/memorial entries.
_SHADOW_MEMORIAL_OR_ADMIN_RE = re.compile(
    r"\b(?:special\s+session|in\s+memoriam|memorial\s+tribute|memorial\s+resolutions?|"
    r"retirement\s+of\s+justice|death\s+of\s+justice|bar\s+of\s+this\s+court)\b",
    re.IGNORECASE,
)
_SHADOW_FED_SOS_RE = re.compile(
    r"\b(?:warren\s+christopher|madeleine(?:\s+k\.)?\s+albright|colin(?:\s+l\.)?\s+powell|"
    r"condoleezza\s+rice|hillary(?:\s+rodham)?\s+clinton|john(?:\s+f\.)?\s+kerry|"
    r"rex(?:\s+w\.)?\s+tillerson|michael(?:\s+r\.)?\s+pompeo|antony(?:\s+j\.)?\s+blinken|"
    r"marco\s+rubio|secretary\s+of\s+state\s+of\s+the\s+united\s+states|"
    r"u\.s\.\s+secretary\s+of\s+state|united\s+states\s+secretary\s+of\s+state|"
    r"department\s+of\s+state|assistant\s+secretary\s+of\s+state|"
    r"deputy\s+secretary\s+of\s+state)\b",
    re.IGNORECASE,
)
_SHADOW_NON_ELECTION_OPPONENT_RE = re.compile(
    r"\b(?:osha|occupational\s+safety|department\s+of\s+labor|warden|correctional|"
    r"penitentiary|superintendent,\s+state|internal\s+revenue|(?:\birs\b)|"
    r"health\s+and\s+human\s+services|department\s+of\s+homeland\s+security|"
    r"u\.s\.\s+fidelity|center\s+for\s+auto\s+safety|immigration\s+and\s+naturalization|"
    r"coventry\s+health\s+care|nevils|carman\s+deck|haitian\s+refugee|"
    r"cuban\s+american\s+bar|zivotofsky|muthana|harbury)\b",
    re.IGNORECASE,
)
_SHADOW_EXPLICIT_ELECTION_PARTY_RE = re.compile(
    r"\b(?:board\s+of\s+elections?|elections?\s+(?:board|commission|comm'n)|"
    r"voting\s+rights|league\s+of\s+women\s+voters|democratic\s+national\s+committee|"
    r"republican\s+national\s+committee|democratic\s+senatorial|republican\s+party|"
    r"democratic\s+party|common\s+cause|mi\s+familia\s+vota|black\s+voters\s+matter|"
    r"fair\s+fight|brennan\s+center|election\s+assistance|registrar\s+of\s+voters|"
    r"supervisor\s+of\s+elections|redistricting\s+commission|gerrymander|"
    r"absentee\s+ballot|mail[- ]in\s+ballot|voter\s+id|ballot\s+access)\b",
    re.IGNORECASE,
)
_SHADOW_STATE_SOS_RE = re.compile(r"\bsecretary\s+of\s+state\b", re.IGNORECASE)
_SHADOW_STATE_SOS_ELECTION_CONTEXT_RE = re.compile(
    r"\b(?:party|democratic|republican|libertarian|green\s+party|vote|voter|voting|"
    r"election|ballot|league\s+of\s+women\s+voters|naacp|aclu|common\s+cause|"
    r"campaign|candidate|committee|congressional|legislative|redistrict|reapportion|"
    r"pac|initiative|referendum|for\s+president|term\s+limits|franchise|precinct|"
    r"canvass|primary|absentee|constitutional\s+law\s+foundation|larouche|bush|gore|"
    r"milligan|castor|caster|veasey|shelby|brnovich|purcell|moore|harper|"
    r"anderson|burdick|crawford|husted|callais|bost|watson|abbott|mi\s+familia)\b",
    re.IGNORECASE,
)
_SHADOW_ELECTION_TEXT_RE = re.compile(
    r"\b(?:voting\s+rights\s+act|section\s+2\s+of\s+the\s+voting|election\s+code|"
    r"absentee\s+ballots?|mail[- ]in\s+ballots?|provisional\s+ballots?|redistricting|"
    r"reapportionment|congressional\s+district|legislative\s+district|voter\s+registration|"
    r"voter\s+identification|polling\s+place|ballot\s+drop\s+box|general\s+election|"
    r"primary\s+election|presidential\s+electors?|purcell\s+v\.\s+gonzalez|"
    r"549\s+u\.s\.\s+1|help\s+america\s+vote|nvra|ballot\s+harvesting|"
    r"(?:ballot|election|vote|votes|canvass|presidential)\s+recount|"
    r"recount\s+of\s+(?:votes|ballots))\b",
    re.IGNORECASE,
)
_PDF_HREF_RE = re.compile(r'href=["\'](https?://[^"\']+\.pdf(?:\?[^"\']*)?)["\']', re.IGNORECASE)
_CIRCUIT_FROM_LOWER_CT_RE = re.compile(
    r"\b(?:(first|1st)|(second|2nd|2d)|(third|3rd|3d)|(fourth|4th)|(fifth|5th)|"
    r"(sixth|6th)|(seventh|7th)|(eighth|8th)|(ninth|9th)|(tenth|10th)|(eleventh|11th)|"
    r"(d\.?c\.?|district of columbia))\s+circuit\b",
    re.IGNORECASE,
)
_STATE_PATTERNS_SORTED: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(rf"\b{re.escape(name)}\b", re.IGNORECASE), abbr)
    for name, abbr in sorted(STATE_NAME_TO_ABBR.items(), key=lambda kv: -len(kv[0]))
)


def assert_w7a_disk_headroom(
    probe_path: Path, *, min_free_gib: float = MIN_FREE_DISK_GIB_W7A
) -> float:
    """Enforce >= 21.5 GiB free disk space before any large stream or archive download."""
    target = Path(probe_path).resolve()
    while not target.exists() and target.parent != target:
        target = target.parent
    free_gib = shutil.disk_usage(target).free / (1024**3)
    if free_gib < min_free_gib:
        raise RuntimeError(
            f"W7-A disk budget breached ({free_gib:.2f} GiB free < {min_free_gib:.2f} GiB floor)."
        )
    return free_gib


def _build_client(timeout: float = 60.0) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
    )


def _strip_html(raw_html: str | None) -> str:
    if not raw_html:
        return ""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html.unescape(raw_html), "html.parser")
    text = " ".join(soup.get_text(" ", strip=True).split())
    return sanitize_ascii_dashes(text) or ""


def _parse_iso_or_mdy_date(raw: object) -> tuple[str | None, int | None]:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None, None
    # ISO YYYY-MM-DD prefix
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", text)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}", int(m.group(1))
    # US M/D/YYYY or MM/DD/YYYY
    m2 = re.match(r"^(\d{1,2})/(\d{1,2})/(\d{4})", text)
    if m2:
        yr = int(m2.group(3))
        if yr < 1900 or yr > 2100:
            return None, None
        return f"{yr:04d}-{int(m2.group(1)):02d}-{int(m2.group(2)):02d}", yr
    # YYYYMMDD compact (FJC)
    m3 = re.match(r"^(\d{4})(\d{2})(\d{2})$", text)
    if m3:
        yr = int(m3.group(1))
        if yr < 1900 or yr > 2100:
            return None, None
        return f"{yr:04d}-{m3.group(2)}-{m3.group(3)}", yr
    return None, None


def _infer_state_and_circuit_from_text(text: str) -> tuple[str | None, str | None]:
    if not text:
        return None, None
    circ: str | None = None
    cm = _CIRCUIT_FROM_LOWER_CT_RE.search(text)
    if cm:
        labels = ("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "DC")
        for idx, lbl in enumerate(labels, start=1):
            if cm.group(idx):
                circ = lbl
                break
    st: str | None = None
    for pat, abbr in _STATE_PATTERNS_SORTED:
        if pat.search(text):
            st = abbr
            break
    return st, circ


def _resolve_state_name_to_abbr(name: str | None) -> str | None:
    if not name:
        return None
    up = re.sub(r"[^A-Za-z\s]", " ", name).upper()
    up = " ".join(up.split())
    if len(up) == 2 and up in STATE_NAME_TO_ABBR.values():
        return up
    return STATE_NAME_TO_ABBR.get(up)


def _fetch_wp_taxonomy(http: httpx.Client, endpoint: str) -> dict[int, str]:
    mapping: dict[int, str] = {}
    page = 1
    while True:
        resp = http.get(f"{DD_API_BASE}/{endpoint}", params={"per_page": 100, "page": page})
        if resp.status_code == 400:
            break
        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        for item in batch:
            mapping[int(item["id"])] = html.unescape(str(item.get("name", "")).strip())
        total_pages = int(resp.headers.get("X-WP-TotalPages", "1"))
        if page >= total_pages:
            break
        page += 1
    return mapping


def harvest_democracy_docket(
    *, client: httpx.Client | None = None
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Paginate Democracy Docket WP-JSON /cases + taxonomies (~1,250 cases, 2019-2026)."""
    own = client is None
    http = _build_client(timeout=45.0) if own else client
    assert http is not None
    hasher = sha256()
    records: list[dict[str, Any]] = []
    try:
        state_map = _fetch_wp_taxonomy(http, "state")
        topic_map = _fetch_wp_taxonomy(http, "topic")
        status_map = _fetch_wp_taxonomy(http, "case-status")
        logger.info(
            f"Democracy Docket taxonomies: {len(state_map)} states, {len(topic_map)} topics, "
            f"{len(status_map)} statuses."
        )
        page = 1
        while True:
            resp = http.get(
                f"{DD_API_BASE}/cases",
                params={"per_page": 100, "page": page, "orderby": "id", "order": "asc"},
            )
            if resp.status_code == 400:
                break
            resp.raise_for_status()
            hasher.update(resp.content)
            batch = resp.json()
            if not batch:
                break
            for item in batch:
                case_id = str(item["id"])
                title = sanitize_ascii_dashes(
                    html.unescape(str(item.get("title", {}).get("rendered", "")).strip())
                )
                content_html = str(item.get("content", {}).get("rendered", ""))
                excerpt_text = _strip_html(str(item.get("excerpt", {}).get("rendered", "")))
                content_text = _strip_html(content_html)
                combined_text = f"{title or ''} {excerpt_text} {content_text}"
                meta = item.get("meta") if isinstance(item.get("meta"), dict) else {}

                date_filed, yr_filed = _parse_iso_or_mdy_date(
                    meta.get("date_filed") or item.get("date")
                )
                date_decided, _ = _parse_iso_or_mdy_date(meta.get("date_decided"))
                if yr_filed is None:
                    _, yr_filed = _parse_iso_or_mdy_date(item.get("date"))

                state_names = [state_map.get(int(sid), "") for sid in item.get("state", [])]
                resolved_states = [
                    abbr for abbr in (_resolve_state_name_to_abbr(nm) for nm in state_names) if abbr
                ]
                state_abbr = resolved_states[0] if len(resolved_states) == 1 else None
                topics = [topic_map.get(int(tid), "") for tid in item.get("topic", [])]
                topics = [t for t in topics if t]
                statuses = [status_map.get(int(sid), "") for sid in item.get("case-status", [])]
                status_str = "; ".join(s for s in statuses if s) or None

                pdf_urls: list[str] = []
                for m in _PDF_HREF_RE.finditer(content_html):
                    u = m.group(1)
                    if u not in pdf_urls:
                        pdf_urls.append(u)

                purcell_flag = bool(_PURCELL_RE.search(combined_text))
                emerg_flag = bool(_EMERGENCY_RELIEF_RE.search(combined_text))
                parties = sanitize_ascii_dashes(clean_opt_str_scalar(meta.get("case_parties")))

                end_iso = (
                    date_decided
                    if date_decided and (not date_filed or date_decided >= date_filed)
                    else None
                )
                records.append(
                    {
                        "case_uid": f"democracy_docket:{case_id}",
                        "source_feed": "democracy_docket",
                        "source_case_id": case_id,
                        "State_Abbr": state_abbr,
                        "federal_circuit": None,
                        "court_name": None,
                        "court_level": None,
                        "case_name": title,
                        "case_parties": parties,
                        "docket_number": None,
                        "Year": yr_filed,
                        "date_filed": date_filed,
                        "date_decided": date_decided,
                        "effective_date": date_filed,
                        "end_date": end_iso,
                        "ends_kind": "decided" if end_iso else None,
                        "source_type": "court_case",
                        "status": status_str,
                        "topics": "; ".join(topics) if topics else None,
                        "purcell_mentioned_flag": purcell_flag,
                        "emergency_relief_flag": emerg_flag,
                        "is_voting_rights_case": True,
                        "court_order_urls": "; ".join(pdf_urls[:15]) if pdf_urls else None,
                        "citation_primary": None,
                        "source_url": clean_opt_str_scalar(item.get("link")),
                        "summary_excerpt": (excerpt_text or content_text)[:600] or None,
                        "data_license": "Public Attribution (Democracy Docket)",
                    }
                )

            total_pages = int(resp.headers.get("X-WP-TotalPages", "1"))
            if page >= total_pages:
                break
            page += 1
        logger.info(f"Democracy Docket harvested: {len(records)} cases.")
        return records, {"democracy_docket_wpjson_stream": hasher.hexdigest()}
    finally:
        if own:
            http.close()


def harvest_healthy_elections_2020(
    *, client: httpx.Client | None = None
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Harvest all ~628 structured 2020 cases via Stanford Healthy Elections POST /ajax.json."""
    own = client is None
    http = _build_client(timeout=45.0) if own else client
    assert http is not None
    hasher = sha256()
    seen_keys: set[tuple[str, str, str, str]] = set()
    records: list[dict[str, Any]] = []
    docket_re = re.compile(r",\s*Nos?\.?\s+([0-9A-Za-z:._-]+)")
    court_paren_re = re.compile(r"\(([^()]{2,60})\)\s*$")
    scotus_exact_re = re.compile(
        r"^(?:u\.s\.?\s+)?(?:sup(?:reme)?\.?\s*ct\.?|s\.?\s*ct\.?|u\.s\.|"
        r"supreme\s+court\s+of\s+the\s+united\s+states)$",
        re.IGNORECASE,
    )
    try:
        # Establish session cookie before paginating ajax.json
        home = http.get(HE_HOME_URL)
        home.raise_for_status()
        first = http.post(HE_AJAX_URL, data={"functionName": "getData", "pageSize": "100"})
        first.raise_for_status()
        hasher.update(first.content)
        payload = first.json()
        total_expected = int(payload.get("total") or 0)

        def _classify_he_court_level(label: str | None) -> str | None:
            if not label:
                return None
            clow = " ".join(label.strip().lower().split())
            if scotus_exact_re.fullmatch(clow):
                return "scotus"
            if "cir." in clow or "court of appeals for" in clow:
                return "federal_appellate"
            if re.search(r"\b(?:[nsewmc]\.\s*d\.|d\.\s+[a-z])", clow):
                return "federal_district"
            if any(
                tok in clow
                for tok in (
                    "cnty.",
                    "county",
                    "super. ct.",
                    "cir. ct.",
                    "dist. ct.",
                    "ct. com. pl.",
                    "ch. ct.",
                    "trial ct.",
                    "superior ct",
                    "circuit ct",
                )
            ):
                return "state_trial"
            if any(tok in clow for tok in ("ct. app.", "app. div.", "commw. ct.", "appellate")):
                return "state_appellate"
            if "sup. ct." in clow or "s. ct." in clow or "supreme" in clow:
                return "state_supreme"
            return None

        def _ingest_batch(items: list[dict[str, Any]]) -> None:
            for item in items:
                cid = str(item.get("core_case_id") or "")
                name = sanitize_ascii_dashes(clean_opt_str_scalar(item.get("name"))) or ""
                filing_fmt = str(item.get("filing_date_formatted") or item.get("filing_date") or "")
                status_raw = sanitize_ascii_dashes(clean_opt_str_scalar(item.get("status"))) or ""
                dedup_key = (cid, name, filing_fmt, status_raw)
                if not cid or dedup_key in seen_keys:
                    continue
                seen_keys.add(dedup_key)
                dm = docket_re.search(name)
                docket_num = dm.group(1).strip() if dm else None
                cm = court_paren_re.search(name)
                court_lbl = cm.group(1).strip() if cm else None
                court_lvl = _classify_he_court_level(court_lbl)
                summary = _strip_html(str(item.get("summary") or ""))
                issues_raw = item.get("issues")
                if isinstance(issues_raw, list):
                    issues_str = "; ".join(
                        _strip_html(str(x)) for x in issues_raw if _strip_html(str(x))
                    )
                else:
                    issues_str = _strip_html(str(issues_raw or ""))
                docs_raw = item.get("documents")
                doc_urls: list[str] = []
                if isinstance(docs_raw, list):
                    for d in docs_raw:
                        if isinstance(d, dict):
                            u = clean_opt_str_scalar(d.get("url") or d.get("link"))
                            if u and u not in doc_urls:
                                doc_urls.append(u)
                elif isinstance(docs_raw, str):
                    for m in _PDF_HREF_RE.finditer(docs_raw):
                        if m.group(1) not in doc_urls:
                            doc_urls.append(m.group(1))
                date_filed, yr_filed = _parse_iso_or_mdy_date(filing_fmt)
                last_order, _ = _parse_iso_or_mdy_date(
                    item.get("last_order_formatted") or item.get("last_order")
                )
                st_abbr = _resolve_state_name_to_abbr(clean_opt_str_scalar(item.get("state")))
                combined = f"{name} {summary} {issues_str}"
                eff_iso = date_filed or "2020-01-01"
                end_iso = last_order if last_order and last_order >= eff_iso else None
                records.append(
                    {
                        "case_uid": f"healthy_elections_2020:{cid}:{len(records)}",
                        "source_feed": "healthy_elections_2020",
                        "source_case_id": cid,
                        "State_Abbr": st_abbr,
                        "federal_circuit": None,
                        "court_name": court_lbl,
                        "court_level": court_lvl,
                        "case_name": name or None,
                        "case_parties": name or None,
                        "docket_number": docket_num,
                        "Year": yr_filed or 2020,
                        "date_filed": date_filed,
                        "date_decided": last_order,
                        "effective_date": eff_iso,
                        "end_date": end_iso,
                        "ends_kind": "last_order" if end_iso else None,
                        "source_type": "court_case",
                        "status": status_raw or None,
                        "topics": sanitize_ascii_dashes(issues_str) or None,
                        "purcell_mentioned_flag": bool(_PURCELL_RE.search(combined)),
                        "emergency_relief_flag": bool(_EMERGENCY_RELIEF_RE.search(combined)),
                        "is_voting_rights_case": True,
                        "court_order_urls": "; ".join(doc_urls[:15]) if doc_urls else None,
                        "citation_primary": None,
                        "source_url": HE_HOME_URL,
                        "summary_excerpt": summary[:600] or None,
                        "data_license": "Public Research (Stanford-MIT Healthy Elections)",
                    }
                )

        _ingest_batch(payload.get("data", []))
        max_pages = max(1, (total_expected // 90) + 4)
        for page in range(2, max_pages + 1):
            if len(seen_keys) >= total_expected and total_expected > 0:
                break
            resp = http.post(HE_AJAX_URL, data={"functionName": "getData", "page": str(page)})
            resp.raise_for_status()
            hasher.update(resp.content)
            batch = resp.json().get("data", [])
            if not batch:
                break
            before = len(seen_keys)
            _ingest_batch(batch)
            if len(seen_keys) == before:
                break

        logger.info(
            f"Healthy Elections 2020 harvested: {len(records)} proceedings "
            f"(reported total={total_expected}, unique core_case_id="
            f"{len({r['source_case_id'] for r in records})})."
        )
        return records, {"healthy_elections_2020_ajax_stream": hasher.hexdigest()}
    finally:
        if own:
            http.close()


def _load_spicy_docs_scdb() -> Any | None:
    try:
        from spicy_docs.sources import scdb as spicy_scdb
    except ImportError:
        return None
    return spicy_scdb


def _load_spicy_docs_courtlistener() -> tuple[Any, Any, Any] | None:
    try:
        from spicy_docs.sources.courtlistener import bulk, listing
        from spicy_docs.sources.courtlistener import csv as cl_csv
    except ImportError:
        return None
    return bulk, cl_csv, listing


def _normalize_sha256_hex(digest: str) -> str:
    raw = digest.strip().lower().removeprefix("sha256:")
    if not _SHA256_HEX_RE.fullmatch(raw):
        raise ValueError(f"Invalid SHA-256 digest {digest!r}; expected 64 lowercase hex chars")
    return raw


def _extract_scdb_csv_bytes_from_zip(
    zip_bytes: bytes, *, expected_member: str | None = None
) -> bytes:
    """Extract the single safe CSV member from an SCDB ZIP, refusing traversal and zip bombs."""
    if not zip_bytes or len(zip_bytes) > SCDB_MAX_ZIP_BYTES:
        raise ValueError(f"SCDB ZIP size {len(zip_bytes):,} B outside (0, {SCDB_MAX_ZIP_BYTES:,}]")
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
            members = [info for info in zf.infolist() if not info.is_dir()]
            if len(members) != 1:
                raise ValueError(f"SCDB archive must contain 1 CSV member, got {len(members)}")
            info = members[0]
            name = info.filename
            if (
                name.startswith("/")
                or "\\" in name
                or ".." in posixpath.normpath(name).split("/")
                or not name.lower().endswith(".csv")
            ):
                raise ValueError(f"SCDB archive member {name!r} is not a safe CSV filename")
            if expected_member is not None and posixpath.basename(name) != expected_member:
                raise ValueError(f"SCDB archive member {name!r} != expected {expected_member!r}")
            if info.file_size > SCDB_MAX_CSV_BYTES:
                raise ValueError(f"SCDB CSV {name!r} exceeds {SCDB_MAX_CSV_BYTES:,} B limit")
            with zf.open(info, "r") as stream:
                raw = stream.read(SCDB_MAX_CSV_BYTES + 1)
    except zipfile.BadZipFile as exc:
        raise ValueError(f"Invalid SCDB ZIP archive: {exc}") from exc
    if len(raw) > SCDB_MAX_CSV_BYTES:
        raise ValueError(f"SCDB CSV {name!r} decompressed beyond {SCDB_MAX_CSV_BYTES:,} B limit")
    return raw


def _iter_scdb_rows_standalone(
    raw_csv_bytes: bytes, *, strict_headers: bool = True
) -> Iterator[dict[str, str]]:
    """Strictly decode Modern SCDB CSV as UTF-8 and enforce the 53-header/row contract."""
    try:
        text = raw_csv_bytes.decode("utf-8", errors="strict").removeprefix("\ufeff")
    except UnicodeDecodeError as exc:
        raise ValueError(f"SCDB CSV failed strict utf-8 decoding: {exc}") from exc
    reader = csv.reader(io.StringIO(text, newline=""))
    try:
        header = next(reader, None)
        if not header:
            raise ValueError("SCDB CSV is empty (missing header)")
        actual = tuple(header)
        if strict_headers:
            if actual != SCDB_CASE_CENTERED_HEADERS:
                missing = sorted(set(SCDB_CASE_CENTERED_HEADERS) - set(actual))
                extra = sorted(set(actual) - set(SCDB_CASE_CENTERED_HEADERS))
                raise ValueError(
                    f"SCDB CSV header differs from expected {len(SCDB_CASE_CENTERED_HEADERS)} "
                    f"columns (missing={missing[:10]}, extra={extra[:10]})"
                )
        else:
            if any(not col for col in actual) or len(set(actual)) != len(actual):
                raise ValueError("SCDB CSV header names must be nonempty and unique")
            missing_req = sorted(SCDB_REQUIRED_HEADERS - set(actual))
            if missing_req:
                raise ValueError(f"SCDB CSV missing required columns: {missing_req}")
        width = len(actual)
        for ordinal, row in enumerate(reader, start=1):
            if ordinal > SCDB_MAX_RECORDS:
                raise ValueError(f"SCDB CSV exceeds {SCDB_MAX_RECORDS:,} record bound")
            if len(row) != width:
                raise ValueError(
                    f"SCDB CSV record {ordinal + 1}: expected {width} columns, got {len(row)}"
                )
            yield dict(zip(actual, row, strict=True))
    except csv.Error as exc:
        raise ValueError(f"SCDB CSV syntax error: {exc}") from exc


def harvest_scdb_voting(
    *,
    client: httpx.Client | None = None,
    zip_url: str = SCDB_ZIP_URL,
    expected_zip_sha256: str | None = None,
    strict_headers: bool = True,
    use_spicy_docs: bool | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Harvest SCDB 2026_01 voting/VRA/ballot-access/reapportionment + landmark election cases.

    Delegates strict UTF-8 decoding and 53-column validation to ``spicy_docs.sources.scdb`` when
    installed, with a fail-closed standalone fallback.
    """
    spicy_scdb = None if use_spicy_docs is False else _load_spicy_docs_scdb()
    if use_spicy_docs is True and spicy_scdb is None:
        raise ImportError("spicy_docs.sources.scdb is not installed in this environment")
    own = client is None
    http = _build_client(timeout=45.0) if own else client
    assert http is not None
    records: list[dict[str, Any]] = []
    try:
        logger.info(f"Fetching SCDB 2026_01 zip: {zip_url}")
        resp = http.get(zip_url)
        resp.raise_for_status()
        zip_bytes = resp.content
        zip_sha = sha256(zip_bytes).hexdigest()

        edition = spicy_scdb.EDITIONS[SCDB_EDITION_KEY] if spicy_scdb is not None else None
        pinned_hex = _normalize_sha256_hex(
            edition.expected_zip_sha256 if edition is not None else SCDB_2026_01_EXPECTED_ZIP_SHA256
        )
        member_default = edition.member_name if edition is not None else SCDB_2026_01_MEMBER_NAME
        if expected_zip_sha256 is not None:
            expected_hex = _normalize_sha256_hex(expected_zip_sha256)
            if zip_sha != expected_hex:
                raise ValueError(
                    f"SCDB archive digest sha256:{zip_sha} != expected sha256:{expected_hex}"
                )
        elif zip_url == SCDB_ZIP_URL and zip_sha != pinned_hex:
            logger.warning(
                f"SCDB 2026_01 ZIP SHA-256 {zip_sha} differs from pinned {pinned_hex} "
                "(upstream release update or synthetic fixture)."
            )

        raw_csv_bytes = _extract_scdb_csv_bytes_from_zip(
            zip_bytes, expected_member=member_default if zip_url == SCDB_ZIP_URL else None
        )
        if spicy_scdb is not None and strict_headers:
            row_iter: Iterator[dict[str, str]] = spicy_scdb.iter_scdb_csv_bytes(
                raw_csv_bytes, edition_key=SCDB_EDITION_KEY
            )
        else:
            row_iter = _iter_scdb_rows_standalone(raw_csv_bytes, strict_headers=strict_headers)

        for row in row_iter:
            iss_str = (row.get("issue") or "").strip()
            iss_int = int(iss_str) if iss_str.isdigit() else None
            us_cite = clean_opt_str_scalar(row.get("usCite"))
            is_target_issue = iss_int in SCDB_VOTING_ISSUES
            is_extra_landmark = us_cite in SCDB_EXTRA_ELECTION_US_CITES
            if not (is_target_issue or is_extra_landmark):
                continue
            case_id = clean_opt_str_scalar(row.get("caseId")) or ""
            case_name = sanitize_ascii_dashes(clean_opt_str_scalar(row.get("caseName")))
            dec_iso, dec_yr = _parse_iso_or_mdy_date(row.get("dateDecision"))
            term_str = (row.get("term") or "").strip()
            yr = dec_yr or (int(term_str) if term_str.isdigit() else None)
            orig_st_raw = (row.get("caseOriginState") or "").strip()
            st_abbr = (
                SCDB_STATE_CODE_TO_ABBR.get(int(orig_st_raw)) if orig_st_raw.isdigit() else None
            )
            issue_label = {
                20010: "scdb_voting",
                20020: "scdb_voting_rights_act",
                20030: "scdb_ballot_access",
                20090: "scdb_reapportionment",
            }.get(iss_int or -1, f"scdb_landmark_issue_{iss_str}")
            sct_cite = clean_opt_str_scalar(row.get("sctCite"))
            cite_primary = us_cite or sct_cite
            is_purcell = bool(
                (us_cite == "549 U.S. 1") or (case_name and _PURCELL_RE.search(case_name))
            )
            records.append(
                {
                    "case_uid": f"scdb_2026_01:{case_id}",
                    "source_feed": "scdb_2026_01",
                    "source_case_id": case_id,
                    "State_Abbr": st_abbr,
                    "federal_circuit": None,
                    "court_name": "Supreme Court of the United States",
                    "court_level": "scotus",
                    "case_name": case_name,
                    "case_parties": case_name,
                    "docket_number": clean_opt_str_scalar(row.get("docket")),
                    "Year": yr,
                    "date_filed": None,
                    "date_decided": dec_iso,
                    "effective_date": dec_iso,
                    "end_date": None,
                    "ends_kind": None,
                    "source_type": "court_order",
                    "status": "decided",
                    "topics": issue_label,
                    "purcell_mentioned_flag": is_purcell,
                    "emergency_relief_flag": us_cite in {"549 U.S. 1", "589 U.S. 423"},
                    "is_voting_rights_case": True,
                    "court_order_urls": None,
                    "citation_primary": cite_primary,
                    "source_url": zip_url,
                    "summary_excerpt": (
                        f"SCDB term={term_str}; issue={iss_str}; "
                        f"votes={row.get('majVotes')}-{row.get('minVotes')}"
                    ),
                    "data_license": "Public Research (WashU SCDB)",
                }
            )
        archive_key = (
            posixpath.basename(urlsplit(zip_url).path)
            or "SCDB_2026_01_caseCentered_Citation.csv.zip"
        )
        logger.info(f"SCDB 2026_01 voting cases harvested: {len(records)}.")
        return records, {archive_key: zip_sha}
    finally:
        if own:
            http.close()


def harvest_fjc_nos_441(
    *,
    disk_probe_dir: Path,
    client: httpx.Client | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str], dict[str, Any]]:
    """Stream-and-shred FJC IDB cv88on_0.zip (333 MB) filtering strictly to NOS == 441 (Voting)."""
    free_before = assert_w7a_disk_headroom(disk_probe_dir)
    logger.info(
        f"Disk free before FJC cv88on_0.zip stream: {free_before:.2f} GiB (>= {MIN_FREE_DISK_GIB_W7A} GiB)."
    )
    own = client is None
    http = _build_client(timeout=180.0) if own else client
    assert http is not None

    tmp_zip: Path | None = None
    hasher = sha256()
    records: list[dict[str, Any]] = []
    total_scanned = 0
    unmapped_districts: dict[str, int] = {}

    try:
        with tempfile.NamedTemporaryFile(
            prefix="w7a_fjc_cv88_",
            suffix=".zip",
            delete=False,
        ) as tf:
            tmp_zip = Path(tf.name)
            logger.info(
                "Streaming FJC cv88on_0.zip -> transient temp file (shredded in finally)..."
            )
            with http.stream("GET", FJC_CV88_ZIP_URL) as resp:
                resp.raise_for_status()
                for chunk in resp.iter_bytes(262_144):
                    tf.write(chunk)
                    hasher.update(chunk)

        zip_sha = hasher.hexdigest()
        with zipfile.ZipFile(tmp_zip, "r") as zf:
            members = [m for m in zf.namelist() if not m.endswith("/")]
            if not members:
                raise ValueError("FJC cv88on_0.zip contained no readable text files.")
            member = members[0]
            logger.info(f"Scanning FJC member {member} strictly for NOS == 441...")
            with zf.open(member, "r") as raw_fh:
                text_fh = io.TextIOWrapper(raw_fh, encoding="latin-1", errors="replace")
                header_line = text_fh.readline()
                delim = "\t" if "\t" in header_line else ","
                headers = [
                    h.strip().strip('"').upper() for h in header_line.rstrip("\r\n").split(delim)
                ]
                idx = {name: i for i, name in enumerate(headers)}
                nos_i = idx["NOS"]
                dist_i = idx.get("DISTRICT")
                circ_i = idx.get("CIRCUIT")
                docket_i = idx.get("DOCKET")
                filedate_i = idx.get("FILEDATE")
                termdate_i = idx.get("TERMDATE")
                plt_i = idx.get("PLT")
                def_i = idx.get("DEF")
                disp_i = idx.get("DISP")
                office_i = idx.get("OFFICE")

                for line in text_fh:
                    total_scanned += 1
                    # Fast substring prefilter before splitting millions of non-voting rows
                    if "441" not in line:
                        continue
                    cols = line.rstrip("\r\n").split(delim)
                    if nos_i >= len(cols):
                        continue
                    nos_val = cols[nos_i].strip().strip('"')
                    if nos_val != "441":
                        continue

                    def _col(pos: int | None) -> str | None:
                        if pos is None or pos >= len(cols):
                            return None
                        v = cols[pos].strip().strip('"')
                        return v if v and v != "-8" else None

                    dist_code = (_col(dist_i) or "").upper()
                    if len(dist_code) == 1 and dist_code.isdigit():
                        dist_code = dist_code.zfill(2)
                    geo = FJC_DISTRICT_TO_GEO.get(dist_code)
                    if geo is not None:
                        st_abbr, fed_circ, court_label = geo
                    else:
                        st_abbr = None
                        fed_circ = _col(circ_i)
                        court_label = (
                            f"U.S. District Court (FJC district {dist_code})" if dist_code else None
                        )
                        if dist_code:
                            unmapped_districts[dist_code] = unmapped_districts.get(dist_code, 0) + 1

                    docket = _col(docket_i) or str(total_scanned)
                    office = _col(office_i) or ""
                    file_iso, file_yr = _parse_iso_or_mdy_date(_col(filedate_i))
                    term_iso, _ = _parse_iso_or_mdy_date(_col(termdate_i))
                    # FJC encodes open/unterminated cases with sentinel TERMDATE 1900-01-01.
                    if term_iso is not None and term_iso <= "1901-01-01":
                        term_iso = None
                    if file_iso is not None and term_iso is not None and term_iso < file_iso:
                        term_iso = None
                    plt = sanitize_ascii_dashes(_col(plt_i))
                    defn = sanitize_ascii_dashes(_col(def_i))
                    case_name = (
                        f"{plt} v. {defn}"
                        if plt and defn
                        else (plt or defn or f"FJC NOS 441 {docket}")
                    )
                    disp = _col(disp_i)
                    status_val = "terminated" if term_iso else "pending_or_open"
                    uid_key = f"{dist_code}:{office}:{docket}:{file_iso or total_scanned}"
                    records.append(
                        {
                            "case_uid": f"fjc_idb_441:{uid_key}:{len(records)}",
                            "source_feed": "fjc_idb_nos_441",
                            "source_case_id": uid_key,
                            "State_Abbr": st_abbr,
                            "federal_circuit": fed_circ,
                            "court_name": court_label,
                            "court_level": "federal_district",
                            "case_name": case_name[:250],
                            "case_parties": case_name[:250],
                            "docket_number": docket,
                            "Year": file_yr,
                            "date_filed": file_iso,
                            "date_decided": term_iso,
                            "effective_date": file_iso,
                            "end_date": term_iso,
                            "ends_kind": f"fjc_disp_{disp}"
                            if term_iso and disp
                            else ("terminated" if term_iso else None),
                            "source_type": "court_case",
                            "status": status_val,
                            "topics": "fjc_nos_441_civil_rights_voting",
                            "purcell_mentioned_flag": bool(_PURCELL_RE.search(case_name)),
                            "emergency_relief_flag": False,
                            "is_voting_rights_case": True,
                            "court_order_urls": None,
                            "citation_primary": None,
                            "source_url": FJC_CV88_ZIP_URL,
                            "summary_excerpt": f"FJC IDB NOS=441; district={dist_code}; disp={disp or 'NA'}",
                            "data_license": "Public Domain (U.S. Government / FJC)",
                        }
                    )
        logger.info(
            f"FJC IDB NOS=441 extracted: {len(records):,} voting rows from {total_scanned:,} total civil rows."
        )
        diag = {
            "total_civil_rows_scanned": total_scanned,
            "nos_441_voting_rows": len(records),
            "unmapped_district_codes": unmapped_districts,
            "temp_zip_shredded": True,
        }
        return records, {"fjc_cv88on_0.zip": zip_sha}, diag
    finally:
        if tmp_zip is not None:
            tmp_zip.unlink(missing_ok=True)
            logger.info("Shredded transient FJC cv88on_0.zip temp archive cleanly.")
        if own:
            http.close()


def _parse_shadow_bool(val: object) -> bool:
    s = str(val or "").strip().lower()
    return s in {"1", "1.0", "true", "t", "yes", "y"}


def _clean_shadow_str(val: object) -> str | None:
    cleaned = sanitize_ascii_dashes(clean_opt_str_scalar(val))
    if cleaned is None or cleaned.upper() in {"NA", "N/A", "NONE", "NULL"}:
        return None
    return cleaned


def _match_shadow_election(
    row: dict[str, str], *, term_int: int | None, emergency_application: bool
) -> tuple[bool, bool, str | None]:
    """Identify genuine election/voting/Purcell shadow-docket orders with high precision."""
    # Exclude SCOTUS bar admissions (AttB), non-case administrative entries, and attorney discipline.
    docket_raw = (row.get("docket_number") or "").strip()
    if (
        docket_raw.upper() == "ATTB"
        or _parse_shadow_bool(row.get("non_case"))
        or _parse_shadow_bool(row.get("discipline_action"))
    ):
        return False, False, None

    pet = _clean_shadow_str(row.get("petitioner")) or ""
    resp = _clean_shadow_str(row.get("respondent")) or ""
    parties = f"{pet} {resp}"
    text = f"{row.get('text') or ''} {row.get('action_text') or ''}"
    text_low = text.lower()
    parties_low = parties.lower()

    # Reject Special Session / Justice memorial tribute announcements (never election litigation).
    if _SHADOW_MEMORIAL_OR_ADMIN_RE.search(text):
        return False, False, None

    # Reject U.S. Federal Secretaries of State / Dept. of State immigration & foreign-affairs suits.
    if _SHADOW_FED_SOS_RE.search(parties):
        return False, False, None

    # Exact Purcell v. Gonzalez / Helen Purcell election-law check.
    explicit_purcell = bool(
        (term_int is None or term_int >= 2006)
        and (
            "purcell v. gonzalez" in text_low
            or "549 u.s. 1" in text_low
            or "helen purcell" in parties_low
            or ("purcell" in parties_low and "gonzalez" in parties_low)
        )
    )
    if explicit_purcell:
        return True, True, "purcell_explicit"

    m_text = _SHADOW_ELECTION_TEXT_RE.search(text)
    has_explicit_election_text = m_text is not None

    # Exclude non-election regulatory/prison/DMV opponents (OSHA, Warden, IRS, HHS, DHS, Auto
    # Safety, etc.) unless explicit election-law terms appear in the order text itself.
    if _SHADOW_NON_ELECTION_OPPONENT_RE.search(parties) and not has_explicit_election_text:
        return False, False, None

    # Explicit election boards, commissions, voting-rights orgs, and political parties.
    m_party = _SHADOW_EXPLICIT_ELECTION_PARTY_RE.search(parties)
    if m_party:
        is_purcell_era_emerg = bool(
            emergency_application and term_int is not None and term_int >= 2006
        )
        return True, is_purcell_era_emerg, f"election_party:{m_party.group(0).lower()[:40]}"

    # State Secretaries of State: require election co-party or election-law text so Illinois DMV /
    # corporate-filing suits against a Secretary of State are excluded cleanly.
    if _SHADOW_STATE_SOS_RE.search(parties):
        if has_explicit_election_text or _SHADOW_STATE_SOS_ELECTION_CONTEXT_RE.search(
            f"{parties} {text}"
        ):
            is_purcell_era_emerg = bool(
                emergency_application and term_int is not None and term_int >= 2006
            )
            return True, is_purcell_era_emerg, "election_party:state_secretary_of_state"
        return False, False, None

    if m_text is not None:
        is_purcell_era_emerg = bool(
            emergency_application and term_int is not None and term_int >= 2006
        )
        return True, is_purcell_era_emerg, f"election_text:{m_text.group(0).lower()[:40]}"

    return False, False, None


@dataclass(frozen=True)
class ShadowDocketHarvestResult:
    elections_df: pd.DataFrame
    annual_summary_df: pd.DataFrame
    raw_sha256: dict[str, str]
    source_urls: list[str]
    total_rows_streamed: int


def harvest_scotus_shadow_docket(
    *,
    disk_probe_dir: Path,
    client: httpx.Client | None = None,
) -> ShadowDocketHarvestResult:
    """Stream 278 MB SCOTUS Shadow Docket v2.0 CSV strictly in memory (ZERO raw disk write)."""
    free_before = assert_w7a_disk_headroom(disk_probe_dir)
    logger.info(
        f"Disk free before SCOTUS Shadow Docket HTTP stream: {free_before:.2f} GiB "
        "(streaming in memory, 0 bytes raw written to disk)."
    )
    own = client is None
    http = _build_client(timeout=180.0) if own else client
    assert http is not None

    hasher = sha256()
    election_rows: list[dict[str, Any]] = []
    annual: dict[int, dict[str, int]] = {}
    total_rows = 0

    try:
        with http.stream("GET", SHADOW_DOCKET_CSV_URL) as resp:
            resp.raise_for_status()

            class _HashingByteStream(io.RawIOBase):
                def __init__(self, byte_iter: Any) -> None:
                    self._iter = iter(byte_iter)
                    self._buf = b""

                def readable(self) -> bool:
                    return True

                def readinto(self, b: bytearray) -> int:
                    while not self._buf:
                        try:
                            chunk = next(self._iter)
                        except StopIteration:
                            return 0
                        if chunk:
                            hasher.update(chunk)
                            self._buf = chunk
                    n = min(len(b), len(self._buf))
                    b[:n] = self._buf[:n]
                    self._buf = self._buf[n:]
                    return n

            csv.field_size_limit(10 * 1024 * 1024)
            text_stream = io.TextIOWrapper(
                io.BufferedReader(_HashingByteStream(resp.iter_bytes(65_536))),
                encoding="utf-8",
                errors="replace",
                newline="",
            )
            reader = csv.DictReader(text_stream)
            for row in reader:
                total_rows += 1
                term_raw = (row.get("term") or "").strip()
                term_int = int(float(term_raw)) if term_raw.replace(".", "", 1).isdigit() else None
                yr_raw = (row.get("year") or "").strip()
                yr_int = int(float(yr_raw)) if yr_raw.replace(".", "", 1).isdigit() else None
                emerg = _parse_shadow_bool(row.get("emergency_application"))
                granted = _parse_shadow_bool(row.get("relief_granted"))
                dissent = _parse_shadow_bool(row.get("dissent"))
                disagree = _parse_shadow_bool(row.get("disagreement"))

                is_elec, is_purcell, match_reason = _match_shadow_election(
                    row, term_int=term_int, emergency_application=emerg
                )

                if term_int is not None:
                    bucket = annual.setdefault(
                        term_int,
                        {
                            "total_orders": 0,
                            "emergency_application_count": 0,
                            "emergency_relief_granted_count": 0,
                            "election_case_count": 0,
                            "election_emergency_count": 0,
                            "election_relief_granted_count": 0,
                            "purcell_related_count": 0,
                            "dissent_count": 0,
                        },
                    )
                    bucket["total_orders"] += 1
                    bucket["emergency_application_count"] += int(emerg)
                    bucket["emergency_relief_granted_count"] += int(emerg and granted)
                    bucket["election_case_count"] += int(is_elec)
                    bucket["election_emergency_count"] += int(is_elec and emerg)
                    bucket["election_relief_granted_count"] += int(is_elec and granted)
                    bucket["purcell_related_count"] += int(is_purcell)
                    bucket["dissent_count"] += int(dissent)

                if not is_elec:
                    continue

                docket_num = _clean_shadow_str(row.get("docket_number")) or f"row_{total_rows}"
                dt_iso, dt_yr = _parse_iso_or_mdy_date(row.get("date"))
                lower_ct = _clean_shadow_str(row.get("lower_ct"))
                pet = _clean_shadow_str(row.get("petitioner"))
                resp_p = _clean_shadow_str(row.get("respondent"))
                st_abbr, fed_circ = _infer_state_and_circuit_from_text(
                    f"{lower_ct or ''} {pet or ''} {resp_p or ''}"
                )
                act_text = _clean_shadow_str(row.get("action_text")) or _clean_shadow_str(
                    row.get("text")
                )
                relief_str = _clean_shadow_str(row.get("relief"))
                action_cls = _clean_shadow_str(row.get("action_class"))
                election_rows.append(
                    {
                        "shadow_record_uid": f"scotus_shadow:{term_int or 'NA'}:{docket_num}:{dt_iso or total_rows}:{len(election_rows)}",
                        "docket_number": docket_num,
                        "term": term_int,
                        "date": dt_iso,
                        "Year": dt_yr or yr_int or term_int,
                        "effective_date": dt_iso,
                        "end_date": None,
                        "ends_kind": None,
                        "source_type": "court_stay" if (emerg and granted) else "court_order",
                        "emergency_application": emerg,
                        "relief_granted": granted,
                        "relief": relief_str,
                        "action_class": action_cls,
                        "dissent": dissent,
                        "disagreement": disagree,
                        "lower_ct": lower_ct,
                        "State_Abbr": st_abbr,
                        "federal_circuit": fed_circ,
                        "petitioner": pet[:300] if pet else None,
                        "respondent": resp_p[:300] if resp_p else None,
                        "gov_petitioner": _parse_shadow_bool(row.get("gov_petitioner")),
                        "gov_respondent": _parse_shadow_bool(row.get("gov_respondent")),
                        "is_election_case": True,
                        "is_purcell_related": is_purcell,
                        "election_match_reason": match_reason,
                        "action_text_excerpt": act_text[:500] if act_text else None,
                        "data_license": "CC0-1.0",
                    }
                )

        el_df = apply_arrow_schema(pd.DataFrame(election_rows), SHADOW_ELECTIONS_SCHEMA)
        if not el_df.empty:
            el_df["State_Abbr"] = normalize_state_abbr(el_df["State_Abbr"])
            el_df = el_df.sort_values(
                ["term", "date", "docket_number", "shadow_record_uid"], kind="mergesort"
            )
            before_dedup = len(el_df)
            el_df = el_df.drop_duplicates(
                subset=["docket_number", "date", "action_class", "petitioner", "respondent"],
                keep="first",
            ).reset_index(drop=True)
            if len(el_df) < before_dedup:
                logger.info(
                    f"Deduplicated {before_dedup - len(el_df)} exact duplicate shadow-docket "
                    f"election order rows ({before_dedup} -> {len(el_df)})."
                )
            # Recompute per-term election/purcell summary counts from the deduplicated election table
            for t in annual:
                annual[t]["election_case_count"] = 0
                annual[t]["election_emergency_count"] = 0
                annual[t]["election_relief_granted_count"] = 0
                annual[t]["purcell_related_count"] = 0
            for erow in el_df.to_dict(orient="records"):
                tval = erow.get("term")
                if tval is None or pd.isna(tval):
                    continue
                t_int = int(tval)
                if t_int in annual:
                    annual[t_int]["election_case_count"] += 1
                    annual[t_int]["election_emergency_count"] += int(
                        bool(erow.get("emergency_application") is True)
                    )
                    annual[t_int]["election_relief_granted_count"] += int(
                        bool(erow.get("relief_granted") is True)
                    )
                    annual[t_int]["purcell_related_count"] += int(
                        bool(erow.get("is_purcell_related") is True)
                    )

        sum_rows = [
            {"term": t, **vals, "data_license": "CC0-1.0"} for t, vals in sorted(annual.items())
        ]
        sum_df = apply_arrow_schema(pd.DataFrame(sum_rows), SHADOW_ANNUAL_SUMMARY_SCHEMA)
        logger.info(
            f"SCOTUS Shadow Docket streamed {total_rows:,} total orders in memory -> "
            f"{len(el_df):,} election orders across {len(sum_df)} terms."
        )
        return ShadowDocketHarvestResult(
            elections_df=el_df,
            annual_summary_df=sum_df,
            raw_sha256={"shadow_docket_database_v2-0.csv": hasher.hexdigest()},
            source_urls=[SHADOW_DOCKET_CSV_URL, SHADOW_DOCKET_DOI_URL],
            total_rows_streamed=total_rows,
        )
    finally:
        if own:
            http.close()


@dataclass(frozen=True)
class CourtListenerCitationsResult:
    df: pd.DataFrame
    raw_sha256: dict[str, str]
    source_urls: list[str]
    provenance_mode: str
    purcell_edge_count: int
    landmark_counts: dict[str, int]


def harvest_courtlistener_purcell_citations(
    *,
    local_courts_dir: Path | None = None,
    s3_timeout_seconds: float = 90.0,
    client: httpx.Client | None = None,
) -> CourtListenerCitationsResult:
    """Extract CourtListener citations to Purcell v. Gonzalez (549 U.S. 1) + 17 voting landmarks.

    Reuses verified local CourtListener Parquets (``court_citations``, ``court_opinions``,
    ``court_citation_map``, ``court_opinion_clusters``, ``court_parentheticals``) when present
    to avoid a 533 MB re-download and enrich every citing opinion with court geography, filing
    date, and parentheticals. Falls back cleanly to in-memory HTTP streaming of
    ``bulk-data/citation-map-2026-09-30.csv.bz2`` via ``bz2.BZ2Decompressor`` when local
    CourtListener Parquets are absent.
    """
    if (
        local_courts_dir is not None
        and (local_courts_dir / "court-citations" / "court_citation_map.parquet").is_file()
    ):
        return _harvest_courtlistener_from_local_parquets(local_courts_dir)
    return _harvest_courtlistener_from_s3_stream(timeout_seconds=s3_timeout_seconds, client=client)


def _harvest_courtlistener_from_local_parquets(base: Path) -> CourtListenerCitationsResult:
    logger.info("Reusing verified local CourtListener Parquet corpus for Purcell citation graph.")
    cites_ds = ds.dataset(base / "court-citations" / "court_citations.parquet", format="parquet")
    ops_ds = ds.dataset(base / "court-opinions" / "court_opinions.parquet", format="parquet")
    cmap_ds = ds.dataset(base / "court-citations" / "court_citation_map.parquet", format="parquet")
    clusters_ds = ds.dataset(
        base / "court-opinion-clusters" / "court_opinion_clusters.parquet", format="parquet"
    )
    paren_ds = ds.dataset(
        base / "court-citations" / "court_parentheticals.parquet", format="parquet"
    )

    vols = sorted({vol for _, vol, _, _, _ in COURTLISTENER_LANDMARK_CASES})
    cites_df = cites_ds.to_table(
        filter=(pc.field("reporter").isin(["U.S.", "S. Ct."])) & (pc.field("volume").isin(vols))
    ).to_pandas()
    key_to_meta = {
        (vol, rep, pg): (name, f"{vol} {rep} {pg}", is_purcell)
        for name, vol, rep, pg, is_purcell in COURTLISTENER_LANDMARK_CASES
    }
    cid_to_landmark: dict[str, tuple[str, str, bool]] = {}
    for row in cites_df.itertuples(index=False):
        k = (str(row.volume).strip(), str(row.reporter).strip(), str(row.page).strip())
        if k in key_to_meta:
            cid_to_landmark[str(row.cluster_id)] = key_to_meta[k]

    target_cids = sorted(cid_to_landmark)
    target_ops_df = ops_ds.to_table(
        columns=["opinion_id", "cluster_id"],
        filter=pc.field("cluster_id").isin(target_cids),
    ).to_pandas()
    oid_to_landmark: dict[str, tuple[str, str, str, bool]] = {}
    for row in target_ops_df.itertuples(index=False):
        cid = str(row.cluster_id)
        name, cite_str, is_purcell = cid_to_landmark[cid]
        oid_to_landmark[str(row.opinion_id)] = (name, cite_str, cid, is_purcell)

    target_oids = sorted(oid_to_landmark)
    edges_df = cmap_ds.to_table(filter=pc.field("cited_opinion_id").isin(target_oids)).to_pandas()
    citing_oids = sorted(edges_df["citing_opinion_id"].astype(str).unique().tolist())

    citing_ops_df = ops_ds.to_table(
        columns=["opinion_id", "cluster_id"],
        filter=pc.field("opinion_id").isin(citing_oids),
    ).to_pandas()
    citing_oid_to_cid = dict(
        zip(
            citing_ops_df["opinion_id"].astype(str),
            citing_ops_df["cluster_id"].astype(str),
            strict=True,
        )
    )
    citing_cids = sorted(set(citing_oid_to_cid.values()))

    clusters_df = clusters_ds.to_table(
        columns=[
            "cluster_id",
            "court_id",
            "court_jurisdiction",
            "case_name",
            "date_filed",
            "precedential_status",
        ],
        filter=pc.field("cluster_id").isin(citing_cids),
    ).to_pandas()
    cluster_meta = {
        str(r.cluster_id): (
            clean_opt_str_scalar(r.court_id),
            clean_opt_str_scalar(r.court_jurisdiction),
            sanitize_ascii_dashes(clean_opt_str_scalar(r.case_name)),
            clean_opt_str_scalar(r.date_filed),
            clean_opt_str_scalar(r.precedential_status),
        )
        for r in clusters_df.itertuples(index=False)
    }

    # Fetch parenthetical descriptions for cited landmark opinions
    paren_df = paren_ds.to_table(
        columns=["described_opinion_id", "describing_opinion_id", "text"],
        filter=pc.field("described_opinion_id").isin(target_oids),
    ).to_pandas()
    paren_lookup: dict[tuple[str, str], str] = {}
    for r in paren_df.itertuples(index=False):
        key = (str(r.described_opinion_id), str(r.describing_opinion_id))
        txt = sanitize_ascii_dashes(clean_opt_str_scalar(r.text))
        if txt and key not in paren_lookup:
            paren_lookup[key] = txt[:400]

    records: list[dict[str, Any]] = []
    landmark_counts: dict[str, int] = {}
    for r in edges_df.itertuples(index=False):
        cited_oid = str(r.cited_opinion_id)
        citing_oid = str(r.citing_opinion_id)
        name, cite_str, cited_cid, is_purcell = oid_to_landmark[cited_oid]
        citing_cid = citing_oid_to_cid.get(citing_oid)
        court_id, court_jur, case_name, raw_date, prec_status = cluster_meta.get(
            citing_cid or "", (None, None, None, None, None)
        )
        st_abbr, fed_circ, court_lvl = resolve_court_geography(
            court_id, court_jurisdiction=court_jur
        )
        date_iso, yr = _parse_iso_or_mdy_date(raw_date)
        depth_val = int(r.depth) if r.depth is not None and not pd.isna(r.depth) else None
        landmark_counts[name] = landmark_counts.get(name, 0) + 1
        records.append(
            {
                "edge_uid": f"cl_edge:{cited_oid}:{citing_oid}",
                "cited_landmark_name": name,
                "cited_landmark_citation": cite_str,
                "cited_cluster_id": cited_cid,
                "cited_opinion_id": cited_oid,
                "citing_opinion_id": citing_oid,
                "citing_cluster_id": citing_cid,
                "citation_depth": depth_val,
                "is_purcell_citation": is_purcell,
                "Year": yr,
                "date_filed": date_iso,
                "effective_date": date_iso,
                "end_date": None,
                "ends_kind": None,
                "source_type": "court_order",
                "State_Abbr": st_abbr,
                "federal_circuit": fed_circ,
                "court_id": court_id,
                "court_level": court_lvl,
                "case_name": case_name,
                "precedential_status": prec_status,
                "parenthetical_text": paren_lookup.get((cited_oid, citing_oid)),
                "provenance_source": "courtlistener_local_parquet_bulk_2026",
                "data_license": "Public Domain / Free Law Project (CourtListener)",
            }
        )

    out = apply_arrow_schema(pd.DataFrame(records), CL_PURCELL_CITATIONS_SCHEMA)
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out = out.drop_duplicates(subset=["edge_uid"], keep="first")
        out = out.sort_values(
            ["is_purcell_citation", "cited_landmark_name", "date_filed", "edge_uid"],
            ascending=[False, True, True, True],
            kind="mergesort",
        ).reset_index(drop=True)

    purcell_cnt = int(out["is_purcell_citation"].fillna(False).astype(bool).sum())
    logger.info(
        f"CourtListener citation graph built from local mirror: {len(out):,} landmark edges "
        f"({purcell_cnt:,} Purcell/RNC-v-DNC edges)."
    )
    return CourtListenerCitationsResult(
        df=out,
        raw_sha256={"courtlistener_s3_key": CL_S3_CITATION_MAP_KEY},
        source_urls=[CL_S3_CITATION_MAP_URL],
        provenance_mode="local_courtlistener_parquet_reuse",
        purcell_edge_count=purcell_cnt,
        landmark_counts=dict(sorted(landmark_counts.items())),
    )


class _CourtListenerStreamTimeout(Exception):
    """Internal control-flow signal to stop a delegated bulk reader cleanly on timeout."""


class _MultiStreamBz2IO(io.RawIOBase):
    """Decompress single or concatenated multi-stream bzip2 bytes without silent truncation."""

    def __init__(self, byte_iter: Iterator[bytes], *, t0: float, timeout_seconds: float) -> None:
        self._iter = iter(byte_iter)
        self._decompressor = bz2.BZ2Decompressor()
        self._buffer = b""
        self._t0, self._timeout = t0, timeout_seconds
        self._exhausted = self.timed_out = False
        self.compressed_bytes = 0

    def readable(self) -> bool:
        return True

    def expired(self) -> bool:
        return time.monotonic() - self._t0 > self._timeout

    def readinto(self, target: Any) -> int:
        while not self._buffer and not self._exhausted:
            chunk = b""
            member_finished = self._decompressor.eof
            if member_finished:
                chunk = self._decompressor.unused_data
                self._decompressor = bz2.BZ2Decompressor()
            if not chunk and self._decompressor.needs_input:
                if self.compressed_bytes > 0 and self.expired():
                    self.timed_out = self._exhausted = True
                    break
                chunk = next((c for c in self._iter if c), b"")
                if not chunk:
                    if not member_finished:
                        raise EOFError("CourtListener bulk: incomplete bzip2 member at source EOF")
                    self._exhausted = True
                    break
                self.compressed_bytes += len(chunk)
            self._buffer = self._decompressor.decompress(
                chunk, max_length=CL_BZ2_DECOMPRESSED_CHUNK
            )
        if not self._buffer:
            return 0
        size = min(len(target), len(self._buffer))
        target[:size] = self._buffer[:size]
        self._buffer = self._buffer[size:]
        return size


def _append_citation_edge(
    records: list[dict[str, Any]],
    landmark_counts: dict[str, int],
    cited: str,
    citing: str,
    depth_s: str,
) -> None:
    name, cite_str, cited_cid, is_purcell = COURTLISTENER_S3_FALLBACK_OIDS[cited]
    landmark_counts[name] = landmark_counts.get(name, 0) + 1
    records.append(
        {
            "edge_uid": f"cl_edge:{cited}:{citing}",
            "cited_landmark_name": name,
            "cited_landmark_citation": cite_str,
            "cited_cluster_id": cited_cid,
            "cited_opinion_id": cited,
            "citing_opinion_id": citing,
            "citation_depth": int(depth_s) if depth_s.isdigit() else None,
            "is_purcell_citation": is_purcell,
            "source_type": "court_order",
            "provenance_source": "",
            "data_license": "Public Domain / Free Law Project (CourtListener)",
        }
    )


def _harvest_courtlistener_via_spicy_docs(
    spicy_cl: tuple[Any, Any, Any],
    timeout_seconds: float,
    s3_key: str | None,
    discover_latest: bool,
    records: list[dict[str, Any]],
    landmark_counts: dict[str, int],
) -> tuple[str, str, bool]:
    """Delegate uncliented S3 streaming directly to spicy_docs.sources.courtlistener."""
    cl_bulk, _, cl_listing = spicy_cl
    targets = set(COURTLISTENER_S3_FALLBACK_OIDS)
    resolved_key, resolved_url = s3_key or CL_S3_CITATION_MAP_KEY, CL_S3_CITATION_MAP_URL
    dump_date: date | None = None
    if s3_key is None and discover_latest:
        try:
            objects = cl_bulk.list_bulk_dumps(prefix=f"{cl_listing.BULK_PREFIX}citation-map-")
            latest = cl_bulk.latest_dump_date(objects, "citation-map")
            chosen = cl_bulk.find_dump(objects, "citation-map", latest) if latest else None
            if chosen is not None:
                resolved_key, resolved_url, dump_date = chosen.key, chosen.url, latest
        except Exception as exc:
            logger.warning(f"spicy_docs S3 listing failed ({exc}); falling back to {resolved_key}.")
    if dump_date is None:
        m_date = re.search(r"citation-map-(\d{4}-\d{2}-\d{2})\.csv\.bz2$", resolved_key)
        if m_date is None:
            raise ValueError(f"Cannot determine citation-map dump_date from key {resolved_key!r}")
        dump_date = date.fromisoformat(m_date.group(1))

    t0, checked_schema, scanned = time.monotonic(), False, 0

    def _row_filter(row: dict[str, Any]) -> bool:
        nonlocal checked_schema, scanned
        if not checked_schema:
            missing = [c for c in ("cited_opinion_id", "citing_opinion_id") if c not in row]
            if missing:
                raise ValueError(f"CourtListener citation-map CSV missing columns {missing}")
            checked_schema = True
        scanned += 1
        if scanned % 4096 == 0 and time.monotonic() - t0 > timeout_seconds:
            raise _CourtListenerStreamTimeout()
        return (row.get("cited_opinion_id") or "").strip() in targets

    reader = cl_bulk.CourtListenerBulkReader(
        "citation-map", dump_date=dump_date, row_filter=_row_filter
    )
    timed_out = False
    try:
        for row in reader.iter_records():
            _append_citation_edge(
                records,
                landmark_counts,
                (row.get("cited_opinion_id") or "").strip(),
                (row.get("citing_opinion_id") or "").strip(),
                (row.get("depth") or "").strip(),
            )
            if time.monotonic() - t0 > timeout_seconds:
                timed_out = True
                break
    except _CourtListenerStreamTimeout:
        timed_out = True
    if timed_out:
        logger.warning(f"CourtListener S3 stream hit {timeout_seconds}s guard; stopping cleanly.")
    return (
        resolved_key,
        getattr(reader, "source_url", None) or resolved_url,
        timed_out or bool(getattr(reader, "stopped_early", False)),
    )


def _consume_citation_map_rows(
    rows: Iterator[Any],
    bz2_io: _MultiStreamBz2IO,
    records: list[dict[str, Any]],
    landmark_counts: dict[str, int],
) -> bool:
    targets = set(COURTLISTENER_S3_FALLBACK_OIDS)
    hit_timeout = False
    try:
        header_row = next(rows, None)
        if header_row is None:
            if bz2_io.timed_out:
                return True
            raise ValueError("CourtListener citation-map CSV is empty (missing header)")
        cols = ["" if c is None else c.removeprefix("\ufeff").strip() for c in header_row]
        if not cols or any(not c for c in cols) or len(set(cols)) != len(cols):
            raise ValueError("CourtListener citation-map header must be nonempty and unique")
        idx = {name: pos for pos, name in enumerate(cols)}
        missing = [c for c in ("cited_opinion_id", "citing_opinion_id") if c not in idx]
        if missing:
            raise ValueError(f"CourtListener citation-map CSV missing required columns {missing}")
        cited_i, citing_i = idx["cited_opinion_id"], idx["citing_opinion_id"]
        depth_i = idx.get("depth")
        for row_num, row in enumerate(rows, start=2):
            if len(row) != len(cols):
                if bz2_io.timed_out:
                    return True
                raise ValueError(
                    f"CourtListener citation-map record {row_num}: expected {len(cols)} cols, got {len(row)}"
                )
            cited = (row[cited_i] or "").strip()
            if cited in targets:
                depth_s = (row[depth_i] or "").strip() if depth_i is not None else ""
                _append_citation_edge(
                    records, landmark_counts, cited, (row[citing_i] or "").strip(), depth_s
                )
            if bz2_io.expired():
                hit_timeout = True
                logger.warning("CourtListener S3 stream hit timeout guard; stopping cleanly.")
                break
    except (UnicodeDecodeError, csv.Error):
        if bz2_io.timed_out:
            return True
        raise
    return hit_timeout or bz2_io.timed_out


def _harvest_courtlistener_from_s3_stream(
    *,
    timeout_seconds: float = 90.0,
    client: httpx.Client | None = None,
    s3_key: str | None = None,
    discover_latest: bool = True,
    use_spicy_docs: bool | None = None,
) -> CourtListenerCitationsResult:
    """Stream CourtListener S3 citation-map .csv.bz2 strictly in memory.

    Delegates to ``spicy_docs.sources.courtlistener`` when installed; falls back to direct
    ``http.stream`` + ``_MultiStreamBz2IO`` + RFC-4180 ``csv.reader`` otherwise.
    """
    spicy_cl = None if use_spicy_docs is False else _load_spicy_docs_courtlistener()
    if use_spicy_docs is True and spicy_cl is None:
        raise ImportError("spicy_docs.sources.courtlistener is not installed in this environment")
    records: list[dict[str, Any]] = []
    landmark_counts: dict[str, int] = {}

    if spicy_cl is not None and client is None:
        resolved_key, resolved_url, truncated = _harvest_courtlistener_via_spicy_docs(
            spicy_cl, timeout_seconds, s3_key, discover_latest, records, landmark_counts
        )
    else:
        own = client is None
        http = _build_client(timeout=timeout_seconds + 15.0) if own else client
        assert http is not None
        resolved_key, resolved_url = s3_key or CL_S3_CITATION_MAP_KEY, CL_S3_CITATION_MAP_URL
        cl_csv = spicy_cl[1] if spicy_cl is not None else None
        try:
            t0 = time.monotonic()
            with http.stream("GET", resolved_url) as resp:
                resp.raise_for_status()
                bz2_io = _MultiStreamBz2IO(
                    resp.iter_bytes(65_536), t0=t0, timeout_seconds=timeout_seconds
                )
                with io.BufferedReader(bz2_io) as raw_stream:
                    if cl_csv is not None:
                        pg_rows = cl_csv.iter_postgres_csv(
                            raw_stream, is_truncated=lambda: bz2_io.timed_out
                        )
                        truncated = _consume_citation_map_rows(
                            pg_rows, bz2_io, records, landmark_counts
                        )
                    else:
                        with io.TextIOWrapper(
                            raw_stream, encoding="utf-8", errors="strict", newline=""
                        ) as tf:
                            truncated = _consume_citation_map_rows(
                                csv.reader(tf), bz2_io, records, landmark_counts
                            )
        finally:
            if own:
                http.close()

    prov = "courtlistener_s3_stream_partial" if truncated else "courtlistener_s3_stream_full"
    for rec in records:
        rec["provenance_source"] = prov
    out = apply_arrow_schema(pd.DataFrame(records), CL_PURCELL_CITATIONS_SCHEMA)
    return CourtListenerCitationsResult(
        df=out,
        raw_sha256={"courtlistener_s3_key": resolved_key},
        source_urls=[resolved_url],
        provenance_mode="s3_bz2_memory_stream_partial" if truncated else "s3_bz2_memory_stream",
        purcell_edge_count=int(out["is_purcell_citation"].fillna(False).astype(bool).sum()),
        landmark_counts=dict(sorted(landmark_counts.items())),
    )


@dataclass(frozen=True)
class UnifiedLitigationHarvestResult:
    cases_df: pd.DataFrame
    shadow_elections_df: pd.DataFrame
    shadow_summary_df: pd.DataFrame
    cl_citations_df: pd.DataFrame
    cases_raw_sha256: dict[str, str]
    cases_source_urls: list[str]
    shadow_raw_sha256: dict[str, str]
    shadow_source_urls: list[str]
    cl_raw_sha256: dict[str, str]
    cl_source_urls: list[str]
    diagnostics: dict[str, Any]


def harvest_all_litigation(
    *,
    disk_probe_dir: Path,
    local_courts_dir: Path | None = None,
) -> UnifiedLitigationHarvestResult:
    """Run all 6 judicial harvesters and assemble unified, schema-locked litigation DataFrames."""
    with _build_client(timeout=60.0) as http:
        dd_rows, dd_sha = harvest_democracy_docket(client=http)
        he_rows, he_sha = harvest_healthy_elections_2020(client=http)
        scdb_rows, scdb_sha = harvest_scdb_voting(client=http)
        fjc_rows, fjc_sha, fjc_diag = harvest_fjc_nos_441(
            disk_probe_dir=disk_probe_dir, client=http
        )
        shadow_res = harvest_scotus_shadow_docket(disk_probe_dir=disk_probe_dir, client=http)
        cl_res = harvest_courtlistener_purcell_citations(local_courts_dir=local_courts_dir)

    all_cases = dd_rows + he_rows + scdb_rows + fjc_rows
    cases_df = apply_arrow_schema(pd.DataFrame(all_cases), PURCELL_CASES_SCHEMA)
    if not cases_df.empty:
        cases_df["State_Abbr"] = normalize_state_abbr(cases_df["State_Abbr"])
        cases_df = cases_df.sort_values(
            ["source_feed", "Year", "State_Abbr", "case_uid"], kind="mergesort"
        ).reset_index(drop=True)

    cases_raw_sha = {**dd_sha, **he_sha, **scdb_sha, **fjc_sha}
    cases_urls = [f"{DD_API_BASE}/cases", HE_AJAX_URL, SCDB_ZIP_URL, FJC_CV88_ZIP_URL]

    feed_counts = cases_df["source_feed"].value_counts().to_dict() if not cases_df.empty else {}
    purcell_total = (
        int(cases_df["purcell_mentioned_flag"].fillna(False).astype(bool).sum())
        if not cases_df.empty
        else 0
    )
    diagnostics = {
        "cases_by_feed": {str(k): int(v) for k, v in sorted(feed_counts.items())},
        "cases_purcell_mentioned_count": purcell_total,
        "fjc_diagnostics": fjc_diag,
        "shadow_docket_total_rows_streamed": shadow_res.total_rows_streamed,
        "shadow_docket_election_rows": int(len(shadow_res.elections_df)),
        "shadow_docket_terms": int(len(shadow_res.annual_summary_df)),
        "courtlistener_provenance_mode": cl_res.provenance_mode,
        "courtlistener_total_landmark_edges": int(len(cl_res.df)),
        "courtlistener_purcell_edges": cl_res.purcell_edge_count,
        "courtlistener_landmark_counts": cl_res.landmark_counts,
    }
    return UnifiedLitigationHarvestResult(
        cases_df=cases_df,
        shadow_elections_df=shadow_res.elections_df,
        shadow_summary_df=shadow_res.annual_summary_df,
        cl_citations_df=cl_res.df,
        cases_raw_sha256=cases_raw_sha,
        cases_source_urls=cases_urls,
        shadow_raw_sha256=shadow_res.raw_sha256,
        shadow_source_urls=shadow_res.source_urls,
        cl_raw_sha256=cl_res.raw_sha256,
        cl_source_urls=cl_res.source_urls,
        diagnostics=diagnostics,
    )
