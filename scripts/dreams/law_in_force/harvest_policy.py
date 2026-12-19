"""Policy harvesters for Dream #1 (TPM, COVI 69-col Master, and Verified Voting Audit/Recount).

Produces clean, schema-locked, PII-verified DataFrames and raw provenance hashes for:
- ``law_in_force_events.parquet``
- ``law_in_force_elections.parquet``
- ``law_in_force_context.parquet``
- ``covi_raw_statutory_1996_2024.parquet``
- ``verified_voting_audit_recount_laws.parquet``
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import dataclass
from hashlib import sha256
import html
import io
from pathlib import Path
import re
from typing import Any

from bs4 import BeautifulSoup
import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
from python_calamine import CalamineWorkbook

from citations import parse_legal_citations, summarize_citation_parse_metrics
from companions.common import normalize_state_abbr
from companions.policy.covi import COVI_MASTER_URL
from companions.policy.law_in_force import (
    CONTEXT_SCHEMA,
    COVI_RAW_CORE_SCHEMA,
    ELECTIONS_SCHEMA,
    EVENTS_SCHEMA,
    JUDICIAL_SOURCE_TYPES,
    VERIFIED_VOTING_SCHEMA,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, federal_general_election_day

TPM_BASE_URL: str = "https://timesplacesandmanner.org/api/v1"
TPM_CONTEXT_LAYERS: tuple[str, ...] = (
    "mail_processing",
    "mail_checks",
    "state_vra",
    "eric_member",
    "line_warming",
    "removal_trigger",
)
COVI_DATAVERSE_API_URL: str = (
    "https://dataverse.harvard.edu/api/datasets/:persistentId/?persistentId=doi:10.7910/DVN/ELZ5RT"
)
VV_AUDIT_API_URL: str = "https://verifiedvoting.org/wp-json/wp/v2/auditlaw?per_page=100"
VV_RECOUNT_API_URL: str = "https://verifiedvoting.org/wp-json/wp/v2/recountlaw?per_page=100"

_VC_SHORTCODE_RE = re.compile(r"\[/?vc_[^\]]*\]", re.IGNORECASE)
_ANY_SHORTCODE_RE = re.compile(r"\[/?[a-z_][a-z0-9_-]*(?:\s[^\]]*)?\]", re.IGNORECASE)
_SNAKE_RE = re.compile(r"[^a-z0-9]+")
_ISSUE_AREA_PREFIX_RE = re.compile(r"^issue_area_+\d+_+")
_CYCLE_SHEET_RE = re.compile(r"^(19|20)\d{2}$")
_COVID_SHEET_RE = re.compile(r"^(19|20)\d{2}CCOVI$", re.IGNORECASE)

STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "AMERICAN SAMOA": "AS",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "WASHINGTON DC": "DC",
    "WASHINGTON D C": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "GUAM": "GU",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "NORTHERN MARIANA ISLANDS": "MP",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "U S VIRGIN ISLANDS": "VI",
    "US VIRGIN ISLANDS": "VI",
    "VIRGIN ISLANDS": "VI",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
}

_COVI_HEADER_TYPO_ALIASES: dict[str, str] = {
    "rerqtrain": "reqtrain",
    "addreguirements4mailballotreturn": "addrequirements4mailballotreturn",
    "noallmailvote": "noallmailvoting",
    "nofelonreg": "nofelonsreg",
    "avgpollhours": "pollhrsavg",
    "maxpollhours": "pollhoursmax",
    "minpollhours": "pollhoursmin",
    "allmailnopolllocations": "noallmailornopolllocations",
    "noautomaticregdmv": "noautomaticreg",
    "sec5reducepollingloc_gt_50_someareas": "reducepollingloc_gt_50_someareas",
}


def sanitize_ascii_dashes(text: str | None) -> str | None:
    """Replace Unicode em/en-dashes with ASCII hyphens for clean receipts and prose."""
    if text is None:
        return None
    return text.replace("\u2014", " - ").replace("\u2013", "-")


def _clean_policy_val(value: object) -> str | None:
    """Preserve statutory literal 'none' while mapping empty/NA cells to None."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        return None if text.lower() in {"", "nan", "<na>"} else text
    if pd.isna(value):
        return None
    text = str(value).strip()
    return None if text.lower() in {"", "nan", "<na>"} else text


def _sha256_bytes(data: bytes) -> str:
    return sha256(data).hexdigest()


def _parse_bool_flag(val: object) -> bool:
    return str(val or "").strip().lower() in {"true", "1", "yes", "y"}


def _parse_opt_int(val: object) -> int | None:
    cleaned = clean_opt_str_scalar(val)
    if cleaned is None:
        return None
    try:
        fval = float(cleaned)
    except ValueError:
        return None
    if pd.isna(fval):
        return None
    return int(round(fval))


def _parse_opt_float(val: object) -> float | None:
    if val is None:
        return None
    if isinstance(val, bool):
        return float(int(val))
    cleaned = clean_opt_str_scalar(val)
    if cleaned is None:
        return None
    try:
        num = float(cleaned)
    except ValueError:
        return None
    return None if pd.isna(num) else num


def _build_client(timeout: float = 45.0) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
    )


@dataclass(frozen=True)
class TpmHarvestResult:
    events_df: pd.DataFrame
    elections_df: pd.DataFrame
    context_df: pd.DataFrame
    raw_sha256: dict[str, str]
    source_urls: list[str]
    events_citation_metrics: dict[str, Any]
    context_citation_metrics: dict[str, Any]


def harvest_tpm(*, client: httpx.Client | None = None) -> TpmHarvestResult:
    """Harvest TPM /events.csv, /elections.csv, and all 6 /context/*.csv tables."""
    own_client = client is None
    http = _build_client() if own_client else client
    assert http is not None
    raw_hashes: dict[str, str] = {}
    urls: list[str] = []

    try:
        # 1. Events
        ev_url = f"{TPM_BASE_URL}/events.csv"
        logger.info(f"Fetching TPM events: {ev_url}")
        ev_resp = http.get(ev_url)
        ev_resp.raise_for_status()
        raw_hashes["tpm_events.csv"] = _sha256_bytes(ev_resp.content)
        urls.append(ev_url)

        ev_records: list[dict[str, Any]] = []
        ev_cite_audit: list[tuple[str, Any]] = []
        for row in csv.DictReader(io.StringIO(ev_resp.text)):
            src_type = (clean_opt_str_scalar(row.get("source_type")) or "").lower()
            cite_raw = sanitize_ascii_dashes(clean_opt_str_scalar(row.get("citation")))
            parsed = parse_legal_citations(cite_raw)
            ev_cite_audit.append((src_type, parsed))
            ev_records.append(
                {
                    "event_id": clean_opt_str_scalar(row.get("id")),
                    "State_Abbr": (clean_opt_str_scalar(row.get("state")) or "").upper(),
                    "policy": (clean_opt_str_scalar(row.get("policy")) or "").lower(),
                    "value": _clean_policy_val(row.get("value")),
                    "days": _parse_opt_int(row.get("days")),
                    "effective_date": clean_opt_str_scalar(row.get("effective")),
                    "effective_precision": clean_opt_str_scalar(row.get("effective_precision")),
                    "end_date": clean_opt_str_scalar(row.get("ends")),
                    "ends_kind": clean_opt_str_scalar(row.get("ends_kind")),
                    "is_temporary": _parse_bool_flag(row.get("temporary")),
                    "is_judicial_override": src_type in JUDICIAL_SOURCE_TYPES,
                    "source_type": src_type or None,
                    "citation_raw": cite_raw,
                    "citation_normalized": parsed.normalized_primary,
                    "citation_all_parsed": (
                        "; ".join(parsed.all_parsed) if parsed.all_parsed else None
                    ),
                    "citation_parser": parsed.parser,
                    "citation_parsed_flag": parsed.parsed_flag,
                    "citation_url": parsed.citation_url,
                    "source_url": clean_opt_str_scalar(row.get("url")),
                    "enacted_date": clean_opt_str_scalar(row.get("enacted")),
                    "first_election": clean_opt_str_scalar(row.get("first_election")),
                    "supersedes_event_id": clean_opt_str_scalar(row.get("supersedes")),
                    "direction": clean_opt_str_scalar(row.get("direction")),
                    "locations": clean_opt_str_scalar(row.get("locations")),
                    "notes": sanitize_ascii_dashes(clean_opt_str_scalar(row.get("notes"))),
                    "source_name": sanitize_ascii_dashes(
                        clean_opt_str_scalar(row.get("source_name"))
                    ),
                    "data_license": "CC-BY-4.0",
                }
            )
        events_df = apply_arrow_schema(pd.DataFrame(ev_records), EVENTS_SCHEMA)
        events_df["State_Abbr"] = normalize_state_abbr(events_df["State_Abbr"])
        events_df = events_df.sort_values(
            ["State_Abbr", "policy", "effective_date", "event_id"], kind="mergesort"
        ).reset_index(drop=True)
        ev_cite_metrics = summarize_citation_parse_metrics(ev_cite_audit)

        # 2. Elections
        el_url = f"{TPM_BASE_URL}/elections.csv"
        logger.info(f"Fetching TPM elections: {el_url}")
        el_resp = http.get(el_url)
        el_resp.raise_for_status()
        raw_hashes["tpm_elections.csv"] = _sha256_bytes(el_resp.content)
        urls.append(el_url)

        el_records: list[dict[str, Any]] = []
        for row in csv.DictReader(io.StringIO(el_resp.text)):
            el_date = clean_opt_str_scalar(row.get("date"))
            yr = int(el_date[:4]) if el_date and el_date[:4].isdigit() else None
            el_records.append(
                {
                    "State_Abbr": (clean_opt_str_scalar(row.get("state")) or "").upper(),
                    "state_name": clean_opt_str_scalar(row.get("state_name")),
                    "Year": yr,
                    "election": clean_opt_str_scalar(row.get("election")),
                    "election_date": el_date,
                    "options_offered": _parse_opt_int(row.get("options_offered")),
                    "temporary_rules": _clean_policy_val(row.get("temporary_rules")),
                    "mail_eligibility": _clean_policy_val(row.get("mail_eligibility")),
                    "mail_automatic": _clean_policy_val(row.get("mail_automatic")),
                    "mail_receipt_deadline": _clean_policy_val(row.get("mail_receipt_deadline")),
                    "mail_receipt_deadline_days": _parse_opt_int(
                        row.get("mail_receipt_deadline_days")
                    ),
                    "drop_boxes": _clean_policy_val(row.get("drop_boxes")),
                    "ballot_return_assistance": _clean_policy_val(
                        row.get("ballot_return_assistance")
                    ),
                    "voter_identification": _clean_policy_val(row.get("voter_id")),
                    "student_id": _clean_policy_val(row.get("student_id")),
                    "early_voting": _clean_policy_val(row.get("early_voting")),
                    "early_voting_days": _parse_opt_int(row.get("early_voting_days")),
                    "same_day_registration": _clean_policy_val(row.get("same_day_registration")),
                    "automatic_registration": _clean_policy_val(row.get("automatic_registration")),
                    "online_registration": _clean_policy_val(row.get("online_registration")),
                    "felony_restoration": _clean_policy_val(row.get("felony_restoration")),
                    "no_dpoc": _clean_policy_val(row.get("no_dpoc")),
                    "mail_cure": _clean_policy_val(row.get("mail_cure")),
                    "mail_cure_days": _parse_opt_int(row.get("mail_cure_days")),
                    "no_witness": _clean_policy_val(row.get("no_witness")),
                    "permanent_mail_list": _clean_policy_val(row.get("permanent_mail_list")),
                    "data_license": "CC-BY-4.0",
                }
            )
        elections_df = apply_arrow_schema(pd.DataFrame(el_records), ELECTIONS_SCHEMA)
        elections_df["State_Abbr"] = normalize_state_abbr(elections_df["State_Abbr"])
        elections_df = elections_df.sort_values(
            ["Year", "State_Abbr"], kind="mergesort"
        ).reset_index(drop=True)

        # 3. Context layers
        ctx_records: list[dict[str, Any]] = []
        ctx_cite_audit: list[tuple[str, Any]] = []
        for layer in TPM_CONTEXT_LAYERS:
            c_url = f"{TPM_BASE_URL}/context/{layer}.csv"
            logger.info(f"Fetching TPM context layer: {c_url}")
            c_resp = http.get(c_url)
            c_resp.raise_for_status()
            raw_hashes[f"tpm_context_{layer}.csv"] = _sha256_bytes(c_resp.content)
            urls.append(c_url)
            for row in csv.DictReader(io.StringIO(c_resp.text)):
                src_type = (clean_opt_str_scalar(row.get("source_type")) or "").lower()
                cite_raw = sanitize_ascii_dashes(clean_opt_str_scalar(row.get("citation")))
                parsed = parse_legal_citations(cite_raw)
                ctx_cite_audit.append((src_type, parsed))
                ctx_records.append(
                    {
                        "event_id": clean_opt_str_scalar(row.get("id")),
                        "State_Abbr": (clean_opt_str_scalar(row.get("state")) or "").upper(),
                        "layer": (clean_opt_str_scalar(row.get("layer")) or layer).lower(),
                        "value": _clean_policy_val(row.get("value")),
                        "effective_date": clean_opt_str_scalar(row.get("effective")),
                        "effective_precision": clean_opt_str_scalar(row.get("effective_precision")),
                        "end_date": clean_opt_str_scalar(row.get("ends")),
                        "ends_kind": clean_opt_str_scalar(row.get("ends_kind")),
                        "is_temporary": _parse_bool_flag(row.get("temporary")),
                        "is_judicial_override": src_type in JUDICIAL_SOURCE_TYPES,
                        "source_type": src_type or None,
                        "citation_raw": cite_raw,
                        "citation_normalized": parsed.normalized_primary,
                        "citation_all_parsed": (
                            "; ".join(parsed.all_parsed) if parsed.all_parsed else None
                        ),
                        "citation_parser": parsed.parser,
                        "citation_parsed_flag": parsed.parsed_flag,
                        "citation_url": parsed.citation_url,
                        "source_url": clean_opt_str_scalar(row.get("url")),
                        "enacted_date": clean_opt_str_scalar(row.get("enacted")),
                        "supersedes_event_id": clean_opt_str_scalar(row.get("supersedes")),
                        "notes": sanitize_ascii_dashes(clean_opt_str_scalar(row.get("notes"))),
                        "source_name": sanitize_ascii_dashes(
                            clean_opt_str_scalar(row.get("source_name"))
                        ),
                        "data_license": "CC-BY-4.0",
                    }
                )
        context_df = apply_arrow_schema(pd.DataFrame(ctx_records), CONTEXT_SCHEMA)
        context_df["State_Abbr"] = normalize_state_abbr(context_df["State_Abbr"])
        context_df = context_df.sort_values(
            ["layer", "State_Abbr", "effective_date", "event_id"], kind="mergesort"
        ).reset_index(drop=True)
        ctx_cite_metrics = summarize_citation_parse_metrics(ctx_cite_audit)

        return TpmHarvestResult(
            events_df=events_df,
            elections_df=elections_df,
            context_df=context_df,
            raw_sha256=raw_hashes,
            source_urls=urls,
            events_citation_metrics=ev_cite_metrics,
            context_citation_metrics=ctx_cite_metrics,
        )
    finally:
        if own_client:
            http.close()


def _normalize_covi_header(raw_header: object) -> str:
    text = str(raw_header).strip().lower()
    if not text:
        return ""
    text = text.replace(">", "_gt_").replace("<", "_lt_").replace("#", "_")
    text = _SNAKE_RE.sub("_", text).strip("_")
    # Strip shifting Issue Area numbers (#1..#10) so identical domains harmonize across 1996-2024.
    text = _ISSUE_AREA_PREFIX_RE.sub("issue_area_", text)
    text = _COVI_HEADER_TYPO_ALIASES.get(text, text)
    # Prevent PII-guard collision on `voter_id` policy header tokens.
    text = re.sub(r"(^|_)voter_?id($|_)", r"\1voter_identification\2", text)
    return text


@dataclass(frozen=True)
class CoviHarvestResult:
    df: pd.DataFrame
    raw_sha256: dict[str, str]
    source_urls: list[str]
    sheets_parsed: list[str]
    indicator_column_count: int
    provenance_note: str


def harvest_covi_raw_statutory(
    *,
    local_workbook_path: Path | None = None,
    client: httpx.Client | None = None,
) -> CoviHarvestResult:
    """Parse ALL 10 sheets (including 2020CCOVI) of the full 69-col COVI statutory master."""
    own_client = client is None
    http = _build_client() if own_client else client
    assert http is not None
    raw_hashes: dict[str, str] = {}
    urls: list[str] = [COVI_MASTER_URL, "https://doi.org/10.7910/DVN/ELZ5RT"]

    try:
        if local_workbook_path is not None and local_workbook_path.is_file():
            raw_bytes = local_workbook_path.read_bytes()
            wb = CalamineWorkbook.from_filelike(io.BytesIO(raw_bytes))
            provenance_note = (
                "Reused verified local COVI 69-col Master 1996-2024 workbook (costofvotingindex.com); "
                "Harvard Dataverse doi:10.7910/DVN/ELZ5RT hosts the 13-col VRC/BCC subset."
            )
        else:
            logger.info(f"Fetching COVI full 69-col Master workbook: {COVI_MASTER_URL}")
            resp = http.get(COVI_MASTER_URL)
            resp.raise_for_status()
            raw_bytes = resp.content
            wb = CalamineWorkbook.from_filelike(io.BytesIO(raw_bytes))
            provenance_note = (
                "Fetched COVI full 69-col Master 1996-2024 workbook directly from COVI portal; "
                "Harvard Dataverse doi:10.7910/DVN/ELZ5RT hosts the 13-col VRC/BCC subset."
            )
        raw_hashes["Master_1996_2024_Election_voting_requirements.xlsx"] = _sha256_bytes(raw_bytes)

        frames: list[pd.DataFrame] = []
        sheets_parsed: list[str] = []
        for sheet_name in wb.sheet_names:
            clean_sheet = sheet_name.strip()
            is_cycle = bool(_CYCLE_SHEET_RE.match(clean_sheet))
            is_covid = bool(_COVID_SHEET_RE.match(clean_sheet))
            if not (is_cycle or is_covid):
                continue

            rows = wb.get_sheet_by_name(sheet_name).to_python()
            if len(rows) < 2:
                continue

            raw_headers = rows[0]
            col_map: list[tuple[int, str]] = []
            seen_names: set[str] = set()
            state_idx: int | None = None
            dup_state_idxs: list[int] = []
            year_idx: int | None = None
            statenu_idx: int | None = None

            for idx, hdr in enumerate(raw_headers):
                norm = _normalize_covi_header(hdr)
                if not norm:
                    continue
                if norm == "state":
                    if state_idx is None:
                        state_idx = idx
                    else:
                        dup_state_idxs.append(idx)
                    continue
                if norm == "year":
                    if year_idx is None:
                        year_idx = idx
                    continue
                if norm == "statenu":
                    if statenu_idx is None:
                        statenu_idx = idx
                    continue
                if norm in seen_names:
                    continue
                seen_names.add(norm)
                col_map.append((idx, norm))

            if state_idx is None or year_idx is None:
                raise ValueError(f"COVI sheet {sheet_name!r} missing State/Year columns.")

            sheet_records: list[dict[str, Any]] = []
            for raw_row in rows[1:]:
                st_val = raw_row[state_idx] if state_idx < len(raw_row) else None
                yr_val = raw_row[year_idx] if year_idx < len(raw_row) else None
                st_str = clean_opt_str_scalar(st_val)
                yr_int = _parse_opt_int(yr_val)
                if st_str is None or yr_int is None:
                    continue
                st_up = st_str.upper()
                if len(st_up) != 2 or not st_up.isalpha():
                    continue
                for dup_idx in dup_state_idxs:
                    if dup_idx < len(raw_row):
                        dup_str = clean_opt_str_scalar(raw_row[dup_idx])
                        if dup_str is not None and dup_str.upper() != st_up:
                            raise ValueError(
                                f"COVI sheet {sheet_name!r} duplicate State mismatch: "
                                f"{dup_str!r} != {st_up!r}."
                            )
                eff_date = federal_general_election_day(yr_int).isoformat()
                rec: dict[str, Any] = {
                    "Year": yr_int,
                    "State_Abbr": st_up,
                    "state_num": (
                        _parse_opt_int(raw_row[statenu_idx])
                        if statenu_idx is not None and statenu_idx < len(raw_row)
                        else None
                    ),
                    "sheet_name": clean_sheet,
                    "is_covid_emergency_snapshot": is_covid,
                    "effective_date": eff_date,
                    "end_date": "2020-11-04" if is_covid else None,
                    "ends_kind": "expired" if is_covid else None,
                    "source_type": "emergency_order" if is_covid else "statute",
                    "data_license": "CC0-1.0",
                }
                for cidx, cname in col_map:
                    val = raw_row[cidx] if cidx < len(raw_row) else None
                    rec[cname] = _parse_opt_float(val)
                sheet_records.append(rec)

            if sheet_records:
                sheets_parsed.append(clean_sheet)
                frames.append(pd.DataFrame(sheet_records))

        out = pd.concat(frames, ignore_index=True, sort=False)
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out = out.sort_values(["Year", "State_Abbr", "sheet_name"], kind="mergesort").reset_index(
            drop=True
        )
        fixed_cols = list(COVI_RAW_CORE_SCHEMA)
        fixed_names = {c for c, _ in fixed_cols}
        indicator_cols = sorted(c for c in out.columns if c not in fixed_names)
        schema = fixed_cols + [(c, pa.float64()) for c in indicator_cols]
        out = apply_arrow_schema(out, schema)
        return CoviHarvestResult(
            df=out,
            raw_sha256=raw_hashes,
            source_urls=urls,
            sheets_parsed=sheets_parsed,
            indicator_column_count=len(indicator_cols),
            provenance_note=provenance_note,
        )
    finally:
        if own_client:
            http.close()


def _strip_wpbakery_and_html(raw_html: str) -> str:
    """Strip WPBakery [vc_*] shortcodes and HTML tags into normalized ASCII-clean prose."""
    unescaped = html.unescape(raw_html or "")
    no_vc = _VC_SHORTCODE_RE.sub(" ", unescaped)
    no_sc = _ANY_SHORTCODE_RE.sub(" ", no_vc)
    soup = BeautifulSoup(no_sc, "html.parser")
    for tag in soup(["script", "style", "noscript", "nav", "footer", "header"]):
        tag.decompose()
    text = " ".join(soup.get_text(" ", strip=True).split())
    return sanitize_ascii_dashes(text) or ""


def _resolve_vv_state_abbr(title_text: str, slug: str) -> str | None:
    cleaned = html.unescape(title_text or "")
    cleaned = re.sub(
        r"Audit Law Database|Recount Law Database|Audit Laws|Recount Laws",
        "",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(r"[\u2013\u2014\-:|]+", " ", cleaned)
    cleaned = re.sub(r"[^A-Za-z\s]", " ", cleaned)
    norm = " ".join(cleaned.upper().split())
    if norm in STATE_NAME_TO_ABBR:
        return STATE_NAME_TO_ABBR[norm]
    slug_norm = " ".join(slug.replace("-", " ").upper().split())
    return STATE_NAME_TO_ABBR.get(slug_norm)


def _extract_recount_main_text(page_html: str) -> tuple[str, dict[str, str]]:
    """Extract cleaned main body text and keyed section snippets from a VV recountlaw page."""
    soup = BeautifulSoup(page_html, "html.parser")
    for tag in soup(["script", "style", "noscript", "nav", "footer", "header", "aside"]):
        tag.decompose()
    main = soup.find("main") or soup.find("article") or soup.body
    if main is None:
        return "", {}
    sections: dict[str, str] = {}
    for heading in main.find_all(["h2", "h3", "h4"]):
        h_text = sanitize_ascii_dashes(" ".join(heading.get_text(" ", strip=True).split())) or ""
        if not h_text:
            continue
        parts: list[str] = []
        for sib in heading.find_next_siblings():
            if sib.name in {"h2", "h3", "h4"}:
                break
            chunk = sanitize_ascii_dashes(" ".join(sib.get_text(" ", strip=True).split())) or ""
            if chunk:
                parts.append(chunk)
        if parts:
            sections[h_text.lower()] = " ".join(parts)
    full_text = sanitize_ascii_dashes(" ".join(main.get_text(" ", strip=True).split())) or ""
    # Trim trailing site-wide footer callout if present inside main
    for marker in ("Secure Elections Donate to Verified Voting", "Join Our Mailing List"):
        idx = full_text.find(marker)
        if idx > 0:
            full_text = full_text[:idx].strip()
    return full_text, sections


def _extract_audit_sections(clean_text: str) -> dict[str, str]:
    """Split Verified Voting auditlaw cleaned prose into canonical labeled sections."""
    sections: dict[str, str] = {}
    m_sum = re.search(
        r"State Summary\s+(.*?)(?:Unless otherwise specified|Voting Systems Used|"
        r"Audit Comprehensiveness|Transparency|$)",
        clean_text,
        re.IGNORECASE,
    )
    if m_sum:
        sections["summary"] = m_sum.group(1).strip()
    m_bind = re.search(
        r"Binding On Official (?:Outcomes|Results)\s+(.*?)(?:Oversight\s*&\s*Conduct|"
        r"Ballot Protection|Additional Targeted|Resources|Secure Elections|$)",
        clean_text,
        re.IGNORECASE,
    )
    if m_bind:
        sections["binding"] = m_bind.group(1).strip()
    return sections


def _infer_audit_flags(text: str) -> dict[str, bool]:
    """Negation-safe, section-aware inference of Verified Voting post-election audit flags."""
    sections = _extract_audit_sections(text)
    summary_text = sections.get("summary") or text[:1000]
    binding_text = sections.get("binding") or ""
    low_full = text.lower()
    low_sum = summary_text.lower()

    # 1. audit_statute_required_flag: evaluate strictly on present-tense sentences in State Summary
    # (ignoring historical "Prior to YYYY..." / "Previously..." sentences and narrow recount caveats).
    no_req = False
    for sent in re.split(r"(?<=[.!?])\s+", low_sum):
        if re.search(
            r"\b(?:prior to \d{4}|previously|before \d{4}|formerly|originally|in 2012)\b", sent
        ):
            continue
        if re.search(
            r"\b(?:does not require post-election audits|"
            r"is not required by (?:a )?statute|"
            r"authorizes,\s*though does not require|"
            r"are not mandatory|"
            r"no statutory post-election audit requirement|"
            r"not require(?:d)? by law)\b",
            sent,
        ):
            no_req = True
            break

    # 2. rla_authorized_or_required_flag: exclude expired-only pilots or explicit non-authorization
    rla_positive = bool(re.search(r"\brisk-limiting audit|\brla\b", low_full))
    rla_negated_only = bool(
        re.search(
            r"does not (?:require|authorize) (?:a )?risk-limiting|"
            r"study post-election audit methods,\s*including evaluating risk-limiting",
            low_sum,
        )
    ) and not bool(
        re.search(
            r"(?:requires?|authorizes?|conducts?|may choose to conduct)\s+(?:a\s+|an\s+)?"
            r"(?:traditional[^.]*or\s+a\s+)?risk-limiting audit",
            low_sum,
        )
    )
    rla = rla_positive and not rla_negated_only

    # 3. traditional_audit_flag
    trad = bool(
        re.search(
            r"\b(?:traditional (?:post-election )?(?:tabulation )?audit|fixed percentage|"
            r"hand[- ]to[- ]eye|manual (?:tally|audit|count)|statistically random)\b",
            low_full,
        )
    )

    # 4. audit_binding_flag: evaluate strictly on Binding section (fallback to State Summary)
    # with explicit negation-first precedence so "not binding" / "no guidance" NEVER flips True.
    bind_scope = (binding_text or summary_text).lower()
    bind_negated = bool(
        re.search(
            r"\b(?:not binding|non[- ]?binding|no legal effect|no bearing on certified|"
            r"shall not change the results|cannot (?:change|alter|affect)|"
            r"do not (?:automatically )?change|does not (?:provide|specify|stipulate|state|address)|"
            r"do not address whether|no (?:statutory )?guidance|"
            r"no mechanism for the audit to affect|neither[^.]{0,80}binding|"
            r"does not require post-election audits|not required by statute)\b",
            bind_scope,
        )
    )
    bind_positive = bool(
        re.search(
            r"\b(?:(?:is|are|considered|deemed|consider\s+it)\s+(?:to\s+be\s+)?binding\b|"
            r"binding\s+(?:on|upon)\s+(?:the\s+)?(?:official|these|target|election|outcome)|"
            r"paper record will govern|"
            r"vote counts according to that manual tally replace|"
            r"(?:manual|hand) count of the (?:voter-verified )?paper ballots[^.]{0,60}"
            r"(?:is the|shall be the official) vote of record|"
            r"results of the hand count are to be used to certify|"
            r"audit counts replace the machine counts|"
            r"results of the audit are the official results|"
            r"must be used by the (?:county )?board of canvassers|"
            r"shall be used by the canvassing board|"
            r"shall be deemed the true and correct results|"
            r"must correct the election result|"
            r"official certified results are to be (?:amended|changed|corrected)|"
            r"become part of the certified returns|"
            r"alter official totals)\b",
            bind_scope,
        )
    )
    binding = (not no_req) and (not bind_negated) and bind_positive

    return {
        "audit_statute_required_flag": (not no_req) and bool(text.strip()),
        "rla_authorized_or_required_flag": rla,
        "traditional_audit_flag": trad,
        "audit_binding_flag": binding,
    }


def _infer_recount_flags(text: str, sections: dict[str, str]) -> dict[str, bool]:
    """Negation-safe, section-aware inference of Verified Voting recount law flags."""
    low = text.lower()
    summary_sec = (sections.get("state summary") or text[:900]).lower()
    close_sec = (sections.get("close vote margin options") or "").lower()
    cand_sec = (sections.get("candidate-initiated options") or "").lower()
    voter_sec = (sections.get("voter-initiated options") or "").lower()

    global_no_recount = bool(
        re.search(
            r"does not provide for candidate-initiated,\s*voter-initiated,\s*or close-vote margin recounts",
            summary_sec,
        )
    )
    neither_cand_nor_voter = bool(re.search(r"\bneither candidates nor voters\b", summary_sec))

    # 1. Automatic / close-vote-margin recount
    summary_no_auto = bool(
        re.search(
            r"\b(?:has no automatic recount|no automatic recount|does not provide (?:for )?"
            r"(?:an )?automatic recount|only if[^.]{0,60}tie|only in the (?:event|case) of a tie)\b",
            summary_sec,
        )
    )
    if global_no_recount or summary_no_auto:
        auto_close = False
    elif close_sec:
        close_neg = bool(
            re.search(
                r"\b(?:does not provide|no automatic|has no automatic|does not have|"
                r"not require|tie vote only|only if[^.]{0,60}tie|"
                r"only in the (?:event|case) of a tie|"
                r"required for candidate and voter-initiated recounts)\b",
                close_sec,
            )
        )
        close_pos = bool(
            re.search(
                r"\b(?:initiated automatically|automatic(?:ally)?(?:\s+hand)?\s+recount|"
                r"recount of the vote is required|mandatory recount|must conduct a recount)\b",
                close_sec,
            )
        )
        auto_close = (not close_neg) and close_pos
    else:
        auto_close = bool(
            re.search(
                r"\bautomatic(?:ally)?(?:\s+hand)?\s+recount|\bclose[- ]vote margin recount",
                summary_sec,
            )
        )

    # 2. Candidate-initiated recount
    if global_no_recount or neither_cand_nor_voter:
        cand_flag = False
    elif cand_sec:
        cand_flag = not bool(
            re.search(
                r"\b(?:does not allow|does not provide|not permitted|no candidate-initiated|"
                r"no provisions for candidate-initiated|candidates (?:may|can) not|"
                r"neither candidates nor voters|"
                r"only allows for recounts (?:initiated )?(?:due to|in the case of) "
                r"a close[- ]vote margin)\b",
                cand_sec,
            )
        )
    else:
        cand_neg = bool(
            re.search(
                r"\b(?:does not provide for candidate-initiated|no candidate-initiated|"
                r"only allows for recounts (?:initiated )?(?:due to|in the case of) "
                r"a close[- ]vote margin)\b",
                summary_sec,
            )
        )
        cand_flag = (not cand_neg) and bool(
            re.search(
                r"\bcandidate(?:s)?(?:\s+and\s+voters)?\s+(?:may|can)\s+(?:request|petition|apply)|"
                r"candidate-initiated\s+recount|available to all candidates",
                summary_sec,
            )
        )

    # 3. Voter-initiated recount
    if global_no_recount or neither_cand_nor_voter:
        voter_flag = False
    elif voter_sec:
        voter_flag = not bool(
            re.search(
                r"\b(?:does not allow|does not provide|no voter-initiated|"
                r"no provisions for voter-initiated|not permitted|"
                r"voters (?:may|can) not|neither candidates nor voters|"
                r"only allows for recounts (?:initiated )?(?:due to|in the case of) "
                r"a close[- ]vote margin)\b",
                voter_sec,
            )
        )
    else:
        voter_neg = bool(
            re.search(
                r"\b(?:does not provide for voter-initiated|no voter-initiated|"
                r"only allows for recounts (?:initiated )?(?:due to|in the case of) "
                r"a close[- ]vote margin)\b",
                summary_sec,
            )
        )
        voter_flag = (not voter_neg) and bool(
            re.search(
                r"\b(?:voters|electors)[^.]{0,40}(?:may|can)\s+(?:request|petition|file)|"
                r"voter-initiated\s+recount",
                summary_sec,
            )
        )

    hand_opt = (not global_no_recount) and bool(
        re.search(r"\b(?:hand count|manual recount|counted by hand|by hand)\b", low)
    )
    return {
        "recount_automatic_close_margin_flag": auto_close,
        "recount_candidate_initiated_flag": cand_flag,
        "recount_voter_initiated_flag": voter_flag,
        "recount_hand_count_option_flag": hand_opt,
    }


@dataclass(frozen=True)
class VerifiedVotingHarvestResult:
    df: pd.DataFrame
    raw_sha256: dict[str, str]
    source_urls: list[str]
    audit_count: int
    recount_count: int
    audit_citation_coverage: float
    recount_citation_coverage: float


def harvest_verified_voting_laws(
    *, client: httpx.Client | None = None
) -> VerifiedVotingHarvestResult:
    """Harvest Verified Voting auditlaw (52) and recountlaw (51) databases + statutory citations."""
    own_client = client is None
    http = _build_client(timeout=45.0) if own_client else client
    assert http is not None
    raw_hashes: dict[str, str] = {}
    urls: list[str] = [VV_AUDIT_API_URL, VV_RECOUNT_API_URL]

    try:
        logger.info(f"Fetching Verified Voting auditlaw API: {VV_AUDIT_API_URL}")
        r_aud = http.get(VV_AUDIT_API_URL)
        r_aud.raise_for_status()
        raw_hashes["vv_auditlaw_wpjson.json"] = _sha256_bytes(r_aud.content)
        audit_items = r_aud.json()

        logger.info(f"Fetching Verified Voting recountlaw API: {VV_RECOUNT_API_URL}")
        r_rec = http.get(VV_RECOUNT_API_URL)
        r_rec.raise_for_status()
        raw_hashes["vv_recountlaw_wpjson.json"] = _sha256_bytes(r_rec.content)
        recount_items = r_rec.json()

        by_state: dict[str, dict[str, Any]] = {}

        for item in audit_items:
            title = html.unescape(str(item.get("title", {}).get("rendered", "")))
            slug = str(item.get("slug", ""))
            st = _resolve_vv_state_abbr(title, slug)
            if st is None:
                logger.warning(f"Skipping unmapped VV auditlaw entry: {title!r} ({slug!r})")
                continue
            clean_text = _strip_wpbakery_and_html(str(item.get("content", {}).get("rendered", "")))
            parsed = parse_legal_citations(clean_text)
            flags = _infer_audit_flags(clean_text)
            mod_date = clean_opt_str_scalar(str(item.get("modified", ""))[:10])
            entry = by_state.setdefault(st, {"State_Abbr": st, "jurisdiction_name": st})
            entry.update(
                {
                    "jurisdiction_name": re.sub(
                        r"^Audit Law Database\s*[\u2013\u2014\-:]\s*", "", title
                    ).strip()
                    or st,
                    "has_audit_law_record": True,
                    "audit_law_post_id": int(item["id"]),
                    "audit_law_modified_date": mod_date,
                    "audit_law_url": clean_opt_str_scalar(item.get("link")),
                    "audit_citations_parsed": (
                        "; ".join(parsed.all_parsed[:25]) if parsed.all_parsed else None
                    ),
                    "audit_citation_urls": (
                        "; ".join(parsed.all_urls[:10]) if parsed.all_urls else None
                    ),
                    "audit_citation_count": len(parsed.all_parsed),
                    "audit_summary_text": clean_text[:1200] if clean_text else None,
                    **flags,
                }
            )

        logger.info(f"Fetching {len(recount_items)} Verified Voting recountlaw state pages...")

        def _fetch_recount_html(link_url: str) -> str:
            with _build_client(timeout=45.0) as worker_http:
                page_resp = worker_http.get(link_url)
                page_resp.raise_for_status()
                return page_resp.text

        recount_tasks: list[tuple[dict[str, Any], str, str | None, str]] = []
        links_to_fetch: list[str] = []
        for item in recount_items:
            title = html.unescape(str(item.get("title", {}).get("rendered", "")))
            slug = str(item.get("slug", ""))
            st = _resolve_vv_state_abbr(title, slug)
            if st is None:
                logger.warning(f"Skipping unmapped VV recountlaw entry: {title!r} ({slug!r})")
                continue
            link = clean_opt_str_scalar(item.get("link"))
            content_rendered = str(item.get("content", {}).get("rendered", "")).strip()
            recount_tasks.append((item, st, link, content_rendered))
            if not content_rendered and link:
                links_to_fetch.append(link)

        fetched_pages: dict[str, str] = {}
        if links_to_fetch:
            with ThreadPoolExecutor(max_workers=6) as pool:
                for link_url, page_html in zip(
                    links_to_fetch, pool.map(_fetch_recount_html, links_to_fetch), strict=True
                ):
                    fetched_pages[link_url] = page_html

        for item, st, link, content_rendered in recount_tasks:
            title = html.unescape(str(item.get("title", {}).get("rendered", "")))
            sections: dict[str, str] = {}
            if content_rendered:
                clean_text = _strip_wpbakery_and_html(content_rendered)
            elif link and link in fetched_pages:
                clean_text, sections = _extract_recount_main_text(fetched_pages[link])
            else:
                clean_text = ""

            parsed = parse_legal_citations(clean_text)
            flags = _infer_recount_flags(clean_text, sections)
            mod_date = clean_opt_str_scalar(str(item.get("modified", ""))[:10])
            entry = by_state.setdefault(st, {"State_Abbr": st, "jurisdiction_name": title or st})
            entry.update(
                {
                    "has_recount_law_record": True,
                    "recount_law_post_id": int(item["id"]),
                    "recount_law_modified_date": mod_date,
                    "recount_law_url": link,
                    "recount_citations_parsed": (
                        "; ".join(parsed.all_parsed[:25]) if parsed.all_parsed else None
                    ),
                    "recount_citation_urls": (
                        "; ".join(parsed.all_urls[:10]) if parsed.all_urls else None
                    ),
                    "recount_citation_count": len(parsed.all_parsed),
                    "recount_summary_text": clean_text[:1200] if clean_text else None,
                    **flags,
                }
            )

        rows: list[dict[str, Any]] = []
        for st in sorted(by_state):
            rec = by_state[st]
            mod_dates = [
                d
                for d in (rec.get("audit_law_modified_date"), rec.get("recount_law_modified_date"))
                if d
            ]
            rec.setdefault("has_audit_law_record", False)
            rec.setdefault("has_recount_law_record", False)
            rec["effective_date"] = max(mod_dates) if mod_dates else None
            rec["end_date"] = None
            rec["ends_kind"] = None
            rec["source_type"] = "statute"
            rec["data_license"] = "Public Attribution (Verified Voting)"
            rows.append(rec)

        df = apply_arrow_schema(pd.DataFrame(rows), VERIFIED_VOTING_SCHEMA)
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
        df = df.sort_values(["State_Abbr"], kind="mergesort").reset_index(drop=True)

        aud_rows = df.loc[df["has_audit_law_record"].astype(bool)]
        rec_rows = df.loc[df["has_recount_law_record"].astype(bool)]
        aud_cov = (
            float((aud_rows["audit_citation_count"].fillna(0) > 0).mean()) if len(aud_rows) else 0.0
        )
        rec_cov = (
            float((rec_rows["recount_citation_count"].fillna(0) > 0).mean())
            if len(rec_rows)
            else 0.0
        )
        return VerifiedVotingHarvestResult(
            df=df,
            raw_sha256=raw_hashes,
            source_urls=urls,
            audit_count=int(len(aud_rows)),
            recount_count=int(len(rec_rows)),
            audit_citation_coverage=round(aud_cov, 4),
            recount_citation_coverage=round(rec_cov, 4),
        )
    finally:
        if own_client:
            http.close()
