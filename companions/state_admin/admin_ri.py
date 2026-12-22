"""Tier A zero-key connector for Rhode Island BOE RLA CSVs, ``Gen26_EXPORT.CSV``, and EV JSON API.

Covers all 39 Rhode Island towns/cities mapped to the 5 Rhode Island counties
(``44001``-``44009``) with ``State_Abbr="RI"``.

P0 Staff PII Hygiene Guardrail:
- Both the 2024G Presidential Arlo RLA CSV (5 ``########`` sections) and the 2026G Statewide
  Question 1 Arlo RLA CSV (1 ``########`` section) expose election staff email addresses in the
  ``Last Edited By`` column.
- :func:`scrub_arlo_csv_bytes` strips ``Last Edited By`` (and any other staff email/phone/editor
  columns) AND redacts any embedded email/phone strings **in memory BEFORE writing raw CSV bytes
  to disk**, so zero staff emails ever touch ``data/raw/``.
- Every parsed DataFrame additionally runs :func:`strip_staff_pii_columns` and
  :func:`scrub_free_text_pii` before ``write_parquet_with_receipt``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import io
import json
from pathlib import Path
import re
from typing import Any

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
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    read_excel_calamine,
    scrub_free_text_pii,
    strip_staff_pii_columns,
)
from companions.state_admin.admin_gu import parse_ess_two_row_wide_csv
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_ri"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_ri"

STATE_ABBR: str = "RI"
STATE_FIPS: str = "44"

RI_RLA_INDEX_URL: str = "https://elections.ri.gov/elections/risk-limiting-audit-center"
RI_RLA_2026_Q1_URL: str = (
    "https://elections.ri.gov/sites/g/files/xkgbur756/files/2026-12/"
    "audit-report-RIBOE-November-3-2026-General-Election-Audit-Statewide-Question-1-"
    "2026-12-14T1414Z.csv"
)
RI_RLA_2024_PRES_URL: str = (
    "https://elections.ri.gov/sites/g/files/xkgbur756/files/2024-11/"
    "audit-report-November-5-2024-General-Election-Presidential-Audit-"
    "2024-11-20T17_32%2B00_00.csv"
)
RI_RLA_2026_MANIFEST_URL: str = (
    "https://elections.ri.gov/sites/g/files/xkgbur756/files/2026-11/"
    "RI%202026%20General%20Election%20ballot%20manifest%20final.csv"
)
RI_GEN26_EXPORT_CSV_URL: str = (
    "https://elections.ri.gov/sites/g/files/xkgbur756/files/2026-12/Gen26_EXPORT.CSV"
)
RI_EV_2026_BALLOT_ITEMS_URL: str = (
    "https://electionresults.ri.gov/results/public/api/elections/rhodeisland/"
    "2026StatewideGeneralElection/ballot-items"
)

# All 39 Rhode Island towns/cities mapped to official 5-digit county FIPS (44001..44009).
RI_TOWN_TO_COUNTY_FIPS: dict[str, str] = {
    # Bristol County (44001)
    "BARRINGTON": "44001",
    "BRISTOL": "44001",
    "WARREN": "44001",
    # Kent County (44003)
    "COVENTRY": "44003",
    "EAST GREENWICH": "44003",
    "WARWICK": "44003",
    "WEST GREENWICH": "44003",
    "WEST WARWICK": "44003",
    # Newport County (44005)
    "JAMESTOWN": "44005",
    "LITTLE COMPTON": "44005",
    "MIDDLETOWN": "44005",
    "NEWPORT": "44005",
    "PORTSMOUTH": "44005",
    "TIVERTON": "44005",
    # Providence County (44007)
    "BURRILLVILLE": "44007",
    "CENTRAL FALLS": "44007",
    "CRANSTON": "44007",
    "CUMBERLAND": "44007",
    "EAST PROVIDENCE": "44007",
    "FOSTER": "44007",
    "GLOCESTER": "44007",
    "JOHNSTON": "44007",
    "LINCOLN": "44007",
    "NORTH PROVIDENCE": "44007",
    "NORTH SMITHFIELD": "44007",
    "PAWTUCKET": "44007",
    "PROVIDENCE": "44007",
    "SCITUATE": "44007",
    "SMITHFIELD": "44007",
    "WOONSOCKET": "44007",
    # Washington County (44009)
    "CHARLESTOWN": "44009",
    "EXETER": "44009",
    "HOPKINTON": "44009",
    "NARRAGANSETT": "44009",
    "NEW SHOREHAM": "44009",
    "NORTH KINGSTOWN": "44009",
    "RICHMOND": "44009",
    "SOUTH KINGSTOWN": "44009",
    "WESTERLY": "44009",
}
# RI BOE 2-digit alphabetical town codes 01..39 (matches precinct codes like 0101=Barrington).
RI_TOWNS_ORDERED: tuple[str, ...] = tuple(sorted(RI_TOWN_TO_COUNTY_FIPS))
RI_TOWN_CODE_TO_NAME: dict[str, str] = {
    f"{idx + 1:02d}": town for idx, town in enumerate(RI_TOWNS_ORDERED)
}
_TOWNS_LONGEST_FIRST: tuple[str, ...] = tuple(sorted(RI_TOWN_TO_COUNTY_FIPS, key=len, reverse=True))

_ARLO_SECTION_RE = re.compile(r"^#+\s*(.+?)\s*#+$")
_EMAIL_SCRUB_RE = re.compile(r"(?i)\b(?:mailto:)?[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b")
_PHONE_SCRUB_RE = re.compile(
    r"(?<!\d)(?:tel:)?(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]\d{3}[-.\s]\d{4}(?!\d)"
)
_RI_PII_HEADER_RE = re.compile(
    r"(?:last\s*edited\s*by|edited\s*by|created\s*by|email|e[-_]?mail|phone|telephone|"
    r"contact|creator|editor|staff\s*name|user\s*name)",
    re.IGNORECASE,
)

RI_RLA_BATCH_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("audit_name", pa.string()),
        ("contest_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("municipality_name", pa.string()),
        ("voting_mode", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("batch_name", pa.string()),
        ("ballots_in_batch", pa.int64()),
        ("audited", pa.bool_()),
        ("reported_results", pa.string()),
        ("audit_results", pa.string()),
        ("change_in_results", pa.string()),
        ("change_in_margin", pa.int64()),
        ("combined_batch", pa.string()),
        ("risk_limit", pa.string()),
        ("p_value", pa.float64()),
    ]
)

RI_RLA_MANIFEST_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("municipality_name", pa.string()),
        ("voting_mode", pa.string()),
        ("batch_name", pa.string()),
        ("ballots_in_batch", pa.int64()),
        ("container", pa.string()),
        ("tabulator", pa.string()),
    ]
)

RI_GEN26_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("municipality_name", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_name", pa.string()),
        ("choice_name", pa.string()),
        ("votes", pa.int64()),
        ("is_overvote", pa.bool_()),
        ("is_undervote", pa.bool_()),
        ("is_write_in", pa.bool_()),
    ]
)

RI_EV_API_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_slug", pa.string()),
        ("ballot_item_id", pa.string()),
        ("contest_name", pa.string()),
        ("contest_type", pa.string()),
        ("option_name", pa.string()),
        ("party_abbr", pa.string()),
        ("is_write_in", pa.bool_()),
        ("vote_count", pa.int64()),
        ("election_day_votes", pa.int64()),
        ("early_voting_votes", pa.int64()),
        ("mail_ballot_votes", pa.int64()),
        ("contest_vote_total", pa.int64()),
        ("under_vote_count", pa.int64()),
        ("over_vote_count", pa.int64()),
        ("reporting_units", pa.int64()),
        ("total_units", pa.int64()),
    ]
)

_RI_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Rhode Island 39 towns/cities mapped to 5 counties (44001-44009).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ri_rla_sampled_batches": build_state_admin_spec(
        dataset_id="state_admin_ri_rla_sampled_batches",
        table_name="ri_rla_sampled_batches",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "contest_name", "batch_name"),
        relationships=_RI_BRIDGE_REL,
        caveats=(
            "Staff emails in 'Last Edited By' are stripped in memory BEFORE persisting raw "
            "CSVs and defensively scrubbed via strip_staff_pii_columns + scrub_free_text_pii.",
        ),
        description="Rhode Island BOE Arlo Risk-Limiting Audit sampled batch comparisons.",
    ),
    "ri_rla_ballot_manifest": build_state_admin_spec(
        dataset_id="state_admin_ri_rla_ballot_manifest",
        table_name="ri_rla_ballot_manifest",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "batch_name", "container"),
        relationships=_RI_BRIDGE_REL,
        caveats=("Covers 39 RI municipalities mapped to 5 county FIPS (44001-44009).",),
        description=(
            "Rhode Island BOE RLA ballot manifest batch counts, containers, and tabulators."
        ),
    ),
    "ri_gen26_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_ri_gen26_precinct_results",
        table_name="ri_gen26_precinct_results",
        tier=CONNECTOR_TIER,
        primary_key=(
            "election_year",
            "precinct_code",
            "precinct_name",
            "contest_name",
            "choice_name",
        ),
        relationships=_RI_BRIDGE_REL,
        caveats=("Parsed via shared ES&S 2-row wide CSV parser (>16 KB row-0 header).",),
        description="Rhode Island Gen26_EXPORT.CSV precinct-by-contest vote totals.",
    ),
    "ri_ev_api_results": build_state_admin_spec(
        dataset_id="state_admin_ri_ev_api_results",
        table_name="ri_ev_api_results",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "ballot_item_id", "option_name"),
        caveats=(
            "Mode splits (Election Day, Early Voting, Mail Ballots) + under/overvote fields "
            "from RI Enhanced Voting public JSON API.",
        ),
        description="Rhode Island Enhanced Voting public API contest and voting-mode totals.",
    ),
}


@dataclass(frozen=True)
class RiAdminBuildResult:
    """Outputs and diagnostics from :func:`run_admin_ri`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]
    scrubbed_emails_count: int


def resolve_ri_municipality_and_county(
    label: str | None,
    *,
    precinct_code: str | None = None,
) -> tuple[str | None, str | None, str]:
    """Extract ``(municipality_name, county_fips_2022, voting_mode)`` from an RI batch/precinct."""
    text = clean_opt_str_scalar(label) or ""
    up = " ".join(text.upper().split())

    mode = "election_day"
    if up.startswith("MB ") or " MAIL" in up:
        mode = "mail_ballot"
    elif up.startswith("EV ") or " EV " in f" {up} " or "EARLY" in up:
        mode = "early_voting"

    stripped = re.sub(r"^(?:MB|EV)\s+", "", up)
    for town in _TOWNS_LONGEST_FIRST:
        if stripped == town or stripped.startswith(f"{town} ") or f" {town} " in f" {stripped} ":
            return town, RI_TOWN_TO_COUNTY_FIPS[town], mode

    pcode = clean_opt_str_scalar(precinct_code)
    if pcode:
        digits = re.sub(r"\D", "", pcode)
        if len(digits) >= 4:
            prefix = digits[:2]
            if prefix in RI_TOWN_CODE_TO_NAME:
                town = RI_TOWN_CODE_TO_NAME[prefix]
                return town, RI_TOWN_TO_COUNTY_FIPS[town], mode
    return None, None, mode


def scrub_arlo_csv_bytes(raw_bytes: bytes) -> tuple[bytes, int]:
    """Strip ``Last Edited By``/staff PII columns and redact all emails BEFORE writing raw bytes."""
    text = raw_bytes.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    out_lines: list[str] = []
    scrubbed_count = 0

    idx = 0
    while idx < len(lines):
        line = lines[idx]
        stripped = line.strip()
        if not stripped:
            out_lines.append("")
            idx += 1
            continue
        if _ARLO_SECTION_RE.match(stripped):
            out_lines.append(stripped)
            idx += 1
            # Consume CSV block until next blank line or next section delimiter
            block_lines: list[str] = []
            while idx < len(lines):
                cand = lines[idx]
                if not cand.strip() or _ARLO_SECTION_RE.match(cand.strip()):
                    break
                block_lines.append(cand)
                idx += 1
            if block_lines:
                cleaned_block, n_hits = _scrub_csv_block(block_lines)
                out_lines.extend(cleaned_block)
                scrubbed_count += n_hits
            continue

        # Standalone CSV without section header
        block_lines = []
        while idx < len(lines) and not _ARLO_SECTION_RE.match(lines[idx].strip()):
            if lines[idx].strip():
                block_lines.append(lines[idx])
            idx += 1
        if block_lines:
            cleaned_block, n_hits = _scrub_csv_block(block_lines)
            out_lines.extend(cleaned_block)
            scrubbed_count += n_hits

    final_text = "\n".join(out_lines) + "\n"
    # Final defense-in-depth sweep on serialized text
    extra_hits = len(_EMAIL_SCRUB_RE.findall(final_text))
    if extra_hits:
        scrubbed_count += extra_hits
        final_text = _EMAIL_SCRUB_RE.sub("[REDACTED_EMAIL]", final_text)
    final_text = _PHONE_SCRUB_RE.sub("[REDACTED_PHONE]", final_text)
    return final_text.encode("utf-8"), scrubbed_count


def _scrub_csv_block(block_lines: Sequence[str]) -> tuple[list[str], int]:
    reader = csv.reader(io.StringIO("\n".join(block_lines)))
    rows = list(reader)
    if not rows:
        return [], 0
    header = rows[0]
    drop_indices: set[int] = {
        i for i, col in enumerate(header) if _RI_PII_HEADER_RE.search(col.strip())
    }
    hits = 0
    for row in rows[1:]:
        for i in drop_indices:
            if i < len(row) and _EMAIL_SCRUB_RE.search(row[i]):
                hits += len(_EMAIL_SCRUB_RE.findall(row[i]))

    keep_indices = [i for i in range(len(header)) if i not in drop_indices]
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow([header[i] for i in keep_indices])
    for row in rows[1:]:
        out_row: list[str] = []
        for i in keep_indices:
            val = row[i] if i < len(row) else ""
            em = _EMAIL_SCRUB_RE.findall(val)
            if em:
                hits += len(em)
                val = _EMAIL_SCRUB_RE.sub("[REDACTED_EMAIL]", val)
            val = _PHONE_SCRUB_RE.sub("[REDACTED_PHONE]", val)
            out_row.append(val)
        writer.writerow(out_row)
    return buf.getvalue().splitlines(), hits


def fetch_and_scrub_ri_rla_csv(
    url: str,
    dest: Path,
    *,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> tuple[Path, str, int]:
    """Download RI Arlo RLA CSV in memory, scrub ALL staff emails, then persist atomically."""
    assert_tier_a_url_safe(url)
    target = Path(dest)
    if target.is_file() and target.stat().st_size > 0:
        existing_bytes = target.read_bytes()
        clean_bytes, hits = scrub_arlo_csv_bytes(existing_bytes)
        if clean_bytes != existing_bytes:
            write_text_atomic(clean_bytes.decode("utf-8"), target)
        return target, file_sha256(target), hits

    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing scrubbed raw RI RLA CSV {target}."
        )

    eff_transport = blocked_network_transport() if offline else transport
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        resp = client.get(url)
        resp.raise_for_status()
        raw_bytes = resp.content

    if not raw_bytes:
        raise ValueError(f"Empty 0-byte response from {url}.")
    head_low = raw_bytes[:512].lstrip().lower()
    if any(m in head_low for m in (b"<html", b"<!doctype html", b"cf-mitigated", b"just a moment")):
        raise ValueError(f"Rejected soft-200 HTML/WAF response while expecting CSV from {url}.")

    clean_bytes, scrubbed_hits = scrub_arlo_csv_bytes(raw_bytes)
    write_text_atomic(clean_bytes.decode("utf-8"), target)
    return target, file_sha256(target), scrubbed_hits


def _split_arlo_sections(text: str) -> dict[str, pd.DataFrame]:
    sections: dict[str, pd.DataFrame] = {}
    lines = text.splitlines()
    idx = 0
    while idx < len(lines):
        m = _ARLO_SECTION_RE.match(lines[idx].strip())
        if not m:
            idx += 1
            continue
        sec_name = m.group(1).strip().upper()
        idx += 1
        block: list[str] = []
        while idx < len(lines):
            if not lines[idx].strip() or _ARLO_SECTION_RE.match(lines[idx].strip()):
                break
            block.append(lines[idx])
            idx += 1
        if block:
            sec_df = pd.read_csv(io.StringIO("\n".join(block)), dtype=str, keep_default_na=True)
            sec_df.columns = [str(c).strip() for c in sec_df.columns]
            # Strip both _STAFF_PII_COL_RE and RI-specific 'Last Edited By'
            drop_extra = [c for c in sec_df.columns if _RI_PII_HEADER_RE.search(c)]
            if drop_extra:
                sec_df = sec_df.drop(columns=drop_extra)
            sec_df = strip_staff_pii_columns(sec_df)
            sections[sec_name] = sec_df
    return sections


def _opt_int(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").replace("+", "").strip()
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
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_ri_arlo_rla_csv(
    csv_path: Path,
    *,
    election_year: int,
    default_contest_name: str = "",
) -> pd.DataFrame:
    """Parse a 1-section or 5-section RI Arlo RLA CSV with full staff-email PII scrubbing."""
    path = Path(csv_path)
    clean_bytes, _ = scrub_arlo_csv_bytes(path.read_bytes())
    sections = _split_arlo_sections(clean_bytes.decode("utf-8"))

    audit_name: str | None = None
    risk_limit: str | None = None
    if "AUDIT SETTINGS" in sections and not sections["AUDIT SETTINGS"].empty:
        s0 = sections["AUDIT SETTINGS"].iloc[0]
        audit_name = clean_opt_str_scalar(s0.get("Audit Name"))
        risk_limit = clean_opt_str_scalar(s0.get("Risk Limit"))

    p_value: float | None = None
    contest_from_rounds: str | None = None
    if "ROUNDS" in sections and not sections["ROUNDS"].empty:
        r0 = sections["ROUNDS"].iloc[0]
        contest_from_rounds = clean_opt_str_scalar(r0.get("Contest Name"))
        p_value = _opt_float(r0.get("P-Value"))

    batches_df = sections.get("SAMPLED BATCHES")
    if batches_df is None or batches_df.empty:
        return apply_arrow_schema(pd.DataFrame(), RI_RLA_BATCH_SCHEMA)

    # Identify dynamic contest-suffixed columns (e.g. "Reported Results: State Question 1")
    def _find_pref(prefix: str) -> str | None:
        p_low = prefix.lower()
        for col in batches_df.columns:
            if col.lower().startswith(p_low):
                return col
        return None

    rep_col = _find_pref("Reported Results")
    aud_col = _find_pref("Audit Results")
    chg_res_col = _find_pref("Change in Results")
    chg_mgn_col = _find_pref("Change in Margin")
    inferred_contest = contest_from_rounds or default_contest_name
    if not inferred_contest and rep_col and ":" in rep_col:
        inferred_contest = rep_col.split(":", 1)[1].strip()

    rows: list[dict[str, Any]] = []
    for rec in batches_df.to_dict("records"):
        bname = clean_opt_str_scalar(rec.get("Batch Name"))
        if bname is None:
            continue
        muni, fips, mode = resolve_ri_municipality_and_county(bname)
        aud_str = (clean_opt_str_scalar(rec.get("Audited?")) or "").lower()
        rows.append(
            {
                "election_year": int(election_year),
                "audit_name": audit_name or f"RI {election_year} RLA",
                "contest_name": inferred_contest or "UNKNOWN_CONTEST",
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "municipality_name": muni,
                "voting_mode": mode,
                "jurisdiction_name": clean_opt_str_scalar(rec.get("Jurisdiction Name")),
                "batch_name": bname,
                "ballots_in_batch": _opt_int(rec.get("Ballots in Batch")),
                "audited": aud_str in {"yes", "true", "1"} if aud_str else None,
                "reported_results": clean_opt_str_scalar(rec.get(rep_col)) if rep_col else None,
                "audit_results": clean_opt_str_scalar(rec.get(aud_col)) if aud_col else None,
                "change_in_results": clean_opt_str_scalar(rec.get(chg_res_col))
                if chg_res_col
                else None,
                "change_in_margin": _opt_int(rec.get(chg_mgn_col)) if chg_mgn_col else None,
                "combined_batch": clean_opt_str_scalar(rec.get("Combined Batch")),
                "risk_limit": risk_limit,
                "p_value": p_value,
            }
        )

    out = strip_staff_pii_columns(pd.DataFrame(rows))
    for col in (
        "audit_name",
        "contest_name",
        "batch_name",
        "reported_results",
        "audit_results",
        "change_in_results",
        "combined_batch",
    ):
        if col in out.columns:
            out[col] = scrub_free_text_pii(out[col])
    return apply_arrow_schema(out, RI_RLA_BATCH_SCHEMA)


def parse_ri_ballot_manifest(path: Path, *, election_year: int = 2026) -> pd.DataFrame:
    """Parse an RI RLA ballot manifest CSV or XLSX (via ``python-calamine``)."""
    src = Path(path)
    if src.suffix.lower() in {".xlsx", ".xls"}:
        raw = read_excel_calamine(src, sheet_name=0, header=0)
    else:
        enc = detect_text_encoding(src)
        raw = pd.read_csv(src, dtype=str, encoding=enc, low_memory=False)
    raw.columns = [str(c).strip() for c in raw.columns]
    raw = strip_staff_pii_columns(raw)
    cols_low = {c.lower(): c for c in raw.columns}

    b_col = cols_low.get("batch name") or raw.columns[0]
    n_col = cols_low.get("number of ballots") or cols_low.get("total ballots")
    c_col = cols_low.get("container")
    t_col = cols_low.get("tabulator")

    rows: list[dict[str, Any]] = []
    for rec in raw.to_dict("records"):
        bname = clean_opt_str_scalar(rec.get(b_col))
        if bname is None:
            continue
        cont = clean_opt_str_scalar(rec.get(c_col)) if c_col else None
        muni, fips, mode = resolve_ri_municipality_and_county(bname, precinct_code=cont)
        rows.append(
            {
                "election_year": int(election_year),
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "municipality_name": muni,
                "voting_mode": mode,
                "batch_name": bname,
                "ballots_in_batch": _opt_int(rec.get(n_col)) if n_col else None,
                "container": cont,
                "tabulator": clean_opt_str_scalar(rec.get(t_col)) if t_col else None,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), RI_RLA_MANIFEST_SCHEMA)


def parse_ri_gen26_export_csv(
    csv_path: Path,
    *,
    election_year: int = 2026,
    drop_zero_choice_rows: bool = True,
) -> pd.DataFrame:
    """Parse ``Gen26_EXPORT.CSV`` via shared ES&S 2-row wide parser and map RI county FIPS."""
    _, raw_res = parse_ess_two_row_wide_csv(
        csv_path,
        election_year=election_year,
        state_abbr=STATE_ABBR,
        drop_zero_choice_rows=drop_zero_choice_rows,
    )
    if raw_res.empty:
        return apply_arrow_schema(pd.DataFrame(), RI_GEN26_RESULTS_SCHEMA)

    munis: list[str | None] = []
    fips_list: list[str | None] = []
    for pname, pcode in zip(
        raw_res["precinct_name"].tolist(),
        raw_res["precinct_code"].tolist(),
        strict=True,
    ):
        muni, fips, _ = resolve_ri_municipality_and_county(pname, precinct_code=pcode)
        munis.append(muni)
        fips_list.append(fips)

    out = pd.DataFrame(
        {
            "election_year": raw_res["election_year"],
            "State_Abbr": STATE_ABBR,
            "county_fips_2022": fips_list,
            "municipality_name": munis,
            "precinct_code": raw_res["precinct_code"],
            "precinct_name": raw_res["precinct_name"],
            "contest_name": raw_res["contest_name"],
            "choice_name": raw_res["choice_name"],
            "votes": raw_res["votes"],
            "is_overvote": raw_res["is_overvote"],
            "is_undervote": raw_res["is_undervote"],
            "is_write_in": raw_res["is_write_in"],
        }
    )
    return apply_arrow_schema(out, RI_GEN26_RESULTS_SCHEMA)


def _ev_lang_text(items: Any) -> str | None:
    if isinstance(items, str):
        return clean_opt_str_scalar(items)
    if isinstance(items, list):
        for entry in items:
            if isinstance(entry, Mapping) and entry.get("languageId") == "en":
                return clean_opt_str_scalar(entry.get("text"))
        for entry in items:
            if isinstance(entry, Mapping) and entry.get("text"):
                return clean_opt_str_scalar(entry.get("text"))
    return None


def parse_ri_ev_ballot_items_json(
    payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    election_year: int = 2026,
) -> pd.DataFrame:
    """Parse RI Enhanced Voting public ``/ballot-items`` JSON payload with mode splits."""
    items = payload.get("data", []) if isinstance(payload, Mapping) else list(payload)
    rows: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        item_id = clean_opt_str_scalar(item.get("id"))
        slug = clean_opt_str_scalar(item.get("publishPublicElectionId"))
        cname = _ev_lang_text(item.get("name")) or "UNKNOWN_CONTEST"
        ctype = clean_opt_str_scalar(item.get("contestType"))
        vtot = _opt_int(item.get("voteTotal"))
        uv = _opt_int(item.get("underVoteCount"))
        ov = _opt_int(item.get("overVoteCount"))
        rstat = (
            item.get("reportingStatus") if isinstance(item.get("reportingStatus"), Mapping) else {}
        )
        rep_u = _opt_int(rstat.get("reportingUnits"))
        tot_u = _opt_int(rstat.get("totalUnits"))

        summary = (
            item.get("summaryResults") if isinstance(item.get("summaryResults"), Mapping) else {}
        )
        options = (
            summary.get("ballotOptions") if isinstance(summary.get("ballotOptions"), list) else []
        )
        for opt in options:
            if not isinstance(opt, Mapping):
                continue
            oname = _ev_lang_text(opt.get("name")) or "UNKNOWN_OPTION"
            party_obj = opt.get("party") if isinstance(opt.get("party"), Mapping) else {}
            party_abbr = clean_opt_str_scalar(party_obj.get("abbreviation"))
            ed_v: int | None = None
            ev_v: int | None = None
            mb_v: int | None = None
            for gr in opt.get("groupResults") or []:
                if not isinstance(gr, Mapping):
                    continue
                gname = (_ev_lang_text(gr.get("groupName")) or "").lower()
                gcnt = _opt_int(gr.get("voteCount"))
                if "election day" in gname:
                    ed_v = gcnt
                elif "early" in gname:
                    ev_v = gcnt
                elif "mail" in gname or "absentee" in gname:
                    mb_v = gcnt
            rows.append(
                {
                    "election_year": int(election_year),
                    "State_Abbr": STATE_ABBR,
                    "election_slug": slug,
                    "ballot_item_id": item_id,
                    "contest_name": cname,
                    "contest_type": ctype,
                    "option_name": oname,
                    "party_abbr": party_abbr,
                    "is_write_in": bool(opt.get("isWriteIn", False)),
                    "vote_count": _opt_int(opt.get("voteCount")),
                    "election_day_votes": ed_v,
                    "early_voting_votes": ev_v,
                    "mail_ballot_votes": mb_v,
                    "contest_vote_total": vtot,
                    "under_vote_count": uv,
                    "over_vote_count": ov,
                    "reporting_units": rep_u,
                    "total_units": tot_u,
                }
            )
    return apply_arrow_schema(pd.DataFrame(rows), RI_EV_API_RESULTS_SCHEMA)


def run_admin_ri(
    *,
    data_dir: Path | None = None,
    rla_sources: Sequence[tuple[int, str, str]] | None = None,
    manifest_url: str = RI_RLA_2026_MANIFEST_URL,
    manifest_year: int = 2026,
    gen26_csv_url: str = RI_GEN26_EXPORT_CSV_URL,
    ev_api_url: str = RI_EV_2026_BALLOT_ITEMS_URL,
    datasets: Sequence[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> RiAdminBuildResult:
    """Fetch (or read cached) RI RLA CSVs (scrubbed before raw save), Gen26 CSV, and EV API."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    selected = set(
        datasets if datasets is not None else ("rla_batches", "rla_manifest", "gen26_csv", "ev_api")
    )

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    total_scrubbed_emails = 0

    if "rla_batches" in selected:
        sources = (
            list(rla_sources)
            if rla_sources is not None
            else [
                (2024, "ri_2024_presidential_rla_scrubbed.csv", RI_RLA_2024_PRES_URL),
                (2026, "ri_2026_q1_rla_scrubbed.csv", RI_RLA_2026_Q1_URL),
            ]
        )
        parts: list[pd.DataFrame] = []
        raw_shas: dict[str, str] = {}
        urls_used: list[str] = []
        for yr, fname, url in sources:
            raw_p, raw_sha, n_scrubbed = fetch_and_scrub_ri_rla_csv(
                url,
                paths.raw_dir / fname,
                transport=transport,
                offline=offline,
                timeout=timeout,
            )
            total_scrubbed_emails += n_scrubbed
            parts.append(parse_ri_arlo_rla_csv(raw_p, election_year=yr))
            raw_shas[raw_p.name] = raw_sha
            urls_used.append(url)

        combined = (
            apply_arrow_schema(pd.concat(parts, ignore_index=True), RI_RLA_BATCH_SCHEMA)
            if parts
            else apply_arrow_schema(pd.DataFrame(), RI_RLA_BATCH_SCHEMA)
        )
        pq_p, rec_p = write_parquet_with_receipt(
            combined,
            paths.external_dir / "ri_rla_sampled_batches.parquet",
            source_urls=urls_used,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_shas,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "table": "ri_rla_sampled_batches",
                "scrubbed_staff_emails": total_scrubbed_emails,
            },
        )
        verify_parquet_receipt(pq_p)
        parquets["ri_rla_sampled_batches"] = pq_p
        receipts["ri_rla_sampled_batches"] = rec_p
        row_counts["ri_rla_sampled_batches"] = len(combined)

    if "rla_manifest" in selected:
        dest = paths.raw_dir / f"ri_{manifest_year}_ballot_manifest.csv"
        raw_p, raw_sha = fetch_with_content_guard(
            manifest_url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"RI {manifest_year} RLA ballot manifest",
        )
        man_df = parse_ri_ballot_manifest(raw_p, election_year=manifest_year)
        pq_p, rec_p = write_parquet_with_receipt(
            man_df,
            paths.external_dir / "ri_rla_ballot_manifest.parquet",
            source_urls=[manifest_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={raw_p.name: raw_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": "ri_rla_ballot_manifest"},
        )
        verify_parquet_receipt(pq_p)
        parquets["ri_rla_ballot_manifest"] = pq_p
        receipts["ri_rla_ballot_manifest"] = rec_p
        row_counts["ri_rla_ballot_manifest"] = len(man_df)

    if "gen26_csv" in selected:
        dest = paths.raw_dir / "Gen26_EXPORT.CSV"
        raw_p, raw_sha = fetch_with_content_guard(
            gen26_csv_url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="RI Gen26_EXPORT.CSV",
        )
        res_df = parse_ri_gen26_export_csv(raw_p, election_year=2026)
        pq_p, rec_p = write_parquet_with_receipt(
            res_df,
            paths.external_dir / "ri_gen26_precinct_results.parquet",
            source_urls=[gen26_csv_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={raw_p.name: raw_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": "ri_gen26_precinct_results"},
        )
        verify_parquet_receipt(pq_p)
        parquets["ri_gen26_precinct_results"] = pq_p
        receipts["ri_gen26_precinct_results"] = rec_p
        row_counts["ri_gen26_precinct_results"] = len(res_df)

    if "ev_api" in selected:
        assert_tier_a_url_safe(ev_api_url)
        raw_json = paths.raw_dir / "ri_2026_ev_ballot_items.json"
        out_pq = paths.external_dir / "ri_ev_api_results.parquet"
        payload: Any = None
        if offline:
            if raw_json.is_file():
                payload = json.loads(raw_json.read_text(encoding="utf-8"))
            elif out_pq.is_file() and receipt_path_for(out_pq).is_file():
                rec = verify_parquet_receipt(out_pq)
                parquets["ri_ev_api_results"] = out_pq
                receipts["ri_ev_api_results"] = receipt_path_for(out_pq)
                row_counts["ri_ev_api_results"] = int(rec["row_count"])
            else:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached RI EV JSON {raw_json}."
                )
        else:
            with build_http_client(transport=transport) as client:
                resp = client.get(ev_api_url, timeout=timeout)
                resp.raise_for_status()
                payload = resp.json()
            write_text_atomic(json.dumps(payload), raw_json)

        if payload is not None:
            ev_df = parse_ri_ev_ballot_items_json(payload, election_year=2026)
            pq_p, rec_p = write_parquet_with_receipt(
                ev_df,
                out_pq,
                source_urls=[ev_api_url],
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256={raw_json.name: file_sha256(raw_json)},
                extra_meta={"connector": CONNECTOR_NAME, "table": "ri_ev_api_results"},
            )
            verify_parquet_receipt(pq_p)
            parquets["ri_ev_api_results"] = pq_p
            receipts["ri_ev_api_results"] = rec_p
            row_counts["ri_ev_api_results"] = len(ev_df)

    logger.success(
        f"Rhode Island admin build complete: {row_counts} "
        f"(scrubbed_staff_emails={total_scrubbed_emails})"
    )
    return RiAdminBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
        scrubbed_emails_count=total_scrubbed_emails,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build Rhode Island RLA, Gen26, and EV API tables."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        choices=("rla_batches", "rla_manifest", "gen26_csv", "ev_api"),
        help="Subset of RI datasets to build.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: fail closed unless cached raw or receipt-backed Parquet exists.",
    )
    args = parser.parse_args(argv)
    run_admin_ri(data_dir=args.data_dir, datasets=args.datasets, offline=args.skip_downloads)


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "RI_EV_2026_BALLOT_ITEMS_URL",
    "RI_EV_API_RESULTS_SCHEMA",
    "RI_GEN26_EXPORT_CSV_URL",
    "RI_GEN26_RESULTS_SCHEMA",
    "RI_RLA_2024_PRES_URL",
    "RI_RLA_2026_MANIFEST_URL",
    "RI_RLA_2026_Q1_URL",
    "RI_RLA_BATCH_SCHEMA",
    "RI_RLA_INDEX_URL",
    "RI_RLA_MANIFEST_SCHEMA",
    "RI_TOWN_CODE_TO_NAME",
    "RI_TOWN_TO_COUNTY_FIPS",
    "RiAdminBuildResult",
    "STATE_ABBR",
    "fetch_and_scrub_ri_rla_csv",
    "parse_ri_arlo_rla_csv",
    "parse_ri_ballot_manifest",
    "parse_ri_ev_ballot_items_json",
    "parse_ri_gen26_export_csv",
    "resolve_ri_municipality_and_county",
    "run_admin_ri",
    "scrub_arlo_csv_bytes",
]

if __name__ == "__main__":
    main()
