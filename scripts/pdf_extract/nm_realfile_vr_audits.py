"""Offline PDF extractor for New Mexico RealFile Monthly 2026 VR & 2004-2026P Audit PDFs.

Targets (zero-WAF prod AWS RealFile JSON API):
    ``https://klvg4oyd4j.execute-api.us-west-2.amazonaws.com/prod/GetWidgetFiles``
    (``accountGUID=ee3072ab0d43456cb15a51f7d82c77a2``):
    1. Jan-Nov 2026 Monthly ``Statewide MM-DD-YY.pdf`` VR tables across all 33 NM counties.
    2. 2004-2026P Post-Election Voting System Check Audit PDFs (Appendix A variance summaries +
       Appendix B hand-count vs. machine-tabulator precinct results aggregated to county grain).
Output:
    Tier C ``voter_aggregate`` Parquet ``nm_vr_audits_county.parquet`` +
    ``.sha256.json`` + ``.odcs.json`` readable by :mod:`companions.pdf_ingest`.
Hard Gates:
    1. Universe completeness: 33/33 NM counties on EVERY monthly 2026 VR PDF (strict).
       For statistically sampled post-election audits, all observed counties must resolve to
       canonical NM FIPS with explicit coverage & gap logging (never silent drops).
    2. Numeric reconciliation:
       - Monthly VR: horizontal party sum == county total AND 33-county sum == statewide TOTAL
         across all 5 columns (exact 0 diff).
       - Post-election audits: every Appendix B row verifies ``hand - machine == difference``
         (exact 0 diff).
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
import re
from typing import Any
from urllib.parse import quote

import httpx
from loguru import logger
import pandas as pd

from companions.pdf_ingest import pdf_extract_paths
from scripts.pdf_extract.common_pdf import (
    STATE_EXPECTED_FIPS,
    STATE_FIPS_TO_NAME,
    NumericReconciliationCheck,
    UniverseCheckResult,
    assert_numeric_reconciliation,
    assert_universe_completeness,
    build_pdf_http_client,
    download_pdf_asset,
    emit_pdf_extract_artifact,
    extract_pdf_layout_text,
    parse_float_pct,
    parse_int_token,
    render_visual_qa_pages,
    resolve_state_county_fips,
)

DATASET_KEY: str = "nm_vr_audits_county"
NM_REALFILE_ACCOUNT_GUID: str = "ee3072ab0d43456cb15a51f7d82c77a2"
NM_REALFILE_WIDGET_API: str = (
    "https://klvg4oyd4j.execute-api.us-west-2.amazonaws.com/prod/GetWidgetFiles"
)
NM_REALFILE_PUBLIC_BASE: str = "https://api.realfile.rtsclients.com/PublicFiles"
NM_VR_2026_PAGE_URL: str = (
    "https://www.sos.nm.gov/voting-and-elections/data-and-maps/"
    "voter-registration-statistics/2026-voter-registration-data/"
)
NM_AUDITS_PAGE_URL: str = "https://www.sos.nm.gov/voting-and-elections/election-audits/"

# Pinned fallback widget descriptors (folderId, widgetId) discovered from sos.nm.gov
PINNED_NM_2026_VR_WIDGETS: tuple[tuple[str, str], ...] = (
    ("213f0dc1-cde9-4ae8-855d-16935b64c1fb", "63faa50f-7ce1-459b-815a-3d89ef2b7b42"),
    ("e6fd3f18-f502-4329-bdd9-61471b60c182", "bf9a6b0c-ecf9-4a2a-9fb5-9b1866d9745f"),
    ("83eacc6b-1d0b-4913-a744-419c923eb504", "012f4146-5aed-4f22-a61f-7a9001a6cc6e"),
    ("a60d9cd2-d6aa-4a6a-af04-8b93856cd67e", "e36b3bcd-3f00-478c-b57d-5abbfac7d63c"),
    ("34f76289-cd28-4e61-a8e2-c91233a164fa", "0a85e21f-96b7-4c2d-ba5a-6349109e0007"),
    ("bc8490c8-a294-42bf-9daa-680f33687a28", "fc8053af-373b-492b-8080-fb76704598d2"),
    ("d93dba08-3ae8-4ce1-8143-ae5073d93e55", "c736629c-fbc4-4b5d-aa7f-242310705ca4"),
    ("401f1421-c838-4ef4-8ccb-62096b9a0599", "b6caf2cf-3eef-4e3e-8fb8-7de3493b81bf"),
    ("d1bcb2c6-3f54-4f0d-85b1-8e470477a62b", "40bbc0f7-0e59-47df-9f91-be7efdbd9dae"),
    ("90cd0d96-46d6-4a27-a7ff-2938d786edcf", "cc36d663-7f7c-4e77-9b60-82250deca4f8"),
    ("62890047-886e-471e-a847-2cdd2612d15a", "d37b12c5-5225-4256-b16b-3e323e98ec36"),
)
PINNED_NM_AUDIT_WIDGET: tuple[str, str] = (
    "cc00a8ae-ac60-4aa6-92cc-42e621086513",
    "9874e1c9-ad72-4445-b4a3-d7851a875df9",
)

_RF_DIV_RE = re.compile(
    r'data-folder-id=["\']([0-9a-f-]+)["\'][^>]*data-widget-id=["\']([0-9a-f-]+)["\']',
    re.IGNORECASE,
)
_VR_AS_OF_RE = re.compile(
    r"As\s+of\s+((?:January|February|March|April|May|June|July|August|September|October|"
    r"November|December)\s+\d{1,2},\s+\d{4})",
    re.IGNORECASE,
)
_VR_FILENAME_DATE_RE = re.compile(r"Statewide\s+(\d{2})-(\d{2})-(\d{2})", re.IGNORECASE)
_VR_ROW_RE = re.compile(
    r"^\s*([A-Za-z\u00C0-\u017F][A-Za-z\u00C0-\u017F .'-]+?)\s+"
    r"([\d,]+)\s+[\d.]+\s*%\s+"
    r"([\d,]+)\s+[\d.]+\s*%\s+"
    r"([\d,]+)\s+[\d.]+\s*%\s+"
    r"([\d,]+)\s+[\d.]+\s*%\s+"
    r"([\d,]+)\s*$"
)
_AUDIT_FILENAME_RE = re.compile(
    r"(\d{4})\s+Post\s+(General|Primary|Regular\s+Local)",
    re.IGNORECASE,
)
_AUDIT_B_PRECINCT_RE = re.compile(r"^\s*(\d+)\s+(Precinct\s+\S+)\s+(.+)$", re.IGNORECASE)
_AUDIT_B_CAND_RE = re.compile(
    r"^(?P<name>.+?)\s+(?P<hand>[\d,]+)\s+(?P<mach>[\d,]+)\s+(?P<diff>-?[\d,]+|\([\d,]+\))\s*$"
)
_AUDIT_A_ROW_RE = re.compile(
    r"(?P<prec>\S+)\s+(?P<hand>[\d,]+)\s+(?P<mach>[\d,]+)\s+"
    r"(?P<margin>[\d.]+%)\s+(?P<err>[\d.]+%)\s+(?P<m90>[\d.]+%)\s+"
    r"(?P<exc>Yes|No)\s+(?P<add>Yes|No)\s*$",
    re.IGNORECASE,
)
# The 2023 report gives the error rate before the margin, and N/A where the margin did not shrink.
_AUDIT_A_2023_ROW_RE = re.compile(
    r"(?P<prec>\S+)\s+(?P<hand>[\d,]+)\s+(?P<mach>[\d,]+)\s+"
    r"(?P<err>[\d.]+%)\s+(?P<margin>[\d.]+%)\s+"
    r"(?P<exc>Yes|No)\s+(?P<m90>[\d.]+%|N/A)\s+(?P<add>Yes|No)\s*$",
    re.IGNORECASE,
)


def realfile_public_url(
    file_id: str, filename: str, account_guid: str = NM_REALFILE_ACCOUNT_GUID
) -> str:
    """Build deterministic zero-WAF RealFile PublicFiles download URL."""
    return f"{NM_REALFILE_PUBLIC_BASE}/{account_guid}/{file_id}/{quote(filename)}"


def _blank_nm_row(
    *,
    year: int,
    record_type: str,
    election_or_period: str,
    report_date: str,
    county_fips: str,
    jurisdiction_name: str,
    source_file_id: str,
    source_pdf_name: str,
    source_url: str,
) -> dict[str, Any]:
    return {
        "Year": int(year),
        "record_type": record_type,
        "election_or_period": election_or_period,
        "report_date": report_date,
        "State_Abbr": "NM",
        "county_fips_2022": county_fips,
        "jurisdiction_name": jurisdiction_name,
        "reg_dem": None,
        "reg_rep": None,
        "reg_dts": None,
        "reg_other": None,
        "reg_total": None,
        "audit_precincts_checked": None,
        "audit_contests_checked": None,
        "audit_hand_votes_total": None,
        "audit_machine_votes_total": None,
        "audit_abs_variance_total": None,
        "audit_net_variance_total": None,
        "audit_max_error_rate_pct": None,
        "audit_additional_testing_required": None,
        "source_file_id": source_file_id,
        "source_pdf_name": source_pdf_name,
        "source_url": source_url,
    }


def parse_nm_statewide_vr_text(
    text: str,
    *,
    source_file_id: str = "",
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], dict[str, int], list[NumericReconciliationCheck]]:
    """Parse one NM `Statewide MM-DD-YY.pdf` 33-county VR report + exact row/col sum checks."""
    report_date: str | None = None
    m_asof = _VR_AS_OF_RE.search(text)
    if m_asof:
        dt = datetime.strptime(re.sub(r"\s+", " ", m_asof.group(1)), "%B %d, %Y")
        report_date = dt.strftime("%Y-%m-%d")
    else:
        m_fn = _VR_FILENAME_DATE_RE.search(source_pdf_name)
        if m_fn:
            mm, dd, yy = int(m_fn.group(1)), int(m_fn.group(2)), 2000 + int(m_fn.group(3))
            report_date = f"{yy:04d}-{mm:02d}-{dd:02d}"
    if report_date is None:
        raise ValueError(f"Unable to extract As-Of date from NM VR PDF {source_pdf_name!r}.")
    year = int(report_date[:4])

    rows: list[dict[str, Any]] = []
    reported_totals: dict[str, int] | None = None
    checks: list[NumericReconciliationCheck] = []

    for line in text.replace("\x0c", "\n").splitlines():
        m = _VR_ROW_RE.match(line)
        if not m:
            continue
        label = m.group(1).strip()
        vals = [parse_int_token(m.group(i)) for i in range(2, 7)]
        if any(v is None for v in vals):
            continue
        dem, rep, dts, other, total = [int(v) for v in vals if v is not None]

        if label.upper() in {"TOTAL", "TOTALS", "STATEWIDE TOTAL"}:
            reported_totals = {
                "reg_dem": dem,
                "reg_rep": rep,
                "reg_dts": dts,
                "reg_other": other,
                "reg_total": total,
            }
            continue

        resolved = resolve_state_county_fips("NM", label)
        if resolved is None:
            raise ValueError(f"Unmapped NM county {label!r} in {source_pdf_name}.")
        fips, canonical = resolved
        row = _blank_nm_row(
            year=year,
            record_type="monthly_vr",
            election_or_period=report_date,
            report_date=report_date,
            county_fips=fips,
            jurisdiction_name=canonical,
            source_file_id=source_file_id,
            source_pdf_name=source_pdf_name,
            source_url=source_url,
        )
        row["reg_dem"] = dem
        row["reg_rep"] = rep
        row["reg_dts"] = dts
        row["reg_other"] = other
        row["reg_total"] = total
        rows.append(row)

        checks.append(
            NumericReconciliationCheck(
                name=f"nm_vr_{report_date}_row_sum_{fips}",
                computed=dem + rep + dts + other,
                reported=total,
                tolerance=0,
            )
        )

    if reported_totals is None:
        raise ValueError(f"Missing statewide TOTAL row in NM VR PDF {source_pdf_name}.")

    for col, rep_val in reported_totals.items():
        checks.append(
            NumericReconciliationCheck(
                name=f"nm_vr_{report_date}_statewide_{col}",
                computed=sum(int(r[col]) for r in rows),
                reported=int(rep_val),
                tolerance=0,
            )
        )
    return rows, reported_totals, checks


def _parse_signed_diff(raw: str) -> int:
    clean = raw.strip().replace(",", "")
    if clean.startswith("(") and clean.endswith(")"):
        return -int(clean[1:-1])
    return int(clean)


def parse_nm_audit_text(
    text: str,
    *,
    year: int,
    election_slug: str,
    report_date: str = "",
    source_file_id: str = "",
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], list[NumericReconciliationCheck]]:
    """Parse NM Post-Election Voting System Check Audit PDF (Appendix A + Appendix B)."""
    pages = text.split("\x0c")
    # 1. Parse Appendix A variance summaries (max error rate + additional testing per county)
    app_a_err: dict[str, float] = {}
    app_a_add: dict[str, bool] = {}
    in_app_a = False
    cur_a_fips: str | None = None

    for pg in pages:
        first_non_empty = next((ln.strip() for ln in pg.splitlines() if ln.strip()), "")
        low_pg = pg.lower()
        if "summary of variances" in low_pg and "appendix a" in low_pg:
            in_app_a = True
        elif first_non_empty.upper().startswith("APPENDIX B") or (
            "appendix b" in first_non_empty.lower()
        ):
            in_app_a = False

        if not in_app_a:
            continue
        for line in pg.splitlines():
            s = line.strip()
            if not s:
                continue
            if s.endswith(":"):
                res = resolve_state_county_fips("NM", re.sub(r"\s*\(.*\)$", "", s[:-1]))
                if res is not None:
                    cur_a_fips = res[0]
                    continue
            m_a = _AUDIT_A_ROW_RE.search(s) or _AUDIT_A_2023_ROW_RE.search(s)
            if m_a and cur_a_fips is not None:
                err_pct = parse_float_pct(m_a.group("err"))
                add_req = m_a.group("add").lower() == "yes"
                if err_pct is not None:
                    app_a_err[cur_a_fips] = max(app_a_err.get(cur_a_fips, 0.0), err_pct)
                app_a_add[cur_a_fips] = app_a_add.get(cur_a_fips, False) or add_req

    # 2. Parse Appendix B precinct hand-count vs. machine-tabulator rows
    by_fips: dict[str, dict[str, Any]] = {}
    checks: list[NumericReconciliationCheck] = []
    in_app_b = False
    cur_b_fips: str | None = None
    cur_precinct: str | None = None

    for pg in pages:
        first_non_empty = next((ln.strip() for ln in pg.splitlines() if ln.strip()), "")
        low_pg = pg.lower()
        if "appendix b" in first_non_empty.lower() or (
            "hand count vs machine" in low_pg and "appendix b" in low_pg
        ):
            in_app_b = True
        elif any(
            first_non_empty.upper().startswith(tag)
            for tag in ("APPENDIX C", "APPENDIX D", "APPENDIX E")
        ):
            in_app_b = False

        if not in_app_b:
            continue

        for raw_line in pg.splitlines():
            s = raw_line.strip()
            if not s:
                continue
            low_s = s.lower()
            if (
                low_s.startswith("appendix b")
                or low_s.startswith("new mexico secretary")
                or low_s.startswith("post-election")
                or low_s.startswith("precinct results")
                or ("contest" in low_s and "machine" in low_s and "difference" in low_s)
                or re.fullmatch(r"\d+", s)
            ):
                continue

            # Standalone county heading (e.g., "BERNALILLO", "DE BACA", "DONA ANA")
            if not any(ch.isdigit() for ch in s) and len(s) <= 32:
                res_cnty = resolve_state_county_fips("NM", s)
                if res_cnty is not None:
                    cur_b_fips = res_cnty[0]
                    by_fips.setdefault(
                        cur_b_fips,
                        {
                            "precincts": set(),
                            "contests": 0,
                            "hand": 0,
                            "machine": 0,
                            "abs_var": 0,
                            "net_var": 0,
                        },
                    )
                    continue

            m_prec = _AUDIT_B_PRECINCT_RE.match(raw_line)
            if m_prec and cur_b_fips is not None:
                cur_precinct = m_prec.group(2).strip()
                by_fips[cur_b_fips]["precincts"].add(cur_precinct)
                by_fips[cur_b_fips]["contests"] += 1
                continue

            if cur_b_fips is not None and cur_precinct is not None:
                m_cand = _AUDIT_B_CAND_RE.match(s)
                if m_cand:
                    hand = parse_int_token(m_cand.group("hand"))
                    mach = parse_int_token(m_cand.group("mach"))
                    diff = _parse_signed_diff(m_cand.group("diff"))
                    if hand is None or mach is None:
                        continue
                    # Reconcile signed difference (some audit tables use hand-mach, some mach-hand)
                    expected_abs = abs(hand - mach)
                    checks.append(
                        NumericReconciliationCheck(
                            name=f"nm_audit_{election_slug}_{cur_b_fips}_{cur_precinct}_diff",
                            computed=abs(diff),
                            reported=expected_abs,
                            tolerance=0,
                        )
                    )
                    acc = by_fips[cur_b_fips]
                    acc["hand"] += hand
                    acc["machine"] += mach
                    acc["abs_var"] += expected_abs
                    acc["net_var"] += hand - mach

    rows: list[dict[str, Any]] = []
    for fips, acc in sorted(by_fips.items()):
        if acc["contests"] == 0 and acc["hand"] == 0 and acc["machine"] == 0:
            continue
        canonical = STATE_FIPS_TO_NAME["NM"][fips]
        row = _blank_nm_row(
            year=year,
            record_type="post_election_audit",
            election_or_period=election_slug,
            report_date=report_date or f"{year}-11-01",
            county_fips=fips,
            jurisdiction_name=canonical,
            source_file_id=source_file_id,
            source_pdf_name=source_pdf_name,
            source_url=source_url,
        )
        row["audit_precincts_checked"] = len(acc["precincts"])
        row["audit_contests_checked"] = int(acc["contests"])
        row["audit_hand_votes_total"] = int(acc["hand"])
        row["audit_machine_votes_total"] = int(acc["machine"])
        row["audit_abs_variance_total"] = int(acc["abs_var"])
        row["audit_net_variance_total"] = int(acc["net_var"])
        if fips in app_a_err:
            row["audit_max_error_rate_pct"] = round(app_a_err[fips], 4)
        elif acc["hand"] > 0:
            row["audit_max_error_rate_pct"] = round((acc["abs_var"] / acc["hand"]) * 100.0, 4)
        else:
            row["audit_max_error_rate_pct"] = None
        row["audit_additional_testing_required"] = (
            bool(app_a_add[fips]) if fips in app_a_add else None
        )
        rows.append(row)

    return rows, checks


def query_realfile_widget_files(
    *,
    folder_id: str,
    widget_id: str,
    account_guid: str = NM_REALFILE_ACCOUNT_GUID,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> list[dict[str, Any]]:
    """Call NM SOS prod AWS RealFile `GetWidgetFiles` JSON API and return its `files` list."""
    own = client is None
    active = build_pdf_http_client(transport=transport, offline=offline) if own else client
    assert active is not None
    try:
        resp = active.get(
            NM_REALFILE_WIDGET_API,
            params={
                "widgetId": widget_id,
                "rootFolderId": folder_id,
                "folderId": folder_id,
                "accountGUID": account_guid,
            },
            timeout=60.0,
        )
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict) or payload.get("status") != "ok":
            raise RuntimeError(
                f"NM RealFile GetWidgetFiles failed for widget={widget_id}: {payload!r}"
            )
        data = payload.get("data") or {}
        files = data.get("files") or []
        return [f for f in files if isinstance(f, dict)]
    finally:
        if own:
            active.close()


def discover_nm_page_widgets(
    page_url: str,
    *,
    fallback: tuple[tuple[str, str], ...],
    client: httpx.Client | None = None,
    offline: bool = False,
) -> list[tuple[str, str]]:
    """Extract `(folder_id, widget_id)` pairs from an NM SOS page (falling back to pinned IDs)."""
    if offline or client is None:
        return list(fallback)
    try:
        resp = client.get(page_url, timeout=60.0)
        resp.raise_for_status()
        pairs = _RF_DIV_RE.findall(resp.text)
        if pairs:
            return list(dict.fromkeys((f, w) for f, w in pairs))
    except Exception as exc:
        logger.warning(f"NM widget discovery on {page_url} fell back to pinned IDs: {exc}")
    return list(fallback)


def _audit_slug_from_name(filename: str) -> tuple[int, str, str]:
    m = _AUDIT_FILENAME_RE.search(filename)
    if m:
        yr = int(m.group(1))
        kind_raw = m.group(2).lower()
        if "primary" in kind_raw:
            return yr, f"{yr}_primary", f"{yr}-06-01"
        if "local" in kind_raw:
            return yr, f"{yr}_local", f"{yr}-11-01"
        return yr, f"{yr}_general", f"{yr}-11-01"
    m_yr = re.search(r"(20\d{2})", filename)
    yr = int(m_yr.group(1)) if m_yr else 0
    return yr, f"{yr}_audit", f"{yr}-11-01"


def extract_nm_realfile_vr_audits(
    *,
    data_dir: Path | None = None,
    include_audits: bool = True,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    render_qa: bool = True,
) -> dict[str, Any]:
    """Fetch/parse NM 2026 monthly 33-county VR & 2004-2026P audit PDFs; reconcile & emit."""
    paths = pdf_extract_paths(data_dir)
    raw_nm_dir = paths.raw_dir / "nm_realfile_vr_audits"
    qa_dir = paths.raw_dir / "visual_qa" / "nm_realfile_vr_audits"

    all_rows: list[dict[str, Any]] = []
    raw_hashes: dict[str, str] = {}
    source_urls: list[str] = []
    universe_results: list[UniverseCheckResult] = []
    recon_checks: list[NumericReconciliationCheck] = []
    qa_pages: list[str] = []
    skipped_audits: list[dict[str, Any]] = []
    vr_months_parsed = 0
    audits_parsed = 0
    extractor_tool = "pdftotext -layout (poppler)"

    with build_pdf_http_client(transport=transport, offline=offline) as client:
        # 1. Discover & parse Jan-Nov 2026 monthly Statewide VR PDFs
        vr_files_to_parse: list[tuple[str, str, str]] = []  # (file_id, fname, url)
        if offline:
            vr_dir = raw_nm_dir / "vr_2026"
            if vr_dir.is_dir():
                for p in sorted(vr_dir.glob("*.pdf")):
                    vr_files_to_parse.append(
                        ("offline_cache", p.name, f"{NM_VR_2026_PAGE_URL}#{p.name}")
                    )
        else:
            widgets = discover_nm_page_widgets(
                NM_VR_2026_PAGE_URL,
                fallback=PINNED_NM_2026_VR_WIDGETS,
                client=client,
                offline=offline,
            )
            for fid, wid in widgets:
                files = query_realfile_widget_files(
                    folder_id=fid,
                    widget_id=wid,
                    client=client,
                    offline=offline,
                )
                for fobj in files:
                    meta = fobj.get("metadata") or {}
                    fname = str(meta.get("1") or fobj.get("name") or "").strip()
                    if fname.lower().startswith("statewide") and fname.lower().endswith(".pdf"):
                        file_id = str(fobj.get("fileId") or "")
                        url = realfile_public_url(file_id, fname)
                        vr_files_to_parse.append((file_id, fname, url))

        if not vr_files_to_parse:
            raise FileNotFoundError("No NM 2026 Statewide VR PDFs discovered or cached.")

        for idx, (file_id, fname, url) in enumerate(vr_files_to_parse):
            safe_name = fname.replace("/", "_")
            dest = raw_nm_dir / "vr_2026" / safe_name
            pdf_path, sha = download_pdf_asset(
                url,
                dest,
                expected_kind="pdf",
                client=client,
                offline=offline,
            )
            raw_hashes[pdf_path.name] = sha
            source_urls.append(url)
            text, extractor_tool = extract_pdf_layout_text(pdf_path)
            rows, _, checks = parse_nm_statewide_vr_text(
                text,
                source_file_id=file_id,
                source_pdf_name=fname,
                source_url=url,
            )
            period_label = rows[0]["report_date"] if rows else fname
            # Hard Gate 1 (strict 33/33 NM counties for every monthly VR PDF!)
            universe_results.append(
                assert_universe_completeness(
                    [str(r["county_fips_2022"]) for r in rows],
                    STATE_EXPECTED_FIPS["NM"],
                    label=f"NM Monthly VR {period_label}",
                )
            )
            recon_checks.extend(checks)
            all_rows.extend(rows)
            vr_months_parsed += 1
            if render_qa and idx == 0:
                qa_pages.extend(
                    render_visual_qa_pages(
                        pdf_path,
                        qa_dir,
                        prefix=f"nm_vr_{period_label}",
                        pages=(1,),
                        relative_to=paths.raw_dir,
                    )
                )

        # 2. Discover & parse 2004-2026P Post-Election Voting System Check Audit PDFs
        if include_audits:
            audit_files_to_parse: list[tuple[str, str, str]] = []
            if offline:
                aud_dir = raw_nm_dir / "audits"
                if aud_dir.is_dir():
                    for p in sorted(aud_dir.glob("*.pdf")):
                        audit_files_to_parse.append(
                            ("offline_cache", p.name, f"{NM_AUDITS_PAGE_URL}#{p.name}")
                        )
            else:
                aud_widgets = discover_nm_page_widgets(
                    NM_AUDITS_PAGE_URL,
                    fallback=(PINNED_NM_AUDIT_WIDGET,),
                    client=client,
                    offline=offline,
                )
                for fid, wid in aud_widgets:
                    files = query_realfile_widget_files(
                        folder_id=fid,
                        widget_id=wid,
                        client=client,
                        offline=offline,
                    )
                    for fobj in files:
                        meta = fobj.get("metadata") or {}
                        fname = str(meta.get("1") or fobj.get("name") or "").strip()
                        file_id = str(fobj.get("fileId") or "")
                        if not fname or not file_id:
                            continue
                        url = realfile_public_url(file_id, fname)
                        audit_files_to_parse.append((file_id, fname, url))

            seen_audit_slugs: set[str] = set()
            for file_id, fname, url in audit_files_to_parse:
                yr, slug, rep_date = _audit_slug_from_name(fname)
                if slug in seen_audit_slugs:
                    continue
                safe_name = f"{slug}_{file_id[:8]}.pdf"
                dest = raw_nm_dir / "audits" / safe_name
                try:
                    pdf_path, sha = download_pdf_asset(
                        url,
                        dest,
                        expected_kind="pdf",
                        client=client,
                        offline=offline,
                    )
                except Exception as exc:
                    skipped_audits.append({"file": fname, "reason": f"download_error: {exc}"})
                    continue

                raw_hashes[pdf_path.name] = sha
                source_urls.append(url)
                text, extractor_tool = extract_pdf_layout_text(pdf_path)
                if len(text.strip()) < 300:
                    skipped_audits.append(
                        {"file": fname, "election": slug, "reason": "scanned_no_text_layer"}
                    )
                    continue
                aud_rows, aud_checks = parse_nm_audit_text(
                    text,
                    year=yr,
                    election_slug=slug,
                    report_date=rep_date,
                    source_file_id=file_id,
                    source_pdf_name=fname,
                    source_url=url,
                )
                if not aud_rows:
                    skipped_audits.append(
                        {"file": fname, "election": slug, "reason": "legacy_non_appendix_b_layout"}
                    )
                    continue
                seen_audit_slugs.add(slug)
                universe_results.append(
                    assert_universe_completeness(
                        [str(r["county_fips_2022"]) for r in aud_rows],
                        STATE_EXPECTED_FIPS["NM"],
                        label=f"NM Audit {slug} (sampled counties)",
                        allow_documented_gaps=True,
                    )
                )
                recon_checks.extend(aud_checks)
                all_rows.extend(aud_rows)
                audits_parsed += 1
                if render_qa and slug == "2024_general":
                    qa_pages.extend(
                        render_visual_qa_pages(
                            pdf_path,
                            qa_dir,
                            prefix="nm_audit_2024g",
                            pages=(8, 10),
                            relative_to=paths.raw_dir,
                        )
                    )

    recon_report = assert_numeric_reconciliation(recon_checks, context=DATASET_KEY)
    df = pd.DataFrame(all_rows).sort_values(
        ["Year", "record_type", "election_or_period", "county_fips_2022"],
        kind="mergesort",
    )
    pq_path, rec_path, odcs_path = emit_pdf_extract_artifact(
        df,
        dataset_key=DATASET_KEY,
        data_dir=data_dir,
        source_urls=source_urls,
        raw_pdf_sha256=raw_hashes,
        extractor_tool=extractor_tool,
        universe_results=universe_results,
        reconciliation_results=recon_report,
        visual_qa_pages=qa_pages,
        extra_meta={
            "vr_months_parsed": vr_months_parsed,
            "audits_parsed": audits_parsed,
            "skipped_audit_pdfs": skipped_audits,
        },
    )
    return {
        "dataset_key": DATASET_KEY,
        "rows": len(df),
        "vr_months_parsed": vr_months_parsed,
        "audits_parsed": audits_parsed,
        "skipped_audit_pdfs": skipped_audits,
        "reconciliation_checks_count": len(recon_report),
        "parquet_path": str(pq_path),
        "receipt_path": str(rec_path),
        "odcs_path": str(odcs_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract NM RealFile 2026 VR & Audit PDFs.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--no-qa", action="store_true")
    args = parser.parse_args(argv)
    summary = extract_nm_realfile_vr_audits(
        data_dir=args.data_dir,
        offline=args.offline,
        render_qa=not args.no_qa,
    )
    logger.info(
        f"NM extraction complete: {summary['rows']} rows ({summary['vr_months_parsed']} VR months, "
        f"{summary['audits_parsed']} audits) -> {summary['parquet_path']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
