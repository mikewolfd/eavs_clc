"""Offline PDF extractor for Tennessee Semi-Annual 95-County Registration & Purge Summaries.

Targets (zero-WAF ``sos.tn.gov/elections/statistics`` -> S3 PDFs):
    - Modern 6-column ``RptSixMonthSum{June,Dec}YYYY.pdf`` (``sos-prod.tnsosgovfiles.com``,
      ``sos-tn-gov-files.tnsosfiles.com``, ``sos-tn-gov-files.s3.amazonaws.com``) and
      historical ``YYYY-{06,12}.pdf`` archives (1997-June 2026).
Output:
    Tier C ``voter_aggregate`` Parquet ``tn_sixmonth_reg_purge.parquet`` +
    ``.sha256.json`` + ``.odcs.json`` readable by :mod:`companions.pdf_ingest`.
Hard Gates:
    1. Universe completeness: 95/95 TN counties on every parsed semi-annual report.
    2. Numeric reconciliation: 95-county sum == reported statewide ``Grand Total`` across
       every numeric column present in each PDF (tolerance <= 1 / exact 0).
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import httpx
from loguru import logger
import pandas as pd

from companions.pdf_ingest import pdf_extract_paths
from scripts.pdf_extract.common_pdf import (
    STATE_EXPECTED_FIPS,
    NumericReconciliationCheck,
    UniverseCheckResult,
    assert_numeric_reconciliation,
    assert_universe_completeness,
    build_pdf_http_client,
    download_pdf_asset,
    emit_pdf_extract_artifact,
    extract_pdf_layout_text,
    parse_int_token,
    render_visual_qa_pages,
    resolve_state_county_fips,
)

DATASET_KEY: str = "tn_sixmonth_reg_purge"
TN_STATS_HUB_URL: str = "https://sos.tn.gov/elections/statistics"

_SIX_COL_ROW_RE = re.compile(
    r"^\s*([A-Za-z][A-Za-z .'-]+?)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s*$"
)
_ONE_COL_ROW_RE = re.compile(r"^\s*([A-Za-z][A-Za-z .'-]+?)\s+([\d,]+)\s*$")
_SIX_NUMS_ONLY_RE = re.compile(
    r"^\s*([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s*$"
)
_ONE_NUM_ONLY_RE = re.compile(r"^\s*([\d,]+)\s*$")
_HREF_PDF_RE = re.compile(r'href=["\']([^"\']+\.pdf(?:\?[^"\']*)?)["\']', re.IGNORECASE)
_RPT_NAME_RE = re.compile(r"RptSixMonthSum(June|Jun|Dec|December)(\d{4})", re.IGNORECASE)
_ARCH_NAME_RE = re.compile(r"/reg/(\d{4})[-_](06|12)\.pdf", re.IGNORECASE)


def _encode_url_spaces(url: str) -> str:
    parts = urlsplit(url.strip())
    return urlunsplit(
        (parts.scheme, parts.netloc, quote(parts.path, safe="/%"), parts.query, parts.fragment)
    )


def parse_tn_sixmonth_text(
    text: str,
    *,
    year: int,
    period_month: int,
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], dict[str, int], list[NumericReconciliationCheck]]:
    """Parse one TN 95-county semi-annual PDF (`six_month_6col` OR legacy `total_only_1col`)."""
    lines = text.replace("\x0c", "\n").splitlines()
    upper_text = text.upper()
    is_six_col = (
        "ENDING" in upper_text
        and "ACTIVE" in upper_text
        and "INACTIVE" in upper_text
        and "PURGE" in upper_text
    )
    report_date = f"{int(year):04d}-{int(period_month):02d}-01"

    rows: list[dict[str, Any]] = []
    seen_fips: set[str] = set()
    reported_totals: dict[str, int] | None = None
    expect_total_nums_next = False

    for raw_line in lines:
        stripped = raw_line.strip()
        if not stripped:
            continue
        up = stripped.upper()

        # Handle Grand Total label on its own line OR inline with numbers
        if "GRAND TOTAL" in up or up.startswith("STATE TOTAL") or up == "TOTAL:":
            if is_six_col:
                m_in = re.search(
                    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)",
                    stripped,
                )
                if m_in:
                    vals = [parse_int_token(m_in.group(i)) for i in range(1, 7)]
                    if all(v is not None for v in vals):
                        iv = [int(v) for v in vals if v is not None]
                        reported_totals = {
                            "ending_active": iv[0],
                            "ending_inactive": iv[1],
                            "new_registration": iv[2],
                            "new_inactive": iv[3],
                            "purge_active": iv[4],
                            "purge_inactive": iv[5],
                        }
                        expect_total_nums_next = False
                        continue
            else:
                m_in1 = re.search(r"([\d,]+)\s*$", stripped)
                if m_in1:
                    val1 = parse_int_token(m_in1.group(1))
                    if val1 is not None:
                        reported_totals = {"ending_total_registrations": int(val1)}
                        expect_total_nums_next = False
                        continue
            expect_total_nums_next = True
            continue

        if expect_total_nums_next:
            if is_six_col:
                m6 = _SIX_NUMS_ONLY_RE.match(stripped)
                if m6:
                    vals = [parse_int_token(m6.group(i)) for i in range(1, 7)]
                    if all(v is not None for v in vals):
                        iv = [int(v) for v in vals if v is not None]
                        reported_totals = {
                            "ending_active": iv[0],
                            "ending_inactive": iv[1],
                            "new_registration": iv[2],
                            "new_inactive": iv[3],
                            "purge_active": iv[4],
                            "purge_inactive": iv[5],
                        }
                        expect_total_nums_next = False
                        continue
            else:
                m1 = _ONE_NUM_ONLY_RE.match(stripped)
                if m1:
                    val1 = parse_int_token(m1.group(1))
                    if val1 is not None:
                        reported_totals = {"ending_total_registrations": int(val1)}
                        expect_total_nums_next = False
                        continue
            expect_total_nums_next = False

        if is_six_col:
            m = _SIX_COL_ROW_RE.match(raw_line)
            if not m:
                continue
            county_raw = m.group(1).strip()
            resolved = resolve_state_county_fips("TN", county_raw)
            if resolved is None:
                continue
            fips, canonical = resolved
            if fips in seen_fips:
                continue
            seen_fips.add(fips)
            vals = [parse_int_token(m.group(i)) for i in range(2, 8)]
            if any(v is None for v in vals):
                continue
            iv = [int(v) for v in vals if v is not None]
            rows.append(
                {
                    "Year": int(year),
                    "period_month": int(period_month),
                    "report_date": report_date,
                    "State_Abbr": "TN",
                    "county_fips_2022": fips,
                    "jurisdiction_name": canonical,
                    "ending_active": iv[0],
                    "ending_inactive": iv[1],
                    "ending_total_registrations": iv[0] + iv[1],
                    "new_registration": iv[2],
                    "new_inactive": iv[3],
                    "purge_active": iv[4],
                    "purge_inactive": iv[5],
                    "purge_total": iv[4] + iv[5],
                    "report_format": "six_month_6col",
                    "source_pdf_name": source_pdf_name,
                    "source_url": source_url,
                }
            )
        else:
            m = _ONE_COL_ROW_RE.match(raw_line)
            if not m:
                continue
            county_raw = m.group(1).strip()
            resolved = resolve_state_county_fips("TN", county_raw)
            if resolved is None:
                continue
            fips, canonical = resolved
            if fips in seen_fips:
                continue
            seen_fips.add(fips)
            total_reg = parse_int_token(m.group(2))
            if total_reg is None:
                continue
            rows.append(
                {
                    "Year": int(year),
                    "period_month": int(period_month),
                    "report_date": report_date,
                    "State_Abbr": "TN",
                    "county_fips_2022": fips,
                    "jurisdiction_name": canonical,
                    "ending_active": None,
                    "ending_inactive": None,
                    "ending_total_registrations": int(total_reg),
                    "new_registration": None,
                    "new_inactive": None,
                    "purge_active": None,
                    "purge_inactive": None,
                    "purge_total": None,
                    "report_format": "total_only_1col",
                    "source_pdf_name": source_pdf_name,
                    "source_url": source_url,
                }
            )

    if reported_totals is None:
        raise ValueError(
            f"Missing statewide Grand Total in TN report {source_pdf_name} ({report_date})."
        )

    checks: list[NumericReconciliationCheck] = []
    for col, rep_val in reported_totals.items():
        computed = sum(int(r[col]) for r in rows if r[col] is not None)
        checks.append(
            NumericReconciliationCheck(
                name=f"tn_{report_date}_{col}",
                computed=computed,
                reported=int(rep_val),
                tolerance=1,
            )
        )
    return rows, reported_totals, checks


def discover_tn_sixmonth_pdfs(
    *,
    min_year: int = 1997,
    max_year: int = 2026,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> list[dict[str, Any]]:
    """Discover semi-annual TN registration/purge PDFs from `sos.tn.gov/elections/statistics`."""
    if offline:
        return []
    own = client is None
    active = build_pdf_http_client(transport=transport, offline=offline) if own else client
    assert active is not None
    try:
        resp = active.get(TN_STATS_HUB_URL, timeout=60.0)
        resp.raise_for_status()
        by_period: dict[tuple[int, int], dict[str, Any]] = {}
        for raw_href in _HREF_PDF_RE.findall(resp.text):
            url = _encode_url_spaces(raw_href)
            m_rpt = _RPT_NAME_RE.search(url)
            if m_rpt:
                mo_str = m_rpt.group(1).lower()
                mo = 6 if mo_str.startswith("jun") else 12
                yr = int(m_rpt.group(2))
                if min_year <= yr <= max_year:
                    by_period[(yr, mo)] = {
                        "year": yr,
                        "period_month": mo,
                        "url": url,
                        "filename": f"tn_sixmonth_{yr}_{mo:02d}.pdf",
                    }
                continue
            m_arch = _ARCH_NAME_RE.search(url)
            if m_arch:
                yr = int(m_arch.group(1))
                mo = int(m_arch.group(2))
                if min_year <= yr <= max_year and (yr, mo) not in by_period:
                    by_period[(yr, mo)] = {
                        "year": yr,
                        "period_month": mo,
                        "url": url,
                        "filename": f"tn_sixmonth_{yr}_{mo:02d}.pdf",
                    }
        return [by_period[k] for k in sorted(by_period)]
    finally:
        if own:
            active.close()


def extract_tn_sixmonth(
    *,
    data_dir: Path | None = None,
    min_year: int = 1997,
    max_year: int = 2026,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    render_qa: bool = True,
) -> dict[str, Any]:
    """Download/parse TN 1997-2026 semi-annual 95-county PDFs, reconcile, and emit Parquet."""
    paths = pdf_extract_paths(data_dir)
    raw_tn_dir = paths.raw_dir / "tn_sixmonth"
    qa_dir = paths.raw_dir / "visual_qa" / "tn_sixmonth"

    if offline:
        targets = []
        if raw_tn_dir.is_dir():
            for p in sorted(raw_tn_dir.glob("tn_sixmonth_*.pdf")):
                m = re.match(r"tn_sixmonth_(\d{4})_(\d{2})\.pdf$", p.name)
                if m:
                    yr, mo = int(m.group(1)), int(m.group(2))
                    if min_year <= yr <= max_year:
                        targets.append(
                            {
                                "year": yr,
                                "period_month": mo,
                                "url": f"{TN_STATS_HUB_URL}#{p.name}",
                                "filename": p.name,
                            }
                        )
        if not targets:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): no cached TN PDFs in {raw_tn_dir}."
            )
    else:
        targets = discover_tn_sixmonth_pdfs(
            min_year=min_year,
            max_year=max_year,
            transport=transport,
            offline=offline,
        )
        if not targets:
            raise RuntimeError(f"Zero TN six-month summary PDFs discovered at {TN_STATS_HUB_URL}.")

    all_rows: list[dict[str, Any]] = []
    raw_hashes: dict[str, str] = {}
    source_urls: list[str] = []
    universe_results: list[UniverseCheckResult] = []
    recon_checks: list[NumericReconciliationCheck] = []
    qa_pages: list[str] = []
    skipped_unreadable: list[dict[str, Any]] = []
    extractor_tool = "pdftotext -layout (poppler)"

    with build_pdf_http_client(transport=transport, offline=offline) as client:
        for idx, item in enumerate(targets):
            yr = int(item["year"])
            mo = int(item["period_month"])
            url = str(item["url"])
            dest = raw_tn_dir / str(item["filename"])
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

            if len(text.strip()) < 200:
                logger.warning(
                    f"Skipping scanned TN PDF {pdf_path.name} ({len(text.strip())} chars)"
                )
                skipped_unreadable.append(
                    {
                        "period": f"{yr:04d}-{mo:02d}",
                        "filename": pdf_path.name,
                        "reason": "image_only_no_text_layer",
                    }
                )
                continue

            rows, _, checks = parse_tn_sixmonth_text(
                text,
                year=yr,
                period_month=mo,
                source_pdf_name=pdf_path.name,
                source_url=url,
            )
            universe_results.append(
                assert_universe_completeness(
                    [str(r["county_fips_2022"]) for r in rows],
                    STATE_EXPECTED_FIPS["TN"],
                    label=f"TN {yr:04d}-{mo:02d} Six-Month Summary",
                )
            )
            recon_checks.extend(checks)
            all_rows.extend(rows)

            if render_qa and idx in {0, len(targets) - 1}:
                qa_pages.extend(
                    render_visual_qa_pages(
                        pdf_path,
                        qa_dir,
                        prefix=f"tn_{yr}_{mo:02d}",
                        pages=(1,),
                        relative_to=paths.raw_dir,
                    )
                )

    recon_report = assert_numeric_reconciliation(recon_checks, context=DATASET_KEY)
    df = pd.DataFrame(all_rows).sort_values(
        ["Year", "period_month", "county_fips_2022"],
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
            "periods_parsed": len(universe_results),
            "skipped_scanned_pdfs": skipped_unreadable,
        },
    )
    return {
        "dataset_key": DATASET_KEY,
        "rows": len(df),
        "periods_parsed": len(universe_results),
        "skipped_scanned_pdfs": skipped_unreadable,
        "reconciliation_checks_count": len(recon_report),
        "parquet_path": str(pq_path),
        "receipt_path": str(rec_path),
        "odcs_path": str(odcs_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract TN 1997-2026 Six-Month Summary PDFs.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--min-year", type=int, default=1997)
    parser.add_argument("--max-year", type=int, default=2026)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--no-qa", action="store_true")
    args = parser.parse_args(argv)
    summary = extract_tn_sixmonth(
        data_dir=args.data_dir,
        min_year=args.min_year,
        max_year=args.max_year,
        offline=args.offline,
        render_qa=not args.no_qa,
    )
    logger.info(
        f"TN extraction complete: {summary['rows']} rows across {summary['periods_parsed']} "
        f"periods -> {summary['parquet_path']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
