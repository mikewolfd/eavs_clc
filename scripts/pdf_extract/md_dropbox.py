"""Offline PDF extractor for Maryland 2026 General Election Statewide Drop-Box Locations.

Target:
    ``https://elections.maryland.gov/elections/2026/2026_General_Drop_Box_Locations.pdf``
    (all 24 MD LEAs: 23 counties including Baltimore County ``24005`` + Baltimore City ``24510``).
Output:
    Tier C ``public_facility`` Parquet ``md_dropbox_locations.parquet`` +
    ``.sha256.json`` + ``.odcs.json`` readable by :mod:`companions.pdf_ingest`.
Hard Gates:
    1. Universe completeness: 24/24 MD LEAs (explicitly verifying both ``24005`` and ``24510``).
    2. Structural reconciliation: parsed drop-box rows == raw county-prefixed lines (exact 0 diff).
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import pandas as pd

from companions.pdf_ingest import pdf_extract_paths
from scripts.pdf_extract.common_pdf import (
    STATE_EXPECTED_FIPS,
    NumericReconciliationCheck,
    assert_numeric_reconciliation,
    assert_universe_completeness,
    download_pdf_asset,
    emit_pdf_extract_artifact,
    extract_pdf_layout_text,
    parse_us_address_components,
    render_visual_qa_pages,
    resolve_state_county_fips,
)

DATASET_KEY: str = "md_dropbox_locations"
MD_DROPBOX_PDF_URL: str = (
    "https://elections.maryland.gov/elections/2026/2026_General_Drop_Box_Locations.pdf"
)

_UPDATED_RE = re.compile(r"updated\s+(\d{1,2}/\d{1,2}/\d{4})", re.IGNORECASE)
_WS_RE = re.compile(r"\s+")

# Ordered longest-first so "Baltimore City" / "Baltimore Co." / "Anne Arundel" match cleanly.
_MD_COUNTY_PREFIXES: tuple[str, ...] = (
    "Baltimore County",
    "Prince George's",
    "Baltimore City",
    "Baltimore Co.",
    "Anne Arundel",
    "Queen Anne's",
    "St. Mary's",
    "Dorchester",
    "Montgomery",
    "Washington",
    "Frederick",
    "Worcester",
    "Allegany",
    "Caroline",
    "Somerset",
    "Wicomico",
    "Calvert",
    "Carroll",
    "Charles",
    "Garrett",
    "Harford",
    "Howard",
    "Talbot",
    "Cecil",
    "Kent",
)


def _clean_ws(val: str) -> str:
    return _WS_RE.sub(" ", val).strip()


def _match_md_county_prefix(line: str) -> tuple[str, str] | None:
    """Match a leading MD LEA prefix followed by >=2 spaces (or tab), returning `(prefix, rest)`."""
    stripped = line.lstrip()
    for prefix in _MD_COUNTY_PREFIXES:
        if stripped.lower().startswith(prefix.lower()):
            after = stripped[len(prefix) :]
            if not after or after.startswith("  ") or after.startswith("\t"):
                return prefix, after
    return None


def parse_md_dropbox_text(
    text: str,
    *,
    year: int = 2026,
    election_type: str = "general",
    source_url: str = MD_DROPBOX_PDF_URL,
) -> tuple[list[dict[str, Any]], int]:
    """Parse `pdftotext -layout` output of Maryland's drop-box PDF.

    Returns ``(parsed_rows, raw_county_line_count)`` for exact structural reconciliation.
    """
    updated_date: str | None = None
    m_upd = _UPDATED_RE.search(text)
    if m_upd:
        updated_date = datetime.strptime(m_upd.group(1), "%m/%d/%Y").strftime("%Y-%m-%d")

    raw_records: list[dict[str, Any]] = []
    raw_county_lines = 0

    for page in text.split("\x0c"):
        name_col_x = 15
        addr_col_x = 65
        for raw_line in page.splitlines():
            if not raw_line.strip():
                continue
            low = raw_line.strip().lower()
            if low.startswith("2026 general election drop box") or low.startswith(
                "2026 general election drop boxes"
            ):
                continue
            if "county" in low and "drop box name" in low and "drop box address" in low:
                idx_name = raw_line.lower().find("drop box name")
                idx_addr = raw_line.lower().find("drop box address")
                if idx_name > 0:
                    name_col_x = idx_name
                if idx_addr > idx_name:
                    addr_col_x = idx_addr
                continue

            matched = _match_md_county_prefix(raw_line)
            if matched is not None:
                raw_county_lines += 1
                prefix, rest = matched
                resolved = resolve_state_county_fips("MD", prefix)
                if resolved is None:
                    raise ValueError(f"Unmapped MD LEA prefix {prefix!r} on line: {raw_line!r}")
                fips, canonical_lea = resolved

                # Prefer >=2-space split on remainder; fall back to header column x-boundary
                parts = [p.strip() for p in re.split(r"\s{2,}", rest.strip()) if p.strip()]
                if len(parts) == 2:
                    fac_name, fac_addr = parts[0], parts[1]
                elif len(parts) > 2:
                    fac_name = _clean_ws(" ".join(parts[:-1]))
                    fac_addr = parts[-1]
                else:
                    # Single chunk or wrapped name/address: slice using header x-coordinate
                    fac_name = _clean_ws(raw_line[name_col_x:addr_col_x])
                    fac_addr = _clean_ws(raw_line[addr_col_x:])
                    if not fac_name and parts:
                        fac_name = parts[0]

                raw_records.append(
                    {
                        "county_fips_2022": fips,
                        "jurisdiction_name": canonical_lea,
                        "facility_name": fac_name,
                        "facility_address": fac_addr,
                    }
                )
            elif raw_records:
                # Wrapped continuation line belonging to preceding drop-box row
                cont_name = _clean_ws(raw_line[:addr_col_x])
                cont_addr = _clean_ws(raw_line[addr_col_x:])
                if cont_name:
                    prev = raw_records[-1]["facility_name"]
                    raw_records[-1]["facility_name"] = _clean_ws(f"{prev} {cont_name}")
                if cont_addr:
                    prev_a = raw_records[-1]["facility_address"]
                    raw_records[-1]["facility_address"] = _clean_ws(f"{prev_a} {cont_addr}")

    # Deterministic per-LEA 1-based dropbox_index
    lea_counts: dict[str, int] = {}
    rows: list[dict[str, Any]] = []
    for rec in raw_records:
        fips = str(rec["county_fips_2022"])
        lea_counts[fips] = lea_counts.get(fips, 0) + 1
        raw_addr = rec["facility_address"] or None
        street, city, st, zip5 = parse_us_address_components(raw_addr, default_state="MD")
        rows.append(
            {
                "Year": int(year),
                "election_type": str(election_type),
                "State_Abbr": "MD",
                "county_fips_2022": fips,
                "jurisdiction_name": rec["jurisdiction_name"],
                "site_type": "drop_box",
                "dropbox_index": lea_counts[fips],
                "facility_name": rec["facility_name"] or None,
                "facility_street_address": street,
                "facility_city": city,
                "facility_state": st or "MD",
                "facility_zip": zip5,
                "facility_address": raw_addr,
                "updated_date": updated_date,
                "source_url": str(source_url),
            }
        )

    return rows, raw_county_lines


def extract_md_dropbox(
    *,
    data_dir: Path | None = None,
    pdf_url: str = MD_DROPBOX_PDF_URL,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    render_qa: bool = True,
) -> dict[str, Any]:
    """Download/parse MD 2026 General Drop Box PDF, enforce 24-LEA + row gates, emit Parquet."""
    paths = pdf_extract_paths(data_dir)
    raw_dest = paths.raw_dir / "md_dropbox" / "2026_General_Drop_Box_Locations.pdf"
    qa_dir = paths.raw_dir / "visual_qa" / "md_dropbox"

    pdf_path, pdf_sha = download_pdf_asset(
        pdf_url,
        raw_dest,
        expected_kind="pdf",
        transport=transport,
        offline=offline,
    )
    text, extractor_tool = extract_pdf_layout_text(pdf_path)
    rows, raw_county_lines = parse_md_dropbox_text(text, source_url=pdf_url)

    qa_pages: list[str] = []
    if render_qa:
        qa_pages = render_visual_qa_pages(
            pdf_path,
            qa_dir,
            prefix="md_2026_dropbox",
            pages=(1, 2),
            relative_to=paths.raw_dir,
        )

    observed_fips = {str(r["county_fips_2022"]) for r in rows}
    # Hard Gate 1: 24/24 MD LEAs (explicitly verifying Baltimore City 24510 & Baltimore Co. 24005)
    universe_res = assert_universe_completeness(
        observed_fips,
        STATE_EXPECTED_FIPS["MD"],
        label="MD 2026 General Drop Boxes (24 LEAs incl. Baltimore City 24510)",
    )
    # Hard Gate 2: exact extracted drop-box row count == raw county-prefixed lines & 24 LEAs
    recon_report = assert_numeric_reconciliation(
        [
            NumericReconciliationCheck(
                name="md_dropbox_rows_vs_raw_county_lines",
                computed=len(rows),
                reported=raw_county_lines,
                tolerance=0,
            ),
            NumericReconciliationCheck(
                name="md_dropbox_unique_leas_vs_24",
                computed=len(observed_fips),
                reported=24,
                tolerance=0,
            ),
        ],
        context=DATASET_KEY,
    )

    df = pd.DataFrame(rows).sort_values(
        ["Year", "election_type", "county_fips_2022", "dropbox_index"],
        kind="mergesort",
    )
    pq_path, rec_path, odcs_path = emit_pdf_extract_artifact(
        df,
        dataset_key=DATASET_KEY,
        data_dir=data_dir,
        source_urls=[pdf_url],
        raw_pdf_sha256={pdf_path.name: pdf_sha},
        extractor_tool=extractor_tool,
        universe_results=[universe_res],
        reconciliation_results=recon_report,
        visual_qa_pages=qa_pages,
        extra_meta={
            "baltimore_city_24510_boxes": int((df["county_fips_2022"] == "24510").sum()),
            "baltimore_county_24005_boxes": int((df["county_fips_2022"] == "24005").sum()),
        },
    )
    return {
        "dataset_key": DATASET_KEY,
        "rows": len(df),
        "leas": len(observed_fips),
        "reconciliation_checks": recon_report,
        "parquet_path": str(pq_path),
        "receipt_path": str(rec_path),
        "odcs_path": str(odcs_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract MD 2026 General Drop Box PDF.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--no-qa", action="store_true")
    args = parser.parse_args(argv)
    summary = extract_md_dropbox(
        data_dir=args.data_dir,
        offline=args.offline,
        render_qa=not args.no_qa,
    )
    logger.info(
        f"MD extraction complete: {summary['rows']} drop boxes across {summary['leas']} LEAs -> "
        f"{summary['parquet_path']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
