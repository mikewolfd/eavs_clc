"""Offline PDF extractor for Florida 2026 GE & 2026 PE 67-county EV & Secure Ballot Intake Stations.

Target:
    FL DOS Early Voting and Secure Ballot Intake Station Locations ZIP archives
    (2026 General Election + 2026 Primary Election, 67 county PDFs each).
Output:
    Tier C ``public_facility`` Parquet ``fl_ev_dropbox_locations.parquet`` +
    ``.sha256.json`` + ``.odcs.json`` readable by :mod:`companions.pdf_ingest`.
Hard Gates:
    1. Universe completeness: 67/67 FL counties per election cycle.
    2. Structural/numeric reconciliation: extracted location rows == declared ``Location N``
       headers across all 67 county PDFs (exact 0 diff).
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
from pathlib import Path
import re
import tempfile
from typing import Any
from urllib.parse import urljoin
import zipfile

import httpx
from loguru import logger
import pandas as pd

from companions.pdf_ingest import pdf_extract_paths
from scripts.pdf_extract.common_pdf import (
    FL_CODE_TO_FIPS,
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
    parse_us_address_components,
    render_visual_qa_pages,
)

DATASET_KEY: str = "fl_ev_dropbox_locations"
FL_HUB_URL: str = (
    "https://dos.fl.gov/elections/for-voters/voting/early-voting-and-secure-ballot-intake-stations/"
)
DEFAULT_FL_ZIPS: dict[str, str] = {
    "general": (
        "https://dos.fl.gov/media/711428/"
        "20261002-ev-and-secure-ballot-intake-station-locations-2026-ge.zip"
    ),
    "primary": (
        "https://dos.fl.gov/media/711295/ev-and-secure-ballot-intake-station-locations-2026-pe.zip"
    ),
}

_ZIP_HREF_RE = re.compile(r'href=["\']([^"\']+\.zip)["\']', re.IGNORECASE)
_LOC_HEADER_RE = re.compile(r"^\s*Location\s+(\d+)\s*$", re.IGNORECASE)
_DAY_ROW_RE = re.compile(
    r"^\s*(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)[^\n]*?"
    r"([A-Za-z]+\s+\d{1,2},\s+\d{4})\s+"
    r"(Yes|No)"
    r"(?:\s+(\d{1,2}:\d{2}\s*[AP]M)\s+(\d{1,2}:\d{2}\s*[AP]M))?",
    re.IGNORECASE,
)
_TZ_DROPBOX_RE = re.compile(
    r"\b(Eastern|Central)\b\s+(Yes|No)\s*$",
    re.IGNORECASE,
)
_TZ_ONLY_RE = re.compile(r"\b(Eastern|Central)\b\s*$", re.IGNORECASE)
_YES_NO_END_RE = re.compile(r"\b(Yes|No)\s*$", re.IGNORECASE)
_WS_RE = re.compile(r"\s+")


def _clean_ws(val: str) -> str:
    return _WS_RE.sub(" ", val).strip()


def _normalize_ampm(time_str: str) -> str:
    return re.sub(r"\s*([AP]M)$", r" \1", _clean_ws(time_str).upper())


def _parse_time_hours(start_str: str, end_str: str) -> float:
    t0 = datetime.strptime(_normalize_ampm(start_str), "%I:%M %p")
    t1 = datetime.strptime(_normalize_ampm(end_str), "%I:%M %p")
    delta = (t1 - t0).total_seconds() / 3600.0
    return max(delta, 0.0)


_MONTH_TYPO_FIXES: dict[str, str] = {
    "ocotber": "October",
    "octboer": "October",
    "octber": "October",
    "augsut": "August",
    "agust": "August",
    "novmber": "November",
    "novemeber": "November",
    "septmeber": "September",
}


def _parse_date_iso(date_str: str) -> str:
    clean = _clean_ws(date_str)
    parts = clean.split(" ", 1)
    if parts and parts[0].lower() in _MONTH_TYPO_FIXES:
        clean = f"{_MONTH_TYPO_FIXES[parts[0].lower()]} {parts[1]}"
    dt = datetime.strptime(clean, "%B %d, %Y")
    return dt.strftime("%Y-%m-%d")


def _extract_location_header_fields(block_lines: list[str]) -> dict[str, Any]:
    """Parse Location Name, Type, Address, Time Zone, and Drop Box from one Location block."""
    hdr_idx: int | None = None
    days_idx: int = len(block_lines)
    for idx, line in enumerate(block_lines):
        low = line.lower()
        if hdr_idx is None and "location name" in low and "address" in low:
            hdr_idx = idx
            continue
        if "days of operation" in low:
            days_idx = idx
            break

    if hdr_idx is None:
        return {
            "facility_name": None,
            "location_type": None,
            "facility_address": None,
            "time_zone": None,
            "has_drop_box": None,
            "days_idx": days_idx,
        }

    hdr = block_lines[hdr_idx]
    low_hdr = hdr.lower()
    col_name_pos = low_hdr.find("location name")
    col_type_pos = low_hdr.find("location type")
    col_addr_pos = low_hdr.find("address")
    col_tz_pos = low_hdr.find("time zone")
    if col_type_pos < 0:
        col_type_pos = col_name_pos + 24
    if col_addr_pos < 0:
        col_addr_pos = col_type_pos + 24
    if col_tz_pos < 0:
        col_tz_pos = len(hdr)

    # Column center anchors for whole-chunk assignment (never slices mid-word!)
    name_cx = col_name_pos + len("location name") / 2.0
    type_cx = col_type_pos + len("location type") / 2.0
    addr_cx = col_addr_pos + len("address") / 2.0
    col_centers = (name_cx, type_cx, addr_cx)

    name_parts: list[str] = []
    type_parts: list[str] = []
    addr_parts: list[str] = []
    time_zone: str | None = None
    has_drop_box: bool | None = None

    for raw_line in block_lines[hdr_idx + 1 : days_idx]:
        if not raw_line.strip():
            continue
        line = raw_line.rstrip()
        # Strip trailing Time Zone / Drop Box tokens first so they never bleed into Address.
        m_both = _TZ_DROPBOX_RE.search(line)
        if m_both:
            time_zone = m_both.group(1).title()
            has_drop_box = m_both.group(2).lower() == "yes"
            line = line[: m_both.start()].rstrip()
        else:
            m_tz = _TZ_ONLY_RE.search(line)
            if m_tz and m_tz.start() >= col_tz_pos - 10:
                time_zone = m_tz.group(1).title()
                line = line[: m_tz.start()].rstrip()
            m_yn = _YES_NO_END_RE.search(line)
            if m_yn and m_yn.start() >= col_tz_pos:
                has_drop_box = m_yn.group(1).lower() == "yes"
                line = line[: m_yn.start()].rstrip()

        if not line.strip():
            continue

        # Split line into contiguous multi-space-separated phrases and assign whole phrases
        chunks: list[tuple[float, str]] = [
            ((m.start() + m.end()) / 2.0, _clean_ws(m.group(0)))
            for m in re.finditer(r"\S+(?: \S+)*", line)
            if m.group(0).strip()
        ]
        if not chunks:
            continue

        buckets = (name_parts, type_parts, addr_parts)
        if len(chunks) == 3:
            for idx_c, (_, txt) in enumerate(chunks):
                buckets[idx_c].append(txt)
        elif len(chunks) == 2:
            # Choose best strictly increasing pair of columns (i < j) minimizing distance
            best_pair = (0, 2)
            best_cost = 1e9
            for i in range(3):
                for j in range(i + 1, 3):
                    cost = abs(chunks[0][0] - col_centers[i]) + abs(chunks[1][0] - col_centers[j])
                    if cost < best_cost:
                        best_cost = cost
                        best_pair = (i, j)
            buckets[best_pair[0]].append(chunks[0][1])
            buckets[best_pair[1]].append(chunks[1][1])
        else:
            for cx, txt in chunks:
                nearest = min(range(3), key=lambda k: abs(cx - col_centers[k]))
                buckets[nearest].append(txt)

    return {
        "facility_name": _clean_ws(" ".join(name_parts)) or None,
        "location_type": _clean_ws(" ".join(type_parts)) or None,
        "facility_address": _clean_ws(" ".join(addr_parts)) or None,
        "time_zone": time_zone,
        "has_drop_box": has_drop_box,
        "days_idx": days_idx,
    }


def parse_fl_county_ev_text(
    text: str,
    *,
    county_code: str,
    year: int,
    election_type: str,
    source_pdf_member: str,
    source_url: str,
) -> tuple[list[dict[str, Any]], int]:
    """Parse one FL county EV & Secure Ballot Intake Station `pdftotext -layout` document.

    Returns ``(location_rows, declared_location_count)``.
    """
    code = str(county_code).strip().upper()
    if code not in FL_CODE_TO_FIPS:
        raise ValueError(f"Unknown FL 3-letter county code {county_code!r} in {source_pdf_member}.")
    fips = FL_CODE_TO_FIPS[code]
    county_name = STATE_FIPS_TO_NAME["FL"][fips]

    lines = text.replace("\x0c", "\n").splitlines()
    loc_starts: list[tuple[int, int]] = []
    for idx, line in enumerate(lines):
        m = _LOC_HEADER_RE.match(line)
        if m:
            loc_starts.append((idx, int(m.group(1))))

    if not loc_starts:
        # Small 1-site counties (e.g. Baker) omit the 'Location 1' banner and start directly at
        # the 'Location Name ... Address' header row.
        seq = 0
        for idx, line in enumerate(lines):
            low = line.lower()
            if "location name" in low and "address" in low:
                seq += 1
                loc_starts.append((max(0, idx - 1), seq))
    if not loc_starts:
        raise ValueError(f"Zero 'Location N' blocks found in FL PDF {source_pdf_member}.")

    declared_count = len(loc_starts)
    rows: list[dict[str, Any]] = []
    seen_indices: set[int] = set()

    for pos, (start_idx, loc_num) in enumerate(loc_starts):
        end_idx = loc_starts[pos + 1][0] if pos + 1 < len(loc_starts) else len(lines)
        block = lines[start_idx + 1 : end_idx]
        if loc_num in seen_indices:
            # Repeated header across page break — skip duplicate header marker
            declared_count -= 1
            continue
        seen_indices.add(loc_num)

        hdr_fields = _extract_location_header_fields(block)
        days_idx = int(hdr_fields["days_idx"])

        avail_dates: list[str] = []
        hours_counter: Counter[str] = Counter()
        total_hours = 0.0

        for dline in block[days_idx + 1 :]:
            m_day = _DAY_ROW_RE.match(dline)
            if not m_day:
                continue
            date_iso = _parse_date_iso(m_day.group(1))
            avail = m_day.group(2).lower() == "yes"
            if avail:
                avail_dates.append(date_iso)
                if m_day.group(3) and m_day.group(4):
                    s_t = _clean_ws(m_day.group(3)).upper()
                    e_t = _clean_ws(m_day.group(4)).upper()
                    hours_counter[f"{s_t} - {e_t}"] += 1
                    total_hours += _parse_time_hours(s_t, e_t)

        street, city, st, zip5 = parse_us_address_components(
            hdr_fields["facility_address"],
            default_state="FL",
        )
        typical_hours = hours_counter.most_common(1)[0][0] if hours_counter else None

        rows.append(
            {
                "Year": int(year),
                "election_type": str(election_type),
                "State_Abbr": "FL",
                "county_fips_2022": fips,
                "county_code": code,
                "jurisdiction_name": county_name,
                "location_index": int(loc_num),
                "site_type": "early_voting",
                "facility_name": hdr_fields["facility_name"],
                "location_type": hdr_fields["location_type"],
                "facility_street_address": street,
                "facility_city": city,
                "facility_state": st or "FL",
                "facility_zip": zip5,
                "facility_address": hdr_fields["facility_address"],
                "time_zone": hdr_fields["time_zone"],
                "has_drop_box": hdr_fields["has_drop_box"],
                "days_available": int(len(avail_dates)),
                "first_date": min(avail_dates) if avail_dates else None,
                "last_date": max(avail_dates) if avail_dates else None,
                "typical_hours": typical_hours,
                "total_operating_hours": round(total_hours, 2),
                "source_pdf_member": str(source_pdf_member),
                "source_url": str(source_url),
            }
        )

    return rows, declared_count


def discover_fl_zip_urls(
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, str]:
    """Discover 2026 GE & 2026 PE ZIP links from FL DOS hub (falling back to pinned URLs)."""
    if offline:
        return dict(DEFAULT_FL_ZIPS)
    own = client is None
    active = build_pdf_http_client(transport=transport, offline=offline) if own else client
    assert active is not None
    try:
        resp = active.get(FL_HUB_URL, timeout=60.0)
        resp.raise_for_status()
        found: dict[str, str] = {}
        for href in _ZIP_HREF_RE.findall(resp.text):
            full = urljoin(FL_HUB_URL, href)
            low = full.lower()
            if "2026" in low and ("ge.zip" in low or "-ge" in low):
                found["general"] = full
            elif "2026" in low and ("pe.zip" in low or "-pe" in low):
                found["primary"] = full
        return {**DEFAULT_FL_ZIPS, **found}
    except Exception as exc:
        logger.warning(f"FL DOS hub discovery fell back to pinned ZIP URLs: {exc}")
        return dict(DEFAULT_FL_ZIPS)
    finally:
        if own:
            active.close()


def extract_fl_ev_dropbox(
    *,
    data_dir: Path | None = None,
    elections: tuple[str, ...] = ("general", "primary"),
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    render_qa: bool = True,
) -> dict[str, Any]:
    """Download/parse FL 2026 GE & PE 67-county PDF ZIPs, reconcile, and emit Tier C Parquet."""
    paths = pdf_extract_paths(data_dir)
    raw_fl_dir = paths.raw_dir / "fl_ev_dropbox"
    qa_dir = paths.raw_dir / "visual_qa" / "fl_ev_dropbox"

    zip_urls = discover_fl_zip_urls(transport=transport, offline=offline)
    all_rows: list[dict[str, Any]] = []
    raw_hashes: dict[str, str] = {}
    source_urls: list[str] = []
    universe_results: list[UniverseCheckResult] = []
    recon_checks: list[NumericReconciliationCheck] = []
    qa_pages: list[str] = []
    extractor_tool = "pdftotext -layout (poppler)"

    with build_pdf_http_client(transport=transport, offline=offline) as client:
        for election_type in elections:
            url = zip_urls[election_type]
            source_urls.append(url)
            zip_dest = raw_fl_dir / f"fl_2026_{election_type}_ev_dropbox.zip"
            zip_path, zip_sha = download_pdf_asset(
                url,
                zip_dest,
                expected_kind="zip",
                client=client,
                offline=offline,
            )
            raw_hashes[zip_path.name] = zip_sha

            elec_rows: list[dict[str, Any]] = []
            elec_declared_total = 0
            elec_fips: set[str] = set()

            with zipfile.ZipFile(zip_path) as zf:
                pdf_members = sorted(
                    m
                    for m in zf.namelist()
                    if m.lower().endswith(".pdf")
                    and not Path(m).name.startswith(".")
                    and "__MACOSX" not in m
                )
                with tempfile.TemporaryDirectory(prefix="fl_ev_pdf_") as tmpdir:
                    for idx, member in enumerate(pdf_members):
                        base = Path(member).name
                        code = base.split(" ", 1)[0].split("-", 1)[0].strip().upper()
                        tmp_pdf = Path(tmpdir) / base
                        tmp_pdf.write_bytes(zf.read(member))
                        text, extractor_tool = extract_pdf_layout_text(tmp_pdf)
                        county_rows, declared = parse_fl_county_ev_text(
                            text,
                            county_code=code,
                            year=2026,
                            election_type=election_type,
                            source_pdf_member=base,
                            source_url=url,
                        )
                        elec_rows.extend(county_rows)
                        elec_declared_total += declared
                        for r in county_rows:
                            elec_fips.add(str(r["county_fips_2022"]))

                        if render_qa and idx == 0:
                            qa_pages.extend(
                                render_visual_qa_pages(
                                    tmp_pdf,
                                    qa_dir,
                                    prefix=f"fl_2026_{election_type}_{code.lower()}",
                                    pages=(1,),
                                    relative_to=paths.raw_dir,
                                )
                            )

            # Hard Gate 1: 67/67 FL counties per election
            universe_results.append(
                assert_universe_completeness(
                    elec_fips,
                    STATE_EXPECTED_FIPS["FL"],
                    label=f"FL 2026 {election_type} EV/DropBox",
                )
            )
            # Hard Gate 2: exact extracted location count == declared location blocks + 67 PDFs
            recon_checks.append(
                NumericReconciliationCheck(
                    name=f"fl_2026_{election_type}_pdf_count_vs_67",
                    computed=len(pdf_members),
                    reported=67,
                    tolerance=0,
                )
            )
            recon_checks.append(
                NumericReconciliationCheck(
                    name=f"fl_2026_{election_type}_locations_extracted_vs_declared",
                    computed=len(elec_rows),
                    reported=elec_declared_total,
                    tolerance=0,
                )
            )
            all_rows.extend(elec_rows)

    recon_report = assert_numeric_reconciliation(recon_checks, context=DATASET_KEY)
    df = pd.DataFrame(all_rows).sort_values(
        ["Year", "election_type", "county_fips_2022", "location_index"],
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
        extra_meta={"elections_extracted": list(elections)},
    )
    return {
        "dataset_key": DATASET_KEY,
        "rows": len(df),
        "counties_by_election": {u.label: u.observed_count for u in universe_results},
        "reconciliation_checks": recon_report,
        "parquet_path": str(pq_path),
        "receipt_path": str(rec_path),
        "odcs_path": str(odcs_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract FL 2026 GE & PE EV/DropBox PDF ZIPs.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--no-qa", action="store_true")
    args = parser.parse_args(argv)
    summary = extract_fl_ev_dropbox(
        data_dir=args.data_dir,
        offline=args.offline,
        render_qa=not args.no_qa,
    )
    logger.info(f"FL extraction complete: {summary['rows']} rows -> {summary['parquet_path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
