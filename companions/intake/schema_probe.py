"""Bounded 64 KiB peek-and-hash schema profiler and DRY router for raw R2 archives.

Reuses existing eavs_clc primitives:
- ``companions.common.assert_disk_headroom``
- ``companions.intake.registry`` (PII regexes, normalized column signatures, adapter routing)
- ``scripts.provenance.mirror_intake_oracle`` (KNOWN_MISLABELED_MIRROR_KEYS, PII zip members)
- ``scripts.pdf_extract.common_pdf.find_poppler_tool`` (optional PDF text-density check)
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping, Sequence
import csv
from dataclasses import asdict, dataclass
import gzip
import io
import json
from pathlib import Path
import re
import subprocess
from typing import Any
import zipfile
import zlib

import pandas as pd

from companions.common import assert_disk_headroom
from companions.intake.registry import (
    AdapterRoute,
    canonical_header_sig,
    default_adapter_specs,
    detect_pii_columns,
    route_probe_record,
)
from companions.intake.writers import write_schema_catalog
from scripts.provenance.mirror_intake_oracle import (
    KNOWN_MISLABELED_MIRROR_KEYS,
    detect_pii_zip_members,
)

DEFAULT_PEEK_BYTES: int = 65_536
MIN_INTAKE_FREE_DISK_GIB: float = 22.0
_XML_ROOT_RE = re.compile(r"<([A-Za-z_][A-Za-z0-9_:\-]*)\b")
_HTML_GATE_RE = re.compile(r"<!doctype\s+html|<html\b", re.I)
_DOMINION_4ROW_TOKENS = ("cast vote record", "tabulator", "batch", "record id", "precinct")
_ESS_HEADER_TOKENS = ("cast vote record", "precinct", "ballot style")
_SUBTOTAL_RE = re.compile(r"^(total|subtotal|grand\s+total)\b", re.I)


@dataclass(frozen=True)
class ProbeResult:
    """One deterministic schema-catalog row per raw object (zero raw voter data)."""

    r2_key: str
    sha256: str
    source_group: str
    source_slug: str
    license_class: str
    stored_bytes: int
    raw_bytes: int
    declared_ext: str
    detected_format: str
    encoding: str
    delimiter: str
    has_bom: bool
    header_row_index: int
    header_row_span: int
    col_count: int
    header_sig: str
    columns_json: str
    vendor_hint: str
    quarantine_reason: str
    pii_columns_json: str
    route: AdapterRoute
    source_trust: str
    sample_preview: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _declared_ext(key: str) -> str:
    name = key.rsplit("/", 1)[-1].lower()
    if name.endswith(".tar.gz"):
        return ".tar.gz"
    if name.endswith(".gz"):
        base = name[:-3]
        if "." in base:
            return "." + base.rsplit(".", 1)[1] + ".gz"
        return ".gz"
    if ".part" in name:
        return ".partNNN"
    if "." in name:
        return "." + name.rsplit(".", 1)[1]
    return ""


def _infer_source_trust(r2_key: str, source_group: str) -> str:
    low = f"{r2_key} {source_group}".lower()
    if "votedatabase" in low or "hcr_mirror" in low or "activist" in low:
        return "unverified_third_party_mirror"
    if any(t in low for t in ("openelections", "medsl", "fairvote", "rdh", "census", "eac")):
        return "civic_or_academic_reference"
    return "official_or_primary"


def _decompress_gzip_prefix(raw: bytes, max_out: int = DEFAULT_PEEK_BYTES) -> bytes:
    """Decompress the start of a possibly-truncated gzip stream cleanly."""
    try:
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out = dec.decompress(raw, max_out)
        if out:
            return out
    except zlib.error:
        pass
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as gz:
            return gz.read(max_out)
    except (OSError, EOFError, zlib.error):
        return b""


def sniff_magic_format(data: bytes, r2_key: str = "") -> str:
    """Detect true container/payload format from magic bytes before trusting extensions."""
    low_key = r2_key.lower()
    if low_key.endswith(".parquet") or data[:4] == b"PAR1":
        return "parquet"
    if data[:4] == b"%PDF":
        return "pdf"
    if data[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
        return "xls"
    if data[:4] == b"PK\x03\x04":
        # Distinguish OOXML (.xlsx/.docx) from generic ZIP via ZipFile when full bytes available.
        if low_key.endswith((".xlsx", ".xlsm")):
            return "xlsx"
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as zf:
                names = set(zf.namelist())
                if "xl/workbook.xml" in names:
                    return "xlsx"
                if "word/document.xml" in names:
                    return "docx"
        except zipfile.BadZipFile:
            pass
        return "zip"
    if data[:2] == b"\x1f\x8b":
        if low_key.endswith(".tar.gz") or low_key.endswith(".tgz"):
            return "tar.gz"
        inner = _decompress_gzip_prefix(data, max_out=8192)
        if len(inner) >= 262 and inner[257:262] == b"ustar":
            return "tar.gz"
        if inner:
            inner_key = low_key[:-3] if low_key.endswith(".gz") else low_key
            return sniff_magic_format(inner, inner_key)
        return "gzip"
    if len(data) >= 262 and data[257:262] == b"ustar":
        return "tar"

    # Text-based formats
    stripped = data.lstrip(b"\xef\xbb\xbf \t\r\n")
    if stripped[:1] in (b"{", b"["):
        if b'"FeatureCollection"' in data[:4096] or b"'FeatureCollection'" in data[:4096]:
            return "geojson"
        return "json"
    if stripped.startswith(b"<?xml") or (
        stripped[:1] == b"<" and not _HTML_GATE_RE.search(stripped[:256].decode("utf-8", "ignore"))
    ):
        return "xml"
    if _HTML_GATE_RE.search(stripped[:512].decode("utf-8", "ignore")):
        return "html"
    if b"," in data[:4096] or b"\t" in data[:4096] or b"|" in data[:4096]:
        if data[:4096].count(b"\t") > data[:4096].count(b",") and data[:4096].count(b"\t") >= 2:
            return "tsv"
        return "csv"
    return "binary"


def _row_looks_header(cells: Sequence[str]) -> float:
    """Score a candidate row as a table header (inspired by CleverCSV row-pattern scoring)."""
    non_empty = [c.strip() for c in cells if c.strip()]
    if len(non_empty) < 2:
        return -1.0
    alpha = sum(1 for c in non_empty if any(ch.isalpha() for ch in c))
    numeric = sum(
        1
        for c in non_empty
        if re.fullmatch(r"[\-+]?[\d,]+(\.\d+)?%?", c) is not None
    )
    unique_ratio = len(set(c.lower() for c in non_empty)) / len(non_empty)
    fill_ratio = len(non_empty) / max(len(cells), 1)
    return (
        (alpha / len(non_empty)) * 2.0
        + unique_ratio
        + fill_ratio
        - (numeric / len(non_empty)) * 2.0
    )


def sniff_csv_header_and_dialect(
    text: str,
) -> tuple[str, int, int, list[str], str]:
    """Detect delimiter, header row index, header span (1 or 4), columns, and vendor hint.

    Returns ``(delimiter, header_row_index, header_row_span, columns, vendor_hint)``.
    """
    sample_lines = [ln for ln in text.splitlines()[:25] if ln != ""]
    if not sample_lines:
        return (",", 0, 1, [], "")

    # Score candidate delimiters strictly by modal column count consistency.
    best_delim = ","
    best_score = -1.0
    for delim in (",", "\t", "|", ";"):
        counts = []
        for ln in sample_lines[:12]:
            try:
                counts.append(len(next(csv.reader([ln], delimiter=delim))))
            except csv.Error:
                counts.append(0)
        if not counts:
            continue
        modal_cnt, freq = Counter(counts).most_common(1)[0]
        if modal_cnt >= 2:
            score = freq * 2.0 + min(modal_cnt, 40) * 0.05
            if score > best_score:
                best_score = score
                best_delim = delim

    parsed_rows: list[list[str]] = []
    for ln in sample_lines[:15]:
        try:
            parsed_rows.append(next(csv.reader([ln], delimiter=best_delim)))
        except csv.Error:
            parsed_rows.append([])

    # Detect Dominion 4-row CVR CSV export
    # (Row 0 title/version, Row 1 contest, Row 2 choice, Row 3 party, Row 4+ Cast Vote Record).
    # Guard against Clarity summary CSVs whose row 1 contains "(Vote For 1)" + vote counts.
    if len(parsed_rows) >= 5:
        r1_low = " ".join(c.lower() for c in parsed_rows[1][:12])
        r4_low = " ".join(c.lower() for c in parsed_rows[4][:8])
        r0_non_empty = sum(1 for c in parsed_rows[0] if c.strip())
        r1_has_vote_for_eq = "vote for=" in r1_low
        r1_has_numeric = sum(
            1 for c in parsed_rows[1][:12] if re.fullmatch(r"[\d,]+(\.\d+)?", c.strip())
        )
        r4_is_cvr_row = "cast vote record" in r4_low or "tabulator" in r4_low
        if (
            (r1_has_vote_for_eq and r1_has_numeric <= 1)
            or (r4_is_cvr_row and r0_non_empty <= 5 and r1_has_numeric <= 1)
        ):
            r4_cols = [c.strip() for c in parsed_rows[4] if c.strip()][:8]
            cols = [c.strip() for c in parsed_rows[1] if c.strip()][:64]
            if not cols:
                cols = r4_cols
            return (best_delim, 0, 4, cols, "dominion_csv_4row")

    # Otherwise pick the best-scoring header row in lines 0..11.
    best_idx = 0
    best_hdr_score = -999.0
    for idx, row in enumerate(parsed_rows[:12]):
        sc = _row_looks_header(row)
        # Mild preference for earlier rows on ties.
        sc -= idx * 0.02
        if sc > best_hdr_score:
            best_hdr_score = sc
            best_idx = idx

    cols = [c.strip() for c in parsed_rows[best_idx] if c.strip()]
    joined_low = " ".join(c.lower() for c in cols[:15])
    vendor = ""
    if (
        all(tok in joined_low for tok in ("cast vote record", "precinct"))
        and "ballot style" in joined_low
    ):
        vendor = "ess_cvr_csv"
    elif "cast vote record" in joined_low and any(
        tok in joined_low for tok in ("tabulator", "batch")
    ):
        vendor = "dominion_csv_flat"
    elif all(tok in joined_low for tok in ("county", "precinct", "office", "votes")):
        vendor = "openelections_or_precinct_csv"
    elif _SUBTOTAL_RE.match(cols[0]) if cols else False:
        vendor = "subtotal_preamble"

    return (best_delim, best_idx, 1, cols, vendor)


def _sniff_json(text: str) -> tuple[list[str], str]:
    """Extract top-level JSON keys or array-of-objects keys + vendor hint."""
    stripped = text.lstrip("\ufeff \t\r\n")
    # Try exact parse first; fallback to regex key peek on truncated samples.
    try:
        obj = json.loads(stripped)
    except json.JSONDecodeError:
        keys = sorted(set(re.findall(r'"([A-Za-z_][A-Za-z0-9_]{1,40})"\s*:', stripped[:8192])))[:40]
        low = " ".join(k.lower() for k in keys)
        vendor = _infer_json_vendor(low)
        return (keys, vendor)

    if isinstance(obj, dict):
        keys = [str(k) for k in list(obj.keys())[:64]]
        if obj.get("type") == "FeatureCollection" and "features" in obj:
            props = []
            feats = obj.get("features") or []
            if feats and isinstance(feats[0], dict):
                props = [str(k) for k in list((feats[0].get("properties") or {}).keys())[:48]]
            return (props or keys, "geojson")
        vendor = _infer_json_vendor(" ".join(k.lower() for k in keys))
        return (keys, vendor)
    if isinstance(obj, list) and obj and isinstance(obj[0], dict):
        keys = [str(k) for k in list(obj[0].keys())[:64]]
        vendor = _infer_json_vendor(" ".join(k.lower() for k in keys))
        return (keys, vendor)
    return ([], "")


def _infer_json_vendor(keys_low: str) -> str:
    if all(t in keys_low for t in ("countyname", "contestname", "choicetotalvotes")):
        return "az_cdn_json"
    if any(t in keys_low for t in ("contests", "precinctsreporting", "electoralgroups")):
        return "enhancedvoting_json"
    if any(t in keys_low for t in ("sessions", "tabulatorid", "castvoterecords")):
        return "dominion_json_cvr"
    if "featurecollection" in keys_low or ("geometry" in keys_low and "properties" in keys_low):
        return "geojson"
    return ""


def _sniff_xml(text: str) -> tuple[list[str], str]:
    m = _XML_ROOT_RE.search(text.lstrip("\ufeff \t\r\n")[:2048].replace("<?xml", "   "))
    root = m.group(1) if m else ""
    rl = root.lower()
    if rl == "electionresult":
        return ([root], "clarity_xml")
    if "castvoterecord" in rl or rl in ("cvr", "batch", "hartcvr"):
        return ([root], "hart_verity_xml")
    return ([root] if root else [], "")


def _detect_encoding_bytes(data: bytes) -> tuple[str, bool]:
    if data.startswith(b"\xef\xbb\xbf"):
        return ("utf-8-sig", True)
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return ("utf-16", True)
    try:
        data.decode("utf-8")
        return ("utf-8", False)
    except UnicodeDecodeError:
        return ("cp1252", False)


def probe_bytes_sample(
    data: bytes,
    *,
    r2_key: str,
    sha256: str,
    source_group: str = "",
    source_slug: str = "",
    license_class: str = "open_academic_civic",
    stored_bytes: int | None = None,
    raw_bytes: int | None = None,
    local_pdf_path: Path | None = None,
) -> ProbeResult:
    """Profile one raw object from a bounded sample (never decodes multi-GB payloads)."""
    s_bytes = len(data) if stored_bytes is None else int(stored_bytes)
    r_bytes = s_bytes if raw_bytes is None else int(raw_bytes)
    dec_ext = _declared_ext(r2_key)
    trust = _infer_source_trust(r2_key, source_group)
    quarantine = ""
    if r2_key in KNOWN_MISLABELED_MIRROR_KEYS:
        quarantine = KNOWN_MISLABELED_MIRROR_KEYS[r2_key][0]

    detected_fmt = sniff_magic_format(data, r2_key)
    encoding = ""
    has_bom = False
    delim = ""
    hdr_idx = 0
    hdr_span = 1
    cols: list[str] = []
    vendor = ""
    preview = ""

    # Unwrap gzip prefix for text sniffing
    inspect_bytes = data
    if data[:2] == b"\x1f\x8b" and detected_fmt not in ("tar.gz", "parquet"):
        unpacked = _decompress_gzip_prefix(data, max_out=DEFAULT_PEEK_BYTES)
        if unpacked:
            inspect_bytes = unpacked

    if detected_fmt in ("csv", "tsv"):
        encoding, has_bom = _detect_encoding_bytes(inspect_bytes)
        text = inspect_bytes.decode(encoding, errors="replace")
        delim, hdr_idx, hdr_span, cols, vendor = sniff_csv_header_and_dialect(text)
        preview = " | ".join(text.splitlines()[:2])[:240]
    elif detected_fmt in ("json", "geojson"):
        encoding, has_bom = _detect_encoding_bytes(inspect_bytes)
        text = inspect_bytes.decode(encoding, errors="replace")
        cols, vendor = _sniff_json(text)
        if not vendor and "az_cdn" in r2_key.lower():
            vendor = "az_cdn_json"
        if vendor == "geojson":
            detected_fmt = "geojson"
        preview = text.lstrip("\ufeff \t\r\n")[:240].replace("\n", " ")
    elif detected_fmt == "xml":
        encoding, has_bom = _detect_encoding_bytes(inspect_bytes)
        text = inspect_bytes.decode(encoding, errors="replace")
        cols, vendor = _sniff_xml(text)
        preview = text.lstrip("\ufeff \t\r\n")[:240].replace("\n", " ")
    elif detected_fmt == "zip":
        low_key = r2_key.lower()
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as zf:
                names = zf.namelist()
                pii_mem = detect_pii_zip_members(names)
                if pii_mem and not quarantine:
                    quarantine = f"PII_REVIEW_REQUIRED:{','.join(pii_mem[:3])}"
                preview = f"zip({len(names)}): " + ", ".join(names[:5])[:200]
                for n in names:
                    nl = n.lower()
                    if nl.endswith(".xml") and "detail.xml" in nl:
                        vendor = "clarity_xml"
                        cols = ["ElectionResult"]
                        break
                    if nl.endswith("detail.txt") or nl.endswith("detail.xls"):
                        vendor = "clarity_detail_zip"
                        cols = [nl]
                        break
                    if nl.endswith(".csv"):
                        with zf.open(n) as f:
                            txt = f.read(16_384).decode("utf-8", errors="replace")
                        delim, hdr_idx, hdr_span, cols, vendor = sniff_csv_header_and_dialect(txt)
                        if "clarity" in low_key and "summary" in low_key:
                            vendor = "clarity_summary_csv"
                        break
        except zipfile.BadZipFile:
            preview = "zip_prefix_only"
            if "detailxml" in low_key:
                vendor = "clarity_xml"
                cols = ["ElectionResult"]
            elif "clarity" in low_key and "summary" in low_key:
                vendor = "clarity_summary_csv"
            elif "clarity" in low_key and ("detailtxt" in low_key or "detailxls" in low_key):
                vendor = "clarity_detail_zip"
    elif detected_fmt == "pdf":
        preview = "pdf"
        if local_pdf_path is not None and local_pdf_path.is_file():
            try:
                proc = subprocess.run(
                    ["pdftotext", "-l", "3", str(local_pdf_path), "-"],
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
                txt = (proc.stdout or "").strip()
                if len(txt) < 150:
                    vendor = "pdf_scanned_needs_ocr"
                else:
                    vendor = "pdf_text"
                    preview = txt[:240].replace("\n", " ")
            except (FileNotFoundError, subprocess.TimeoutExpired):
                vendor = "pdf_unprobed"

    pii_cols = detect_pii_columns(cols, entity_grain="voter_aggregate")
    sig = canonical_header_sig(cols)

    route_input: dict[str, object] = {
        "r2_key": r2_key,
        "detected_format": detected_fmt,
        "license_class": license_class,
        "quarantine_reason": quarantine,
        "vendor_hint": vendor,
        "header_row_span": hdr_span,
        "has_pii_columns": bool(pii_cols),
    }
    route = route_probe_record(route_input)

    return ProbeResult(
        r2_key=r2_key,
        sha256=sha256,
        source_group=source_group,
        source_slug=source_slug,
        license_class=license_class,
        stored_bytes=s_bytes,
        raw_bytes=r_bytes,
        declared_ext=dec_ext,
        detected_format=detected_fmt,
        encoding=encoding,
        delimiter=delim,
        has_bom=has_bom,
        header_row_index=hdr_idx,
        header_row_span=hdr_span,
        col_count=len(cols),
        header_sig=sig,
        columns_json=json.dumps(cols),
        vendor_hint=vendor,
        quarantine_reason=quarantine,
        pii_columns_json=json.dumps(pii_cols),
        route=route,
        source_trust=trust,
        sample_preview=preview,
    )


def probe_local_file(
    path: Path,
    *,
    r2_key: str | None = None,
    sha256: str = "",
    source_group: str = "",
    source_slug: str = "",
    license_class: str = "open_academic_civic",
) -> ProbeResult:
    """Probe a local file by reading at most ``DEFAULT_PEEK_BYTES`` (or full ZIP central dir)."""
    p = Path(path)
    sz = p.stat().st_size
    with p.open("rb") as f:
        head = f.read(DEFAULT_PEEK_BYTES)
    # For modest ZIPs (<= 5 MiB), pass full bytes so central directory + first CSV member peek work.
    if head[:4] == b"PK\x03\x04" and sz <= 5 * 1024 * 1024:
        head = p.read_bytes()
    return probe_bytes_sample(
        head,
        r2_key=r2_key or p.name,
        sha256=sha256,
        source_group=source_group,
        source_slug=source_slug,
        license_class=license_class,
        stored_bytes=sz,
        raw_bytes=sz,
        local_pdf_path=p if head[:4] == b"%PDF" else None,
    )


def probe_manifest_entries(
    entries: Sequence[Mapping[str, Any]],
    *,
    fetch_sample_fn: Any,
    out_parquet: Path,
    unmapped_json: Path | None = None,
    min_free_gib: float = MIN_INTAKE_FREE_DISK_GIB,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Deduplicate manifest entries by SHA-256, skip non-intake tiers, emit schema catalog."""
    assert_disk_headroom(out_parquet.parent, min_free_gib=min_free_gib)
    specs = default_adapter_specs()
    seen_sha: set[str] = set()
    rows: list[dict[str, Any]] = []
    route_counts: Counter[str] = Counter()

    for entry in entries:
        r2_key = str(entry.get("r2_key") or "")
        sha = str(entry.get("sha256") or "")
        s_group = str(entry.get("source_group") or "")
        s_slug = str(entry.get("source_slug") or "")
        lic = str(entry.get("license_class") or "open_academic_civic")
        s_bytes = int(entry.get("bytes") or 0)
        r_bytes = int(entry.get("raw_bytes") or s_bytes)

        # Cheap metadata-only skip check BEFORE fetching any bytes!
        pre_route = route_probe_record(
            {
                "r2_key": r2_key,
                "detected_format": "parquet" if r2_key.lower().endswith(".parquet") else "",
                "license_class": lic,
                "quarantine_reason": KNOWN_MISLABELED_MIRROR_KEYS.get(r2_key, ("",))[0],
                "vendor_hint": "",
                "header_row_span": 1,
                "has_pii_columns": False,
            },
            specs=specs,
        )
        if pre_route in (
            "skip_control_plane",
            "skip_already_parquet",
            "skip_ballot_image_parts",
            "quarantine_mislabel",
            "quarantine_pii_restricted",
        ):
            rec = ProbeResult(
                r2_key=r2_key,
                sha256=sha,
                source_group=s_group,
                source_slug=s_slug,
                license_class=lic,
                stored_bytes=s_bytes,
                raw_bytes=r_bytes,
                declared_ext=_declared_ext(r2_key),
                detected_format="parquet" if pre_route == "skip_already_parquet" else "skipped",
                encoding="",
                delimiter="",
                has_bom=False,
                header_row_index=0,
                header_row_span=1,
                col_count=0,
                header_sig="",
                columns_json="[]",
                vendor_hint="",
                quarantine_reason=KNOWN_MISLABELED_MIRROR_KEYS.get(r2_key, ("",))[0],
                pii_columns_json="[]",
                route=pre_route,
                source_trust=_infer_source_trust(r2_key, s_group),
                sample_preview="",
            )
            rows.append(rec.to_dict())
            route_counts[rec.route] += 1
            continue

        if sha and sha in seen_sha:
            continue
        if sha:
            seen_sha.add(sha)

        sample = fetch_sample_fn(r2_key, DEFAULT_PEEK_BYTES)
        rec = probe_bytes_sample(
            sample,
            r2_key=r2_key,
            sha256=sha,
            source_group=s_group,
            source_slug=s_slug,
            license_class=lic,
            stored_bytes=s_bytes,
            raw_bytes=r_bytes,
        )
        rows.append(rec.to_dict())
        route_counts[rec.route] += 1

    df = pd.DataFrame(rows)
    write_schema_catalog(df, out_parquet)

    if unmapped_json is not None:
        unmapped_clusters: Counter[tuple[str, str, str]] = Counter()
        for r in rows:
            if r["route"] == "unmapped" or not r["vendor_hint"]:
                if r["route"] in ("tabular", "json_enr", "excel", "unmapped"):
                    unmapped_clusters[(r["route"], r["detected_format"], r["header_sig"])] += 1
        payload = {
            "total_probed": len(rows),
            "by_route": dict(sorted(route_counts.items())),
            "top_header_clusters": [
                {"route": k[0], "detected_format": k[1], "header_sig": k[2], "count": v}
                for k, v in unmapped_clusters.most_common(50)
            ],
        }
        unmapped_json.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    return df, dict(route_counts)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Bounded 64 KiB schema profiler for raw archives.")
    p.add_argument("--manifest", type=Path, required=True, help="JSON manifest or tier list file.")
    p.add_argument("--out", type=Path, required=True, help="Output schema_catalog.parquet path.")
    p.add_argument("--unmapped-json", type=Path, default=None, help="Optional cluster summary.")
    p.add_argument("--env-file", type=Path, default=None, help="Optional .env holding R2 token.")
    p.add_argument("--limit", type=int, default=0, help="0 = all entries.")
    return p


def _fetch_r2_prefix_stream(client: Any, r2_key: str, max_bytes: int) -> bytes:
    """Read at most ``max_bytes`` from a private R2 object without downloading the full payload."""
    import httpx

    url = client._object_url(r2_key)
    headers = client._headers()
    buf = bytearray()
    with httpx.stream("GET", url, headers=headers, timeout=30.0) as resp:
        resp.raise_for_status()
        for chunk in resp.iter_bytes(chunk_size=16_384):
            buf.extend(chunk)
            if len(buf) >= max_bytes:
                break
    return bytes(buf[:max_bytes])


def main(argv: Sequence[str] | None = None) -> int:
    from scripts.provenance import R2Client, load_r2_token

    args = build_parser().parse_args(argv)
    raw = json.loads(args.manifest.read_text(encoding="utf-8"))
    entries = (
        raw
        if isinstance(raw, list)
        else (raw.get("objects") or raw.get("files") or raw.get("entries") or [])
    )
    if args.limit > 0:
        entries = entries[: args.limit]
    token = load_r2_token(env_file=args.env_file)
    client = R2Client(token=token)

    def _fetch_prefix(r2_key: str, nbytes: int) -> bytes:
        return _fetch_r2_prefix_stream(client, r2_key, max_bytes=nbytes)

    _, counts = probe_manifest_entries(
        entries,
        fetch_sample_fn=_fetch_prefix,
        out_parquet=args.out,
        unmapped_json=args.unmapped_json,
    )
    print(json.dumps({"out": str(args.out), "route_counts": counts}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
