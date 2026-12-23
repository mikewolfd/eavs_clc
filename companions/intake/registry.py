"""Canonical schema-catalog contract, PII column classifier, and DRY adapter registry."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
import hashlib
import re
from typing import Literal

import pyarrow as pa

from companions.common import (
    _GLOBAL_PII_BLOCK_RE,
    _VOTER_AGG_PII_BLOCK_RE,
    EntityGrain,
    _normalize_pii_column_name,
)

AdapterRoute = Literal[
    "skip_already_parquet",
    "skip_ballot_image_parts",
    "skip_control_plane",
    "quarantine_mislabel",
    "quarantine_pii_restricted",
    "tabular",
    "excel",
    "json_enr",
    "clarity_xml",
    "cvr_canonical",
    "geojson",
    "tar_bundle",
    "pdf_report",
    "pdf_needs_ocr",
    "unmapped",
]

# Centralized column contract (fails fast on typos / schema drift; never silent NULLs).
SCHEMA_CATALOG_COLUMNS: tuple[str, ...] = (
    "r2_key",
    "sha256",
    "source_group",
    "source_slug",
    "license_class",
    "stored_bytes",
    "raw_bytes",
    "declared_ext",
    "detected_format",
    "encoding",
    "delimiter",
    "has_bom",
    "header_row_index",
    "header_row_span",
    "col_count",
    "header_sig",
    "columns_json",
    "vendor_hint",
    "quarantine_reason",
    "pii_columns_json",
    "route",
    "source_trust",
    "sample_preview",
)

SCHEMA_CATALOG_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        ("r2_key", pa.string()),
        ("sha256", pa.string()),
        ("source_group", pa.string()),
        ("source_slug", pa.string()),
        ("license_class", pa.string()),
        ("stored_bytes", pa.int64()),
        ("raw_bytes", pa.int64()),
        ("declared_ext", pa.string()),
        ("detected_format", pa.string()),
        ("encoding", pa.string()),
        ("delimiter", pa.string()),
        ("has_bom", pa.bool_()),
        ("header_row_index", pa.int64()),
        ("header_row_span", pa.int64()),
        ("col_count", pa.int64()),
        ("header_sig", pa.string()),
        ("columns_json", pa.string()),
        ("vendor_hint", pa.string()),
        ("quarantine_reason", pa.string()),
        ("pii_columns_json", pa.string()),
        ("route", pa.string()),
        ("source_trust", pa.string()),
        ("sample_preview", pa.string()),
    ]
)


def normalize_col_name(raw: str) -> str:
    """Normalize a column header using the shared companions snake_case normalizer."""
    return _normalize_pii_column_name(raw)


def canonical_header_sig(columns: Sequence[str]) -> str:
    """Compute a deterministic 16-hex SHA-256 signature for a normalized column set.

    Sorting after normalization groups files whose columns were reordered or cased
    differently under one adapter spec while remaining stable across runs.
    """
    normed = sorted({normalize_col_name(c) for c in columns if normalize_col_name(c)})
    if not normed:
        return ""
    payload = "\x1f".join(normed).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:16]


_CANDIDATE_PUBLIC_ALLOW_RE = re.compile(
    r"(^|_)(candidate|ballot|office|contest|incumbent|write_?in)(_|$)",
    re.IGNORECASE,
)


def detect_pii_columns(
    columns: Sequence[str],
    *,
    entity_grain: EntityGrain = "voter_aggregate",
) -> list[str]:
    """Identify potential voter/individual PII columns using shared companions regexes.

    Allows clearly public ballot/candidate columns (e.g., ``Candidate Last Name``,
    ``Full Name On Ballot``) while still failing closed on voter identifiers.
    """
    hits: list[str] = []
    for raw in columns:
        norm = normalize_col_name(raw)
        if not norm:
            continue
        if _GLOBAL_PII_BLOCK_RE.search(norm):
            hits.append(str(raw))
        elif entity_grain == "voter_aggregate" and _VOTER_AGG_PII_BLOCK_RE.search(norm):
            if _CANDIDATE_PUBLIC_ALLOW_RE.search(norm) and "voter" not in norm:
                continue
            hits.append(str(raw))
    return hits


@dataclass(frozen=True)
class AdapterSpec:
    """Declarative router rule binding a detected payload shape to one reusable adapter."""

    route: AdapterRoute
    priority: int
    description: str
    match_fn: Callable[[dict[str, object]], bool]


def _str_field(rec: dict[str, object], key: str) -> str:
    val = rec.get(key)
    return str(val).lower() if val is not None else ""


def default_adapter_specs() -> tuple[AdapterSpec, ...]:
    """Return ordered DRY routing rules (highest-specificity quarantines/skips first)."""
    specs = (
        AdapterSpec(
            route="skip_control_plane",
            priority=10,
            description="Manifests, README, and audit control-plane files.",
            match_fn=lambda r: _str_field(r, "r2_key").startswith("manifests/")
            or _str_field(r, "r2_key") == "readme.md",
        ),
        AdapterSpec(
            route="skip_already_parquet",
            priority=20,
            description="Already-normalized Parquet artifacts and receipts in companions-cache/.",
            match_fn=lambda r: _str_field(r, "r2_key").startswith("companions-cache/")
            or _str_field(r, "detected_format") == "parquet",
        ),
        AdapterSpec(
            route="quarantine_mislabel",
            priority=30,
            description="Mirror files flagged MISLABELED_* or EMPTY_OR_CORRUPT by intake oracle.",
            match_fn=lambda r: any(
                tok in _str_field(r, "quarantine_reason")
                for tok in ("mislabeled_", "empty_or_corrupt")
            ),
        ),
        AdapterSpec(
            route="quarantine_pii_restricted",
            priority=40,
            description=(
                "Voter/individual-level PII restricted inputs (metadata-only in public Silver)."
            ),
            match_fn=lambda r: _str_field(r, "license_class")
            == "private_browser_or_terms_restricted"
            or "pii_" in _str_field(r, "quarantine_reason")
            or bool(r.get("has_pii_columns")),
        ),
        AdapterSpec(
            route="skip_ballot_image_parts",
            priority=50,
            description=(
                "Multi-part raw archives (.partNNN / .parts.json) kept pointer-only on small disks."
            ),
            match_fn=lambda r: ".part" in _str_field(r, "r2_key").split("/")[-1],
        ),
        AdapterSpec(
            route="cvr_canonical",
            priority=60,
            description=(
                "Dominion 4-row/JSON, ES&S, Hart Verity XML, ClearBallot CVRs -> NIST-like table."
            ),
            match_fn=lambda r: _str_field(r, "vendor_hint").startswith(
                ("dominion_", "ess_", "hart_verity_", "clearballot_", "normalized_cvr")
            )
            or (
                int(r.get("header_row_span") or 1) >= 3
                and "votedatabase" in _str_field(r, "r2_key")
            ),
        ),
        AdapterSpec(
            route="clarity_xml",
            priority=70,
            description="Clarity ENR <ElectionResult> detail.xml / detail* / summary.zip archives.",
            match_fn=lambda r: _str_field(r, "vendor_hint")
            in ("clarity_xml", "clarity_summary_csv", "clarity_detail_zip"),
        ),
        AdapterSpec(
            route="geojson",
            priority=80,
            description=(
                "GeoJSON FeatureCollection / polygon & point layers "
                "(TIGERweb, drop boxes, precincts)."
            ),
            match_fn=lambda r: _str_field(r, "detected_format") == "geojson"
            or _str_field(r, "vendor_hint") == "geojson",
        ),
        AdapterSpec(
            route="json_enr",
            priority=90,
            description="EnhancedVoting, AZ cdn1.arizona.vote, and flat JSON API exports.",
            match_fn=lambda r: _str_field(r, "detected_format") == "json"
            or _str_field(r, "vendor_hint") in ("enhancedvoting_json", "az_cdn_json"),
        ),
        AdapterSpec(
            route="excel",
            priority=100,
            description="OOXML .xlsx and legacy OLE2 .xls workbooks (via python-calamine).",
            match_fn=lambda r: _str_field(r, "detected_format") in ("xlsx", "xls"),
        ),
        AdapterSpec(
            route="tar_bundle",
            priority=110,
            description=(
                "Multi-file .tar / .tar.gz bundles (OpenElections, MA ElectionStats, county packs)."
            ),
            match_fn=lambda r: _str_field(r, "detected_format") in ("tar", "tar.gz"),
        ),
        AdapterSpec(
            route="tabular",
            priority=120,
            description="Delimited CSV/TSV/DAT/TAB/TXT tables (via DuckDB v2.0.0 sniff_csv).",
            match_fn=lambda r: _str_field(r, "detected_format") in ("csv", "tsv", "txt_tabular"),
        ),
        AdapterSpec(
            route="pdf_needs_ocr",
            priority=130,
            description=(
                "Scanned/low-text PDFs queued explicitly for OCR instead of failing silently."
            ),
            match_fn=lambda r: _str_field(r, "detected_format") == "pdf"
            and _str_field(r, "vendor_hint") == "pdf_scanned_needs_ocr",
        ),
        AdapterSpec(
            route="pdf_report",
            priority=140,
            description=(
                "Text-selectable official PDF reports/audits/canvasses (via common_pdf.py)."
            ),
            match_fn=lambda r: _str_field(r, "detected_format") == "pdf",
        ),
    )
    return tuple(sorted(specs, key=lambda s: s.priority))


def route_probe_record(
    record: dict[str, object],
    specs: Sequence[AdapterSpec] | None = None,
) -> AdapterRoute:
    """Assign a single canonical adapter route to a probed raw object."""
    active_specs = specs if specs is not None else default_adapter_specs()
    for spec in active_specs:
        if spec.match_fn(record):
            return spec.route
    return "unmapped"
