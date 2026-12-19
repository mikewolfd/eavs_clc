"""Tier A Federal Register API connector (EAC documents + Census VRA Section 203 determinations).

Queries ``https://www.federalregister.gov/api/v1/documents.json`` for:
1. ``eac``: All Election Assistance Commission documents
   (``conditions[agencies][]=election-assistance-commission``, ~544 docs spanning 2004-2026).
2. ``census_vra_section_203``: U.S. Census Bureau Voting Rights Act Section 203 language-minority
   determinations (``conditions[agencies][]=census-bureau``,
   ``conditions[term]="Voting Rights Act" "Section 203"``).

Key guardrails:
- **Explicit ``fields[]`` projection:** Always requests ``fields[]=cfr_references`` and
  ``fields[]=citation`` alongside ``document_number``, ``title``, ``type``, ``publication_date``,
  ``agencies``, ``abstract``, ``html_url``, ``pdf_url``, and ``docket_ids``, because Federal
  Register omits ``cfr_references`` and ``citation`` from its default response projection.
- **Cursor pagination:** Follows ``next_page_url`` cleanly with Tier A URL safety checks,
  soft-200 HTML/WAF rejection, cycle detection, and ``max_pages`` cap.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec
from eavs.download import build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
COMPANION_SUBDIR: str = "federal/fedreg"

FEDREG_API_URL: str = "https://www.federalregister.gov/api/v1/documents.json"
REQUIRED_FIELDS: tuple[str, ...] = (
    "document_number",
    "title",
    "type",
    "publication_date",
    "agencies",
    "abstract",
    "html_url",
    "pdf_url",
    "docket_ids",
    "cfr_references",
    "citation",
)
DEFAULT_PER_PAGE: int = 100
DEFAULT_MAX_PAGES: int = 100
DEFAULT_TIMEOUT_SECONDS: float = 60.0


@dataclass(frozen=True)
class FedRegQuerySpec:
    """Named Federal Register query definition."""

    tag: str
    agencies: tuple[str, ...]
    term: str | None = None


FEDREG_QUERIES: dict[str, FedRegQuerySpec] = {
    "eac": FedRegQuerySpec(
        tag="eac",
        agencies=("election-assistance-commission",),
        term=None,
    ),
    "census_vra_section_203": FedRegQuerySpec(
        tag="census_vra_section_203",
        agencies=("census-bureau",),
        term='"Voting Rights Act" "Section 203"',
    ),
}
DEFAULT_QUERY_TAGS: tuple[str, ...] = ("eac", "census_vra_section_203")

_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)

_FEDREG_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("query_tag", pa.string()),
    ("document_number", pa.string()),
    ("citation", pa.string()),
    ("title", pa.string()),
    ("doc_type", pa.string()),
    ("publication_date", pa.string()),
    ("publication_year", pa.int64()),
    ("agency_slugs", pa.string()),
    ("agency_names", pa.string()),
    ("cfr_references", pa.string()),
    ("cfr_references_json", pa.string()),
    ("docket_ids", pa.string()),
    ("abstract", pa.string()),
    ("html_url", pa.string()),
    ("pdf_url", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "fedreg_documents": DatasetSpec(
        dataset_id="federal_fedreg_documents",
        table_name="fedreg_documents",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("query_tag", "document_number"),
        relationships=(),
        concept_tags={"publication_year": "calendar-year"},
        caveats=(
            "Covers Federal Register API queries for EAC documents and Census VRA Section 203 "
            "language-minority determinations; national regulatory documents with no state FK.",
            "document_number carries canonical RefSpec urn:ddk:regulatory:concept:"
            "federal-register-document-number; the same document may appear under multiple "
            "query_tag values.",
        ),
        description=(
            "Federal Register regulatory notices, rules, and VRA Section 203 determinations for "
            "the EAC and Census Bureau."
        ),
        physical_name="fedreg_documents.parquet",
        tags=("federal", "federal-register", "eac", "vra-203"),
    ),
}


def build_fedreg_query_url(
    spec: FedRegQuerySpec,
    *,
    api_url: str = FEDREG_API_URL,
    per_page: int = DEFAULT_PER_PAGE,
    fields: Sequence[str] = REQUIRED_FIELDS,
) -> str:
    """Build Federal Register query URL enforcing ``cfr_references`` and ``citation`` fields."""
    field_list = list(dict.fromkeys(str(f).strip() for f in fields if str(f).strip()))
    for required in ("cfr_references", "citation", "document_number"):
        if required not in field_list:
            raise ValueError(
                f"Federal Register query must explicitly request fields[]={required!r}."
            )

    params: list[tuple[str, str]] = [("per_page", str(int(per_page)))]
    for agency in spec.agencies:
        params.append(("conditions[agencies][]", agency))
    if spec.term:
        params.append(("conditions[term]", spec.term))
    for field in field_list:
        params.append(("fields[]", field))

    parsed = parse.urlparse(api_url)
    url = parse.urlunparse(parsed._replace(query=parse.urlencode(params)))
    assert_tier_a_url_safe(url)
    return url


def _validate_fedreg_json(resp: httpx.Response, *, url: str) -> dict[str, Any]:
    raw = resp.content
    if not raw:
        raise ValueError(f"Empty 0-byte Federal Register response from {url}.")
    head_nobom = raw[3:512] if raw.startswith(b"\xef\xbb\xbf") else raw[:512]
    head_low = head_nobom.lstrip().lower()
    if any(marker in head_low for marker in _HTML_WAF_MARKERS):
        raise ValueError(f"Rejected soft-200 HTML/WAF challenge from {url}.")
    if not head_low.startswith(b"{"):
        raise ValueError(f"Expected JSON object from Federal Register {url}, got {raw[:32]!r}.")
    payload = resp.json()
    if not isinstance(payload, dict):
        raise ValueError(
            f"Expected JSON dict from Federal Register {url}, got {type(payload).__name__}."
        )
    return payload


def fetch_fedreg_query(
    spec: FedRegQuerySpec,
    *,
    api_url: str = FEDREG_API_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    per_page: int = DEFAULT_PER_PAGE,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[list[dict[str, Any]], list[str], int | None]:
    """Paginate one Federal Register query via ``next_page_url``.

    Returns ``(documents, fetched_urls, total_reported_count)``.
    """
    first_url = build_fedreg_query_url(spec, api_url=api_url, per_page=per_page)
    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None

    docs: list[dict[str, Any]] = []
    fetched_urls: list[str] = []
    seen_urls: set[str] = set()
    reported_count: int | None = None
    next_url: str | None = first_url

    try:
        for _ in range(max_pages):
            if next_url is None:
                break
            assert_tier_a_url_safe(next_url)
            if next_url in seen_urls:
                raise RuntimeError(f"Federal Register pagination cycle detected at {next_url}.")
            seen_urls.add(next_url)
            fetched_urls.append(next_url)

            logger.info(f"Fetching Federal Register ({spec.tag}): {next_url}")
            resp = active_client.get(next_url, timeout=timeout)
            resp.raise_for_status()
            payload = _validate_fedreg_json(resp, url=next_url)

            if reported_count is None and isinstance(payload.get("count"), int):
                reported_count = int(payload["count"])

            batch = payload.get("results", [])
            if batch is None:
                batch = []
            if not isinstance(batch, list):
                raise ValueError(
                    f"Expected list for 'results' from {next_url}, got {type(batch).__name__}."
                )
            for row in batch:
                if isinstance(row, dict):
                    docs.append(row)

            raw_next = clean_opt_str_scalar(payload.get("next_page_url"))
            next_url = raw_next if raw_next else None
            if not batch:
                break
        else:
            if next_url is not None:
                raise RuntimeError(
                    f"Federal Register pagination hit max_pages={max_pages} ({len(docs)} docs) "
                    f"for query {spec.tag!r}."
                )
    finally:
        if own_client:
            active_client.close()

    return docs, fetched_urls, reported_count


def _format_cfr_references(raw_refs: Any) -> tuple[str | None, str | None]:
    if not isinstance(raw_refs, list) or not raw_refs:
        return None, None
    formatted: list[str] = []
    clean_entries: list[dict[str, Any]] = []
    for entry in raw_refs:
        if not isinstance(entry, Mapping):
            continue
        title = entry.get("title")
        part = clean_opt_str_scalar(entry.get("part"))
        chapter = clean_opt_str_scalar(entry.get("chapter"))
        clean_entries.append(dict(entry))
        parts: list[str] = []
        if title is not None:
            parts.append(f"{title} CFR")
        if part is not None:
            parts.append(f"Part {part}")
        if chapter is not None:
            parts.append(f"Ch. {chapter}")
        label = " ".join(parts).strip()
        if label and label not in formatted:
            formatted.append(label)
    return (
        "; ".join(formatted) if formatted else None,
        json.dumps(clean_entries, sort_keys=True) if clean_entries else None,
    )


def _extract_agencies(raw_agencies: Any) -> tuple[str | None, str | None]:
    if not isinstance(raw_agencies, list) or not raw_agencies:
        return None, None
    slugs: list[str] = []
    names: list[str] = []
    for entry in raw_agencies:
        if not isinstance(entry, Mapping):
            continue
        slug = clean_opt_str_scalar(entry.get("slug"))
        name = clean_opt_str_scalar(entry.get("name") or entry.get("raw_name"))
        if slug and slug not in slugs:
            slugs.append(slug)
        if name and name not in names:
            names.append(name)
    return (
        "; ".join(sorted(slugs)) if slugs else None,
        "; ".join(sorted(names)) if names else None,
    )


def _extract_pub_year(pub_date: str | None) -> int | None:
    if pub_date is None or len(pub_date) < 4 or not pub_date[:4].isdigit():
        return None
    return int(pub_date[:4])


def parse_fedreg_documents(
    records: Sequence[Mapping[str, Any]],
    *,
    query_tag: str,
) -> pd.DataFrame:
    """Normalize raw Federal Register document dicts into a typed Arrow DataFrame."""
    if not records:
        return apply_arrow_schema(pd.DataFrame(), _FEDREG_SCHEMA)

    rows: list[dict[str, Any]] = []
    seen_doc_nums: set[str] = set()
    for rec in records:
        doc_num = clean_opt_str_scalar(rec.get("document_number"))
        if doc_num is None:
            raise ValueError(f"Federal Register document missing document_number ({query_tag}).")
        if doc_num in seen_doc_nums:
            continue
        seen_doc_nums.add(doc_num)

        pub_date = clean_opt_str_scalar(rec.get("publication_date"))
        agency_slugs, agency_names = _extract_agencies(rec.get("agencies"))
        cfr_str, cfr_json = _format_cfr_references(rec.get("cfr_references"))

        raw_dockets = rec.get("docket_ids")
        dockets: list[str] = []
        if isinstance(raw_dockets, list):
            for d in raw_dockets:
                d_clean = clean_opt_str_scalar(d)
                if d_clean and d_clean not in dockets:
                    dockets.append(d_clean)

        rows.append(
            {
                "query_tag": query_tag,
                "document_number": doc_num,
                "citation": clean_opt_str_scalar(rec.get("citation")),
                "title": clean_opt_str_scalar(rec.get("title")),
                "doc_type": clean_opt_str_scalar(rec.get("type")),
                "publication_date": pub_date,
                "publication_year": _extract_pub_year(pub_date),
                "agency_slugs": agency_slugs,
                "agency_names": agency_names,
                "cfr_references": cfr_str,
                "cfr_references_json": cfr_json,
                "docket_ids": "; ".join(dockets) if dockets else None,
                "abstract": clean_opt_str_scalar(rec.get("abstract")),
                "html_url": clean_opt_str_scalar(rec.get("html_url")),
                "pdf_url": clean_opt_str_scalar(rec.get("pdf_url")),
            }
        )

    df = apply_arrow_schema(pd.DataFrame(rows), _FEDREG_SCHEMA)
    return df.sort_values(
        ["query_tag", "publication_date", "document_number"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)


def fetch_and_clean_fedreg(
    *,
    queries: Sequence[str] = DEFAULT_QUERY_TAGS,
    data_dir: Path | None = None,
    api_url: str = FEDREG_API_URL,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    per_page: int = DEFAULT_PER_PAGE,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[pd.DataFrame, Path, Path]:
    """Fetch, cache raw JSON, normalize, and save Federal Register documents with receipt."""
    if offline and refresh:
        raise ValueError(
            "Cannot combine offline=True (--skip-downloads) with refresh=True (--refresh)."
        )
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=COMPANION_SUBDIR)
    tags = list(dict.fromkeys(str(t).strip() for t in queries))
    if not tags:
        raise ValueError("queries must contain at least one Federal Register query tag.")
    for tag in tags:
        if tag not in FEDREG_QUERIES:
            raise ValueError(
                f"Unsupported Federal Register query tag {tag!r}; "
                f"supported: {sorted(FEDREG_QUERIES.keys())}."
            )

    frames: list[pd.DataFrame] = []
    raw_hashes: dict[str, str] = {}
    all_urls: list[str] = []
    query_counts: dict[str, int] = {}

    with build_http_client(transport=transport) as client:
        for tag in tags:
            spec = FEDREG_QUERIES[tag]
            raw_path = paths.raw_dir / f"fedreg_{tag}.json"
            if raw_path.is_file() and raw_path.stat().st_size > 0 and not refresh:
                bundle = json.loads(raw_path.read_text(encoding="utf-8"))
                docs = list(bundle.get("results", []))
                default_url = build_fedreg_query_url(spec, api_url=api_url)
                urls = list(bundle.get("source_urls", [default_url]))
                raw_sha = file_sha256(raw_path)
            elif offline:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached Federal Register JSON "
                    f"{raw_path}."
                )
            else:
                docs, urls, reported_count = fetch_fedreg_query(
                    spec,
                    api_url=api_url,
                    client=client,
                    per_page=per_page,
                    max_pages=max_pages,
                    timeout=timeout,
                )
                bundle = {
                    "query_tag": tag,
                    "reported_count": reported_count,
                    "source_urls": urls,
                    "results": docs,
                }
                write_text_atomic(
                    json.dumps(bundle, ensure_ascii=False, sort_keys=True) + "\n",
                    raw_path,
                )
                raw_sha = file_sha256(raw_path)

            parsed_df = parse_fedreg_documents(docs, query_tag=tag)
            frames.append(parsed_df)
            raw_hashes[raw_path.name] = raw_sha
            all_urls.extend(urls)
            query_counts[tag] = len(parsed_df)

    combined = (
        apply_arrow_schema(
            pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(),
            _FEDREG_SCHEMA,
        )
        .sort_values(
            ["query_tag", "publication_date", "document_number"],
            kind="mergesort",
            na_position="last",
        )
        .reset_index(drop=True)
    )
    if combined.duplicated(subset=["query_tag", "document_number"]).any():
        raise RuntimeError(
            "Federal Register dataset contains duplicate (query_tag, document_number)."
        )

    out_pq = paths.external_dir / "fedreg_documents.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        combined,
        out_pq,
        source_urls=all_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={"query_counts": query_counts},
    )
    logger.success(
        f"Saved Federal Register dataset ({len(combined):,} rows: {query_counts}): "
        f"{pq_path} (receipt: {rec_path})"
    )
    return combined, pq_path, rec_path


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and clean Federal Register EAC and Census VRA Section 203 documents."
    )
    parser.add_argument(
        "--queries",
        nargs="+",
        default=list(DEFAULT_QUERY_TAGS),
        help=f"Query tags to fetch (default: {list(DEFAULT_QUERY_TAGS)}).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional root data directory override.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Re-fetch raw JSON pages even if cached on disk.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Rebuild Parquet offline from cached raw JSON with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    fetch_and_clean_fedreg(
        queries=args.queries,
        data_dir=args.data_dir,
        refresh=args.refresh,
        offline=args.skip_downloads,
    )


__all__ = [
    "COMPANION_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_QUERY_TAGS",
    "ENTITY_GRAIN",
    "FEDREG_API_URL",
    "FEDREG_QUERIES",
    "FedRegQuerySpec",
    "REQUIRED_FIELDS",
    "build_fedreg_query_url",
    "fetch_and_clean_fedreg",
    "fetch_fedreg_query",
    "main",
    "parse_fedreg_documents",
]


if __name__ == "__main__":
    main()
