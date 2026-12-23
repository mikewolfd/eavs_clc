"""Wave 3A canonical CVR aggregator (modeled on NIST SP 1500-103).

Aggregates Dominion 4-row CSV, ES&S flat CSV, and Hart Verity / NIST XML cast vote
records into ONE compact Silver Parquet schema at:
    (source_r2_key, jurisdiction, election_label, precinct, ballot_type,
     contest, selection, party) -> (votes, is_overvote, is_undervote, is_writein)

Guarantees:
- **Zero individual voter/ballot rows emitted** (eliminates ballot-timing re-ID risk
  and shrinks 25+ GiB raw mirrors into compact typed counts).
- **Fail-closed mirror quarantine**: refuses ``KNOWN_MISLABELED_MIRROR_KEYS`` and
  ``PII_REVIEW_REQUIRED`` / restricted inputs unless explicitly allowed.
- **Explicit provenance**: stamps ``source_trust`` and ``reconciled_vs_official=False``
  on every third-party mirror row.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
import csv
from dataclasses import dataclass
import gzip
import io
import re
import xml.etree.ElementTree as ET
import zipfile

import pandas as pd
import pyarrow as pa

from scripts.provenance.mirror_intake_oracle import KNOWN_MISLABELED_MIRROR_KEYS

CVR_CANONICAL_COLUMNS: tuple[str, ...] = (
    "vendor_format",
    "source_r2_key",
    "source_sha256",
    "source_trust",
    "reconciled_vs_official",
    "jurisdiction_name",
    "election_label",
    "precinct_name",
    "ballot_type",
    "contest_name",
    "selection_name",
    "party",
    "is_overvote",
    "is_undervote",
    "is_writein",
    "votes",
)

CVR_CANONICAL_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        ("vendor_format", pa.string()),
        ("source_r2_key", pa.string()),
        ("source_sha256", pa.string()),
        ("source_trust", pa.string()),
        ("reconciled_vs_official", pa.bool_()),
        ("jurisdiction_name", pa.string()),
        ("election_label", pa.string()),
        ("precinct_name", pa.string()),
        ("ballot_type", pa.string()),
        ("contest_name", pa.string()),
        ("selection_name", pa.string()),
        ("party", pa.string()),
        ("is_overvote", pa.bool_()),
        ("is_undervote", pa.bool_()),
        ("is_writein", pa.bool_()),
        ("votes", pa.int64()),
    ]
)

_ACTIVE_MARK_TOKENS = frozenset({"1", "x", "yes", "y", "true", "selected"})
_UNDERVOTE_TOKENS = frozenset({"", "undervote", "blank", "blank vote", "none"})
_OVERVOTE_TOKENS = frozenset({"overvote", "over vote", "multiple"})
_WRITEIN_RE = re.compile(r"\bwrite[\s\-]?in\b", re.I)
_META_COLS = frozenset(
    {
        "cast vote record",
        "cvr",
        "cvr number",
        "record id",
        "recordid",
        "tabulator",
        "tabulatornum",
        "tabulator number",
        "batch",
        "batchid",
        "batch number",
        "countinggroup",
        "counting group",
        "ballot type",
        "ballot type contest",
        "ballot style",
        "ballotstyle",
        "precinct",
        "precinct portion",
        "precinctportion",
        "sheet",
        "version",
        "image mask",
        "sessiontype",
    }
)


def assert_cvr_source_allowed(
    source_r2_key: str,
    *,
    license_class: str = "open_academic_civic",
    quarantine_reason: str = "",
    allow_quarantined: bool = False,
) -> None:
    """Fail closed on known mislabeled mirrors or PII-restricted CVR inputs."""
    if allow_quarantined:
        return
    if source_r2_key in KNOWN_MISLABELED_MIRROR_KEYS:
        verdict = KNOWN_MISLABELED_MIRROR_KEYS[source_r2_key][0]
        raise ValueError(f"Refusing quarantined mirror key {source_r2_key!r}: {verdict}")
    if license_class == "private_browser_or_terms_restricted":
        raise ValueError(f"Refusing PII-restricted CVR input {source_r2_key!r}")
    ql = (quarantine_reason or "").lower()
    if "mislabeled_" in ql or "pii_" in ql or "empty_or_corrupt" in ql:
        raise ValueError(f"Refusing quarantined CVR input {source_r2_key!r}: {quarantine_reason}")


@dataclass(frozen=True)
class _DominionColMeta:
    idx: int
    contest: str
    choice: str
    party: str


def _rows_from_counter(
    counts: Counter[tuple[str, str, str, str, str, bool, bool, bool]],
    *,
    vendor_format: str,
    source_r2_key: str,
    source_sha256: str,
    source_trust: str,
    jurisdiction_name: str,
    election_label: str,
) -> pd.DataFrame:
    if not counts:
        return pd.DataFrame(columns=list(CVR_CANONICAL_COLUMNS))
    reconciled = source_trust == "official_or_primary"
    rows = [
        {
            "vendor_format": vendor_format,
            "source_r2_key": source_r2_key,
            "source_sha256": source_sha256,
            "source_trust": source_trust,
            "reconciled_vs_official": reconciled,
            "jurisdiction_name": jurisdiction_name,
            "election_label": election_label,
            "precinct_name": k[0],
            "ballot_type": k[1],
            "contest_name": k[2],
            "selection_name": k[3],
            "party": k[4],
            "is_overvote": k[5],
            "is_undervote": k[6],
            "is_writein": k[7],
            "votes": int(v),
        }
        for k, v in counts.items()
    ]
    return pd.DataFrame(rows, columns=list(CVR_CANONICAL_COLUMNS))


def aggregate_dominion_4row_csv(
    lines: Iterable[str],
    *,
    source_r2_key: str,
    source_sha256: str = "",
    source_trust: str = "unverified_third_party_mirror",
    jurisdiction_name: str = "",
    election_label: str = "",
) -> pd.DataFrame:
    """Stream-aggregate a Dominion 4-row CVR CSV export into canonical Silver counts."""
    reader = csv.reader(lines)
    try:
        r0 = next(reader)
        r1 = next(reader)
        r2 = next(reader)
        r3 = next(reader)
        r4 = next(reader)
    except StopIteration:
        return pd.DataFrame(columns=list(CVR_CANONICAL_COLUMNS))

    eff_election = election_label or (r0[0].strip() if r0 else "")
    r4_norm = [c.strip().lower() for c in r4]
    prec_idx = next((i for i, c in enumerate(r4_norm) if "precinct" in c), None)
    btype_idx = next(
        (
            i
            for i, c in enumerate(r4_norm)
            if c in ("ballot type", "countinggroup", "counting group")
        ),
        None,
    )

    # Identify contest-selection columns (where row 1 has a contest title).
    metas: list[_DominionColMeta] = []
    width = max(len(r1), len(r2), len(r3))
    for i in range(width):
        contest = r1[i].strip() if i < len(r1) else ""
        if not contest:
            continue
        choice = r2[i].strip() if i < len(r2) else ""
        party = r3[i].strip() if i < len(r3) else ""
        metas.append(_DominionColMeta(idx=i, contest=contest, choice=choice, party=party))

    counts: Counter[tuple[str, str, str, str, str, bool, bool, bool]] = Counter()
    for row in reader:
        if not row:
            continue
        prec = row[prec_idx].strip() if prec_idx is not None and prec_idx < len(row) else ""
        btype = row[btype_idx].strip() if btype_idx is not None and btype_idx < len(row) else ""
        for m in metas:
            if m.idx >= len(row):
                continue
            val = row[m.idx].strip()
            low = val.lower()
            if not low or low == "0":
                continue
            ch_low = m.choice.lower()
            is_over = ch_low in _OVERVOTE_TOKENS or low in _OVERVOTE_TOKENS
            is_under = ch_low in _UNDERVOTE_TOKENS or low == "undervote"
            is_wi = bool(_WRITEIN_RE.search(m.choice) or _WRITEIN_RE.search(val))
            if low in _ACTIVE_MARK_TOKENS or is_over or is_under:
                key = (prec, btype, m.contest, m.choice or val, m.party, is_over, is_under, is_wi)
                counts[key] += 1
            elif val.isdigit():
                key = (prec, btype, m.contest, m.choice, m.party, is_over, is_under, is_wi)
                counts[key] += int(val)

    return _rows_from_counter(
        counts,
        vendor_format="dominion_csv_4row",
        source_r2_key=source_r2_key,
        source_sha256=source_sha256,
        source_trust=source_trust,
        jurisdiction_name=jurisdiction_name,
        election_label=eff_election,
    )


def aggregate_ess_flat_csv(
    lines: Iterable[str],
    *,
    source_r2_key: str,
    source_sha256: str = "",
    source_trust: str = "unverified_third_party_mirror",
    jurisdiction_name: str = "",
    election_label: str = "",
) -> pd.DataFrame:
    """Stream-aggregate an ES&S flat CVR CSV export (1 row/ballot, 1 col/contest)."""
    reader = csv.reader(lines)
    try:
        header = next(reader)
    except StopIteration:
        return pd.DataFrame(columns=list(CVR_CANONICAL_COLUMNS))

    norm = [c.strip().lower() for c in header]
    prec_idx = next((i for i, c in enumerate(norm) if "precinct" in c), None)
    btype_idx = next(
        (i for i, c in enumerate(norm) if c in ("ballot style", "ballot type", "counting group")),
        None,
    )
    contest_cols = [
        (i, header[i].strip())
        for i in range(len(header))
        if norm[i] not in _META_COLS and header[i].strip()
    ]

    counts: Counter[tuple[str, str, str, str, str, bool, bool, bool]] = Counter()
    for row in reader:
        if not row:
            continue
        prec = row[prec_idx].strip() if prec_idx is not None and prec_idx < len(row) else ""
        btype = row[btype_idx].strip() if btype_idx is not None and btype_idx < len(row) else ""
        for i, c_name in contest_cols:
            val = row[i].strip() if i < len(row) else ""
            low = val.lower()
            is_under = low in _UNDERVOTE_TOKENS
            is_over = low in _OVERVOTE_TOKENS
            is_wi = bool(_WRITEIN_RE.search(val))
            sel = "UNDERVOTE" if is_under else ("OVERVOTE" if is_over else val)
            counts[(prec, btype, c_name, sel, "", is_over, is_under, is_wi)] += 1

    return _rows_from_counter(
        counts,
        vendor_format="ess_cvr_csv",
        source_r2_key=source_r2_key,
        source_sha256=source_sha256,
        source_trust=source_trust,
        jurisdiction_name=jurisdiction_name,
        election_label=election_label,
    )


def _strip_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def aggregate_nist_or_hart_xml(
    xml_bytes: bytes,
    *,
    source_r2_key: str,
    source_sha256: str = "",
    source_trust: str = "unverified_third_party_mirror",
    jurisdiction_name: str = "",
    election_label: str = "",
) -> pd.DataFrame:
    """Aggregate NIST SP 1500-103 / Hart Verity CVR XML into canonical Silver counts."""
    counts: Counter[tuple[str, str, str, str, str, bool, bool, bool]] = Counter()
    root = ET.fromstring(xml_bytes)
    for cvr in root.iter():
        if _strip_ns(cvr.tag).lower() not in ("cvr", "castvoterecord"):
            continue
        prec = ""
        btype = ""
        for child in cvr.iter():
            t = _strip_ns(child.tag).lower()
            if t in ("precinct", "gpunitid", "precinctsplit") and (child.text or "").strip():
                prec = prec or child.text.strip()
            elif t in ("ballottype", "ballotstyleid", "batchid") and (child.text or "").strip():
                btype = btype or child.text.strip()
        for contest in cvr.iter():
            if _strip_ns(contest.tag).lower() not in ("cvrcontest", "contest"):
                continue
            c_name = contest.attrib.get("id") or ""
            sels: list[tuple[str, bool, bool, bool]] = []
            for sub in contest:
                st = _strip_ns(sub.tag).lower()
                if st in ("contestid", "name", "description") and (sub.text or "").strip():
                    c_name = sub.text.strip()
                elif st in ("cvrcontestselection", "selection", "option"):
                    s_name = sub.attrib.get("name") or sub.attrib.get("id") or ""
                    for ssub in sub.iter():
                        sst = _strip_ns(ssub.tag).lower()
                        if sst in ("selectionid", "name") and (ssub.text or "").strip():
                            s_name = ssub.text.strip()
                    is_wi = bool(_WRITEIN_RE.search(s_name))
                    sels.append((s_name, False, False, is_wi))
                elif st in ("overvotes",) and (sub.text or "").strip() not in ("", "0"):
                    sels.append(("OVERVOTE", True, False, False))
                elif st in ("undervotes",) and (sub.text or "").strip() not in ("", "0"):
                    sels.append(("UNDERVOTE", False, True, False))
            for s_name, is_over, is_under, is_wi in sels:
                counts[(prec, btype, c_name, s_name, "", is_over, is_under, is_wi)] += 1

    return _rows_from_counter(
        counts,
        vendor_format="hart_or_nist_xml",
        source_r2_key=source_r2_key,
        source_sha256=source_sha256,
        source_trust=source_trust,
        jurisdiction_name=jurisdiction_name,
        election_label=election_label,
    )


def open_text_lines_from_bytes(data: bytes) -> list[str]:
    """Decode raw CSV/gzip-CSV bytes cleanly into lines for streaming CVR aggregators."""
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return data.decode("utf-8-sig", errors="replace").splitlines()


def aggregate_cvr_zip_bytes(
    zip_bytes: bytes,
    *,
    source_r2_key: str,
    vendor_format: str,
    source_sha256: str = "",
    source_trust: str = "unverified_third_party_mirror",
    jurisdiction_name: str = "",
    election_label: str = "",
    license_class: str = "open_academic_civic",
    quarantine_reason: str = "",
) -> pd.DataFrame:
    """Aggregate all matching CVR members inside a ZIP archive (fails closed on quarantine)."""
    assert_cvr_source_allowed(
        source_r2_key,
        license_class=license_class,
        quarantine_reason=quarantine_reason,
    )
    frames: list[pd.DataFrame] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            nl = name.lower()
            if nl.endswith("/"):
                continue
            if vendor_format == "hart_or_nist_xml" and nl.endswith(".xml"):
                frames.append(
                    aggregate_nist_or_hart_xml(
                        zf.read(name),
                        source_r2_key=source_r2_key,
                        source_sha256=source_sha256,
                        source_trust=source_trust,
                        jurisdiction_name=jurisdiction_name,
                        election_label=election_label,
                    )
                )
            elif nl.endswith(".csv"):
                with zf.open(name) as fh:
                    text_stream = io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")
                    if vendor_format == "dominion_csv_4row":
                        frames.append(
                            aggregate_dominion_4row_csv(
                                text_stream,
                                source_r2_key=source_r2_key,
                                source_sha256=source_sha256,
                                source_trust=source_trust,
                                jurisdiction_name=jurisdiction_name,
                                election_label=election_label,
                            )
                        )
                    else:
                        frames.append(
                            aggregate_ess_flat_csv(
                                text_stream,
                                source_r2_key=source_r2_key,
                                source_sha256=source_sha256,
                                source_trust=source_trust,
                                jurisdiction_name=jurisdiction_name,
                                election_label=election_label,
                            )
                        )
    non_empty = [f for f in frames if not f.empty]
    if not non_empty:
        return pd.DataFrame(columns=list(CVR_CANONICAL_COLUMNS))
    return (
        pd.concat(non_empty, ignore_index=True)
        .groupby(
            [c for c in CVR_CANONICAL_COLUMNS if c != "votes"],
            dropna=False,
            as_index=False,
        )["votes"]
        .sum()
    )
