"""Tier A connector for Hawaii residual votes (`summary.txt`/`media.txt`) & GIS precincts.

Sources:
- 2026G summary & media:
  - ``https://elections.hawaii.gov/wp-content/results/2026%20General/summary.txt``
  - ``https://elections.hawaii.gov/wp-content/results/2026%20General/media.txt``
- 2024G summary & media:
  - ``https://files.hawaii.gov/elections/files/results/2024/General/summary.txt``
  - ``https://files.hawaii.gov/elections/files/results/2024/General/media.txt``
- Hawaii GIS precincts (MapServer/13):
  - ``https://geodata.hawaii.gov/arcgis/rest/services/AdminBnd/MapServer/13``

Critical format nuances handled:
- **Encoding & delimiter flip across cycles**:
  - 2024G ``summary.txt``/``media.txt`` are **UTF-16 LE BOM + COMMA** (despite UTF-8 HTTP header!).
  - 2026G ``summary.txt``/``media.txt`` are **UTF-8 + TAB** (and 2026G ``media.txt`` has a
    corrupted PowerQuery header banner ``Column1..Column16`` / ``#FormatVersion 1`` /
    ``#"Precinct_Name"``).
- **Multiline quoted joint-ticket candidate names** (4 lines inside quotes in BOTH cycles):
  parsed strictly with stdlib ``csv.reader`` after BOM & delimiter detection.
- Normalizes Hawaii's 4 reporting counties + Kalawao (``15001..15009``) via GIS ``DP`` crosswalk.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import io
import json
from pathlib import Path
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_arcgis_paginated,
    fetch_with_content_guard,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    normalize_county_name,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/hi"

HI_2026G_SUMMARY_URL: str = (
    "https://elections.hawaii.gov/wp-content/results/2026%20General/summary.txt"
)
HI_2026G_MEDIA_URL: str = "https://elections.hawaii.gov/wp-content/results/2026%20General/media.txt"
HI_2024G_SUMMARY_URL: str = (
    "https://files.hawaii.gov/elections/files/results/2024/General/summary.txt"
)
HI_2024G_MEDIA_URL: str = "https://files.hawaii.gov/elections/files/results/2024/General/media.txt"
HI_SUMMARY_URLS: dict[int, str] = {
    2024: HI_2024G_SUMMARY_URL,
    2026: HI_2026G_SUMMARY_URL,
}
HI_MEDIA_URLS: dict[int, str] = {
    2024: HI_2024G_MEDIA_URL,
    2026: HI_2026G_MEDIA_URL,
}
HI_GIS_PRECINCTS_URL: str = "https://geodata.hawaii.gov/arcgis/rest/services/AdminBnd/MapServer/13"

HI_COUNTY_TO_FIPS: dict[str, str] = {
    "HAWAII": "15001",
    "HONOLULU": "15003",
    "CITY AND COUNTY OF HONOLULU": "15003",
    "OAHU": "15003",
    "KALAWAO": "15005",
    "KAUAI": "15007",
    "MAUI": "15009",
}

HI_SUMMARY_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("contest_id", pa.string()),
        ("contest_title", pa.string()),
        ("contest_seq_nbr", pa.int64()),
        ("contest_type", pa.string()),
        ("contest_party", pa.string()),
        ("mail_blank_votes", pa.int64()),
        ("in_person_blank_votes", pa.int64()),
        ("mail_over_votes", pa.int64()),
        ("in_person_over_votes", pa.int64()),
        ("mail_invalid_votes", pa.int64()),
        ("in_person_invalid_votes", pa.int64()),
        ("registered_voters", pa.int64()),
        ("total_precincts", pa.int64()),
        ("counted_precincts", pa.int64()),
        ("candidate_id", pa.string()),
        ("candidate_name", pa.string()),
        ("candidate_seq_nbr", pa.int64()),
        ("candidate_party", pa.string()),
        ("mail_votes", pa.int64()),
        ("in_person_votes", pa.int64()),
        ("total_votes", pa.int64()),
        ("residual_votes", pa.int64()),
        ("residual_vote_rate", pa.float64()),
    ]
)

HI_MEDIA_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_name", pa.string()),
        ("split_name", pa.string()),
        ("precinct_split_id", pa.string()),
        ("reg_voters", pa.int64()),
        ("ballots", pa.int64()),
        ("reporting", pa.int64()),
        ("contest_id", pa.string()),
        ("contest_title", pa.string()),
        ("contest_party", pa.string()),
        ("choice_id", pa.string()),
        ("candidate_name", pa.string()),
        ("choice_party", pa.string()),
        ("candidate_type", pa.string()),
        ("mail_votes", pa.int64()),
        ("in_person_votes", pa.int64()),
    ]
)

HI_GIS_PRECINCTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("object_id", pa.int64()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("dp", pa.string()),
        ("dp_num", pa.string()),
        ("dp_type", pa.string()),
        ("us_house", pa.string()),
        ("state_house", pa.string()),
        ("state_senate", pa.string()),
        ("county_council", pa.string()),
    ]
)

_HI_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Hawaii 4-county (+ Kalawao) foreign key to dim_county_2022 (15001-15009).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "hi_summary_residual_votes": build_state_admin_spec(
        dataset_id="state_admin_hi_summary_residual_votes",
        table_name="hi_summary_residual_votes",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "contest_id", "candidate_id"),
        concept_tags={"residual_vote_rate": "residual-vote-rate"},
        caveats=(
            "Auto-detects 2024G UTF-16 LE BOM + comma vs 2026G UTF-8 + tab multiline records.",
            "residual_votes = mail/in-person blank + over + invalid votes at contest level.",
        ),
        description=(
            "Hawaii Office of Elections summary.txt contest results and residual vote counts "
            "(blank, over, invalid votes) split by mail vs in-person."
        ),
    ),
    "hi_precinct_media_results": build_state_admin_spec(
        dataset_id="state_admin_hi_precinct_media_results",
        table_name="hi_precinct_media_results",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "precinct_name", "contest_id", "choice_id"),
        relationships=_HI_COUNTY_REL,
        caveats=(
            "Strips PowerQuery Column1..16 banner and '#\"Precinct_Name\"' corruption in 2026G.",
            "county_fips_2022 joined from geodata.hawaii.gov MapServer/13 DP crosswalk.",
        ),
        description="Hawaii precinct-level media.txt election results split by mail vs in-person.",
    ),
    "hi_gis_precincts": build_state_admin_spec(
        dataset_id="state_admin_hi_gis_precincts",
        table_name="hi_gis_precincts",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "object_id"),
        relationships=_HI_COUNTY_REL,
        caveats=("Hawaii Statewide GIS AdminBnd MapServer/13 precinct DP to county crosswalk.",),
        description="Hawaii Statewide GIS election district/precinct boundaries (15001-15009).",
    ),
}


@dataclass(frozen=True)
class HiDirectBuildResult:
    """Outputs and receipts produced by `build_hi_direct`."""

    paths: CompanionPaths
    summary_parquet: Path
    summary_receipt: Path
    summary_odcs: Path
    media_parquet: Path | None
    media_receipt: Path | None
    media_odcs: Path | None
    gis_parquet: Path | None
    gis_receipt: Path | None
    gis_odcs: Path | None
    row_counts: dict[str, int]


def map_hi_county_to_fips(name: str | None) -> str | None:
    """Map a Hawaii county name (Hawaii, Honolulu, Kalawao, Kauai, Maui) to 5-digit FIPS."""
    norm = normalize_county_name(name, state_abbr="HI")
    if not norm:
        return None
    if norm in HI_COUNTY_TO_FIPS:
        return HI_COUNTY_TO_FIPS[norm]
    for key, fips in HI_COUNTY_TO_FIPS.items():
        if key in norm:
            return fips
    return None


def _clean_hi_header_cell(cell: str) -> str:
    txt = cell.strip()
    # Unwrap PowerQuery corrupted '#""Precinct_Name""' or '#"Precinct_Name"' or '#Contest ID'
    while txt.startswith(("#", '"')):
        txt = txt.lstrip("#").strip()
        if txt.startswith('"') and txt.endswith('"') and len(txt) >= 2:
            txt = txt[1:-1].strip()
        elif txt.startswith('"'):
            txt = txt.lstrip('"').strip()
    txt = txt.rstrip('"').strip()
    return " ".join(txt.lower().split())


def _collapse_ws(val: str | None) -> str | None:
    if val is None:
        return None
    cleaned = " ".join(val.replace("\r", " ").replace("\n", " ").split())
    return cleaned or None


def _parse_int_opt(val: str | None) -> int | None:
    if val is None:
        return None
    txt = val.strip().replace(",", "")
    if not txt:
        return None
    return int(txt)


def _read_hi_delimited_rows(path: Path, *, header_needle: str) -> tuple[list[str], list[list[str]]]:
    """Read BOM-aware comma- or tab-delimited multiline Hawaii TXT file cleanly."""
    enc = detect_text_encoding(path)
    raw_text = Path(path).read_text(encoding=enc, errors="strict")
    preview_lines = [ln for ln in raw_text.splitlines()[:10] if ln.strip()]
    header_probe = next(
        (ln for ln in preview_lines if header_needle in ln.lower()),
        preview_lines[0] if preview_lines else "",
    )
    delimiter = "\t" if header_probe.count("\t") > header_probe.count(",") else ","

    reader = csv.reader(io.StringIO(raw_text, newline=""), delimiter=delimiter)
    header: list[str] | None = None
    data_rows: list[list[str]] = []

    for row in reader:
        if not any(cell.strip() for cell in row):
            continue
        if header is None:
            norm_cells = [_clean_hi_header_cell(c) for c in row]
            if any(header_needle in c for c in norm_cells):
                header = norm_cells
            continue
        data_rows.append(row)

    if header is None:
        raise ValueError(
            f"Could not locate Hawaii header containing {header_needle!r} in {path} "
            f"(encoding={enc}, delimiter={delimiter!r})."
        )
    return header, data_rows


def parse_hi_summary_txt(txt_path: Path, *, year: int) -> pd.DataFrame:
    """Parse HI 2024G (UTF-16 comma) or 2026G (UTF-8 tab) `summary.txt` with residual votes."""
    header, data_rows = _read_hi_delimited_rows(txt_path, header_needle="contest id")
    lut = {name: i for i, name in enumerate(header) if name}

    def _get(row: Sequence[str], key: str) -> str | None:
        idx = lut.get(key)
        if idx is None or idx >= len(row):
            return None
        return row[idx]

    records: list[dict[str, Any]] = []
    for row in data_rows:
        cid = _collapse_ws(_get(row, "contest id"))
        if not cid or cid.startswith("#"):
            continue
        mb = _parse_int_opt(_get(row, "mail blank votes")) or 0
        ipb = _parse_int_opt(_get(row, "in-person blank votes")) or 0
        mo = _parse_int_opt(_get(row, "mail over votes")) or 0
        ipo = _parse_int_opt(_get(row, "in-person over votes")) or 0
        mi = _parse_int_opt(_get(row, "mail invalid votes")) or 0
        ipi = _parse_int_opt(_get(row, "in-person invalid votes")) or 0
        resid = mb + ipb + mo + ipo + mi + ipi
        records.append(
            {
                "Year": int(year),
                "State_Abbr": "HI",
                "contest_id": cid,
                "contest_title": _collapse_ws(_get(row, "contest title")),
                "contest_seq_nbr": _parse_int_opt(_get(row, "contest seq nbr")),
                "contest_type": _collapse_ws(_get(row, "contest type")),
                "contest_party": _collapse_ws(_get(row, "contest party")),
                "mail_blank_votes": mb,
                "in_person_blank_votes": ipb,
                "mail_over_votes": mo,
                "in_person_over_votes": ipo,
                "mail_invalid_votes": mi,
                "in_person_invalid_votes": ipi,
                "registered_voters": _parse_int_opt(_get(row, "registered voters")),
                "total_precincts": _parse_int_opt(_get(row, "total precincts")),
                "counted_precincts": _parse_int_opt(_get(row, "counted precincts")),
                "candidate_id": _collapse_ws(_get(row, "candidate id")),
                "candidate_name": _collapse_ws(_get(row, "candidate name")),
                "candidate_seq_nbr": _parse_int_opt(_get(row, "candidate seq nbr")),
                "candidate_party": _collapse_ws(_get(row, "candidate party")),
                "mail_votes": _parse_int_opt(_get(row, "mail votes")),
                "in_person_votes": _parse_int_opt(_get(row, "in-person votes")),
                "total_votes": _parse_int_opt(_get(row, "total votes")),
                "residual_votes": resid,
                "residual_vote_rate": None,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), HI_SUMMARY_SCHEMA)

    # Contest-level residual_vote_rate = residual_votes / (valid_votes + residual_votes)
    df = pd.DataFrame(records)
    valid_by_contest = df.groupby("contest_id", dropna=False)["total_votes"].transform(
        lambda s: s.fillna(0).sum()
    )
    denom = valid_by_contest + df["residual_votes"].fillna(0)
    df["residual_vote_rate"] = df["residual_votes"].where(denom > 0) / denom.where(denom > 0)
    return apply_arrow_schema(df, HI_SUMMARY_SCHEMA).reset_index(drop=True)


def parse_hi_media_txt(
    txt_path: Path,
    *,
    year: int,
    dp_to_county_fips: Mapping[str, str] | None = None,
) -> pd.DataFrame:
    """Parse HI 2024G (UTF-16 comma) or 2026G (UTF-8 tab + PowerQuery banner) `media.txt`."""
    header, data_rows = _read_hi_delimited_rows(txt_path, header_needle="precinct_name")
    lut = {name: i for i, name in enumerate(header) if name}

    def _get(row: Sequence[str], key: str) -> str | None:
        idx = lut.get(key)
        if idx is None or idx >= len(row):
            return None
        return row[idx]

    records: list[dict[str, Any]] = []
    for row in data_rows:
        pname = _collapse_ws(_get(row, "precinct_name"))
        if not pname or pname.startswith("#"):
            continue
        fips = dp_to_county_fips.get(pname) if dp_to_county_fips else None
        records.append(
            {
                "Year": int(year),
                "State_Abbr": "HI",
                "county_fips_2022": fips,
                "precinct_name": pname,
                "split_name": _collapse_ws(_get(row, "split_name")),
                "precinct_split_id": _collapse_ws(_get(row, "precinct_splitid")),
                "reg_voters": _parse_int_opt(_get(row, "reg_voters")),
                "ballots": _parse_int_opt(_get(row, "ballots")),
                "reporting": _parse_int_opt(_get(row, "reporting")),
                "contest_id": _collapse_ws(_get(row, "contest_id")),
                "contest_title": _collapse_ws(_get(row, "contest_title")),
                "contest_party": _collapse_ws(_get(row, "contest_party")),
                "choice_id": _collapse_ws(_get(row, "choice_id")),
                "candidate_name": _collapse_ws(_get(row, "candidate_name")),
                "choice_party": _collapse_ws(_get(row, "choice_party")),
                "candidate_type": _collapse_ws(_get(row, "candidate_type")),
                "mail_votes": _parse_int_opt(_get(row, "mail votes")),
                "in_person_votes": _parse_int_opt(_get(row, "in-person votes")),
            }
        )
    return apply_arrow_schema(pd.DataFrame(records), HI_MEDIA_SCHEMA).reset_index(drop=True)


def parse_hi_gis_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize Hawaii Statewide GIS AdminBnd MapServer/13 precincts (4 counties + Kalawao)."""
    rows: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        alut = {str(k).lower(): v for k, v in attrs.items()}
        county_raw = alut.get("county")
        county_str = str(county_raw).strip() if county_raw is not None else None
        rows.append(
            {
                "State_Abbr": "HI",
                "object_id": alut.get("objectid"),
                "county_fips_2022": map_hi_county_to_fips(county_str),
                "county_name": county_str,
                "dp": str(alut["dp"]).strip() if alut.get("dp") is not None else None,
                "dp_num": str(alut["dpnum"]).strip() if alut.get("dpnum") is not None else None,
                "dp_type": str(alut["dptype"]).strip() if alut.get("dptype") is not None else None,
                "us_house": (
                    str(alut["us_house"]).strip() if alut.get("us_house") is not None else None
                ),
                "state_house": (
                    str(alut["state_house"]).strip()
                    if alut.get("state_house") is not None
                    else None
                ),
                "state_senate": (
                    str(alut["state_senate"]).strip()
                    if alut.get("state_senate") is not None
                    else None
                ),
                "county_council": (
                    str(alut["county_council"]).strip()
                    if alut.get("county_council") is not None
                    else None
                ),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), HI_GIS_PRECINCTS_SCHEMA).reset_index(drop=True)


def build_hi_direct(
    data_dir: Path | None = None,
    *,
    years: Sequence[int] = (2024, 2026),
    summary_urls: Mapping[int, str] | None = None,
    media_urls: Mapping[int, str] | None = None,
    gis_url: str = HI_GIS_PRECINCTS_URL,
    include_media: bool = True,
    include_gis: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> HiDirectBuildResult:
    """Fetch, parse, and write Hawaii residual-vote summary, media precinct, & GIS tables."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    sum_map = dict(HI_SUMMARY_URLS)
    if summary_urls:
        sum_map.update(summary_urls)
    med_map = dict(HI_MEDIA_URLS)
    if media_urls:
        med_map.update(media_urls)

    # Fetch GIS first if enabled so DP -> county_fips_2022 enriches media.txt precinct rows
    gis_pq = gis_rec = gis_odcs = None
    dp_to_fips: dict[str, str] = {}
    row_counts: dict[str, int] = {}

    if include_gis:
        gis_cache = paths.raw_dir / "hi_gis_precincts.json"
        if gis_cache.is_file() and gis_cache.stat().st_size > 0:
            features = json.loads(gis_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached HI GIS file {gis_cache}."
            )
        else:
            features = fetch_arcgis_paginated(
                gis_url,
                transport=eff_transport,
                out_fields="*",
                page_size=1_000,
            )
            write_text_atomic(json.dumps(features, indent=2) + "\n", gis_cache)
        gis_df = parse_hi_gis_features(features)
        for dp_val, fips_val in zip(
            gis_df["dp"].tolist(), gis_df["county_fips_2022"].tolist(), strict=True
        ):
            if (
                dp_val is not None
                and pd.notna(dp_val)
                and fips_val is not None
                and pd.notna(fips_val)
            ):
                dp_to_fips[str(dp_val).strip()] = str(fips_val).strip()

        gis_pq, gis_rec = write_parquet_with_receipt(
            gis_df,
            paths.external_dir / "hi_gis_precincts.parquet",
            source_urls=[gis_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={gis_cache.name: file_sha256(gis_cache)},
        )
        gis_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(gis_pq, DATASET_SPECS["hi_gis_precincts"]),
            gis_pq.with_suffix(".odcs.json"),
        )
        row_counts["hi_gis_precincts"] = len(gis_df)

    sum_frames: list[pd.DataFrame] = []
    sum_shas: dict[str, str] = {}
    sum_used: list[str] = []
    for yr in sorted({int(y) for y in years}):
        if yr not in sum_map:
            raise ValueError(f"Unsupported HI year {yr}; available: {sorted(sum_map)}.")
        url = sum_map[yr]
        dest = paths.raw_dir / f"hi_{yr}g_summary.txt"
        txt_path, sha = fetch_with_content_guard(
            url,
            dest,
            tier=TIER,
            expected_kind="text",
            transport=eff_transport,
            offline=offline,
            label=f"HI {yr}G summary.txt",
        )
        sum_shas[dest.name] = sha
        sum_used.append(url)
        sum_frames.append(parse_hi_summary_txt(txt_path, year=yr))

    sum_all = (
        apply_arrow_schema(pd.concat(sum_frames, ignore_index=True), HI_SUMMARY_SCHEMA)
        if sum_frames
        else apply_arrow_schema(pd.DataFrame(), HI_SUMMARY_SCHEMA)
    )
    sum_pq, sum_rec = write_parquet_with_receipt(
        sum_all,
        paths.external_dir / "hi_summary_residual_votes.parquet",
        source_urls=sum_used,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=sum_shas,
    )
    sum_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(sum_pq, DATASET_SPECS["hi_summary_residual_votes"]),
        sum_pq.with_suffix(".odcs.json"),
    )
    row_counts["hi_summary_residual_votes"] = len(sum_all)

    med_pq = med_rec = med_odcs = None
    if include_media:
        med_frames: list[pd.DataFrame] = []
        med_shas: dict[str, str] = {}
        med_used: list[str] = []
        for yr in sorted({int(y) for y in years}):
            if yr not in med_map:
                continue
            url = med_map[yr]
            dest = paths.raw_dir / f"hi_{yr}g_media.txt"
            txt_path, sha = fetch_with_content_guard(
                url,
                dest,
                tier=TIER,
                expected_kind="text",
                transport=eff_transport,
                offline=offline,
                label=f"HI {yr}G media.txt",
            )
            med_shas[dest.name] = sha
            med_used.append(url)
            med_frames.append(parse_hi_media_txt(txt_path, year=yr, dp_to_county_fips=dp_to_fips))

        med_all = (
            apply_arrow_schema(pd.concat(med_frames, ignore_index=True), HI_MEDIA_SCHEMA)
            if med_frames
            else apply_arrow_schema(pd.DataFrame(), HI_MEDIA_SCHEMA)
        )
        med_pq, med_rec = write_parquet_with_receipt(
            med_all,
            paths.external_dir / "hi_precinct_media_results.parquet",
            source_urls=med_used,
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256=med_shas,
        )
        med_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(med_pq, DATASET_SPECS["hi_precinct_media_results"]),
            med_pq.with_suffix(".odcs.json"),
        )
        row_counts["hi_precinct_media_results"] = len(med_all)

    logger.success(f"Built HI direct state_admin artifacts: {row_counts}")
    return HiDirectBuildResult(
        paths=paths,
        summary_parquet=sum_pq,
        summary_receipt=sum_rec,
        summary_odcs=sum_odcs,
        media_parquet=med_pq,
        media_receipt=med_rec,
        media_odcs=med_odcs,
        gis_parquet=gis_pq,
        gis_receipt=gis_rec,
        gis_odcs=gis_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest HI summary/media residual votes & GIS.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--skip-media", action="store_true", help="Skip media.txt precinct files.")
    parser.add_argument("--skip-gis", action="store_true", help="Skip HI GIS MapServer/13.")
    args = parser.parse_args(argv)
    build_hi_direct(
        args.data_dir,
        include_media=not args.skip_media,
        include_gis=not args.skip_gis,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "HI_2024G_MEDIA_URL",
    "HI_2024G_SUMMARY_URL",
    "HI_2026G_MEDIA_URL",
    "HI_2026G_SUMMARY_URL",
    "HI_COUNTY_TO_FIPS",
    "HI_GIS_PRECINCTS_SCHEMA",
    "HI_GIS_PRECINCTS_URL",
    "HI_MEDIA_SCHEMA",
    "HI_MEDIA_URLS",
    "HI_SUMMARY_SCHEMA",
    "HI_SUMMARY_URLS",
    "SUBDIR",
    "TIER",
    "HiDirectBuildResult",
    "build_hi_direct",
    "main",
    "map_hi_county_to_fips",
    "parse_hi_gis_features",
    "parse_hi_media_txt",
    "parse_hi_summary_txt",
]
