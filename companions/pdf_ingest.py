"""Pure 8-dependency Tier C reader and provenance verifier for offline PDF-extracted Parquet tables.

This packaged module intentionally has ZERO PDF parsing library dependencies (no ``fitz``,
``docling``, ``pypdf``, ``pypdfium2``, ``pdfminer``, ``pdfplumber``, ``camelot``, or ``tabula``).
All PDF layout parsing runs strictly offline outside the wheel under ``scripts/pdf_extract/``.

Responsibilities:
1. Define the canonical PyArrow schemas and ODCS v3.2.0 ``DATASET_SPECS`` for all 6 Tier C
   offline PDF extraction targets (FL, NJ, NM, MD, AL, TN).
2. Discover pre-extracted Tier C Parquet tables under ``companions_local/pdf_extract/``.
3. Fail-closed verification on every load:
   - Sibling ``.sha256.json`` receipt SHA-256 and row-count parity (:func:`verify_parquet_receipt`).
   - Required PDF extraction provenance keys (``raw_pdf_sha256``, ``extractor_tool``,
     ``reconciliation_passed is True``, and ``visual_qa_pages``).
   - Exact ODCS v3.2.0 Arrow schema parity (:func:`assert_odcs_arrow_parity`) against both the
     canonical built-in schema contract and any sibling ``.odcs.json`` file on disk.
   - Entity-grain PII guard (:func:`assert_entity_grain_pii_clean`) enforcing ``public_facility``
     vs. ``voter_aggregate`` boundaries.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    assert_entity_grain_pii_clean,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract,
)

CONNECTOR_NAME: str = "pdf_ingest"
CONNECTOR_TIER: ConnectorTier = "C"
PDF_EXTRACT_SUBDIR: str = "pdf_extract"

# ---------------------------------------------------------------------------
# Canonical PyArrow Schemas (all 6 Wave 3-G offline PDF extraction datasets)
# ---------------------------------------------------------------------------

FL_EV_DROPBOX_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_code", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("location_index", pa.int64()),
        ("site_type", pa.string()),
        ("facility_name", pa.string()),
        ("location_type", pa.string()),
        ("facility_street_address", pa.string()),
        ("facility_city", pa.string()),
        ("facility_state", pa.string()),
        ("facility_zip", pa.string()),
        ("facility_address", pa.string()),
        ("time_zone", pa.string()),
        ("has_drop_box", pa.bool_()),
        ("days_available", pa.int64()),
        ("first_date", pa.string()),
        ("last_date", pa.string()),
        ("typical_hours", pa.string()),
        ("total_operating_hours", pa.float64()),
        ("source_pdf_member", pa.string()),
        ("source_url", pa.string()),
    ]
)

NJ_PERIODIC_NVRA_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("report_type", pa.string()),
        ("report_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("registered_voters_total", pa.int64()),
        ("reg_dem", pa.int64()),
        ("reg_rep", pa.int64()),
        ("reg_una", pa.int64()),
        ("reg_other", pa.int64()),
        ("ev_machines_deployed", pa.int64()),
        ("ev_votes_cast", pa.int64()),
        ("ed_machines_deployed", pa.int64()),
        ("ed_votes_cast", pa.int64()),
        ("vbm_ballots_issued", pa.int64()),
        ("vbm_received_svrs", pa.int64()),
        ("vbm_ballots_tallied", pa.int64()),
        ("vbm_to_be_processed", pa.int64()),
        ("provisional_eligible_received", pa.int64()),
        ("provisional_eligible_counted", pa.int64()),
        ("total_ballots_cast", pa.int64()),
        ("ballots_rejected", pa.int64()),
        ("vbm_share_pct", pa.float64()),
        ("turnout_pct", pa.float64()),
        ("election_districts", pa.int64()),
        ("source_pdf_name", pa.string()),
        ("source_url", pa.string()),
    ]
)

NM_VR_AUDITS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("record_type", pa.string()),
        ("election_or_period", pa.string()),
        ("report_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("reg_dem", pa.int64()),
        ("reg_rep", pa.int64()),
        ("reg_dts", pa.int64()),
        ("reg_other", pa.int64()),
        ("reg_total", pa.int64()),
        ("audit_precincts_checked", pa.int64()),
        ("audit_contests_checked", pa.int64()),
        ("audit_hand_votes_total", pa.int64()),
        ("audit_machine_votes_total", pa.int64()),
        ("audit_abs_variance_total", pa.int64()),
        ("audit_net_variance_total", pa.int64()),
        ("audit_max_error_rate_pct", pa.float64()),
        ("audit_additional_testing_required", pa.bool_()),
        ("source_file_id", pa.string()),
        ("source_pdf_name", pa.string()),
        ("source_url", pa.string()),
    ]
)

MD_DROPBOX_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("site_type", pa.string()),
        ("dropbox_index", pa.int64()),
        ("facility_name", pa.string()),
        ("facility_street_address", pa.string()),
        ("facility_city", pa.string()),
        ("facility_state", pa.string()),
        ("facility_zip", pa.string()),
        ("facility_address", pa.string()),
        ("updated_date", pa.string()),
        ("source_url", pa.string()),
    ]
)

AL_RACE_TURNOUT_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("report_type", pa.string()),
        ("election_date", pa.string()),
        ("geo_level", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("registered_voters", pa.int64()),
        ("total_ballots_cast", pa.int64()),
        ("race_asian", pa.int64()),
        ("race_american_indian", pa.int64()),
        ("race_black", pa.int64()),
        ("race_federal_only", pa.int64()),
        ("race_hispanic", pa.int64()),
        ("race_korean", pa.int64()),
        ("race_other", pa.int64()),
        ("race_white", pa.int64()),
        ("race_not_identified", pa.int64()),
        ("straight_party_dem", pa.int64()),
        ("straight_party_rep", pa.int64()),
        ("absentee_ballots", pa.int64()),
        ("turnout_pct", pa.float64()),
        ("absentee_pct", pa.float64()),
        ("source_pdf_name", pa.string()),
        ("source_url", pa.string()),
    ]
)

TN_SIXMONTH_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("period_month", pa.int64()),
        ("report_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("ending_active", pa.int64()),
        ("ending_inactive", pa.int64()),
        ("ending_total_registrations", pa.int64()),
        ("new_registration", pa.int64()),
        ("new_inactive", pa.int64()),
        ("purge_active", pa.int64()),
        ("purge_inactive", pa.int64()),
        ("purge_total", pa.int64()),
        ("report_format", pa.string()),
        ("source_pdf_name", pa.string()),
        ("source_url", pa.string()),
    ]
)

DATASET_SCHEMAS: dict[str, pa.Schema] = {
    "fl_ev_dropbox_locations": FL_EV_DROPBOX_SCHEMA,
    "nj_periodic_nvra_county": NJ_PERIODIC_NVRA_SCHEMA,
    "nm_vr_audits_county": NM_VR_AUDITS_SCHEMA,
    "md_dropbox_locations": MD_DROPBOX_SCHEMA,
    "al_race_turnout_county": AL_RACE_TURNOUT_SCHEMA,
    "tn_sixmonth_reg_purge": TN_SIXMONTH_SCHEMA,
}

EXTRACTOR_SCRIPTS: dict[str, str] = {
    "fl_ev_dropbox_locations": "scripts/pdf_extract/fl_ev_dropbox.py",
    "nj_periodic_nvra_county": "scripts/pdf_extract/nj_periodic_nvra.py",
    "nm_vr_audits_county": "scripts/pdf_extract/nm_realfile_vr_audits.py",
    "md_dropbox_locations": "scripts/pdf_extract/md_dropbox.py",
    "al_race_turnout_county": "scripts/pdf_extract/al_race_turnout.py",
    "tn_sixmonth_reg_purge": "scripts/pdf_extract/tn_sixmonth.py",
}

_GEO_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Canonical 5-digit Census 2022 county/LEA FIPS linked to single-PK dim_county_2022."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "fl_ev_dropbox_locations": DatasetSpec(
        dataset_id="pdf_fl_ev_dropbox_locations",
        table_name="fl_ev_dropbox_locations",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("Year", "election_type", "county_fips_2022", "location_index"),
        relationships=(_GEO_BRIDGE_REL,),
        concept_tags={"facility_name": "polling-place-site"},
        caveats=(
            "Extracted offline from FL DOS 2026 GE & 2026 PE 67-county ZIP archives of PDFs "
            "via pdftotext -layout.",
            "Public early voting / Secure Ballot Intake Station locations only (zero voter PII).",
        ),
        description=(
            "Florida 2026 General and Primary Election Early Voting and Secure Ballot Intake "
            "Station locations, hours, and drop-box availability across all 67 counties."
        ),
        physical_name="fl_ev_dropbox_locations.parquet",
        tags=("pdf_extract", "fl", "early_voting", "drop_boxes", "mart4"),
    ),
    "nj_periodic_nvra_county": DatasetSpec(
        dataset_id="pdf_nj_periodic_nvra_county",
        table_name="nj_periodic_nvra_county",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "election_type", "report_type", "report_date", "county_fips_2022"),
        relationships=(_GEO_BRIDGE_REL,),
        caveats=(
            "Extracted offline from NJ Division of Elections PDFs: P.L. 2023 c. 131 final "
            "county periodic reports (2024/2026), SVRS registration summaries, official turnout/"
            "rejected reports, and the 2003-2026 Vote by Mail Ballot Chart across all 21 counties.",
            "Upstream forms-nvra/*-qtr.pdf files are blank quarterly agency reporting templates "
            "unless populated counts are present; documented in receipt extra_meta.",
        ),
        description=(
            "New Jersey 21-county P.L. 2023 c. 131 periodic ballot reports, SVRS party "
            "registration, official turnout/rejections, and 2003-2026 historical VBM series."
        ),
        physical_name="nj_periodic_nvra_county.parquet",
        tags=("pdf_extract", "nj", "periodic_reports", "svrs", "vbm"),
    ),
    "nm_vr_audits_county": DatasetSpec(
        dataset_id="pdf_nm_vr_audits_county",
        table_name="nm_vr_audits_county",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "record_type", "election_or_period", "county_fips_2022"),
        relationships=(_GEO_BRIDGE_REL,),
        caveats=(
            "Extracted offline from NM SOS RealFile prod AWS JSON API (Jan-Nov 2026 monthly "
            "33-county VR PDFs and post-election voting system check audit PDFs).",
            "Post-election audits sample random precincts per statutory formula; county coverage "
            "reflects selected audit sample and is logged explicitly in receipt metadata.",
        ),
        description=(
            "New Mexico 33-county monthly 2026 voter registration snapshots and post-election "
            "hand-count vs. machine-tabulator voting system check audit summaries."
        ),
        physical_name="nm_vr_audits_county.parquet",
        tags=("pdf_extract", "nm", "voter_registration", "audits"),
    ),
    "md_dropbox_locations": DatasetSpec(
        dataset_id="pdf_md_dropbox_locations",
        table_name="md_dropbox_locations",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("Year", "election_type", "county_fips_2022", "dropbox_index"),
        relationships=(_GEO_BRIDGE_REL,),
        concept_tags={"facility_name": "polling-place-site"},
        caveats=(
            "Extracted offline from Maryland SBE 2026_General_Drop_Box_Locations.pdf across all "
            "24 LEAs (23 counties including Baltimore County 24005 + Baltimore City 24510).",
            "Public ballot drop-box locations only (zero voter PII).",
        ),
        description=(
            "Maryland 2026 General Election statewide ballot drop-box facility locations across "
            "all 24 local election authorities."
        ),
        physical_name="md_dropbox_locations.parquet",
        tags=("pdf_extract", "md", "drop_boxes", "mart4"),
    ),
    "al_race_turnout_county": DatasetSpec(
        dataset_id="pdf_al_race_turnout_county",
        table_name="al_race_turnout_county",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=(
            "Year",
            "election_type",
            "report_type",
            "election_date",
            "geo_level",
            "jurisdiction_name",
        ),
        relationships=(_GEO_BRIDGE_REL,),
        caveats=(
            "Extracted offline from AL SOS 2020 & 2024 General Election Participation by Race "
            "PDFs (handling dynamic W/U column order swap between 2020 and 2024), 67-county "
            "Official Total Ballots Cast PDFs, and Comprehensive Voter Turnout 1986-2026.pdf.",
            "Comprehensive 1986-2026 rows have geo_level='statewide' and null county_fips_2022.",
        ),
        description=(
            "Alabama 67-county race-stratified turnout (2020G/2024G), county official ballots "
            "cast, and 1986-2026 statewide comprehensive turnout history."
        ),
        physical_name="al_race_turnout_county.parquet",
        tags=("pdf_extract", "al", "race_turnout", "mart7"),
    ),
    "tn_sixmonth_reg_purge": DatasetSpec(
        dataset_id="pdf_tn_sixmonth_reg_purge",
        table_name="tn_sixmonth_reg_purge",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "period_month", "county_fips_2022"),
        relationships=(_GEO_BRIDGE_REL,),
        caveats=(
            "Extracted offline from TN SOS semi-annual 95-county registration/purge PDFs "
            "(1997-June 2026) hosted on zero-WAF S3 archives.",
            "Historical 1997-early 2000s reports publish 1-column TOTAL REGISTRATIONS only; "
            "later reports publish 6-column active/inactive/new/purge breakdowns.",
        ),
        description=(
            "Tennessee 95-county semi-annual voter registration, inactive roll, new registration, "
            "and active/inactive list-maintenance purge summaries (1997-2026)."
        ),
        physical_name="tn_sixmonth_reg_purge.parquet",
        tags=("pdf_extract", "tn", "nvra", "list_maintenance", "purge"),
    ),
}


@dataclass(frozen=True)
class PdfArtifactEntry:
    """Resolved on-disk locations for one pre-extracted Tier C PDF dataset."""

    dataset_key: str
    spec: DatasetSpec
    schema: pa.Schema
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    exists: bool


def pdf_extract_paths(data_dir: Path | None = None) -> CompanionPaths:
    """Resolve Tier C directory layout for offline PDF extraction artifacts."""
    return paths_for(data_dir, tier=CONNECTOR_TIER, subdir=PDF_EXTRACT_SUBDIR)


def _resolve_external_dir(
    data_dir: Path | None = None,
    *,
    pdf_extract_dir: Path | None = None,
) -> Path:
    if pdf_extract_dir is not None:
        return Path(pdf_extract_dir).resolve()
    return pdf_extract_paths(data_dir).external_dir


def odcs_path_for(parquet_path: Path) -> Path:
    """Return canonical sibling `.odcs.json` contract path for a Parquet artifact."""
    p = Path(parquet_path)
    return p.with_suffix(".odcs.json")


def build_canonical_pdf_contract(dataset_key: str) -> dict[str, Any]:
    """Build the canonical ODCS v3.2.0 DataContract for `dataset_key` from its Arrow schema."""
    if dataset_key not in DATASET_SPECS:
        raise KeyError(
            f"Unknown PDF dataset {dataset_key!r}; expected one of {sorted(DATASET_SPECS)}."
        )
    return build_odcs_contract(DATASET_SCHEMAS[dataset_key], DATASET_SPECS[dataset_key])


def discover_pdf_artifacts(
    data_dir: Path | None = None,
    *,
    pdf_extract_dir: Path | None = None,
) -> dict[str, PdfArtifactEntry]:
    """Discover all 6 canonical Tier C PDF-extracted Parquet artifacts on disk."""
    ext_dir = _resolve_external_dir(data_dir, pdf_extract_dir=pdf_extract_dir)
    entries: dict[str, PdfArtifactEntry] = {}
    for key, spec in DATASET_SPECS.items():
        pq_name = spec.physical_name or f"{spec.table_name}.parquet"
        pq_path = ext_dir / pq_name
        rec_path = receipt_path_for(pq_path)
        odcs_path = odcs_path_for(pq_path)
        entries[key] = PdfArtifactEntry(
            dataset_key=key,
            spec=spec,
            schema=DATASET_SCHEMAS[key],
            parquet_path=pq_path,
            receipt_path=rec_path,
            odcs_path=odcs_path,
            exists=pq_path.is_file() and rec_path.is_file(),
        )
    return entries


def _receipt_field(receipt: Mapping[str, Any], field_name: str) -> Any:
    """Read a required PDF provenance key from top-level receipt or `extra_meta`."""
    if field_name in receipt and receipt[field_name] is not None:
        return receipt[field_name]
    extra = receipt.get("extra_meta")
    if isinstance(extra, Mapping) and field_name in extra:
        return extra[field_name]
    return None


def verify_pdf_receipt_metadata(
    receipt: Mapping[str, Any],
    *,
    parquet_path: Path,
    expected_grain: str | None = None,
) -> dict[str, Any]:
    """Enforce mandatory offline PDF provenance and reconciliation gates in `.sha256.json`."""
    tier = receipt.get("tier")
    if tier != "C":
        raise ValueError(
            f"PDF artifact receipt for {parquet_path} must declare tier='C', got {tier!r}."
        )
    if expected_grain is not None and receipt.get("entity_grain") != expected_grain:
        raise ValueError(
            f"PDF artifact receipt entity_grain mismatch for {parquet_path}: "
            f"expected {expected_grain!r}, got {receipt.get('entity_grain')!r}."
        )

    raw_pdf_sha = _receipt_field(receipt, "raw_pdf_sha256")
    if isinstance(raw_pdf_sha, str):
        has_raw_sha = bool(raw_pdf_sha.strip())
    elif isinstance(raw_pdf_sha, Mapping):
        has_raw_sha = bool(raw_pdf_sha) and all(
            isinstance(v, str) and bool(v.strip()) for v in raw_pdf_sha.values()
        )
    else:
        has_raw_sha = False
    if not has_raw_sha:
        raise ValueError(
            f"PDF artifact receipt for {parquet_path} missing non-empty 'raw_pdf_sha256'."
        )

    extractor_tool = _receipt_field(receipt, "extractor_tool")
    if not isinstance(extractor_tool, str) or not extractor_tool.strip():
        raise ValueError(
            f"PDF artifact receipt for {parquet_path} missing non-empty 'extractor_tool'."
        )

    reconciliation_passed = _receipt_field(receipt, "reconciliation_passed")
    if reconciliation_passed is not True:
        raise ValueError(
            f"PDF artifact receipt for {parquet_path} failed reconciliation gate "
            f"(reconciliation_passed={reconciliation_passed!r})."
        )

    visual_qa_pages = _receipt_field(receipt, "visual_qa_pages")
    if not isinstance(visual_qa_pages, list):
        raise ValueError(f"PDF artifact receipt for {parquet_path} missing 'visual_qa_pages' list.")

    return dict(receipt)


def load_pdf_dataset(
    dataset_key: str,
    *,
    data_dir: Path | None = None,
    pdf_extract_dir: Path | None = None,
    offline: bool = True,
    verify_odcs: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Verify receipt, ODCS Arrow parity, and entity-grain PII guard, then load a PDF Parquet.

    Packaged ``companions.pdf_ingest`` NEVER fetches or parses PDFs over the network; passing
    ``offline=False`` still fails closed when the pre-extracted Tier C Parquet is absent and
    points callers to the offline extractor under ``scripts/pdf_extract/``.
    """
    if dataset_key not in DATASET_SPECS:
        raise KeyError(
            f"Unknown PDF dataset {dataset_key!r}; expected one of {sorted(DATASET_SPECS)}."
        )
    entries = discover_pdf_artifacts(data_dir, pdf_extract_dir=pdf_extract_dir)
    entry = entries[dataset_key]
    script_hint = EXTRACTOR_SCRIPTS[dataset_key]
    mode_note = "Offline mode (--skip-downloads)" if offline else "Tier C pre-extracted mode"

    if not entry.parquet_path.is_file():
        raise FileNotFoundError(
            f"{mode_note}: missing pre-extracted Tier C Parquet {entry.parquet_path}. "
            f"Run offline extractor `{script_hint}` first."
        )
    if not entry.receipt_path.is_file():
        raise FileNotFoundError(
            f"{mode_note}: missing sibling receipt {entry.receipt_path}. "
            f"Re-run offline extractor `{script_hint}` to emit verified provenance."
        )

    receipt = verify_parquet_receipt(entry.parquet_path)
    verify_pdf_receipt_metadata(
        receipt,
        parquet_path=entry.parquet_path,
        expected_grain=entry.spec.entity_grain,
    )

    if verify_odcs:
        canonical_contract = build_canonical_pdf_contract(dataset_key)
        assert_odcs_arrow_parity(entry.parquet_path, canonical_contract)
        if entry.odcs_path.is_file():
            disk_contract = json.loads(entry.odcs_path.read_text(encoding="utf-8"))
            assert_odcs_arrow_parity(entry.parquet_path, disk_contract)

    table = pq.read_table(entry.parquet_path)
    df = table.to_pandas(types_mapper=pd.ArrowDtype)
    assert_entity_grain_pii_clean(
        df,
        entity_grain=entry.spec.entity_grain,
        context=f"{dataset_key} ({entry.parquet_path.name})",
    )
    return df, receipt


def load_all_pdf_datasets(
    *,
    data_dir: Path | None = None,
    pdf_extract_dir: Path | None = None,
    offline: bool = True,
    require_all: bool = True,
    verify_odcs: bool = True,
) -> dict[str, pd.DataFrame]:
    """Load and verify all (or all present) pre-extracted Tier C PDF datasets."""
    entries = discover_pdf_artifacts(data_dir, pdf_extract_dir=pdf_extract_dir)
    loaded: dict[str, pd.DataFrame] = {}
    for key, entry in entries.items():
        if not require_all and not entry.exists:
            logger.info(f"Skipping absent optional Tier C PDF artifact {key}: {entry.parquet_path}")
            continue
        df, _ = load_pdf_dataset(
            key,
            data_dir=data_dir,
            pdf_extract_dir=pdf_extract_dir,
            offline=offline,
            verify_odcs=verify_odcs,
        )
        loaded[key] = df
    return loaded


def verify_all_pdf_artifacts(
    *,
    data_dir: Path | None = None,
    pdf_extract_dir: Path | None = None,
    require_all: bool = True,
) -> dict[str, dict[str, Any]]:
    """Verify every discovered Tier C PDF artifact and return a summary report dict."""
    entries = discover_pdf_artifacts(data_dir, pdf_extract_dir=pdf_extract_dir)
    report: dict[str, dict[str, Any]] = {}
    for key, entry in entries.items():
        if not require_all and not entry.exists:
            report[key] = {"status": "missing", "parquet_path": str(entry.parquet_path)}
            continue
        df, receipt = load_pdf_dataset(
            key,
            data_dir=data_dir,
            pdf_extract_dir=pdf_extract_dir,
            offline=True,
            verify_odcs=True,
        )
        report[key] = {
            "status": "verified",
            "rows": int(len(df)),
            "cols": int(len(df.columns)),
            "entity_grain": entry.spec.entity_grain,
            "reconciliation_passed": bool(_receipt_field(receipt, "reconciliation_passed")),
            "extractor_tool": str(_receipt_field(receipt, "extractor_tool")),
            "visual_qa_pages": list(_receipt_field(receipt, "visual_qa_pages") or []),
            "parquet_sha256": str(receipt.get("parquet_sha256", "")),
        }
    return report


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint to discover and fail-closed verify Tier C PDF-extracted Parquet tables."""
    parser = argparse.ArgumentParser(
        description="Verify and inspect pre-extracted Tier C offline PDF Parquet tables."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--pdf-extract-dir",
        type=Path,
        default=None,
        help="Direct override directory containing extracted Parquet + .sha256.json files.",
    )
    parser.add_argument(
        "--allow-missing",
        action="store_true",
        help="Report missing datasets instead of failing closed.",
    )
    args = parser.parse_args(argv)
    summary = verify_all_pdf_artifacts(
        data_dir=args.data_dir,
        pdf_extract_dir=args.pdf_extract_dir,
        require_all=not args.allow_missing,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
