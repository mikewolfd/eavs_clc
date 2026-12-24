"""Offline unit tests for 8-dep `companions.pdf_ingest` and all 6 `scripts/pdf_extract` parsers."""

from __future__ import annotations

import ast
import json
from pathlib import Path
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    receipt_path_for,
)
from companions.odcs import assert_odcs_arrow_parity
from companions.pdf_ingest import (
    DATASET_SCHEMAS,
    DATASET_SPECS,
    EXTRACTOR_SCRIPTS,
    build_canonical_pdf_contract,
    discover_pdf_artifacts,
    load_all_pdf_datasets,
    load_pdf_dataset,
    odcs_path_for,
    verify_all_pdf_artifacts,
)
from scripts.pdf_extract.al_race_turnout import (
    parse_al_comprehensive_turnout_text,
    parse_al_county_ballots_cast_text,
    parse_al_participation_by_race_text,
)
from scripts.pdf_extract.common_pdf import (
    AL_COUNTY_FIPS,
    FL_COUNTY_FIPS,
    MD_LEA_FIPS,
    NJ_COUNTY_FIPS,
    NM_COUNTY_FIPS,
    STATE_EXPECTED_FIPS,
    TN_COUNTY_FIPS,
    NumericReconciliationCheck,
    UniverseCheckResult,
    assert_numeric_reconciliation,
    assert_universe_completeness,
    emit_pdf_extract_artifact,
    resolve_state_county_fips,
)
from scripts.pdf_extract.fl_ev_dropbox import parse_fl_county_ev_text
from scripts.pdf_extract.md_dropbox import parse_md_dropbox_text
from scripts.pdf_extract.nj_periodic_nvra import (
    parse_nj_nvra_text,
    parse_nj_official_turnout_text,
    parse_nj_periodic_report_text,
    parse_nj_svrs_county_text,
    parse_nj_vbm_chart_text,
)
from scripts.pdf_extract.nm_realfile_vr_audits import (
    parse_nm_audit_text,
    parse_nm_statewide_vr_text,
)
from scripts.pdf_extract.tn_sixmonth import parse_tn_sixmonth_text

PROJ_ROOT = Path(__file__).resolve().parents[1]

_ALLOWED_RUNTIME_DEPS: frozenset[str] = frozenset(
    {
        "httpx",
        "loguru",
        "numpy",
        "pandas",
        "pandera",
        "pyarrow",
        "python_calamine",
        "yaml",
        "eavs",
        "usda_ers",
        "medsl",
        "verified_voting",
        "census_context",
        "companions",
    }
)
_FORBIDDEN_PDF_MODULES: frozenset[str] = frozenset(
    {
        "camelot",
        "docling",
        "fitz",
        "pdfminer",
        "pdfplumber",
        "pymupdf",
        "pypdf",
        "pypdf2",
        "pypdfium2",
        "tabula",
    }
)


def _sample_row_for_dataset(dataset_key: str) -> pd.DataFrame:
    if dataset_key == "fl_ev_dropbox_locations":
        return pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "election_type": "general",
                    "State_Abbr": "FL",
                    "county_fips_2022": "12001",
                    "county_code": "ALA",
                    "jurisdiction_name": "Alachua",
                    "location_index": 1,
                    "site_type": "early_voting",
                    "facility_name": "EV1 - SOE Office",
                    "location_type": "Supervisor of Elections Office",
                    "facility_street_address": "515 North Main Street",
                    "facility_city": "Gainesville",
                    "facility_state": "FL",
                    "facility_zip": "32601",
                    "facility_address": "515 North Main Street, Gainesville, Florida 32601",
                    "time_zone": "Eastern",
                    "has_drop_box": True,
                    "days_available": 14,
                    "first_date": "2026-10-19",
                    "last_date": "2026-11-01",
                    "typical_hours": "9:00 AM - 6:00 PM",
                    "total_operating_hours": 126.0,
                    "source_pdf_member": "ALA - EV - 2026 GE.pdf",
                    "source_url": "https://dos.fl.gov/media/sample.zip",
                }
            ]
        )
    if dataset_key == "nj_periodic_nvra_county":
        return pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "election_type": "general",
                    "report_type": "svrs_registration",
                    "report_date": "2026-11-03",
                    "State_Abbr": "NJ",
                    "county_fips_2022": "34013",
                    "jurisdiction_name": "Essex",
                    "registered_voters_total": 578994,
                    "reg_dem": 298974,
                    "reg_rep": 65884,
                    "reg_una": 208798,
                    "reg_other": 5338,
                    "ev_machines_deployed": None,
                    "ev_votes_cast": None,
                    "ed_machines_deployed": None,
                    "ed_votes_cast": None,
                    "vbm_ballots_issued": None,
                    "vbm_received_svrs": None,
                    "vbm_ballots_tallied": None,
                    "vbm_to_be_processed": None,
                    "provisional_eligible_received": None,
                    "provisional_eligible_counted": None,
                    "total_ballots_cast": None,
                    "ballots_rejected": None,
                    "vbm_share_pct": None,
                    "turnout_pct": None,
                    "election_districts": None,
                    "source_pdf_name": "nj_svrs_2026-11-03.pdf",
                    "source_url": "https://www.nj.gov/state/elections/sample.pdf",
                }
            ]
        )
    if dataset_key == "nm_vr_audits_county":
        return pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "record_type": "monthly_vr",
                    "election_or_period": "2026-01-30",
                    "report_date": "2026-01-30",
                    "State_Abbr": "NM",
                    "county_fips_2022": "35001",
                    "jurisdiction_name": "Bernalillo",
                    "reg_dem": 197871,
                    "reg_rep": 121560,
                    "reg_dts": 115462,
                    "reg_other": 8809,
                    "reg_total": 443702,
                    "audit_precincts_checked": None,
                    "audit_contests_checked": None,
                    "audit_hand_votes_total": None,
                    "audit_machine_votes_total": None,
                    "audit_abs_variance_total": None,
                    "audit_net_variance_total": None,
                    "audit_max_error_rate_pct": None,
                    "audit_additional_testing_required": None,
                    "source_file_id": "236e7ee5-94e2-4484-a3ec-5763cce9eb4c",
                    "source_pdf_name": "Statewide 01-30-26.pdf",
                    "source_url": "https://api.realfile.rtsclients.com/PublicFiles/sample.pdf",
                }
            ]
        )
    if dataset_key == "md_dropbox_locations":
        return pd.DataFrame(
            [
                {
                    "Year": 2026,
                    "election_type": "general",
                    "State_Abbr": "MD",
                    "county_fips_2022": "24510",
                    "jurisdiction_name": "Baltimore City",
                    "site_type": "drop_box",
                    "dropbox_index": 1,
                    "facility_name": "Baltimore City Board of Elections",
                    "facility_street_address": "417 E. Fayette Street",
                    "facility_city": "Baltimore",
                    "facility_state": "MD",
                    "facility_zip": "21202",
                    "facility_address": "417 E. Fayette Street, Baltimore, MD 21202",
                    "updated_date": "2026-08-26",
                    "source_url": "https://elections.maryland.gov/elections/2026/sample.pdf",
                }
            ]
        )
    if dataset_key == "al_race_turnout_county":
        return pd.DataFrame(
            [
                {
                    "Year": 2024,
                    "election_type": "general",
                    "report_type": "participation_by_race",
                    "election_date": "2024-11-05",
                    "geo_level": "county",
                    "State_Abbr": "AL",
                    "county_fips_2022": "01001",
                    "jurisdiction_name": "Autauga",
                    "registered_voters": None,
                    "total_ballots_cast": 28401,
                    "race_asian": 164,
                    "race_american_indian": 46,
                    "race_black": 5114,
                    "race_federal_only": 0,
                    "race_hispanic": 225,
                    "race_korean": 0,
                    "race_other": 205,
                    "race_white": 22571,
                    "race_not_identified": 76,
                    "straight_party_dem": None,
                    "straight_party_rep": None,
                    "absentee_ballots": None,
                    "turnout_pct": None,
                    "absentee_pct": None,
                    "source_pdf_name": "al_2024_race.pdf",
                    "source_url": "https://www.sos.alabama.gov/sites/default/files/sample.pdf",
                }
            ]
        )
    assert dataset_key == "tn_sixmonth_reg_purge"
    return pd.DataFrame(
        [
            {
                "Year": 2026,
                "period_month": 6,
                "report_date": "2026-06-01",
                "State_Abbr": "TN",
                "county_fips_2022": "47001",
                "jurisdiction_name": "Anderson",
                "ending_active": 48718,
                "ending_inactive": 4929,
                "ending_total_registrations": 53647,
                "new_registration": 1411,
                "new_inactive": 0,
                "purge_active": 844,
                "purge_inactive": 196,
                "purge_total": 1040,
                "report_format": "six_month_6col",
                "source_pdf_name": "tn_sixmonth_2026_06.pdf",
                "source_url": "https://sos-prod.tnsosgovfiles.com/sample.pdf",
            }
        ]
    )


def _emit_sample(tmp_path: Path, dataset_key: str) -> tuple[Path, Path, Path]:
    df = _sample_row_for_dataset(dataset_key)
    return emit_pdf_extract_artifact(
        df,
        dataset_key=dataset_key,
        data_dir=tmp_path,
        source_urls=["https://example.gov/sample.pdf"],
        raw_pdf_sha256={"sample.pdf": "a" * 64},
        extractor_tool="pdftotext -layout (poppler)",
        universe_results=[
            UniverseCheckResult(
                label=f"unit_{dataset_key}",
                expected_count=1,
                observed_count=1,
                missing_fips=[],
                unexpected_fips=[],
                allow_documented_gaps=False,
                passed=True,
            )
        ],
        reconciliation_results=[
            {
                "name": "sample_sum_check",
                "computed": 10,
                "reported": 10,
                "diff": 0,
                "tolerance": 0,
                "passed": True,
            }
        ],
        visual_qa_pages=[f"visual_qa/{dataset_key}/sample_p1.png"],
    )


# ---------------------------------------------------------------------------
# 1. Pure 8-Dep Packaged Reader (`companions/pdf_ingest.py`) Tests
# ---------------------------------------------------------------------------


def test_pdf_ingest_ast_strictly_pure_8_deps_zero_pdf_libs() -> None:
    """`companions/pdf_ingest.py` must import ONLY stdlib + 8 pinned deps (ZERO PDF libraries)."""
    pdf_ingest_path = PROJ_ROOT / "companions" / "pdf_ingest.py"
    tree = ast.parse(pdf_ingest_path.read_text(encoding="utf-8"), filename=str(pdf_ingest_path))
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            imports.add(node.module.split(".", 1)[0])

    allowed = set(sys.stdlib_module_names) | _ALLOWED_RUNTIME_DEPS
    assert not (imports - allowed), (
        f"Disallowed imports in pdf_ingest.py: {sorted(imports - allowed)}"
    )
    assert not (imports & _FORBIDDEN_PDF_MODULES), (
        f"Forbidden PDF library imports found: {sorted(imports & _FORBIDDEN_PDF_MODULES)}"
    )
    assert "scripts" not in imports, "Packaged companions/pdf_ingest.py must not import scripts/."


def test_all_6_dataset_specs_roundtrip_receipt_and_odcs_parity(tmp_path: Path) -> None:
    """All 6 canonical PDF DATASET_SPECS pass receipt, PII, and exact ODCS Arrow parity."""
    assert len(DATASET_SPECS) == 6
    assert set(DATASET_SPECS) == set(DATASET_SCHEMAS) == set(EXTRACTOR_SCRIPTS)

    for key in sorted(DATASET_SPECS):
        pq_path, rec_path, odcs_path = _emit_sample(tmp_path, key)
        assert pq_path.is_file() and rec_path.is_file() and odcs_path.is_file()

        df, receipt = load_pdf_dataset(key, data_dir=tmp_path, offline=True, verify_odcs=True)
        assert len(df) == 1
        assert receipt["reconciliation_passed"] is True
        assert receipt["extractor_tool"] == "pdftotext -layout (poppler)"
        assert receipt["raw_pdf_sha256"] == {"sample.pdf": "a" * 64}
        assert receipt["visual_qa_pages"] == [f"visual_qa/{key}/sample_p1.png"]

        contract = build_canonical_pdf_contract(key)
        assert_odcs_arrow_parity(pq_path, contract)
        assert_odcs_arrow_parity(pq_path, json.loads(odcs_path.read_text(encoding="utf-8")))

    loaded_all = load_all_pdf_datasets(data_dir=tmp_path, offline=True, require_all=True)
    assert set(loaded_all) == set(DATASET_SPECS)

    summary = verify_all_pdf_artifacts(data_dir=tmp_path, require_all=True)
    assert all(v["status"] == "verified" and v["reconciliation_passed"] for v in summary.values())


def test_pdf_ingest_tamper_reconciliation_and_schema_drift_rejection(tmp_path: Path) -> None:
    """Fail closed on SHA tamper, reconciliation_passed=False, missing provenance, or ODCS drift."""
    pq_path, rec_path, _ = _emit_sample(tmp_path, "md_dropbox_locations")
    orig_receipt = json.loads(rec_path.read_text(encoding="utf-8"))

    # 1. SHA-256 tamper
    tampered = dict(orig_receipt, parquet_sha256="0" * 64)
    rec_path.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_pdf_dataset("md_dropbox_locations", data_dir=tmp_path, offline=True)

    # 2. reconciliation_passed=False
    bad_recon = dict(orig_receipt, reconciliation_passed=False)
    bad_recon["extra_meta"] = dict(orig_receipt["extra_meta"], reconciliation_passed=False)
    rec_path.write_text(json.dumps(bad_recon), encoding="utf-8")
    with pytest.raises(ValueError, match="failed reconciliation gate"):
        load_pdf_dataset("md_dropbox_locations", data_dir=tmp_path, offline=True)

    # 3. Missing raw_pdf_sha256
    no_raw = dict(orig_receipt)
    no_raw.pop("raw_pdf_sha256", None)
    no_raw["extra_meta"] = {
        k: v for k, v in orig_receipt["extra_meta"].items() if k != "raw_pdf_sha256"
    }
    rec_path.write_text(json.dumps(no_raw), encoding="utf-8")
    with pytest.raises(ValueError, match="raw_pdf_sha256"):
        load_pdf_dataset("md_dropbox_locations", data_dir=tmp_path, offline=True)

    # 4. ODCS Arrow type drift (rewrite Year int64 -> int32 with matching receipt SHA)
    rec_path.write_text(json.dumps(orig_receipt), encoding="utf-8")
    tbl = pq.read_table(pq_path)
    drifted_cols = [
        pa.array(tbl["Year"].to_pylist(), type=pa.int32()) if name == "Year" else tbl[name]
        for name in tbl.column_names
    ]
    drifted_schema = pa.schema(
        [pa.field("Year", pa.int32()) if f.name == "Year" else f for f in tbl.schema]
    )
    pq.write_table(pa.Table.from_arrays(drifted_cols, schema=drifted_schema), pq_path)
    # Refresh receipt SHA to isolate ODCS parity failure
    from eavs.io import file_sha256

    updated_rec = dict(orig_receipt, parquet_sha256=file_sha256(pq_path))
    rec_path.write_text(json.dumps(updated_rec), encoding="utf-8")
    with pytest.raises(ValueError, match="ODCS Arrow schema parity failure"):
        load_pdf_dataset("md_dropbox_locations", data_dir=tmp_path, offline=True, verify_odcs=True)


def test_pdf_ingest_offline_fail_closed_and_pii_grain_separation(tmp_path: Path) -> None:
    """Missing files fail closed offline; public_facility vs voter_aggregate PII guards hold."""
    with pytest.raises(FileNotFoundError, match="scripts/pdf_extract/fl_ev_dropbox.py"):
        load_pdf_dataset("fl_ev_dropbox_locations", data_dir=tmp_path, offline=True)

    with pytest.raises(FileNotFoundError):
        load_all_pdf_datasets(data_dir=tmp_path, offline=True, require_all=True)

    assert load_all_pdf_datasets(data_dir=tmp_path, offline=True, require_all=False) == {}
    discovered = discover_pdf_artifacts(tmp_path)
    assert len(discovered) == 6 and all(not entry.exists for entry in discovered.values())

    # public_facility allows facility_street_address/facility_address, blocks voter_id/first_name
    assert DATASET_SPECS["fl_ev_dropbox_locations"].entity_grain == "public_facility"
    assert DATASET_SPECS["md_dropbox_locations"].entity_grain == "public_facility"
    assert_entity_grain_pii_clean(
        _sample_row_for_dataset("fl_ev_dropbox_locations"),
        entity_grain="public_facility",
    )
    with pytest.raises(ValueError, match="unprefixed PII column"):
        assert_entity_grain_pii_clean(
            pd.DataFrame({"facility_name": ["Site A"], "first_name": ["Alice"]}),
            entity_grain="public_facility",
        )

    # voter_aggregate blocks street_address / email / phone
    for agg_key in (
        "nj_periodic_nvra_county",
        "nm_vr_audits_county",
        "al_race_turnout_county",
        "tn_sixmonth_reg_purge",
    ):
        assert DATASET_SPECS[agg_key].entity_grain == "voter_aggregate"
        assert_entity_grain_pii_clean(
            _sample_row_for_dataset(agg_key),
            entity_grain="voter_aggregate",
        )
    with pytest.raises(ValueError, match="voter_aggregate PII block"):
        assert_entity_grain_pii_clean(
            pd.DataFrame({"county_fips_2022": ["34001"], "street_addr": ["123 Main"]}),
            entity_grain="voter_aggregate",
        )
    with pytest.raises(ValueError, match="voter_aggregate PII block"):
        assert_entity_grain_pii_clean(
            pd.DataFrame({"county_fips_2022": ["34001"], "email": ["voter@example.org"]}),
            entity_grain="voter_aggregate",
        )
    assert odcs_path_for(tmp_path / "x.parquet").name == "x.odcs.json"
    assert receipt_path_for(tmp_path / "x.parquet").name == "x.parquet.sha256.json"


# ---------------------------------------------------------------------------
# 2. Canonical County FIPS & Reconciliation Gate Tests
# ---------------------------------------------------------------------------


def test_canonical_county_universes_and_reconciliation_gates() -> None:
    """Verify exact Census county universe counts and pass/fail behavior of both hard gates."""
    assert len(FL_COUNTY_FIPS) == 67
    assert len(NJ_COUNTY_FIPS) == 21
    assert len(NM_COUNTY_FIPS) == 33
    assert len(MD_LEA_FIPS) == 24
    assert len(AL_COUNTY_FIPS) == 67
    assert len(TN_COUNTY_FIPS) == 95

    assert resolve_state_county_fips("MD", "Baltimore Co.") == ("24005", "Baltimore County")
    assert resolve_state_county_fips("MD", "Baltimore City") == ("24510", "Baltimore City")
    assert resolve_state_county_fips("AL", "ST_CLAIR") == ("01115", "St. Clair")
    assert resolve_state_county_fips("TN", "PUTNUM") == ("47141", "Putnam")
    assert resolve_state_county_fips("NM", "Dona Ana") == ("35013", "Doña Ana")

    # Universe completeness fail closed on missing county
    missing_one = set(STATE_EXPECTED_FIPS["NJ"]) - {"34041"}
    with pytest.raises(ValueError, match="Universe completeness gate FAILED"):
        assert_universe_completeness(missing_one, STATE_EXPECTED_FIPS["NJ"], label="NJ test")

    # Documented gap mode explicitly records missing FIPS without silently dropping
    gap_res = assert_universe_completeness(
        missing_one,
        STATE_EXPECTED_FIPS["NJ"],
        label="NJ sampled",
        allow_documented_gaps=True,
    )
    assert gap_res.missing_fips == ["34041"] and gap_res.observed_count == 20

    # Numeric reconciliation fail closed beyond tolerance
    ok = assert_numeric_reconciliation(
        [NumericReconciliationCheck(name="exact", computed=100, reported=100, tolerance=0)],
        context="unit",
    )
    assert ok[0]["passed"] is True
    with pytest.raises(ValueError, match="Numeric reconciliation gate FAILED"):
        assert_numeric_reconciliation(
            [NumericReconciliationCheck(name="drift", computed=105, reported=100, tolerance=1)],
            context="unit",
        )


# ---------------------------------------------------------------------------
# 3. Synthetic `pdftotext -layout` Parser Tests for All 6 Extractors
# ---------------------------------------------------------------------------


def test_fl_ev_dropbox_parser_multiline_and_hours() -> None:
    """FL parser handles wrapped names/addresses, Drop Box / Intake Station, and daily hours."""
    fixture = "\n".join(
        [
            "                                      Early Voting Locations and Times",
            "                                            2026 General Election",
            "                                                   BROWARD",
            "",
            "                                                    Location 1",
            "                                                                           "
            "          Secure Ballot",
            "   Location Name           Location Type                    Address          "
            "Time Zone  Intake Station",
            "African-American Research                 2650 Sistrunk Boulevard, Fort",
            "                           Public Library                                    "
            "Eastern         Yes",
            "        Library                                     Lauderdale, FL 33311",
            "",
            "   Days of Operation         Month/DD/YYYY      Available   Start Time   End Time",
            "Monday (optional)            October 19, 2026     Yes        7:00 AM      7:00 PM",
            "Tuesday (optional)           October 20, 2026     Yes        7:00 AM      7:00 PM",
            "Wednesday (optional)         October 21, 2026     No",
            "",
            "                                                    Location 2",
            "                                                                           "
            "             Drop",
            "   Location Name           Location Type                    Address          "
            "Time Zone    Box",
            "SOE Main Office            Supervisor of  115 S. Andrews Ave, Fort",
            "                           Elections Office         Lauderdale, FL 33301     "
            "Eastern       No",
            "   Days of Operation         Month/DD/YYYY      Available   Start Time   End Time",
            "Monday (optional)            October 19, 2026     Yes        8:30 AM      5:00 PM",
        ]
    )
    rows, declared = parse_fl_county_ev_text(
        fixture,
        county_code="BRO",
        year=2026,
        election_type="general",
        source_pdf_member="BRO - EV - 2026 GE.pdf",
        source_url="https://dos.fl.gov/sample.zip",
    )
    assert declared == 2 and len(rows) == 2
    r1, r2 = rows
    assert r1["county_fips_2022"] == "12011"
    assert r1["jurisdiction_name"] == "Broward"
    assert "African-American Research" in r1["facility_name"]
    assert "Library" in r1["facility_name"]
    assert r1["location_type"] == "Public Library"
    assert r1["facility_zip"] == "33311"
    assert r1["has_drop_box"] is True
    assert r1["days_available"] == 2
    assert r1["first_date"] == "2026-10-19" and r1["last_date"] == "2026-10-20"
    assert r1["total_operating_hours"] == 24.0

    assert r2["has_drop_box"] is False
    assert r2["days_available"] == 1
    assert r2["total_operating_hours"] == 8.5


def test_nj_periodic_svrs_turnout_vbm_and_nvra_parsers() -> None:
    """NJ parsers handle blank periodic cells, SVRS exact sums, Turnout, VBM chart, and NVRA."""
    periodic_fixture = "\n".join(
        [
            "11/18/26 10:16 AM                        Early Voting                Election Day"
            "                    Vote-by-Mail                       Provisional",
            "                                   Machines  Machines   Votes   Machines  Machines"
            "   Votes   Ballots  Received  Ballots  Ballots to be  Eligible  Eligible",
            "                                   Deployed Not Included Cast   Deployed Not Included"
            " Cast   Issued  into SVRS  Tallied    Processed    Received  Counted",
            "          Hudson County                  82                                      "
            "                                                                     *",
            "           Congressional TOTALS                         38978       507         0"
            "   156796    13019     19895    18833        1062        3729      2932 *",
            "               Municipality TOTALS                      38978       507         0"
            "   156796    13019     19895    18833        1062        3729      2932 *",
        ]
    )
    p_row, p_checks = parse_nj_periodic_report_text(
        periodic_fixture,
        county_name="Hudson",
        year=2026,
        report_date="2026-11-18",
        source_pdf_name="2026-11-18_34017.pdf",
        source_url="https://www.nj.gov/sample.pdf",
    )
    assert p_row["county_fips_2022"] == "34017"
    assert p_row["ev_machines_deployed"] == 82
    assert p_row["ev_votes_cast"] == 38978
    assert p_row["ed_votes_cast"] == 156796
    assert p_row["vbm_ballots_tallied"] == 18833
    assert p_row["provisional_eligible_counted"] == 2932
    assert p_row["total_ballots_cast"] == 38978 + 156796 + 18833 + 2932
    assert_numeric_reconciliation(p_checks, context="nj_periodic_unit")

    # Single summary line without CD children must fail closed (no X == X tautology).
    single_summary_fixture = "\n".join(periodic_fixture.splitlines()[:-1])
    with pytest.raises(ValueError, match="lacks >= 2 independent summary lines"):
        parse_nj_periodic_report_text(
            single_summary_fixture,
            county_name="Hudson",
            year=2026,
            report_date="2026-11-18",
            source_pdf_name="single.pdf",
        )

    # Partial vote components (missing provisional_eligible_counted) keep total_ballots_cast NULL.
    partial_fixture = "\n".join(
        [
            "11/18/26 10:16 AM                        Early Voting                Election Day"
            "                    Vote-by-Mail                       Provisional",
            "                                   Machines  Machines   Votes   Machines  Machines"
            "   Votes   Ballots  Received  Ballots  Ballots to be  Eligible  Eligible",
            "                                   Deployed Not Included Cast   Deployed Not Included"
            " Cast   Issued  into SVRS  Tallied    Processed    Received  Counted",
            "          Hudson County                  82                                      "
            "                                                                     *",
            "           Congressional TOTALS                         38978       507         0"
            "   156796    13019     19895    18833        1062        3729           *",
            "               Municipality TOTALS                      38978       507         0"
            "   156796    13019     19895    18833        1062        3729           *",
        ]
    )
    part_row, part_checks = parse_nj_periodic_report_text(
        partial_fixture,
        county_name="Hudson",
        year=2026,
        report_date="2026-11-18",
    )
    assert part_row["provisional_eligible_counted"] is None
    assert part_row["total_ballots_cast"] is None
    assert_numeric_reconciliation(part_checks, context="nj_periodic_partial")

    # SVRS synthetic full 21-county table
    svrs_lines = [
        "11/3/26  Statewide Voter Registration Summary",
        "COUNTY  UNA  DEM  REP  CNV  CON  GRE  LIB  NAT  RFP  SSP  total",
    ]
    tot = [0] * 11
    for i, cname in enumerate(sorted(NJ_COUNTY_FIPS), start=1):
        vals = [100 * i, 200 * i, 150 * i, 1, 2, 3, 4, 5, 6, 7]
        row_sum = sum(vals)
        vals.append(row_sum)
        for j in range(11):
            tot[j] += vals[j]
        svrs_lines.append(f"  {cname:12s} " + " ".join(str(v) for v in vals))
    svrs_lines.append("  total        " + " ".join(str(v) for v in tot))

    svrs_rows, _, svrs_checks = parse_nj_svrs_county_text(
        "\n".join(svrs_lines),
        year=2026,
        report_date="2026-11-03",
    )
    assert len(svrs_rows) == 21
    assert_universe_completeness(
        [r["county_fips_2022"] for r in svrs_rows],
        STATE_EXPECTED_FIPS["NJ"],
        label="NJ SVRS unit",
    )
    assert_numeric_reconciliation(svrs_checks, context="nj_svrs_unit")

    # Tampered SVRS statewide total fails reconciliation gate
    bad_svrs_lines = svrs_lines[:-1] + [
        "  total        " + " ".join(str(v + (50 if j == 10 else 0)) for j, v in enumerate(tot))
    ]
    _, _, bad_svrs_checks = parse_nj_svrs_county_text(
        "\n".join(bad_svrs_lines),
        year=2026,
        report_date="2026-11-03",
    )
    with pytest.raises(ValueError, match="Numeric reconciliation gate FAILED"):
        assert_numeric_reconciliation(bad_svrs_checks, context="nj_svrs_bad")

    # Official turnout + VBM chart + NVRA template check
    turnout_fixture = """\
COUNTY   Registered   Ballots Cast   Ballots Rejected   Percent   Election Districts
Atlantic     206,628        95,945               352       46%                  145
Bergen       678,327       323,766               475       48%                  563
Total        884,955       419,711               827       47%                  708
"""
    t_rows, _, t_checks = parse_nj_official_turnout_text(
        turnout_fixture,
        year=2026,
        report_date="2026-11-03",
    )
    assert len(t_rows) == 2 and t_rows[0]["ballots_rejected"] == 352
    assert_numeric_reconciliation(t_checks, context="nj_turnout_unit")

    vbm_fixture = """\
                                Vote by Mail Ballots Cast By County
County              2003 Primary Election                2003 General Election
Atlantic*           10,770               0.0%            51,841      2,201   4.2%
Bergen              38,370        942    2.5%           184,545      5,477   3.0%
TOTAL               49,140        942    1.9%           236,386      7,678   3.2%
"""
    vbm_rows, vbm_checks = parse_nj_vbm_chart_text(vbm_fixture)
    assert len(vbm_rows) == 4
    atl_2003p = [
        r for r in vbm_rows if r["county_fips_2022"] == "34001" and r["election_type"] == "primary"
    ][0]
    assert atl_2003p["vbm_ballots_tallied"] is None and atl_2003p["total_ballots_cast"] == 10770
    assert_numeric_reconciliation(vbm_checks, context="nj_vbm_unit")

    nvra_blank = parse_nj_nvra_text("Week Ending\nTotal  0  0  0  0  0  0  0\n")
    assert nvra_blank["is_blank_template"] is True
    nvra_pop = parse_nj_nvra_text("Week Ending\nTotal  12  5  1  0  18  4  3\n")
    assert nvra_pop["is_blank_template"] is False and nvra_pop["total_sum"] == 43


def test_nm_vr_33_counties_and_audit_parsers() -> None:
    """NM VR parser verifies 33/33 counties & exact sums; Audit parser checks hand-machine==diff."""
    vr_lines = [
        "New Mexico Voter Registration Statistics",
        "Statewide by County",
        "As of January 30, 2026",
        "COUNTY  DEMOCRATIC  REPUBLICAN  NO PARTY  OTHER  TOTAL",
    ]
    t_dem = t_rep = t_dts = t_oth = t_tot = 0
    for i, cname in enumerate(sorted(NM_COUNTY_FIPS), start=1):
        d, r, n, o = 1000 * i, 800 * i, 500 * i, 50 * i
        s = d + r + n + o
        t_dem += d
        t_rep += r
        t_dts += n
        t_oth += o
        t_tot += s
        disp = "Dona Ana" if cname == "Doña Ana" else cname
        vr_lines.append(f"{disp:12s} {d:,} 42.6 % {r:,} 34.0 % {n:,} 21.3 % {o:,} 2.1 % {s:,}")
    vr_lines.append(
        f"TOTAL        {t_dem:,} 42.6 % {t_rep:,} 34.0 % {t_dts:,} 21.3 % {t_oth:,} 2.1 % {t_tot:,}"
    )

    vr_rows, _, vr_checks = parse_nm_statewide_vr_text(
        "\n".join(vr_lines),
        source_file_id="test-guid",
        source_pdf_name="Statewide 01-30-26.pdf",
    )
    assert len(vr_rows) == 33
    assert_universe_completeness(
        [r["county_fips_2022"] for r in vr_rows],
        STATE_EXPECTED_FIPS["NM"],
        label="NM VR 33-county unit",
    )
    assert_numeric_reconciliation(vr_checks, context="nm_vr_unit")

    # Audit fixture (Appendix A + Appendix B)
    audit_fixture = """\
Appendix A
NEW MEXICO SECRETARY OF STATE
Summary of Variances Between Hand Count and Machine Tabulators
Guadalupe:
 US President  001  647  648  4.239%  0.155%  3.815%  No  No
\x0cAppendix B
NEW MEXICO SECRETARY OF STATE
Precinct Results - Hand Count Vs Machine Tape
No.  Precinct  Contest  Hand Count  Machine  Difference
BERNALILLO
1  Precinct 037  United States Representative - DISTRICT 2
                 Candidate A    229  229  0
                 Candidate B     98   98  0
GUADALUPE
2  Precinct 001  President and Vice President
                 Candidate A    350  351  -1
                 Candidate B    297  297  0
\x0cAPPENDIX C
"""
    aud_rows, aud_checks = parse_nm_audit_text(
        audit_fixture,
        year=2024,
        election_slug="2024_general",
        report_date="2024-11-05",
    )
    assert len(aud_rows) == 2
    guad = [r for r in aud_rows if r["county_fips_2022"] == "35019"][0]
    assert guad["audit_hand_votes_total"] == 647
    assert guad["audit_machine_votes_total"] == 648
    assert guad["audit_abs_variance_total"] == 1
    assert guad["audit_net_variance_total"] == -1
    assert guad["audit_max_error_rate_pct"] == 0.155
    assert guad["audit_additional_testing_required"] is False
    # Bernalillo is absent from Appendix A: additional testing flag MUST stay NULL (not False).
    bern = [r for r in aud_rows if r["county_fips_2022"] == "35001"][0]
    assert bern["audit_additional_testing_required"] is None
    assert_numeric_reconciliation(aud_checks, context="nm_audit_unit")

    # The 2023 report has the error rate first and names the pages after each county.
    layout_2023 = """\
Appendix A
Summary of Variances Between Hand Count and Machine Tabulators
Catron (Appendix B, Pages 18-19):
  Reserve Independent
  School Board                 001        192         93   51.563%     9.375%        No          N/A           No
  Water Conservation
  Districts                    001        205        102   50.244%     8.293%        Yes       7.463%         Yes
\x0cAppendix B
Precinct Results - Hand Count Vs Machine Tape
No.  Precinct  Contest  Hand Count  Machine  Difference
CATRON
1  Precinct 001  School Board
                 Candidate A    192  93  99
"""  # noqa: E501
    [catron], _ = parse_nm_audit_text(
        layout_2023, year=2023, election_slug="2023_local", report_date="2023-11-07"
    )
    assert catron["audit_max_error_rate_pct"] == 51.563
    assert catron["audit_additional_testing_required"] is True

    # County absent from Appendix A with hand == 0 MUST emit NULL error rate & flag (not 0.0/False).
    zero_hand_fixture = """\
Appendix A
NEW MEXICO SECRETARY OF STATE
Summary of Variances Between Hand Count and Machine Tabulators
\x0cAppendix B
Precinct Results - Hand Count Vs Machine Tape
No.  Precinct  Contest  Hand Count  Machine  Difference
TAOS
1  Precinct 001  Local Question
                 Yes    0  5  -5
\x0cAPPENDIX C
"""
    zh_rows, zh_checks = parse_nm_audit_text(
        zero_hand_fixture,
        year=2024,
        election_slug="2024_general",
    )
    assert len(zh_rows) == 1
    assert zh_rows[0]["audit_max_error_rate_pct"] is None
    assert zh_rows[0]["audit_additional_testing_required"] is None
    assert_numeric_reconciliation(zh_checks, context="nm_audit_zero_hand")

    # Corrupted audit difference fails reconciliation gate
    bad_audit = audit_fixture.replace("350  351  -1", "350  351  -9")
    _, bad_aud_checks = parse_nm_audit_text(bad_audit, year=2024, election_slug="2024_general")
    with pytest.raises(ValueError, match="Numeric reconciliation gate FAILED"):
        assert_numeric_reconciliation(bad_aud_checks, context="nm_audit_bad")


def test_md_dropbox_24_leas_including_baltimore_city_24510() -> None:
    """MD parser resolves all 24 LEAs incl. Baltimore Co. (24005) vs Baltimore City (24510)."""
    lines = [
        "2026 General Election Drop Box Locations",
        "2026 GENERAL ELECTION DROP BOXES (updated 8/26/2026)",
        "COUNTY           DROP BOX NAME                      DROP BOX ADDRESS",
    ]
    for cname in sorted(MD_LEA_FIPS):
        disp = "Baltimore Co." if cname == "Baltimore County" else cname
        lines.append(f"{disp:16s} {cname} Library                 100 Main St, Annapolis, MD 21401")
    # Add wrapped continuation line on last row
    lines.append("                 Annex Building                     Suite 200")

    rows, raw_count = parse_md_dropbox_text("\n".join(lines))
    assert len(rows) == 24 and raw_count == 24
    fips_set = {r["county_fips_2022"] for r in rows}
    assert "24005" in fips_set and "24510" in fips_set
    assert rows[0]["updated_date"] == "2026-08-26"
    assert "Annex Building" in rows[-1]["facility_name"]
    assert_universe_completeness(fips_set, STATE_EXPECTED_FIPS["MD"], label="MD 24-LEA unit")


def test_al_race_column_swap_2020_vs_2024_and_turnout_parsers() -> None:
    """AL parser dynamically handles 2020 (U W) vs 2024 (W U) column swap and 67-county totals."""

    def _build_al_race(order_wu: bool) -> str:
        hdr_codes = "A  AI  B  F  H  K  O  W  U" if order_wu else "A  AI  B  F  H  K  O  U  W"
        lines = ["General Election Participation by Race", f"   {hdr_codes}"]
        totals = [0] * 10
        for i, cname in enumerate(sorted(AL_COUNTY_FIPS), start=1):
            w_val, u_val = 1000 * i, 10 * i
            base = [5 * i, 2 * i, 300 * i, 0, 15 * i, 1, 20 * i]
            tail = [w_val, u_val] if order_wu else [u_val, w_val]
            races = base + tail
            tot = sum(races)
            row_nums = [tot, *races]
            for j in range(10):
                totals[j] += row_nums[j]
            disp = "ST_CLAIR" if cname == "St. Clair" else cname.upper()
            lines.append(f"{disp:14s} " + " ".join(f"{v:,}" for v in row_nums))
        lines.append("Totals         " + " ".join(f"{v:,}" for v in totals))
        return "\n".join(lines)

    rows_2020, _, checks_2020 = parse_al_participation_by_race_text(
        _build_al_race(order_wu=False),
        year=2020,
        source_pdf_name="al_2020.pdf",
    )
    rows_2024, _, checks_2024 = parse_al_participation_by_race_text(
        _build_al_race(order_wu=True),
        year=2024,
        source_pdf_name="al_2024.pdf",
    )
    assert len(rows_2020) == 67 and len(rows_2024) == 67
    assert_universe_completeness(
        [r["county_fips_2022"] for r in rows_2024],
        STATE_EXPECTED_FIPS["AL"],
        label="AL 67-county unit",
    )
    assert_numeric_reconciliation(checks_2020, context="al_2020_unit")
    assert_numeric_reconciliation(checks_2024, context="al_2024_unit")

    # Verify White (1000*1=1000) and Not Identified (10*1=10) are NOT swapped in either year!
    aut_20 = [r for r in rows_2020 if r["county_fips_2022"] == "01001"][0]
    aut_24 = [r for r in rows_2024 if r["county_fips_2022"] == "01001"][0]
    assert aut_20["race_white"] == 1000 and aut_20["race_not_identified"] == 10
    assert aut_24["race_white"] == 1000 and aut_24["race_not_identified"] == 10

    # Official ballots cast + Comprehensive turnout
    ballots_fixture = """\
County      Registered   Total Ballots  Dem   Rep  Absentee  Turnout%  Abs%
Autauga        46,291          28,388  4,960 13,269   1,670    61.33%  5.88%
Baldwin       207,643         122,542 14,334 69,308   7,771    59.02%  6.34%
Total         253,934         150,930 19,294 82,577   9,441    59.44%  6.26%
"""
    b_rows, _, b_checks = parse_al_county_ballots_cast_text(ballots_fixture, year=2024)
    assert len(b_rows) == 2
    assert_numeric_reconciliation(b_checks, context="al_ballots_unit")

    comp_fixture = """\
General Election, November 1986
   2,362,361   1,233,366 (52% turnout)
General Election - November 3, 2026
3,854,588  Total Ballots Cast  1,694,318 (43.96 % turnout)
"""
    comp_rows = parse_al_comprehensive_turnout_text(comp_fixture)
    assert len(comp_rows) == 2
    assert comp_rows[0]["Year"] == 1986 and comp_rows[0]["total_ballots_cast"] == 1233366
    assert comp_rows[1]["Year"] == 2026 and comp_rows[1]["total_ballots_cast"] == 1694318


def test_tn_sixmonth_95_counties_modern_and_legacy_1997() -> None:
    """TN parser handles both 6-col (2-line Grand Total) and 1997 1-col (PUTNUM typo) formats."""
    lines_6 = [
        "June 1, 2026 Six Month Summary Report",
        "COUNT  ENDING ACTIVE  ENDING INACTIVE  NEW REGISTRATION  "
        "NEW INACTIVE  PURGE ACTIVE  PURGE INACTIVE",
    ]
    t6 = [0] * 6
    for i, cname in enumerate(sorted(TN_COUNTY_FIPS), start=1):
        vals = [1000 * i, 100 * i, 50 * i, 10 * i, 20 * i, 5 * i]
        for j in range(6):
            t6[j] += vals[j]
        lines_6.append(f"{cname.upper():14s} " + " ".join(f"{v:,}" for v in vals))
    lines_6.append("   Grand Total:")
    lines_6.append("                  " + " ".join(f"{v:,}" for v in t6))

    rows6, _, checks6 = parse_tn_sixmonth_text("\n".join(lines_6), year=2026, period_month=6)
    assert len(rows6) == 95
    assert_universe_completeness(
        [r["county_fips_2022"] for r in rows6],
        STATE_EXPECTED_FIPS["TN"],
        label="TN 95-county 6-col unit",
    )
    assert_numeric_reconciliation(checks6, context="tn_6col_unit")

    # Legacy 1997 1-column format with documented upstream typo PUTNUM
    lines_1 = ["June 1, 1997 Total Voter Registration Report", "COUNTY   TOTAL REGISTRATIONS"]
    t1 = 0
    for i, cname in enumerate(sorted(TN_COUNTY_FIPS), start=1):
        val = 500 * i
        t1 += val
        disp = "PUTNUM" if cname == "Putnam" else cname.upper()
        lines_1.append(f"{disp:14s} {val:,}")
    lines_1.append(f"GRAND TOTAL:   {t1:,}")

    rows1, _, checks1 = parse_tn_sixmonth_text("\n".join(lines_1), year=1997, period_month=6)
    assert len(rows1) == 95
    assert_universe_completeness(
        [r["county_fips_2022"] for r in rows1],
        STATE_EXPECTED_FIPS["TN"],
        label="TN 95-county 1997 1-col unit",
    )
    assert_numeric_reconciliation(checks1, context="tn_1col_unit")
    putnam = [r for r in rows1 if r["county_fips_2022"] == "47141"][0]
    assert putnam["jurisdiction_name"] == "Putnam"


def test_live_pdf_edge_case_regressions() -> None:
    """Regression coverage for real upstream PDF quirks observed during live extraction."""
    # 1. FL single-site PDF without 'Location 1', 'Ocotber' typo, and tight '10:00AM' time
    fl_bak = "\n".join(
        [
            "                     Early Voting Locations and Times",
            "                           2026 General Election",
            "                                 [BAKER]",
            "   Location Name       Location Type         Address                 Time Zone  Box",
            "     Main Office       Supervisor of         32 N. 5th St, Macclenny, FL 32063  "
            "Eastern  Yes",
            "   Days of Operation   Month/DD/YYYY         Available  Start Time  End Time",
            "Monday (optional)      Ocotber 19, 2026        Yes       10:00AM     6:00PM",
        ]
    )
    fl_rows, fl_decl = parse_fl_county_ev_text(
        fl_bak,
        county_code="BAK",
        year=2026,
        election_type="general",
        source_pdf_member="BAK - EV.pdf",
        source_url="https://dos.fl.gov/sample.zip",
    )
    assert fl_decl == 1 and len(fl_rows) == 1
    assert fl_rows[0]["first_date"] == "2026-10-19"
    assert fl_rows[0]["total_operating_hours"] == 8.0

    # 2. MD 1-space separation for wide LEA names (Baltimore City, Prince George's, Queen Anne's)
    md_tight = "\n".join(
        [
            "2026 General Election Drop Box Locations",
            "2026 GENERAL ELECTION DROP BOXES (updated 8/26/2026)",
            "COUNTY          DROP BOX NAME                       DROP BOX ADDRESS",
            "Baltimore City Academy for College            1300 W 36th St, Baltimore, MD 21211",
            "Prince George's Baden Community Center        13601 Baden Rd, Brandywine, MD 20613",
            "Queen Anne's GO MART                          741 Main St, Grasonville, MD 21638",
        ]
    )
    md_rows, md_cnt = parse_md_dropbox_text(md_tight)
    assert md_cnt == 3 and {r["county_fips_2022"] for r in md_rows} == {"24510", "24033", "24035"}

    # 3. AL page-2 narrower font with blank F cell (Randolph) + upstream 'Tucsaloosa' typo
    al_p2 = "\n".join(
        [
            "2024 General Election Participation by Race",
            "                   A          AI       B            F         H"
            "      K      O      W     U",
            "AUTAUGA          28,401       164      46   5,114   0        225"
            "     0     205  22,571   76",
            "\x0cPIKE          13,262    52    34   4,211   0     59   0    68    8,800    38",
            "RANDOLPH      11,145    24    14   1,382         42   0    42    9,616    25",
            "Totals        52,808   240    94  10,707   0    326   0   315   40,987   139",
        ]
    )
    al_rows, _, al_checks = parse_al_participation_by_race_text(
        al_p2,
        year=2024,
        source_pdf_name="al_2024_p2.pdf",
    )
    randolph = [r for r in al_rows if r["county_fips_2022"] == "01111"][0]
    assert randolph["race_federal_only"] == 0
    assert randolph["race_hispanic"] == 42
    assert randolph["race_white"] == 9616
    assert randolph["race_not_identified"] == 25
    assert_numeric_reconciliation(al_checks, context="al_randolph_p2")
    assert resolve_state_county_fips("AL", "Tucsaloosa") == ("01125", "Tuscaloosa")

    # 4. NJ Union UOCAVA CD-children-sum == Congressional TOTALS + SVRS 'Grand Total'
    nj_union = "\n".join(
        [
            "11/14/26 1:35 PM   Early Voting        Election Day          Vote-by-Mail"
            "               Provisional",
            "               Machines Machines Votes Machines Machines Votes Ballots Received"
            " Ballots Processed Eligible Eligible",
            "               Deployed Included Cast  Deployed Included Cast  Issued  into SVRS"
            " Tallied Processed Received Counted",
            " Union County                                                                   *",
            " Congressional District 7        22734     181          44155   24689    18879"
            "   18714            1378     1375",
            " Congressional District 8        20264     256          59630   21163    13916"
            "   13745            1734     1732",
            " Congressional TOTALS            42998     437        0 103785  45852    32795"
            "   32459        0   3112     3107 *",
            " Municipality TOTALS  45         42998     437        0 103785  45852    32794"
            "   32044        0   3112     3107 *",
        ]
    )
    u_row, u_checks = parse_nj_periodic_report_text(
        nj_union,
        county_name="Union",
        year=2026,
        report_date="2026-11-18",
    )
    assert u_row["vbm_ballots_tallied"] == 32459
    assert_numeric_reconciliation(u_checks, context="nj_union_uocava")

    # 5. TN 9-char Crystal Reports truncations
    assert resolve_state_county_fips("TN", "MONTGOMER") == ("47125", "Montgomery")
    assert resolve_state_county_fips("TN", "CUMBERLAN") == ("47035", "Cumberland")
    assert resolve_state_county_fips("TN", "RUTHERFOR") == ("47149", "Rutherford")
