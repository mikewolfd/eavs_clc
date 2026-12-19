"""Unit tests for SpicyGov DDK concept alignment, external_ddk_links.json, and Arrow parity."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.benchmarks import turnout_fec
from companions.crosswalks import cd_sld_manski
from companions.federal import fedreg
from companions.governance import voteview
from companions.litigation import courtlistener
from companions.mart import (
    MART_1_SCHEMA,
    MART_2_SCHEMA,
    MART_3_SCHEMA,
    MART_4_SCHEMA,
    MART_5_SCHEMA,
    MART_6_SCHEMA,
    MART_7_SCHEMA,
    MART_8_SCHEMA,
)
from companions.odcs import (
    CONCEPT_REGISTRY,
    DDK_ARROW_EXACT_PROFILE,
    ODCS_API_VERSION,
    DatasetSpec,
    assert_catalog_odcs_parity,
    assert_odcs_arrow_parity,
    build_external_ddk_links,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
    emit_catalog_odcs_contracts,
    emit_external_ddk_links,
    infer_default_concept_tags,
    verify_catalog_odcs_parity,
    verify_catalog_structural_invariants,
    verify_concept_type_consistency,
    verify_parquet_structural_invariants,
)
from companions.state_admin import sentinel_churn_ingest, voter_panel_agg_ingest
from eavs.io import write_parquet_atomic


def test_spicygov_ddk_concept_alignment_and_inference() -> None:
    """Shared SpicyGov/DDK cross-catalog join columns infer exact canonical concept URNs."""
    columns = [
        "congress_bill_id",
        "bioguide_id",
        "fec_candidate_id",
        "fec_committee_id",
        "courtlistener_court_id",
        "ocd_division_id",
        "cd120_geoid",
        "weight_basis",
    ]
    inferred = infer_default_concept_tags(columns)
    assert inferred == {
        "congress_bill_id": "bill-id",
        "bioguide_id": "bioguide-id",
        "fec_candidate_id": "fec-candidate-id",
        "fec_committee_id": "fec-committee-id",
        "courtlistener_court_id": "courtlistener-court-id",
        "ocd_division_id": "ocd-division-id",
        "cd120_geoid": "cd-120",
        "weight_basis": "weight-basis",
    }

    expected_urns = {
        "bill-id": "urn:ddk:legislative:concept:bill-id",
        "bioguide-id": "urn:ddk:legislative:concept:bioguide-id",
        "fec-candidate-id": "urn:ddk:fec:concept:candidate-id",
        "fec-committee-id": "urn:ddk:fec:concept:committee-id",
        "courtlistener-court-id": "urn:ddk:judicial:concept:courtlistener-court-id",
        "ocd-division-id": "urn:ddk:civic:concept:ocd-division-id",
        "cd-120": "urn:ddk:eavs:concept:cd-120",
        "weight-basis": "urn:ddk:eavs:concept:weight-basis",
    }
    for key, urn in expected_urns.items():
        assert key in CONCEPT_REGISTRY
        assert CONCEPT_REGISTRY[key].urn == urn
    assert CONCEPT_REGISTRY["weight-basis"].kind == "attribute"
    assert CONCEPT_REGISTRY["fec-committee-id"].kind == "identifier"
    assert CONCEPT_REGISTRY["cd-120"].kind == "identifier"
    assert CONCEPT_REGISTRY["ocd-division-id"].kind == "identifier"

    # BLOCKER-1: All 4 new ConceptDefs pin canonical string/Utf8 types and declarative patterns.
    for key in ("cd-120", "ocd-division-id", "fec-committee-id", "weight-basis"):
        cdef = CONCEPT_REGISTRY[key]
        assert cdef.logical_type == "string"
        assert cdef.physical_type == "Utf8"
    assert CONCEPT_REGISTRY["cd-120"].pattern == r"^\d{2}(\d{2}|ZZ)$"
    assert CONCEPT_REGISTRY["fec-committee-id"].pattern == r"^C[0-9]{8}$"
    assert CONCEPT_REGISTRY["ocd-division-id"].pattern is not None


def test_odcs_arrow_parity_with_new_cross_catalog_concepts(tmp_path: Path) -> None:
    """ODCS contracts carrying all aligned cross-catalog columns pass exact Arrow parity."""
    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("congress_bill_id", pa.string(), nullable=True),
            pa.field("bioguide_id", pa.string(), nullable=True),
            pa.field("fec_candidate_id", pa.string(), nullable=True),
            pa.field("fec_committee_id", pa.string(), nullable=True),
            pa.field("courtlistener_court_id", pa.string(), nullable=True),
            pa.field("ocd_division_id", pa.string(), nullable=True),
            pa.field("cd120_geoid", pa.string(), nullable=True),
            pa.field("weight_basis", pa.string(), nullable=True),
        ]
    )
    spec = DatasetSpec(
        dataset_id="federated_civic_spine",
        table_name="federated_civic_spine",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
    )
    contract = build_odcs_contract(schema, spec)
    assert_odcs_arrow_parity(schema, contract)

    props = {p["name"]: p for p in contract["schema"][0]["properties"]}

    def _concept_urn(col: str) -> str:
        for cp in props[col]["customProperties"]:
            if cp["vendor"] == "ddk" and cp["property"] == "concept":
                return str(cp["value"])
        raise AssertionError(f"Missing ddk concept on {col}")

    assert _concept_urn("fec_committee_id") == "urn:ddk:fec:concept:committee-id"
    assert (
        _concept_urn("courtlistener_court_id") == "urn:ddk:judicial:concept:courtlistener-court-id"
    )
    assert _concept_urn("ocd_division_id") == "urn:ddk:civic:concept:ocd-division-id"
    assert _concept_urn("cd120_geoid") == "urn:ddk:eavs:concept:cd-120"
    assert _concept_urn("weight_basis") == "urn:ddk:eavs:concept:weight-basis"

    pq_path = tmp_path / "federated_civic_spine.parquet"
    empty_tbl = pa.Table.from_arrays([pa.array([], type=f.type) for f in schema], schema=schema)
    pq.write_table(empty_tbl, pq_path)
    pq_contract = build_odcs_contract_from_parquet(pq_path, spec)
    assert_odcs_arrow_parity(pq_path, pq_contract)


def test_emit_external_ddk_links_standalone_and_in_catalog(tmp_path: Path) -> None:
    """external_ddk_links.json emits standalone and alongside manifest.json with zero host paths."""
    direct_path = emit_external_ddk_links(tmp_path / "external_ddk_links.json")
    assert direct_path.is_file()
    if os.name == "posix":
        assert (os.stat(direct_path).st_mode & 0o444) == 0o444

    raw_text = direct_path.read_text(encoding="utf-8")
    assert Path.home().as_posix() not in raw_text
    assert "\u2014" not in raw_text
    assert "\u2013" not in raw_text

    payload = json.loads(raw_text)
    assert payload == build_external_ddk_links()
    assert payload["apiVersion"] == ODCS_API_VERSION
    assert payload["mappingProfile"] == DDK_ARROW_EXACT_PROFILE
    assert "09110-09190" in payload["bitemporal_guardrail"]

    by_id = {c["catalog_id"]: c for c in payload["external_catalogs"]}
    assert set(by_id.keys()) == {
        "spicygov_fec",
        "spicygov_courtlistener",
        "spicygov_govinfo_congressional_tech",
        "civictechdc_voter_snapshots",
    }
    assert by_id["spicygov_fec"]["table_count"] == 65
    assert by_id["spicygov_courtlistener"]["table_count"] == 28
    assert by_id["civictechdc_voter_snapshots"]["pii_boundary"] == (
        "aggregate_only_no_individual_voter_pii"
    )

    # MAJOR-4: Every verified_anchor_join_key MUST exist in the real Arrow schema of every
    # declared anchor table, and every companion_detail_join_key MUST exist on its companion table.
    anchor_schemas: dict[str, set[str]] = {
        "eavs_geo_bridge": {
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "county_fips_2020",
            "county_fips_2022",
            "canonical_geo_id",
        },
        "mart_1_turnout_residual_votes": set(MART_1_SCHEMA.names),
        "mart_2_mail_rejection_lost_votes": set(MART_2_SCHEMA.names),
        "mart_3_list_maintenance_policy": set(MART_3_SCHEMA.names),
        "mart_4_polling_access_voter_exp": set(MART_4_SCHEMA.names),
        "mart_5_tech_audits_certification": set(MART_5_SCHEMA.names),
        "mart_6_governance_finance_shocks": set(MART_6_SCHEMA.names),
        "mart_7_equity_disability_tribal_litigation": set(MART_7_SCHEMA.names),
        "mart_8_cd_rollups_cvr_forensics": set(MART_8_SCHEMA.names),
    }
    companion_schemas: dict[str, set[str]] = {
        "fec_congress_2022_candidates": set(turnout_fec.FEC_CONGRESS_2022_CANDIDATES_SCHEMA.names),
        "courtlistener_opinions": {name for name, _ in courtlistener._OPINION_SCHEMA},
        "courtlistener_court_state_year": {
            name for name, _ in courtlistener._COURT_STATE_YEAR_SCHEMA
        },
        "voteview_members": set(voteview.MEMBERS_SCHEMA.names),
        "fedreg_documents": {name for name, _ in fedreg._FEDREG_SCHEMA},
        "rel2020_cd119_ct_town_bridge": set(cd_sld_manski.CT_CD119_TOWN_BRIDGE_SCHEMA.names),
        "county_status_transitions": {
            name for name, _ in voter_panel_agg_ingest.COUNTY_STATUS_TRANSITIONS_SCHEMA
        },
        "sentinel_voter_churn_k11": {
            name for name, _ in sentinel_churn_ingest.SENTINEL_VOTER_CHURN_K11_SCHEMA
        },
        "sentinel_churn_anomaly_scores": {
            name for name, _ in sentinel_churn_ingest.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA
        },
    }
    assert len(payload["shared_concepts"]) == 24

    for cat in payload["external_catalogs"]:
        assert "verified_anchor_join_keys" in cat
        assert "companion_detail_join_keys" in cat
        assert "join_keys" not in cat
        for jk in cat["verified_anchor_join_keys"]:
            cdef = CONCEPT_REGISTRY[jk["concept_key"]]
            assert jk["concept_urn"] == cdef.urn
            assert jk["concept_kind"] == cdef.kind
            target_tables = jk.get("anchor_tables", cat["eavs_anchor_tables"])
            local_cols = (
                [jk["local_column"]]
                if isinstance(jk["local_column"], str)
                else list(jk["local_column"])
            )
            assert "ocd_division_id" not in local_cols
            assert "cd120_geoid" not in local_cols
            for tbl in target_tables:
                assert tbl in anchor_schemas
                for col in local_cols:
                    assert col in anchor_schemas[tbl], (
                        f"Anchor join column {col!r} missing from {tbl!r}"
                    )
        for cjk in cat["companion_detail_join_keys"]:
            cdef = CONCEPT_REGISTRY[cjk["concept_key"]]
            assert cjk["concept_urn"] == cdef.urn
            assert cjk["concept_kind"] == cdef.kind
            ctbl = cjk["companion_table"]
            assert ctbl in companion_schemas
            assert cjk["local_column"] in companion_schemas[ctbl], (
                f"Companion join column {cjk['local_column']!r} missing from {ctbl!r}"
            )

    # Verify emit_catalog_odcs_contracts emits external_ddk_links.json beside manifest.json.
    data_dir = tmp_path / "data"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "Year": pd.Series([2024], dtype="int64"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "cd120_geoid": pd.Series(["5108"], dtype="string"),
                "weight_basis": pd.Series(["pop_2020_geocorr"], dtype="string"),
            }
        ),
        data_dir / "cleaned" / "sample_cd120.parquet",
    )
    odcs_out = tmp_path / "odcs_out"
    res = emit_catalog_odcs_contracts(data_dir, out_dir=odcs_out)
    assert (odcs_out / "external_ddk_links.json").is_file()
    assert res["external_ddk_links_path"] == (odcs_out / "external_ddk_links.json").resolve()
    assert res["manifest"]["external_ddk_links_rel_path"] == "external_ddk_links.json"
    assert len(res["manifest"]["external_ddk_links_sha256"]) == 64
    assert assert_catalog_odcs_parity(data_dir, odcs_dir=odcs_out)["ok"] is True


def test_python_m_companions_odcs_preserves_registered_dataset_specs(tmp_path: Path) -> None:
    """BLOCKER-2: Running ``python -m companions.odcs`` matches companions.odcs.DatasetSpec."""
    data_dir = tmp_path / "data"
    mart8_path = (
        data_dir
        / "enriched"
        / "companions_local"
        / "marts"
        / "mart_8_cd_rollups_cvr_forensics.parquet"
    )
    mart8_path.parent.mkdir(parents=True, exist_ok=True)
    empty_tbl = pa.Table.from_arrays(
        [pa.array([], type=f.type) for f in MART_8_SCHEMA], schema=MART_8_SCHEMA
    )
    pq.write_table(empty_tbl, mart8_path)

    out_dir = tmp_path / "odcs_cli_out"
    repo_root = Path(__file__).resolve().parents[1]
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.odcs",
            "--data-dir",
            str(data_dir),
            "--out-dir",
            str(out_dir),
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"python -m companions.odcs failed:\n{proc.stdout}\n{proc.stderr}"

    cpath = (
        out_dir
        / "enriched"
        / "companions_local"
        / "marts"
        / "mart_8_cd_rollups_cvr_forensics.odcs.json"
    )
    assert cpath.is_file()
    contract = json.loads(cpath.read_text(encoding="utf-8"))
    assert contract["id"] == "urn:eavs-clc:odcs:mart_8_cd_rollups_cvr_forensics"
    assert "limitations" in contract["description"]
    assert "Manski" in contract["description"]["limitations"]
    cprops = {(cp["vendor"], cp["property"]): cp["value"] for cp in contract["customProperties"]}
    assert ("eavs", "caveats") in cprops
    assert len(cprops[("eavs", "caveats")]) >= 4

    schema_obj = contract["schema"][0]
    assert "relationships" in schema_obj and len(schema_obj["relationships"]) >= 1
    props = {p["name"]: p for p in schema_obj["properties"]}
    pk_cols = sorted(name for name, p in props.items() if p.get("primaryKey") is True)
    assert pk_cols == ["Year", "cd_geoid", "congress", "metric_name"]

    rv_concepts = [
        cp["value"]
        for cp in props["cvr_residual_vote_rate"].get("customProperties", [])
        if cp["vendor"] == "ddk" and cp["property"] == "concept"
    ]
    assert rv_concepts == ["urn:ddk:eavs:concept:residual-vote-rate"]

    wb_concepts = [
        cp["value"]
        for cp in props["weight_basis"].get("customProperties", [])
        if cp["vendor"] == "ddk" and cp["property"] == "concept"
    ]
    assert wb_concepts == ["urn:ddk:eavs:concept:weight-basis"]

    verify_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.odcs",
            "--data-dir",
            str(data_dir),
            "--out-dir",
            str(out_dir),
            "--verify-only",
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert verify_proc.returncode == 0, f"--verify-only failed:\n{verify_proc.stderr}"


def test_dreams_2_to_6_canonical_concepts_and_type_consistency() -> None:
    """All 7 Dreams #2-#6 concepts resolve cleanly and enforce canonical Arrow physical types."""
    expected_specs: dict[str, tuple[str, str, str, str | None, str]] = {
        "election_spend_operating_usd": (
            "election-spend-operating-usd",
            "attribute",
            "number",
            "f64",
            "Float64",
        ),
        "election_spend_capital_usd": (
            "election-spend-capital-usd",
            "attribute",
            "number",
            "f64",
            "Float64",
        ),
        "vendor_contract_usd": (
            "vendor-contract-usd",
            "attribute",
            "number",
            "f64",
            "Float64",
        ),
        "precinct_id_canonical": (
            "precinct-id-canonical",
            "identifier",
            "string",
            None,
            "Utf8",
        ),
        "polling_wait_minutes": (
            "polling-wait-minutes",
            "attribute",
            "number",
            "f64",
            "Float64",
        ),
        "voter_churn_rate": (
            "voter-churn-rate",
            "attribute",
            "number",
            "f64",
            "Float64",
        ),
        "race_taxonomy_vintage": (
            "race-taxonomy-vintage",
            "attribute",
            "string",
            None,
            "Utf8",
        ),
    }

    inferred = infer_default_concept_tags(list(expected_specs.keys()))
    assert inferred == {col: spec[0] for col, spec in expected_specs.items()}

    # Only precinct_id_canonical is an identifier; sentinel-matrix mode excludes attributes.
    assert infer_default_concept_tags(list(expected_specs.keys()), identifiers_only=True) == {
        "precinct_id_canonical": "precinct-id-canonical"
    }

    for col, (key, kind, ltype, lfmt, ptype) in expected_specs.items():
        assert key in CONCEPT_REGISTRY, f"Missing concept key {key!r} for {col!r}"
        cdef = CONCEPT_REGISTRY[key]
        assert cdef.urn == f"urn:ddk:eavs:concept:{key}"
        assert cdef.kind == kind
        assert cdef.logical_type == ltype
        assert cdef.logical_format == lfmt
        assert cdef.physical_type == ptype
        assert cdef.type_signature == (ltype, lfmt, ptype)

    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("precinct_id_canonical", pa.string(), nullable=False),
            pa.field("election_spend_operating_usd", pa.float64(), nullable=True),
            pa.field("election_spend_capital_usd", pa.float64(), nullable=True),
            pa.field("vendor_contract_usd", pa.float64(), nullable=True),
            pa.field("polling_wait_minutes", pa.float64(), nullable=True),
            pa.field("voter_churn_rate", pa.float64(), nullable=True),
            pa.field("race_taxonomy_vintage", pa.string(), nullable=True),
        ]
    )
    spec = DatasetSpec(
        dataset_id="dreams_w0_concept_smoke",
        table_name="dreams_w0_concept_smoke",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "precinct_id_canonical"),
    )
    contract = build_odcs_contract(schema, spec)
    assert_odcs_arrow_parity(schema, contract)
    assert verify_concept_type_consistency([contract]) == []

    # Type drift on any of the 7 concepts fails closed under canonical type enforcement.
    for bad_field in (
        pa.field("election_spend_operating_usd", pa.int64(), nullable=True),
        pa.field("polling_wait_minutes", pa.float32(), nullable=True),
        pa.field("precinct_id_canonical", pa.large_string(), nullable=True),
        pa.field("race_taxonomy_vintage", pa.int64(), nullable=True),
    ):
        with pytest.raises(ValueError, match="Concept type mismatch"):
            build_odcs_contract(
                pa.schema([bad_field]),
                DatasetSpec(
                    dataset_id="bad_dream_concept",
                    table_name="bad_dream_concept",
                    tier="C",
                    origin="rule",
                    entity_grain="voter_aggregate",
                ),
            )


def test_sentinel_tables_public_visibility_and_hive_partitioned_spine_topology(
    tmp_path: Path,
) -> None:
    """Verify sentinel public visibility, Hive-partitioned symmetric aliases, and 4 mail specs."""
    from companions.crosswalks.precinct_block_spine import (
        PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA,
        PRECINCT_CANONICAL_CROSSWALK_SCHEMA,
    )
    from companions.dimensions import build_all_dimensions
    from companions.odcs import (
        CORE_DATASET_SPECS,
        _is_sentinel_matrix_spec,
        discover_registered_dataset_specs,
        verify_catalog_graph_topology,
    )
    from companions.state_admin.mail_lifecycle_funnel import (
        NC_MAIL_ARRIVAL_COUNTY_AGG_SCHEMA,
        NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA,
        USPS_SPM_COUNTY_ROLLUP_SCHEMA,
        USPS_SPM_ZCTA3_SCHEMA,
    )

    # 1. Sentinel churn tables are NOT internal EAC sentinel matrices and emit visibility="public".
    reg = discover_registered_dataset_specs()
    k11_spec = reg["sentinel_voter_churn_k11"]
    anom_spec = reg["sentinel_churn_anomaly_scores"]
    assert _is_sentinel_matrix_spec(k11_spec) is False
    assert _is_sentinel_matrix_spec(anom_spec) is False
    assert k11_spec.visibility == "public"
    assert anom_spec.visibility == "public"
    assert _is_sentinel_matrix_spec(CORE_DATASET_SPECS["timeseries_sentinels"]) is True

    # 2. All 4 Wave 1 mail_lifecycle specs resolve cleanly with visibility="public" & Arrow parity.
    for key, arrow_schema in (
        ("usps_spm_county_rollup", USPS_SPM_COUNTY_ROLLUP_SCHEMA),
        ("usps_spm_zcta3", USPS_SPM_ZCTA3_SCHEMA),
        ("nc_mail_arrival_county_agg", NC_MAIL_ARRIVAL_COUNTY_AGG_SCHEMA),
        ("nc_mail_arrival_county_race_k11", NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA),
    ):
        assert key in reg, f"Missing registered DatasetSpec for {key}"
        spec = reg[key]
        assert spec.visibility == "public"
        contract = build_odcs_contract(arrow_schema, spec)
        assert_odcs_arrow_parity(arrow_schema, contract)

    # 3. Stage dimensions + sentinel churn tables + Hive-partitioned state={CA,FL,NC}.parquet.
    data_dir = tmp_path / "data"
    ts_rows = [
        {
            "eavs_row_id": "2024|CA|0600100000|ALAMEDA COUNTY|1",
            "Year": 2024,
            "State_Abbr": "CA",
            "FIPSCode": "0600100000",
            "Jurisdiction_Name": "ALAMEDA COUNTY",
            "regist_tot": 100_000.0,
        },
        {
            "eavs_row_id": "2024|NC|3700100000|ALAMANCE COUNTY|1",
            "Year": 2024,
            "State_Abbr": "NC",
            "FIPSCode": "3700100000",
            "Jurisdiction_Name": "ALAMANCE COUNTY",
            "regist_tot": 90_000.0,
        },
    ]
    gb_rows = [
        {
            "eavs_row_id": "2024|CA|0600100000|ALAMEDA COUNTY|1",
            "Year": 2024,
            "State_Abbr": "CA",
            "FIPSCode": "0600100000",
            "county_fips_2020": "06001",
            "county_fips_2022": "06001",
        },
        {
            "eavs_row_id": "2024|NC|3700100000|ALAMANCE COUNTY|1",
            "Year": 2024,
            "State_Abbr": "NC",
            "FIPSCode": "3700100000",
            "county_fips_2020": "37001",
            "county_fips_2022": "37001",
        },
    ]
    write_parquet_atomic(pd.DataFrame(ts_rows), data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(pd.DataFrame(gb_rows), data_dir / "cleaned" / "eavs_geo_bridge.parquet")
    build_all_dimensions(data_dir)

    ext = data_dir / "external" / "companions_local"
    for schema_obj, target_path in (
        (
            pa.schema(list(sentinel_churn_ingest.SENTINEL_VOTER_CHURN_K11_SCHEMA)),
            ext / "state_admin" / "sentinel_churn" / "sentinel_voter_churn_k11.parquet",
        ),
        (
            pa.schema(list(sentinel_churn_ingest.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA)),
            ext / "state_admin" / "sentinel_churn" / "sentinel_churn_anomaly_scores.parquet",
        ),
    ):
        target_path.parent.mkdir(parents=True, exist_ok=True)
        empty_tbl = pa.Table.from_arrays(
            [pa.array([], type=f.type) for f in schema_obj], schema=schema_obj
        )
        pq.write_table(empty_tbl, target_path)

    for st in ("CA", "FL", "NC"):
        for parent_dir, schema_obj in (
            ("precinct_canonical_crosswalk", PRECINCT_CANONICAL_CROSSWALK_SCHEMA),
            ("precinct_block_weights_2020", PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA),
        ):
            p = ext / "crosswalks" / "precinct_block_spine" / parent_dir / f"state={st}.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            empty_tbl = pa.Table.from_arrays(
                [pa.array([], type=f.type) for f in schema_obj], schema=schema_obj
            )
            pq.write_table(empty_tbl, p)

    odcs_out = tmp_path / "odcs_out"
    res = emit_catalog_odcs_contracts(data_dir, out_dir=odcs_out)
    assert res["manifest"]["graph_topology_ok"] is True
    assert res["manifest"]["concept_type_consistency_ok"] is True
    assert assert_catalog_odcs_parity(data_dir, odcs_dir=odcs_out)["ok"] is True

    ddk_proj = json.loads((odcs_out / "project.ddk.json").read_text(encoding="utf-8"))
    artifacts = ddk_proj["artifacts"]
    for st_low in ("ca", "fl", "nc"):
        assert f"precinct-canonical-crosswalk-state-{st_low}" in artifacts
        assert f"precinct-block-weights-2020-state-{st_low}" in artifacts

    contracts_by_rel = {
        e["contract_rel_path"]: json.loads(
            (odcs_out / e["contract_rel_path"]).read_text(encoding="utf-8")
        )
        for e in res["manifest"]["contracts"]
    }
    assert verify_catalog_graph_topology(contracts_by_rel, ddk_proj, odcs_dir=odcs_out) == []

    for sent_name in (
        "sentinel_voter_churn_k11.odcs.json",
        "sentinel_churn_anomaly_scores.odcs.json",
    ):
        rel_key = f"external/companions_local/state_admin/sentinel_churn/{sent_name}"
        c_doc = contracts_by_rel[rel_key]
        vis = next(
            cp["value"]
            for cp in c_doc["customProperties"]
            if cp["vendor"] == "eavs" and cp["property"] == "visibility"
        )
        assert vis == "public", f"{sent_name} must emit visibility='public', got {vis!r}"


def test_structural_odcs_gate_fails_closed_on_dup_null_and_literal_nan(tmp_path: Path) -> None:
    """Single-owner structural ODCS gate rejects duplicate/null PKs and literal 'nan'/'None'."""
    from companions.crosswalks.precinct_block_spine import PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA

    # 1. Clean table with legitimate uppercase surname "NULL" passes case-sensitive check.
    name_schema = pa.schema(
        [
            pa.field("name_norm", pa.string(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=True),
            pa.field("p_white", pa.float64(), nullable=True),
        ]
    )
    name_spec = DatasetSpec(
        dataset_id="internal_name_prior_check",
        table_name="internal_name_prior_check",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("name_norm",),
        visibility="internal",
    )
    name_contract = build_odcs_contract(name_schema, name_spec)
    clean_pq = tmp_path / "clean_names.parquet"
    pq.write_table(
        pa.table(
            {
                "name_norm": pa.array(["SMITH", "NULL", "NAN", "NONE"], type=pa.string()),
                "State_Abbr": pa.array(["VA", "FL", None, "CO"], type=pa.string()),
                "p_white": pa.array([0.7, 0.8, 0.5, 0.6], type=pa.float64()),
            },
            schema=name_schema,
        ),
        clean_pq,
    )
    assert verify_parquet_structural_invariants(clean_pq, name_contract) == []

    # 2. Duplicate composite PK fails closed.
    pk_schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=True),
            pa.field("State_Abbr", pa.string(), nullable=True),
            pa.field("county_fips_2022", pa.string(), nullable=True),
            pa.field("val", pa.float64(), nullable=True),
        ]
    )
    pk_spec = DatasetSpec(
        dataset_id="pk_structural_check",
        table_name="pk_structural_check",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022"),
    )
    pk_contract = build_odcs_contract(pk_schema, pk_spec)

    dup_pq = tmp_path / "dup_pk.parquet"
    pq.write_table(
        pa.table(
            {
                "Year": pa.array([2024, 2024], type=pa.int64()),
                "State_Abbr": pa.array(["VA", "VA"], type=pa.string()),
                "county_fips_2022": pa.array(["51013", "51013"], type=pa.string()),
                "val": pa.array([1.0, 2.0], type=pa.float64()),
            },
            schema=pk_schema,
        ),
        dup_pq,
    )
    dup_errs = verify_parquet_structural_invariants(dup_pq, pk_contract)
    assert any("Duplicate primaryKey rows" in e for e in dup_errs)

    # 3. Null PK value fails closed.
    null_pq = tmp_path / "null_pk.parquet"
    pq.write_table(
        pa.table(
            {
                "Year": pa.array([2024, 2024], type=pa.int64()),
                "State_Abbr": pa.array(["VA", "VA"], type=pa.string()),
                "county_fips_2022": pa.array(["51013", None], type=pa.string()),
                "val": pa.array([1.0, 2.0], type=pa.float64()),
            },
            schema=pk_schema,
        ),
        null_pq,
    )
    null_errs = verify_parquet_structural_invariants(null_pq, pk_contract)
    assert any("Null primaryKey value(s)" in e for e in null_errs)

    # 4. Literal "nan", "NaN", "None", "<NA>", "null" strings in PK or geo ID columns fail closed.
    for bad_lit in ("nan", "NaN", "None", "<NA>", "null"):
        lit_pq = tmp_path / f"lit_{bad_lit.strip('<>')}.parquet"
        pq.write_table(
            pa.table(
                {
                    "Year": pa.array([2024], type=pa.int64()),
                    "State_Abbr": pa.array([bad_lit], type=pa.string()),
                    "county_fips_2022": pa.array(["51013"], type=pa.string()),
                    "val": pa.array([1.0], type=pa.float64()),
                },
                schema=pk_schema,
            ),
            lit_pq,
        )
        lit_errs = verify_parquet_structural_invariants(lit_pq, pk_contract)
        assert any("Literal null string(s)" in e and "State_Abbr" in e for e in lit_errs)

    # 4b. Expanded STRUCTURAL_GEO_ID_COLUMNS catches literal "nan" in FIPSCode & county_fips.
    for extra_geo_col in ("FIPSCode", "county_fips"):
        extra_schema = pa.schema(
            [
                pa.field("Year", pa.int64(), nullable=False),
                pa.field(extra_geo_col, pa.string(), nullable=True),
            ]
        )
        extra_contract = build_odcs_contract(
            extra_schema,
            DatasetSpec(
                dataset_id=f"extra_geo_{extra_geo_col.lower()}",
                table_name=f"extra_geo_{extra_geo_col.lower()}",
                tier="A",
                origin="rule",
                entity_grain="voter_aggregate",
            ),
        )
        extra_pq = tmp_path / f"bad_{extra_geo_col}.parquet"
        pq.write_table(
            pa.table(
                {
                    "Year": pa.array([2024], type=pa.int64()),
                    extra_geo_col: pa.array(["nan"], type=pa.string()),
                },
                schema=extra_schema,
            ),
            extra_pq,
        )
        extra_errs = verify_parquet_structural_invariants(extra_pq, extra_contract)
        assert any("Literal null string(s)" in e and extra_geo_col in e for e in extra_errs)

    # 5. End-to-end catalog --verify-only & verify_catalog_structural_invariants fail closed!
    data_dir = tmp_path / "catalog_data"
    out_dir = tmp_path / "catalog_odcs"
    bad_geo_pq = data_dir / "cleaned" / "sample_bad_geo.parquet"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "Year": pd.Series([2024], dtype="int64"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "county_fips_2022": pd.Series(["nan"], dtype="string"),
            }
        ),
        bad_geo_pq,
    )
    # Also test Hive-partitioned Wave 7-B precinct_2024_block_weights alias resolution!
    w7b_pbw = (
        data_dir
        / "external"
        / "companions_local"
        / "crosswalks"
        / "rdh_precinct_expansion"
        / "precinct_2024_block_weights"
        / "state=FL.parquet"
    )
    w7b_pbw.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_arrays(
            [pa.array([], type=f.type) for f in PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA],
            schema=PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA,
        ),
        w7b_pbw,
    )
    emit_res = emit_catalog_odcs_contracts(data_dir, out_dir=out_dir)
    c_ids = {e["dataset_id"] for e in emit_res["manifest"]["contracts"]}
    assert "crosswalks_precinct_block_weights_2020__precinct_2024_block_weights__state_fl" in c_ids

    rep = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep["ok"] is False
    assert "cleaned/sample_bad_geo.parquet" in rep["structural_errors"]
    assert "cleaned/sample_bad_geo.parquet" in verify_catalog_structural_invariants(
        data_dir, odcs_dir=out_dir
    )
    with pytest.raises(ValueError, match="structural_errors"):
        assert_catalog_odcs_parity(data_dir, odcs_dir=out_dir)

    repo_root = Path(__file__).resolve().parents[1]
    cli_fail = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.odcs",
            "--data-dir",
            str(data_dir),
            "--out-dir",
            str(out_dir),
            "--verify-only",
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_fail.returncode != 0

    # Fix the literal "nan" -> valid FIPS and confirm --verify-only passes!
    write_parquet_atomic(
        pd.DataFrame(
            {
                "Year": pd.Series([2024], dtype="int64"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "county_fips_2022": pd.Series(["51013"], dtype="string"),
            }
        ),
        bad_geo_pq,
    )
    rep_ok = assert_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_ok["ok"] is True
    assert rep_ok["structural_errors"] == {}
    assert rep_ok["structural_pk_checked_count"] >= 1
