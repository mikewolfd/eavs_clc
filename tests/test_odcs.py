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

from companions.odcs import (
    CONCEPT_REGISTRY,
    DatasetSpec,
    assert_catalog_odcs_parity,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
    emit_catalog_odcs_contracts,
    infer_default_concept_tags,
    verify_catalog_odcs_parity,
    verify_catalog_structural_invariants,
    verify_concept_type_consistency,
    verify_parquet_structural_invariants,
)
from companions.state_admin import sentinel_churn_ingest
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
        "ocd-division-id": "urn:ddk:geography:concept:ocd-division-id",
        "cd-120": "urn:ddk:geography:concept:cd-120",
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
    assert CONCEPT_REGISTRY["cd-120"].pattern == r"^[0-9]{2}(?:[0-9]{2}|ZZ)$"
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
    assert _concept_urn("ocd_division_id") == "urn:ddk:geography:concept:ocd-division-id"
    assert _concept_urn("cd120_geoid") == "urn:ddk:geography:concept:cd-120"
    assert _concept_urn("weight_basis") == "urn:ddk:eavs:concept:weight-basis"

    pq_path = tmp_path / "federated_civic_spine.parquet"
    empty_tbl = pa.Table.from_arrays([pa.array([], type=f.type) for f in schema], schema=schema)
    pq.write_table(empty_tbl, pq_path)
    pq_contract = build_odcs_contract_from_parquet(pq_path, spec)
    assert_odcs_arrow_parity(pq_path, pq_contract)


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
    res = emit_catalog_odcs_contracts(data_dir, out_dir=odcs_out, strict_quality_columns=False)
    assert res["manifest"]["graph_topology_ok"] is True
    assert res["manifest"]["concept_type_consistency_ok"] is True
    assert assert_catalog_odcs_parity(data_dir, odcs_dir=odcs_out)["ok"] is True

    ddk_proj = json.loads((odcs_out / "project.ddk.json").read_text(encoding="utf-8"))
    artifacts = ddk_proj["artifacts"]
    # One table each, made of the three state files.
    assert {a for a in artifacts if a.startswith("precinct-")} == {
        "precinct-canonical-crosswalk",
        "precinct-block-weights-2020",
    }
    for entry in res["manifest"]["contracts"]:
        if entry["table_name"].startswith("precinct_"):
            assert [f["partition_values"] for f in entry["partitions"]] == [
                {"state": "CA"},
                {"state": "FL"},
                {"state": "NC"},
            ]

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

    _validate_ddk_catalog(odcs_out, tmp_path)


def test_structural_odcs_gate_fails_closed_on_dup_null_and_literal_nan(tmp_path: Path) -> None:
    """Single-owner structural ODCS gate rejects duplicate/null PKs and literal 'nan'/'None'."""
    from companions.crosswalks.precinct_block_spine import (
        PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    )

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

    # 4b. Expanded STRUCTURAL_GEO_ID_COLUMNS catches literal "nan" in FIPSCode, county_fips,
    # and Census 2026 state legislative district GEOIDs.
    for extra_geo_col in ("FIPSCode", "county_fips", "sldl26_geoid", "sldu26_geoid"):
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
    # The 2024 block weights have their own spec, built from the 2020 one.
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
            [pa.array([], type=f.type) for f in PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA],
            schema=PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
        ),
        w7b_pbw,
    )
    emit_res = emit_catalog_odcs_contracts(data_dir, out_dir=out_dir)
    c_ids = {e["dataset_id"] for e in emit_res["manifest"]["contracts"]}
    assert "crosswalks_precinct_2024_block_weights" in c_ids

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

    # Fix the literal "nan" -> valid FIPS, re-emit manifest hashes, and confirm verify passes!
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
    emit_catalog_odcs_contracts(data_dir, out_dir=out_dir)
    rep_ok = assert_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_ok["ok"] is True
    assert rep_ok["structural_errors"] == {}
    assert rep_ok["structural_pk_checked_count"] >= 1


def _validate_ddk_project_inline(project_doc: dict[str, object]) -> None:
    """Offline CI-safe check mirroring DDK 0.1 project.schema.json + common.schema.json."""
    import re

    digest_re = re.compile(r"^[a-f0-9]{64}$")
    valid_roles = {"original", "source_record", "derived", "application", "evidence"}
    valid_origins = {"publisher", "third_party", "rule", "human", "model"}
    valid_reviews = {"unreviewed", "spot_checked", "reviewed"}

    assert project_doc["specVersion"] == "0.1"
    assert project_doc["kind"] == "project"
    artifacts = project_doc["artifacts"]
    assert isinstance(artifacts, dict) and artifacts

    seen_roles: set[str] = set()
    for alias, entry in artifacts.items():
        assert isinstance(entry, dict)
        if entry.get("kind") != "dataset":
            continue
        assert set(entry.keys()).issubset(
            {"kind", "path", "object", "catalogId", "role", "origin", "model", "series"}
        ), f"Unexpected key(s) on dataset artifact {alias}: {sorted(entry)}"
        role = entry.get("role")
        origin = entry.get("origin")
        assert role in valid_roles, f"{alias}: invalid/missing role {role!r}"
        assert origin in valid_origins, f"{alias}: invalid/missing origin {origin!r}"
        seen_roles.add(str(role))
        if role == "original":
            assert origin in {"publisher", "third_party"}, f"{alias}: invalid original origin"
        if origin == "model":
            assert "model" in entry, f"{alias}: origin='model' missing model record"
            model = entry["model"]
            assert isinstance(model, dict)
            assert set(model.keys()).issubset(
                {"id", "version", "configurationSha256", "review", "reviewer"}
            )
            assert isinstance(model.get("id"), str) and model["id"].strip()
            assert isinstance(model.get("version"), str) and model["version"].strip()
            assert isinstance(model.get("configurationSha256"), str) and digest_re.fullmatch(
                model["configurationSha256"]
            )
            assert model.get("review") in valid_reviews
        else:
            assert "model" not in entry, f"{alias}: non-model origin {origin!r} must omit model"
    assert seen_roles, "No dataset artifacts found in project.ddk.json"


def _validate_against_ddk_json_schema(project_doc: dict[str, object]) -> bool:
    """Validate project_doc against local DDK 0.1 schemas if available; return True if ran."""
    env_dir = os.environ.get("DDK_SCHEMA_DIR", "").strip()
    schema_dir = (
        Path(env_dir) if env_dir else Path.home() / "Work" / "data-design-kit" / "schemas" / "0.1"
    )
    if not (schema_dir / "project.schema.json").is_file():
        return False
    jsonschema = pytest.importorskip("jsonschema")
    referencing = pytest.importorskip("referencing")

    resources = []
    for sp in sorted(schema_dir.glob("*.json")):
        doc = json.loads(sp.read_text(encoding="utf-8"))
        res = referencing.Resource.from_contents(doc)
        resources.append((doc["$id"], res))
        resources.append((sp.name, res))
    registry = referencing.Registry().with_resources(resources)
    proj_schema = json.loads((schema_dir / "project.schema.json").read_text(encoding="utf-8"))
    validator = jsonschema.Draft202012Validator(
        proj_schema,
        registry=registry,
        format_checker=jsonschema.FormatChecker(),
    )
    errors = list(validator.iter_errors(project_doc))
    assert not errors, "DDK project.schema.json errors: " + "; ".join(
        f"{list(e.path)}: {e.message}" for e in errors[:10]
    )
    return True


def test_ddk_role_origin_model_and_lineage_constraints() -> None:
    """ModelMethodSpec, role/origin invariants, and ODCS/DDK serialization fail closed."""
    from companions.odcs import (
        ModelMethodSpec,
        build_ddk_project,
        build_lineage_sidecar,
    )

    good_sha = "a" * 64
    valid_model = ModelMethodSpec(
        id="eavs-clc/test-model",
        version="1.0.0",
        configuration_sha256=good_sha,
        review="spot_checked",
    )
    assert valid_model.to_ddk_dict() == {
        "id": "eavs-clc/test-model",
        "version": "1.0.0",
        "configurationSha256": good_sha,
        "review": "spot_checked",
    }

    with pytest.raises(ValueError, match="64 lowercase hex"):
        ModelMethodSpec(
            id="m",
            version="1.0.0",
            configuration_sha256="not-a-digest",
            review="unreviewed",
        )
    with pytest.raises(ValueError, match="64 lowercase hex"):
        ModelMethodSpec(
            id="m",
            version="1.0.0",
            configuration_sha256="A" * 64,
            review="unreviewed",
        )
    with pytest.raises(ValueError, match="id must be"):
        ModelMethodSpec(id="  ", version="1.0.0", configuration_sha256=good_sha, review="reviewed")
    with pytest.raises(ValueError, match="review"):
        ModelMethodSpec(
            id="m",
            version="1.0.0",
            configuration_sha256=good_sha,
            review="invalid",  # type: ignore[arg-type]
        )

    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
        ]
    )
    with pytest.raises(ValueError, match="requires a valid model_method"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                dataset_id="bad_model_missing",
                table_name="bad_model_missing",
                tier="C",
                origin="model",
                ddk_role="derived",
                entity_grain="voter_aggregate",
            ),
        )
    with pytest.raises(ValueError, match="model_method must be omitted"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                dataset_id="bad_model_extra",
                table_name="bad_model_extra",
                tier="C",
                origin="rule",
                ddk_role="derived",
                model_method=valid_model,
                entity_grain="voter_aggregate",
            ),
        )
    with pytest.raises(ValueError, match="role='original' requires origin"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                dataset_id="bad_original_rule",
                table_name="bad_original_rule",
                tier="A",
                origin="rule",
                ddk_role="original",
                entity_grain="voter_aggregate",
            ),
        )

    # Verify external model -> input port, internal model -> output port, and declared_lineage.
    ext_model_spec = DatasetSpec(
        dataset_id="crosswalks_bluedown_2020_blocks",
        table_name="bluedown_2020_blocks",
        tier="C",
        origin="model",
        ddk_role="derived",
        model_method=valid_model,
        derived_from=(
            {"kind": "external_upstream", "source": "DAS", "upstream_origin": "publisher"},
        ),
        entity_grain="voter_aggregate",
    )
    int_model_spec = DatasetSpec(
        dataset_id="sentinel_churn_anomaly_scores",
        table_name="sentinel_churn_anomaly_scores",
        tier="C",
        origin="model",
        ddk_role="derived",
        model_method=valid_model,
        derived_from=({"kind": "local_dataset", "dataset_id": "crosswalks_bluedown_2020_blocks"},),
        entity_grain="voter_aggregate",
    )
    pub_spec = DatasetSpec(
        dataset_id="eavs_external_state_cvap_1yr",
        table_name="state_cvap_1yr",
        tier="A",
        origin="publisher",
        ddk_role="source_record",
        entity_grain="voter_aggregate",
    )
    staged = [
        (
            Path("ext.parquet"),
            Path("external/bluedown_2020_blocks.parquet"),
            "tier_c",
            ext_model_spec,
            None,
            build_odcs_contract(schema, ext_model_spec),
        ),
        (
            Path("int.parquet"),
            Path("external/sentinel_churn_anomaly_scores.parquet"),
            "tier_c",
            int_model_spec,
            None,
            build_odcs_contract(schema, int_model_spec),
        ),
        (
            Path("pub.parquet"),
            Path("external/state_cvap_1yr.parquet"),
            "tier_a",
            pub_spec,
            None,
            build_odcs_contract(schema, pub_spec),
        ),
    ]
    ddk_proj, products_by_alias = build_ddk_project(staged, ())
    _validate_ddk_project_inline(ddk_proj)
    # Machine tags (role:*, origin:*, tier:*, grain:*, visibility:*) are kept in customProperties,
    # never emitted in human ODCS tags.
    for idx, expected_role in ((0, "derived"), (2, "source_record")):
        assert not any(
            t.startswith(("role:", "origin:", "tier:", "grain:", "visibility:"))
            for t in staged[idx][5]["tags"]
        )
        cprops = {
            (cp["vendor"], cp["property"]): cp["value"] for cp in staged[idx][5]["customProperties"]
        }
        assert cprops[("eavs", "ddk_role")] == expected_role
    in_ports = {
        p["name"]
        for product_doc in products_by_alias.values()
        for p in product_doc.get("inputPorts", ())
    }
    out_ports = {
        p["name"]
        for product_doc in products_by_alias.values()
        for p in product_doc.get("outputPorts", ())
    }
    assert "bluedown-2020-blocks" in in_ports
    assert "state-cvap-1yr" in in_ports
    assert "sentinel-churn-anomaly-scores" in out_ports

    lineage = build_lineage_sidecar(staged, ddk_proj)
    assert lineage["evidence_level"] == "declared_lineage"
    assert lineage["model_dataset_count"] == 2
    assert lineage["dangling_local_refs"] == []
    assert lineage["datasets_requiring_lineage_count"] == 2
    assert lineage["datasets_with_lineage_count"] == 2
    assert all(j["declaration_only"] is True for j in lineage["openlineage_ready_jobs"])


def test_ddk_layer_registry_emits_all_four_roles_and_lineage_sidecar(tmp_path: Path) -> None:
    """Emit mini-catalog covering all 4 DDK roles and 4 origins and validate schema & lineage."""
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "odcs_out"

    def _w(rel: str, df: pd.DataFrame) -> None:
        write_parquet_atomic(df, data_dir / rel)

    base_df = pd.DataFrame(
        {
            "Year": pd.Series([2024], dtype="int64"),
            "State_Abbr": pd.Series(["VA"], dtype="string"),
        }
    )
    ts_df = pd.DataFrame(
        {
            "eavs_row_id": pd.Series(["2024|VA|5101300000|ARLINGTON|1"], dtype="string"),
            "Year": pd.Series([2024], dtype="int64"),
            "State_Abbr": pd.Series(["VA"], dtype="string"),
            "FIPSCode": pd.Series(["5101300000"], dtype="string"),
        }
    )
    _w(
        "enriched/companions/dimensions/dim_state.parquet",
        pd.DataFrame({"State_Abbr": pd.Series(["VA"], dtype="string")}),
    )
    _w(
        "enriched/companions/dimensions/dim_county_2020.parquet",
        pd.DataFrame(
            {
                "county_fips_2020": pd.Series(["51013"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
            }
        ),
    )
    _w(
        "enriched/companions/dimensions/dim_county_2022.parquet",
        pd.DataFrame(
            {
                "county_fips_2022": pd.Series(["51013"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
            }
        ),
    )
    _w("external/state_cvap_1yr.parquet", base_df)
    _w("cleaned/timeseries.parquet", ts_df)
    _w("cleaned/timeseries_sentinels.parquet", ts_df)
    _w("cleaned/eavs_geo_bridge.parquet", ts_df)
    _w(
        "processed/state_rates.parquet",
        base_df.assign(has_cvap=pd.Series([True], dtype="bool")),
    )
    _w(
        "external/medsl_countypres_clean.parquet",
        pd.DataFrame(
            {
                "year": pd.Series([2024], dtype="int64"),
                "medsl_join_fips": pd.Series(["51013"], dtype="string"),
                "state_po": pd.Series(["VA"], dtype="string"),
            }
        ),
    )
    _w(
        "enriched/eavs_medsl_presidential.parquet",
        pd.DataFrame(
            {
                "Year": pd.Series([2024], dtype="int64"),
                "medsl_join_fips": pd.Series(["51013"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "medsl_matched": pd.Series([True], dtype="boolean"),
            }
        ),
    )
    _w(
        "external/companions_local/crosswalks/das_bluedown/bluedown_2020_blocks.parquet",
        pd.DataFrame({"State_Abbr": pd.Series(["VA"], dtype="string")}),
    )

    res = emit_catalog_odcs_contracts(data_dir, out_dir=out_dir, strict_quality_columns=False)
    manifest = res["manifest"]
    assert manifest["lineage_rel_path"] == "lineage.json"
    assert len(manifest["lineage_sha256"]) == 64
    assert manifest["role_counts"] == {
        "derived": 9,
        "evidence": 1,
        "source_record": 1,
    }
    assert manifest["origin_counts"] == {"model": 1, "publisher": 1, "rule": 8, "third_party": 1}
    assert manifest["model_dataset_count"] == 1
    assert manifest["dangling_local_lineage_ref_count"] == 0
    assert manifest["visibility_counts"] == {"internal": 4, "public": 7}
    assert manifest["odps_product_count"] >= 3
    assert not (out_dir / "product.odps.json").exists()
    assert (out_dir / "products").is_dir()

    proj_doc = json.loads((out_dir / "project.ddk.json").read_text(encoding="utf-8"))
    _validate_ddk_project_inline(proj_doc)
    _validate_against_ddk_json_schema(proj_doc)

    lineage = json.loads((out_dir / "lineage.json").read_text(encoding="utf-8"))
    assert lineage["dangling_local_refs"] == []
    assert lineage["datasets_with_lineage_count"] == lineage["datasets_requiring_lineage_count"]
    assert assert_catalog_odcs_parity(data_dir, odcs_dir=out_dir)["ok"] is True

    # Tampering with lineage.json must fail SHA-256 verification.
    (out_dir / "lineage.json").write_text("{}\n", encoding="utf-8")
    tampered = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert tampered["ok"] is False
    assert any("lineage.json" in err for err in tampered["graph_topology_errors"])


@pytest.fixture
def staged_catalog_dir() -> Path:
    env_stage = os.environ.get("DDK_STAGE_DIR", "").strip()
    stage_dir = (
        Path(env_stage)
        if env_stage
        else Path.home() / "Work" / "corpora" / "eavs_marts_and_odcs_2026_ddk_stage"
    )
    if not (stage_dir / "project.ddk.json").is_file():
        pytest.skip("Staged DDK catalog not present locally.")
    return stage_dir


def test_staged_catalog_ddk_schema_and_lineage_integrity(staged_catalog_dir: Path) -> None:
    """Validate staged 235-dataset ODCS catalog against DDK 0.1 schema and lineage invariants."""
    from companions.odcs import verify_lineage_sidecar

    stage_dir = staged_catalog_dir
    if not (stage_dir / "lineage.json").is_file():
        pytest.skip("Staged DDK lineage not present locally.")

    proj_doc = json.loads((stage_dir / "project.ddk.json").read_text(encoding="utf-8"))
    prod_doc = json.loads((stage_dir / "product.odps.json").read_text(encoding="utf-8"))
    _validate_ddk_project_inline(proj_doc)
    _validate_against_ddk_json_schema(proj_doc)

    ds_entries = [v for v in proj_doc["artifacts"].values() if v.get("kind") == "dataset"]
    assert len(ds_entries) == 235
    assert {v["role"] for v in ds_entries} == {
        "source_record",
        "derived",
        "application",
        "evidence",
    }
    assert sum(1 for v in ds_entries if v.get("origin") is None) == 0
    assert sum(1 for v in ds_entries if v.get("role") is None) == 0
    assert sum(1 for v in ds_entries if v["origin"] == "model") == 8
    assert sum(1 for v in ds_entries if "model" in v) == 8

    lineage = json.loads((stage_dir / "lineage.json").read_text(encoding="utf-8"))
    assert lineage["dataset_count"] == 235
    assert lineage["dangling_local_refs"] == []
    assert lineage["datasets_with_lineage_count"] == lineage["datasets_requiring_lineage_count"]
    assert lineage["datasets_with_lineage_count"] == 207
    assert lineage["role_counts"] == {
        "application": 21,
        "derived": 172,
        "evidence": 14,
        "source_record": 28,
    }
    assert lineage["origin_counts"] == {
        "model": 8,
        "publisher": 28,
        "rule": 178,
        "third_party": 21,
    }
    assert (
        verify_lineage_sidecar(
            lineage,
            ddk_project=proj_doc,
            odps_product=prod_doc,
            require_complete_lineage=True,
        )
        == []
    )

    by_id = {d["dataset_id"]: d for d in lineage["datasets"]}

    def _local_deps(ds_id: str) -> set[str]:
        return {
            r["dataset_id"] for r in by_id[ds_id]["derived_from"] if r["kind"] == "local_dataset"
        }

    # BLOCKER-1: The Wave 7-B RDH precinct overlay tables are derived:rule outputPorts.
    rdh_tables = [
        d
        for d in lineage["datasets"]
        if d["table_name"]
        in {"precinct_2024_block_weights", "precinct_2024_expansion", "precinct_2026_rdh"}
    ]
    assert len(rdh_tables) == 3
    assert all(
        d["role"] == "derived" and d["origin"] == "rule" and d["is_external_source"] is False
        for d in rdh_tables
    )

    # BLOCKER-2 & MAJOR-1: Verify acyclic sentinel anomaly scores and corrected origins.
    assert {
        "sentinel_voter_churn_k11",
        "eavs_cleaned_timeseries",
        "eavs_cleaned_geo_bridge",
        "eavs_dim_county_2022",
    }.issubset(_local_deps("sentinel_churn_anomaly_scores"))
    for rule_id in (
        "sentinel_voter_churn_k11",
        "shocks_polls_nc_2020_2026_early_vote_site_daily",
        "shocks_polls_fl_2012_2016_evid_5min_checkins",
        "state_admin_mail_lifecycle_late_risk",
    ):
        assert by_id[rule_id]["role"] == "derived"
        assert by_id[rule_id]["origin"] == "rule"
        assert by_id[rule_id]["is_external_source"] is False
        assert "model" not in by_id[rule_id]
    canary = by_id["shocks_polls_live_10_feeds_canary_snapshot"]
    assert (canary["role"], canary["origin"], canary["is_external_source"]) == (
        "evidence",
        "rule",
        False,
    )
    mrp = by_id["shocks_polls_polling_wait_times_mrp_county"]
    assert (mrp["role"], mrp["origin"], mrp["is_external_source"]) == ("derived", "model", False)

    vendor_deps = _local_deps("finance_election_vendor_contracts_pricing")
    assert "finance_vendor_checkbooks_expanded_v2" not in vendor_deps
    assert "finance_macoupin_alliance_grant_items" not in vendor_deps

    # Check every contract JSON emits ddk_role, origin, optional model, and derived_from.
    manifest = json.loads((stage_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["contract_count"] == 235
    for entry in manifest["contracts"]:
        c_doc = json.loads((stage_dir / entry["contract_rel_path"]).read_text(encoding="utf-8"))
        cprops = {(cp["vendor"], cp["property"]): cp["value"] for cp in c_doc["customProperties"]}
        role = cprops[("eavs", "ddk_role")]
        origin = cprops[("eavs", "origin")]
        assert f"role:{role}" in c_doc["tags"]
        assert f"origin:{origin}" in c_doc["tags"]
        if origin == "model":
            assert ("eavs", "model") in cprops
        else:
            assert ("eavs", "model") not in cprops
        if role in {"derived", "application", "evidence"}:
            assert cprops.get(("eavs", "derived_from")), f"{entry['dataset_id']} missing lineage"


def _missing_ddk_catalog_checks(project: dict, checks: list[dict]) -> set[str]:
    try:
        from ddk.conformance import missing_catalog_check_ids
    except ImportError:
        expected = {f"core.documents/DDK-SYNTAX-002/{key}" for key in project["artifacts"]} | {
            f"catalog.relationships/DDK-CATALOG-004/{rel['id']}"
            for rel in project["catalog"]["relationships"]
        }
        return expected - {check["id"] for check in checks if check["status"] == "passed"}
    return missing_catalog_check_ids(project, checks)


def test_ddk_catalog_detects_missing_checks_at_same_total() -> None:
    project = {"artifacts": {"votes": {}}, "catalog": {"relationships": [{"id": "by-county"}]}}
    artifact = {"id": "core.documents/DDK-SYNTAX-002/votes", "status": "passed"}
    relationship = {"id": "catalog.relationships/DDK-CATALOG-004/by-county", "status": "passed"}
    assert not _missing_ddk_catalog_checks(project, [artifact, relationship])
    for missing, other in ((artifact, relationship), (relationship, artifact)):
        assert _missing_ddk_catalog_checks(project, [other, other]) == {missing["id"]}
        failed = {**missing, "status": "failed"}
        assert _missing_ddk_catalog_checks(project, [other, failed]) == {missing["id"]}


def test_staged_catalog_ddk_checks(staged_catalog_dir: Path, tmp_path: Path) -> None:
    _validate_ddk_catalog(staged_catalog_dir, tmp_path)


def _validate_ddk_catalog(stage_dir: Path, tmp_path: Path) -> None:
    import shutil

    project = json.loads((stage_dir / "project.ddk.json").read_bytes())
    manifest = json.loads((stage_dir / "manifest.json").read_bytes())
    assert len(project["catalog"]["relationships"]) == manifest["relationship_count"] > 0

    ddk_candidates = [
        shutil.which("ddk"),
        str(Path.home() / "Work" / "data-design-kit" / ".venv" / "bin" / "ddk"),
        str(Path.home() / "Work" / "spicy-stack" / "spicy-regs" / ".venv" / "bin" / "ddk"),
    ]
    ddk_cli = next((Path(c) for c in ddk_candidates if c and Path(c).is_file()), None)
    if ddk_cli is not None:
        proc = subprocess.run(
            [str(ddk_cli), "check", str(stage_dir / "project.ddk.json"), "--format", "json"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"ddk check failed:\n{proc.stderr[:500]}"

        cat_out = tmp_path / "ddk_catalog_out"
        cat_proc = subprocess.run(
            [
                str(ddk_cli),
                "catalog",
                str(stage_dir / "project.ddk.json"),
                "--output",
                str(cat_out),
                "--format",
                "json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert cat_proc.returncode == 0, (
            f"ddk catalog failed:\n{cat_proc.stdout[:500]}\n{cat_proc.stderr[:500]}"
        )
        cat_json = json.loads(cat_proc.stdout)
        assert cat_json.get("decision") == "passed", (
            f"Unexpected ddk catalog decision: {cat_json.get('decision')!r}"
        )
        assert cat_json.get("operationalErrors") == [], (
            f"Unexpected ddk catalog operationalErrors: {cat_json.get('operationalErrors')!r}"
        )
        checks = cat_json.get("checks") or []
        missing = _missing_ddk_catalog_checks(project, checks)
        assert not missing, f"Missing passing DDK catalog checks: {sorted(missing)}"
        non_passed = [
            {"id": c.get("id"), "status": c.get("status")}
            for c in checks
            if c.get("status") != "passed"
        ]
        assert non_passed == [], f"Unexpected non-passed ddk catalog checks: {non_passed}"
        nested_diags = [dg for c in checks for dg in (c.get("diagnostics") or [])]
        origin_or_unknown = [
            dg
            for dg in nested_diags
            if str(dg.get("code") or "").startswith("CATALOG-ORIGIN-")
            or dg.get("status") == "unknown"
        ]
        assert origin_or_unknown == [], f"Unexpected ddk catalog diagnostics: {origin_or_unknown}"


def test_precinct_tables_are_derived_by_rule() -> None:
    from companions.odcs import (
        DDK_LAYER_REGISTRY,
        ODPS_DOMAIN_PRODUCTS,
        PRECINCT_CROSSWALK_SERIES_ID,
        _lookup_ddk_layer_entry,
    )

    for name in (
        "precinct_crosswalk_2024",
        "precinct_block_weights_2024",
        "precinct_2026_rdh",
    ):
        entry = _lookup_ddk_layer_entry(name)
        assert entry is not None, f"Missing DDKLayerEntry for {name}"
        assert entry.role == "derived"
        assert entry.origin == "rule"
        assert entry.is_external_source is False
        assert entry.derived_from

    # DCAT 3 DatasetSeries binds 2024 and 2026 precinct crosswalk editions.
    assert (
        _lookup_ddk_layer_entry("precinct_crosswalk_2024").series.id == PRECINCT_CROSSWALK_SERIES_ID
    )
    assert _lookup_ddk_layer_entry("precinct_crosswalk_2024").series.edition == "2024"
    assert _lookup_ddk_layer_entry("precinct_2026_rdh").series.id == PRECINCT_CROSSWALK_SERIES_ID
    assert _lookup_ddk_layer_entry("precinct_2026_rdh").series.edition == "2026"

    # Consolidated registry: 101 tables = 82 public (28 linked, 54 source) + 19 internal.
    assert len(DDK_LAYER_REGISTRY) == 101
    assert len(ODPS_DOMAIN_PRODUCTS) == 8
    pub_entries = [e for e in DDK_LAYER_REGISTRY.values() if e.visibility == "public"]
    int_entries = [e for e in DDK_LAYER_REGISTRY.values() if e.visibility == "internal"]
    assert len(pub_entries) == 82
    assert len(int_entries) == 19
    assert sum(1 for e in pub_entries if e.layer == "linked") == 28
    assert sum(1 for e in pub_entries if e.layer == "source") == 54
    assert sum(1 for e in DDK_LAYER_REGISTRY.values() if e.origin == "model") == 8
    assert _lookup_ddk_layer_entry("state_rates").role == "derived"
    assert _lookup_ddk_layer_entry("state_rates").visibility == "internal"
    assert _lookup_ddk_layer_entry("election_vendor_checkbooks").role == "derived"
    assert _lookup_ddk_layer_entry("election_vendor_checkbooks").origin == "rule"
    assert _lookup_ddk_layer_entry("election_vendor_checkbooks").layer == "source"
    for retired in (
        "tableau_rates",
        "uocava_state",
        "enr_eavs",
        "mi_wa_va_county_rollup",
        "vendor_checkbooks_expanded_v2",
        "election_vendor_contracts_pricing",
        "precinct_canonical_crosswalk",
        "precinct_block_weights_2020",
        "precinct_2024_expansion",
    ):
        assert retired not in DDK_LAYER_REGISTRY


def test_lineage_and_parity_fail_closed_on_cycles_dangling_tamper_and_missing_sha(
    tmp_path: Path,
) -> None:
    """BLOCKER-2 & MINOR-1: Cycles, dangling refs, inversions, missing sha, and tampering fail."""
    import copy

    from companions.odcs import verify_lineage_sidecar
    from eavs.io import file_sha256

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "odcs_out"

    def _w(rel: str, df: pd.DataFrame) -> None:
        write_parquet_atomic(df, data_dir / rel)

    base_df = pd.DataFrame(
        {
            "Year": pd.Series([2024], dtype="int64"),
            "State_Abbr": pd.Series(["VA"], dtype="string"),
        }
    )
    ts_df = pd.DataFrame(
        {
            "eavs_row_id": pd.Series(["2024|VA|5101300000|ARLINGTON|1"], dtype="string"),
            "Year": pd.Series([2024], dtype="int64"),
            "State_Abbr": pd.Series(["VA"], dtype="string"),
            "FIPSCode": pd.Series(["5101300000"], dtype="string"),
        }
    )
    _w(
        "enriched/companions/dimensions/dim_state.parquet",
        pd.DataFrame({"State_Abbr": pd.Series(["VA"], dtype="string")}),
    )
    _w(
        "enriched/companions/dimensions/dim_county_2020.parquet",
        pd.DataFrame(
            {
                "county_fips_2020": pd.Series(["51013"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
            }
        ),
    )
    _w(
        "enriched/companions/dimensions/dim_county_2022.parquet",
        pd.DataFrame(
            {
                "county_fips_2022": pd.Series(["51013"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
            }
        ),
    )
    _w("external/state_cvap_1yr.parquet", base_df)
    _w("cleaned/timeseries.parquet", ts_df)
    _w("cleaned/timeseries_sentinels.parquet", ts_df)
    _w(
        "cleaned/eavs_geo_bridge.parquet",
        ts_df[["eavs_row_id", "Year", "State_Abbr", "FIPSCode"]],
    )
    _w(
        "processed/state_rates.parquet",
        base_df.assign(has_cvap=pd.Series([True], dtype="bool")),
    )
    _w(
        "external/medsl_countypres_clean.parquet",
        pd.DataFrame(
            {
                "year": pd.Series([2024], dtype="int64"),
                "medsl_join_fips": pd.Series(["51013"], dtype="string"),
                "state_po": pd.Series(["VA"], dtype="string"),
            }
        ),
    )
    _w(
        "enriched/eavs_medsl_presidential.parquet",
        pd.DataFrame(
            {
                "Year": pd.Series([2024], dtype="int64"),
                "medsl_join_fips": pd.Series(["51013"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "medsl_matched": pd.Series([True], dtype="boolean"),
            }
        ),
    )

    res = emit_catalog_odcs_contracts(
        data_dir, out_dir=out_dir, strict_lineage=True, strict_quality_columns=False
    )
    orig_manifest = res["manifest"]
    orig_lineage = json.loads((out_dir / "lineage.json").read_text(encoding="utf-8"))
    orig_proj = json.loads((out_dir / "project.ddk.json").read_text(encoding="utf-8"))
    geo_prod_path = out_dir / "products" / "eavs-geographic-reference.odps.json"
    orig_prod = json.loads(geo_prod_path.read_text(encoding="utf-8"))
    assert assert_catalog_odcs_parity(data_dir, odcs_dir=out_dir, strict_lineage=True)["ok"] is True

    def _write_tampered_lineage(lin_doc: dict[str, object], *, recompute_sha: bool = True) -> None:
        lp = out_dir / "lineage.json"
        lp.write_text(json.dumps(lin_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        m_doc = copy.deepcopy(orig_manifest)
        if recompute_sha:
            m_doc["lineage_sha256"] = file_sha256(lp)
        (out_dir / "manifest.json").write_text(
            json.dumps(m_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

    def _rebuild_edges(lin_doc: dict[str, object]) -> None:
        ds_list = lin_doc["datasets"]
        assert isinstance(ds_list, list)
        known = {d["dataset_id"] for d in ds_list}
        edges = []
        dangling = []
        for d in ds_list:
            for ref in d["derived_from"]:
                if ref["kind"] == "local_dataset":
                    if ref["dataset_id"] not in known:
                        dangling.append(
                            {
                                "dataset_id": d["dataset_id"],
                                "missing_upstream_dataset_id": ref["dataset_id"],
                            }
                        )
                    edges.append(
                        {
                            "from_id": ref["dataset_id"],
                            "from_kind": "local_dataset",
                            "to_dataset_id": d["dataset_id"],
                            "to_origin": d["origin"],
                            "to_role": d["role"],
                        }
                    )
                else:
                    edges.append(
                        {
                            "from_id": ref["source"],
                            "from_kind": "external_upstream",
                            "from_origin": ref["upstream_origin"],
                            "to_dataset_id": d["dataset_id"],
                            "to_origin": d["origin"],
                            "to_role": d["role"],
                        }
                    )
        dangling.sort(key=lambda x: (x["dataset_id"], x["missing_upstream_dataset_id"]))
        edges.sort(key=lambda e: (e["to_dataset_id"], e["from_kind"], e["from_id"]))
        lin_doc["dangling_local_refs"] = dangling
        lin_doc["edges"] = edges

    # 1. Direct 2-node cycle (even with recomputed edges & lineage_sha256!) fails closed.
    cyc = copy.deepcopy(orig_lineage)
    by_id = {d["dataset_id"]: d for d in cyc["datasets"]}
    by_id["eavs_dim_state"]["derived_from"].append(
        {"kind": "local_dataset", "dataset_id": "eavs_cleaned_timeseries"}
    )
    _rebuild_edges(cyc)
    assert any("cycle" in e.lower() for e in verify_lineage_sidecar(cyc))
    _write_tampered_lineage(cyc, recompute_sha=True)
    rep_cyc = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_cyc["ok"] is False
    assert any("cycle" in e.lower() for e in rep_cyc["graph_topology_errors"])

    # 2. Layer inversion (derived -> application) fails closed even with recomputed SHA-256.
    inv = copy.deepcopy(orig_lineage)
    inv_by_id = {d["dataset_id"]: d for d in inv["datasets"]}
    [state_rates] = [d for d in inv["datasets"] if d["table_name"] == "state_rates"]
    state_rates["role"] = "application"
    inv_by_id["eavs_cleaned_timeseries"]["derived_from"].append(
        {"kind": "local_dataset", "dataset_id": state_rates["dataset_id"]}
    )
    _rebuild_edges(inv)
    _write_tampered_lineage(inv, recompute_sha=True)
    rep_inv = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_inv["ok"] is False
    assert any("layer inversion" in e.lower() for e in rep_inv["graph_topology_errors"])

    # 3. Port inversion (inputPort -> outputPort) fails closed even with recomputed SHA-256.
    pinv = copy.deepcopy(orig_lineage)
    pinv_by_id = {d["dataset_id"]: d for d in pinv["datasets"]}
    pinv_by_id["eavs_external_state_cvap_1yr"]["derived_from"].append(
        {"kind": "local_dataset", "dataset_id": "eavs_dim_state"}
    )
    _rebuild_edges(pinv)
    _write_tampered_lineage(pinv, recompute_sha=True)
    rep_pinv = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_pinv["ok"] is False
    assert any("port inversion" in e.lower() for e in rep_pinv["graph_topology_errors"])

    # 4. Tampered summary edges: [] (with recomputed SHA-256!) fails closed.
    bad_edges = copy.deepcopy(orig_lineage)
    bad_edges["edges"] = []
    _write_tampered_lineage(bad_edges, recompute_sha=True)
    rep_edges = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_edges["ok"] is False
    assert any("edges do not match" in e for e in rep_edges["graph_topology_errors"])

    # 5. Dangling local ref fails closed in emit(strict_lineage=True) & parity (recomputed SHA).
    dang = copy.deepcopy(orig_lineage)
    dang_by_id = {d["dataset_id"]: d for d in dang["datasets"]}
    dang_by_id["eavs_cleaned_timeseries"]["derived_from"].append(
        {"kind": "local_dataset", "dataset_id": "nonexistent_upstream_table"}
    )
    _rebuild_edges(dang)
    _write_tampered_lineage(dang, recompute_sha=True)
    rep_dang = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_dang["ok"] is False
    assert any("dangling" in e.lower() for e in rep_dang["graph_topology_errors"])

    partial_dir = tmp_path / "partial_data"
    write_parquet_atomic(ts_df, partial_dir / "cleaned" / "timeseries.parquet")
    with pytest.raises(ValueError, match="dangling"):
        emit_catalog_odcs_contracts(
            partial_dir,
            out_dir=tmp_path / "partial_odcs",
            strict_lineage=True,
            strict_quality_columns=False,
        )

    # 6. Incomplete coverage (< 100% of derived/application/evidence) fails closed.
    unreg_dir = tmp_path / "unreg_data"
    write_parquet_atomic(base_df, unreg_dir / "cleaned" / "unregistered_derived.parquet")
    with pytest.raises(ValueError, match="requires non-empty derived_from"):
        emit_catalog_odcs_contracts(unreg_dir, out_dir=tmp_path / "unreg_odcs", strict_lineage=True)

    # 7. Missing lineage_sha256 in manifest.json fails closed.
    _write_tampered_lineage(orig_lineage, recompute_sha=True)
    no_sha_manifest = copy.deepcopy(orig_manifest)
    no_sha_manifest.pop("lineage_sha256", None)
    (out_dir / "manifest.json").write_text(
        json.dumps(no_sha_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    rep_nosha = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_nosha["ok"] is False
    assert any("lineage_sha256" in e for e in rep_nosha["graph_topology_errors"])

    # 8. Invalid project.ddk.json role/origin/model entry fails closed.
    (out_dir / "manifest.json").write_text(
        json.dumps(orig_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    bad_proj = copy.deepcopy(orig_proj)
    bad_proj["artifacts"]["state-rates"]["origin"] = "model"
    (out_dir / "project.ddk.json").write_text(
        json.dumps(bad_proj, indent=2) + "\n", encoding="utf-8"
    )
    rep_proj = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_proj["ok"] is False
    assert any("missing required 'model'" in e for e in rep_proj["graph_topology_errors"])

    # Restore valid project.ddk.json and confirm ODPS product mismatch also fails.
    (out_dir / "project.ddk.json").write_text(
        json.dumps(orig_proj, indent=2) + "\n", encoding="utf-8"
    )
    bad_prod = copy.deepcopy(orig_prod)
    bad_prod["inputPorts"] = []
    geo_prod_path.write_text(json.dumps(bad_prod, indent=2) + "\n", encoding="utf-8")
    rep_prod = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_prod["ok"] is False
    assert any("inputPorts" in e and "mismatch" in e for e in rep_prod["graph_topology_errors"])


def test_verify_lineage_sidecar_rejects_forged_optional_and_non_bool_optional() -> None:
    """Forged optional=True on required registry edge and non-bool optional fail closed."""
    from companions.odcs import (
        _normalize_derived_from,
        verify_lineage_sidecar,
    )

    with pytest.raises(ValueError, match="must be bool"):
        _normalize_derived_from(
            [{"kind": "local_dataset", "dataset_id": "eavs_cleaned_timeseries", "optional": "yes"}]
        )
    with pytest.raises(ValueError, match="must be bool"):
        _normalize_derived_from(
            [{"kind": "local_dataset", "dataset_id": "eavs_cleaned_timeseries", "optional": 1}]
        )

    forged = {
        "dataset_count": 1,
        "datasets_requiring_lineage_count": 1,
        "datasets_with_lineage_count": 1,
        "model_count": 0,
        "role_counts": {"application": 1},
        "origin_counts": {"rule": 1},
        "dangling_local_refs": [],
        "omitted_optional_local_refs": [
            {
                "dataset_id": "eavs_dim_state",
                "missing_upstream_dataset_id": "eavs_cleaned_timeseries",
            }
        ],
        "edges": [
            {
                "from_id": "eavs_cleaned_timeseries",
                "from_kind": "local_dataset",
                "to_dataset_id": "eavs_dim_state",
                "to_origin": "rule",
                "to_role": "application",
            }
        ],
        "datasets": [
            {
                "dataset_id": "eavs_dim_state",
                "alias": "dim-state",
                "role": "application",
                "origin": "rule",
                "is_external_source": False,
                "derived_from": [
                    {
                        "kind": "local_dataset",
                        "dataset_id": "eavs_cleaned_timeseries",
                        "optional": True,
                    }
                ],
            }
        ],
    }
    errs = verify_lineage_sidecar(forged, require_complete_lineage=True)
    assert any("not registered as optional" in e for e in errs), errs


def test_odcs_phase_a_fail_closed_guards(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject layer: machine tags, skipped companion imports, and corrupt project.ddk.json."""
    import companions
    from companions.odcs import (
        discover_registered_dataset_specs,
        discover_registered_dataset_specs_with_diagnostics,
        emit_catalog_odcs_contracts,
        verify_catalog_odcs_parity,
        verify_catalog_structural_invariants,
    )
    from eavs.io import file_sha256

    # 1. Skipped companion module import fails closed unless explicitly allowlisted.
    bad_entry = companions.CompanionModuleEntry(
        module="companions._definitely_missing_probe_mod",
        pillar="dimensions",
        tier="C",
        subdir="probe",
        description="Broken probe entry for fail-closed import test.",
    )
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "odcs"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ["2024|AL|0100100000|AUTAUGA COUNTY|1"],
                "Year": [2024],
                "State_Abbr": ["AL"],
                "FIPSCode": ["0100100000"],
                "Jurisdiction_Name": ["AUTAUGA COUNTY"],
                "regist_tot": [1000.0],
            }
        ),
        data_dir / "cleaned" / "timeseries.parquet",
    )
    with monkeypatch.context() as mp:
        mp.setattr(companions, "COMPANION_REGISTRY", (*companions.COMPANION_REGISTRY, bad_entry))
        with pytest.raises(RuntimeError, match=r"companions\._definitely_missing_probe_mod"):
            discover_registered_dataset_specs_with_diagnostics()
        with pytest.raises(RuntimeError, match=r"companions\._definitely_missing_probe_mod"):
            discover_registered_dataset_specs()
        with pytest.raises(RuntimeError, match=r"companions\._definitely_missing_probe_mod"):
            emit_catalog_odcs_contracts(data_dir, out_dir=out_dir, strict_quality_columns=False)

        # Explicit allowlist permits the skipped import and records diagnostics.
        res = emit_catalog_odcs_contracts(
            data_dir,
            out_dir=out_dir,
            strict_quality_columns=False,
            allowed_skipped_modules=("companions._definitely_missing_probe_mod",),
        )
        assert res["manifest"]["skipped_modules"][0]["module"] == (
            "companions._definitely_missing_probe_mod"
        )
        # verify_catalog_odcs_parity also fails closed on unallowlisted broken imports.
        with pytest.raises(RuntimeError, match=r"companions\._definitely_missing_probe_mod"):
            verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)

    assert verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)["ok"] is True

    # 2. Forbidden "layer:" machine tag fails verify_catalog_odcs_parity() even with valid sha256.
    manifest_path = out_dir / "manifest.json"
    orig_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    ts_entry = orig_manifest["contracts"][0]
    ts_contract_path = out_dir / ts_entry["contract_rel_path"]
    orig_contract_text = ts_contract_path.read_text(encoding="utf-8")
    tampered_contract = json.loads(orig_contract_text)
    tampered_contract["tags"] = [*tampered_contract.get("tags", []), "layer:source"]
    ts_contract_path.write_text(json.dumps(tampered_contract, indent=2) + "\n", encoding="utf-8")
    tampered_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    tampered_manifest["contracts"][0]["contract_sha256"] = file_sha256(ts_contract_path)
    manifest_path.write_text(json.dumps(tampered_manifest, indent=2) + "\n", encoding="utf-8")
    rep_tag = verify_catalog_odcs_parity(data_dir, odcs_dir=out_dir)
    assert rep_tag["ok"] is False
    assert any(
        "forbidden machine tags" in err and "layer:source" in err
        for errs in rep_tag["parity_errors"].values()
        for err in errs
    )

    # Restore contract & manifest before testing corrupt project.ddk.json.
    ts_contract_path.write_text(orig_contract_text, encoding="utf-8")
    manifest_path.write_text(json.dumps(orig_manifest, indent=2) + "\n", encoding="utf-8")

    # 3. Corrupt or non-object project.ddk.json fails closed in structural verifier.
    proj_path = out_dir / "project.ddk.json"
    proj_path.write_text("{corrupt json", encoding="utf-8")
    bad_json_errs = verify_catalog_structural_invariants(data_dir, odcs_dir=out_dir)
    assert "project.ddk.json" in bad_json_errs
    assert any("Malformed project.ddk.json" in e for e in bad_json_errs["project.ddk.json"])

    proj_path.write_text("[]", encoding="utf-8")
    bad_type_errs = verify_catalog_structural_invariants(data_dir, odcs_dir=out_dir)
    assert "project.ddk.json" in bad_type_errs
    assert any("expected object" in e for e in bad_type_errs["project.ddk.json"])


def test_verify_lineage_sidecar_rejects_duplicates_and_internal_source_record() -> None:
    """F8: reject duplicate derived_from/edges and source_record with is_external_source=False."""
    from companions.odcs import verify_lineage_sidecar

    def _base_doc() -> dict[str, object]:
        return {
            "dataset_count": 2,
            "model_dataset_count": 0,
            "datasets_requiring_lineage_count": 1,
            "datasets_with_lineage_count": 1,
            "role_counts": {"derived": 1, "source_record": 1},
            "origin_counts": {"publisher": 1, "rule": 1},
            "dangling_local_refs": [],
            "omitted_optional_local_refs": [],
            "edges": [
                {
                    "from_id": "src_ds",
                    "from_kind": "local_dataset",
                    "to_dataset_id": "der_ds",
                    "to_origin": "rule",
                    "to_role": "derived",
                },
                {
                    "from_id": "upstream_pub",
                    "from_kind": "external_upstream",
                    "from_origin": "publisher",
                    "to_dataset_id": "der_ds",
                    "to_origin": "rule",
                    "to_role": "derived",
                },
            ],
            "datasets": [
                {
                    "dataset_id": "src_ds",
                    "alias": "src-ds",
                    "role": "source_record",
                    "origin": "publisher",
                    "is_external_source": True,
                    "derived_from": [],
                },
                {
                    "dataset_id": "der_ds",
                    "alias": "der-ds",
                    "role": "derived",
                    "origin": "rule",
                    "is_external_source": False,
                    "derived_from": [
                        {"kind": "local_dataset", "dataset_id": "src_ds"},
                        {
                            "kind": "external_upstream",
                            "source": "upstream_pub",
                            "upstream_origin": "publisher",
                        },
                    ],
                },
            ],
        }

    # Baseline clean document passes with odps_products=None.
    clean = _base_doc()
    clean["edges"] = sorted(
        clean["edges"],  # type: ignore[arg-type]
        key=lambda e: (str(e["to_dataset_id"]), str(e["from_kind"]), str(e["from_id"])),
    )
    assert verify_lineage_sidecar(clean, require_complete_lineage=True) == []

    # Tamper 1: duplicate local_dataset + external_upstream entries mirrored in edges.
    dup_doc = _base_doc()
    dup_doc["datasets"][1]["derived_from"].extend(  # type: ignore[index]
        [
            {"kind": "local_dataset", "dataset_id": "src_ds"},
            {
                "kind": "external_upstream",
                "source": "upstream_pub",
                "upstream_origin": "publisher",
            },
        ]
    )
    dup_doc["edges"] = sorted(
        [*dup_doc["edges"], *dup_doc["edges"]],  # type: ignore[operator]
        key=lambda e: (str(e["to_dataset_id"]), str(e["from_kind"]), str(e["from_id"])),
    )
    dup_errs = verify_lineage_sidecar(dup_doc, require_complete_lineage=True)
    assert any("duplicate derived_from entry ('local_dataset', 'src_ds')" in e for e in dup_errs)
    assert any(
        "duplicate derived_from entry ('external_upstream', 'upstream_pub')" in e for e in dup_errs
    )
    assert any("duplicate edge entry" in e for e in dup_errs)

    # Tamper 2: role='source_record' with is_external_source=False fails without odps_products.
    bad_src = _base_doc()
    bad_src["edges"] = sorted(
        bad_src["edges"],  # type: ignore[arg-type]
        key=lambda e: (str(e["to_dataset_id"]), str(e["from_kind"]), str(e["from_id"])),
    )
    bad_src["datasets"][0]["is_external_source"] = False  # type: ignore[index]
    src_errs = verify_lineage_sidecar(bad_src, require_complete_lineage=True)
    assert any("role='source_record' requires is_external_source=True" in e for e in src_errs), (
        src_errs
    )

    # Sanity: derived + third_party + is_external_source=True remains valid.
    ext_der = _base_doc()
    ext_der["edges"] = sorted(
        ext_der["edges"],  # type: ignore[arg-type]
        key=lambda e: (str(e["to_dataset_id"]), str(e["from_kind"]), str(e["from_id"])),
    )
    ext_der["datasets"][0]["role"] = "derived"  # type: ignore[index]
    ext_der["datasets"][0]["origin"] = "third_party"  # type: ignore[index]
    ext_der["datasets"][0]["derived_from"] = [  # type: ignore[index]
        {"kind": "external_upstream", "source": "third_party_src", "upstream_origin": "third_party"}
    ]
    ext_der["edges"].append(  # type: ignore[attr-defined]
        {
            "from_id": "third_party_src",
            "from_kind": "external_upstream",
            "from_origin": "third_party",
            "to_dataset_id": "src_ds",
            "to_origin": "third_party",
            "to_role": "derived",
        }
    )
    ext_der["edges"] = sorted(
        ext_der["edges"],  # type: ignore[arg-type]
        key=lambda e: (str(e["to_dataset_id"]), str(e["from_kind"]), str(e["from_id"])),
    )
    ext_der["datasets_requiring_lineage_count"] = 2
    ext_der["datasets_with_lineage_count"] = 2
    ext_der["role_counts"] = {"derived": 2}
    ext_der["origin_counts"] = {"rule": 1, "third_party": 1}
    assert verify_lineage_sidecar(ext_der, require_complete_lineage=True) == []
