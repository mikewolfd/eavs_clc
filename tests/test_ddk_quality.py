"""Tests for declarative ODCS quality rules and DDK SQL counter execution."""

from __future__ import annotations

import importlib.util
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.ddk_descriptor import build_descriptor
from companions.ddk_quality import (
    _duckdb_cli_run_script,
    _duckdb_cli_run_tagged_batch,
    _parse_duckdb_cli_json_stream,
    _resolve_docspec_binary,
    _rewrite_right_anti_join_for_duckdb,
    compile_catalog_join_metrics,
    compile_contract_quality_counters,
    evaluate_catalog_quality,
    evaluate_parquet_quality,
)
from companions.odcs import (
    CORE_DATASET_SPECS,
    DatasetSpec,
    _quality_rule_referenced_columns,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
    emit_catalog_odcs_contracts,
)
from eavs.config import resolve_data_dir
from eavs.io import apply_arrow_schema, write_parquet_atomic


def _require_ddk_quality_env() -> bool:
    return os.environ.get("EAVS_REQUIRE_DDK_QUALITY", "").strip() == "1"


def _missing_ddk_catalog_checks(project: dict, report_or_checks: dict | list[dict]) -> set[str]:
    checks = (
        report_or_checks.get("checks") or ()
        if isinstance(report_or_checks, dict)
        else report_or_checks
    )
    try:
        from ddk.conformance import missing_catalog_check_ids
    except ImportError:
        expected = {f"core.documents/DDK-SYNTAX-002/{key}" for key in project["artifacts"]} | {
            f"catalog.relationships/DDK-CATALOG-004/{rel['id']}"
            for rel in project["catalog"]["relationships"]
        }
        return expected - {check["id"] for check in checks if check["status"] == "passed"}
    return missing_catalog_check_ids(project, checks)


def _has_ddk_counters() -> bool:
    try:
        return (
            importlib.util.find_spec("ddk") is not None
            and importlib.util.find_spec("ddk.odcs_sql_counters") is not None
        )
    except ModuleNotFoundError:
        return False


def _available_duckdb_engines() -> list[str]:
    engines: list[str] = []
    if importlib.util.find_spec("duckdb") is not None:
        engines.append("duckdb-python")
    if shutil.which("duckdb"):
        engines.append("duckdb-cli")
    return engines


def _require_ddk_and_duckdb() -> str:
    if not _has_ddk_counters():
        msg = "ddk.odcs_sql_counters not installed / not on PYTHONPATH"
        if _require_ddk_quality_env():
            pytest.fail(f"EAVS_REQUIRE_DDK_QUALITY=1: {msg}")
        pytest.skip(msg)
    engines = _available_duckdb_engines()
    if not engines:
        msg = "Neither duckdb Python package nor duckdb CLI is available"
        if _require_ddk_quality_env():
            pytest.fail(f"EAVS_REQUIRE_DDK_QUALITY=1: {msg}")
        pytest.skip(msg)
    return engines[0]


def _run_ddk_validate(project_path: Path, tmp_path: Path) -> dict:
    """Run ``ddk check`` and ``ddk catalog`` using an environment with full DDK deps."""
    ddk_bin = shutil.which("ddk")
    if ddk_bin:
        cmd_prefix = [ddk_bin]
    elif importlib.util.find_spec("blake3") is not None:
        cmd_prefix = [sys.executable, "-m", "ddk"]
    else:
        candidates = [
            Path.home() / "Work" / "data-design-kit" / ".venv" / "bin" / "python",
            Path.home() / "Work" / "spicy-stack" / "spicy-regs" / ".venv" / "bin" / "python",
        ]
        py_bin = next((c for c in candidates if c.is_file()), None)
        if py_bin is None:
            msg = "DDK CLI / blake3 dependency unavailable in active environment"
            if _require_ddk_quality_env():
                pytest.fail(f"EAVS_REQUIRE_DDK_QUALITY=1: {msg}")
            pytest.skip(msg)
        cmd_prefix = [str(py_bin), "-m", "ddk"]

    chk = subprocess.run(
        [*cmd_prefix, "check", str(project_path), "--format", "json"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert chk.returncode == 0, f"ddk check failed:\n{chk.stdout[:800]}\n{chk.stderr[:800]}"

    cat_out = tmp_path / "ddk_catalog_check"
    cat = subprocess.run(
        [*cmd_prefix, "catalog", str(project_path), "--output", str(cat_out), "--format", "json"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cat.returncode == 0, f"ddk catalog failed:\n{cat.stdout[:800]}\n{cat.stderr[:800]}"
    report = json.loads(cat.stdout)
    assert report.get("decision") == "passed", report
    assert report.get("operationalErrors") == [], report

    project = json.loads(project_path.read_text(encoding="utf-8"))
    missing = _missing_ddk_catalog_checks(project, report)
    assert not missing, f"Missing passing catalog checks: {sorted(missing)}"
    non_passed = [
        {"id": c.get("id"), "status": c.get("status")}
        for c in (report.get("checks") or ())
        if c.get("status") != "passed"
    ]
    assert non_passed == [], f"Unexpected non-passed catalog checks: {non_passed}"
    return report


def _synthetic_contract_and_schema() -> tuple[pa.Schema, dict]:
    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("county_fips_2022", pa.string(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("invoice_code", pa.string(), nullable=True),
            pa.field("status", pa.string(), nullable=False),
            pa.field("rate", pa.float64(), nullable=True),
            pa.field("margin_ratio", pa.float64(), nullable=True),
            pa.field("tags", pa.list_(pa.string()), nullable=True),
        ]
    )
    spec = DatasetSpec(
        dataset_id="synthetic_quality_test",
        table_name="synthetic_quality_test",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022"),
        unique_keys=(("invoice_code",),),
        column_constraints={
            "Year": {
                "minimum": 2004,
                "maximum": 2030,
                "quality": [
                    {
                        "id": "year-even-prop",
                        "type": "sql",
                        "query": "SELECT COUNT(*) FROM ${object} WHERE (${property} % 2) <> 0",
                        "mustBe": 0,
                    }
                ],
            },
            "State_Abbr": {"minLength": 2, "maxLength": 2},
            "status": {"enum": ("ok", "warn", "gated")},
            "rate": {"minimum": 0.0, "maximum": 1.0},
            "margin_ratio": {"exclusiveMinimum": 0.0, "exclusiveMaximum": 1.0},
            "tags": {"minItems": 1, "maxItems": 2, "uniqueItems": True},
        },
        quality=(
            {
                "id": "no-gated-high-rate",
                "type": "sql",
                "query": (
                    'SELECT COUNT(*) FROM ${object} WHERE "status" = \'gated\' AND "rate" > 0.5'
                ),
                "mustBe": 0,
            },
            {
                "id": "max-five-rows",
                "metric": "rowCount",
                "mustBeLessOrEqualTo": 5,
            },
        ),
        description="Synthetic contract covering every DDK ODCS zero-counter rule class.",
    )
    contract = build_odcs_contract(schema, spec)
    assert_odcs_arrow_parity(schema, contract)
    return schema, contract


def test_dataset_spec_quality_validation_fails_closed() -> None:
    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("rate", pa.float64(), nullable=True),
        ]
    )
    base = dict(
        dataset_id="bad_spec",
        table_name="bad_spec",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
    )

    with pytest.raises(ValueError, match="column_constraints missing columns"):
        build_odcs_contract(
            schema,
            DatasetSpec(**base, column_constraints={"missing": {"minimum": 0}}),
        )

    with pytest.raises(ValueError, match="unknown column_constraints key"):
        build_odcs_contract(schema, DatasetSpec(**base, column_constraints={"rate": {"bogus": 1}}))

    with pytest.raises(ValueError, match="exceeds maximum"):
        build_odcs_contract(
            schema,
            DatasetSpec(**base, column_constraints={"rate": {"minimum": 2.0, "maximum": 1.0}}),
        )

    with pytest.raises(ValueError, match="minLength .* exceeds maxLength"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                **base,
                column_constraints={"State_Abbr": {"minLength": 3, "maxLength": 2}},
            ),
        )

    with pytest.raises(ValueError, match="conflicts with concept pattern"):
        build_odcs_contract(
            schema,
            DatasetSpec(**base, column_constraints={"State_Abbr": {"pattern": r"^[a-z]{2}$"}}),
        )

    with pytest.raises(ValueError, match="duplicate value"):
        build_odcs_contract(
            schema, DatasetSpec(**base, column_constraints={"State_Abbr": {"enum": ("VA", "VA")}})
        )

    with pytest.raises(ValueError, match="StableId"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                **base,
                quality=(
                    {
                        "id": "bad.id/with slash",
                        "type": "sql",
                        "query": "SELECT 0",
                        "mustBe": 0,
                    },
                ),
            ),
        )

    with pytest.raises(ValueError, match="comparison operator"):
        build_odcs_contract(
            schema,
            DatasetSpec(**base, quality=({"id": "no-op", "type": "sql", "query": "SELECT 0"},)),
        )


def test_enum_emits_rfc0033_objects_and_validates_with_ddk(tmp_path: Path) -> None:
    schema, contract = _synthetic_contract_and_schema()
    props = {p["name"]: p for p in contract["schema"][0]["properties"]}
    assert props["status"]["enum"] == [{"value": "ok"}, {"value": "warn"}, {"value": "gated"}]
    assert props["rate"]["logicalTypeOptions"] == {"format": "f64", "minimum": 0.0, "maximum": 1.0}
    assert props["State_Abbr"]["logicalTypeOptions"]["minLength"] == 2
    assert props["State_Abbr"]["logicalTypeOptions"]["maxLength"] == 2
    assert props["State_Abbr"]["logicalTypeOptions"]["pattern"] == r"^[A-Z]{2}$"
    assert len(contract["schema"][0]["quality"]) == 2
    assert_odcs_arrow_parity(schema, contract)

    if _require_ddk_quality_env() and not _has_ddk_counters():
        pytest.fail("EAVS_REQUIRE_DDK_QUALITY=1 requires ddk.odcs_sql_counters.")
    if _has_ddk_counters():
        compiled = compile_contract_quality_counters(contract)
        assert compiled["unmapped"] == [], compiled["unmapped"]
        rule_ids = {r["id"] for r in compiled["rules"]}
        assert {"status:enum", "rate:minimum", "rate:maximum", "State_Abbr:pattern"}.issubset(
            rule_ids
        )
        contract_path = tmp_path / "synthetic.odcs.json"
        contract_path.write_text(json.dumps(contract), encoding="utf-8")
        product_path = tmp_path / "synthetic.odps.json"
        product_path.write_text(
            json.dumps(
                {
                    "apiVersion": "v1.1.0",
                    "kind": "DataProduct",
                    "id": "urn:eavs-clc:test:rfc0033-enum:product",
                    "version": "1.0.0",
                    "name": "Synthetic RFC 0033 Enum Test",
                    "status": "active",
                    "description": {"purpose": "Validate RFC 0033 enum objects in DDK."},
                    "team": {
                        "name": "eavs_clc maintainers",
                        "members": [{"username": "eavs-clc-maintainers", "role": "owner"}],
                    },
                    "outputPorts": [
                        {
                            "name": "synthetic",
                            "version": "1.0.0",
                            "contractId": contract["id"],
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        project_path = tmp_path / "project.ddk.json"
        project_path.write_text(
            json.dumps(
                {
                    "specVersion": "0.1",
                    "kind": "project",
                    "id": "urn:eavs-clc:test:rfc0033-enum",
                    "version": "1.0.0",
                    "imports": {},
                    "requiredChecks": [
                        "core.documents",
                        "core.references",
                        "core.datasets",
                        "core.policies",
                    ],
                    "catalog": {
                        "id": "urn:eavs-clc:test:rfc0033-enum:catalog",
                        "ports": [
                            {
                                "product": "synthetic-product",
                                "port": "synthetic",
                                "direction": "output",
                                "version": "1.0.0",
                                "dataset": "synthetic",
                            }
                        ],
                        "relationships": [],
                    },
                    "artifacts": {
                        "synthetic": {
                            "kind": "dataset",
                            "catalogId": "urn:eavs-clc:test:rfc0033-enum:dataset",
                            "path": contract_path.name,
                            "object": contract["schema"][0]["name"],
                            "role": "derived",
                            "origin": "rule",
                        },
                        "synthetic-product": {
                            "kind": "product",
                            "path": product_path.name,
                        },
                    },
                }
            ),
            encoding="utf-8",
        )
        _run_ddk_validate(project_path, tmp_path)


def test_compiled_counters_catch_every_violation_kind(tmp_path: Path) -> None:
    engine = _require_ddk_and_duckdb()
    schema, contract = _synthetic_contract_and_schema()
    compiled = compile_contract_quality_counters(contract)
    assert compiled["unmapped"] == []

    # 1. Empty 0-row table passes with integer zeros.
    empty_pq = tmp_path / "empty.parquet"
    pq.write_table(pa.Table.from_pylist([], schema=schema), empty_pq)
    empty_rep = evaluate_parquet_quality(empty_pq, contract, engine=engine)
    assert empty_rep["decision"] == "passed", empty_rep
    assert empty_rep["rules_failed"] == 0
    assert empty_rep["unmapped_count"] == 0

    # 2. Clean table passes on ALL available DuckDB engines (Python + CLI when both present).
    clean_pq = tmp_path / "clean.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "51013",
                    "State_Abbr": "VA",
                    "invoice_code": "INV-1",
                    "status": "ok",
                    "rate": 0.5,
                    "margin_ratio": 0.25,
                    "tags": ["a", "b"],
                },
                {
                    "Year": 2022,
                    "county_fips_2022": "09110",
                    "State_Abbr": "CT",
                    "invoice_code": "INV-2",
                    "status": "gated",
                    "rate": 0.2,
                    "margin_ratio": 0.75,
                    "tags": ["c"],
                },
            ],
            schema=schema,
        ),
        clean_pq,
    )
    for eng in _available_duckdb_engines():
        rep = evaluate_parquet_quality(clean_pq, contract, engine=eng)
        assert rep["decision"] == "passed", (eng, rep)
        assert rep["rules_checked"] > 10
        assert rep["rules_passed"] == rep["rules_checked"]
        assert rep["rules_failed"] == 0

    # 3. Corrupted table triggers exact bad-row counts across every rule class.
    # Use a nullable Arrow schema to simulate a drifted Parquet violating required=True.
    nullable_schema = pa.schema([pa.field(f.name, f.type, nullable=True) for f in schema])
    bad_pq = tmp_path / "bad.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "51013",
                    "State_Abbr": "VA",
                    "invoice_code": "INV-DUP",
                    "status": "gated",
                    "rate": 0.8,  # violates no-gated-high-rate
                    "margin_ratio": 1.0,  # violates exclusiveMaximum
                    "tags": [],  # violates minItems
                },
                {
                    "Year": 2024,
                    "county_fips_2022": "51013",  # duplicate composite PK
                    "State_Abbr": "VA",
                    "invoice_code": "INV-DUP",  # duplicate unique col
                    "status": "ok",
                    "rate": -0.1,  # violates minimum
                    "margin_ratio": 0.0,  # violates exclusiveMinimum
                    "tags": ["dup", "dup"],  # violates uniqueItems
                },
                {
                    "Year": 2023,  # violates year-even-prop
                    "county_fips_2022": "9999X",  # violates county-fips-2022 pattern
                    "State_Abbr": "VIR",  # violates pattern & maxLength
                    "invoice_code": "INV-3",
                    "status": "invalid",  # violates enum
                    "rate": 1.5,  # violates maximum
                    "margin_ratio": 0.5,
                    "tags": ["x", "y", "z"],  # violates maxItems
                },
                {
                    "Year": None,  # violates required
                    "county_fips_2022": "01001",
                    "State_Abbr": "AL",
                    "invoice_code": "INV-4",
                    "status": "ok",
                    "rate": 0.5,
                    "margin_ratio": 0.5,
                    "tags": ["ok"],
                },
                {
                    "Year": 2020,
                    "county_fips_2022": "06001",
                    "State_Abbr": "CA",
                    "invoice_code": "INV-5",
                    "status": "ok",
                    "rate": 0.5,
                    "margin_ratio": 0.5,
                    "tags": ["ok"],
                },
                {
                    "Year": 2020,
                    "county_fips_2022": "48201",
                    "State_Abbr": "TX",
                    "invoice_code": "INV-6",
                    "status": "ok",
                    "rate": 0.5,
                    "margin_ratio": 0.5,
                    "tags": ["ok"],
                },
            ],
            schema=nullable_schema,
        ),
        bad_pq,
    )
    bad_rep = evaluate_parquet_quality(bad_pq, contract, engine=engine)
    assert bad_rep["decision"] == "failed"
    by_rule = {r["id"]: r["observed"] for r in bad_rep["datasets"][0]["results"]}
    assert by_rule["Year:required"] == 1
    assert by_rule["year-even-prop"] == 1
    assert by_rule["county_fips_2022:pattern"] == 1
    assert by_rule["State_Abbr:pattern"] == 1
    assert by_rule["State_Abbr:maxLength"] == 1
    assert by_rule["invoice_code:unique"] == 1
    assert by_rule["status:enum"] == 1
    assert by_rule["rate:minimum"] == 1
    assert by_rule["rate:maximum"] == 1
    assert by_rule["margin_ratio:exclusiveMinimum"] == 1
    assert by_rule["margin_ratio:exclusiveMaximum"] == 1
    assert by_rule["tags:minItems"] == 1
    assert by_rule["tags:maxItems"] == 1
    assert by_rule["tags:uniqueItems"] == 1
    assert by_rule["primary_key:unique"] == 1
    assert by_rule["no-gated-high-rate"] == 1
    assert by_rule["max-five-rows"] == 1


def test_unmapped_rule_fails_closed(tmp_path: Path) -> None:
    engine = _require_ddk_and_duckdb()
    schema = pa.schema([pa.field("State_Abbr", pa.string(), nullable=False)])
    spec = DatasetSpec(
        dataset_id="unmapped_test",
        table_name="unmapped_test",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("State_Abbr",),
        quality=(
            {
                "id": "ext-custom",
                "type": "custom",
                "engine": "external",
                "implementation": "x",
            },
        ),
    )
    contract = build_odcs_contract(schema, spec)
    pq_path = tmp_path / "u.parquet"
    pq.write_table(pa.table({"State_Abbr": ["VA"]}), pq_path)

    rep = evaluate_parquet_quality(pq_path, contract, engine=engine)
    assert rep["decision"] == "failed"
    assert rep["unmapped_count"] == 1
    assert rep["violations"][0]["kind"] == "unmapped"
    assert rep["violations"][0]["rule_id"] == "ext-custom"


def test_join_metrics_compilation_and_orphan_detection(tmp_path: Path) -> None:
    engine = _require_ddk_and_duckdb()
    data_dir = tmp_path / "data"
    odcs_dir = tmp_path / "odcs"

    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["VA", "CT"], dtype="string"),
                "state_fips": pd.Series(["51", "09"], dtype="string"),
                "state_full": pd.Series(["Virginia", "Connecticut"], dtype="string"),
                "ocd_id": pd.Series(
                    [
                        "ocd-division/country:us/state:va",
                        "ocd-division/country:us/state:ct",
                    ],
                    dtype="string",
                ),
                "is_territory": pd.Series([False, False], dtype="bool"),
                "eavs_reporting_grain": pd.Series(["county", "municipality"], dtype="string"),
                "admin_authority_grain": pd.Series(["county", "municipality"], dtype="string"),
                "has_county_election_admin": pd.Series([True, False], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_state.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "year": pd.Series([2024, 2024], dtype="int64"),
                "medsl_join_fips": pd.Series(["51013", "09110"], dtype="string"),
                "state_po": pd.Series(["VA", "CT"], dtype="string"),
                "county_name": pd.Series(["ARLINGTON", "CAPITOL"], dtype="string"),
                "medsl_unit_count": pd.Series([1, 1], dtype="int64"),
                "dem_votes": pd.Series([100.0, 200.0], dtype="float64"),
                "rep_votes": pd.Series([50.0, 100.0], dtype="float64"),
                "other_votes": pd.Series([0.0, 0.0], dtype="float64"),
                "total_pres_votes": pd.Series([150.0, 300.0], dtype="float64"),
                "top_candidate_votes": pd.Series([100.0, 200.0], dtype="float64"),
                "runner_up_votes": pd.Series([50.0, 100.0], dtype="float64"),
                "margin_votes": pd.Series([50.0, 100.0], dtype="float64"),
                "margin_pct": pd.Series([50.0 / 150.0, 100.0 / 300.0], dtype="float64"),
                "medsl_blanks_folded_into_other_flag": pd.Series([False, False], dtype="bool"),
            }
        ),
        data_dir / "external/medsl/medsl_countypres_clean.parquet",
    )
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)
    project = json.loads((odcs_dir / "project.ddk.json").read_text(encoding="utf-8"))
    compiled_joins = compile_catalog_join_metrics(project)
    assert len(compiled_joins["relationships"]) >= 1
    assert "RIGHT ANTI JOIN" in compiled_joins["queries"][0]["sql"]
    rewritten = _rewrite_right_anti_join_for_duckdb(compiled_joins["queries"][0]["sql"])
    assert "ANTI JOIN" in rewritten and "RIGHT ANTI JOIN" not in rewritten

    clean_rep = evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine=engine)
    assert clean_rep["decision"] == "passed", clean_rep
    assert any(
        j["status"] == "passed" and j["unmatched_rows"] == 0 for j in clean_rep["join_metrics"]
    )

    # Corrupt state_po to create an orphan FK -> default evaluate_catalog_quality must fail closed!
    orphan_df = pd.read_parquet(data_dir / "external/medsl/medsl_countypres_clean.parquet")
    orphan_df.loc[0, "state_po"] = "ZZ"
    write_parquet_atomic(orphan_df, data_dir / "external/medsl/medsl_countypres_clean.parquet")
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)

    bad_rep = evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine=engine)
    assert bad_rep["decision"] == "failed"
    assert any(v["kind"] == "join_orphan" and v["observed"] == 1 for v in bad_rep["violations"])

    # CLI disables join checks cleanly when --no-include-join-metrics is passed (fails by default).
    cli_fail = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.ddk_quality",
            "--odcs-dir",
            str(odcs_dir),
            "--data-dir",
            str(data_dir),
            "--engine",
            engine,
        ],
        cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_fail.returncode == 1
    assert any(v["kind"] == "join_orphan" for v in json.loads(cli_fail.stdout)["violations"])

    cli_skip_joins = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.ddk_quality",
            "--odcs-dir",
            str(odcs_dir),
            "--data-dir",
            str(data_dir),
            "--engine",
            engine,
            "--no-include-join-metrics",
        ],
        cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_skip_joins.returncode == 0, cli_skip_joins.stderr
    skipped_rep = json.loads(cli_skip_joins.stdout)
    assert skipped_rep["decision"] == "passed"
    assert skipped_rep["join_metrics"] == []


def test_build_descriptor_run_quality_gates_and_cli(tmp_path: Path) -> None:
    engine = _require_ddk_and_duckdb()
    data_dir = tmp_path / "data"
    odcs_dir = tmp_path / "odcs"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "state_fips": pd.Series(["51"], dtype="string"),
                "state_full": pd.Series(["Virginia"], dtype="string"),
                "ocd_id": pd.Series(["ocd-division/country:us/state:va"], dtype="string"),
                "is_territory": pd.Series([False], dtype="bool"),
                "eavs_reporting_grain": pd.Series(["county"], dtype="string"),
                "admin_authority_grain": pd.Series(["county"], dtype="string"),
                "has_county_election_admin": pd.Series([True], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_state.parquet",
    )
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)

    # Validate emitted contract passes strict DDK check/catalog.
    _run_ddk_validate(odcs_dir / "project.ddk.json", tmp_path)

    http_calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        http_calls.append(request.url.path)
        rel = request.url.path.removeprefix("/data/")
        fp = data_dir / rel
        import hashlib

        raw = fp.read_bytes()
        return httpx.Response(
            200,
            headers={
                "content-length": str(len(raw)),
                "etag": f'"{hashlib.md5(raw).hexdigest()}"',
            },
        )

    transport = httpx.MockTransport(_handler)
    report_path = tmp_path / "out" / "ddk_quality_report.json"
    with httpx.Client(base_url="https://example.test", transport=transport) as client:
        desc = build_descriptor(
            data_dir,
            odcs_dir,
            base_url="https://example.test",
            client=client,
            run_quality_gates=True,
            quality_report_path=report_path,
            quality_engine=engine,
        )
    assert len(desc["tables"]) == 1
    assert report_path.is_file()
    assert json.loads(report_path.read_text(encoding="utf-8"))["decision"] == "passed"
    assert http_calls

    # Corrupt state_fips so pattern ^[0-9]{2}$ fails -> must fail closed before HTTP I/O!
    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "state_fips": pd.Series(["5X"], dtype="string"),
                "state_full": pd.Series(["Virginia"], dtype="string"),
                "ocd_id": pd.Series(["ocd-division/country:us/state:va"], dtype="string"),
                "is_territory": pd.Series([False], dtype="bool"),
                "eavs_reporting_grain": pd.Series(["county"], dtype="string"),
                "admin_authority_grain": pd.Series(["county"], dtype="string"),
                "has_county_election_admin": pd.Series([True], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_state.parquet",
    )
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)
    http_calls.clear()
    with httpx.Client(base_url="https://example.test", transport=transport) as client:
        with pytest.raises(ValueError, match="DDK ODCS quality gate failed"):
            build_descriptor(
                data_dir,
                odcs_dir,
                base_url="https://example.test",
                client=client,
                run_quality_gates=True,
                quality_report_path=report_path,
                quality_engine=engine,
            )
    assert http_calls == []
    failed_rep = json.loads(report_path.read_text(encoding="utf-8"))
    assert failed_rep["decision"] == "failed"
    assert failed_rep["violations"][0]["rule_id"] == "state_fips:pattern"

    # Verify standalone CLI exits 1 on failure.
    cli_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.ddk_quality",
            "--odcs-dir",
            str(odcs_dir),
            "--data-dir",
            str(data_dir),
            "--engine",
            engine,
        ],
        cwd=str(Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_proc.returncode == 1
    assert json.loads(cli_proc.stdout)["decision"] == "failed"


def test_missing_ddk_and_missing_engine_raise_clear_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = pa.schema([pa.field("State_Abbr", pa.string(), nullable=False)])
    contract = build_odcs_contract(
        schema,
        DatasetSpec(
            dataset_id="err_test",
            table_name="err_test",
            tier="A",
            origin="rule",
            entity_grain="voter_aggregate",
            primary_key=("State_Abbr",),
        ),
    )
    pq_path = tmp_path / "e.parquet"
    pq.write_table(pa.table({"State_Abbr": ["VA"]}), pq_path)

    monkeypatch.setitem(sys.modules, "ddk", None)
    monkeypatch.setitem(sys.modules, "ddk.odcs_sql_counters", None)
    with pytest.raises(ImportError, match="data-design-kit"):
        compile_contract_quality_counters(contract)

    monkeypatch.undo()
    has_ddk = _has_ddk_counters()
    if not has_ddk and _require_ddk_quality_env():
        pytest.fail("EAVS_REQUIRE_DDK_QUALITY=1 requires ddk.odcs_sql_counters.")
    if has_ddk:
        monkeypatch.setitem(sys.modules, "duckdb", None)
        monkeypatch.setattr(shutil, "which", lambda _cmd: None)
        monkeypatch.delenv("DDK_DOCSPEC_BINARY", raising=False)
        monkeypatch.delenv("DDK_DOCSPEC_BIN", raising=False)
        with pytest.raises(RuntimeError, match="No SQL quality engine available"):
            evaluate_parquet_quality(pq_path, contract, engine="auto")


def test_staged_catalog_contracts_compile_with_zero_unmapped() -> None:
    if not _has_ddk_counters():
        msg = "ddk.odcs_sql_counters not installed / not on PYTHONPATH"
        if _require_ddk_quality_env():
            pytest.fail(f"EAVS_REQUIRE_DDK_QUALITY=1: {msg}")
        pytest.skip(msg)
    env_stage = os.environ.get("DDK_STAGE_DIR", "").strip()
    stage_dir = (
        Path(env_stage)
        if env_stage
        else Path.home() / "Work" / "corpora" / "eavs_marts_and_odcs_2026_ddk_stage"
    )
    if not (stage_dir / "project.ddk.json").is_file():
        pytest.skip("Staged DDK catalog not present locally.")
    manifest = json.loads((stage_dir / "manifest.json").read_text(encoding="utf-8"))
    for entry in manifest["contracts"]:
        doc = json.loads((stage_dir / entry["contract_rel_path"]).read_text(encoding="utf-8"))
        compiled = compile_contract_quality_counters(doc)
        assert compiled["unmapped"] == [], (entry["table_name"], compiled["unmapped"])


@pytest.mark.real_data
def test_real_data_all_parquets_pass_ddk_quality_gates(tmp_path: Path) -> None:
    engine = _require_ddk_and_duckdb()
    data_dir = resolve_data_dir()
    if not (data_dir / "cleaned" / "timeseries.parquet").is_file():
        pytest.skip("Real built EAVS data not present in data_dir")

    odcs_dir = tmp_path / "real_odcs"
    emitted = emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)
    manifest = emitted["manifest"]
    assert manifest["contract_count"] >= len(CORE_DATASET_SPECS)
    assert set(CORE_DATASET_SPECS).issubset({e["table_name"] for e in manifest["contracts"]})

    # Every CORE_DATASET_SPECS table must retain 100% of its declared quality rules on real data!
    for entry in manifest["contracts"]:
        tname = entry["table_name"]
        if tname not in CORE_DATASET_SPECS:
            continue
        spec = CORE_DATASET_SPECS[tname]
        c_doc = json.loads((odcs_dir / entry["contract_rel_path"]).read_text(encoding="utf-8"))
        pq_path = data_dir / entry["parquet_rel_path"]
        direct = build_odcs_contract_from_parquet(pq_path, spec)
        assert len(c_doc["schema"][0].get("quality", ())) == len(
            direct["schema"][0].get("quality", ())
        ), f"Dropped table-level quality rule(s) on {tname}"
        emitted_props = {p["name"]: p for p in c_doc["schema"][0]["properties"]}
        direct_props = {p["name"]: p for p in direct["schema"][0]["properties"]}
        for col in spec.column_constraints:
            for field_key in ("enum", "logicalTypeOptions", "quality"):
                assert emitted_props[col].get(field_key) == direct_props[col].get(field_key), (
                    f"Constraint mismatch on {tname}.{col}.{field_key}"
                )

    # Validate the entire emitted real catalog passes strict DDK 3.2.0 check & catalog conformance!
    _run_ddk_validate(odcs_dir / "project.ddk.json", tmp_path)

    # Evaluate compiled DDK SQL zero-counters across ALL real Parquets (0 unmapped, 0 violations)!
    report = evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine=engine)
    assert report["unmapped_count"] == 0, report["violations"]
    assert report["rules_failed"] == 0, json.dumps(report["violations"], indent=2)[:2000]
    assert report["decision"] == "passed"
    assert report["tables_checked"] == manifest["contract_count"]
    assert report["rules_checked"] > 0


def test_p1_1_null_injection_fails_closed_on_nullable_schemas(tmp_path: Path) -> None:
    """NULLs in SQL-ruled columns fail closed even when Arrow Parquet fields are nullable=True."""
    engine = _require_ddk_and_duckdb()

    cases: list[tuple[str, pa.Schema, list[dict], tuple[str, str]]] = [
        (
            "timeseries",
            pa.schema(
                [
                    pa.field("eavs_row_id", pa.string(), nullable=True),
                    pa.field("Year", pa.int64(), nullable=True),
                    pa.field("regist_tot", pa.int64(), nullable=True),
                ]
            ),
            [{"eavs_row_id": "2024|VA|5101300000|A|1", "Year": None, "regist_tot": 100}],
            ("Year-not-null", "year-even"),
        ),
        (
            "dim_county_2020",
            pa.schema(
                [
                    pa.field("county_fips_2020", pa.string(), nullable=True),
                    pa.field("state_fips", pa.string(), nullable=True),
                    pa.field("is_ct_legacy_county", pa.bool_(), nullable=True),
                ]
            ),
            [{"county_fips_2020": "09001", "state_fips": "09", "is_ct_legacy_county": None}],
            ("is_ct_legacy_county-not-null", "ct-legacy-county-flag"),
        ),
        (
            "bridge_county_2020_2022",
            pa.schema(
                [
                    pa.field("county_fips_2020", pa.string(), nullable=True),
                    pa.field("county_fips_2022", pa.string(), nullable=True),
                    pa.field("bitemporal_relation_type", pa.string(), nullable=True),
                    pa.field("ct_town_count", pa.int64(), nullable=True),
                    pa.field("town_share_of_2020_county", pa.float64(), nullable=True),
                    pa.field("voter_share_of_2020_county", pa.float64(), nullable=True),
                ]
            ),
            [
                {
                    "county_fips_2020": "51013",
                    "county_fips_2022": "51013",
                    "bitemporal_relation_type": None,
                    "ct_town_count": None,
                    "town_share_of_2020_county": 1.0,
                    "voter_share_of_2020_county": 1.0,
                }
            ],
            ("bitemporal_relation_type-not-null", "ct-town-count-scope"),
        ),
        (
            "medsl_countypres_clean",
            pa.schema(
                [
                    pa.field("year", pa.int64(), nullable=True),
                    pa.field("medsl_join_fips", pa.string(), nullable=True),
                    pa.field("medsl_unit_count", pa.int64(), nullable=True),
                    pa.field("dem_votes", pa.float64(), nullable=True),
                    pa.field("rep_votes", pa.float64(), nullable=True),
                    pa.field("other_votes", pa.float64(), nullable=True),
                    pa.field("total_pres_votes", pa.float64(), nullable=True),
                    pa.field("top_candidate_votes", pa.float64(), nullable=True),
                    pa.field("runner_up_votes", pa.float64(), nullable=True),
                    pa.field("margin_votes", pa.float64(), nullable=True),
                    pa.field("margin_pct", pa.float64(), nullable=True),
                ]
            ),
            [
                {
                    "year": 2024,
                    "medsl_join_fips": "51013",
                    "medsl_unit_count": 1,
                    "dem_votes": None,
                    "rep_votes": 10.0,
                    "other_votes": 0.0,
                    "total_pres_votes": 999999.0,
                    "top_candidate_votes": 10.0,
                    "runner_up_votes": 0.0,
                    "margin_votes": 10.0,
                    "margin_pct": 10.0 / 999999.0,
                }
            ],
            ("dem_votes-not-null", "medsl-vote-total-conservation"),
        ),
        (
            "policy_survey",
            pa.schema(
                [
                    pa.field("Year", pa.int64(), nullable=True),
                    pa.field("State_Abbr", pa.string(), nullable=True),
                    pa.field("eric_member_election_day", pa.bool_(), nullable=True),
                    pa.field("eric_member_intercycle", pa.string(), nullable=True),
                ]
            ),
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "eric_member_election_day": None,
                    "eric_member_intercycle": "full_cycle_member",
                }
            ],
            ("eric_member_election_day-not-null", "eric-membership-consistency"),
        ),
        (
            "uocava_anomalies",
            pa.schema(
                [
                    pa.field("eavs_row_id", pa.string(), nullable=True),
                    pa.field("anomaly_type", pa.string(), nullable=True),
                    pa.field("Year", pa.int64(), nullable=True),
                    pa.field("subitem_value", pa.float64(), nullable=True),
                    pa.field("total_value", pa.float64(), nullable=True),
                ]
            ),
            [
                {
                    "eavs_row_id": "2024|VA|5101300000|A|1",
                    "anomaly_type": "fpca_rej_gt_fpca_tot",
                    "Year": 2024,
                    "subitem_value": None,
                    "total_value": 5.0,
                }
            ],
            ("subitem_value-not-null", "subitem-gt-total"),
        ),
    ]

    for spec_name, schema, rows, expected_failed_ids in cases:
        base_spec = CORE_DATASET_SPECS[spec_name]
        cols = set(schema.names)
        spec = DatasetSpec(
            dataset_id=base_spec.dataset_id,
            table_name=base_spec.table_name,
            tier=base_spec.tier,
            origin=base_spec.origin,
            entity_grain=base_spec.entity_grain,
            primary_key=base_spec.primary_key,
            column_constraints={k: v for k, v in base_spec.column_constraints.items() if k in cols},
            quality=base_spec.quality,
        )
        contract = build_odcs_contract(schema, spec)
        pq_path = tmp_path / f"{spec_name}_null.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), pq_path)
        rep = evaluate_parquet_quality(pq_path, contract, engine=engine)
        assert rep["decision"] == "failed", (spec_name, rep)
        failed_ids = {v["rule_id"] for v in rep["violations"]}
        for eid in expected_failed_ids:
            assert eid in failed_ids, (spec_name, eid, failed_ids)


def test_p1_2_strict_quality_columns_and_duplicate_values_validation(tmp_path: Path) -> None:
    """Renamed/missing quality columns fail closed in emit and build_descriptor."""
    data_dir = tmp_path / "data"
    odcs_dir = tmp_path / "odcs"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "fips2020": pd.Series(["09001"], dtype="string"),
                "state_fips": pd.Series(["09"], dtype="string"),
                "State_Abbr": pd.Series(["CT"], dtype="string"),
                "county_name": pd.Series(["Fairfield"], dtype="string"),
                "is_ct_legacy_county": pd.Series([True], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_county_2020.parquet",
    )
    with pytest.raises(ValueError, match="omits required quality columns.*county_fips_2020"):
        emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)

    # Non-strict emission allows minimal fixture, but build_descriptor(run_quality_gates=True)
    # still refuses the stripped contract before HTTP I/O (stage dim_state so lineage passes).
    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["CT"], dtype="string"),
                "state_fips": pd.Series(["09"], dtype="string"),
                "state_full": pd.Series(["Connecticut"], dtype="string"),
                "ocd_id": pd.Series(["ocd-division/country:us/state:ct"], dtype="string"),
                "is_territory": pd.Series([False], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_state.parquet",
    )
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir, strict_quality_columns=False)
    with httpx.Client(base_url="https://example.test") as client:
        with pytest.raises(ValueError, match="omitted required quality declarations"):
            build_descriptor(
                data_dir,
                odcs_dir,
                base_url="https://example.test",
                client=client,
                run_quality_gates=True,
            )

    # duplicateValues arguments.properties validation (list/tuple + missing columns).
    schema = pa.schema([pa.field("a", pa.string()), pa.field("b", pa.string())])
    base = dict(
        dataset_id="dup_val_test",
        table_name="dup_val_test",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
    )
    assert _quality_rule_referenced_columns(
        {"metric": "duplicateValues", "arguments": {"properties": ("a", "b")}, "mustBe": 0}
    ) == {"a", "b"}
    with pytest.raises(ValueError, match="non-empty list/tuple"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                **base,
                quality=(
                    {
                        "id": "bad-dup",
                        "metric": "duplicateValues",
                        "arguments": {"properties": "a"},
                        "mustBe": 0,
                    },
                ),
            ),
        )
    with pytest.raises(ValueError, match="missing columns"):
        build_odcs_contract(
            schema,
            DatasetSpec(
                **base,
                quality=(
                    {
                        "id": "miss-dup",
                        "metric": "duplicateValues",
                        "arguments": {"properties": ("a", "missing_col")},
                        "mustBe": 0,
                    },
                ),
            ),
        )


def test_p2_1_medsl_margin_pct_division_guarded_with_nullif(tmp_path: Path) -> None:
    """medsl-margin-pct-conservation uses NULLIF and passes safely when total_pres_votes == 0."""
    engine = _require_ddk_and_duckdb()
    spec = CORE_DATASET_SPECS["medsl_countypres_clean"]
    rule = next(q for q in spec.quality if q["id"] == "medsl-margin-pct-conservation")
    assert 'NULLIF("total_pres_votes", 0)' in rule["query"]

    schema = pa.schema(
        [
            pa.field("year", pa.int64(), nullable=True),
            pa.field("medsl_join_fips", pa.string(), nullable=True),
            pa.field("medsl_unit_count", pa.int64(), nullable=True),
            pa.field("dem_votes", pa.float64(), nullable=True),
            pa.field("rep_votes", pa.float64(), nullable=True),
            pa.field("other_votes", pa.float64(), nullable=True),
            pa.field("total_pres_votes", pa.float64(), nullable=True),
            pa.field("top_candidate_votes", pa.float64(), nullable=True),
            pa.field("runner_up_votes", pa.float64(), nullable=True),
            pa.field("margin_votes", pa.float64(), nullable=True),
            pa.field("margin_pct", pa.float64(), nullable=True),
        ]
    )
    sub_spec = DatasetSpec(
        dataset_id=spec.dataset_id,
        table_name=spec.table_name,
        tier=spec.tier,
        origin=spec.origin,
        entity_grain=spec.entity_grain,
        primary_key=spec.primary_key,
        column_constraints={k: v for k, v in spec.column_constraints.items() if k in schema.names},
        quality=spec.quality,
    )
    contract = build_odcs_contract(schema, sub_spec)
    pq_path = tmp_path / "medsl_zero.parquet"
    base_row = {
        "year": 2024,
        "medsl_join_fips": "51013",
        "medsl_unit_count": 1,
        "dem_votes": 0.0,
        "rep_votes": 0.0,
        "other_votes": 0.0,
        "total_pres_votes": 0.0,
        "top_candidate_votes": 0.0,
        "runner_up_votes": 0.0,
        "margin_votes": 0.0,
        "margin_pct": None,
    }
    pq.write_table(pa.Table.from_pylist([base_row], schema=schema), pq_path)
    rep = evaluate_parquet_quality(pq_path, contract, engine=engine)
    assert rep["decision"] == "passed", rep

    # Non-null margin_pct when total_pres_votes == 0 must fail closed.
    bad_zero_pq = tmp_path / "medsl_zero_nonnull_pct.parquet"
    pq.write_table(
        pa.Table.from_pylist([{**base_row, "margin_pct": 0.0}], schema=schema),
        bad_zero_pq,
    )
    bad_zero_rep = evaluate_parquet_quality(bad_zero_pq, contract, engine=engine)
    assert bad_zero_rep["decision"] == "failed"
    assert "medsl-margin-pct-conservation" in {v["rule_id"] for v in bad_zero_rep["violations"]}

    # Null margin_pct when total_pres_votes > 0 must fail closed.
    bad_pos_pq = tmp_path / "medsl_pos_null_pct.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    **base_row,
                    "dem_votes": 60.0,
                    "rep_votes": 40.0,
                    "total_pres_votes": 100.0,
                    "top_candidate_votes": 60.0,
                    "runner_up_votes": 40.0,
                    "margin_votes": 20.0,
                    "margin_pct": None,
                }
            ],
            schema=schema,
        ),
        bad_pos_pq,
    )
    bad_pos_rep = evaluate_parquet_quality(bad_pos_pq, contract, engine=engine)
    assert bad_pos_rep["decision"] == "failed"
    assert "medsl-margin-pct-conservation" in {v["rule_id"] for v in bad_pos_rep["violations"]}


def test_p2_2_rejects_date_range_constraints() -> None:
    """Date/timestamp/time range bounds fail closed because DDK compiles only numeric ranges."""
    for pa_type in (pa.date32(), pa.timestamp("us"), pa.time64("us")):
        schema = pa.schema([pa.field("dt", pa_type, nullable=True)])
        spec = DatasetSpec(
            dataset_id="date_range_bad",
            table_name="date_range_bad",
            tier="A",
            origin="rule",
            entity_grain="voter_aggregate",
            column_constraints={"dt": {"minimum": "2020-01-01"}},
        )
        with pytest.raises(ValueError, match="only compiles numeric range bounds"):
            build_odcs_contract(schema, spec)


def test_p2_3_duckdb_cli_no_init_timeout_dup_views_and_docspec_exec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CLI uses -no-init + timeout; dup table_name fails closed; docspec requires +x bit."""
    seen_calls: list[tuple[list[str], float | None]] = []

    def _fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        seen_calls.append((list(cmd), _kwargs.get("timeout")))  # type: ignore[arg-type]
        return subprocess.CompletedProcess(cmd, 0, stdout='[{"ok": 1}]', stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    rows = _duckdb_cli_run_script("SELECT 1 AS ok;\n", "/usr/bin/duckdb", timeout=42.5)
    assert rows == [{"ok": 1}]
    assert "-no-init" in seen_calls[0][0]
    assert seen_calls[0][1] == 42.5

    # docspec binary check requires executable bit.
    fake_bin = tmp_path / "docspec"
    fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_bin.chmod(0o644)
    monkeypatch.setenv("DDK_DOCSPEC_BINARY", str(fake_bin))
    assert _resolve_docspec_binary() is None
    fake_bin.chmod(0o755)
    assert _resolve_docspec_binary() == str(fake_bin)

    # Duplicate table_name across two catalog aliases fails closed.
    data_dir = tmp_path / "dup_data"
    odcs_dir = tmp_path / "dup_odcs"
    data_dir.mkdir()
    odcs_dir.mkdir()
    pq_a = data_dir / "a.parquet"
    pq_b = data_dir / "b.parquet"
    pq.write_table(pa.table({"x": [1]}), pq_a)
    pq.write_table(pa.table({"x": [2]}), pq_b)
    c_doc = build_odcs_contract(
        pa.schema([pa.field("x", pa.int64())]),
        DatasetSpec(
            dataset_id="dup_tbl",
            table_name="dup_tbl",
            tier="A",
            origin="rule",
            entity_grain="voter_aggregate",
        ),
    )
    (odcs_dir / "a.odcs.json").write_text(json.dumps(c_doc), encoding="utf-8")
    (odcs_dir / "b.odcs.json").write_text(json.dumps(c_doc), encoding="utf-8")
    (odcs_dir / "manifest.json").write_text(
        json.dumps(
            {
                "contracts": [
                    {
                        "contract_rel_path": "a.odcs.json",
                        "parquet_rel_path": "a.parquet",
                        "table_name": "dup_tbl",
                    },
                    {
                        "contract_rel_path": "b.odcs.json",
                        "parquet_rel_path": "b.parquet",
                        "table_name": "dup_tbl",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    (odcs_dir / "project.ddk.json").write_text(
        json.dumps(
            {
                "artifacts": {
                    "alias-a": {"kind": "dataset", "path": "a.odcs.json", "object": "dup_tbl"},
                    "alias-b": {"kind": "dataset", "path": "b.odcs.json", "object": "dup_tbl"},
                },
                "catalog": {"relationships": []},
            }
        ),
        encoding="utf-8",
    )
    engine = _require_ddk_and_duckdb()
    with pytest.raises(ValueError, match="Duplicate table_name"):
        evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine=engine)


def _subset_spec(spec_name: str, schema: pa.Schema) -> DatasetSpec:
    base = CORE_DATASET_SPECS[spec_name]
    cols = set(schema.names)
    return DatasetSpec(
        dataset_id=base.dataset_id,
        table_name=base.table_name,
        tier=base.tier,
        origin=base.origin,
        entity_grain=base.entity_grain,
        primary_key=tuple(c for c in base.primary_key if c in cols),
        column_constraints={k: v for k, v in base.column_constraints.items() if k in cols},
        quality=tuple(
            q for q in base.quality if _quality_rule_referenced_columns(q).issubset(cols)
        ),
    )


def test_p1_1_producer_edge_cases_pass_and_real_violations_fail(tmp_path: Path) -> None:
    """Producer-valid edge cases pass while real violations still fail closed."""
    engine = _require_ddk_and_duckdb()

    # 1. OpenFEMA ongoing declaration (incident_end_date=None) passes;
    #    begin > end or null begin fail.
    fema_schema = pa.schema(
        [
            pa.field("disaster_number", pa.int64(), nullable=True),
            pa.field("fips_state_code", pa.string(), nullable=True),
            pa.field("fips_county_code", pa.string(), nullable=True),
            pa.field("designated_area", pa.string(), nullable=True),
            pa.field("incident_begin_date", pa.string(), nullable=True),
            pa.field("incident_end_date", pa.string(), nullable=True),
        ]
    )
    fema_contract = build_odcs_contract(
        fema_schema, _subset_spec("openfema_disasters", fema_schema)
    )
    fema_ok = tmp_path / "fema_ok.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "disaster_number": 4859,
                    "fips_state_code": "02",
                    "fips_county_code": "188",
                    "designated_area": "Northwest Arctic Borough",
                    "incident_begin_date": "2024-10-20",
                    "incident_end_date": None,
                }
            ],
            schema=fema_schema,
        ),
        fema_ok,
    )
    assert evaluate_parquet_quality(fema_ok, fema_contract, engine=engine)["decision"] == "passed"

    fema_bad = tmp_path / "fema_bad.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "disaster_number": 4859,
                    "fips_state_code": "02",
                    "fips_county_code": "188",
                    "designated_area": "Northwest Arctic Borough",
                    "incident_begin_date": "2024-10-25",
                    "incident_end_date": "2024-10-20",
                }
            ],
            schema=fema_schema,
        ),
        fema_bad,
    )
    fema_bad_rep = evaluate_parquet_quality(fema_bad, fema_contract, engine=engine)
    assert fema_bad_rep["decision"] == "failed"
    assert "incident-begin-le-end" in {v["rule_id"] for v in fema_bad_rep["violations"]}

    fema_null_begin = tmp_path / "fema_null_begin.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "disaster_number": 4859,
                    "fips_state_code": "02",
                    "fips_county_code": "188",
                    "designated_area": "Northwest Arctic Borough",
                    "incident_begin_date": None,
                    "incident_end_date": "2024-10-20",
                }
            ],
            schema=fema_schema,
        ),
        fema_null_begin,
    )
    fema_nb_rep = evaluate_parquet_quality(fema_null_begin, fema_contract, engine=engine)
    assert fema_nb_rep["decision"] == "failed"
    assert "incident-begin-le-end" in {v["rule_id"] for v in fema_nb_rep["violations"]}

    # 2. policy_survey rejoined_mid_cycle + strict intercycle/election-day agreement.
    ps_schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=True),
            pa.field("State_Abbr", pa.string(), nullable=True),
            pa.field("eric_member_election_day", pa.bool_(), nullable=True),
            pa.field("eric_member_intercycle", pa.string(), nullable=True),
        ]
    )
    ps_contract = build_odcs_contract(ps_schema, _subset_spec("policy_survey", ps_schema))
    ps_ok = tmp_path / "ps_ok.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2026,
                    "State_Abbr": "VA",
                    "eric_member_election_day": True,
                    "eric_member_intercycle": "rejoined_mid_cycle",
                }
            ],
            schema=ps_schema,
        ),
        ps_ok,
    )
    assert evaluate_parquet_quality(ps_ok, ps_contract, engine=engine)["decision"] == "passed"

    for idx, (ed_flag, status) in enumerate(
        (
            (False, "rejoined_mid_cycle"),
            (False, "joined_mid_cycle"),
            (True, "exited_mid_cycle"),
        )
    ):
        ps_bad = tmp_path / f"ps_bad_{idx}.parquet"
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "Year": 2026,
                        "State_Abbr": "VA",
                        "eric_member_election_day": ed_flag,
                        "eric_member_intercycle": status,
                    }
                ],
                schema=ps_schema,
            ),
            ps_bad,
        )
        rep = evaluate_parquet_quality(ps_bad, ps_contract, engine=engine)
        assert rep["decision"] == "failed", (ed_flag, status, rep)
        assert "eric-membership-consistency" in {v["rule_id"] for v in rep["violations"]}

    # 3. verified_voting_dre_audit_2024_jurisdiction accepts municipal_board_place_fips.
    vv_audit_schema = pa.schema(
        [
            pa.field("eavs_row_id", pa.string(), nullable=True),
            pa.field("Year", pa.int64(), nullable=True),
            pa.field("verifier_join_method", pa.string(), nullable=True),
        ]
    )
    vv_audit_contract = build_odcs_contract(
        vv_audit_schema,
        _subset_spec("verified_voting_dre_audit_2024_jurisdiction", vv_audit_schema),
    )
    vv_audit_ok = tmp_path / "vv_audit_ok.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "eavs_row_id": "2024|VA|5159000000|A|1",
                    "Year": 2024,
                    "verifier_join_method": "municipal_board_place_fips",
                }
            ],
            schema=vv_audit_schema,
        ),
        vv_audit_ok,
    )
    assert (
        evaluate_parquet_quality(vv_audit_ok, vv_audit_contract, engine=engine)["decision"]
        == "passed"
    )
    vv_audit_bad = tmp_path / "vv_audit_bad.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "eavs_row_id": "2024|VA|5159000000|A|1",
                    "Year": 2024,
                    "verifier_join_method": "bogus_method",
                }
            ],
            schema=vv_audit_schema,
        ),
        vv_audit_bad,
    )
    vv_audit_bad_rep = evaluate_parquet_quality(vv_audit_bad, vv_audit_contract, engine=engine)
    assert vv_audit_bad_rep["decision"] == "failed"
    assert "verifier_join_method:enum" in {v["rule_id"] for v in vv_audit_bad_rep["violations"]}

    # 4. verified_voting_2024 allows Year >= 2006 and verifier_machine_rows == 0.
    vv_schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=True),
            pa.field("State_Abbr", pa.string(), nullable=True),
            pa.field("fips_10_digit", pa.string(), nullable=True),
            pa.field("verifier_machine_rows", pa.int64(), nullable=True),
        ]
    )
    vv_contract = build_odcs_contract(vv_schema, _subset_spec("verified_voting_2024", vv_schema))
    vv_ok = tmp_path / "vv_ok.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2006,
                    "State_Abbr": "VA",
                    "fips_10_digit": "5101300000",
                    "verifier_machine_rows": 0,
                }
            ],
            schema=vv_schema,
        ),
        vv_ok,
    )
    assert evaluate_parquet_quality(vv_ok, vv_contract, engine=engine)["decision"] == "passed"
    vv_bad = tmp_path / "vv_bad.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2004,
                    "State_Abbr": "VA",
                    "fips_10_digit": "5101300000",
                    "verifier_machine_rows": -1,
                }
            ],
            schema=vv_schema,
        ),
        vv_bad,
    )
    vv_bad_rep = evaluate_parquet_quality(vv_bad, vv_contract, engine=engine)
    assert vv_bad_rep["decision"] == "failed"
    assert {"Year:minimum", "verifier_machine_rows:minimum"}.issubset(
        {v["rule_id"] for v in vv_bad_rep["violations"]}
    )

    # 5. state_rates non-binomial rates allow > 1.0 but reject negative values.
    sr_schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=True),
            pa.field("State_Abbr", pa.string(), nullable=True),
            pa.field("turnout_rate", pa.float64(), nullable=True),
            pa.field("turnout_rate_cvap", pa.float64(), nullable=True),
            pa.field("turnout_rate_regist_actv", pa.float64(), nullable=True),
            pa.field("purge_rate", pa.float64(), nullable=True),
        ]
    )
    sr_contract = build_odcs_contract(sr_schema, _subset_spec("state_rates", sr_schema))
    sr_ok = tmp_path / "sr_ok.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "turnout_rate": 1.05,
                    "turnout_rate_cvap": 1.02,
                    "turnout_rate_regist_actv": 1.10,
                    "purge_rate": 1.03,
                }
            ],
            schema=sr_schema,
        ),
        sr_ok,
    )
    assert evaluate_parquet_quality(sr_ok, sr_contract, engine=engine)["decision"] == "passed"
    sr_bad = tmp_path / "sr_bad.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2024,
                    "State_Abbr": "VA",
                    "turnout_rate": -0.01,
                    "turnout_rate_cvap": 0.5,
                    "turnout_rate_regist_actv": 0.5,
                    "purge_rate": 0.1,
                }
            ],
            schema=sr_schema,
        ),
        sr_bad,
    )
    sr_bad_rep = evaluate_parquet_quality(sr_bad, sr_contract, engine=engine)
    assert sr_bad_rep["decision"] == "failed"
    assert "turnout_rate:minimum" in {v["rule_id"] for v in sr_bad_rep["violations"]}


def test_p1_3_hive_partitioning_disabled(tmp_path: Path) -> None:
    """Parquet inside state=CA/ reads column 'state' ('California'), not Hive label 'CA'."""
    engine = _require_ddk_and_duckdb()
    schema = pa.schema([pa.field("state", pa.string(), nullable=True)])
    contract = build_odcs_contract(
        schema,
        DatasetSpec(
            dataset_id="hive_off_test",
            table_name="hive_off_test",
            tier="A",
            origin="rule",
            entity_grain="voter_aggregate",
            column_constraints={"state": {"pattern": r"^[A-Z]{2}$"}},
        ),
    )
    part_pq = tmp_path / "state=CA" / "part.parquet"
    part_pq.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist([{"state": "California"}], schema=schema), part_pq)
    rep = evaluate_parquet_quality(part_pq, contract, engine=engine)
    assert rep["decision"] == "failed", rep
    assert "state:pattern" in {v["rule_id"] for v in rep["violations"]}


def test_p1_4_bounded_duckdb_batched_cli_and_scoped_join_views(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bounded DuckDB pragmas, batched CLI parsing, and scoped join views pass with or w/o CLI."""
    import re

    active_engine = _require_ddk_and_duckdb()
    schema, contract = _synthetic_contract_and_schema()
    pq_path = tmp_path / "batched.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Year": 2024,
                    "county_fips_2022": "51013",
                    "State_Abbr": "VA",
                    "invoice_code": "INV-1",
                    "status": "ok",
                    "rate": 0.5,
                    "margin_ratio": 0.25,
                    "tags": ["a"],
                }
            ],
            schema=schema,
        ),
        pq_path,
    )

    # 1. Live bounded-pragma execution on active engine (duckdb-python in CI, CLI/py locally).
    live_rep = evaluate_parquet_quality(
        pq_path,
        contract,
        engine=active_engine,
        memory_limit="256MB",
        threads=1,
        max_temp_directory_size="512MB",
    )
    assert live_rep["decision"] == "passed", live_rep

    cat_data = tmp_path / "join_scope_data"
    cat_odcs = tmp_path / "join_scope_odcs"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "state_fips": pd.Series(["51"], dtype="string"),
                "state_full": pd.Series(["Virginia"], dtype="string"),
                "ocd_id": pd.Series(["ocd-division/country:us/state:va"], dtype="string"),
                "is_territory": pd.Series([False], dtype="bool"),
                "eavs_reporting_grain": pd.Series(["county"], dtype="string"),
                "admin_authority_grain": pd.Series(["county"], dtype="string"),
                "has_county_election_admin": pd.Series([True], dtype="bool"),
            }
        ),
        cat_data / "enriched/companions/dimensions/dim_state.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "county_fips_2020": pd.Series(["51013"], dtype="string"),
                "state_fips": pd.Series(["51"], dtype="string"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "county_name": pd.Series(["Arlington"], dtype="string"),
                "is_ct_legacy_county": pd.Series([False], dtype="bool"),
            }
        ),
        cat_data / "enriched/companions/dimensions/dim_county_2020.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "year": pd.Series([2024], dtype="int64"),
                "state_po": pd.Series(["VA"], dtype="string"),
                "medsl_join_fips": pd.Series(["51013"], dtype="string"),
                "medsl_unit_count": pd.Series([1], dtype="int64"),
                "dem_votes": pd.Series([60.0], dtype="float64"),
                "rep_votes": pd.Series([40.0], dtype="float64"),
                "other_votes": pd.Series([0.0], dtype="float64"),
                "total_pres_votes": pd.Series([100.0], dtype="float64"),
                "top_candidate_votes": pd.Series([60.0], dtype="float64"),
                "runner_up_votes": pd.Series([40.0], dtype="float64"),
                "margin_votes": pd.Series([20.0], dtype="float64"),
                "margin_pct": pd.Series([0.2], dtype="float64"),
                "medsl_blanks_folded_into_other_flag": pd.Series([False], dtype="bool"),
            }
        ),
        cat_data / "external/medsl/medsl_countypres_clean.parquet",
    )
    emit_catalog_odcs_contracts(cat_data, out_dir=cat_odcs)
    live_cat_rep = evaluate_catalog_quality(
        cat_odcs, data_dir=cat_data, engine=active_engine, include_join_metrics=True
    )
    assert live_cat_rep["decision"] == "passed", live_cat_rep

    expected_snippets = (
        "SET memory_limit = '256MB';",
        "SET threads = 1;",
        "SET preserve_insertion_order = false;",
        "SET temp_directory = ",
        "SET max_temp_directory_size = '512MB';",
        "SET autoload_known_extensions = false;",
        "SET autoinstall_known_extensions = false;",
        "hive_partitioning=false",
    )

    # 2. Live duckdb-cli check when duckdb binary is present on PATH.
    if shutil.which("duckdb"):
        orig_run = subprocess.run
        live_scripts: list[str] = []

        def _spy_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if Path(cmd[0]).name == "duckdb":
                live_scripts.append(str(kwargs.get("input") or ""))
            return orig_run(cmd, **kwargs)  # type: ignore[arg-type]

        with monkeypatch.context() as mp:
            mp.setattr(subprocess, "run", _spy_run)
            cli_rep = evaluate_parquet_quality(
                pq_path,
                contract,
                engine="duckdb-cli",
                memory_limit="256MB",
                threads=1,
                max_temp_directory_size="512MB",
            )
            assert cli_rep["decision"] == "passed", cli_rep
            assert len(live_scripts) == 1, len(live_scripts)
            for snippet in expected_snippets:
                assert snippet in live_scripts[0], snippet

            live_scripts.clear()
            cli_cat_rep = evaluate_catalog_quality(
                cat_odcs, data_dir=cat_data, engine="duckdb-cli", include_join_metrics=True
            )
            assert cli_cat_rep["decision"] == "passed", cli_cat_rep
            # 3 dataset batches + 1 batched join-metrics call = 4 subprocesses total.
            assert len(live_scripts) == 4, len(live_scripts)
            join_script = live_scripts[-1]
            assert "DROP VIEW IF EXISTS" in join_script
            for block in join_script.split("DROP VIEW IF EXISTS")[:-1]:
                assert block.count("CREATE OR REPLACE TEMP VIEW ") <= 2

    # 3. Mocked duckdb-cli batching + JSON stream parser checks (run in CI even without CLI bin).
    tag_re = re.compile(r"SELECT '(__eavs_q_[0-9a-f]+_\d+__)' AS __eavs_tag;")
    assert _parse_duckdb_cli_json_stream('[{"a": 1}]\n[]\n[{"b": 2}]') == [
        [{"a": 1}],
        [],
        [{"b": 2}],
    ]

    with monkeypatch.context() as mp:
        mp.setattr(shutil, "which", lambda cmd: "/fake/duckdb" if cmd == "duckdb" else None)

        # 3a. 0-row [] block succeeds.
        def _zero_row_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            tags = tag_re.findall(str(kwargs.get("input") or ""))
            out = "\n".join(
                f'[{{"__eavs_tag": "{t}"}}]\n' + ("[]" if i == 0 else '[{"n": 0}]')
                for i, t in enumerate(tags)
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

        mp.setattr(subprocess, "run", _zero_row_run)
        batch = _duckdb_cli_run_tagged_batch(
            ["SET threads = 1;"],
            [("empty_q", (), "SELECT 1 WHERE FALSE", ()), ("cnt_q", (), "SELECT 0 AS n", ())],
            "/fake/duckdb",
        )
        assert batch == {"empty_q": [], "cnt_q": [{"n": 0}]}

        # 3b. Block-count mismatch fails closed.
        mp.setattr(
            subprocess,
            "run",
            lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout="[]\n", stderr=""),
        )
        with pytest.raises(RuntimeError, match="returned 1 JSON block"):
            _duckdb_cli_run_tagged_batch((), [("q0", (), "SELECT 0", ())], "/fake/duckdb")

        # 3c. Tag mismatch fails closed.
        mp.setattr(
            subprocess,
            "run",
            lambda cmd, **_kw: subprocess.CompletedProcess(
                cmd,
                0,
                stdout='[{"__eavs_tag": "wrong"}]\n[{"n": 0}]\n',
                stderr="",
            ),
        )
        with pytest.raises(RuntimeError, match="batch tag mismatch"):
            _duckdb_cli_run_tagged_batch((), [("q0", (), "SELECT 0 AS n", ())], "/fake/duckdb")

        # 3d. Verify emitted CLI scripts carry all 7 pragmas, hive_partitioning=false,
        #     batching (4 calls), and scoped <= 2 views + DROP VIEW per join relationship.
        mock_scripts: list[str] = []
        manifest = json.loads((cat_odcs / "manifest.json").read_text(encoding="utf-8"))
        project = json.loads((cat_odcs / "project.ddk.json").read_text(encoding="utf-8"))
        ds_entries = {e["contract_rel_path"]: e for e in manifest["contracts"]}
        expected_rows_per_call: list[list[dict[str, int]]] = []
        for alias in sorted(project["artifacts"]):
            art = project["artifacts"][alias]
            if art.get("kind") != "dataset":
                continue
            cdoc = json.loads((cat_odcs / art["path"]).read_text(encoding="utf-8"))
            tname = str(art.get("object") or ds_entries[art["path"]]["table_name"])
            comp = compile_contract_quality_counters(cdoc, table_name=tname)
            row_map: dict[str, dict[str, int]] = {q["name"]: {} for q in comp["queries"]}
            for r in comp["rules"]:
                col = r.get("column") or r["id"]
                row_map[r["query"]][col] = int(r.get("mustBe", 0))
            expected_rows_per_call.append([row_map[q["name"]] for q in comp["queries"]])

        def _catalog_mock_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            script = str(kwargs.get("input") or "")
            call_idx = len(mock_scripts)
            mock_scripts.append(script)
            tags = tag_re.findall(script)
            if call_idx < len(expected_rows_per_call):
                payloads = expected_rows_per_call[call_idx]
            else:
                payloads = [{"unmatched_rows": 0} for _ in tags]
            assert len(tags) == len(payloads)
            out = "\n".join(
                f'[{{"__eavs_tag": "{t}"}}]\n{json.dumps([p])}'
                for t, p in zip(tags, payloads, strict=True)
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

        mp.setattr(subprocess, "run", _catalog_mock_run)
        mock_cat_rep = evaluate_catalog_quality(
            cat_odcs,
            data_dir=cat_data,
            engine="duckdb-cli",
            include_join_metrics=True,
            memory_limit="256MB",
            threads=1,
            max_temp_directory_size="512MB",
        )
        assert mock_cat_rep["decision"] == "passed", mock_cat_rep
        assert len(mock_scripts) == 4, len(mock_scripts)
        for sc in mock_scripts:
            for snippet in expected_snippets:
                assert snippet in sc, snippet
        mock_join_script = mock_scripts[-1]
        assert "DROP VIEW IF EXISTS" in mock_join_script
        for block in mock_join_script.split("DROP VIEW IF EXISTS")[:-1]:
            assert block.count("CREATE OR REPLACE TEMP VIEW ") <= 2

    # P2-2: ddk_descriptor.py checks discover_registered_dataset_specs() and exposes CLI flags.
    from companions import ddk_descriptor

    monkeypatch.setattr(
        ddk_descriptor,
        "build_descriptor",
        lambda *_a, **_kw: (_captured.update(_kw) or {"tables": [], "relationships": []}),
    )
    _captured: dict[str, object] = {}
    out_desc = tmp_path / "desc.json"
    ddk_descriptor.main(
        [
            "--data-dir",
            str(tmp_path),
            "--odcs-dir",
            str(tmp_path),
            "--out",
            str(out_desc),
            "--run-quality-gates",
            "--include-join-metrics",
            "--quality-engine",
            "duckdb-cli",
        ]
    )
    assert _captured["run_quality_gates"] is True
    assert _captured["include_join_metrics"] is True
    assert _captured["quality_engine"] == "duckdb-cli"


def test_state_rates_to_cvap_scoped_join_metrics(tmp_path: Path) -> None:
    """state_rates -> state_cvap_1yr scopes via has_cvap=True cleanly."""
    engine = _require_ddk_and_duckdb()
    data_dir = tmp_path / "data"
    odcs_dir = tmp_path / "odcs"

    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["VA", "AS", "GU", "MP", "VI"], dtype="string"),
                "state_fips": pd.Series(["51", "60", "66", "69", "78"], dtype="string"),
                "state_full": pd.Series(
                    [
                        "Virginia",
                        "American Samoa",
                        "Guam",
                        "Northern Mariana Islands",
                        "U.S. Virgin Islands",
                    ],
                    dtype="string",
                ),
                "ocd_id": pd.Series(
                    [
                        "ocd-division/country:us/state:va",
                        "ocd-division/country:us/territory:as",
                        "ocd-division/country:us/territory:gu",
                        "ocd-division/country:us/territory:mp",
                        "ocd-division/country:us/territory:vi",
                    ],
                    dtype="string",
                ),
                "is_territory": pd.Series([False, True, True, True, True], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_state.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "Year": pd.Series([2024], dtype="int64"),
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "state_join": pd.Series(["Virginia"], dtype="string"),
                "cvap_est": pd.Series([6_000_000], dtype="int64"),
                "cvap_moe": pd.Series([15_000], dtype="int64"),
                "cvap_vintage": pd.Series([2023], dtype="int64"),
                "race_schema_vintage": pd.Series(["spd15_1997"], dtype="string"),
            }
        ),
        data_dir / "external/state_cvap_1yr.parquet",
    )
    sr_clean = pd.DataFrame(
        {
            "Year": pd.Series([2024, 2024, 2024, 2024, 2024], dtype="int64"),
            "State_Abbr": pd.Series(["VA", "AS", "GU", "MP", "VI"], dtype="string"),
            "has_cvap": pd.Series([True, False, False, False, False], dtype="bool"),
            "cvap_est": pd.Series([6_000_000, pd.NA, pd.NA, pd.NA, pd.NA], dtype="Int64"),
        }
    )
    write_parquet_atomic(sr_clean, data_dir / "processed/state_rates.parquet")
    emit_catalog_odcs_contracts(
        data_dir, out_dir=odcs_dir, include_tiers=("core",), strict_quality_columns=False
    )

    clean_rep = evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine=engine)
    assert clean_rep["decision"] == "passed", clean_rep
    cvap_join = next(
        j
        for j in clean_rep["join_metrics"]
        if j.get("source") == "state-rates" and j.get("target") == "state-cvap-1yr"
    )
    assert cvap_join["status"] == "passed"
    assert cvap_join["eligible_source_rows"] == 1
    assert cvap_join["unmatched_rows"] == 0

    # Inject an orphan key with has_cvap=True (e.g., missing (2022, VA) in state_cvap_1yr).
    sr_orphan = pd.DataFrame(
        {
            "Year": pd.Series([2024, 2022, 2024], dtype="int64"),
            "State_Abbr": pd.Series(["VA", "VA", "AS"], dtype="string"),
            "has_cvap": pd.Series([True, True, False], dtype="bool"),
            "cvap_est": pd.Series([6_000_000, 5_900_000, pd.NA], dtype="Int64"),
        }
    )
    write_parquet_atomic(sr_orphan, data_dir / "processed/state_rates.parquet")
    emit_catalog_odcs_contracts(
        data_dir, out_dir=odcs_dir, include_tiers=("core",), strict_quality_columns=False
    )

    orphan_rep = evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine=engine)
    assert orphan_rep["decision"] == "failed"
    assert any(
        v["kind"] == "join_orphan"
        and v.get("source") == "state-rates"
        and v.get("target") == "state-cvap-1yr"
        and v["observed"] == 1
        for v in orphan_rep["violations"]
    )


_CORE_SQL_CASES: dict[str, dict[str, object]] = {
    "dim_state": {
        "schema": pa.schema(
            [
                ("State_Abbr", pa.string()),
                ("state_fips", pa.string()),
                ("eavs_reporting_grain", pa.string()),
                ("admin_authority_grain", pa.string()),
                ("has_county_election_admin", pa.bool_()),
            ]
        ),
        "clean": {
            "State_Abbr": "VA",
            "state_fips": "51",
            "eavs_reporting_grain": "county",
            "admin_authority_grain": "county",
            "has_county_election_admin": True,
        },
        "mutations": {
            "dim-state-has-county-admin-consistency": {"has_county_election_admin": False},
        },
    },
    "dim_cd_118": {
        "schema": pa.schema(
            [
                ("cd_geoid_118", pa.string()),
                ("cd_code", pa.string()),
                ("cd_name", pa.string()),
            ]
        ),
        "clean": {
            "cd_geoid_118": "5108",
            "cd_code": "08",
            "cd_name": "Congressional District 8, Virginia",
        },
        "extra_clean": {
            "cd_geoid_118": "0101",
            "cd_code": "01",
            "cd_name": "Congressional District 1, Alabama",
        },
        "mutations": {
            "dim-cd-118-statutory-no-zz": {"cd_geoid_118": "17ZZ", "cd_code": "ZZ"},
            "dim-cd-118-unique-cd-name": {"cd_name": "Congressional District 1, Alabama"},
        },
    },
    "dim_cd_119": {
        "schema": pa.schema(
            [
                ("cd_geoid_119", pa.string()),
                ("cd_code", pa.string()),
                ("cd_name", pa.string()),
            ]
        ),
        "clean": {
            "cd_geoid_119": "5108",
            "cd_code": "08",
            "cd_name": "Congressional District 8, Virginia",
        },
        "extra_clean": {
            "cd_geoid_119": "0101",
            "cd_code": "01",
            "cd_name": "Congressional District 1, Alabama",
        },
        "mutations": {
            "dim-cd-119-statutory-no-zz": {"cd_geoid_119": "17ZZ", "cd_code": "ZZ"},
            "dim-cd-119-unique-cd-name": {"cd_name": "Congressional District 1, Alabama"},
        },
    },
    "dim_cd_120": {
        "schema": pa.schema(
            [
                ("cd_geoid_120", pa.string()),
                ("cd_code", pa.string()),
                ("cd_name", pa.string()),
            ]
        ),
        "clean": {
            "cd_geoid_120": "5108",
            "cd_code": "08",
            "cd_name": "Congressional District 8, Virginia",
        },
        "extra_clean": {
            "cd_geoid_120": "0101",
            "cd_code": "01",
            "cd_name": "Congressional District 1, Alabama",
        },
        "mutations": {
            "dim-cd-120-statutory-no-zz": {"cd_geoid_120": "17ZZ", "cd_code": "ZZ"},
            "dim-cd-120-unique-cd-name": {"cd_name": "Congressional District 1, Alabama"},
        },
    },
    "dim_county_2020": {
        "schema": pa.schema(
            [
                ("county_fips_2020", pa.string()),
                ("is_ct_legacy_county", pa.bool_()),
            ]
        ),
        "clean": {"county_fips_2020": "09001", "is_ct_legacy_county": True},
        "mutations": {
            "ct-legacy-county-flag": {"county_fips_2020": "01001"},
        },
    },
    "dim_county_2022": {
        "schema": pa.schema(
            [
                ("county_fips_2022", pa.string()),
                ("is_ct_planning_region", pa.bool_()),
                ("is_statistical_county_rollup", pa.bool_()),
                ("eavs_reporting_grain", pa.string()),
            ]
        ),
        "clean": {
            "county_fips_2022": "09110",
            "is_ct_planning_region": True,
            "is_statistical_county_rollup": True,
            "eavs_reporting_grain": "municipality",
        },
        "mutations": {
            "ct-planning-region-flag": {"county_fips_2022": "01001"},
            "dim-county-2022-statistical-rollup-consistency": {
                "is_statistical_county_rollup": False
            },
        },
    },
    "dim_vcu_jurisdiction": {
        "schema": pa.schema(
            [
                ("canonical_geo_id", pa.string()),
                ("State_Abbr", pa.string()),
                ("county_fips_2022", pa.string()),
                ("geo_resolution", pa.string()),
                ("vcu_admin_grain", pa.string()),
                ("is_multi_county_vcu", pa.bool_()),
                ("is_sub_county_vcu", pa.bool_()),
                ("vt_shift_quarantine_flag", pa.bool_()),
                ("first_eavs_year", pa.int64()),
                ("last_eavs_year", pa.int64()),
            ]
        ),
        "clean": {
            "canonical_geo_id": "2501711000",
            "State_Abbr": "MA",
            "county_fips_2022": "25017",
            "geo_resolution": "municipality_single_county",
            "vcu_admin_grain": "city",
            "is_multi_county_vcu": False,
            "is_sub_county_vcu": True,
            "vt_shift_quarantine_flag": False,
            "first_eavs_year": 2016,
            "last_eavs_year": 2024,
        },
        "mutations": {
            "dim-vcu-multi-county-flag-consistency": {"is_multi_county_vcu": True},
            "dim-vcu-years-ordering": {"first_eavs_year": 2026},
        },
    },
    "bridge_county_2020_2022": {
        "schema": pa.schema(
            [
                ("county_fips_2020", pa.string()),
                ("county_fips_2022", pa.string()),
                ("bitemporal_relation_type", pa.string()),
                ("ct_town_count", pa.int64()),
            ]
        ),
        "clean": {
            "county_fips_2020": "09001",
            "county_fips_2022": "09110",
            "bitemporal_relation_type": "split_m2m_ct_towns",
            "ct_town_count": 5,
        },
        "mutations": {
            "ct-town-count-scope": {"bitemporal_relation_type": "unchanged"},
        },
    },
    "timeseries": {
        "schema": pa.schema([("eavs_row_id", pa.string()), ("Year", pa.int64())]),
        "clean": {"eavs_row_id": "2024:VA:5101300000", "Year": 2024},
        "mutations": {"year-even": {"Year": 2023}},
    },
    "eavs_geo_bridge": {
        "schema": pa.schema([("eavs_row_id", pa.string()), ("Year", pa.int64())]),
        "clean": {"eavs_row_id": "2024:VA:5101300000", "Year": 2024},
        "mutations": {"year-even": {"Year": 2023}},
    },
    "policy_survey": {
        "schema": pa.schema(
            [
                ("Year", pa.int64()),
                ("State_Abbr", pa.string()),
                ("eric_member_intercycle", pa.string()),
                ("eric_member_election_day", pa.bool_()),
            ]
        ),
        "clean": {
            "Year": 2024,
            "State_Abbr": "VA",
            "eric_member_intercycle": "full_cycle_member",
            "eric_member_election_day": True,
        },
        "mutations": {
            "year-even": {"Year": 2023},
            "eric-membership-consistency": {"eric_member_election_day": False},
        },
    },
    "state_rates": {
        "schema": pa.schema(
            [
                ("Year", pa.int64()),
                ("State_Abbr", pa.string()),
                ("has_cvap", pa.bool_()),
                ("cvap_est", pa.int64()),
                ("active_registration_rate", pa.float64()),
                ("registration_rate", pa.float64()),
                ("max_missing_jurisdiction_voter_share", pa.float64()),
                ("has_large_missing_jurisdiction_flag", pa.bool_()),
                ("large_missing_jurisdiction_metrics", pa.string()),
            ]
        ),
        "clean": {
            "Year": 2024,
            "State_Abbr": "VA",
            "has_cvap": True,
            "cvap_est": 6_000_000,
            "active_registration_rate": 0.72,
            "registration_rate": 0.80,
            "max_missing_jurisdiction_voter_share": 0.02,
            "has_large_missing_jurisdiction_flag": False,
            "large_missing_jurisdiction_metrics": None,
        },
        "mutations": {
            "year-even": {"Year": 2023},
            "active-le-total-registration-rate": {"active_registration_rate": 0.90},
            "has-cvap-matches-cvap-est": {"has_cvap": False},
            "state-rates-large-missing-jur-flag": {
                "max_missing_jurisdiction_voter_share": 0.08,
            },
            "state-rates-large-missing-metrics-consistent": {
                "large_missing_jurisdiction_metrics": "mail_rejection_rate",
            },
        },
    },
    "timeseries_sentinels": {
        "schema": pa.schema([("eavs_row_id", pa.string()), ("Year", pa.int64())]),
        "clean": {"eavs_row_id": "2024:VA:5101300000", "Year": 2024},
        "mutations": {"year-even": {"Year": 2023}},
    },
    "timeseries_missingness": {
        "schema": pa.schema(
            [
                ("Year", pa.int64()),
                ("State_Abbr", pa.string()),
                ("variable", pa.string()),
                ("total_jurisdictions", pa.int64()),
                ("reported", pa.int64()),
                ("not_available", pa.int64()),
                ("not_applicable", pa.int64()),
                ("valid_skip", pa.int64()),
                ("not_asked", pa.int64()),
                ("negative_anomaly", pa.int64()),
                ("blank", pa.int64()),
            ]
        ),
        "clean": {
            "Year": 2024,
            "State_Abbr": "VA",
            "variable": "turnout_tot",
            "total_jurisdictions": 10,
            "reported": 4,
            "not_available": 1,
            "not_applicable": 1,
            "valid_skip": 1,
            "not_asked": 1,
            "negative_anomaly": 1,
            "blank": 1,
        },
        "mutations": {"missingness-conservation": {"reported": 5}},
    },
    "transparency_scorecard_state": {
        "schema": pa.schema(
            [
                ("Year", pa.int64()),
                ("State_Abbr", pa.string()),
                ("variables_evaluated", pa.int64()),
                ("jurisdictions", pa.int64()),
                ("total_cells", pa.int64()),
                ("asked_cells", pa.int64()),
                ("applicable_cells", pa.int64()),
                ("reported", pa.int64()),
                ("not_available", pa.int64()),
                ("not_applicable", pa.int64()),
                ("valid_skip", pa.int64()),
                ("not_asked", pa.int64()),
                ("negative_anomaly", pa.int64()),
                ("blank", pa.int64()),
            ]
        ),
        "clean": {
            "Year": 2024,
            "State_Abbr": "VA",
            "variables_evaluated": 5,
            "jurisdictions": 2,
            "total_cells": 10,
            "asked_cells": 9,
            "applicable_cells": 7,
            "reported": 4,
            "not_available": 1,
            "not_applicable": 1,
            "valid_skip": 1,
            "not_asked": 1,
            "negative_anomaly": 1,
            "blank": 1,
        },
        "mutations": {
            "scorecard-state-total-cells": {"total_cells": 11},
            "scorecard-state-asked-cells": {"asked_cells": 8},
            "scorecard-state-applicable-cells": {"applicable_cells": 6},
            "scorecard-state-cell-conservation": {"reported": 5},
        },
    },
    "transparency_scorecard_jurisdiction": {
        "schema": pa.schema(
            [
                ("eavs_row_id", pa.string()),
                ("Year", pa.int64()),
                ("n_asked", pa.int64()),
                ("n_applicable", pa.int64()),
                ("n_reported", pa.int64()),
                ("n_not_available", pa.int64()),
                ("n_not_applicable", pa.int64()),
                ("n_valid_skip", pa.int64()),
                ("n_blank", pa.int64()),
            ]
        ),
        "clean": {
            "eavs_row_id": "2024:VA:5101300000",
            "Year": 2024,
            "n_asked": 8,
            "n_applicable": 6,
            "n_reported": 4,
            "n_not_available": 1,
            "n_not_applicable": 1,
            "n_valid_skip": 1,
            "n_blank": 1,
        },
        "mutations": {
            "scorecard-jur-asked-conservation": {"n_reported": 5},
            "scorecard-jur-applicable-conservation": {"n_applicable": 5},
        },
    },
    "uocava_anomalies": {
        "schema": pa.schema(
            [
                ("eavs_row_id", pa.string()),
                ("anomaly_type", pa.string()),
                ("subitem_value", pa.float64()),
                ("total_value", pa.float64()),
            ]
        ),
        "clean": {
            "eavs_row_id": "2024:VA:5101300000",
            "anomaly_type": "rej_late_gt_rej_tot",
            "subitem_value": 12.0,
            "total_value": 10.0,
        },
        "mutations": {"subitem-gt-total": {"subitem_value": 8.0}},
    },
    "medsl_countypres_clean": {
        "schema": pa.schema(
            [
                ("year", pa.int64()),
                ("medsl_join_fips", pa.string()),
                ("dem_votes", pa.float64()),
                ("rep_votes", pa.float64()),
                ("other_votes", pa.float64()),
                ("total_pres_votes", pa.float64()),
                ("top_candidate_votes", pa.float64()),
                ("runner_up_votes", pa.float64()),
                ("margin_votes", pa.float64()),
                ("margin_pct", pa.float64()),
                ("medsl_blanks_folded_into_other_flag", pa.bool_()),
            ]
        ),
        "clean": {
            "year": 2024,
            "medsl_join_fips": "51013",
            "dem_votes": 55.0,
            "rep_votes": 40.0,
            "other_votes": 5.0,
            "total_pres_votes": 100.0,
            "top_candidate_votes": 55.0,
            "runner_up_votes": 40.0,
            "margin_votes": 15.0,
            "margin_pct": 0.15,
            "medsl_blanks_folded_into_other_flag": False,
        },
        "mutations": {
            "medsl-vote-total-conservation": {"other_votes": 6.0},
            "medsl-top-ge-runner": {"top_candidate_votes": 30.0},
            "medsl-margin-conservation": {"margin_votes": 20.0},
            "medsl-margin-pct-conservation": {"margin_pct": 0.50},
        },
    },
    "eavs_medsl_presidential": {
        "schema": pa.schema(
            [
                ("Year", pa.int64()),
                ("medsl_join_fips", pa.string()),
                ("medsl_matched", pa.bool_()),
                ("medsl_blanks_folded_into_other_flag", pa.bool_()),
                ("turnout_tot", pa.float64()),
                ("total_pres_votes", pa.float64()),
                ("top_candidate_votes", pa.float64()),
                ("runner_up_votes", pa.float64()),
                ("margin_votes", pa.float64()),
                ("residual_vote_count", pa.float64()),
                ("negative_residual_flag", pa.bool_()),
                ("residual_vote_rate", pa.float64()),
                ("residual_vote_rate_clean", pa.float64()),
                ("residual_vote_outlier_flag", pa.bool_()),
                ("both_rejection_modes_reported", pa.bool_()),
                ("total_ballots_rejected", pa.float64()),
                ("known_ballots_rejected", pa.float64()),
                ("material_rejection_flag", pa.bool_()),
            ]
        ),
        "clean": {
            "Year": 2024,
            "medsl_join_fips": "51013",
            "medsl_matched": True,
            "medsl_blanks_folded_into_other_flag": False,
            "turnout_tot": 101.0,
            "total_pres_votes": 100.0,
            "top_candidate_votes": 55.0,
            "runner_up_votes": 40.0,
            "margin_votes": 15.0,
            "residual_vote_count": 1.0,
            "negative_residual_flag": False,
            "residual_vote_rate": 0.01,
            "residual_vote_rate_clean": 0.01,
            "residual_vote_outlier_flag": False,
            "both_rejection_modes_reported": True,
            "total_ballots_rejected": 10.0,
            "known_ballots_rejected": 10.0,
            "material_rejection_flag": False,
        },
        "mutations": {
            "medsl-matched-consistency": {"medsl_matched": False},
            "medsl-top-ge-runner": {"top_candidate_votes": 30.0},
            "both-rej-modes-consistency": {"both_rejection_modes_reported": False},
            "medsl-residual-rate-clean-masks-outliers": {"residual_vote_outlier_flag": True},
            "medsl-blanks-folded-masks-residual": {"medsl_blanks_folded_into_other_flag": True},
            "medsl-material-rejection-lower-bound": {"known_ballots_rejected": 25.0},
            "medsl-negative-residual-flag-null-honest": {"negative_residual_flag": True},
        },
    },
    "verified_voting_dre_audit_2024_jurisdiction": {
        "schema": pa.schema(
            [
                ("eavs_row_id", pa.string()),
                ("Year", pa.int64()),
                ("verifier_has_paperless_dre", pa.bool_()),
                ("verifier_has_standalone_paperless_dre", pa.bool_()),
                ("hybrid_only_paperless_dre", pa.bool_()),
            ]
        ),
        "clean": {
            "eavs_row_id": "2024:VA:5101300000",
            "Year": 2024,
            "verifier_has_paperless_dre": True,
            "verifier_has_standalone_paperless_dre": False,
            "hybrid_only_paperless_dre": True,
        },
        "mutations": {
            "vv-dre-hybrid-only-null-honest": {"hybrid_only_paperless_dre": False},
        },
    },
    "verified_voting_dre_audit_2024_state": {
        "schema": pa.schema(
            [
                ("Year", pa.int64()),
                ("State_Abbr", pa.string()),
                ("eavs_jurisdictions", pa.int64()),
                ("matched_jurisdictions", pa.int64()),
                ("verifier_unmatched", pa.int64()),
                ("comparable_jurisdictions", pa.int64()),
                ("eavs_missing", pa.int64()),
                ("agree_paperless_dre", pa.int64()),
                ("agree_no_paperless_dre", pa.int64()),
                ("verifier_only_paperless_dre", pa.int64()),
                ("eavs_only_paperless_dre", pa.int64()),
                ("discrepancy_count", pa.int64()),
            ]
        ),
        "clean": {
            "Year": 2024,
            "State_Abbr": "VA",
            "eavs_jurisdictions": 10,
            "matched_jurisdictions": 8,
            "verifier_unmatched": 2,
            "comparable_jurisdictions": 7,
            "eavs_missing": 1,
            "agree_paperless_dre": 1,
            "agree_no_paperless_dre": 4,
            "verifier_only_paperless_dre": 1,
            "eavs_only_paperless_dre": 1,
            "discrepancy_count": 2,
        },
        "mutations": {
            "dre-audit-match-conservation": {"verifier_unmatched": 3},
            "dre-audit-comp-conservation": {"eavs_missing": 2},
            "dre-audit-status-conservation": {"agree_no_paperless_dre": 5},
            "dre-audit-discrepancy-conservation": {"discrepancy_count": 3},
        },
    },
    "vra_sec203": {
        "schema": pa.schema(
            [
                ("S203_GEOID", pa.string()),
                ("LANGUAGE", pa.string()),
                ("VACLEP", pa.int64()),
                ("VACIT", pa.int64()),
            ]
        ),
        "clean": {
            "S203_GEOID": "05000US51013",
            "LANGUAGE": "Spanish",
            "VACLEP": 100,
            "VACIT": 1000,
        },
        "mutations": {"vaclep-le-vacit": {"VACLEP": 1200}},
    },
    "openfema_disasters": {
        "schema": pa.schema(
            [
                ("disaster_number", pa.int64()),
                ("fips_state_code", pa.string()),
                ("fips_county_code", pa.string()),
                ("designated_area", pa.string()),
                ("incident_begin_date", pa.string()),
                ("incident_end_date", pa.string()),
            ]
        ),
        "clean": {
            "disaster_number": 4800,
            "fips_state_code": "51",
            "fips_county_code": "013",
            "designated_area": "Arlington County",
            "incident_begin_date": "2024-10-01",
            "incident_end_date": "2024-10-05",
        },
        "mutations": {"incident-begin-le-end": {"incident_begin_date": "2024-10-10"}},
    },
}


def _assert_non_null_patch(table_name: str, rule_id: str, patch: dict[str, object]) -> None:
    assert patch, f"{table_name}:{rule_id} must define at least one mutated value."
    for col, val in patch.items():
        assert val is not None, f"{table_name}:{rule_id} mutated {col!r} to None."
        assert not (isinstance(val, float) and math.isnan(val)), (
            f"{table_name}:{rule_id} mutated {col!r} to NaN."
        )


def test_exhaustive_core_sql_rules_non_null_mutations(tmp_path: Path) -> None:
    """Every CORE_DATASET_SPECS SQL rule passes clean rows and fails non-null bad rows."""
    engine = _require_ddk_and_duckdb()

    expected_rules = {
        (name, rule["id"])
        for name, spec in CORE_DATASET_SPECS.items()
        for rule in spec.quality
        if rule.get("type") == "sql"
    }
    registered_rules = {
        (name, rule_id)
        for name, case in _CORE_SQL_CASES.items()
        for rule_id in case["mutations"]  # type: ignore[attr-defined]
    }
    assert registered_rules == expected_rules
    assert len(expected_rules) == 49

    for table_name, case in _CORE_SQL_CASES.items():
        schema = case["schema"]
        assert isinstance(schema, pa.Schema)
        spec = _subset_spec(table_name, schema)
        spec_sql_ids = {r["id"] for r in spec.quality if r.get("type") == "sql"}
        full_sql_ids = {
            r["id"] for r in CORE_DATASET_SPECS[table_name].quality if r.get("type") == "sql"
        }
        assert spec_sql_ids == full_sql_ids

        clean_row = dict(case["clean"])  # type: ignore[arg-type]
        clean_rows = [clean_row]
        if "extra_clean" in case:
            clean_rows.append(dict(case["extra_clean"]))  # type: ignore[arg-type]
        clean_pq = tmp_path / f"{table_name}__clean.parquet"
        pq.write_table(pa.Table.from_pylist(clean_rows, schema=schema), clean_pq)
        clean_contract = build_odcs_contract_from_parquet(clean_pq, spec)
        clean_rep = evaluate_parquet_quality(clean_pq, clean_contract, engine=engine)
        assert clean_rep["decision"] == "passed", f"{table_name} clean failed: {clean_rep}"
        assert clean_rep["violations"] == []

        mutations: dict[str, dict[str, object]] = case["mutations"]  # type: ignore[assignment]
        for rule_id, patch in mutations.items():
            _assert_non_null_patch(table_name, rule_id, patch)
            bad_rows = [{**clean_row, **patch}]
            if "extra_clean" in case:
                bad_rows.append(dict(case["extra_clean"]))  # type: ignore[arg-type]
            bad_pq = tmp_path / f"{table_name}__{rule_id}.parquet"
            pq.write_table(pa.Table.from_pylist(bad_rows, schema=schema), bad_pq)
            bad_rep = evaluate_parquet_quality(bad_pq, clean_contract, engine=engine)
            assert bad_rep["decision"] == "failed", f"{table_name}:{rule_id} did not fail"
            violations_by_id = {v["rule_id"]: v for v in bad_rep["violations"]}
            assert rule_id in violations_by_id, (
                f"{table_name}:{rule_id} missing from violations: {bad_rep['violations']}"
            )
            assert violations_by_id[rule_id]["observed"] >= 1


_SPINE_SQL_CASES: dict[str, dict[str, object]] = {
    "precinct_block_weights_2020": {
        "schema_attr": "PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA",
        "clean": {
            "election_year": 2020,
            "State_Abbr": "NC",
            "county_fips_2020": "37183",
            "county_fips_2022": "37183",
            "precinct_id_canonical": "2020:NC:37183:01-01",
            "block_geoid_2020": "371830501001000",
            "block_to_precinct_weight": 1.0,
            "precinct_to_block_vap_weight": 1.0,
            "is_straddling_block": False,
            "allocation_method": "exact_containment",
            "weight_basis": "block_vap_2020_exact_contain",
            "block_vap_2020": 300,
            "block_hvap_2020": 40,
            "block_bvap_2020": 80,
            "block_wvap_2020": 150,
            "block_avap_2020": 20,
            "block_hu_2020": 120,
            "precinct_vap_2020_total": 300.0,
            "das_small_area_risk_flag": False,
            "race_taxonomy_vintage": "omb_1997",
            "race_alone_or_in_comb_json": None,
            "has_canonical_precinct": True,
        },
        "extra_clean": {
            "precinct_id_canonical": "2020:NC:37183:NONE",
            "has_canonical_precinct": False,
        },
        "mutations": {
            "pbw2020-has-canonical-precinct-none-gate": {
                "precinct_id_canonical": "2020:NC:37183:NONE",
            },
        },
    },
    "precinct_crosswalk_2024": {
        "schema_attr": "PRECINCT_CROSSWALK_2024_SCHEMA",
        "clean": {
            "election_year": 2024,
            "State_Abbr": "PA",
            "county_fips_2020": "42001",
            "county_fips_2022": "42001",
            "precinct_raw": "ADAMS 01",
            "precinct_id_canonical": "2024:PA:42001:ADAMS01",
            "is_geographic_precinct": True,
            "non_geo_bucket_reason": None,
            "gis_match_status": "matched_polygon",
            "gis_source_vintage": "2024_rdh",
            "geometry_vintage": "2024_rdh_precinct",
            "source_name": "rdh_2024_gen_prec",
            "source_dataset_id": "61181",
            "source_license": "RDH",
            "spine_wave": "wave7b_expansion",
            "qa_status": "PASS",
            "das_small_area_risk_flag": False,
            "race_taxonomy_vintage": "omb_1997",
            "weight_basis": "block_vap_2020_exact_contain",
        },
        "extra_clean": {
            "county_fips_2020": None,
            "county_fips_2022": "42000",
            "precinct_raw": "UNASSIGNED_COUNTY__ADMIN",
            "precinct_id_canonical": "2024:PA:42000:UNASSIGNED",
            "is_geographic_precinct": False,
            "non_geo_bucket_reason": "unassigned_county_quarantined",
        },
        "mutations": {
            "precinct-sentinel-county-non-geo-only": {
                "county_fips_2022": "42000",
                "is_geographic_precinct": True,
            },
        },
    },
}


def test_exhaustive_spine_sql_rules_non_null_mutations(tmp_path: Path) -> None:
    """Every precinct_block_spine SQL rule passes clean rows and fails non-null mutations."""
    from companions.crosswalks import precinct_block_spine as pbs

    engine = _require_ddk_and_duckdb()

    expected_rules = {
        (name, rule["id"])
        for name, spec in pbs.DATASET_SPECS.items()
        for rule in spec.quality
        if rule.get("type") == "sql"
    }
    registered_rules = {
        (name, rule_id)
        for name, case in _SPINE_SQL_CASES.items()
        for rule_id in case["mutations"]  # type: ignore[attr-defined]
    }
    assert registered_rules == expected_rules
    assert len(expected_rules) == 2

    for table_name, case in _SPINE_SQL_CASES.items():
        spec = pbs.DATASET_SPECS[table_name]
        schema = getattr(pbs, str(case["schema_attr"]))
        clean_row = dict(case["clean"])  # type: ignore[arg-type]
        clean_rows = [clean_row]
        if "extra_clean" in case:
            clean_rows.append({**clean_row, **dict(case["extra_clean"])})  # type: ignore[arg-type]

        clean_pq = tmp_path / f"{table_name}__clean.parquet"
        write_parquet_atomic(apply_arrow_schema(pd.DataFrame(clean_rows), schema), clean_pq)
        contract = build_odcs_contract_from_parquet(clean_pq, spec)
        assert_odcs_arrow_parity(clean_pq, contract)
        assert compile_contract_quality_counters(contract)["unmapped"] == []

        clean_rep = evaluate_parquet_quality(clean_pq, contract, engine=engine)
        assert clean_rep["decision"] == "passed", clean_rep

        mutations: dict[str, dict[str, object]] = case["mutations"]  # type: ignore[assignment]
        for rule_id, patch in mutations.items():
            _assert_non_null_patch(table_name, rule_id, patch)
            bad_pq = tmp_path / f"{table_name}__{rule_id}.parquet"
            write_parquet_atomic(
                apply_arrow_schema(pd.DataFrame([{**clean_row, **patch}]), schema), bad_pq
            )
            bad_rep = evaluate_parquet_quality(bad_pq, contract, engine=engine)
            assert bad_rep["decision"] == "failed", bad_rep
            violations_by_id = {v["rule_id"]: v for v in bad_rep["violations"]}
            assert rule_id in violations_by_id
            assert violations_by_id[rule_id]["observed"] >= 1


_COMPANION_SQL_CASES: dict[str, dict[str, object]] = {
    "usps_spm_county_rollup": {
        "clean": {
            "fiscal_year": 2026,
            "fiscal_quarter": 1,
            "mail_class": "First-Class Mail",
            "mail_category": "Single-Piece Letters/Postcards",
            "county_fips_2022": "51013",
            "zcta3_count": 1,
            "county_weight_sum": 1.0,
            "low_volume_weight_share": 0.0,
            "weighted_on_time_pct": 97.5,
            "weighted_on_time_plus1_pct": 99.1,
            "weighted_avg_days_to_deliver": 1.8,
            "usps_mod_suspended_po_count": 0,
            "usps_mod_active_sdc_count": 0,
            "usps_mod_active_scf_count": 1,
            "usps_mod_mpfr_lpc_count": 0,
            "usps_mod_has_sdc_or_mpfr": False,
        },
        "mutations": {
            "usps-spm-no-00xxx-pseudo-county": {"county_fips_2022": "00060"},
        },
    },
    "precinct_2024_expansion": {
        "clean": {
            "election_year": 2024,
            "State_Abbr": "PA",
            "county_fips_2020": "42001",
            "county_fips_2022": "42001",
            "precinct_raw": "ADAMS 01",
            "precinct_id_canonical": "2024:PA:42001:ADAMS01",
            "is_geographic_precinct": True,
            "non_geo_bucket_reason": None,
            "gis_match_status": "matched_polygon",
            "geometry_vintage": "2024_rdh_precinct",
            "source_name": "rdh_2024_gen_prec",
            "source_dataset_id": "61181",
            "source_license": "RDH",
            "das_small_area_risk_flag": False,
            "race_taxonomy_vintage": "omb_1997",
            "weight_basis": "block_vap_2020_exact_contain",
        },
        "mutations": {
            "precinct-sentinel-county-non-geo-only": {
                "county_fips_2022": "42000",
                "is_geographic_precinct": True,
            },
        },
    },
}


def test_exhaustive_all_catalog_sql_rules_100_percent_covered(tmp_path: Path) -> None:
    """Assert 100% of catalog SQL rules have non-null clean + mutation tests and execute them."""
    from companions.crosswalks import rdh_precinct_expansion as rdh_exp
    from companions.odcs import discover_registered_dataset_specs
    from companions.state_admin.mail_lifecycle_funnel import (
        USPS_SPM_COUNTY_ROLLUP_CLEAN_SPEC,
        USPS_SPM_COUNTY_ROLLUP_SCHEMA,
    )

    engine = _require_ddk_and_duckdb()

    all_registered_sql: set[tuple[str, str]] = set()
    for spec in discover_registered_dataset_specs().values():
        for rule in spec.quality:
            if rule.get("type") == "sql":
                all_registered_sql.add((spec.table_name, str(rule["id"])))

    covered_sql: set[tuple[str, str]] = set()
    for table_cases in (
        _CORE_SQL_CASES,
        _SPINE_SQL_CASES,
        _COMPANION_SQL_CASES,
    ):
        for table_name, cfg in table_cases.items():
            for rule_id in cfg["mutations"]:  # type: ignore[union-attr]
                covered_sql.add((table_name, str(rule_id)))

    uncovered = sorted(all_registered_sql - covered_sql)
    extra = sorted(covered_sql - all_registered_sql)
    assert not uncovered, f"Catalog SQL rules missing mutation coverage: {uncovered}"
    assert not extra, f"Mutation test cases for non-existent SQL rules: {extra}"
    assert len(all_registered_sql) >= 53

    # Execute companion SQL mutation cases (core and spine run in their dedicated tests).
    companion_targets = {
        "usps_spm_county_rollup": (
            USPS_SPM_COUNTY_ROLLUP_SCHEMA,
            USPS_SPM_COUNTY_ROLLUP_CLEAN_SPEC,
        ),
        "precinct_2024_expansion": (
            rdh_exp.PRECINCT_2024_EXPANSION_SCHEMA,
            rdh_exp.DATASET_SPECS["precinct_2024_expansion"],
        ),
    }
    for table_name, cfg in _COMPANION_SQL_CASES.items():
        schema_c, spec_c = companion_targets[table_name]
        clean_row = dict(cfg["clean"])  # type: ignore[arg-type]
        clean_pq = tmp_path / f"{table_name}__clean.parquet"
        write_parquet_atomic(
            apply_arrow_schema(pd.DataFrame([clean_row]), schema_c),
            clean_pq,
        )
        contract = build_odcs_contract_from_parquet(clean_pq, spec_c)
        clean_rep = evaluate_parquet_quality(clean_pq, contract, engine=engine)
        assert clean_rep["decision"] == "passed", clean_rep

        for rule_id, patch in cfg["mutations"].items():  # type: ignore[union-attr]
            bad_pq = tmp_path / f"{table_name}__{rule_id}.parquet"
            write_parquet_atomic(
                apply_arrow_schema(
                    pd.DataFrame([{**clean_row, **patch}]),
                    schema_c,
                ),
                bad_pq,
            )
            bad_rep = evaluate_parquet_quality(bad_pq, contract, engine=engine)
            assert bad_rep["decision"] == "failed", (table_name, rule_id)
            assert any(
                v["rule_id"] == rule_id and v["observed"] == 1 for v in bad_rep["violations"]
            ), (table_name, rule_id, bad_rep["violations"])


def test_verify_catalog_odcs_parity_rejects_lineage_counter_tampering(tmp_path: Path) -> None:
    """verify_catalog_odcs_parity reconciles manifest.json lineage counters against lineage.json."""
    from companions.odcs import verify_catalog_odcs_parity

    data_dir = tmp_path / "data"
    odcs_dir = tmp_path / "odcs"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "State_Abbr": pd.Series(["VA"], dtype="string"),
                "state_fips": pd.Series(["51"], dtype="string"),
                "state_full": pd.Series(["Virginia"], dtype="string"),
                "ocd_id": pd.Series(["ocd-division/country:us/state:va"], dtype="string"),
                "is_territory": pd.Series([False], dtype="bool"),
                "eavs_reporting_grain": pd.Series(["county"], dtype="string"),
                "admin_authority_grain": pd.Series(["county"], dtype="string"),
                "has_county_election_admin": pd.Series([True], dtype="bool"),
            }
        ),
        data_dir / "enriched/companions/dimensions/dim_state.parquet",
    )
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)

    clean = verify_catalog_odcs_parity(data_dir, odcs_dir=odcs_dir)
    assert clean["ok"] is True, clean

    manifest_path = odcs_dir / "manifest.json"
    orig_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    # Tamper omitted_optional_local_lineage_ref_count
    tampered_omitted = {
        **orig_manifest,
        "omitted_optional_local_lineage_ref_count": int(
            orig_manifest.get("omitted_optional_local_lineage_ref_count", 0)
        )
        + 7,
    }
    manifest_path.write_text(json.dumps(tampered_omitted, indent=2), encoding="utf-8")
    rep_omitted = verify_catalog_odcs_parity(data_dir, odcs_dir=odcs_dir)
    assert rep_omitted["ok"] is False
    assert any(
        "omitted_optional_local_lineage_ref_count" in err
        for err in rep_omitted["graph_topology_errors"]
    ), rep_omitted["graph_topology_errors"]

    # Tamper dangling_local_lineage_ref_count
    tampered_dangling = {
        **orig_manifest,
        "dangling_local_lineage_ref_count": int(
            orig_manifest.get("dangling_local_lineage_ref_count", 0)
        )
        + 3,
    }
    manifest_path.write_text(json.dumps(tampered_dangling, indent=2), encoding="utf-8")
    rep_dangling = verify_catalog_odcs_parity(data_dir, odcs_dir=odcs_dir)
    assert rep_dangling["ok"] is False
    assert any(
        "dangling_local_lineage_ref_count" in err for err in rep_dangling["graph_topology_errors"]
    ), rep_dangling["graph_topology_errors"]
