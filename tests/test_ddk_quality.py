"""Tests for declarative ODCS quality rules and DDK SQL counter execution."""

from __future__ import annotations

import importlib.util
import json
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
from eavs.io import write_parquet_atomic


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
        pytest.skip("ddk.odcs_sql_counters not installed / not on PYTHONPATH")
    engines = _available_duckdb_engines()
    if not engines:
        pytest.skip("Neither duckdb Python package nor duckdb CLI is available")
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
            pytest.skip("DDK CLI / blake3 dependency unavailable in active environment")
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

    from ddk.conformance import missing_catalog_check_ids

    project = json.loads(project_path.read_text(encoding="utf-8"))
    missing = missing_catalog_check_ids(project, report)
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


def test_enum_emits_rfc0033_objects_and_validates_with_ddk() -> None:
    schema, contract = _synthetic_contract_and_schema()
    props = {p["name"]: p for p in contract["schema"][0]["properties"]}
    assert props["status"]["enum"] == [{"value": "ok"}, {"value": "warn"}, {"value": "gated"}]
    assert props["rate"]["logicalTypeOptions"] == {"format": "f64", "minimum": 0.0, "maximum": 1.0}
    assert props["State_Abbr"]["logicalTypeOptions"]["minLength"] == 2
    assert props["State_Abbr"]["logicalTypeOptions"]["maxLength"] == 2
    assert props["State_Abbr"]["logicalTypeOptions"]["pattern"] == r"^[A-Z]{2}$"
    assert len(contract["schema"][0]["quality"]) == 2
    assert_odcs_arrow_parity(schema, contract)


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

    clean_rep = evaluate_catalog_quality(
        odcs_dir, data_dir=data_dir, engine=engine, include_join_metrics=True
    )
    assert clean_rep["decision"] == "passed", clean_rep
    assert any(
        j["status"] == "passed" and j["unmatched_rows"] == 0 for j in clean_rep["join_metrics"]
    )

    # Corrupt state_po to create an orphan FK -> must fail closed!
    orphan_df = pd.read_parquet(data_dir / "external/medsl/medsl_countypres_clean.parquet")
    orphan_df.loc[0, "state_po"] = "ZZ"
    write_parquet_atomic(orphan_df, data_dir / "external/medsl/medsl_countypres_clean.parquet")
    emit_catalog_odcs_contracts(data_dir, out_dir=odcs_dir)

    bad_rep = evaluate_catalog_quality(
        odcs_dir, data_dir=data_dir, engine=engine, include_join_metrics=True
    )
    assert bad_rep["decision"] == "failed"
    assert any(v["kind"] == "join_orphan" and v["observed"] == 1 for v in bad_rep["violations"])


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
    if _has_ddk_counters():
        monkeypatch.setitem(sys.modules, "duckdb", None)
        monkeypatch.setattr(shutil, "which", lambda _cmd: None)
        monkeypatch.delenv("DDK_DOCSPEC_BINARY", raising=False)
        monkeypatch.delenv("DDK_DOCSPEC_BIN", raising=False)
        with pytest.raises(RuntimeError, match="No SQL quality engine available"):
            evaluate_parquet_quality(pq_path, contract, engine="auto")


def test_staged_catalog_contracts_compile_with_zero_unmapped() -> None:
    if not _has_ddk_counters():
        pytest.skip("ddk.odcs_sql_counters not installed / not on PYTHONPATH")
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
    assert manifest["contract_count"] >= 45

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
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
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
                    "margin_pct": 0.0,
                }
            ],
            schema=schema,
        ),
        pq_path,
    )
    rep = evaluate_parquet_quality(pq_path, contract, engine=engine)
    assert rep["decision"] == "passed", rep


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
    if _has_ddk_counters():
        with pytest.raises(ValueError, match="Duplicate table_name"):
            evaluate_catalog_quality(odcs_dir, data_dir=data_dir, engine="duckdb-cli")
