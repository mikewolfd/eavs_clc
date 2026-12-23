"""Tests for standalone ODCS v3.2.0 contract generation and exact Arrow parity."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import re

from loguru import logger
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.odcs import (
    _IDENTIFIER_LISTS,
    CONCEPT_REGISTRY,
    DDK_ARROW_EXACT_PROFILE,
    ODCS_API_VERSION,
    DatasetSpec,
    RelationshipSpec,
    _with_identifier_links,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
    discover_registered_dataset_specs_with_diagnostics,
    emit_catalog_odcs_contracts,
    verify_catalog_graph_topology,
    verify_catalog_odcs_parity,
    verify_concept_type_consistency,
    verify_odcs_arrow_parity,
    write_odcs_contract,
)
from eavs.io import file_sha256, write_parquet_atomic

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "data"
# Vendored canonical RefSpec identifier definitions bundle (Formspec Labs LLC, CC BY 4.0).
REFSPEC_BUNDLE_PATH = REPO_ROOT / "tests" / "fixtures" / "definitions-bundle.v1.json"
REFSPEC_BUNDLE_SHA256 = "cce56c00320e86a4ba9325e2aa143a3315c3ed9547aaadaf880ff1d6e0c67e39"


def test_odcs_roundtrip_exact_arrow_types_and_concepts(tmp_path: Path) -> None:
    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("county_fips_2022", pa.string(), nullable=True),
            pa.field("bioguide_id", pa.string(), nullable=True),
            pa.field("turnout_rate", pa.float64(), nullable=True),
            pa.field("exact_amount", pa.decimal128(12, 2), nullable=True),
            pa.field("is_active", pa.bool_(), nullable=False),
            pa.field("election_date", pa.date32(), nullable=True),
            pa.field("captured_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.field("raw_digest", pa.binary(32), nullable=True),
            pa.field("tags", pa.list_(pa.field("element", pa.string(), nullable=True))),
            pa.field(
                "bounds",
                pa.struct(
                    [
                        pa.field("lo", pa.float64(), nullable=True),
                        pa.field("hi", pa.float64(), nullable=True),
                    ]
                ),
            ),
        ]
    )
    spec = DatasetSpec(
        dataset_id="mart_sample_turnout",
        table_name="mart_sample_turnout",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="eavs_geo_bridge",
                to_columns=("county_fips_2022",),
                relationship_type="project_rule",
                description="Bitemporal county bridge (never owl:sameAs across CT/VA splits).",
            ),
        ),
        concept_tags={"turnout_rate": "residual-vote-rate"},
        caveats=("Ecological inference caveat applies.",),
    )

    contract = build_odcs_contract(schema, spec)
    assert contract["apiVersion"] == ODCS_API_VERSION
    assert contract["kind"] == "DataContract"
    assert any(
        cp["vendor"] == "ddk" and cp["value"] == DDK_ARROW_EXACT_PROFILE
        for cp in contract["customProperties"]
    )
    assert_odcs_arrow_parity(schema, contract)

    # Verify canonical RefSpec URN reused on bioguide_id and declared relationship preserved
    props_by_name = {p["name"]: p for p in contract["schema"][0]["properties"]}
    bio_concepts = {
        cp["property"]: cp["value"]
        for cp in props_by_name["bioguide_id"]["customProperties"]
        if cp["vendor"] == "ddk"
    }
    assert bio_concepts["concept"] == "urn:ddk:legislative:concept:bioguide-id"
    assert bio_concepts["conceptKind"] == "identifier"
    assert props_by_name["bioguide_id"]["logicalTypeOptions"]["pattern"] == r"^[A-Z][0-9]{6}$"
    assert props_by_name["county_fips_2022"]["logicalTypeOptions"]["pattern"] == r"^[0-9]{5}$"
    assert props_by_name["State_Abbr"]["logicalTypeOptions"]["pattern"] == r"^[A-Z]{2}$"
    assert props_by_name["Year"]["primaryKey"] is True
    assert props_by_name["Year"]["primaryKeyPosition"] == 1
    rel_out = contract["schema"][0]["relationships"][0]
    assert rel_out["type"] == "foreignKey"
    assert rel_out["from"] == "mart_sample_turnout.county_fips_2022"
    assert rel_out["to"] == "eavs_geo_bridge.county_fips_2022"
    assert "description" not in rel_out
    assert any(
        cp["vendor"] == "ddk" and cp["property"] == "match" and cp["value"] == "project_rule"
        for cp in rel_out["customProperties"]
    )
    # DDK EXACT_PROFILE requires physicalType omitted on temporal and nested container types
    for col_no_pt in ("captured_at", "tags", "bounds"):
        assert "physicalType" not in props_by_name[col_no_pt]

    # Write Parquet + ODCS JSON and verify file roundtrip
    out_pq = tmp_path / "mart_sample_turnout.parquet"
    empty_table = pa.Table.from_arrays([pa.array([], type=f.type) for f in schema], schema=schema)
    pq.write_table(empty_table, out_pq)

    out_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(out_pq, spec),
        tmp_path / "mart_sample_turnout.odcs.json",
    )
    loaded = json.loads(out_odcs.read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(out_pq, loaded)


def test_odcs_detects_type_order_and_nullability_drift() -> None:
    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=True),
        ]
    )
    spec = DatasetSpec(
        dataset_id="drift_test",
        table_name="drift_test",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year",),
    )
    contract = build_odcs_contract(schema, spec)

    # Type widening drift (i64 -> i32)
    wrong_type = pa.schema(
        [
            pa.field("Year", pa.int32(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=True),
        ]
    )
    assert any("Arrow type mismatch" in e for e in verify_odcs_arrow_parity(wrong_type, contract))

    # Column order drift
    wrong_order = pa.schema(
        [
            pa.field("State_Abbr", pa.string(), nullable=True),
            pa.field("Year", pa.int64(), nullable=False),
        ]
    )
    assert any(
        "Column name/order mismatch" in e for e in verify_odcs_arrow_parity(wrong_order, contract)
    )

    # Nullability drift
    wrong_null = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=True),
            pa.field("State_Abbr", pa.string(), nullable=True),
        ]
    )
    with pytest.raises(ValueError, match="nullability mismatch"):
        assert_odcs_arrow_parity(wrong_null, contract)

    # Unknown concept fails closed
    bad_spec = DatasetSpec(
        dataset_id="bad_concept",
        table_name="bad_concept",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        concept_tags={"Year": "nonexistent-concept-xyz"},
    )
    with pytest.raises(ValueError, match="Unknown DDK concept"):
        build_odcs_contract(schema, bad_spec)

    # Explicit concept_tags referencing a missing column fails closed
    missing_col_spec = DatasetSpec(
        dataset_id="missing_concept_col",
        table_name="missing_concept_col",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        concept_tags={"nonexistent_col": "state-abbr"},
    )
    with pytest.raises(ValueError, match="concept_tags missing columns"):
        build_odcs_contract(schema, missing_col_spec)

    # Non-string physical types (binary / Null) never receive string regex pattern even when
    # enforce_concept_types=False
    bin_contract = build_odcs_contract(
        pa.schema([pa.field("State_Abbr", pa.binary(), nullable=True)]),
        DatasetSpec(
            dataset_id="binary_pattern_guard",
            table_name="binary_pattern_guard",
            tier="A",
            origin="publisher",
            entity_grain="voter_aggregate",
        ),
        enforce_concept_types=False,
    )
    bin_opts = bin_contract["schema"][0]["properties"][0].get("logicalTypeOptions") or {}
    assert "pattern" not in bin_opts


def test_odcs_enforces_canonical_concept_types_sentinel_guard_and_utf8_normalization(
    tmp_path: Path,
) -> None:
    """Every tagged concept enforces one physical Arrow type across tables and sentinel matrices."""
    import pandas as pd

    spec_base = DatasetSpec(
        dataset_id="concept_guard_test",
        table_name="concept_guard_test",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
    )
    # 1. Single-table build fails closed on Int32 Year, LargeUtf8 State_Abbr, or Int64 county_fips.
    for bad_field in (
        pa.field("Year", pa.int32(), nullable=False),
        pa.field("State_Abbr", pa.large_string(), nullable=True),
        pa.field("county_fips_2022", pa.int64(), nullable=True),
        pa.field("cvap_est", pa.float64(), nullable=True),
    ):
        with pytest.raises(ValueError, match="Concept type mismatch"):
            build_odcs_contract(pa.schema([bad_field]), spec_base)

    # 2. Sentinel matrix auto-tags identifiers (eavs_row_id/Year/State_Abbr/FIPSCode) ONLY,
    # never tagging Int8 sentinel codes (remov_novote/mail_rej_tot) as voter-count attributes.
    sent_schema = pa.schema(
        [
            pa.field("eavs_row_id", pa.string(), nullable=False),
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("FIPSCode", pa.string(), nullable=True),
            pa.field("remov_novote", pa.int8(), nullable=True),
            pa.field("mail_rej_tot", pa.int8(), nullable=True),
        ]
    )
    sent_spec = DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_sentinels",
        table_name="timeseries_sentinels",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        visibility="internal",
        tags=("core", "sentinels"),
    )
    sent_contract = build_odcs_contract(sent_schema, sent_spec)
    sent_props = {p["name"]: p for p in sent_contract["schema"][0]["properties"]}
    assert any(cp["property"] == "concept" for cp in sent_props["eavs_row_id"]["customProperties"])
    assert any(cp["property"] == "concept" for cp in sent_props["Year"]["customProperties"])
    assert not any(
        cp["property"] == "concept" for cp in sent_props["remov_novote"].get("customProperties", ())
    )
    assert not any(
        cp["property"] == "concept" for cp in sent_props["mail_rej_tot"].get("customProperties", ())
    )
    assert sent_props["remov_novote"]["description"]
    assert any(
        cp["property"] == "unit_scale" for cp in sent_props["remov_novote"]["customProperties"]
    )
    assert verify_concept_type_consistency([sent_contract]) == []

    # 3. Cross-table consistency allows differing nullability (required=True vs False) while
    # rejecting differing physical types on the same concept URN.
    pk_contract = build_odcs_contract(
        pa.schema([pa.field("county_fips_2022", pa.string(), nullable=False)]),
        DatasetSpec(
            dataset_id="pk_table",
            table_name="pk_table",
            tier="A",
            origin="rule",
            entity_grain="voter_aggregate",
        ),
    )
    fk_contract = build_odcs_contract(
        pa.schema([pa.field("county_fips_2022", pa.string(), nullable=True)]),
        DatasetSpec(
            dataset_id="fk_table",
            table_name="fk_table",
            tier="A",
            origin="publisher",
            entity_grain="voter_aggregate",
        ),
    )
    assert_concept_type_consistency([pk_contract, fk_contract])

    drifted_contract = build_odcs_contract(
        pa.schema([pa.field("county_fips_2022", pa.large_string(), nullable=True)]),
        DatasetSpec(
            dataset_id="drifted_table",
            table_name="drifted_table",
            tier="A",
            origin="publisher",
            entity_grain="voter_aggregate",
        ),
        enforce_concept_types=False,
    )
    drift_errs = verify_concept_type_consistency([pk_contract, drifted_contract])
    assert any("diverges from canonical" in e for e in drift_errs)
    assert any("Cross-table concept type conflict" in e for e in drift_errs)

    # 4. write_parquet_atomic normalizes pandas StringDtype (python & pyarrow storage) & Arrow
    # large_string to canonical Utf8 without mutating the caller DataFrame, including empty/NA.
    data_dir = tmp_path / "data"
    df_large = pd.DataFrame(
        {
            "eavs_row_id": pd.Series(["2024|VA|5101300000|ARLINGTON|1", pd.NA], dtype="string"),
            "Year": pd.Series([2024, 2024], dtype=pd.ArrowDtype(pa.int64())),
            "State_Abbr": pd.Series(["VA", None], dtype=pd.ArrowDtype(pa.large_string())),
            "county_fips_2022": pd.Series(["51013", pd.NA], dtype=pd.StringDtype(storage="python")),
            "note_obj": pd.Series(["ok", None], dtype=object),
        }
    )
    orig_dtypes = df_large.dtypes.to_dict()
    out_pq = write_parquet_atomic(df_large, data_dir / "cleaned" / "sample_utf8.parquet")
    assert df_large.dtypes.to_dict() == orig_dtypes
    written_schema = pq.read_schema(out_pq)
    for col in ("eavs_row_id", "State_Abbr", "county_fips_2022", "note_obj"):
        assert written_schema.field(col).type == pa.string()

    empty_large = pd.DataFrame(
        {
            "State_Abbr": pd.Series([], dtype=pd.ArrowDtype(pa.large_string())),
            "county_fips_2022": pd.Series([], dtype=pd.StringDtype(storage="python")),
        }
    )
    empty_pq = write_parquet_atomic(empty_large, tmp_path / "empty_utf8.parquet")
    empty_schema = pq.read_schema(empty_pq)
    assert empty_schema.field("State_Abbr").type == pa.string()
    assert empty_schema.field("county_fips_2022").type == pa.string()

    # 5. Catalog emit + verify_catalog_odcs_parity enforces concept type consistency fail-closed.
    res = emit_catalog_odcs_contracts(data_dir, include_tiers=("core",))
    assert res["manifest"]["concept_type_consistency_ok"] is True
    assert res["manifest"]["tagged_concept_count"] == 4
    report = verify_catalog_odcs_parity(data_dir, include_tiers=("core",))
    assert report["ok"] is True
    assert report["concept_type_errors"] == []

    # 6. Concept-type-only failure: Parquet AND ODCS JSON agree on LargeUtf8 (parity_errors == {}),
    # yet verify_catalog_odcs_parity / assert_catalog_odcs_parity still fail closed on concept type!
    from companions.odcs import assert_catalog_odcs_parity

    drifted_table = pa.table(
        {
            "eavs_row_id": pa.array(["2024|VA|5101300000|ARLINGTON|1"], type=pa.string()),
            "Year": pa.array([2024], type=pa.int64()),
            "State_Abbr": pa.array(["VA"], type=pa.large_string()),
            "county_fips_2022": pa.array(["51013"], type=pa.string()),
            "note_obj": pa.array(["ok"], type=pa.string()),
        }
    )
    pq.write_table(drifted_table, out_pq)
    c_path = res["out_dir"] / "cleaned" / "sample_utf8.odcs.json"
    bad_doc = json.loads(c_path.read_text(encoding="utf-8"))
    bad_doc["schema"][0]["properties"][2]["physicalType"] = "LargeUtf8"
    c_path.write_text(json.dumps(bad_doc, indent=2), encoding="utf-8")
    m_path = res["out_dir"] / "manifest.json"
    m_doc = json.loads(m_path.read_text(encoding="utf-8"))
    m_doc["contracts"][0]["contract_sha256"] = file_sha256(c_path)
    m_doc["contracts"][0]["parquet_sha256"] = file_sha256(out_pq)
    m_doc["contracts"][0]["row_count"] = 1
    m_path.write_text(json.dumps(m_doc, indent=2), encoding="utf-8")
    concept_only_report = verify_catalog_odcs_parity(data_dir, include_tiers=("core",))
    assert concept_only_report["ok"] is False
    assert concept_only_report["parity_errors"] == {}
    assert concept_only_report["concept_type_errors"]
    with pytest.raises(ValueError, match="concept_type_errors"):
        assert_catalog_odcs_parity(data_dir, include_tiers=("core",))

    # 7. Non-object JSON ([]) on disk reports clean parity_errors instead of AttributeError.
    c_path.write_text("[]\n", encoding="utf-8")
    non_obj_report = verify_catalog_odcs_parity(data_dir, include_tiers=("core",))
    assert non_obj_report["ok"] is False
    assert any(
        "expected object" in err
        for err in non_obj_report["parity_errors"].get("cleaned/sample_utf8.parquet", [])
    )

    # 8. Two-phase emit_catalog_odcs_contracts writes ZERO files when any table fails concept check.
    atomic_dir = tmp_path / "atomic_data"
    write_parquet_atomic(df_large, atomic_dir / "cleaned" / "a_good.parquet")
    pq.write_table(drifted_table, atomic_dir / "cleaned" / "b_drifted.parquet")
    atomic_odcs_out = tmp_path / "atomic_odcs_out"
    with pytest.raises(ValueError, match="Concept type mismatch"):
        emit_catalog_odcs_contracts(atomic_dir, out_dir=atomic_odcs_out, include_tiers=("core",))
    assert not atomic_odcs_out.exists()


def test_all_registered_companion_schemas_match_canonical_concept_types() -> None:
    """Every declared Arrow/tuple schema and DatasetSpec across all 6 packages matches canonical."""
    import importlib

    from companions.odcs import (
        _property_type_signature,
        arrow_type_to_odcs,
        infer_default_concept_tags,
    )

    def _extract_schemas(mod: object) -> dict[str, pa.Schema]:
        found: dict[str, pa.Schema] = {}
        for attr_name, val in vars(mod).items():
            if isinstance(val, pa.Schema):
                found[attr_name] = val
            elif (
                isinstance(val, (tuple, list))
                and val
                and all(
                    isinstance(item, tuple)
                    and len(item) == 2
                    and isinstance(item[0], str)
                    and isinstance(item[1], pa.DataType)
                    for item in val
                )
            ):
                found[attr_name] = pa.schema(list(val))
        return found

    packages = ("eavs", "usda_ers", "medsl", "verified_voting", "census_context", "companions")
    checked_schemas = 0
    mismatches: list[str] = []

    for pkg in packages:
        for py_path in sorted((REPO_ROOT / pkg).rglob("*.py")):
            if py_path.name.startswith("__"):
                continue
            modname = ".".join(py_path.relative_to(REPO_ROOT).with_suffix("").parts)
            mod = importlib.import_module(modname)
            schemas = _extract_schemas(mod)

            specs: list[DatasetSpec] = []
            specs_raw = getattr(mod, "DATASET_SPECS", None)
            if isinstance(specs_raw, dict):
                specs.extend(s for s in specs_raw.values() if isinstance(s, DatasetSpec))
            elif isinstance(specs_raw, (list, tuple)):
                specs.extend(s for s in specs_raw if isinstance(s, DatasetSpec))
            single_spec = getattr(mod, "DATASET_SPEC", None)
            if isinstance(single_spec, DatasetSpec):
                specs.append(single_spec)

            for sname, schema in schemas.items():
                checked_schemas += 1
                inferred = infer_default_concept_tags([f.name for f in schema])
                for fld in schema:
                    ckey = inferred.get(fld.name)
                    if ckey is None:
                        continue
                    actual = _property_type_signature(
                        arrow_type_to_odcs(fld.type, field_name=fld.name)
                    )
                    canon = CONCEPT_REGISTRY[ckey].type_signature
                    if actual != canon:
                        mismatches.append(
                            f"{modname}.{sname}.{fld.name} ({ckey}): {actual} != {canon}"
                        )

            for spec in specs:
                for col, ckey in spec.concept_tags.items():
                    if ckey is None:
                        continue
                    if ckey not in CONCEPT_REGISTRY:
                        mismatches.append(
                            f"{modname}.{spec.dataset_id}.{col}: unknown concept {ckey}"
                        )
                        continue
                    canon = CONCEPT_REGISTRY[ckey].type_signature
                    matched = False
                    for sname, schema in schemas.items():
                        if col not in schema.names:
                            continue
                        matched = True
                        fld = schema.field(col)
                        actual = _property_type_signature(
                            arrow_type_to_odcs(fld.type, field_name=fld.name)
                        )
                        if actual != canon:
                            mismatches.append(
                                f"{modname}.{spec.dataset_id}/{sname}.{col} ({ckey}): "
                                f"{actual} != {canon}"
                            )
                    if not matched:
                        mismatches.append(
                            f"{modname}.{spec.dataset_id}.{col} ({ckey}): "
                            "concept_tags column not found in any module schema"
                        )

    assert checked_schemas >= 250
    assert mismatches == []


def test_dimensions_and_odcs_ddk_project_and_main_discovery(tmp_path: Path) -> None:
    """Dimensions, standalone definitions/, product.odps.json, project.ddk.json, and CLI."""
    import subprocess
    import sys

    import pandas as pd

    from companions.dimensions import build_all_dimensions
    from companions.odcs import (
        discover_registered_dataset_specs_with_diagnostics,
        verify_catalog_graph_topology,
    )

    # 1. Verify RefSpec Utf8 spine concepts match RefSpec verbatim
    assert CONCEPT_REGISTRY["icpsr-id"].type_signature == ("string", None, "Utf8")
    assert CONCEPT_REGISTRY["courtlistener-cluster-id"].type_signature == ("string", None, "Utf8")
    assert CONCEPT_REGISTRY["uf-vep"].type_signature == ("integer", "i64", "Int64")
    assert CONCEPT_REGISTRY["race-schema-vintage"].pattern == r"^spd15_(1997|2024)$"

    # 2. Verify registered specs include dimensions & marts and diagnostics list is well-typed
    reg, skipped = discover_registered_dataset_specs_with_diagnostics()
    assert isinstance(skipped, list)
    for required_key in (
        "dim_state",
        "dim_county_2020",
        "dim_county_2022",
        "dim_cd_118",
        "dim_cd_119",
        "dim_cd_120",
        "bridge_county_2020_2022",
        "mart_1_turnout_residual_votes",
        "mart_8_cd_rollups_cvr_forensics",
    ):
        assert required_key in reg

    # 3. Stage partial CT 09001 (only 2 of 23 towns -> must fall back uniformly to town_share)
    # AND complete CT 09013 Tolland (all 13 towns: 12 in 09110 + 1 in 09150 -> exact 0.60/0.40
    # voter shares!) plus SD 46102; verify partition-of-unity across EVERY 2020 legacy county.
    data_dir = tmp_path / "data"
    ts_rows = [
        {
            "eavs_row_id": "2024|CT|0900108070|BRIDGEPORT TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0900108070",
            "Jurisdiction_Name": "BRIDGEPORT TOWN",
            "regist_tot": 70_000.0,
        },
        {
            "eavs_row_id": "2024|CT|0900104720|BETHEL TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0900104720",
            "Jurisdiction_Name": "BETHEL TOWN",
            "regist_tot": 30_000.0,
        },
        {
            "eavs_row_id": "2024|SD|4610200000|OGLALA LAKOTA COUNTY|1",
            "Year": 2024,
            "State_Abbr": "SD",
            "FIPSCode": "4610200000",
            "Jurisdiction_Name": "OGLALA LAKOTA COUNTY",
            "regist_tot": 9_000.0,
        },
    ]
    gb_rows = [
        {
            "eavs_row_id": "2024|CT|0900108070|BRIDGEPORT TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0900108070",
            "county_fips_2020": "09001",
            "county_fips_2022": "09120",
        },
        {
            "eavs_row_id": "2024|CT|0900104720|BETHEL TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0900104720",
            "county_fips_2020": "09001",
            "county_fips_2022": "09190",
        },
        {
            "eavs_row_id": "2024|SD|4610200000|OGLALA LAKOTA COUNTY|1",
            "Year": 2024,
            "State_Abbr": "SD",
            "FIPSCode": "4610200000",
            "county_fips_2020": "46102",
            "county_fips_2022": "46102",
        },
    ]
    # Add all 13 towns of CT 09013 (12 in 09110 = 60k voters; 1 in 09150 = 40k voters)
    for idx in range(12):
        rid = f"2024|CT|09013{idx:05d}|TOLLAND_CAP_{idx}|1"
        ts_rows.append(
            {
                "eavs_row_id": rid,
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": f"09013{idx:05d}",
                "Jurisdiction_Name": f"TOLLAND_CAP_{idx}",
                "regist_tot": 5_000.0,
            }
        )
        gb_rows.append(
            {
                "eavs_row_id": rid,
                "Year": 2024,
                "State_Abbr": "CT",
                "FIPSCode": f"09013{idx:05d}",
                "county_fips_2020": "09013",
                "county_fips_2022": "09110",
            }
        )
    ts_rows.append(
        {
            "eavs_row_id": "2024|CT|0901399999|UNION TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0901399999",
            "Jurisdiction_Name": "UNION TOWN",
            "regist_tot": 40_000.0,
        }
    )
    gb_rows.append(
        {
            "eavs_row_id": "2024|CT|0901399999|UNION TOWN|1",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0901399999",
            "county_fips_2020": "09013",
            "county_fips_2022": "09150",
        }
    )
    ts_df = pd.DataFrame(ts_rows).assign(
        regist_actv=0,
        reg_tot=0,
        reg_rej=0,
        confnotc_tot=0,
        remov_tot=0,
        remov_novote=0,
        mail_ret=0,
        mail_rej_tot=0,
        prov_tot=0,
        prov_rej=0,
        turnout_tot=0,
    )
    gb_df = pd.DataFrame(gb_rows).assign(geo_resolution="county")
    write_parquet_atomic(ts_df, data_dir / "cleaned" / "timeseries.parquet")
    write_parquet_atomic(gb_df, data_dir / "cleaned" / "eavs_geo_bridge.parquet")

    dim_res = build_all_dimensions(data_dir)
    assert set(dim_res) == {
        "dim_state",
        "dim_county_2020",
        "dim_county_2022",
        "dim_cd_118",
        "dim_cd_119",
        "dim_cd_120",
        "bridge_county_2020_2022",
        "dim_vcu_jurisdiction",
    }
    assert dim_res["dim_state"]["row_count"] == 56
    bridge_df = pd.read_parquet(dim_res["bridge_county_2020_2022"]["parquet_path"])
    # Check 1:1 historical rename (46113 -> 46102)
    sd_row = bridge_df.loc[bridge_df["county_fips_2020"] == "46113"].iloc[0]
    assert sd_row["county_fips_2022"] == "46102"
    assert sd_row["bitemporal_relation_type"] == "renamed_1to1"
    # Partial CT 09001 (only 2/23 towns) MUST fall back cleanly to town_share (never > 1.0!)
    ct_09001 = bridge_df.loc[bridge_df["county_fips_2020"] == "09001"]
    assert float(ct_09001["voter_share_of_2020_county"].sum()) == pytest.approx(1.0)
    assert ct_09001["voter_share_of_2020_county"].tolist() == pytest.approx(
        ct_09001["town_share_of_2020_county"].tolist()
    )
    # Complete CT 09013 (all 13 towns) uses exact voter shares (0.60 / 0.40) instead of 12/13 & 1/13
    ct_09013_cap = bridge_df.loc[
        (bridge_df["county_fips_2020"] == "09013") & (bridge_df["county_fips_2022"] == "09110")
    ].iloc[0]
    assert float(ct_09013_cap["voter_share_of_2020_county"]) == pytest.approx(0.60)
    # Partition-of-unity holds across EVERY county_fips_2020 in bridge_county_2020_2022!
    sums_by_2020 = bridge_df.groupby("county_fips_2020")["voter_share_of_2020_county"].sum()
    assert (sums_by_2020 - 1.0).abs().max() < 1e-9

    # Verify vintage-suffix fallback resolution (e.g. non-default HUD vintage 2025q4)
    from companions.crosswalks.hud_zip import ZIP_COUNTY_CD119_SCHEMA
    from companions.odcs import _resolve_spec_for_parquet

    v_path = data_dir / "external" / "companions_local" / "zip_to_county_cd119_2025q4.parquet"
    v_spec = _resolve_spec_for_parquet(
        v_path,
        v_path.relative_to(data_dir),
        "tier_c",
        ZIP_COUNTY_CD119_SCHEMA,
        reg,
        set(),
    )
    assert v_spec.dataset_id == "crosswalks_hud_zip_to_county_cd119"
    assert v_spec.concept_tags["year"] == "crosswalk-vintage-year"
    assert v_spec.concept_tags["cd_geoid_119"] is None
    assert len(v_spec.relationships) == 3

    # Run `python -m companions.odcs` in a subprocess to verify __main__ double-import is fixed.
    odcs_out = tmp_path / "odcs_out"
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.odcs",
            "--data-dir",
            str(data_dir),
            "--out-dir",
            str(odcs_out),
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"python -m companions.odcs failed:\n{proc.stderr}"
    manifest = json.loads((odcs_out / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["graph_topology_ok"] is True
    assert manifest["relationship_count"] > 0
    assert manifest["definition_count"] > 0
    assert (odcs_out / "project.ddk.json").is_file()
    assert not (odcs_out / "product.odps.json").exists()
    assert list((odcs_out / "products").glob("*.odps.json"))
    assert list((odcs_out / "definitions").glob("*.json"))
    bundle_defs = _load_pinned_refspec_bundle(REFSPEC_BUNDLE_PATH, REFSPEC_BUNDLE_SHA256)
    emitted_refspec = sorted(
        p for p in (odcs_out / "definitions").glob("*.json") if p.stem in bundle_defs
    )
    assert emitted_refspec
    _verify_refspec_definitions_subset(REFSPEC_BUNDLE_PATH, REFSPEC_BUNDLE_SHA256, emitted_refspec)

    # Verify emitted project.ddk.json + contracts pass standalone topology check and --verify-only
    ddk_proj = json.loads((odcs_out / "project.ddk.json").read_text(encoding="utf-8"))
    contracts_by_rel = {
        e["contract_rel_path"]: json.loads(
            (odcs_out / e["contract_rel_path"]).read_text(encoding="utf-8")
        )
        for e in manifest["contracts"]
    }
    assert verify_catalog_graph_topology(contracts_by_rel, ddk_proj, odcs_dir=odcs_out) == []

    v_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "companions.odcs",
            "--data-dir",
            str(data_dir),
            "--out-dir",
            str(odcs_out),
            "--verify-only",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert v_proc.returncode == 0, f"--verify-only failed:\n{v_proc.stderr}"


@pytest.mark.real_data
def test_odcs_baseline_39_built_parquets_arrow_parity() -> None:
    """Every built Parquet passes exact ODCS Arrow parity and concept-type consistency."""
    buckets = ("cleaned", "external", "enriched", "processed")
    parquets = sorted(
        p for b in buckets if (DATA_DIR / b).is_dir() for p in (DATA_DIR / b).rglob("*.parquet")
    )
    if not parquets:
        pytest.skip("Built EAVS Parquet outputs not present under data/.")

    assert len(parquets) >= 39
    assert len(CONCEPT_REGISTRY) >= 20
    contracts: dict[str, dict[str, object]] = {}
    for pq_path in parquets:
        rel = pq_path.relative_to(DATA_DIR).as_posix()
        origin = "publisher" if rel.startswith("external/") else "rule"
        vis = "internal" if "anomalies" in pq_path.stem or "sentinels" in pq_path.stem else "public"
        spec = DatasetSpec(
            dataset_id=rel.removesuffix(".parquet").replace("/", "_"),
            table_name=pq_path.stem,
            tier="A",
            origin=origin,
            entity_grain="voter_aggregate",
            visibility=vis,
            physical_name=pq_path.name,
        )
        contract = build_odcs_contract_from_parquet(pq_path, spec)
        assert_odcs_arrow_parity(pq_path, contract)
        contracts[rel] = contract
    assert_concept_type_consistency(contracts)


def _emit_links(data_dir: Path, tables: dict[str, dict[str, list[object]]]) -> dict[str, dict]:
    """Write small tables at their real paths, emit the catalog, and return its links by ID."""
    for rel, columns in tables.items():
        path = data_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(columns), path)
    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs", strict_quality_columns=False)
    project = json.loads((data_dir / "odcs" / "project.ddk.json").read_text(encoding="utf-8"))
    return {r["id"].rsplit(":", 1)[-1]: r for r in project["catalog"]["relationships"]}


_DIM_STATE = {"State_Abbr": ["FL"], "state_fips": ["12"]}
_DIM_COUNTY_2022 = {"county_fips_2022": ["12001"], "State_Abbr": ["FL"]}


def _ends(links: dict[str, dict]) -> set[tuple[str, str]]:
    return {(r["source"]["dataset"], r["target"]["dataset"]) for r in links.values()}


@pytest.mark.parametrize(
    ("concept", "target", "column"),
    [
        ("state-abbr", "dim_state", "State_Abbr"),
        ("county-fips-2020", "dim_county_2020", "county_fips_2020"),
        ("county-fips-2022", "dim_county_2022", "county_fips_2022"),
        ("cd-118", "dim_cd_118", "cd_geoid_118"),
        ("cd-119", "dim_cd_119", "cd_geoid_119"),
        ("cd-120", "dim_cd_120", "cd_geoid_120"),
        ("census-block-2020", "census_rdo_2027_bef_cd120_sld26", "block_geoid_2020"),
    ],
)
def test_each_shared_identifier_links_to_its_own_list(
    concept: str, target: str, column: str
) -> None:
    spec = DatasetSpec(
        dataset_id="t",
        table_name="t",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        concept_tags={"an_odd_name": concept},
    )
    (link,) = _with_identifier_links(spec, ["an_odd_name"]).relationships
    assert (link.from_columns, link.to_dataset, link.to_columns) == (
        ("an_odd_name",),
        target,
        (column,),
    )
    # The list itself, an explicit skip_auto_links entry, and an already-declared link add nothing.
    as_list = replace(spec, table_name=target)
    assert _with_identifier_links(as_list, ["an_odd_name"]).relationships == ()
    skipped = replace(spec, skip_auto_links=("an_odd_name",))
    assert _with_identifier_links(skipped, ["an_odd_name"]).relationships == ()
    declared = replace(spec, relationships=(link,))
    assert _with_identifier_links(declared, ["an_odd_name"]).relationships == (link,)


def test_zip5_is_not_an_auto_linked_master_list() -> None:
    assert "zip5" not in _IDENTIFIER_LISTS
    spec = DatasetSpec(
        dataset_id="t",
        table_name="t",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        concept_tags={"zip5": "zip5", "recipient_zip5": "zip5"},
    )
    assert _with_identifier_links(spec, ["zip5", "recipient_zip5"]).relationships == ()


def test_superset_domain_tables_opt_out_of_broken_auto_links() -> None:
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    alfin_state = _with_identifier_links(specs["alfin_state_benchmarks"], ["Year", "State_Abbr"])
    assert not any(
        r.from_columns == ("State_Abbr",) and r.to_dataset == "dim_state"
        for r in alfin_state.relationships
    )

    alfin_county = _with_identifier_links(
        specs["alfin_county_units"],
        ["Year", "State_Abbr", "county_fips_2020", "county_fips_2022"],
    )
    assert not any(
        r.from_columns == ("county_fips_2020",) and r.to_dataset == "dim_county_2020"
        for r in alfin_county.relationships
    )
    assert any(
        r.from_columns == ("county_fips_2022",) and r.to_dataset == "dim_county_2022"
        for r in alfin_county.relationships
    )

    usps_fast = _with_identifier_links(
        specs["usps_fast_facility_routing_2026"],
        ["zip5", "state_abbr", "processing_facility_state", "primary_county_fips_2022"],
    )
    assert not any(
        r.from_columns == ("state_abbr",) and r.to_dataset == "dim_state"
        for r in usps_fast.relationships
    )
    assert any(
        r.from_columns == ("processing_facility_state",) and r.to_dataset == "dim_state"
        for r in usps_fast.relationships
    )
    assert any(
        r.from_columns == ("primary_county_fips_2022",) and r.to_dataset == "dim_county_2022"
        for r in usps_fast.relationships
    )


def test_every_identifier_list_is_tested() -> None:
    marks = test_each_shared_identifier_links_to_its_own_list.pytestmark  # type: ignore[attr-defined]
    assert {case[0] for case in marks[0].args[1]} == set(_IDENTIFIER_LISTS)


@pytest.mark.parametrize(
    ("table", "columns", "target", "target_columns"),
    [
        *(
            (
                f"mart_{name}",
                ("Year", "State_Abbr"),
                "mart_1_turnout_residual_votes",
                ("Year", "State_Abbr"),
            )
            for name in (
                "2_mail_rejection_lost_votes",
                "3_list_maintenance_policy",
                "4_polling_access_voter_exp",
                "5_tech_audits_certification",
                "6_governance_finance_shocks",
                "7_equity_disability_tribal_litigation",
            )
        ),
        (
            "irs_990_election_grants_2021_2025",
            ("object_id",),
            "irs_990_funder_filings_summary",
            ("object_id",),
        ),
        (
            "chen_2016_site_bg_wait_summary",
            ("polling_place_id",),
            "chen_2016_polling_buildings",
            ("polling_place_id",),
        ),
        (
            "scotus_shadow_docket_elections",
            ("term",),
            "scotus_shadow_docket_annual_summary",
            ("term",),
        ),
        ("vra_sec203", ("ST",), "dim_state", ("state_fips",)),
        (
            "eavs_medsl_presidential",
            ("Year", "medsl_join_fips"),
            "medsl_countypres_clean",
            ("year", "medsl_join_fips"),
        ),
        (
            "verified_voting_dre_audit_2024_jurisdiction",
            ("Year", "State_Abbr"),
            "verified_voting_dre_audit_2024_state",
            ("Year", "State_Abbr"),
        ),
        (
            "nc_mail_arrival_county_race_k11",
            ("Year", "county_fips_2022", "mail_channel"),
            "nc_mail_arrival_county_agg",
            ("Year", "county_fips_2022", "mail_channel"),
        ),
        (
            "precinct_block_weights_2024",
            ("election_year", "precinct_id_canonical"),
            "precinct_crosswalk_2024",
            ("election_year", "precinct_id_canonical"),
        ),
        *(
            (table, key, target, key)
            for table, key, target in (
                (
                    "verified_voting_dre_audit_2024_jurisdiction",
                    ("Year", "State_Abbr", "fips_10_digit"),
                    "verified_voting_2024",
                ),
                (
                    "law_in_force_master_panel",
                    ("State_Abbr", "election_date"),
                    "law_in_force_elections",
                ),
                (
                    "mail_lifecycle_funnel_7state",
                    ("Year", "county_fips_2022", "mail_channel"),
                    "nc_mail_arrival_county_agg",
                ),
                ("mart_3_list_maintenance_policy", ("Year", "State_Abbr"), "policy_survey"),
                ("mart_3_list_maintenance_policy", ("State_Abbr", "Year"), "jansa_dori_2004_2024"),
                (
                    "mart_4_polling_access_voter_exp",
                    ("Year", "State_Abbr", "county_fips_2022"),
                    "polling_wait_times_mrp_county",
                ),
                (
                    "mart_4_polling_access_voter_exp",
                    ("Year", "county_fips_2022"),
                    "county_polling_shock_features",
                ),
                (
                    "polling_wait_times_mrp_county",
                    ("Year", "county_fips_2022"),
                    "county_polling_shock_features",
                ),
            )
        ),
    ],
)
def test_links_that_a_tag_cannot_express_are_declared(
    table: str, columns: tuple[str, ...], target: str, target_columns: tuple[str, ...]
) -> None:
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    assert (columns, target, target_columns, "foreignKey") in {
        (r.from_columns, r.to_dataset, r.to_columns, r.relationship_type)
        for r in specs[table].relationships
    }


def test_law_in_force_events_omits_broken_scalar_supersedes_self_fk() -> None:
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    ev_spec = specs["law_in_force_events"]
    assert not any(r.from_columns == ("supersedes_event_id",) for r in ev_spec.relationships)
    assert any("semicolon-delimited" in c for c in ev_spec.caveats)


@pytest.mark.parametrize(
    ("table", "columns", "target", "condition"),
    [
        (
            "mail_lifecycle_funnel_7state",
            ("Year", "county_fips_2022", "mail_channel"),
            "nc_mail_arrival_county_agg",
            ("State_Abbr", "NC"),
        ),
        (
            "mart_4_polling_access_voter_exp",
            ("Year", "State_Abbr", "county_fips_2022"),
            "polling_wait_times_mrp_county",
            ("Year", 2024),
        ),
        (
            "mart_4_polling_access_voter_exp",
            ("Year", "county_fips_2022"),
            "county_polling_shock_features",
            ("Year", 2024),
        ),
        (
            "mart_4_polling_access_voter_exp",
            ("county_fips_2020",),
            "chen_2016_county_wait_times",
            ("has_chen_2016_wait_times", True),
        ),
        (
            "mart_3_list_maintenance_policy",
            ("State_Abbr", "Year"),
            "jansa_dori_2004_2024",
            ("has_jansa_dori", True),
        ),
        (
            "precinct_block_weights_2020",
            ("election_year", "precinct_id_canonical"),
            "precinct_canonical_crosswalk",
            ("has_canonical_precinct", True),
        ),
        (
            "law_in_force_master_panel",
            ("State_Abbr", "election_date"),
            "law_in_force_elections",
            ("has_tpm_election_row", True),
        ),
        (
            "law_in_force_master_panel",
            ("State_Abbr",),
            "verified_voting_audit_recount_laws",
            ("has_verified_voting_row", True),
        ),
        (
            "state_rates",
            ("Year", "State_Abbr"),
            "state_cvap_1yr",
            ("has_cvap", True),
        ),
        (
            "eavs_medsl_presidential",
            ("Year", "medsl_join_fips"),
            "medsl_countypres_clean",
            ("medsl_matched", True),
        ),
        ("mart_8_cd_rollups_cvr_forensics", ("cd_geoid",), "dim_cd_118", ("congress", 118)),
        ("mart_8_cd_rollups_cvr_forensics", ("cd_geoid",), "dim_cd_119", ("congress", 119)),
        ("mart_8_cd_rollups_cvr_forensics", ("cd_geoid",), "dim_cd_120", ("congress", 120)),
        (
            "mart_1_turnout_residual_votes",
            ("Year", "State_Abbr"),
            "state_rates",
            ("has_state_rates", True),
        ),
        (
            "mart_3_list_maintenance_policy",
            ("Year", "State_Abbr"),
            "policy_survey",
            ("has_policy_survey", True),
        ),
        (
            "mart_5_tech_audits_certification",
            ("Year", "State_Abbr"),
            "state_rates",
            ("has_state_rates", True),
        ),
    ],
)
def test_links_that_hold_for_some_rows_state_which(
    table: str,
    columns: tuple[str, ...],
    target: str,
    condition: tuple[str, str | int | bool],
) -> None:
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    (link,) = (r for r in specs[table].relationships if r.to_dataset == target)
    assert (link.from_columns, link.when_equals) == (columns, condition)
    odcs_rel = link.to_odcs_dict(from_table=table)
    when_props = [
        cp
        for cp in odcs_rel["customProperties"]
        if cp.get("vendor") == "ddk" and cp.get("property") == "when"
    ]
    assert when_props == [
        {
            "vendor": "ddk",
            "property": "when",
            "value": {"field": condition[0], "equals": condition[1]},
        }
    ]


def test_relationship_descriptions_and_unique_alternate_key_cardinalities() -> None:
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    (ps_rel,) = (
        r
        for r in specs["mart_3_list_maintenance_policy"].relationships
        if r.to_dataset == "policy_survey"
    )
    assert "2008+" in ps_rel.description

    for src_tbl, tgt_tbl, tgt_cols in (
        ("vra_sec203", "dim_state", ("state_fips",)),
        ("irs_990_election_grants_2021_2025", "irs_990_funder_filings_summary", ("object_id",)),
    ):
        (rel,) = (r for r in specs[src_tbl].relationships if r.to_dataset == tgt_tbl)
        assert rel.cardinality == "many_to_one"
        assert rel.to_columns == tgt_cols
        assert tgt_cols in specs[tgt_tbl].unique_keys

    # CA SVPREC M:1 preservation: precinct_crosswalk_2024 drops non-unique alternate key and
    # precinct_block_weights_2024 links many_to_many.
    assert specs["precinct_crosswalk_2024"].unique_keys == ()
    (pbw_rel,) = (
        r
        for r in specs["precinct_block_weights_2024"].relationships
        if r.to_dataset == "precinct_crosswalk_2024"
    )
    assert pbw_rel.cardinality == "many_to_many"
    assert pbw_rel.to_columns == ("election_year", "precinct_id_canonical")


@pytest.mark.parametrize(
    ("table", "column", "concept"),
    [
        *(
            (table, "county_fips", "county-fips-2022")
            for table in (
                "timeseries",
                "transparency_scorecard_jurisdiction",
                "uocava_anomalies",
            )
        ),
        ("irs_990_election_grants_2021_2025", "funder_ein", "ein"),
        ("irs_990_election_grants_2021_2025", "recipient_ein", "ein"),
        ("irs_990_funder_filings_summary", "funder_ein", "ein"),
        ("irs_990_election_grants_2021_2025", "recipient_state", "state-abbr"),
        ("irs_990_election_grants_2021_2025", "recipient_zip5", "zip5"),
        ("courtlistener_purcell_citations", "cited_cluster_id", "courtlistener-cluster-id"),
        ("courtlistener_purcell_citations", "citing_cluster_id", "courtlistener-cluster-id"),
        ("usps_fast_facility_routing_2026", "primary_county_fips_2022", "county-fips-2022"),
        ("usps_fast_facility_routing_2026", "processing_facility_state", "state-abbr"),
        ("usps_fast_facility_routing_2026", "processing_facility_zip5", "zip5"),
        ("usps_rto_county_exposure_2026", "primary_processing_facility_state", "state-abbr"),
    ],
)
def test_identifiers_under_other_names_are_tagged(table: str, column: str, concept: str) -> None:
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    assert specs[table].concept_tags[column] == concept


def test_a_column_cannot_link_to_itself(tmp_path: Path) -> None:
    contract = {
        "schema": [{"name": "t", "properties": [{"name": "a", "primaryKey": True}]}],
    }
    end = {"dataset": "t", "paths": [[{"field": "a"}]]}
    project = {
        "artifacts": {
            "t": {"kind": "dataset", "path": "t.odcs.json", "role": "derived", "origin": "rule"}
        },
        "catalog": {
            "relationships": [
                {"id": "loop", "source": end, "target": end, "cardinality": "many_to_one"}
            ]
        },
    }
    errors = verify_catalog_graph_topology({"t.odcs.json": contract}, project)
    assert [e for e in errors if "to themselves" in e]


def test_a_table_without_a_spec_links_by_column_name(tmp_path: Path) -> None:
    links = _emit_links(
        tmp_path,
        {
            "enriched/dim_state.parquet": _DIM_STATE,
            "enriched/dim_county_2022.parquet": _DIM_COUNTY_2022,
            "external/companions/brand_new_table.parquet": {
                "state_abbr": ["FL"],
                "county_fips_2022": ["12001"],
            },
        },
    )
    assert {k: r["target"]["paths"] for k, r in links.items()} == {
        "brand-new-table-to-dim-county-2022-county-fips-2022": [[{"field": "county_fips_2022"}]],
        "brand-new-table-to-dim-state-state-abbr": [[{"field": "State_Abbr"}]],
        "dim-county-2022-to-dim-state-state-abbr": [[{"field": "State_Abbr"}]],
    }


_PRECINCT = {
    "election_year": [2024],
    "State_Abbr": ["FL"],
    "county_fips_2022": ["12001"],
    "precinct_raw": ["1"],
    "precinct_id_canonical": ["2024:FL:12001:1"],
    "is_geographic_precinct": [True],
    "qa_status": ["PASS"],
}
_FOLDER = "external/companions_local/crosswalks/precinct_crosswalk_2024"


def test_state_files_become_one_table(tmp_path: Path) -> None:
    paths = [f"{_FOLDER}/state={state}.parquet" for state in ("FL", "GA")]
    ga_row = _PRECINCT | {
        "State_Abbr": ["GA"],
        "county_fips_2022": ["13001"],
        "precinct_id_canonical": ["2024:GA:13001:1"],
    }
    _emit_links(tmp_path, {paths[0]: _PRECINCT, paths[1]: ga_row})
    manifest = json.loads((tmp_path / "odcs" / "manifest.json").read_text(encoding="utf-8"))
    (entry,) = manifest["contracts"]
    assert (entry["table_name"], entry["row_count"]) == ("precinct_crosswalk_2024", 2)
    assert entry["partitions"] == [
        {
            "parquet_rel_path": path,
            "parquet_sha256": file_sha256(tmp_path / path),
            "partition_values": {"state": state},
            "row_count": 1,
        }
        for path, state in zip(paths, ("FL", "GA"), strict=True)
    ]
    assert verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")["ok"] is True


def test_a_plain_file_beside_state_files_is_its_own_table(tmp_path: Path) -> None:
    """Its name sorts between the two partitions."""
    _emit_links(
        tmp_path,
        {
            f"{_FOLDER}/state=FL.parquet": _PRECINCT,
            f"{_FOLDER}/state=FL_notes.txt.parquet": {"note": ["x"]},
            f"{_FOLDER}/state=GA.parquet": _PRECINCT | {"State_Abbr": ["GA"]},
        },
    )
    manifest = json.loads((tmp_path / "odcs" / "manifest.json").read_text(encoding="utf-8"))
    assert sorted(e["row_count"] for e in manifest["contracts"]) == [1, 2]


@pytest.mark.parametrize(
    ("second_file", "columns", "message"),
    [
        ("state=GA", _PRECINCT, r"state=GA.parquet: State_Abbr holds \['FL'\], not only 'GA'"),
        ("state=fl", _PRECINCT, r"state=fl.parquet: State_Abbr holds \['FL'\], not only 'fl'"),
        ("county=12001", _PRECINCT, "county=12001.parquet: no column holds partition 'county'"),
        (
            "state=GA",
            {k: v for k, v in _PRECINCT.items() if k != "precinct_raw"},
            "state=GA.parquet: .*precinct_raw",
        ),
        ("state=GA", _PRECINCT | {"election_year": ["2024"]}, "state=GA.parquet: .*election_year"),
    ],
)
def test_a_state_file_that_does_not_belong_is_refused(
    tmp_path: Path, second_file: str, columns: dict[str, list[object]], message: str
) -> None:
    """The catalog is not written, and a file that changes later fails verification."""
    good = _PRECINCT | {"State_Abbr": ["GA"]}
    files = {f"{_FOLDER}/state=AL.parquet": _PRECINCT | {"State_Abbr": ["AL"]}}
    with pytest.raises(ValueError, match=message):
        _emit_links(tmp_path / "new", files | {f"{_FOLDER}/{second_file}.parquet": columns})

    _emit_links(tmp_path / "old", files | {f"{_FOLDER}/state=GA.parquet": good})
    folder = tmp_path / "old" / _FOLDER
    (folder / "state=GA.parquet").unlink()
    pq.write_table(pa.table(columns), folder / f"{second_file}.parquet")
    report = verify_catalog_odcs_parity(tmp_path / "old", odcs_dir=tmp_path / "old" / "odcs")
    assert report["ok"] is False
    assert re.search(message, " ".join(report["parity_errors"][_FOLDER]))


def test_a_key_without_the_partition_column_is_refused(tmp_path: Path) -> None:
    """The same key could repeat in two state files, and no single file would show it."""
    event = {"event_id": ["e1"], "supersedes_event_id": [None], "State_Abbr": ["FL"]}
    event["supersedes_event_id"] = pa.array([None], type=pa.string())
    with pytest.raises(ValueError, match="lacks the partition column State_Abbr"):
        _emit_links(
            tmp_path,
            {"external/companions_local/policy/law_in_force_events/state=FL.parquet": event},
        )


def test_an_unkeyed_partitioned_table_is_refused(tmp_path: Path) -> None:
    """Every partitioned table must declare a non-empty primaryKey containing the partition col."""
    with pytest.raises(ValueError, match="lacks a declared primaryKey containing State_Abbr"):
        _emit_links(
            tmp_path,
            {"external/companions_local/unkeyed_parts/state=FL.parquet": {"State_Abbr": ["FL"]}},
        )


def test_verify_catches_deleted_and_unlisted_partitions_and_does_not_short_circuit(
    tmp_path: Path,
) -> None:
    paths = [f"{_FOLDER}/state={state}.parquet" for state in ("FL", "GA")]
    _emit_links(tmp_path, {paths[0]: _PRECINCT, paths[1]: _PRECINCT | {"State_Abbr": ["GA"]}})

    # 1. Deleting one partition fails verify_catalog_odcs_parity even though the folder remains.
    ga_path = tmp_path / paths[1]
    ga_bytes = ga_path.read_bytes()
    ga_path.unlink()
    rep_missing = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep_missing["ok"] is False
    assert any(
        "Missing partition file" in e and "state=GA.parquet" in e
        for e in rep_missing["parity_errors"][_FOLDER]
    )

    # Restore GA and drop an unlisted WY partition -> fails verify_catalog_odcs_parity.
    ga_path.write_bytes(ga_bytes)
    wy_path = tmp_path / f"{_FOLDER}/state=WY.parquet"
    pq.write_table(pa.table(_PRECINCT | {"State_Abbr": ["WY"]}), wy_path)
    rep_extra = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep_extra["ok"] is False
    assert any(
        "Unlisted partition file" in e and "state=WY.parquet" in e
        for e in rep_extra["parity_errors"][_FOLDER]
    )
    wy_path.unlink()

    # 2. Both schema drift AND wrong partition label on the same file are reported together.
    bad_ga = _PRECINCT | {"State_Abbr": ["FL"], "extra_col": [1]}
    pq.write_table(pa.table(bad_ga), ga_path)
    rep_both = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep_both["ok"] is False
    errs_joined = "\n".join(rep_both["parity_errors"][_FOLDER])
    assert "extra_col" in errs_joined
    assert "State_Abbr holds ['FL'], not only 'GA'" in errs_joined


def test_verify_topology_validates_when_field_and_type() -> None:
    contract_src = {
        "schema": [
            {
                "name": "src",
                "properties": [
                    {"name": "id", "logicalType": "string", "primaryKey": True},
                    {"name": "yr", "logicalType": "integer"},
                    {"name": "flag", "logicalType": "boolean"},
                ],
            }
        ]
    }
    contract_tgt = {
        "schema": [
            {
                "name": "tgt",
                "properties": [{"name": "id", "logicalType": "string", "primaryKey": True}],
            }
        ]
    }
    base_project = {
        "artifacts": {
            "src": {
                "kind": "dataset",
                "path": "src.odcs.json",
                "role": "derived",
                "origin": "rule",
            },
            "tgt": {
                "kind": "dataset",
                "path": "tgt.odcs.json",
                "role": "derived",
                "origin": "rule",
            },
        },
        "catalog": {
            "relationships": [
                {
                    "id": "rel-bad-field",
                    "source": {
                        "dataset": "src",
                        "paths": [[{"field": "id"}]],
                        "when": {"field": "missing_col", "equals": True},
                    },
                    "target": {"dataset": "tgt", "paths": [[{"field": "id"}]]},
                    "cardinality": "many_to_one",
                },
                {
                    "id": "rel-bad-type",
                    "source": {
                        "dataset": "src",
                        "paths": [[{"field": "id"}]],
                        "when": {"field": "yr", "equals": "2024"},
                    },
                    "target": {"dataset": "tgt", "paths": [[{"field": "id"}]]},
                    "cardinality": "many_to_one",
                },
                {
                    "id": "rel-bad-bool-as-int",
                    "source": {
                        "dataset": "src",
                        "paths": [[{"field": "id"}]],
                        "when": {"field": "flag", "equals": 1},
                    },
                    "target": {"dataset": "tgt", "paths": [[{"field": "id"}]]},
                    "cardinality": "many_to_one",
                },
            ]
        },
    }
    errors = verify_catalog_graph_topology(
        {"src.odcs.json": contract_src, "tgt.odcs.json": contract_tgt},
        base_project,
    )
    assert any("rel-bad-field" in e and "missing_col" in e for e in errors)
    assert any("rel-bad-type" in e and "logicalType 'integer'" in e for e in errors)
    assert any("rel-bad-bool-as-int" in e and "logicalType 'boolean'" in e for e in errors)


def test_unique_alternate_keys_emit_identities_and_allow_many_to_one(tmp_path: Path) -> None:
    links = _emit_links(
        tmp_path,
        {
            "enriched/dim_state.parquet": {"State_Abbr": ["FL"], "state_fips": ["12"]},
            "external/vra_sec203.parquet": {
                "S203_GEOID": ["12001"],
                "LANGUAGE": ["Spanish"],
                "ST": ["12"],
            },
        },
    )
    vra_link = links["vra-sec203-to-dim-state-st"]
    assert vra_link["cardinality"] == "many_to_one"
    assert vra_link["target"]["paths"] == [[{"field": "state_fips"}]]
    project = json.loads((tmp_path / "odcs" / "project.ddk.json").read_text(encoding="utf-8"))
    dim_ids = [
        tuple(f["path"][0]["field"] for f in i["fields"])
        for i in project["catalog"]["identities"]
        if i["dataset"] == "dim-state"
    ]
    assert ("State_Abbr",) in dim_ids
    assert ("state_fips",) in dim_ids
    assert verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")["ok"] is True


def test_links_within_a_table_and_links_for_some_rows(tmp_path: Path) -> None:
    # Self-FK infrastructure check (different source/target columns on same table)
    self_contract = {
        "schema": [
            {
                "name": "nodes",
                "properties": [
                    {"name": "node_id", "logicalType": "string", "primaryKey": True},
                    {"name": "parent_id", "logicalType": "string"},
                ],
            }
        ]
    }
    self_project = {
        "artifacts": {
            "nodes": {
                "kind": "dataset",
                "path": "nodes.odcs.json",
                "role": "derived",
                "origin": "rule",
            }
        },
        "catalog": {
            "relationships": [
                {
                    "id": "self-parent",
                    "source": {"dataset": "nodes", "paths": [[{"field": "parent_id"}]]},
                    "target": {"dataset": "nodes", "paths": [[{"field": "node_id"}]]},
                    "cardinality": "many_to_one",
                }
            ]
        },
    }
    assert verify_catalog_graph_topology({"nodes.odcs.json": self_contract}, self_project) == []

    links = _emit_links(
        tmp_path,
        {
            "enriched/dim_cd_118.parquet": {"cd_geoid_118": ["1201"]},
            "enriched/dim_cd_119.parquet": {"cd_geoid_119": ["1201"]},
            "enriched/dim_cd_120.parquet": {"cd_geoid_120": ["1201"]},
            "processed/marts/mart_8_cd_rollups_cvr_forensics.parquet": {
                "congress": [118, 119, 120],
                "cd_geoid": ["1201"] * 3,
                "State_Abbr": ["FL"] * 3,
            },
        },
    )
    mart = {k: r["source"]["when"] for k, r in links.items() if k.startswith("mart-8")}
    assert mart == {
        f"mart-8-cd-rollups-cvr-forensics-to-dim-cd-{n}-cd-geoid": {
            "field": "congress",
            "equals": n,
        }
        for n in (118, 119, 120)
    }


@pytest.mark.parametrize(
    ("tables", "message"),
    [
        pytest.param(
            {
                "enriched/dim_state.parquet": {"state_fips": ["12"]},
                "external/companions/brand_new_table.parquet": {"state_abbr": ["FL"]},
            },
            "missing columns",
            id="the target lacks its key",
        ),
        pytest.param(
            {
                "external/companions_local/litigation/"
                "scotus_shadow_docket_annual_summary.parquet": {"term": [2024]},
                "external/companions_local/litigation/scotus_shadow_docket_elections.parquet": {
                    "shadow_record_uid": ["s1"],
                    "State_Abbr": ["FL"],
                },
            },
            "term",
            id="the source lost a linked column",
        ),
        pytest.param(
            {
                "enriched/dim_cd_118.parquet": {"cd_geoid_118": ["1201"]},
                "processed/marts/mart_8_cd_rollups_cvr_forensics.parquet": {
                    "cd_geoid": ["1201"],
                    "State_Abbr": ["FL"],
                },
            },
            "missing columns .*congress",
            id="the source lost the column of a condition",
        ),
    ],
)
def test_a_link_that_cannot_be_published_is_an_error(
    tmp_path: Path, tables: dict[str, dict[str, list[object]]], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _emit_links(tmp_path, tables)


def test_a_link_to_an_absent_table_is_left_out_with_a_warning(tmp_path: Path) -> None:
    messages: list[str] = []
    sink = logger.add(messages.append, level="WARNING")
    try:
        links = _emit_links(
            tmp_path, {"external/companions/brand_new_table.parquet": {"state_abbr": ["FL"]}}
        )
    finally:
        logger.remove(sink)
    assert links == {}
    assert any("target is absent: {'dim_state': 1}" in m for m in messages)


def test_partitioned_table_catches_parquet_dir_rogue_file_and_corrupt_parquet(
    tmp_path: Path,
) -> None:
    """Partition checks catch *.parquet dirs, untracked rogue files, and corrupt files."""
    ga_row = _PRECINCT | {
        "State_Abbr": ["GA"],
        "county_fips_2022": ["13001"],
        "precinct_id_canonical": ["2024:GA:13001:1"],
    }
    _emit_links(
        tmp_path,
        {
            f"{_FOLDER}/state=FL.parquet": _PRECINCT,
            f"{_FOLDER}/state=GA.parquet": ga_row,
        },
    )
    folder = tmp_path / _FOLDER

    # 1. A directory named *.parquet inside the partitioned folder reports a clean error.
    bad_dir = folder / "state=NC.parquet"
    bad_dir.mkdir()
    rep_dir = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep_dir["ok"] is False
    assert any(
        "unexpected directory ending in '.parquet'" in msg
        for msg in rep_dir["parity_errors"].get(_FOLDER, [])
    )
    bad_dir.rmdir()

    # 2. An untracked non-Hive *.parquet file dropped into the partitioned folder fails closed.
    rogue = folder / "rogue_extra.parquet"
    pq.write_table(pa.table({"x": [1]}), rogue)
    rep_rogue = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep_rogue["ok"] is False
    assert any(
        "unexpected non-Hive '.parquet'" in msg
        for msg in rep_rogue["parity_errors"].get(_FOLDER, [])
    )
    rogue.unlink()

    # 3. A 0-byte corrupt Parquet partition reports cleanly instead of crashing.
    (folder / "state=GA.parquet").write_bytes(b"")
    rep_corrupt = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep_corrupt["ok"] is False
    assert any(
        "unreadable Parquet" in msg or "ArrowInvalid" in msg or "Parquet" in msg
        for msg in rep_corrupt["parity_errors"].get(_FOLDER, [])
    )


def test_reemit_prunes_stale_contracts_and_definitions(tmp_path: Path) -> None:
    """Re-emitting a catalog removes stale unreferenced .odcs.json and definitions/*.json files."""
    pq_path = tmp_path / "enriched" / "dim_state.parquet"
    pq_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"State_Abbr": ["FL"], "state_fips": ["12"]}), pq_path)
    out_dir = tmp_path / "odcs"
    emit_catalog_odcs_contracts(tmp_path, out_dir=out_dir, strict_quality_columns=False)

    stale_contract = out_dir / "legacy" / "stale_table.odcs.json"
    stale_contract.parent.mkdir(parents=True, exist_ok=True)
    stale_contract.write_text("{}", encoding="utf-8")
    stale_def = out_dir / "definitions" / "stale-concept.json"
    stale_def.write_text("{}", encoding="utf-8")

    emit_catalog_odcs_contracts(tmp_path, out_dir=out_dir, strict_quality_columns=False)
    assert not stale_contract.exists()
    assert not stale_def.exists()
    assert not stale_contract.parent.exists()


def test_structural_gate_enforces_alternate_unique_keys_and_cross_partition_uniqueness(
    tmp_path: Path,
) -> None:
    """Structural gate enforces unique: true properties and multi-column catalog.identities."""
    from companions.odcs import verify_parquet_structural_invariants

    # 1. Single-column alternate unique key (dim_state.state_fips) catches duplicates and nulls.
    dim_path = tmp_path / "enriched" / "dim_state.parquet"
    dim_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table({"State_Abbr": ["FL", "GA"], "state_fips": ["12", "12"]}),
        dim_path,
    )
    emit_catalog_odcs_contracts(
        tmp_path, out_dir=tmp_path / "odcs_single", strict_quality_columns=False
    )
    rep_dup = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs_single")
    assert rep_dup["ok"] is False
    assert any(
        "Duplicate unique key" in e and "state_fips" in e
        for e in rep_dup["structural_errors"].get("enriched/dim_state.parquet", [])
    )

    dim_contract = json.loads(
        (tmp_path / "odcs_single" / "enriched" / "dim_state.odcs.json").read_text(encoding="utf-8")
    )
    null_dim = tmp_path / "null_dim.parquet"
    pq.write_table(
        pa.table({"State_Abbr": ["FL", "GA"], "state_fips": ["12", None]}),
        null_dim,
    )
    null_errs = verify_parquet_structural_invariants(null_dim, dim_contract)
    assert any("Null unique key" in e and "state_fips" in e for e in null_errs)

    # 2. precinct_crosswalk_2024 allows M:1 precinct_id_canonical (CA SVPREC guard), while an
    #    explicit multi-column catalog.identities key catches cross-partition duplicates.
    part_root = tmp_path / "part_dup"
    _emit_links(
        part_root,
        {
            f"{_FOLDER}/state=FL.parquet": _PRECINCT,
            f"{_FOLDER}/state=GA.parquet": _PRECINCT | {"State_Abbr": ["GA"]},
        },
    )
    assert verify_catalog_odcs_parity(part_root, odcs_dir=part_root / "odcs")["ok"] is True

    proj_path = part_root / "odcs" / "project.ddk.json"
    proj_doc = json.loads(proj_path.read_text(encoding="utf-8"))
    proj_doc["catalog"]["identities"] = [
        {
            "dataset": "precinct-crosswalk-2024",
            "kind": "key",
            "scope": "dataset_version",
            "fields": [
                {"path": [{"field": "election_year"}], "virtual": False, "physicalType": "Int64"},
                {
                    "path": [{"field": "precinct_id_canonical"}],
                    "virtual": False,
                    "physicalType": "Utf8",
                },
            ],
            "meaning": "Synthetic alternate unique key to test cross-partition enforcement.",
        }
    ]
    proj_path.write_text(json.dumps(proj_doc, indent=2) + "\n", encoding="utf-8")
    rep_cross = verify_catalog_odcs_parity(part_root, odcs_dir=part_root / "odcs")
    assert rep_cross["ok"] is False
    assert any(
        "Duplicate cross-partition unique key" in e and "precinct_id_canonical" in e
        for e in rep_cross["structural_errors"].get(_FOLDER, [])
    )


def test_verify_catalog_parity_rejects_duplicate_manifest_entries_and_metadata_drift(
    tmp_path: Path,
) -> None:
    """verify_catalog_odcs_parity fails closed on duplicate entries and manifest metadata drift."""
    ga_row = _PRECINCT | {
        "State_Abbr": ["GA"],
        "county_fips_2022": ["13001"],
        "precinct_id_canonical": ["2024:GA:13001:1"],
    }
    _emit_links(
        tmp_path,
        {
            "enriched/dim_state.parquet": {"State_Abbr": ["FL", "GA"], "state_fips": ["12", "13"]},
            f"{_FOLDER}/state=FL.parquet": _PRECINCT,
            f"{_FOLDER}/state=GA.parquet": ga_row,
        },
    )
    manifest_path = tmp_path / "odcs" / "manifest.json"
    orig = manifest_path.read_text(encoding="utf-8")

    # 1. Duplicate contract entry
    doc = json.loads(orig)
    doc["contracts"].append(dict(doc["contracts"][0]))
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    rep = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep["ok"] is False
    assert any(
        "Duplicate parquet_rel_path in manifest.json" in e
        for errs in rep["parity_errors"].values()
        for e in errs
    )

    # 2. Tampered contract_sha256
    doc = json.loads(orig)
    doc["contracts"][0]["contract_sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    rep = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep["ok"] is False
    assert any(
        "SHA-256 mismatch on contract" in e for errs in rep["parity_errors"].values() for e in errs
    )

    # 3. Wrong partition_values in manifest
    doc = json.loads(orig)
    for entry in doc["contracts"]:
        if "partitions" in entry:
            entry["partitions"][0]["partition_values"] = {"state": "ZZ"}
            break
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    rep = verify_catalog_odcs_parity(tmp_path, odcs_dir=tmp_path / "odcs")
    assert rep["ok"] is False
    assert any("partition_values" in e for errs in rep["parity_errors"].values() for e in errs)


def test_when_validation_is_unified_and_strict() -> None:
    """build_odcs_contract and verify_catalog_graph_topology enforce strict when validation."""
    schema = pa.schema(
        [
            pa.field("Year", pa.int64(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("flag", pa.bool_(), nullable=False),
        ]
    )

    # 1. build_odcs_contract rejects type mismatch on when_equals.
    bad_type_spec = DatasetSpec(
        dataset_id="when_type_bad",
        table_name="when_type_bad",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                when_equals=("Year", "2024"),
            ),
        ),
    )
    with pytest.raises(ValueError, match="logicalType 'integer', expected 'string'"):
        build_odcs_contract(schema, bad_type_spec)

    # 2. build_odcs_contract rejects when_equals overlapping a unique source key (one_to_one),
    # while permitting overlap on non-unique many_to_one source keys (like mart_4.Year == 2024).
    bad_unique_overlap = DatasetSpec(
        dataset_id="when_unique_overlap",
        table_name="when_unique_overlap",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="target_tbl",
                to_columns=("Year", "State_Abbr"),
                cardinality="one_to_one",
                when_equals=("Year", 2024),
            ),
        ),
    )
    with pytest.raises(ValueError, match="overlaps unique source key columns"):
        build_odcs_contract(schema, bad_unique_overlap)

    ok_many_overlap = replace(
        bad_unique_overlap,
        relationships=(replace(bad_unique_overlap.relationships[0], cardinality="many_to_one"),),
    )
    assert (
        build_odcs_contract(schema, ok_many_overlap)["schema"][0]["name"] == "when_unique_overlap"
    )

    # 3. verify_catalog_graph_topology rejects empty logicalType, unknown/mixed when keys,
    # and unique target key overlap.
    src_contract = {
        "schema": [
            {
                "name": "src_tbl",
                "properties": [
                    {"name": "Year", "logicalType": ""},
                    {"name": "State_Abbr", "logicalType": "string"},
                ],
            }
        ]
    }
    tgt_contract = {
        "schema": [
            {
                "name": "tgt_tbl",
                "properties": [
                    {
                        "name": "State_Abbr",
                        "logicalType": "string",
                        "primaryKey": True,
                        "primaryKeyPosition": 1,
                    }
                ],
            }
        ]
    }
    base_project = {
        "artifacts": {
            "src-tbl": {
                "kind": "dataset",
                "path": "src.odcs.json",
                "role": "derived",
                "origin": "rule",
            },
            "tgt-tbl": {
                "kind": "dataset",
                "path": "tgt.odcs.json",
                "role": "derived",
                "origin": "rule",
            },
        },
        "catalog": {
            "relationships": [
                {
                    "id": "r1",
                    "source": {
                        "dataset": "src-tbl",
                        "paths": [[{"field": "State_Abbr"}]],
                        "when": {"field": "Year", "equals": 2024},
                    },
                    "target": {
                        "dataset": "tgt-tbl",
                        "paths": [[{"field": "State_Abbr"}]],
                        "when": {"field": "State_Abbr", "equals": "FL"},
                    },
                    "cardinality": "many_to_one",
                },
                {
                    "id": "r2",
                    "source": {
                        "dataset": "src-tbl",
                        "paths": [[{"field": "State_Abbr"}]],
                        "when": {
                            "all": [{"field": "State_Abbr", "equals": "FL", "extra": 1}],
                            "field": "Year",
                        },
                    },
                    "target": {"dataset": "tgt-tbl", "paths": [[{"field": "State_Abbr"}]]},
                    "cardinality": "many_to_one",
                },
            ]
        },
    }
    errs = verify_catalog_graph_topology(
        {"src.odcs.json": src_contract, "tgt.odcs.json": tgt_contract}, base_project
    )
    assert any("r1" in e and "logicalType ''" in e for e in errs)
    assert any("r1" in e and "overlaps unique target key path" in e for e in errs)
    assert any("r2" in e and "cannot mix 'all'" in e for e in errs)


def test_blind_review_semantic_concept_and_scope_updates() -> None:
    """Blind-review domain fixes: restored usps_spm FK, calendar-year tags, and scope caveats."""
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    # After Wave 1D stripped synthetic 000xx USPS territory rows, usps_spm_county_rollup
    # restores its dim_county_2022 FK and county-fips-2022 concept tag.
    assert any(
        r.to_dataset == "dim_county_2022" and r.from_columns == ("county_fips_2022",)
        for r in specs["usps_spm_county_rollup"].relationships
    )
    assert specs["usps_spm_county_rollup"].skip_auto_links == ()

    for annual_tbl in (
        "eric_exit_multistate_panel_2009_2026",
        "mart_8_cd_rollups_cvr_forensics",
        "mail_lifecycle_funnel_7state",
        "nc_mail_arrival_county_agg",
        "nc_mail_arrival_county_race_k11",
        "wa_signature_late_rejections",
        "wi_md_or_az_mail_returns_2024_2026",
    ):
        assert specs[annual_tbl].concept_tags.get("Year") == "calendar-year", annual_tbl

    (cvap_rel,) = (
        r for r in specs["state_rates"].relationships if r.to_dataset == "state_cvap_1yr"
    )
    assert "excludes AS, GU, MP, VI" in cvap_rel.description

    (chen_rel,) = (
        r
        for r in specs["mart_4_polling_access_voter_exp"].relationships
        if r.to_dataset == "chen_2016_county_wait_times"
    )
    assert "2,307 matched rows of 2,313" in chen_rel.description
    assert "CT Planning Regions masked" in chen_rel.description

    (m1_sr,) = (
        r
        for r in specs["mart_1_turnout_residual_votes"].relationships
        if r.to_dataset == "state_rates"
    )
    assert "2020-2024" in m1_sr.description and "PR absent in 2022" in m1_sr.description

    for cty_mart in (
        "mart_2_mail_rejection_lost_votes",
        "mart_3_list_maintenance_policy",
        "mart_4_polling_access_voter_exp",
        "mart_6_governance_finance_shocks",
        "mart_7_equity_disability_tribal_litigation",
    ):
        assert any("Alaska" in c and "territories" in c for c in specs[cty_mart].caveats), cty_mart

    assert any("ca_svprec_strip_vbm_suffix" in c for c in specs["precinct_crosswalk_2024"].caveats)
    assert any("02261" in c for c in specs["alfin_county_units"].caveats)


def _load_pinned_refspec_bundle(
    bundle_path: Path,
    expected_sha256: str,
) -> dict[str, dict[str, object]]:
    """Load and SHA-256 verify a RefSpec definitions-bundle.v1.json using only stdlib."""
    data = bundle_path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected_sha256.lower():
        raise ValueError(f"{bundle_path} differs from the pinned SHA-256")
    doc = json.loads(data)
    if not isinstance(doc, dict) or "schemaVersion" not in doc:
        raise ValueError("Definitions bundle is missing schemaVersion")
    if isinstance(doc["schemaVersion"], bool) or doc["schemaVersion"] != 1:
        raise ValueError("Unsupported definitions bundle version")
    definitions = doc.get("definitions")
    if not isinstance(definitions, dict):
        raise ValueError("Definitions bundle is missing definitions object")
    return definitions


def _verify_refspec_definitions_subset(
    bundle_path: Path,
    expected_sha256: str,
    local_paths: Sequence[Path],
    *,
    expected_names: Collection[str] | None = None,
) -> dict[str, dict[str, object]]:
    """Verify a subset of local `<definition-name>.json` files against the pinned bundle."""
    definitions = _load_pinned_refspec_bundle(bundle_path, expected_sha256)
    if expected_names is not None:
        expected_set = set(expected_names)
        actual_set = {path.stem for path in local_paths}
        if actual_set != expected_set:
            missing = sorted(expected_set - actual_set)
            unexpected = sorted(actual_set - expected_set)
            raise ValueError(
                f"Definition subset mismatch: missing={missing}, unexpected={unexpected}"
            )
    matched: dict[str, dict[str, object]] = {}
    for path in local_paths:
        stem = path.stem
        if stem not in definitions:
            raise ValueError(f"{path} ({stem}) is missing from the pinned RefSpec bundle")
        if json.loads(path.read_bytes()) != definitions[stem]:
            raise ValueError(f"{path} does not match the pinned RefSpec definition")
        matched[stem] = definitions[stem]
    return matched


def _refspec_custom_props(defn: dict[str, object]) -> dict[tuple[str, str], object]:
    props = defn.get("customProperties", ())
    assert isinstance(props, list)
    return {
        (str(cp["vendor"]), str(cp["property"])): cp["value"]
        for cp in props
        if isinstance(cp, dict)
    }


def test_refspec_bundle_verification_rejects_drift_and_tampering(tmp_path: Path) -> None:
    """Stdlib bundle verification fails closed on drifted patterns, tampering, and missing IDs."""
    bundle_defs = _load_pinned_refspec_bundle(REFSPEC_BUNDLE_PATH, REFSPEC_BUNDLE_SHA256)
    defs_dir = tmp_path / "definitions"
    defs_dir.mkdir()

    # 1. Drifted county-fips-2022 pattern fails cleanly.
    county_path = defs_dir / "county-fips-2022.json"
    bad_county = json.loads(json.dumps(bundle_defs["county-fips-2022"]))
    bad_county["logicalTypeOptions"]["pattern"] = r"^[0-9]{4}$"
    county_path.write_text(json.dumps(bad_county), encoding="utf-8")
    with pytest.raises(ValueError, match="county-fips-2022.json does not match"):
        _verify_refspec_definitions_subset(
            REFSPEC_BUNDLE_PATH,
            REFSPEC_BUNDLE_SHA256,
            [county_path],
            expected_names=("county-fips-2022",),
        )

    # 2. Drifted cd-119 pattern (dropping water-only ZZ suffix) fails cleanly.
    cd_path = defs_dir / "cd-119.json"
    bad_cd = json.loads(json.dumps(bundle_defs["cd-119"]))
    bad_cd["logicalTypeOptions"]["pattern"] = r"^[0-9]{4}$"
    cd_path.write_text(json.dumps(bad_cd), encoding="utf-8")
    with pytest.raises(ValueError, match="cd-119.json does not match"):
        _verify_refspec_definitions_subset(
            REFSPEC_BUNDLE_PATH,
            REFSPEC_BUNDLE_SHA256,
            [cd_path],
            expected_names=("cd-119",),
        )

    # 3. Corrupted digest or tampered bundle bytes fail cleanly.
    county_path.write_text(json.dumps(bundle_defs["county-fips-2022"]), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        _verify_refspec_definitions_subset(REFSPEC_BUNDLE_PATH, "0" * 64, [county_path])
    tampered_bundle = tmp_path / "tampered-bundle.json"
    tampered_bundle.write_bytes(REFSPEC_BUNDLE_PATH.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="SHA-256"):
        _load_pinned_refspec_bundle(tampered_bundle, REFSPEC_BUNDLE_SHA256)

    # 4. Missing or boolean schemaVersion fails explicitly (never KeyError or silent accept).
    no_version = tmp_path / "no-version.json"
    no_version_bytes = json.dumps({"definitions": {}}).encode()
    no_version.write_bytes(no_version_bytes)
    with pytest.raises(ValueError, match="schemaVersion"):
        _load_pinned_refspec_bundle(no_version, hashlib.sha256(no_version_bytes).hexdigest())
    bool_version = tmp_path / "bool-version.json"
    bool_version_bytes = json.dumps({"schemaVersion": True, "definitions": {}}).encode()
    bool_version.write_bytes(bool_version_bytes)
    with pytest.raises(ValueError, match="Unsupported definitions bundle version"):
        _load_pinned_refspec_bundle(bool_version, hashlib.sha256(bool_version_bytes).hexdigest())

    # 5. Missing expected definition ID and unknown stem fail cleanly.
    with pytest.raises(ValueError, match="missing=\\['cd-119'\\]"):
        _verify_refspec_definitions_subset(
            REFSPEC_BUNDLE_PATH,
            REFSPEC_BUNDLE_SHA256,
            [county_path],
            expected_names=("county-fips-2022", "cd-119"),
        )
    unknown_path = defs_dir / "nonexistent-refspec-id.json"
    unknown_path.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="missing from the pinned RefSpec bundle"):
        _verify_refspec_definitions_subset(
            REFSPEC_BUNDLE_PATH, REFSPEC_BUNDLE_SHA256, [unknown_path]
        )


def test_refspec_canonical_concept_parity_and_geo_boundaries(tmp_path: Path) -> None:
    """Shared RefSpec concepts match pinned definitions-bundle.v1.json and geo boundaries."""
    from companions.odcs import build_concept_definition_doc

    refspec_samples: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
        "ein": (
            ("410417775", "360727175"),
            ("41-0417775", "12345678"),
        ),
        "courtlistener-court-id": (
            ("scotus", "ca9", "dcd"),
            ("SCOTUS", "-bad"),
        ),
        "courtlistener-cluster-id": (
            ("104523", "9812450"),
            ("", "abc123"),
        ),
        "state-abbr": (
            ("AL", "CT", "DC", "PR"),
            ("ca", "USA", "12"),
        ),
        "state-fips": (
            ("01", "09", "48", "72"),
            ("9", "010", "VA"),
        ),
        "county-fips-2020": (
            ("01001", "09001", "51515"),
            ("9001", "0900104720"),
        ),
        "county-fips-2022": (
            ("01001", "09110", "46102"),
            ("9110", "0919004720"),
        ),
        "ct-town-fips": (
            ("0900104720", "0919004720"),
            ("0600104720", "09001", "091900472"),
        ),
        "cd-118": (
            ("0101", "0200", "1198", "17ZZ"),
            ("902", "01", "17zz"),
        ),
        "cd-119": (
            ("0102", "0200", "7298", "17ZZ"),
            ("902", "01", "17zz"),
        ),
        "cd-120": (
            ("0102", "0200", "7298", "17ZZ"),
            ("902", "01", "17zz"),
        ),
        "sldu": (
            ("01001", "0200A", "0200T", "11001", "25D01", "25D40", "31001", "50ADD", "50WSR"),
            ("1001", "0200a", "0200U", "25D00", "25D41", "50A-1", "11ZZZ", "31ZZZ"),
        ),
        "sldl": (
            ("01001", "2401A", "2401C", "2701B", "3801A", "4601B", "50A-1", "50C25", "50YO2"),
            (
                "1001",
                "2401a",
                "2701C",
                "3801C",
                "4601C",
                "50ADD",
                "0200A",
                "25D01",
                "11ZZZ",
                "31ZZZ",
            ),
        ),
        "ocd-division-id": (
            (
                "ocd-division/country:us",
                "ocd-division/country:us/state:al/cd:2",
                "ocd-division/country:us/state:ak/cd:at-large",
            ),
            (
                "ocd-jurisdiction/country:us/state:al/government",
                "ocd-division/country:US/state:al",
                "ocd-division/country:us/",
            ),
        ),
    }

    defs_dir = tmp_path / "definitions"
    defs_dir.mkdir()
    emitted_paths: list[Path] = []
    for key in refspec_samples:
        out_path = defs_dir / f"{key}.json"
        out_path.write_text(
            json.dumps(build_concept_definition_doc(CONCEPT_REGISTRY[key]), indent=2) + "\n",
            encoding="utf-8",
        )
        emitted_paths.append(out_path)

    # Full JSON subset verification against pinned bundle (also checks uppercase digest handling).
    verified_defs = _verify_refspec_definitions_subset(
        REFSPEC_BUNDLE_PATH,
        REFSPEC_BUNDLE_SHA256.upper(),
        emitted_paths,
        expected_names=refspec_samples,
    )

    for key, (valid_samples, invalid_samples) in refspec_samples.items():
        expected_doc = verified_defs[key]
        expected_cprops = _refspec_custom_props(expected_doc)
        expected_urn = str(expected_cprops[("ddk", "concept")])
        expected_kind = str(expected_cprops[("ddk", "conceptKind")])
        expected_opts = expected_doc["logicalTypeOptions"]
        assert isinstance(expected_opts, dict)
        expected_pattern = str(expected_opts["pattern"])

        cdef = CONCEPT_REGISTRY[key]
        assert cdef.urn == expected_urn
        assert cdef.kind == expected_kind == "identifier"
        assert cdef.logical_type == expected_doc["logicalType"] == "string"
        assert cdef.physical_type == "Utf8"
        assert cdef.pattern == expected_pattern
        # RE2-clean: no Python-specific \d/\w/\s shorthands or lookarounds.
        for bad_tok in (r"\d", r"\w", r"\s", "(?=", "(?!", "(?<="):
            assert bad_tok not in expected_pattern, f"Non-RE2 token {bad_tok!r} in {key}"
        rx = re.compile(expected_pattern)
        for sample in valid_samples:
            assert rx.fullmatch(sample), f"{key} pattern rejected valid sample {sample!r}"
        for sample in invalid_samples:
            assert not rx.fullmatch(sample), f"{key} pattern accepted invalid sample {sample!r}"
        assert cdef.multiplicity == expected_cprops[("refspec", "multiplicity")]
        assert cdef.canonical_urls == tuple(
            entry["url"] for entry in expected_doc.get("authoritativeDefinitions", ())
        )
        assert cdef.usage_note == expected_cprops.get(("refspec", "usageNote"))

    # 1. Connecticut 2020 vs 2022 vintage separation (no owl:sameAs / exactMatch conflation).
    c20 = CONCEPT_REGISTRY["county-fips-2020"]
    c22 = CONCEPT_REGISTRY["county-fips-2022"]
    assert c20.urn != c22.urn
    assert c22.urn not in c20.exact_match and c20.urn not in c22.exact_match
    assert CONCEPT_REGISTRY["ct-town-fips"].urn == "urn:ddk:geography:concept:ct-town-fips"

    # 2. Zero HUD/SSDD conflation: CD vintages carry distinct URNs, HUD zip_to_county_cd119
    # suppresses raw HUD cd_geoid_119 while tagging Census-normalized cd_geoid_119_census,
    # and external_ddk_links scopes Mart 8 (congress, cd_geoid) per 118/119/120 vintage.
    assert len({CONCEPT_REGISTRY[k].urn for k in ("cd-118", "cd-119", "cd-120")}) == 3
    specs = {
        s.table_name: s for s in discover_registered_dataset_specs_with_diagnostics()[0].values()
    }
    hud_spec = specs["zip_to_county_cd119"]
    assert hud_spec.concept_tags.get("cd_geoid_119") is None
    assert hud_spec.concept_tags.get("cd_geoid_119_census") == "cd-119"

    from companions.odcs import build_external_ddk_links

    govinfo_cat = next(
        c
        for c in build_external_ddk_links()["external_catalogs"]
        if c["catalog_id"] == "spicygov_govinfo_congressional_tech"
    )
    mart8_cd_keys = [
        jk
        for jk in govinfo_cat["verified_anchor_join_keys"]
        if jk.get("anchor_tables") == ["mart_8_cd_rollups_cvr_forensics"]
    ]
    assert [(jk["concept_key"], jk.get("when_equals")) for jk in mart8_cd_keys] == [
        ("cd-118", {"congress": 118}),
        ("cd-119", {"congress": 119}),
        ("cd-120", {"congress": 120}),
    ]

    # 3. Zero USPS ZIP5 / Census ZCTA5 conflation, RE2-clean eavs-fips-10, and zcta3 usage_note.
    assert CONCEPT_REGISTRY["zip5"].urn == "urn:ddk:eavs:concept:zip5"
    assert CONCEPT_REGISTRY["zcta3"].urn == "urn:ddk:eavs:concept:zcta3"
    assert CONCEPT_REGISTRY["zcta3"].usage_note is not None
    assert "2000 Census" in CONCEPT_REGISTRY["zcta3"].usage_note
    assert CONCEPT_REGISTRY["eavs-fips-10"].pattern == r"^([0-9]{2}|[0-9]{5}|[0-9]{10})$"
    assert "urn:ddk:geography:concept:zcta5" not in {c.urn for c in CONCEPT_REGISTRY.values()}

    # 4. Non-conforming sentinel/pseudo-FIPS tables suppress RefSpec geography concept tags.
    alfin_spec = specs["alfin_state_benchmarks"]
    assert alfin_spec.concept_tags["State_Abbr"] is None
    assert alfin_spec.concept_tags["state_fips"] is None
    alfin_contract = build_odcs_contract(
        pa.schema(
            [
                pa.field("Year", pa.int64(), nullable=False),
                pa.field("geo_id", pa.string(), nullable=False),
                pa.field("govtype_code", pa.string(), nullable=False),
                pa.field("agg_desc_code", pa.string(), nullable=False),
                pa.field("State_Abbr", pa.string(), nullable=True),
                pa.field("state_fips", pa.string(), nullable=True),
            ]
        ),
        alfin_spec,
    )
    alfin_props = {p["name"]: p for p in alfin_contract["schema"][0]["properties"]}
    assert not any(
        cp["property"] == "concept" for cp in alfin_props["State_Abbr"].get("customProperties", ())
    )
    assert not any(
        cp["property"] == "concept" for cp in alfin_props["state_fips"].get("customProperties", ())
    )
    assert alfin_props["State_Abbr"]["description"]
    assert any(
        cp["property"] == "unit_scale" for cp in alfin_props["State_Abbr"]["customProperties"]
    )

    spm_spec = specs["usps_spm_county_rollup"]
    assert spm_spec.concept_tags["county_fips_2022"] == "county-fips-2022"

    # 5. Standalone Voter Panel Partner Kit _CONCEPT_DEFS stays in lockstep with CONCEPT_REGISTRY.
    import ast

    kit_path = REPO_ROOT / "kits" / "voter_panel_partner_kit" / "export_partner_churn.py"
    tree = ast.parse(kit_path.read_text(encoding="utf-8"), filename=str(kit_path))
    kit_concepts: dict[str, dict[str, object]] | None = None
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "_CONCEPT_DEFS"
            and node.value is not None
        ):
            kit_concepts = ast.literal_eval(node.value)
            break
    assert kit_concepts is not None, "Missing _CONCEPT_DEFS in export_partner_churn.py"
    for col_name, reg_key in (
        ("State_Abbr", "state-abbr"),
        ("county_fips_2022", "county-fips-2022"),
        ("voter_churn_rate", "voter-churn-rate"),
        ("race_taxonomy_vintage", "race-taxonomy-vintage"),
    ):
        kdef = kit_concepts[col_name]
        rdef = CONCEPT_REGISTRY[reg_key]
        assert kdef["urn"] == rdef.urn
        assert kdef["kind"] == rdef.kind
        assert kdef["pattern"] == rdef.pattern
        assert kdef["description"] == rdef.description

    # 6. Census 2026 sldu vs sldl chamber/concept separation and structural/default tagging.
    from companions.odcs import STRUCTURAL_GEO_ID_COLUMNS, infer_default_concept_tags

    assert CONCEPT_REGISTRY["sldu"].urn != CONCEPT_REGISTRY["sldl"].urn
    assert "sldl26_geoid" in STRUCTURAL_GEO_ID_COLUMNS
    assert "sldu26_geoid" in STRUCTURAL_GEO_ID_COLUMNS
    assert infer_default_concept_tags(["sldl26_geoid", "sldu26_geoid"]) == {
        "sldl26_geoid": "sldl",
        "sldu26_geoid": "sldu",
    }
    bef_spec = specs["census_rdo_2027_bef_cd120_sld26"]
    assert bef_spec.concept_tags["sldl26_geoid"] == "sldl"
    assert bef_spec.concept_tags["sldu26_geoid"] == "sldu"
    assert any("Nebraska (NE) and DC" in c for c in bef_spec.caveats)


@pytest.mark.parametrize(
    ("key", "examples", "rejected"),
    [
        (
            "sldu",
            ("01001", "0200A", "11001", "25D01", "31001", "50ADD"),
            ("1001", "0200a", "0200U", "25D41", "50A-1", "11ZZZ"),
        ),
        (
            "sldl",
            ("01001", "2401A", "2401C", "2701B", "3801A", "4601B", "50A-1", "50YO2"),
            ("1001", "2401a", "2701C", "50ADD", "0200A", "25D01", "31ZZZ"),
        ),
    ],
)
def test_census_block_district_fields_keep_chamber_and_spelling(
    key: str,
    examples: tuple[str, ...],
    rejected: tuple[str, ...],
) -> None:
    from companions.crosswalks.das_bluedown_crosswalk import build_das_bluedown_odcs_contracts

    schema = build_das_bluedown_odcs_contracts()["census_rdo_2027_bef_cd120_sld26"]["schema"][0]
    field = next(p for p in schema["properties"] if p["name"] == f"{key}26_geoid")
    assert field["physicalType"] == "Utf8" and not field["required"]
    assert {
        "vendor": "ddk",
        "property": "concept",
        "value": f"urn:ddk:geography:concept:{key}",
    } in field.get("customProperties", [])
    pattern = re.compile(field["logicalTypeOptions"]["pattern"])
    assert all(pattern.fullmatch(example) for example in examples)
    assert not any(pattern.fullmatch(example) for example in rejected)
