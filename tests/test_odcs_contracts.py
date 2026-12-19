"""Tests for standalone ODCS v3.2.0 contract generation and exact Arrow parity."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.odcs import (
    CONCEPT_REGISTRY,
    DDK_ARROW_EXACT_PROFILE,
    ODCS_API_VERSION,
    DatasetSpec,
    RelationshipSpec,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
    emit_catalog_odcs_contracts,
    verify_catalog_odcs_parity,
    verify_concept_type_consistency,
    verify_odcs_arrow_parity,
    write_odcs_contract,
)
from eavs.io import write_parquet_atomic

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "data"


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
    assert props_by_name["bioguide_id"]["logicalTypeOptions"]["pattern"] == r"^[A-Z]\d{6}$"
    assert props_by_name["county_fips_2022"]["logicalTypeOptions"]["pattern"] == r"^\d{5}$"
    assert props_by_name["State_Abbr"]["logicalTypeOptions"]["pattern"] == r"^[A-Z]{2}$"
    assert props_by_name["Year"]["primaryKey"] is True
    assert props_by_name["Year"]["primaryKeyPosition"] == 1
    assert contract["schema"][0]["relationships"][0]["type"] == "project_rule"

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
    assert "customProperties" in sent_props["eavs_row_id"]
    assert "customProperties" in sent_props["Year"]
    assert "customProperties" not in sent_props["remov_novote"]
    assert "customProperties" not in sent_props["mail_rej_tot"]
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
