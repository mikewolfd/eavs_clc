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
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
    verify_odcs_arrow_parity,
    write_odcs_contract,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "data"


def test_odcs_roundtrip_exact_arrow_types_and_concepts(tmp_path: Path) -> None:
    schema = pa.schema(
        [
            pa.field("Year", pa.int32(), nullable=False),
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


@pytest.mark.real_data
def test_odcs_baseline_39_built_parquets_arrow_parity() -> None:
    """Every built Parquet across data/{cleaned,external,enriched,processed} passes ODCS parity."""
    buckets = ("cleaned", "external", "enriched", "processed")
    parquets = sorted(
        p for b in buckets if (DATA_DIR / b).is_dir() for p in (DATA_DIR / b).rglob("*.parquet")
    )
    if not parquets:
        pytest.skip("Built EAVS Parquet outputs not present under data/.")

    assert len(parquets) >= 39
    assert len(CONCEPT_REGISTRY) >= 20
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
