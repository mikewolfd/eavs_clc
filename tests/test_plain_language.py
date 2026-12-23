"""The public catalog's displayed wording must cover real tables and reach their contracts."""

from __future__ import annotations

import pyarrow as pa

from companions.odcs import DatasetSpec, build_odcs_contract, discover_registered_dataset_specs
from companions.plain_language import PLAIN_WORDING


def test_wording_names_registered_public_tables_with_unique_titles() -> None:
    specs = {spec.table_name: spec for spec in discover_registered_dataset_specs().values()}
    assert PLAIN_WORDING.keys() <= specs.keys()
    assert {specs[name].visibility for name in PLAIN_WORDING} == {"public"}
    titles = [wording.title for wording in PLAIN_WORDING.values()]
    assert len(set(titles)) == len(titles)
    for name, wording in PLAIN_WORDING.items():
        assert all(text.strip() == text and text for text in wording), name
        assert name not in wording.title


def test_contract_leads_with_plain_wording_and_keeps_technical_notes() -> None:
    name, wording = next(iter(PLAIN_WORDING.items()))
    spec = DatasetSpec(
        dataset_id=f"test.{name}",
        table_name=name,
        domain="test",
        tier="A",
        entity_grain="county",
        origin="rule",
        description="Precise technical grain.",
    )
    contract = build_odcs_contract(pa.schema([("value", pa.string())]), spec)
    (schema,) = contract["schema"]
    assert (schema["id"], schema["name"]) == (name, name)
    assert contract["name"] == schema["businessName"] == wording.title
    assert contract["description"]["purpose"] == schema["description"] == wording.description
    assert schema["dataGranularityDescription"] == wording.row_meaning
    assert {
        "vendor": "eavs",
        "property": "technicalNotes",
        "value": "Precise technical grain.",
    } in contract["customProperties"]
