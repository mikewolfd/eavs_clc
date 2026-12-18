"""Schema, column-mapping, and manifest consistency tests (Issue #19)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
import re

from pandera.io import from_yaml
import pytest
import yaml

from usda_ers.clean import PROCESSING_FNS

REPO_ROOT = Path(__file__).resolve().parents[1]
EAVS_ASSETS = REPO_ROOT / "eavs" / "assets"
ERS_ASSETS = REPO_ROOT / "usda_ers" / "assets"

VALID_MAPPING_DTYPES = frozenset(
    {"string", "int8", "int16", "int32", "int64", "float32", "float64", "bool"}
)
# Columns created directly by eavs.clean_timeseries rather than read from timeseries.yaml.
DERIVED_TIMESERIES_COLUMNS = frozenset({"county_fips", "eavs_row_id"})
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

COMPATIBLE_SCHEMA_DTYPES = {
    "string": {"str", "string", "string[pyarrow]"},
    "int8": {"int8", "int8[pyarrow]", "Int8"},
    "int16": {"int16", "int16[pyarrow]", "Int16"},
    "int32": {"int32", "int32[pyarrow]", "Int32"},
    "int64": {"int64", "int64[pyarrow]", "Int64"},
    "float32": {"float32", "float32[pyarrow]", "Float32"},
    "float64": {"float64", "float64[pyarrow]", "Float64"},
    "bool": {"bool", "boolean", "bool[pyarrow]"},
}


class _UniqueKeySafeLoader(yaml.SafeLoader):
    """YAML SafeLoader that rejects duplicate mapping keys."""


def _construct_unique_mapping(
    loader: _UniqueKeySafeLoader, node: yaml.MappingNode, deep: bool = False
) -> dict:
    mapping: dict = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ValueError(f"Duplicate YAML key: {key!r}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping
)


def _load_yaml_unique_keys(path: Path) -> object:
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueKeySafeLoader)


def test_timeseries_mapping_and_schema_are_consistent() -> None:
    assert set(COMPATIBLE_SCHEMA_DTYPES) == VALID_MAPPING_DTYPES
    mapping_doc = _load_yaml_unique_keys(EAVS_ASSETS / "column_mappings" / "timeseries.yaml")
    assert mapping_doc["version"] == "2.0"
    columns = mapping_doc["columns"]
    assert columns, "timeseries.yaml must declare at least one column"

    raw_names: list[str] = []
    target_names: list[str] = []
    mapping_dtypes: dict[str, str] = {}
    for entry in columns:
        raw_name = entry["raw_name"]
        target_name = entry.get("name", raw_name)
        dtype = entry["dtype"]
        assert dtype in VALID_MAPPING_DTYPES, f"Invalid dtype {dtype!r} for {raw_name!r}"
        raw_names.append(raw_name)
        target_names.append(target_name)
        mapping_dtypes[target_name] = dtype

    assert len(raw_names) == len(set(raw_names)), "Duplicate raw_name entries in timeseries.yaml"
    assert len(target_names) == len(set(target_names)), (
        "Duplicate target column names in timeseries.yaml"
    )

    schema_path = EAVS_ASSETS / "timeseries_process_schema.yaml"
    # Confirm Pandera can parse the schema YAML without error and no duplicate keys exist.
    from_yaml(schema_path)
    schema_doc = _load_yaml_unique_keys(schema_path)
    schema_cols: dict[str, dict] = schema_doc["columns"]

    allowed_cols = set(target_names) | DERIVED_TIMESERIES_COLUMNS
    unknown_cols = sorted(set(schema_cols) - allowed_cols)
    assert not unknown_cols, (
        f"timeseries_process_schema.yaml checks column(s) absent from timeseries.yaml "
        f"and DERIVED_TIMESERIES_COLUMNS: {unknown_cols}"
    )

    for col_name, spec in schema_cols.items():
        schema_dtype = spec.get("dtype")
        if schema_dtype is not None and col_name in mapping_dtypes:
            expected_group = COMPATIBLE_SCHEMA_DTYPES[mapping_dtypes[col_name]]
            assert str(schema_dtype) in expected_group, (
                f"Dtype mismatch for {col_name!r}: mapping={mapping_dtypes[col_name]!r}, "
                f"schema={schema_dtype!r}"
            )


def test_usda_ers_column_mappings_match_manifest_and_cleaners() -> None:
    manifest = json.loads((ERS_ASSETS / "manifest.json").read_text(encoding="utf-8"))
    manifest_keys = {(row["measure"], int(row["year"]), str(row["version"])) for row in manifest}
    cleaner_keys = set(PROCESSING_FNS.keys())

    assert {(m, y) for m, y, _ in manifest_keys} == cleaner_keys, (
        "Every USDA ERS manifest measure/year must have a registered cleaner in usda_ers.clean"
    )

    seen_mapping_keys: set[tuple[str, int, str]] = set()
    for yaml_path in sorted((ERS_ASSETS / "column_mappings").glob("*/*.yaml")):
        measure = yaml_path.parent.name
        year = int(yaml_path.stem)
        datasets = _load_yaml_unique_keys(yaml_path)
        assert isinstance(datasets, list) and datasets, f"{yaml_path} must be a non-empty list"
        for dataset in datasets:
            version = str(dataset["version"])
            seen_mapping_keys.add((measure, year, version))
            cols = dataset["columns"]
            assert cols, f"{yaml_path} version {version} has no columns"
            raw_names = [c["raw_name"] for c in cols]
            target_names = [c["name"] for c in cols]
            assert len(raw_names) == len(set(raw_names)), f"Duplicate raw_name in {yaml_path}"
            assert len(target_names) == len(set(target_names)), f"Duplicate name in {yaml_path}"
            for col in cols:
                assert col["dtype"] in VALID_MAPPING_DTYPES, (
                    f"Invalid dtype {col['dtype']!r} in {yaml_path}"
                )

    assert manifest_keys == seen_mapping_keys


def test_unique_yaml_loader_rejects_duplicate_keys(tmp_path: Path) -> None:
    bad_yaml = tmp_path / "dup.yaml"
    bad_yaml.write_text(
        "columns:\n  Year: {dtype: int64}\n  Year: {dtype: str}\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="Duplicate YAML key"):
        _load_yaml_unique_keys(bad_yaml)


def test_eavs_and_usda_ers_manifests_have_valid_schema_and_sha256() -> None:
    eavs_lines = [
        line
        for line in (EAVS_ASSETS / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert eavs_lines, "eavs/assets/manifest.jsonl must not be empty"
    eavs_keys: set[tuple[str, str]] = set()
    for line in eavs_lines:
        entry = json.loads(line)
        assert {"year", "version", "format", "url", "sha256sum"}.issubset(entry.keys())
        assert str(entry["url"]).startswith("https://")
        assert SHA256_RE.match(str(entry["sha256sum"])), (
            f"Invalid SHA-256 in EAVS manifest: {entry}"
        )
        key = (str(entry["year"]), str(entry["version"]))
        assert key not in eavs_keys, f"Duplicate EAVS manifest entry: {key}"
        eavs_keys.add(key)
    assert ("timeseries", "2.0") in eavs_keys

    ers_entries = json.loads((ERS_ASSETS / "manifest.json").read_text(encoding="utf-8"))
    assert isinstance(ers_entries, list) and ers_entries
    ers_keys: set[tuple[str, int, str]] = set()
    for entry in ers_entries:
        assert {"measure", "year", "version", "format", "source", "url", "sha256sum"}.issubset(
            entry.keys()
        )
        assert str(entry["url"]).startswith("https://")
        assert str(entry["source"]).startswith("https://")
        assert "_laserfiche" not in str(entry["url"]), f"Dead _laserfiche URL in manifest: {entry}"
        assert SHA256_RE.match(str(entry["sha256sum"])), f"Invalid SHA-256 in ERS manifest: {entry}"
        key = (str(entry["measure"]), int(entry["year"]), str(entry["version"]))
        assert key not in ers_keys, f"Duplicate ERS manifest entry: {key}"
        ers_keys.add(key)


def test_cvap_manifest_and_ct_town_crosswalk_asset_consistency() -> None:
    cvap_manifest = json.loads((EAVS_ASSETS / "cvap_manifest.json").read_text(encoding="utf-8"))
    vintages = cvap_manifest["vintages"]
    v19_hashes = vintages["2019"]["sha256"]
    assert isinstance(v19_hashes, dict) and len(v19_hashes) == 104
    assert all(SHA256_RE.match(str(v)) for v in v19_hashes.values())
    for vintage_key in ("2021", "2023", "2025"):
        assert SHA256_RE.match(str(vintages[vintage_key]["sha256sum"]))

    with (EAVS_ASSETS / "ct_town_planning_region_fips.csv").open(
        "r", encoding="utf-8", newline=""
    ) as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == ["legacy_cousub_fips", "planning_region_fips", "town_name"]
        rows = list(reader)
    assert len(rows) == 169
    assert len({r["legacy_cousub_fips"] for r in rows}) == 169
    assert len({r["town_name"] for r in rows}) == 169
    assert all(
        len(r["legacy_cousub_fips"]) == 10 and r["legacy_cousub_fips"].isdigit() for r in rows
    )
    assert all(
        len(r["planning_region_fips"]) == 5 and r["planning_region_fips"].isdigit() for r in rows
    )
