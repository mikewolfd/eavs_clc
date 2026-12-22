"""Schema, column-mapping, and manifest consistency tests (Issue #19)."""

from __future__ import annotations

import csv
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

import pandas as pd
from pandera.io import from_yaml
import pytest
import yaml

from eavs.provenance import (
    CONNECTOR_CURATED_ASSET_REL_PATHS,
    CURATED_ASSET_REL_PATHS,
    UPSTREAM_ERRATA_COLUMNS,
    UPSTREAM_ERRATA_PATH,
    _portable_rel_path,
    _resolve_curated_asset_path,
    _resolve_git_status,
    collect_manifest_files,
    extract_fips_shift_errata,
    load_upstream_errata,
    write_build_manifest,
)
from eavs.provenance import (
    main as provenance_main,
)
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
    assert eavs_keys == {("timeseries", "2.0")}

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


def test_provenance_errata_collect_files_and_atomic_manifest_git_dirty(tmp_path: Path) -> None:
    errata_df = load_upstream_errata()
    assert tuple(errata_df.columns) == UPSTREAM_ERRATA_COLUMNS
    assert len(errata_df) >= 10
    assert errata_df["erratum_id"].is_unique

    with pytest.raises(FileNotFoundError):
        load_upstream_errata(tmp_path / "missing_errata.csv")

    # Non-git directory and nested non-git subdir inside the real repo return (None, None, None).
    assert _resolve_git_status(tmp_path) == (None, None, None)
    assert _resolve_git_status(REPO_ROOT / "tests") == (None, None, None)

    # Fresh clean temporary git repo reports (40-hex SHA, False), then dirty -> (40-hex SHA, True).
    git_repo = tmp_path / "git_checkout"
    git_repo.mkdir()
    git_env = {
        **os.environ,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
    }
    subprocess.run(["git", "init", "-q"], cwd=git_repo, check=True, env=git_env)
    data_dir = git_repo / "data"
    raw_file = data_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx"
    raw_file.parent.mkdir(parents=True)
    raw_file.write_bytes(b"raw-eavs")
    ext_raw = data_dir / "external" / "usda_ers" / "raw" / "RUCC" / "2023.xlsx"
    ext_raw.parent.mkdir(parents=True)
    ext_raw.write_bytes(b"raw-ers")
    out_pq = data_dir / "cleaned" / "timeseries.parquet"
    out_pq.parent.mkdir(parents=True)
    pd.DataFrame({"x": [1, 2], "y": ["a", "b"]}).to_parquet(out_pq, index=False)
    hidden = data_dir / "cleaned" / ".hidden.parquet"
    hidden.write_bytes(b"ignore")
    tmp_artifact = data_dir / "cleaned" / "partial.parquet.tmp"
    tmp_artifact.write_bytes(b"ignore")
    existing_manifest = data_dir / "processed" / "build_manifest.json"
    existing_manifest.parent.mkdir(parents=True)
    existing_manifest.write_text("{}\n", encoding="utf-8")

    inputs, outputs = collect_manifest_files(data_dir)
    assert set(inputs) == {
        "raw/timeseries/2.0/EAVS.xlsx",
        "external/usda_ers/raw/RUCC/2023.xlsx",
    }
    assert set(outputs) == {"cleaned/timeseries.parquet"}

    # Clean commit -> git_dirty is False and git_sha is 40-hex.
    (git_repo / ".gitignore").write_text("data/\n", encoding="utf-8")
    subprocess.run(["git", "add", ".gitignore"], cwd=git_repo, check=True, env=git_env)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.test",
            "commit",
            "-q",
            "-m",
            "init",
        ],
        cwd=git_repo,
        check=True,
        env=git_env,
    )
    clean_sha, clean_dirty, clean_untracked = _resolve_git_status(git_repo)
    assert clean_sha is not None and len(clean_sha) == 40
    assert clean_dirty is False
    assert clean_untracked is False

    fixed_ts = "2026-12-18T00:00:00+00:00"
    clean_manifest_path = data_dir / "processed" / "build_manifest.json"
    clean_manifest = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=clean_manifest_path,
        repo_root=git_repo,
        generated_at=fixed_ts,
    )
    assert clean_manifest["git_sha"] == clean_sha
    assert clean_manifest["git_dirty"] is False
    assert clean_manifest["git_has_untracked"] is False
    assert clean_manifest["package_version"] == "0.3.0"
    assert clean_manifest["schema_version"] == "1.0"
    curated_assets = clean_manifest["curated_assets"]
    assert set(curated_assets.keys()) == set(CURATED_ASSET_REL_PATHS)
    assert len(curated_assets) == 6
    for rel_path, meta in curated_assets.items():
        disk_path = REPO_ROOT / rel_path
        assert disk_path.is_file()
        assert int(meta["bytes"]) == disk_path.stat().st_size
        assert meta["sha256"] == hashlib.sha256(disk_path.read_bytes()).hexdigest()

    # with_connectors=True or tier_a in manifest_tiers hashes the 3 usda_ers YAML rules;
    # core-only and non-tier_a manifests stay at the 6 core assets.
    conn_manifest = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=tmp_path / "conn_manifest.json",
        repo_root=git_repo,
        generated_at=fixed_ts,
        with_connectors=True,
    )
    conn_curated = conn_manifest["curated_assets"]
    expected_conn_assets = (*CURATED_ASSET_REL_PATHS, *CONNECTOR_CURATED_ASSET_REL_PATHS)
    assert len(conn_curated) == 9
    assert set(conn_curated.keys()) == set(expected_conn_assets)
    for rel_path, meta in conn_curated.items():
        disk_path = REPO_ROOT / rel_path
        assert disk_path.is_file()
        assert int(meta["bytes"]) == disk_path.stat().st_size
        assert meta["sha256"] == hashlib.sha256(disk_path.read_bytes()).hexdigest()

    tier_core = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=tmp_path / "tier_core_manifest.json",
        repo_root=git_repo,
        generated_at=fixed_ts,
        manifest_tiers=("core",),
    )
    assert set(tier_core["curated_assets"].keys()) == set(CURATED_ASSET_REL_PATHS)
    tier_a = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=tmp_path / "tier_a_manifest.json",
        repo_root=git_repo,
        generated_at=fixed_ts,
        manifest_tiers=("core", "tier_a"),
    )
    assert set(tier_a["curated_assets"].keys()) == set(expected_conn_assets)
    tier_b = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=tmp_path / "tier_b_manifest.json",
        repo_root=git_repo,
        generated_at=fixed_ts,
        manifest_tiers=("core", "tier_b"),
    )
    assert set(tier_b["curated_assets"].keys()) == set(CURATED_ASSET_REL_PATHS)
    with pytest.raises(ValueError, match="Unsupported curated asset package prefix"):
        _resolve_curated_asset_path("unknown_pkg/assets/foo.yaml")
    assert clean_manifest["inputs"][0]["path"] == "data/external/usda_ers/raw/RUCC/2023.xlsx"
    assert clean_manifest["outputs"][0]["path"] == "data/cleaned/timeseries.parquet"
    assert clean_manifest["outputs"][0]["row_count"] == 2
    assert clean_manifest["outputs"][0]["col_count"] == 2
    assert clean_manifest["upstream_errata"]["sha256"] == (
        hashlib.sha256(UPSTREAM_ERRATA_PATH.read_bytes()).hexdigest()
    )
    assert json.loads(clean_manifest_path.read_text(encoding="utf-8")) == clean_manifest
    assert not list(clean_manifest_path.parent.glob("*.tmp"))

    # Add untracked file only -> git_dirty stays False while git_has_untracked flips to True!
    untracked_note = git_repo / "local_scratch.txt"
    untracked_note.write_text("unrelated download\n", encoding="utf-8")
    ut_sha, ut_dirty, ut_untracked = _resolve_git_status(git_repo)
    assert ut_sha == clean_sha
    assert ut_dirty is False
    assert ut_untracked is True
    untracked_manifest = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=clean_manifest_path,
        repo_root=git_repo,
        generated_at=fixed_ts,
    )
    assert untracked_manifest["git_dirty"] is False
    assert untracked_manifest["git_has_untracked"] is True

    # Modify tracked file (removing untracked) -> git_dirty flips True, git_has_untracked False.
    untracked_note.unlink()
    (git_repo / ".gitignore").write_text("data/\n*.tmp\n", encoding="utf-8")
    dirty_sha, dirty_flag, dirty_untracked = _resolve_git_status(git_repo)
    assert dirty_sha == clean_sha
    assert dirty_flag is True
    assert dirty_untracked is False
    dirty_manifest = write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=clean_manifest_path,
        repo_root=git_repo,
        generated_at=fixed_ts,
    )
    assert dirty_manifest["git_sha"] == clean_sha
    assert dirty_manifest["git_dirty"] is True
    assert dirty_manifest["git_has_untracked"] is False

    # Non-git repo_root records git_sha="unknown", git_dirty=None, and git_has_untracked=None.
    non_git_manifest = write_build_manifest(
        inputs={"raw": raw_file},
        outputs={"out": out_pq},
        out_path=tmp_path / "non_git_manifest.json",
        repo_root=tmp_path,
        generated_at=fixed_ts,
    )
    assert non_git_manifest["git_sha"] == "unknown"
    assert non_git_manifest["git_dirty"] is None
    assert non_git_manifest["git_has_untracked"] is None
    assert non_git_manifest["package_version"] == "0.3.0"
    assert len(non_git_manifest["curated_assets"]) == 6

    # Missing manifest input fails closed.
    with pytest.raises(FileNotFoundError):
        write_build_manifest(
            inputs={"missing": tmp_path / "nope.csv"},
            outputs={},
            out_path=tmp_path / "fail.json",
            repo_root=tmp_path,
        )


def test_provenance_scoping_raw_filename_wheel_fallback_metadata_and_cli(tmp_path: Path) -> None:
    data_dir = tmp_path / "workspace" / "data"
    # Core inputs & outputs
    core_raw_ts = data_dir / "raw" / "timeseries" / "2.0" / "EAVS.xlsx"
    core_raw_cvap = data_dir / "raw" / "census_cvap" / "2023" / "acs.dat"
    core_raw_ps = data_dir / "raw" / "policy_survey" / "2.0" / "policy.xlsx"
    core_cleaned = data_dir / "cleaned" / "timeseries.parquet"
    core_cvap_out = data_dir / "external" / "state_cvap_1yr.parquet"
    core_proc = data_dir / "processed" / "eavs_agg_state.parquet"
    # File literally named "raw" under external/ must be an output (rel.parts[1:-1], not [1:])
    # when connectors are included, and excluded when include_connectors=False (fail-closed!).
    literal_raw_file = data_dir / "external" / "custom" / "raw"

    # Connector & unknown future-connector inputs/outputs (excluded when include_connectors=False).
    conn_files = [
        data_dir / "raw" / "medsl" / "2024.tab",
        data_dir / "raw" / "verified_voting" / "2024" / "verifier_2024.zip",
        data_dir / "raw" / "census_context" / "openfema_2024_90d.json",
        data_dir / "raw" / "future_connector" / "future.csv",
        data_dir / "external" / "usda_ers" / "raw" / "RUCC" / "2023.xlsx",
        data_dir / "external" / "usda_ers" / "processed" / "rucc.parquet",
        data_dir / "external" / "medsl" / "presidential_2024.parquet",
        data_dir / "external" / "verified_voting" / "verifier_2024.parquet",
        data_dir / "external" / "future_connector" / "future.parquet",
        data_dir / "external" / "county_cvap_5yr.parquet",
        data_dir / "external" / "vra_sec203.parquet",
        data_dir / "external" / "openfema_disasters.parquet",
        data_dir / "enriched" / "eavs_medsl_presidential.parquet",
        data_dir / "enriched" / "verified_voting_dre_audit_2024_state.parquet",
    ]
    for p in (core_raw_ts, core_raw_cvap, core_raw_ps, literal_raw_file, *conn_files):
        p.parent.mkdir(parents=True, exist_ok=True)
        if p.suffix == ".parquet":
            pd.DataFrame({"a": [1]}).to_parquet(p, index=False)
        else:
            p.write_bytes(b"fixture")
    for pq_path in (core_cleaned, core_cvap_out, core_proc):
        pq_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"a": [1, 2]}).to_parquet(pq_path, index=False)

    # Full collection includes connectors AND classifies literal "raw" file as output.
    all_inputs, all_outputs = collect_manifest_files(data_dir, include_connectors=True)
    assert "external/custom/raw" in all_outputs
    assert "external/custom/raw" not in all_inputs
    assert "raw/future_connector/future.csv" in all_inputs
    assert "external/future_connector/future.parquet" in all_outputs
    assert "external/usda_ers/raw/RUCC/2023.xlsx" in all_inputs
    assert "raw/medsl/2024.tab" in all_inputs
    assert "enriched/eavs_medsl_presidential.parquet" in all_outputs
    assert "external/county_cvap_5yr.parquet" in all_outputs

    # Core-only collection uses fail-closed allowlist: excludes all connector and unknown files.
    core_inputs, core_outputs = collect_manifest_files(data_dir, include_connectors=False)
    assert set(core_inputs) == {
        "raw/timeseries/2.0/EAVS.xlsx",
        "raw/census_cvap/2023/acs.dat",
        "raw/policy_survey/2.0/policy.xlsx",
    }
    assert set(core_outputs) == {
        "cleaned/timeseries.parquet",
        "external/state_cvap_1yr.parquet",
        "processed/eavs_agg_state.parquet",
    }
    assert "external/custom/raw" not in core_outputs
    assert "raw/future_connector/future.csv" not in core_inputs
    assert "external/future_connector/future.parquet" not in core_outputs

    # Wheel-safe fallback_root produces portable relative paths when data_dir != repo_root.
    site_packages = tmp_path / "venv" / "site-packages"
    site_packages.mkdir(parents=True)
    assert _portable_rel_path(core_cleaned, site_packages, fallback_root=data_dir.parent) == (
        "data/cleaned/timeseries.parquet"
    )
    out_manifest = data_dir / "processed" / "build_manifest.json"
    wheel_manifest = write_build_manifest(
        inputs=core_inputs,
        outputs=core_outputs,
        out_path=out_manifest,
        repo_root=site_packages,
        data_dir=data_dir,
        generated_at="2026-12-18T00:00:00+00:00",
        executed_steps=["clean_timeseries", "build_manifest"],
        with_connectors=False,
    )
    assert wheel_manifest["executed_steps"] == ["clean_timeseries", "build_manifest"]
    assert wheel_manifest["with_connectors"] is False
    for entry in (*wheel_manifest["inputs"], *wheel_manifest["outputs"]):
        rel_str = str(entry["path"])
        assert rel_str.startswith("data/")
        assert not rel_str.startswith("/")

    # Without explicit data_dir, fallback_root derives from out_path.parent.parent (portable!).
    no_datadir_manifest = write_build_manifest(
        inputs=core_inputs,
        outputs=core_outputs,
        out_path=out_manifest,
        repo_root=site_packages,
        generated_at="2026-12-18T00:00:00+00:00",
    )
    assert "executed_steps" not in no_datadir_manifest
    assert "with_connectors" not in no_datadir_manifest
    for entry in (*no_datadir_manifest["inputs"], *no_datadir_manifest["outputs"]):
        rel_str = str(entry["path"])
        assert rel_str.startswith("data/")
        assert not rel_str.startswith("/")
        assert "tmp" not in rel_str

    # Custom non-'data' folder basenames (e.g. --data-dir .../eavs_verify_tier_a) still
    # canonicalize strictly to data/... with zero folder-basename leakage.
    custom_dir = tmp_path / "eavs_verify_tier_a"
    custom_ts = custom_dir / "cleaned" / "timeseries.parquet"
    custom_ts.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"a": [1]}).to_parquet(custom_ts, index=False)
    custom_manifest_path = custom_dir / "processed" / "build_manifest.json"
    custom_manifest = write_build_manifest(
        inputs={},
        outputs={"cleaned/timeseries.parquet": custom_ts},
        out_path=custom_manifest_path,
        repo_root=site_packages,
        data_dir=custom_dir,
        generated_at="2026-12-18T00:00:00+00:00",
    )
    assert custom_manifest["outputs"][0]["path"] == "data/cleaned/timeseries.parquet"

    # Standalone CLI supports --help, --data-dir, --out-path, and --core-only.
    with pytest.raises(SystemExit) as exc_info:
        provenance_main(["--help"])
    assert exc_info.value.code == 0

    cli_manifest_path = data_dir / "processed" / "cli_core_manifest.json"
    provenance_main(
        [
            "--data-dir",
            str(data_dir),
            "--out-path",
            str(cli_manifest_path),
            "--core-only",
        ]
    )
    cli_loaded = json.loads(cli_manifest_path.read_text(encoding="utf-8"))
    assert cli_loaded["with_connectors"] is False
    assert {e["name"] for e in cli_loaded["outputs"]} == set(core_outputs)
    assert all(
        not str(e["path"]).startswith("/") for e in (*cli_loaded["inputs"], *cli_loaded["outputs"])
    )


def test_extract_fips_shift_errata_scope_allowlist_and_curated_entries() -> None:
    curated = load_upstream_errata().set_index("erratum_id")
    assert "CT_2024_TURNOUT_ANOMALY" in curated.index
    ct_row = curated.loc["CT_2024_TURNOUT_ANOMALY"]
    assert ct_row["state_abbr"] == "CT"
    assert ct_row["years"] == "2024"
    assert ct_row["scope"] == "multi_jurisdiction"
    assert ct_row["affected_columns"] == "turnout_tot"
    assert ct_row["severity"] == "moderate"

    assert "AR_2020_CRAWFORD_LAWRENCE_MAIL_REJ_EXCEEDS_RET" in curated.index
    ar_row = curated.loc["AR_2020_CRAWFORD_LAWRENCE_MAIL_REJ_EXCEEDS_RET"]
    assert ar_row["state_abbr"] == "AR"
    assert ar_row["years"] == "2020"
    assert ar_row["scope"] == "multi_jurisdiction"
    assert ar_row["affected_columns"] == "mail_ret;mail_rej_tot"
    assert ar_row["severity"] == "high"

    for new_id, st, yrs, scope in (
        ("UT_2022_WASHINGTON_MAIL_RET_MISENTRY", "UT", "2022", "jurisdiction"),
        ("UT_2024_UTAH_COUNTY_DROPBOX_EXCEEDS_MAIL_RET", "UT", "2024", "jurisdiction"),
        ("IL_2020_SDR_ED_ROW_SHIFT", "IL", "2020", "multi_jurisdiction"),
    ):
        assert new_id in curated.index
        assert curated.loc[new_id, "state_abbr"] == st
        assert curated.loc[new_id, "years"] == yrs
        assert curated.loc[new_id, "scope"] == scope
    assert len(curated) >= 20

    vt_handling = str(curated.loc["VT_S_TOWN_FIPS_SHIFT", "pipeline_handling"])
    assert "ers_fips_shift_erratum_flag" in vt_handling
    assert "county_rate_suppressed_reason" in vt_handling

    # Curated FIPSCode-shift map captures VT_S_TOWN_FIPS_SHIFT only (NOT CT_2024_TURNOUT_ANOMALY).
    curated_map = extract_fips_shift_errata()
    assert curated_map == {
        ("VT", 2014): ["VT_S_TOWN_FIPS_SHIFT"],
        ("VT", 2016): ["VT_S_TOWN_FIPS_SHIFT"],
        ("VT", 2020): ["VT_S_TOWN_FIPS_SHIFT"],
        ("VT", 2024): ["VT_S_TOWN_FIPS_SHIFT"],
    }
    assert ("CT", 2024) not in curated_map

    # Fail-closed scope allowlist: statewide & multi_jurisdiction only, deduplicated & sorted.
    custom = pd.DataFrame(
        [
            {
                "erratum_id": "Z_STATEWIDE",
                "state_abbr": "vt",
                "years": "2024; 2020",
                "scope": "STATEWIDE",
                "affected_columns": "turnout_tot; FIPSCode",
            },
            {
                "erratum_id": "A_MULTI",
                "state_abbr": "VT",
                "years": "2024",
                "scope": "multi_jurisdiction",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "A_MULTI",
                "state_abbr": "VT",
                "years": "2024",
                "scope": "multi_jurisdiction",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "EXCL_JURIS",
                "state_abbr": "ME",
                "years": "2024",
                "scope": "jurisdiction",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "EXCL_UNKNOWN_SCOPE",
                "state_abbr": "NH",
                "years": "2024",
                "scope": "county_typo",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "EXCL_NO_FIPS",
                "state_abbr": "CT",
                "years": "2024",
                "scope": "statewide",
                "affected_columns": "turnout_tot;regist_tot",
            },
        ]
    )
    assert extract_fips_shift_errata(custom) == {
        ("VT", 2020): ["Z_STATEWIDE"],
        ("VT", 2024): ["A_MULTI", "Z_STATEWIDE"],
    }
    assert extract_fips_shift_errata(pd.DataFrame()) == {}


def test_kill_list_methodology_notes_and_mart_dataset_specs_consistency() -> None:
    """Verify all 5 methodological kill-list caveats and all 8 mart ODCS specs are registered."""
    from companions.mart import DATASET_SPECS as MART_SPECS
    from eavs.provenance import DEFAULT_METHODOLOGY_NOTES, VALID_MANIFEST_TIERS

    assert VALID_MANIFEST_TIERS == frozenset({"core", "tier_a", "tier_b", "tier_c"})
    expected_note_keys = {
        "list_maintenance",
        "uocava_structural_quarantine",
        "a12e_nonvoting_removals",
        "cps_hur_achen_raking",
        "ecological_fallacy_kuriwaki_mccartan",
        "mail_rejection_lost_votes_meredith",
        "congressional_manski_bounds",
        "finance_coa_harmonization",
        "precinct_spine_bitemporal_das",
        "mail_lifecycle_usps_spm",
        "polling_wait_scale_separation",
        "sentinel_churn_neutral_k11",
    }
    assert expected_note_keys.issubset(DEFAULT_METHODOLOGY_NOTES.keys())
    assert "A12e" in DEFAULT_METHODOLOGY_NOTES["a12e_nonvoting_removals"]
    assert "A12d" in DEFAULT_METHODOLOGY_NOTES["a12e_nonvoting_removals"]
    assert "Hur & Achen" in DEFAULT_METHODOLOGY_NOTES["cps_hur_achen_raking"]
    assert (
        "Kuriwaki & McCartan" in DEFAULT_METHODOLOGY_NOTES["ecological_fallacy_kuriwaki_mccartan"]
    )
    assert "Meredith" in DEFAULT_METHODOLOGY_NOTES["mail_rejection_lost_votes_meredith"]
    assert "Manski" in DEFAULT_METHODOLOGY_NOTES["congressional_manski_bounds"]

    assert len(MART_SPECS) == 8
    for key, spec in MART_SPECS.items():
        assert spec.origin == "rule"
        assert spec.entity_grain == "voter_aggregate"
        assert spec.primary_key, f"Mart {key} missing primary_key"
        assert spec.relationships, f"Mart {key} missing declared relationships"
        assert spec.caveats, f"Mart {key} missing caveats"
        assert spec.physical_name == f"{key}.parquet"


def test_wave3_upstream_errata_corrections_and_no_stale_modules_refs() -> None:
    """Verify AL_2014 duplication description, 2006 zero-fill, IL 2020 swap, and clean refs."""
    curated = load_upstream_errata().set_index("erratum_id")
    assert "eavs/modules.py" not in curated.to_csv()

    al14 = str(curated.loc["AL_2014_PRE2020_TURNOUT_OMISSION", "evidence_summary"])
    assert "67/67" in al14
    assert "duplicate regist_tot into turnout_tot" in al14
    assert "2.51x" in al14

    for err_id in (
        "MD_2006_PRE2020_REPORTING_GAPS",
        "NY_2006_PRE2020_REPORTING_GAPS",
        "WI_2006_PRE2020_REPORTING_GAPS",
        "NH_2006_PRE2020_REGIST_ZERO",
    ):
        assert err_id in curated.index
        assert "literal 0" in str(curated.loc[err_id, "evidence_summary"])

    assert "2020|IL|1716300000" in str(
        curated.loc["IL_2020_ST_CLAIR_SECTION_A_SWAP", "evidence_summary"]
    )
    assert "2020|IL|1717500000" in str(
        curated.loc["IL_2020_STARK_SECTION_A_SWAP", "evidence_summary"]
    )
