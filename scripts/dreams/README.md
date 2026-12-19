# Offline Analytics & Geospatial Environment (`scripts/dreams/`)

This directory holds an isolated Python environment for heavy offline geospatial, statistical,
and data-engineering builders supporting Dreams #2-#6 (county election budgets, canonical
precinct-to-block spines, mail-ballot lifecycle and USPS SPM pulls, small-area polling wait-time
MRP, and legal-gated voter-roll sentinel panels).

## Strict Wheel & CI Isolation

- None of the dependencies declared in `scripts/dreams/pyproject.toml` (`geopandas`, `shapely`,
  `pyproj`, `rasterio`, `scipy`, `statsmodels`, `duckdb`, `pydantic`) are added to the root
  `eavs_clc` wheel, which remains pinned to its 8 AST-verified runtime dependencies.
- Root `[tool.hatch.build.targets.wheel]` packages only `eavs`, `usda_ers`, `medsl`,
  `verified_voting`, `census_context`, and `companions`.
- Root `[tool.pytest.ini_options]` sets `testpaths = ["tests"]` so default `pytest` never
  collects offline scripts or isolated sub-project test suites.

## Usage

Create an isolated local virtual environment inside this directory without modifying the root
repository `.venv`:

```bash
cd scripts/dreams
uv sync
```

When running offline builder scripts that import pure helpers from the root `eavs` or `companions`
packages, set `PYTHONPATH=../..`:

```bash
cd scripts/dreams
PYTHONPATH=../.. uv run python <script_path.py>
```

## Sub-Project Handoff Contract

Every offline builder writes immutable, receipt-backed ZSTD Parquet outputs (`*.parquet` plus
sibling `*.parquet.sha256.json`) and ODCS v3.2.0 (`urn:ddk:odcs:arrow-declaration:3`) metadata
contracts under `companions_local/` so pure 8-dependency loaders in `companions/` can verify and
consume them without importing geospatial, statistical, or DuckDB libraries.

Operational guardrails for all builders under `scripts/dreams/`:

1. Enforce the 20 GiB free-disk floor (`assert_disk_headroom(min_free_gib=20.0)`) and 1-state-at-a-time
   stream-and-shred processing for large geospatial pulls.
2. Project strictly allowlisted columns (`project_allowlist_columns`) and enforce PII cleanliness
   (`assert_entity_grain_pii_clean`) before writing any public Parquet output.
3. Never store raw voter PII, secrets, or personal host paths inside this repository.
