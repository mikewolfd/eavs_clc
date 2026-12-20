# Print this help documentation
help:
    just --list

# Sync dependencies for the environment
sync:
    uv sync --group dev --group tests

# Run linting
lint:
    uv run ruff format --check eavs/ usda_ers/ medsl/ verified_voting/ census_context/ tests/ run_pipeline.py
    uv run ruff check eavs/ usda_ers/ medsl/ verified_voting/ census_context/ tests/ run_pipeline.py

# Run formatting
format:
    uv run ruff format eavs/ usda_ers/ medsl/ verified_voting/ census_context/ tests/ run_pipeline.py
    uv run ruff check --fix eavs/ usda_ers/ medsl/ verified_voting/ census_context/ tests/ run_pipeline.py

# Run offline pytest regression suite
test:
    uv run pytest -v

# Download SHA-256 verified EAVS timeseries v2.0 workbook into data/raw/timeseries/2.0/
download *args:
    uv run -m eavs.download {{ args }}

# Clean raw EAVS timeseries v2.0 workbook into ZSTD Parquet + sidecar logs
clean-timeseries *args:
    uv run -m eavs.clean_timeseries {{ args }}

# Build zero-key prior-year 1-year ACS State CVAP (2019-2025) into data/external/state_cvap_1yr.parquet
cvap *args:
    uv run -m eavs.cvap {{ args }}

# Build bitemporal 2004-2024 geography bridge (dual 2020/2022 FIPS + WI counties)
geo-bridge *args:
    uv run -m eavs.geo_bridge {{ args }}

# Download and clean EAC Policy Survey v2.0 + audited ERIC timeline
policy-survey *args:
    uv run -m eavs.policy_survey {{ args }}

# Compute coverage-guarded state-year rates with year-matched ACS CVAP denominators
aggregate *args:
    uv run -m eavs.aggregate {{ args }}

# Build reproducible Tableau export tables (Parquet default; pass --with-csv for CSV)
export-tableau *args:
    uv run -m eavs.export_tableau {{ args }}

# Build all 10 domain-module & transparency scorecard Parquets
modules *args:
    uv run -m eavs.modules {{ args }}

# Write deterministic build_manifest.json from existing data artifacts (pass --core-only for core scope)
manifest *args:
    uv run -m eavs.provenance {{ args }}

# Download and clean USDA ERS county metadata (RUCC, UIC, ERSCT) and join to EAVS (pass --skip-downloads for offline runs)
ers *args:
    uv run -m usda_ers.download {{ args }}
    uv run -m usda_ers.clean

# Download and join MIT MEDSL County Presidential Returns (pass --skip-downloads for offline runs)
medsl *args:
    uv run -m medsl.download {{ args }}
    uv run -m medsl.clean

# Download, clean (data/external/verified_voting/), and run year-scoped Verified Voting DRE audit (default: 2024; e.g. `just verified-voting 2024 --skip-downloads`)
verified-voting year="2024" *args:
    uv run -m verified_voting.download --year {{ year }} {{ args }}
    uv run -m verified_voting.clean --year {{ year }}
    uv run -m verified_voting.audit --year {{ year }}

# Run all substate census_context connectors (ACS 5-yr CVAP, VRA Sec 203, OpenFEMA v2)
census-context *args:
    uv run -m census_context {{ args }}

# Run one-command EAVS v2.0 core pipeline (pass --skip-downloads for fail-closed offline reruns)
pipeline *args:
    uv run eavs-pipeline {{ args }}

# Run one-command EAVS v2.0 core pipeline + all opt-in connectors + build_manifest.json
pipeline-all *args:
    uv run eavs-pipeline --with-connectors {{ args }}

# Run linting across core, connectors, companions, and offline PDF scripts
lint-all:
    uv run ruff format --check eavs/ usda_ers/ medsl/ verified_voting/ census_context/ companions/ scripts/pdf_extract/ tests/ run_pipeline.py
    uv run ruff check eavs/ usda_ers/ medsl/ verified_voting/ census_context/ companions/ scripts/pdf_extract/ tests/ run_pipeline.py

# Run formatting across core, connectors, companions, and offline PDF scripts
format-all:
    uv run ruff format eavs/ usda_ers/ medsl/ verified_voting/ census_context/ companions/ scripts/pdf_extract/ tests/ run_pipeline.py
    uv run ruff check --fix eavs/ usda_ers/ medsl/ verified_voting/ census_context/ companions/ scripts/pdf_extract/ tests/ run_pipeline.py

# Build all 8 cross-pillar EAVS + companion analytical marts with receipts and ODCS parity
marts *args:
    uv run -m companions.mart {{ args }}

# Emit full-catalog ODCS v3.2.0 contracts + Arrow parity manifest (skips data/raw/)
odcs *args:
    uv run -m companions.odcs {{ args }}

# Verify existing catalog ODCS v3.2.0 contracts against on-disk Parquets
odcs-verify *args:
    uv run -m companions.odcs --verify-only {{ args }}

# Describe the emitted catalog for `ddk publish-external` (checks the public files; uploads nothing)
ddk-descriptor *args:
    uv run -m companions.ddk_descriptor {{ args }}

# Run EAVS pipeline with opt-in connectors, all 8 analytical marts, and catalog ODCS emission
pipeline-marts *args:
    uv run eavs-pipeline --with-connectors --build-marts --emit-odcs {{ args }}

# Run full tiered EAVS pipeline (core + Tier A/B/C verification + 8 marts + catalog ODCS)
pipeline-full *args:
    uv run eavs-pipeline --with-connectors --with-api-connectors --with-local-connectors --build-marts --emit-odcs {{ args }}
