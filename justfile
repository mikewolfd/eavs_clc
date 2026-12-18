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

# Download latest EAVS timeseries v2.0 workbook (pass --all for legacy files)
download *args:
    uv run -m eavs.download {{ args }}

# Clean raw EAVS timeseries v2.0 workbook into ZSTD Parquet + sidecar logs
clean-timeseries:
    uv run -m eavs.clean_timeseries

# Build zero-key prior-year 1-year ACS State CVAP (2019-2025)
cvap *args:
    uv run -m eavs.cvap {{ args }}

# Download and clean EAC Policy Survey v2.0 + audited ERIC timeline
policy-survey *args:
    uv run -m eavs.policy_survey {{ args }}

# Build bitemporal 2004-2024 geography bridge (dual 2020/2022 FIPS + WI counties)
geo-bridge *args:
    uv run -m eavs.geo_bridge {{ args }}

# Compute state-year rates with year-matched CVAP denominators
aggregate:
    uv run -m eavs.aggregate

# Build reproducible Tableau export tables (Parquet default; pass --with-csv for CSV)
export-tableau *args:
    uv run -m eavs.export_tableau {{ args }}

# Download and clean USDA ERS county metadata (RUCC, UIC, ERSCT) and join to EAVS
ers:
    uv run -m usda_ers.download
    uv run -m usda_ers.clean

# Download and join MIT MEDSL County Presidential Returns
medsl *args:
    uv run -m medsl.download {{ args }}
    uv run -m medsl.clean

# Download and run Verified Voting Verifier equipment/DRE/vendor audit
verified-voting *args:
    uv run -m verified_voting.download {{ args }}
    uv run -m verified_voting.clean

# Run the full EAVS v2.0 timeseries pipeline (clean -> aggregate -> export-tableau)
pipeline: clean-timeseries aggregate export-tableau
