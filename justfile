# Print this help documentation
help:
    just --list

# Sync dependencies for the environment
sync:
    uv sync --group dev --group tests

# Run linting
lint:
    uv run ruff format --check eavs/ usda_ers/ tests/ run_pipeline.py
    uv run ruff check eavs/ usda_ers/ tests/ run_pipeline.py

# Run formatting
format:
    uv run ruff format eavs/ usda_ers/ tests/ run_pipeline.py
    uv run ruff check --fix eavs/ usda_ers/ tests/ run_pipeline.py

# Run offline pytest regression suite
test:
    uv run pytest -v

# Download latest EAVS timeseries v2.0 workbook (pass --all for legacy files)
download *args:
    uv run -m eavs.download {{ args }}

# Clean raw EAVS timeseries v2.0 workbook into ZSTD Parquet + sidecar logs
clean-timeseries:
    uv run -m eavs.clean_timeseries

# Compute state-year rates with CVAP denominators
aggregate:
    uv run -m eavs.aggregate

# Build reproducible Tableau export tables (Parquet + CSV)
export-tableau *args:
    uv run -m eavs.export_tableau {{ args }}

# Download and clean USDA ERS county metadata (RUCC, UIC, ERSCT) and join to EAVS
ers:
    uv run -m usda_ers.download
    uv run -m usda_ers.clean

# Run the full EAVS v2.0 timeseries pipeline (clean -> aggregate -> export-tableau)
pipeline: clean-timeseries aggregate export-tableau
