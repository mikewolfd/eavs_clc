"""Thin CLI entrypoint delegating `python -m census_context` to `census_context.pipeline`."""

from __future__ import annotations

from census_context.pipeline import (
    main as main,
)
from census_context.pipeline import (
    run_census_context_pipeline as run_census_context_pipeline,
)

if __name__ == "__main__":
    main()
