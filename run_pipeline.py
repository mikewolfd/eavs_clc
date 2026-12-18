"""End-to-end EAVS v2.0 timeseries pipeline runner."""

from __future__ import annotations

from loguru import logger

from eavs.aggregate import CVAP_PATH, STATE_CVAP_PARQUET_PATH
from eavs.aggregate import main as run_aggregate
from eavs.clean_timeseries import main as run_clean_timeseries
from eavs.export_tableau import export_tableau


def main() -> None:
    """Run clean_timeseries -> aggregate -> export_tableau."""
    logger.info("Starting EAVS v2.0 timeseries pipeline...")
    run_clean_timeseries()

    if not STATE_CVAP_PARQUET_PATH.exists() and not CVAP_PATH.exists():
        logger.warning(
            "No state CVAP input found (run `uv run -m eavs.cvap` for zero-key prior-year "
            "1-yr ACS CVAP); aggregate will publish all non-CVAP rates with NA CVAP columns."
        )

    run_aggregate()
    export_tableau()
    logger.success(
        "EAVS v2.0 timeseries pipeline complete (clean_timeseries, aggregate, export_tableau)."
    )


if __name__ == "__main__":
    main()
