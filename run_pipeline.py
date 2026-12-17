"""End-to-end EAVS v2.0 timeseries pipeline runner."""

from __future__ import annotations

from loguru import logger

from eavs.aggregate import CVAP_PATH
from eavs.aggregate import main as run_aggregate
from eavs.clean_timeseries import main as run_clean_timeseries
from eavs.export_tableau import export_tableau


def main() -> None:
    """Run clean_timeseries -> aggregate (when CVAP is present) -> export_tableau."""
    logger.info("Starting EAVS v2.0 timeseries pipeline...")
    run_clean_timeseries()

    ran_aggregate = False
    if CVAP_PATH.exists():
        run_aggregate()
        ran_aggregate = True
    else:
        logger.warning(
            f"Skipping aggregate (state_rates.parquet): external CVAP input not found at "
            f"{CVAP_PATH}. See README.md for download instructions."
        )

    export_tableau()

    if ran_aggregate:
        logger.success(
            "EAVS v2.0 timeseries pipeline complete (clean_timeseries, aggregate, export_tableau)."
        )
    else:
        logger.success(
            "EAVS v2.0 timeseries pipeline complete "
            "(clean_timeseries, export_tableau; aggregate skipped — missing CVAP input)."
        )


if __name__ == "__main__":
    main()
