"""End-to-end EAVS v2.0 core pipeline and opt-in connector runner."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger

from eavs.config import DATA_DIR, PROCESSED_DATA_DIR, PROJ_ROOT

DEFAULT_MANIFEST_PATH: Path = PROCESSED_DATA_DIR / "build_manifest.json"


def run_pipeline(
    *,
    with_connectors: bool = False,
    skip_downloads: bool = False,
) -> list[str]:
    """Run the core EAVS v2.0 pipeline and (optionally) all opt-in connectors.

    When ``skip_downloads=True``, every acquisition stage runs in fail-closed offline mode
    (``--skip-downloads``), verifying cached raw archives / capture receipts with zero HTTP
    requests and rebuilding all derived Parquet outputs from scratch.

    Returns the ordered list of executed step names.
    """
    from eavs import (
        aggregate,
        clean_timeseries,
        cvap,
        download,
        export_tableau,
        geo_bridge,
        modules,
        policy_survey,
        provenance,
    )

    dl_args: list[str] = ["--skip-downloads"] if skip_downloads else []
    executed: list[str] = []
    logger.info(
        "Starting EAVS v2.0 pipeline "
        f"(with_connectors={with_connectors}, skip_downloads={skip_downloads})..."
    )

    # Core stages always run in exact order under one unified --skip-downloads contract.
    download.main(dl_args)
    executed.append("eavs.download")

    clean_timeseries.main([])
    executed.append("clean_timeseries")

    cvap.main(dl_args)
    executed.append("cvap")

    geo_bridge.main([])
    executed.append("geo_bridge")

    policy_survey.main(dl_args)
    executed.append("policy_survey")

    aggregate.main([])
    executed.append("aggregate")

    export_tableau.main([])
    executed.append("export_tableau")

    modules.main([])
    executed.append("modules")

    if with_connectors:
        from census_context import pipeline as census_context_pipeline
        from medsl import clean as medsl_clean
        from medsl import download as medsl_download
        from usda_ers import clean as ers_clean
        from usda_ers import download as ers_download
        from verified_voting import audit as vv_audit
        from verified_voting import clean as vv_clean
        from verified_voting import download as vv_download

        ers_download.main(dl_args)
        executed.append("usda_ers.download")
        ers_clean.main([])
        executed.append("usda_ers.clean")

        medsl_download.main(dl_args)
        executed.append("medsl.download")
        medsl_clean.main([])
        executed.append("medsl.clean")

        vv_download.main(dl_args)
        executed.append("verified_voting.download")
        vv_clean.main([])
        executed.append("verified_voting.clean")
        vv_audit.main([])
        executed.append("verified_voting.audit")

        census_context_pipeline.run_census_context_pipeline(skip_downloads=skip_downloads)
        executed.append("census_context")

    inputs, outputs = provenance.collect_manifest_files(
        DATA_DIR,
        exclude_paths=(DEFAULT_MANIFEST_PATH,),
        include_connectors=with_connectors,
    )
    provenance.write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=DEFAULT_MANIFEST_PATH,
        repo_root=PROJ_ROOT,
        data_dir=DATA_DIR,
        executed_steps=[*executed, "build_manifest"],
        with_connectors=with_connectors,
    )
    executed.append("build_manifest")
    logger.info(
        f"Wrote build manifest: {DEFAULT_MANIFEST_PATH} "
        f"({len(inputs)} inputs, {len(outputs)} outputs)"
    )
    logger.success(f"EAVS v2.0 pipeline complete ({', '.join(executed)}).")
    return executed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run the EAVS v2.0 core pipeline (download -> clean_timeseries -> cvap -> "
            "geo_bridge -> policy_survey -> aggregate -> export_tableau -> modules -> "
            "build_manifest) and optionally all opt-in connectors."
        )
    )
    parser.add_argument(
        "--with-connectors",
        action="store_true",
        help="Also run opt-in connectors (usda_ers, medsl, verified_voting, census_context).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help=(
            "Verify cached raw inputs offline (SHA-256 / capture receipts) with zero HTTP "
            "requests and rebuild all derived outputs (fail-closed if any raw input is missing)."
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    run_pipeline(
        with_connectors=args.with_connectors,
        skip_downloads=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
