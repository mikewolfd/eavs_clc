"""End-to-end EAVS v2.0 core pipeline and opt-in connector runner."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger

from eavs.config import CLEANED_DATA_DIR, DATA_DIR, EXTERNAL_DATA_DIR, PROCESSED_DATA_DIR

DEFAULT_STATE_CVAP_PATH: Path = EXTERNAL_DATA_DIR / "state_cvap_1yr.parquet"
DEFAULT_POLICY_SURVEY_PATH: Path = CLEANED_DATA_DIR / "policy_survey.parquet"
DEFAULT_MANIFEST_PATH: Path = PROCESSED_DATA_DIR / "build_manifest.json"


def run_pipeline(
    *,
    with_connectors: bool = False,
    skip_downloads: bool = False,
) -> list[str]:
    """Run the core EAVS v2.0 pipeline and (optionally) all opt-in connectors.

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

    executed: list[str] = []
    logger.info(
        "Starting EAVS v2.0 pipeline "
        f"(with_connectors={with_connectors}, skip_downloads={skip_downloads})..."
    )

    if not skip_downloads:
        download.main([])
        executed.append("eavs.download")

    clean_timeseries.main([])
    executed.append("clean_timeseries")

    if skip_downloads:
        if DEFAULT_STATE_CVAP_PATH.exists():
            logger.info(f"Reusing cached state CVAP (--skip-downloads): {DEFAULT_STATE_CVAP_PATH}")
        else:
            logger.warning(
                "Skipping state CVAP download (--skip-downloads) and no cached "
                f"{DEFAULT_STATE_CVAP_PATH} found; aggregate will publish non-CVAP rates "
                "with NA CVAP columns."
            )
    else:
        cvap.main([])
        executed.append("cvap")

    geo_bridge.main([])
    executed.append("geo_bridge")

    if skip_downloads:
        raw_ps = policy_survey.manifest_raw_path()
        if raw_ps.exists():
            policy_survey.main(["--clean-only", "--raw-path", str(raw_ps)])
            executed.append("policy_survey")
        elif DEFAULT_POLICY_SURVEY_PATH.exists():
            logger.info(
                "Reusing existing cleaned Policy Survey (--skip-downloads): "
                f"{DEFAULT_POLICY_SURVEY_PATH}"
            )
        else:
            logger.warning(
                "Skipping Policy Survey (--skip-downloads): neither cached raw workbook "
                f"({raw_ps}) nor cleaned Parquet ({DEFAULT_POLICY_SURVEY_PATH}) exists; "
                "eavs.modules will omit optional ERIC policy-survey columns."
            )
    else:
        policy_survey.main([])
        executed.append("policy_survey")

    aggregate.main([])
    executed.append("aggregate")

    export_tableau.main([])
    executed.append("export_tableau")

    # Defer build_manifest.json until all requested stages finish so artifacts are hashed once.
    modules.main(["--no-manifest"])
    executed.append("modules")

    if with_connectors:
        from census_context.__main__ import run_census_context_pipeline
        from medsl import clean as medsl_clean
        from medsl import download as medsl_download
        from usda_ers import clean as ers_clean
        from usda_ers import download as ers_download
        from verified_voting import audit as vv_audit
        from verified_voting import clean as vv_clean
        from verified_voting import download as vv_download

        if not skip_downloads:
            ers_download.main([])
            executed.append("usda_ers.download")
        ers_clean.main([])
        executed.append("usda_ers.clean")

        if not skip_downloads:
            medsl_download.main([])
            executed.append("medsl.download")
        medsl_clean.main([])
        executed.append("medsl.clean")

        if not skip_downloads:
            vv_download.main([])
            executed.append("verified_voting.download")
        vv_clean.main([])
        executed.append("verified_voting.clean")
        vv_audit.main([])
        executed.append("verified_voting.audit")

        run_census_context_pipeline(skip_downloads=skip_downloads)
        executed.append("census_context")

    inputs, outputs = provenance.collect_manifest_files(
        DATA_DIR,
        exclude_paths=(DEFAULT_MANIFEST_PATH,),
    )
    provenance.write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=DEFAULT_MANIFEST_PATH,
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
            "Skip network downloaders and reuse already-cached local raw/parquet files "
            "(for offline/air-gapped reruns)."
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
