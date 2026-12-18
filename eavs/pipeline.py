"""End-to-end EAVS v2.0 core pipeline and opt-in connector runner."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger

from eavs.config import PROJ_ROOT, DataLayout, resolve_data_dir


def run_pipeline(
    *,
    with_connectors: bool = False,
    skip_downloads: bool = False,
    data_dir: Path | None = None,
) -> list[str]:
    """Run the core EAVS v2.0 pipeline and (optionally) all opt-in connectors.

    When ``skip_downloads=True``, every acquisition stage runs in fail-closed offline mode
    (``--skip-downloads``), verifying cached raw archives / capture receipts with zero HTTP
    requests and rebuilding all derived Parquet outputs from scratch.

    All core stages, opt-in connectors, and ``build_manifest.json`` receive explicit paths
    derived from ``DataLayout.from_root(target_data_dir)`` and each connector's
    ``paths_for(target_data_dir)`` without runtime global mutation or environment overrides.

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

    target_data_dir = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    core = DataLayout.from_root(target_data_dir)

    dl_args: list[str] = ["--skip-downloads"] if skip_downloads else []
    executed: list[str] = []
    logger.info(
        "Starting EAVS v2.0 pipeline "
        f"(with_connectors={with_connectors}, skip_downloads={skip_downloads}, "
        f"data_dir={core.data_dir})..."
    )

    # Core stages always run in exact order with explicit paths under one --skip-downloads contract.
    download.main([*dl_args, "--raw-dir", str(core.raw_dir)])
    executed.append("eavs.download")

    clean_timeseries.main(
        ["--raw-dir", str(core.raw_dir), "--out-path", str(core.timeseries_parquet)]
    )
    executed.append("clean_timeseries")

    cvap.main(
        [
            *dl_args,
            "--raw-dir",
            str(core.state_cvap_raw_dir),
            "--out",
            str(core.state_cvap_parquet),
        ]
    )
    executed.append("cvap")

    geo_bridge.main(
        ["--input", str(core.timeseries_parquet), "--output", str(core.geo_bridge_parquet)]
    )
    executed.append("geo_bridge")

    policy_survey.main(
        [
            *dl_args,
            "--raw-dir",
            str(core.raw_dir),
            "--out-path",
            str(core.policy_survey_parquet),
        ]
    )
    executed.append("policy_survey")

    aggregate.main(
        [
            "--timeseries-path",
            str(core.timeseries_parquet),
            "--cvap-path",
            str(core.state_cvap_parquet),
            "--out-path",
            str(core.state_rates_parquet),
        ]
    )
    executed.append("aggregate")

    export_tableau.main(
        ["--input", str(core.timeseries_parquet), "--out-dir", str(core.tableau_dir)]
    )
    executed.append("export_tableau")

    modules.main(["--input", str(core.timeseries_parquet), "--out-dir", str(core.modules_dir)])
    executed.append("modules")

    if with_connectors:
        from census_context import config as census_context_config
        from census_context import pipeline as census_context_pipeline
        from medsl import clean as medsl_clean
        from medsl import config as medsl_config
        from medsl import download as medsl_download
        from usda_ers import clean as ers_clean
        from usda_ers import config as ers_config
        from usda_ers import download as ers_download
        from verified_voting import audit as vv_audit
        from verified_voting import clean as vv_clean
        from verified_voting import config as vv_config
        from verified_voting import download as vv_download

        ers_paths = ers_config.paths_for(core.data_dir)
        ers_download.main([*dl_args, "--raw-dir", str(ers_paths.raw_dir)])
        executed.append("usda_ers.download")
        ers_clean.main(
            [
                "--raw-dir",
                str(ers_paths.raw_dir),
                "--proc-dir",
                str(ers_paths.proc_dir),
                "--timeseries-path",
                str(core.timeseries_parquet),
                "--geo-bridge-path",
                str(core.geo_bridge_parquet),
                "--out-path",
                str(ers_paths.enriched_parquet),
            ]
        )
        executed.append("usda_ers.clean")

        medsl_paths = medsl_config.paths_for(core.data_dir)
        medsl_download.main([*dl_args, "--raw-dir", str(medsl_paths.raw_dir)])
        executed.append("medsl.download")
        medsl_manifest = medsl_download.load_manifest()
        medsl_raw_path = medsl_paths.raw_file(
            str(medsl_manifest["version"]),
            str(medsl_manifest["filename"]),
        )
        medsl_clean.main(
            [
                "--raw-path",
                str(medsl_raw_path),
                "--ts-path",
                str(core.timeseries_parquet),
                "--geo-bridge-path",
                str(core.geo_bridge_parquet),
                "--medsl-out-path",
                str(medsl_paths.cleaned_parquet),
                "--out-path",
                str(medsl_paths.enriched_parquet),
            ]
        )
        executed.append("medsl.clean")

        vv_year = vv_download.DEFAULT_YEAR
        vv_paths = vv_config.paths_for(core.data_dir)
        vv_pq_path = vv_paths.verifier_parquet(vv_year)
        vv_download.main([*dl_args, "--year", str(vv_year), "--raw-dir", str(vv_paths.raw_dir)])
        executed.append("verified_voting.download")
        vv_clean.main(
            [
                "--year",
                str(vv_year),
                "--zip-path",
                str(vv_paths.raw_zip(vv_year)),
                "--out-path",
                str(vv_pq_path),
            ]
        )
        executed.append("verified_voting.clean")
        vv_audit.main(
            [
                "--year",
                str(vv_year),
                "--verifier-parquet",
                str(vv_pq_path),
                "--timeseries-parquet",
                str(core.timeseries_parquet),
                "--out-dir",
                str(vv_paths.enriched_dir),
            ]
        )
        executed.append("verified_voting.audit")

        cc_paths = census_context_config.paths_for(core.data_dir)
        census_context_pipeline.run_census_context_pipeline(
            timeseries_parquet=core.timeseries_parquet,
            geo_bridge_parquet=core.geo_bridge_parquet,
            raw_dir=cc_paths.raw_dir,
            external_dir=cc_paths.external_dir,
            out_dir=cc_paths.out_dir,
            skip_downloads=skip_downloads,
        )
        executed.append("census_context")

    inputs, outputs = provenance.collect_manifest_files(
        core.data_dir,
        exclude_paths=(core.build_manifest_json,),
        include_connectors=with_connectors,
    )
    provenance.write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=core.build_manifest_json,
        repo_root=PROJ_ROOT,
        data_dir=core.data_dir,
        executed_steps=[*executed, "build_manifest"],
        with_connectors=with_connectors,
    )
    executed.append("build_manifest")
    logger.info(
        f"Wrote build manifest: {core.build_manifest_json} "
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
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help=(
            "Root data directory for all pipeline inputs, outputs, and build_manifest.json "
            "(default: $EAVS_DATA_DIR, else <repo>/data or <cwd>/data)."
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    run_pipeline(
        with_connectors=args.with_connectors,
        skip_downloads=args.skip_downloads,
        data_dir=args.data_dir,
    )


if __name__ == "__main__":
    main()
