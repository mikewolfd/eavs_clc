"""End-to-end EAVS v2.0 core pipeline and opt-in connector runner."""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Sequence
from contextlib import ExitStack, contextmanager
from functools import partial
import os
from pathlib import Path
from typing import Any

from loguru import logger

from eavs.config import DATA_DIR, PROCESSED_DATA_DIR, PROJ_ROOT, resolve_data_dir

DEFAULT_MANIFEST_PATH: Path = PROCESSED_DATA_DIR / "build_manifest.json"


@contextmanager
def _scoped_attr(obj: Any, attr: str, value: Any) -> Iterator[None]:
    """Temporarily replace ``obj.<attr>`` and restore the original value on exit."""
    original = getattr(obj, attr)
    setattr(obj, attr, value)
    try:
        yield
    finally:
        setattr(obj, attr, original)


@contextmanager
def _scoped_env(key: str, value: str) -> Iterator[None]:
    """Temporarily set an environment variable and restore its previous state on exit."""
    prev = os.environ.get(key)
    os.environ[key] = value
    try:
        yield
    finally:
        if prev is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = prev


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

    When ``data_dir`` is provided (or ``EAVS_DATA_DIR`` resolves to a directory different
    from import-time ``DATA_DIR``), every core stage, opt-in connector, and
    ``build_manifest.json`` is routed explicitly inside ``target_data_dir`` without reading
    or writing the default repository ``data/``.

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

    target_data_dir = resolve_data_dir() if data_dir is None else Path(data_dir).resolve()
    manifest_path = target_data_dir / "processed" / "build_manifest.json"
    use_explicit_paths = data_dir is not None or target_data_dir != DATA_DIR.resolve()

    raw_dir = target_data_dir / "raw"
    cleaned_dir = target_data_dir / "cleaned"
    external_dir = target_data_dir / "external"
    processed_dir = target_data_dir / "processed"
    enriched_dir = target_data_dir / "enriched"
    ts_path = cleaned_dir / "timeseries.parquet"
    bridge_path = cleaned_dir / "eavs_geo_bridge.parquet"
    cvap_path = external_dir / "state_cvap_1yr.parquet"
    policy_path = cleaned_dir / "policy_survey.parquet"

    dl_args: list[str] = ["--skip-downloads"] if skip_downloads else []
    executed: list[str] = []
    logger.info(
        "Starting EAVS v2.0 pipeline "
        f"(with_connectors={with_connectors}, skip_downloads={skip_downloads}, "
        f"data_dir={target_data_dir})..."
    )

    with ExitStack() as stack:
        if use_explicit_paths:
            stack.enter_context(_scoped_env("EAVS_DATA_DIR", str(target_data_dir)))
            stack.enter_context(_scoped_attr(download, "RAW_DATA_DIR", raw_dir))
            stack.enter_context(_scoped_attr(clean_timeseries, "RAW_DATA_DIR", raw_dir))
            stack.enter_context(
                _scoped_attr(
                    policy_survey,
                    "download_policy_survey",
                    partial(policy_survey.download_policy_survey, raw_dir=raw_dir),
                )
            )
            stack.enter_context(_scoped_attr(aggregate, "STATE_CVAP_PARQUET_PATH", cvap_path))

        # Core stages always run in exact order under one unified --skip-downloads contract.
        download.main(dl_args)
        executed.append("eavs.download")

        clean_timeseries.main(["--out-path", str(ts_path)] if use_explicit_paths else [])
        executed.append("clean_timeseries")

        cvap.main(
            [*dl_args, "--raw-dir", str(raw_dir / "census_cvap"), "--out", str(cvap_path)]
            if use_explicit_paths
            else dl_args
        )
        executed.append("cvap")

        geo_bridge.main(
            ["--input", str(ts_path), "--output", str(bridge_path)] if use_explicit_paths else []
        )
        executed.append("geo_bridge")

        policy_survey.main(
            [*dl_args, "--out-path", str(policy_path)] if use_explicit_paths else dl_args
        )
        executed.append("policy_survey")

        agg_args: list[str] = []
        if use_explicit_paths:
            agg_args = [
                "--timeseries-path",
                str(ts_path),
                "--out-path",
                str(processed_dir / "state_rates.parquet"),
            ]
            if cvap_path.is_file():
                agg_args.extend(["--cvap-path", str(cvap_path)])
        aggregate.main(agg_args)
        executed.append("aggregate")

        export_tableau.main(
            ["--input", str(ts_path), "--out-dir", str(processed_dir / "tableau")]
            if use_explicit_paths
            else []
        )
        executed.append("export_tableau")

        modules.main(
            ["--input", str(ts_path), "--out-dir", str(processed_dir / "modules")]
            if use_explicit_paths
            else []
        )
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

            ers_raw_dir = external_dir / "usda_ers" / "raw"
            ers_proc_dir = external_dir / "usda_ers" / "processed"
            if use_explicit_paths:
                stack.enter_context(_scoped_attr(ers_download, "RAW_DATA_DIR", ers_raw_dir))

            ers_download.main(dl_args)
            executed.append("usda_ers.download")
            ers_clean.main(
                [
                    "--raw-dir",
                    str(ers_raw_dir),
                    "--proc-dir",
                    str(ers_proc_dir),
                    "--timeseries-path",
                    str(ts_path),
                    "--geo-bridge-path",
                    str(bridge_path),
                    "--out-path",
                    str(enriched_dir / "enr_eavs.parquet"),
                ]
                if use_explicit_paths
                else []
            )
            executed.append("usda_ers.clean")

            medsl_raw_dir = raw_dir / "medsl"
            medsl_download.main(
                [*dl_args, "--raw-dir", str(medsl_raw_dir)] if use_explicit_paths else dl_args
            )
            executed.append("medsl.download")
            medsl_clean_args: list[str] = []
            if use_explicit_paths:
                medsl_manifest = medsl_download.load_manifest()
                medsl_raw_path = (
                    medsl_raw_dir / str(medsl_manifest["version"]) / str(medsl_manifest["filename"])
                )
                medsl_clean_args = [
                    "--raw-path",
                    str(medsl_raw_path),
                    "--ts-path",
                    str(ts_path),
                    "--geo-bridge-path",
                    str(bridge_path),
                    "--medsl-out-path",
                    str(external_dir / "medsl" / "medsl_countypres_clean.parquet"),
                    "--out-path",
                    str(enriched_dir / "eavs_medsl_presidential.parquet"),
                ]
            medsl_clean.main(medsl_clean_args)
            executed.append("medsl.clean")

            vv_year = vv_download.DEFAULT_YEAR
            vv_raw_dir = raw_dir / "verified_voting"
            vv_zip_path = vv_raw_dir / str(vv_year) / f"verifier_{vv_year}.zip"
            vv_pq_path = external_dir / "verified_voting" / f"verified_voting_{vv_year}.parquet"
            vv_download.main(
                [*dl_args, "--raw-dir", str(vv_raw_dir)] if use_explicit_paths else dl_args
            )
            executed.append("verified_voting.download")
            vv_clean.main(
                [
                    "--year",
                    str(vv_year),
                    "--zip-path",
                    str(vv_zip_path),
                    "--out-path",
                    str(vv_pq_path),
                ]
                if use_explicit_paths
                else []
            )
            executed.append("verified_voting.clean")
            vv_audit.main(
                [
                    "--year",
                    str(vv_year),
                    "--verifier-parquet",
                    str(vv_pq_path),
                    "--timeseries-parquet",
                    str(ts_path),
                    "--out-dir",
                    str(enriched_dir),
                ]
                if use_explicit_paths
                else []
            )
            executed.append("verified_voting.audit")

            if use_explicit_paths:
                census_context_pipeline.run_census_context_pipeline(
                    timeseries_parquet=ts_path,
                    geo_bridge_parquet=bridge_path,
                    raw_dir=raw_dir / "census_context",
                    external_dir=external_dir,
                    out_dir=enriched_dir / "census_context",
                    skip_downloads=skip_downloads,
                )
            else:
                census_context_pipeline.run_census_context_pipeline(skip_downloads=skip_downloads)
            executed.append("census_context")

    inputs, outputs = provenance.collect_manifest_files(
        target_data_dir,
        exclude_paths=(manifest_path,),
        include_connectors=with_connectors,
    )
    provenance.write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=manifest_path,
        repo_root=PROJ_ROOT,
        data_dir=target_data_dir,
        executed_steps=[*executed, "build_manifest"],
        with_connectors=with_connectors,
    )
    executed.append("build_manifest")
    logger.info(
        f"Wrote build manifest: {manifest_path} ({len(inputs)} inputs, {len(outputs)} outputs)"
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
