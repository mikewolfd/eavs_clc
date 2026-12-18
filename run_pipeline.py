"""End-to-end EAVS v2.0 core pipeline and opt-in connector runner."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from urllib import parse

from loguru import logger

from eavs.config import (
    CLEANED_DATA_DIR,
    DATA_DIR,
    EXTERNAL_DATA_DIR,
    PROCESSED_DATA_DIR,
    RAW_DATA_DIR,
)

DEFAULT_STATE_CVAP_PATH: Path = EXTERNAL_DATA_DIR / "state_cvap_1yr.parquet"
DEFAULT_LEGACY_CVAP_PATH: Path = EXTERNAL_DATA_DIR / "CVAP_2020-2024_ACS_csv_files" / "State.csv"
DEFAULT_POLICY_SURVEY_PATH: Path = CLEANED_DATA_DIR / "policy_survey.parquet"
DEFAULT_MANIFEST_PATH: Path = PROCESSED_DATA_DIR / "build_manifest.json"


def _default_clean_timeseries() -> None:
    from eavs.clean_timeseries import main as run_clean_timeseries

    run_clean_timeseries()


def _default_cvap() -> None:
    from eavs.cvap import build_state_cvap

    build_state_cvap()


def _default_geo_bridge() -> None:
    from eavs.geo_bridge import main as run_geo_bridge

    run_geo_bridge([])


def _default_policy_survey(argv: Sequence[str]) -> None:
    from eavs.policy_survey import main as run_policy_survey

    run_policy_survey(list(argv))


def _default_policy_survey_raw_path() -> Path:
    from eavs.policy_survey import load_policy_survey_manifest

    manifest = load_policy_survey_manifest()
    filename = parse.urlparse(str(manifest["url"])).path.split("/")[-1]
    return RAW_DATA_DIR / "policy_survey" / str(manifest["version"]) / filename


def _default_aggregate() -> None:
    from eavs.aggregate import main as run_aggregate

    run_aggregate()


def _default_export_tableau() -> None:
    from eavs.export_tableau import export_tableau

    export_tableau()


def _default_modules() -> None:
    from eavs.modules import main as run_modules

    run_modules([])


def _default_ers_download() -> None:
    from usda_ers.download import main as run_ers_download

    run_ers_download([])


def _default_ers_clean() -> None:
    from usda_ers.clean import main as run_ers_clean

    run_ers_clean()


def _default_medsl_download() -> None:
    from medsl.download import main as run_medsl_download

    run_medsl_download([])


def _default_medsl_clean() -> None:
    from medsl.clean import main as run_medsl_clean

    run_medsl_clean()


def _default_vv_download() -> None:
    from verified_voting.download import main as run_vv_download

    run_vv_download([])


def _default_vv_clean() -> None:
    from verified_voting.clean import main as run_vv_clean

    run_vv_clean([])


def _default_vv_audit() -> None:
    from verified_voting.audit import main as run_vv_audit

    run_vv_audit([])


def _ensure_census_context_cached_raw() -> None:
    """Fail closed under --skip-downloads if cached census_context raw files are absent."""
    from census_context.__main__ import DEFAULT_OPENFEMA_DAYS_BEFORE, DEFAULT_YEAR
    from census_context.config import CENSUS_CONTEXT_RAW_DIR, load_manifest
    from census_context.cvap_county import DEFAULT_ACS5_END_YEAR
    from census_context.openfema import default_openfema_raw_path
    from census_context.sec203 import DEFAULT_DETERMINATION_YEAR

    manifest = load_manifest()
    acs_url = str(manifest[f"acs5_b29001_{DEFAULT_ACS5_END_YEAR}"]["url"])
    acs_file = parse.urlparse(acs_url).path.split("/")[-1]
    sec_url = str(manifest[f"vra_sec203_{DEFAULT_DETERMINATION_YEAR}"]["url"])
    sec_file = parse.urlparse(sec_url).path.split("/")[-1]

    expected = [
        CENSUS_CONTEXT_RAW_DIR / "acs5_b29001" / str(DEFAULT_ACS5_END_YEAR) / acs_file,
        CENSUS_CONTEXT_RAW_DIR / "vra_sec203" / str(DEFAULT_DETERMINATION_YEAR) / sec_file,
        default_openfema_raw_path(
            DEFAULT_YEAR, DEFAULT_OPENFEMA_DAYS_BEFORE, raw_dir=CENSUS_CONTEXT_RAW_DIR
        ),
    ]
    missing = [str(p) for p in expected if not p.is_file()]
    if missing:
        raise FileNotFoundError(
            "Missing cached census_context raw file(s) required for --skip-downloads: "
            f"{missing}. Run without --skip-downloads (or `just census-context`) first."
        )


def _default_census_context() -> None:
    from census_context.__main__ import main as run_census_context

    run_census_context([])


def _default_manifest_refresh(
    data_dir: Path = DATA_DIR,
    manifest_path: Path = DEFAULT_MANIFEST_PATH,
) -> None:
    from eavs.modules import collect_manifest_files, write_build_manifest

    inputs, outputs = collect_manifest_files(data_dir, exclude_paths=(manifest_path,))
    write_build_manifest(inputs=inputs, outputs=outputs, out_path=manifest_path)
    logger.info(
        f"Refreshed build manifest: {manifest_path} ({len(inputs)} inputs, {len(outputs)} outputs)"
    )


def run_pipeline(
    *,
    with_connectors: bool = False,
    skip_downloads: bool = False,
    clean_timeseries_fn: Callable[[], Any] | None = None,
    cvap_fn: Callable[[], Any] | None = None,
    geo_bridge_fn: Callable[[], Any] | None = None,
    policy_survey_fn: Callable[[Sequence[str]], Any] | None = None,
    aggregate_fn: Callable[[], Any] | None = None,
    export_tableau_fn: Callable[[], Any] | None = None,
    modules_fn: Callable[[], Any] | None = None,
    ers_download_fn: Callable[[], Any] | None = None,
    ers_clean_fn: Callable[[], Any] | None = None,
    medsl_download_fn: Callable[[], Any] | None = None,
    medsl_clean_fn: Callable[[], Any] | None = None,
    vv_download_fn: Callable[[], Any] | None = None,
    vv_clean_fn: Callable[[], Any] | None = None,
    vv_audit_fn: Callable[[], Any] | None = None,
    census_context_fn: Callable[[], Any] | None = None,
    manifest_refresh_fn: Callable[[], Any] | None = None,
    state_cvap_path: Path = DEFAULT_STATE_CVAP_PATH,
    legacy_cvap_path: Path = DEFAULT_LEGACY_CVAP_PATH,
    policy_survey_raw_path: Path | None = None,
    policy_survey_out_path: Path = DEFAULT_POLICY_SURVEY_PATH,
) -> list[str]:
    """Run the core EAVS v2.0 pipeline and (optionally) all opt-in connectors.

    Returns the ordered list of executed step names.
    """
    executed: list[str] = []
    logger.info(
        "Starting EAVS v2.0 pipeline "
        f"(with_connectors={with_connectors}, skip_downloads={skip_downloads})..."
    )

    (clean_timeseries_fn or _default_clean_timeseries)()
    executed.append("clean_timeseries")

    if skip_downloads:
        if state_cvap_path.exists():
            logger.info(f"Reusing cached state CVAP (--skip-downloads): {state_cvap_path}")
        else:
            logger.warning(
                "Skipping state CVAP download (--skip-downloads) and no cached "
                f"{state_cvap_path} found; aggregate will use legacy CVAP fallback if present "
                "or publish non-CVAP rates with NA CVAP columns."
            )
    else:
        (cvap_fn or _default_cvap)()
        executed.append("cvap")

    (geo_bridge_fn or _default_geo_bridge)()
    executed.append("geo_bridge")

    ps_runner = policy_survey_fn or _default_policy_survey
    if skip_downloads:
        raw_ps = (
            policy_survey_raw_path
            if policy_survey_raw_path is not None
            else _default_policy_survey_raw_path()
        )
        if raw_ps.exists():
            ps_argv = (
                ["--clean-only", "--raw-path", str(raw_ps)]
                if policy_survey_raw_path is not None
                else ["--clean-only"]
            )
            ps_runner(ps_argv)
            executed.append("policy_survey")
        elif policy_survey_out_path.exists():
            logger.info(
                f"Reusing existing cleaned Policy Survey (--skip-downloads): "
                f"{policy_survey_out_path}"
            )
        else:
            logger.warning(
                "Skipping Policy Survey (--skip-downloads): neither cached raw workbook "
                f"({raw_ps}) nor cleaned Parquet ({policy_survey_out_path}) exists; "
                "eavs.modules will omit optional ERIC policy-survey columns."
            )
    else:
        ps_runner([])
        executed.append("policy_survey")

    if not state_cvap_path.exists() and not legacy_cvap_path.exists():
        logger.warning(
            "No state CVAP input found (run `uv run -m eavs.cvap` for zero-key prior-year "
            "1-yr ACS CVAP); aggregate will publish all non-CVAP rates with NA CVAP columns."
        )

    (aggregate_fn or _default_aggregate)()
    executed.append("aggregate")

    (export_tableau_fn or _default_export_tableau)()
    executed.append("export_tableau")

    (modules_fn or _default_modules)()
    executed.append("modules")

    if with_connectors:
        if not skip_downloads:
            (ers_download_fn or _default_ers_download)()
            executed.append("usda_ers.download")
        (ers_clean_fn or _default_ers_clean)()
        executed.append("usda_ers.clean")

        if not skip_downloads:
            (medsl_download_fn or _default_medsl_download)()
            executed.append("medsl.download")
        (medsl_clean_fn or _default_medsl_clean)()
        executed.append("medsl.clean")

        if not skip_downloads:
            (vv_download_fn or _default_vv_download)()
            executed.append("verified_voting.download")
        (vv_clean_fn or _default_vv_clean)()
        executed.append("verified_voting.clean")
        (vv_audit_fn or _default_vv_audit)()
        executed.append("verified_voting.audit")

        if skip_downloads and census_context_fn is None:
            _ensure_census_context_cached_raw()
        (census_context_fn or _default_census_context)()
        executed.append("census_context")

        (manifest_refresh_fn or _default_manifest_refresh)()
        executed.append("build_manifest_refresh")

    logger.success(f"EAVS v2.0 pipeline complete ({', '.join(executed)}).")
    return executed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run the EAVS v2.0 core pipeline (clean_timeseries -> cvap -> geo_bridge -> "
            "policy_survey -> aggregate -> export_tableau -> modules) and optionally "
            "all opt-in connectors."
        )
    )
    parser.add_argument(
        "--with-connectors",
        action="store_true",
        help=(
            "Also run opt-in connectors (usda_ers, medsl, verified_voting, census_context) "
            "and refresh data/processed/build_manifest.json."
        ),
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
