"""End-to-end EAVS v2.0 core pipeline and opt-in connector runner."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import importlib
from pathlib import Path
from typing import Literal

from loguru import logger

from eavs.config import PROJ_ROOT, DataLayout, resolve_data_dir


def _verify_tier_companion_receipts(data_dir: Path, *, tier: Literal["B", "C"]) -> int:
    """Verify every staged Parquet under a Tier B or Tier C companion tree against its receipt."""
    from companions.common import TIER_SUBDIR_NAMES, verify_parquet_receipt

    tier_root = Path(data_dir).resolve() / "external" / TIER_SUBDIR_NAMES[tier]
    if not tier_root.is_dir():
        return 0
    verified = 0
    for pq_path in sorted(tier_root.rglob("*.parquet")):
        if not pq_path.is_file():
            continue
        rel = pq_path.relative_to(tier_root)
        if any(part.startswith(".") for part in rel.parts) or pq_path.name.endswith(".tmp"):
            continue
        if "raw" in rel.parts[:-1]:
            continue
        verify_parquet_receipt(pq_path)
        verified += 1
    return verified


def _run_api_companions(data_dir: Path, *, skip_downloads: bool) -> int:
    """Verify Tier B receipts and (when live + credentials present) invoke unbuilt Tier B jobs."""
    from companions import list_companion_modules
    from companions.common import load_env_key, paths_for

    verified = _verify_tier_companion_receipts(data_dir, tier="B")
    if skip_downloads:
        logger.info(f"Tier B offline verification complete ({verified} Parquet receipts verified).")
        return verified

    for entry in list_companion_modules(tier="B"):
        cpaths = paths_for(data_dir, tier="B", subdir=entry.subdir)
        if cpaths.external_dir.is_dir() and any(cpaths.external_dir.glob("*.parquet")):
            continue
        missing_vars = [v for v in entry.env_vars if not load_env_key(v, required=False)]
        if missing_vars:
            logger.warning(
                f"Skipping live Tier B connector {entry.module}: unset credential env var(s) "
                f"{missing_vars}."
            )
            continue
        mod = importlib.import_module(entry.module)
        if hasattr(mod, "main"):
            mod.main(["--data-dir", str(data_dir)])
    return _verify_tier_companion_receipts(data_dir, tier="B")


def run_pipeline(
    *,
    with_connectors: bool = False,
    with_api_connectors: bool = False,
    with_local_connectors: bool = False,
    build_marts: bool = False,
    emit_odcs: bool = False,
    extra_companion_roots: Sequence[Path] = (),
    odcs_out_dir: Path | None = None,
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
        f"(with_connectors={with_connectors}, with_api_connectors={with_api_connectors}, "
        f"with_local_connectors={with_local_connectors}, build_marts={build_marts}, "
        f"emit_odcs={emit_odcs}, skip_downloads={skip_downloads}, data_dir={core.data_dir})..."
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
            raw_dir=cc_paths.raw_dir,
            external_dir=cc_paths.external_dir,
            skip_downloads=skip_downloads,
        )
        executed.append("census_context")

    if with_api_connectors:
        _run_api_companions(core.data_dir, skip_downloads=skip_downloads)
        executed.append("companions.tier_b")

    if with_local_connectors:
        verified_c = _verify_tier_companion_receipts(core.data_dir, tier="C")
        logger.info(
            f"Tier C receipt verification complete ({verified_c} Parquet receipts verified)."
        )
        executed.append("companions.tier_c")

    if build_marts or emit_odcs:
        from companions import dimensions as companions_dimensions

        companions_dimensions.build_all_dimensions(
            core.data_dir,
            extra_roots=extra_companion_roots,
        )
        executed.append("companions.dimensions")

    mart_tiers_written: set[str] = set()
    mart_tier: Literal["A", "C"] | None = None
    mart_results: dict[str, dict[str, object]] = {}
    if build_marts:
        from companions import mart as companions_mart

        allowed_mart_tiers: list[Literal["A", "B", "C"]] = ["A"]
        if with_api_connectors:
            allowed_mart_tiers.append("B")
        if with_local_connectors or extra_companion_roots:
            allowed_mart_tiers.append("C")
        mart_tier = "C" if (with_local_connectors or extra_companion_roots) else "A"
        mart_results = companions_mart.build_all_marts(
            core.data_dir,
            extra_roots=extra_companion_roots,
            tier=mart_tier,
            allowed_tiers=allowed_mart_tiers,
            build_dimensions=False,
            skip_empty_marts=True,
        )
        for res in mart_results.values():
            if not res.get("skipped_empty"):
                mart_tiers_written.add(str(res.get("tier") or mart_tier))
        executed.append("companions.marts")

    uses_extended_tiers = bool(
        with_api_connectors or with_local_connectors or build_marts or emit_odcs
    )
    active_tiers: set[str] = {"core"}
    if with_connectors or build_marts or emit_odcs:
        active_tiers.add("tier_a")
    if with_api_connectors:
        active_tiers.add("tier_b")
    if with_local_connectors or ("C" in mart_tiers_written):
        active_tiers.add("tier_c")

    if emit_odcs:
        from companions import odcs as companions_odcs

        companions_odcs.emit_catalog_odcs_contracts(
            core.data_dir,
            out_dir=odcs_out_dir,
            include_tiers=sorted(active_tiers),
        )
        executed.append("companions.odcs")

    if uses_extended_tiers:
        has_any_connector = any(t != "core" for t in active_tiers)
        skipped_empty_marts = [
            {
                "mart_key": key,
                "reason": str(res.get("skip_reason") or "empty"),
                "tier": str(res.get("tier") or mart_tier or "A"),
            }
            for key, res in sorted(mart_results.items())
            if res.get("skipped_empty")
        ]
        companion_tier_summary: dict[str, object] = {
            "active_tiers": sorted(active_tiers),
            "extra_companion_root_count": len(extra_companion_roots),
            "mart_tier": mart_tier,
            "marts_built": sorted(
                key for key, res in mart_results.items() if not res.get("skipped_empty")
            ),
            "marts_skipped_empty": sorted(
                key for key, res in mart_results.items() if res.get("skipped_empty")
            ),
            "with_api_connectors": bool(with_api_connectors),
            "with_connectors": bool(with_connectors),
            "with_local_connectors": bool(with_local_connectors),
        }
        inputs, outputs = provenance.collect_manifest_files(
            core.data_dir,
            exclude_paths=(core.build_manifest_json,),
            include_connectors=has_any_connector,
            manifest_tiers=sorted(active_tiers),
        )
        provenance.write_build_manifest(
            inputs=inputs,
            outputs=outputs,
            out_path=core.build_manifest_json,
            repo_root=PROJ_ROOT,
            data_dir=core.data_dir,
            executed_steps=[*executed, "build_manifest"],
            with_connectors=has_any_connector,
            manifest_tiers=sorted(active_tiers),
            skipped_empty_marts=skipped_empty_marts,
            companion_tier_summary=companion_tier_summary,
        )
    else:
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
            "geo_bridge -> policy_survey -> aggregate -> modules -> "
            "build_manifest) and optionally all opt-in connectors."
        )
    )
    parser.add_argument(
        "--core-only",
        action="store_true",
        help="Explicitly restrict execution and build_manifest.json strictly to core EAVS stages.",
    )
    parser.add_argument(
        "--with-connectors",
        action="store_true",
        help="Also run opt-in connectors (usda_ers, medsl, verified_voting, census_context).",
    )
    parser.add_argument(
        "--with-api-connectors",
        action="store_true",
        help="Verify/run Tier B authenticated API companion connectors under companions_api/.",
    )
    parser.add_argument(
        "--with-local-connectors",
        action="store_true",
        help="Verify staged Tier C local/streaming companion Parquets under companions_local/.",
    )
    parser.add_argument(
        "--build-marts",
        action="store_true",
        help="Build all 8 cross-pillar analytical marts under enriched/companions*/marts/.",
    )
    parser.add_argument(
        "--emit-odcs",
        action="store_true",
        help="Emit full-catalog ODCS v3.2.0 contracts + Arrow parity manifest (skips data/raw/).",
    )
    parser.add_argument(
        "--extra-companion-root",
        action="append",
        type=Path,
        default=[],
        dest="extra_companion_roots",
        help=(
            "Additional directory root(s) to scan recursively for companion Parquets when "
            "building analytical marts (repeatable)."
        ),
    )
    parser.add_argument(
        "--odcs-dir",
        type=Path,
        default=None,
        help="Custom output directory for catalog ODCS contracts (never inside data/processed/).",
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
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.core_only and (
        args.with_connectors
        or args.with_api_connectors
        or args.with_local_connectors
        or args.build_marts
        or args.emit_odcs
    ):
        parser.error(
            "--core-only cannot be combined with --with-connectors, --with-api-connectors, "
            "--with-local-connectors, --build-marts, or --emit-odcs."
        )
    run_pipeline(
        with_connectors=args.with_connectors,
        with_api_connectors=args.with_api_connectors,
        with_local_connectors=args.with_local_connectors,
        build_marts=args.build_marts,
        emit_odcs=args.emit_odcs,
        extra_companion_roots=args.extra_companion_roots,
        odcs_out_dir=args.odcs_dir,
        skip_downloads=args.skip_downloads,
        data_dir=args.data_dir,
    )


if __name__ == "__main__":
    main()
