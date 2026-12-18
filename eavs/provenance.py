"""Curated upstream EAC errata registry and deterministic build-manifest provenance."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version
import json
from pathlib import Path
import re
import subprocess

from loguru import logger
import pandas as pd
import pyarrow.parquet as pq

from eavs.config import DATA_DIR, PROCESSED_DATA_DIR, PROJ_ROOT
from eavs.io import file_sha256, write_text_atomic

DEFAULT_MANIFEST_PATH: Path = PROCESSED_DATA_DIR / "build_manifest.json"

UOCAVA_QUARANTINE_THRESHOLD: float = 0.50
UOCAVA_QUARANTINE_REASON: str = "trans_tot_equals_mail_trans_tot_with_missing_retrn"

LIST_MAINTENANCE_METHODOLOGY_NOTE: str = (
    "Neutral list-maintenance interpretation required: per Huber, Meredith, Morse & Steele "
    "(2021, Science Advances, doi:10.1126/sciadv.abe4498; >=4% false-positive mover rate on "
    "non-responding confirmation-notice recipients and 2x racial disparity) and Stewart "
    "(2018/2019), confirmation-notice and removal counts reflect statutory list-maintenance "
    "processes and mail-delivery/response friction and must NEVER be interpreted as a "
    "standalone 'list cleanliness' score without confnotc_nochange, confnotc_update, "
    "regist_actv / regist_tot, and Policy Survey / ERIC context."
)

_EAVS_PKG_DIR: Path = Path(__file__).parent
UPSTREAM_ERRATA_PATH: Path = _EAVS_PKG_DIR / "assets" / "upstream_errata.csv"
CURATED_ASSET_REL_PATHS: tuple[str, ...] = (
    "eavs/assets/column_mappings/timeseries.yaml",
    "eavs/assets/ct_town_planning_region_fips.csv",
    "eavs/assets/eric_membership_timeline.csv",
    "eavs/assets/historical_geo_overrides.csv",
    "eavs/assets/timeseries_process_schema.yaml",
    "eavs/assets/upstream_errata.csv",
)
UPSTREAM_ERRATA_COLUMNS: tuple[str, ...] = (
    "erratum_id",
    "state_abbr",
    "years",
    "scope",
    "affected_columns",
    "severity",
    "pipeline_handling",
    "evidence_summary",
    "source_reference",
)
UPSTREAM_ERRATA_SCOPES: frozenset[str] = frozenset(
    {"statewide", "jurisdiction", "multi_jurisdiction"}
)
UPSTREAM_ERRATA_SEVERITIES: frozenset[str] = frozenset({"critical", "high", "moderate", "low"})
_ERRATA_STATE_RE = re.compile(r"^[A-Z]{2}$")
_ERRATA_YEAR_RE = re.compile(r"^\d{4}$")


def load_upstream_errata(path: Path | None = None) -> pd.DataFrame:
    """Load and strictly validate the curated upstream EAC EAVS errata registry CSV."""
    target = UPSTREAM_ERRATA_PATH if path is None else Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Upstream errata CSV not found: {target}")

    df = pd.read_csv(target, dtype=str, keep_default_na=True)
    missing = [col for col in UPSTREAM_ERRATA_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"upstream_errata CSV missing column(s): {missing}")
    extra = [col for col in df.columns if col not in UPSTREAM_ERRATA_COLUMNS]
    if extra:
        raise ValueError(f"upstream_errata CSV has unexpected column(s): {extra}")
    if df.empty:
        raise ValueError(f"upstream_errata CSV is empty: {target}")

    out = df.loc[:, list(UPSTREAM_ERRATA_COLUMNS)].copy()
    for col in UPSTREAM_ERRATA_COLUMNS:
        out[col] = out[col].astype("string").str.strip()
        if out[col].isna().any() or (out[col] == "").any():
            raise ValueError(f"upstream_errata column '{col}' contains empty or null values.")

    out["state_abbr"] = out["state_abbr"].str.upper()
    out["scope"] = out["scope"].str.lower()
    out["severity"] = out["severity"].str.lower()

    dup_ids = sorted(out.loc[out["erratum_id"].duplicated(), "erratum_id"].unique().tolist())
    if dup_ids:
        raise ValueError(f"upstream_errata contains duplicate erratum_id(s): {dup_ids}")

    bad_states = sorted(
        {v for v in out["state_abbr"].tolist() if not _ERRATA_STATE_RE.match(str(v))}
    )
    if bad_states:
        raise ValueError(f"upstream_errata contains invalid state_abbr value(s): {bad_states}")

    for err_id, raw_years in zip(out["erratum_id"].tolist(), out["years"].tolist(), strict=True):
        tokens = [t.strip() for t in str(raw_years).split(";")]
        if not tokens or any(not _ERRATA_YEAR_RE.match(t) for t in tokens):
            raise ValueError(f"upstream_errata '{err_id}' has malformed years value: {raw_years!r}")
        parsed = [int(t) for t in tokens]
        if any(y < 2004 or y > 2030 for y in parsed) or parsed != sorted(set(parsed)):
            raise ValueError(
                f"upstream_errata '{err_id}' years must be sorted unique years in 2004-2030: "
                f"{raw_years!r}"
            )

    bad_scopes = sorted(set(out["scope"].tolist()) - UPSTREAM_ERRATA_SCOPES)
    if bad_scopes:
        raise ValueError(f"upstream_errata contains invalid scope value(s): {bad_scopes}")

    for err_id, raw_cols in zip(
        out["erratum_id"].tolist(), out["affected_columns"].tolist(), strict=True
    ):
        col_tokens = [t.strip() for t in str(raw_cols).split(";")]
        if not col_tokens or any(not t for t in col_tokens):
            raise ValueError(
                f"upstream_errata '{err_id}' has empty token in affected_columns: {raw_cols!r}"
            )

    bad_sev = sorted(set(out["severity"].tolist()) - UPSTREAM_ERRATA_SEVERITIES)
    if bad_sev:
        raise ValueError(f"upstream_errata contains invalid severity value(s): {bad_sev}")

    return out


_FIPS_SHIFT_ERRATA_SCOPES: frozenset[str] = UPSTREAM_ERRATA_SCOPES - {"jurisdiction"}


def extract_fips_shift_errata(
    errata_df: pd.DataFrame | None = None,
) -> dict[tuple[str, int], list[str]]:
    """Map `(State_Abbr, Year)` to sorted multi-jurisdiction/statewide `FIPSCode` erratum IDs.

    Uses the fail-closed scope allowlist ``UPSTREAM_ERRATA_SCOPES - {"jurisdiction"}``
    (``{"statewide", "multi_jurisdiction"}``) so single-jurisdiction or unknown scopes never
    suppress or flag entire state-years.
    """
    df = load_upstream_errata() if errata_df is None else errata_df
    if df.empty:
        return {}
    mapping: dict[tuple[str, int], set[str]] = {}
    for row in df.itertuples(index=False):
        scope_raw = getattr(row, "scope", None)
        scope = "" if scope_raw is None or pd.isna(scope_raw) else str(scope_raw).strip().lower()
        if scope not in _FIPS_SHIFT_ERRATA_SCOPES:
            continue
        cols_raw = getattr(row, "affected_columns", None)
        if cols_raw is None or pd.isna(cols_raw):
            continue
        affected = {c.strip() for c in str(cols_raw).split(";") if c.strip()}
        if "FIPSCode" not in affected:
            continue
        state_raw = getattr(row, "state_abbr", None)
        id_raw = getattr(row, "erratum_id", None)
        years_raw = getattr(row, "years", None)
        if (
            state_raw is None
            or pd.isna(state_raw)
            or id_raw is None
            or pd.isna(id_raw)
            or years_raw is None
            or pd.isna(years_raw)
        ):
            continue
        state = str(state_raw).strip().upper()
        erratum_id = str(id_raw).strip()
        if not state or not erratum_id:
            continue
        for yr_tok in str(years_raw).split(";"):
            yr_str = yr_tok.strip()
            if yr_str.isdigit():
                mapping.setdefault((state, int(yr_str)), set()).add(erratum_id)
    return {k: sorted(v) for k, v in sorted(mapping.items())}


def _resolve_package_version(dist_name: str = "eavs") -> str:
    """Return the installed package version string, or 'unknown' when uninstalled."""
    try:
        return _dist_version(dist_name)
    except PackageNotFoundError:
        return "unknown"


def _collect_curated_assets() -> dict[str, dict[str, object]]:
    """Hash all 6 packaged curated rule/schema assets relative to the installed `eavs` package."""
    assets: dict[str, dict[str, object]] = {}
    for rel_path in sorted(CURATED_ASSET_REL_PATHS):
        asset_path = _EAVS_PKG_DIR / rel_path.removeprefix("eavs/")
        if not asset_path.is_file():
            raise FileNotFoundError(f"Packaged curated asset not found: {asset_path}")
        assets[rel_path] = {
            "bytes": int(asset_path.stat().st_size),
            "sha256": file_sha256(asset_path),
        }
    return assets


def _resolve_git_status(repo_root: Path) -> tuple[str | None, bool | None, bool | None]:
    """Resolve `(git_sha, git_dirty, git_has_untracked)` when `repo_root` is a Git checkout."""
    root = Path(repo_root)
    if not (root / ".git").exists():
        return None, None, None
    try:
        sha_res = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        sha = sha_res.stdout.strip()
        if not sha:
            return None, None, None
    except (OSError, subprocess.SubprocessError):
        return None, None, None

    try:
        tracked_res = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        tracked_stdout = tracked_res.stdout
        dirty: bool | None = bool(tracked_stdout.strip())
    except (OSError, subprocess.SubprocessError):
        return sha, None, None

    try:
        all_res = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=normal"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        has_untracked: bool | None = all_res.stdout != tracked_stdout
    except (OSError, subprocess.SubprocessError):
        has_untracked = None

    return sha, dirty, has_untracked


_CORE_RAW_SUBDIRS: frozenset[str] = frozenset({"timeseries", "census_cvap", "policy_survey"})
_CORE_EXTERNAL_FILES: frozenset[str] = frozenset({"state_cvap_1yr.parquet"})


def _is_core_rel_path(rel: Path) -> bool:
    """Return True ONLY when `rel` (relative to `data_dir`) is a core pipeline artifact.

    Fail-closed allowlist: permits only ``cleaned/**``, ``processed/**``,
    ``raw/<_CORE_RAW_SUBDIRS>/**``, and ``external/state_cvap_1yr.parquet``. Any other path
    under ``raw/``, ``external/``, or ``enriched/`` is treated as connector-scoped and excluded
    when ``include_connectors=False``.
    """
    parts = rel.parts
    if not parts:
        return False
    top = parts[0]
    if top in {"cleaned", "processed"}:
        return True
    if top == "raw":
        return len(parts) >= 3 and parts[1] in _CORE_RAW_SUBDIRS
    if top == "external":
        return len(parts) == 2 and parts[1] in _CORE_EXTERNAL_FILES
    return False


def _default_fallback_root(out_path: Path, data_dir: Path | None) -> Path:
    """Choose a portable non-root fallback base directory for wheel / external data installs."""
    if data_dir is not None:
        resolved_data = Path(data_dir).resolve()
        parent = resolved_data.parent
        return parent if parent.parent != parent else resolved_data
    resolved_out = Path(out_path).resolve()
    grandparent = resolved_out.parent.parent
    return grandparent if grandparent.parent != grandparent else resolved_out.parent


def _portable_rel_path(
    path: Path,
    repo_root: Path,
    *,
    fallback_root: Path | None = None,
) -> str:
    resolved = Path(path).resolve()
    try:
        return resolved.relative_to(Path(repo_root).resolve()).as_posix()
    except ValueError:
        pass
    if fallback_root is not None:
        try:
            return resolved.relative_to(Path(fallback_root).resolve()).as_posix()
        except ValueError:
            pass
    return str(path)


def collect_manifest_files(
    data_dir: Path = DATA_DIR,
    *,
    exclude_paths: Sequence[Path] = (),
    include_connectors: bool = True,
) -> tuple[dict[str, Path], dict[str, Path]]:
    """Discover existing raw inputs and built data outputs under `data_dir`.

    Inputs include files under ``raw/`` and ``external/**/raw/``. Outputs include built files
    under ``cleaned/``, ``external/`` (excluding ``raw/`` subtrees), ``processed/`` (excluding
    ``build_manifest.json``), and ``enriched/``. Hidden files and ``*.tmp`` files are skipped.
    When ``include_connectors=False``, opt-in connector inputs and outputs are excluded so a
    core-only build never stamps its git SHA onto stale connector artifacts.
    """
    base = Path(data_dir).resolve()
    excluded = {Path(p).resolve() for p in exclude_paths}
    inputs: dict[str, Path] = {}
    outputs: dict[str, Path] = {}

    def _iter_files(subdir: Path) -> list[Path]:
        if not subdir.is_dir():
            return []
        found: list[Path] = []
        for p in sorted(subdir.rglob("*")):
            if not p.is_file():
                continue
            rel = p.relative_to(base)
            if any(part.startswith(".") for part in rel.parts) or p.name.endswith(".tmp"):
                continue
            if not include_connectors and not _is_core_rel_path(rel):
                continue
            if p.resolve() in excluded:
                continue
            found.append(p)
        return found

    for p in _iter_files(base / "raw"):
        inputs[p.relative_to(base).as_posix()] = p

    for subdir_name in ("cleaned", "external", "processed", "enriched"):
        for p in _iter_files(base / subdir_name):
            rel = p.relative_to(base)
            if subdir_name == "processed" and rel.as_posix() == "processed/build_manifest.json":
                continue
            if subdir_name == "external" and "raw" in rel.parts[1:-1]:
                inputs[rel.as_posix()] = p
            else:
                outputs[rel.as_posix()] = p

    return dict(sorted(inputs.items())), dict(sorted(outputs.items()))


def write_build_manifest(
    *,
    inputs: Mapping[str, Path],
    outputs: Mapping[str, Path],
    out_path: Path = DEFAULT_MANIFEST_PATH,
    repo_root: Path | None = None,
    data_dir: Path | None = None,
    generated_at: str | None = None,
    upstream_errata_path: Path | None = None,
    methodology_notes: Mapping[str, str] | None = None,
    executed_steps: Sequence[str] | None = None,
    with_connectors: bool | None = None,
) -> dict[str, object]:
    """Write deterministic atomic build_manifest.json with SHA-256, git status, and Parquet meta."""
    root = Path(repo_root).resolve() if repo_root is not None else PROJ_ROOT.resolve()
    target_path = Path(out_path)
    fallback_root = _default_fallback_root(target_path, data_dir)

    def _entry(name: str, raw_path: Path, *, include_shape: bool) -> dict[str, object]:
        path = Path(raw_path)
        if not path.is_file():
            raise FileNotFoundError(
                f"Manifest {'output' if include_shape else 'input'} '{name}' not found: {path}"
            )
        rec: dict[str, object] = {
            "name": name,
            "path": _portable_rel_path(path, root, fallback_root=fallback_root),
            "sha256": file_sha256(path),
            "size_bytes": path.stat().st_size,
        }
        if include_shape:
            meta = pq.read_metadata(path) if path.suffix.lower() == ".parquet" else None
            rec["row_count"] = int(meta.num_rows) if meta is not None else None
            rec["col_count"] = int(meta.num_columns) if meta is not None else None
        return rec

    errata_path = (
        UPSTREAM_ERRATA_PATH if upstream_errata_path is None else Path(upstream_errata_path)
    )
    errata_df = load_upstream_errata(errata_path)
    upstream_errata_summary: dict[str, object] = {
        "entry_count": int(len(errata_df)),
        "path": _portable_rel_path(errata_path, root, fallback_root=fallback_root),
        "sha256": file_sha256(errata_path),
        "states": sorted(errata_df["state_abbr"].astype(str).unique().tolist()),
    }

    git_sha_raw, git_dirty, git_has_untracked = _resolve_git_status(root)
    notes = (
        dict(methodology_notes)
        if methodology_notes is not None
        else {
            "list_maintenance": LIST_MAINTENANCE_METHODOLOGY_NOTE,
            "uocava_structural_quarantine": (
                f"State-years where >= {UOCAVA_QUARANTINE_THRESHOLD:.0%} of trans_tot > 0 "
                f"jurisdictions satisfy {UOCAVA_QUARANTINE_REASON} are quarantined "
                "(rates and *_clean totals nulled; *_raw totals retained)."
            ),
        }
    )

    manifest: dict[str, object] = {
        "curated_assets": _collect_curated_assets(),
        "generated_at_utc": (
            generated_at if generated_at is not None else datetime.now(UTC).isoformat()
        ),
        "git_dirty": git_dirty,
        "git_has_untracked": git_has_untracked,
        "git_sha": git_sha_raw if git_sha_raw is not None else "unknown",
        "inputs": [_entry(n, inputs[n], include_shape=False) for n in sorted(inputs)],
        "methodology_notes": notes,
        "outputs": [_entry(n, outputs[n], include_shape=True) for n in sorted(outputs)],
        "package_version": _resolve_package_version(),
        "schema_version": "1.0",
        "upstream_errata": upstream_errata_summary,
    }
    if executed_steps is not None:
        manifest["executed_steps"] = [str(step) for step in executed_steps]
    if with_connectors is not None:
        manifest["with_connectors"] = bool(with_connectors)

    write_text_atomic(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        target_path,
        encoding="utf-8",
    )
    return manifest


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Write deterministic build_manifest.json from existing EAVS data artifacts."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DATA_DIR,
        help=f"Root data directory to hash (default: {DATA_DIR}).",
    )
    parser.add_argument(
        "--out-path",
        type=Path,
        default=None,
        help=(
            "Output build_manifest.json path (default: <data-dir>/processed/build_manifest.json)."
        ),
    )
    parser.add_argument(
        "--core-only",
        action="store_true",
        help="Exclude opt-in connector inputs and outputs from the manifest.",
    )
    args = parser.parse_args(argv)
    out_path = (
        args.out_path
        if args.out_path is not None
        else Path(args.data_dir) / "processed" / "build_manifest.json"
    )
    include_connectors = not args.core_only
    inputs, outputs = collect_manifest_files(
        args.data_dir,
        exclude_paths=(out_path,),
        include_connectors=include_connectors,
    )
    write_build_manifest(
        inputs=inputs,
        outputs=outputs,
        out_path=out_path,
        data_dir=args.data_dir,
        with_connectors=include_connectors,
    )
    logger.success(
        f"Wrote build manifest: {out_path} ({len(inputs)} inputs, {len(outputs)} outputs)"
    )


if __name__ == "__main__":
    main()
