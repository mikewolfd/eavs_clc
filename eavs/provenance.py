"""Curated upstream EAC errata registry and deterministic build-manifest provenance."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
import json
from pathlib import Path
import re
import subprocess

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

UPSTREAM_ERRATA_PATH: Path = Path(__file__).parent / "assets" / "upstream_errata.csv"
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


def _resolve_git_status(repo_root: Path) -> tuple[str | None, bool | None]:
    """Resolve `(git_sha, git_dirty)` only when `repo_root` itself is a Git checkout/worktree."""
    root = Path(repo_root)
    if not (root / ".git").exists():
        return None, None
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
            return None, None
    except (OSError, subprocess.SubprocessError):
        return None, None

    try:
        status_res = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        dirty: bool | None = bool(status_res.stdout.strip())
    except (OSError, subprocess.SubprocessError):
        dirty = None

    return sha, dirty


def _portable_rel_path(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root).as_posix()
    except ValueError:
        return str(path)


def collect_manifest_files(
    data_dir: Path = DATA_DIR,
    *,
    exclude_paths: Sequence[Path] = (),
) -> tuple[dict[str, Path], dict[str, Path]]:
    """Discover all existing raw inputs and built data outputs under `data_dir`.

    Inputs include files under ``raw/`` and ``external/**/raw/``. Outputs include built files
    under ``cleaned/``, ``external/`` (excluding ``raw/`` subtrees), ``processed/`` (excluding
    ``build_manifest.json``), and ``enriched/``. Hidden files and ``*.tmp`` files are skipped.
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
            if subdir_name == "external" and "raw" in rel.parts[1:]:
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
    generated_at: str | None = None,
    upstream_errata_path: Path | None = None,
    methodology_notes: Mapping[str, str] | None = None,
) -> dict[str, object]:
    """Write deterministic atomic build_manifest.json with SHA-256, git status, and Parquet meta."""
    root = Path(repo_root).resolve() if repo_root is not None else PROJ_ROOT.resolve()

    def _entry(name: str, raw_path: Path, *, include_shape: bool) -> dict[str, object]:
        path = Path(raw_path)
        if not path.is_file():
            raise FileNotFoundError(
                f"Manifest {'output' if include_shape else 'input'} '{name}' not found: {path}"
            )
        rec: dict[str, object] = {
            "name": name,
            "path": _portable_rel_path(path, root),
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
        "path": _portable_rel_path(errata_path, root),
        "sha256": file_sha256(errata_path),
        "states": sorted(errata_df["state_abbr"].astype(str).unique().tolist()),
    }

    git_sha_raw, git_dirty = _resolve_git_status(root)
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
        "generated_at_utc": (
            generated_at if generated_at is not None else datetime.now(UTC).isoformat()
        ),
        "git_dirty": git_dirty,
        "git_sha": git_sha_raw if git_sha_raw is not None else "unknown",
        "inputs": [_entry(n, inputs[n], include_shape=False) for n in sorted(inputs)],
        "methodology_notes": notes,
        "outputs": [_entry(n, outputs[n], include_shape=True) for n in sorted(outputs)],
        "schema_version": "1.0",
        "upstream_errata": upstream_errata_summary,
    }
    write_text_atomic(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        Path(out_path),
        encoding="utf-8",
    )
    return manifest
