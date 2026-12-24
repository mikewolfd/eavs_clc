"""Curated upstream EAC errata registry and deterministic build-manifest provenance."""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version
import json
from pathlib import Path
import re
import subprocess
from typing import Literal, cast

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
A12E_NONVOTING_REMOVALS_NOTE: str = (
    "EAVS A12e (remov_novote) records NVRA Section 8(d) failure-to-vote removals following "
    "confirmation-notice non-response, NOT A12d (remov_convic, felony/criminal conviction). "
    "Never conflate A12e and A12d in list-maintenance or purge analyses."
)
CPS_HUR_ACHEN_RAKING_NOTE: str = (
    "CPS Voting and Registration Supplement turnout estimates require Hur & Achen (2013) VEP "
    "post-stratification raking to correct survey non-response and over-reporting bias; raw "
    "un-raked CPS turnout rates overstate participation."
)
ECOLOGICAL_FALLACY_KURIWAKI_MCCARTAN_NOTE: str = (
    "County-level racial and demographic correlations cannot substitute for individual-level "
    "racial disparities (Kuriwaki & McCartan 2026); ecological patterns must be anchored "
    "against self-reported race states (AL, FL, LA, NC, SC)."
)
MAIL_REJECTION_LOST_VOTES_MEREDITH_NOTE: str = (
    "EAVS mail ballot rejection totals (mail_rej_tot) strictly understate total lost votes "
    "because they exclude unreturned, undelivered, and uncured ballots (Meredith et al. 2024)."
)
CONGRESSIONAL_MANSKI_BOUNDS_NOTE: str = (
    "County-to-Congressional-District rollups with exact_share < 0.50 report sharp "
    "no-assumption Manski [lower, upper] bounds instead of naive proportional point estimates."
)
FINANCE_COA_HARMONIZATION_NOTE: str = (
    "County election finance harmonization strictly separates election_only audited actuals "
    "from bundled clerk or general-admin proxies; Census ALFIN Code 89 "
    "(alfin_code89_general_gov_usd) is macro fiscal capacity context only and NEVER election-only "
    "spend (zero imputed county dollars), and vendor annual cash disbursements "
    "(vendor_contract_usd) are strictly segregated from contract ceiling awards "
    "(vendor_ceiling_award_usd) with multi-borough NYC (3651000) excluded from single-county rows."
)
PRECINCT_SPINE_BITEMPORAL_DAS_NOTE: str = (
    "precinct_id_canonical is strictly bitemporal (always joined with election_year), "
    "non-geographic administrative vote buckets (absentee/early/central) are quarantined from "
    "geographic precincts, and das_small_area_risk_flag marks 2020 Census TopDown DAS small-area "
    "noise (VAP < 250); split-county CDs without direct block-to-CD weights mask county vote and "
    "VAP totals rather than misattributing them."
)
MAIL_LIFECYCLE_USPS_SPM_NOTE: str = (
    "Mart 2 mail lifecycle funnel metrics filter strictly to general-election domestic mail "
    "channels (excluding UOCAVA and electronic returns) and attach W41-W44 USPS SPM delivery "
    "metrics plus postal/storm exposure tiers without conflating unreturned ballots with "
    "adjudicated rejections; predicted late rates remain NULL whenever the national late-risk "
    "LOSO KILL gate is tripped."
)
POLLING_WAIT_SCALE_SEPARATION_NOTE: str = (
    "Continuous live polling wait telemetry strictly excludes right-censored coded interval "
    "feeds (such as LA County 06037 code 61 = >1 hour) and never mixes off-cycle canary ticks "
    "into prior election years; verified consolidation and catchment-distance shocks remain "
    "published even when synthetic county MRP point estimates are suppressed by the CV KILL gate."
)
SENTINEL_CHURN_NEUTRAL_K11_NOTE: str = (
    "sentinel_churn_anomaly_z is a neutral statistical residual indicator under exact k >= 11 "
    "disclosure control and never a standalone purge label; racial removal-rate gaps are gated "
    "strictly to self-reported race states with unsuppressed cohorts unless BIRDiE passes its "
    "<= 1.5 pp blind validation gate."
)

ManifestTier = Literal["core", "tier_a", "tier_b", "tier_c"]
VALID_MANIFEST_TIERS: frozenset[str] = frozenset({"core", "tier_a", "tier_b", "tier_c"})

DEFAULT_METHODOLOGY_NOTES: dict[str, str] = {
    "list_maintenance": LIST_MAINTENANCE_METHODOLOGY_NOTE,
    "uocava_structural_quarantine": (
        f"State-years where >= {UOCAVA_QUARANTINE_THRESHOLD:.0%} of trans_tot > 0 "
        f"jurisdictions satisfy {UOCAVA_QUARANTINE_REASON} are quarantined "
        "(rates and *_clean totals nulled; *_raw totals retained)."
    ),
    "a12e_nonvoting_removals": A12E_NONVOTING_REMOVALS_NOTE,
    "cps_hur_achen_raking": CPS_HUR_ACHEN_RAKING_NOTE,
    "ecological_fallacy_kuriwaki_mccartan": ECOLOGICAL_FALLACY_KURIWAKI_MCCARTAN_NOTE,
    "mail_rejection_lost_votes_meredith": MAIL_REJECTION_LOST_VOTES_MEREDITH_NOTE,
    "congressional_manski_bounds": CONGRESSIONAL_MANSKI_BOUNDS_NOTE,
    "finance_coa_harmonization": FINANCE_COA_HARMONIZATION_NOTE,
    "precinct_spine_bitemporal_das": PRECINCT_SPINE_BITEMPORAL_DAS_NOTE,
    "mail_lifecycle_usps_spm": MAIL_LIFECYCLE_USPS_SPM_NOTE,
    "polling_wait_scale_separation": POLLING_WAIT_SCALE_SEPARATION_NOTE,
    "sentinel_churn_neutral_k11": SENTINEL_CHURN_NEUTRAL_K11_NOTE,
}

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
CONNECTOR_CURATED_ASSET_REL_PATHS: tuple[str, ...] = (
    "usda_ers/assets/column_mappings/ERSCT/2025.yaml",
    "usda_ers/assets/column_mappings/RUCC/2023.yaml",
    "usda_ers/assets/column_mappings/UIC/2024.yaml",
)
UPSTREAM_ERRATA_COLUMNS: tuple[str, ...] = (
    "erratum_id",
    "state_abbr",
    "years",
    "scope",
    "places",
    "affected_columns",
    "marks",
    "severity",
    "pipeline_handling",
    "evidence_summary",
    "source_reference",
)
# `places` lists the ten-digit codes of the offices that an error affects, in each of its years. An
# error with none, or with the scope statewide, affects its whole state. `marks` says what the
# tables made from the survey do about it. An error with none only explains other corrections.
UPSTREAM_ERRATA_MARKS: frozenset[str] = frozenset(
    {
        "error",  # the row says that it has a known error
        "registration",  # voter list numbers and rates are left out
        "mail",  # mail ballot rates are left out
        "pollworkers",  # rates with poll workers or polling places are left out
        "pollworker_minimum",  # poll workers are the legal minimum, not a count
        "turnout",  # turnout rates are left out
        "blanks_in_other",  # MIT's votes for other candidates include blank ballots
        "town_codes_shifted",  # towns have each other's numbers
    }
)
UPSTREAM_ERRATA_MAY_BE_EMPTY: frozenset[str] = frozenset({"places", "marks"})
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
        if col in UPSTREAM_ERRATA_MAY_BE_EMPTY:
            out[col] = out[col].fillna("")
        elif out[col].isna().any() or (out[col] == "").any():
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

    for err_id, scope, raw_places, raw_marks in zip(
        out["erratum_id"], out["scope"], out["places"], out["marks"], strict=True
    ):
        # A code that starts with 00 has lost its state, so it would match no place.
        if raw_places and not re.fullmatch(r"(?!00)\d{10}(;(?!00)\d{10})*", raw_places):
            raise ValueError(f"upstream_errata '{err_id}' has malformed places: {raw_places!r}")
        if scope == "jurisdiction" and not raw_places:
            raise ValueError(f"upstream_errata '{err_id}' has scope 'jurisdiction' but no places.")
        unknown = set(raw_marks.split(";")) - UPSTREAM_ERRATA_MARKS if raw_marks else set()
        if unknown:
            raise ValueError(f"upstream_errata '{err_id}' has unknown marks: {sorted(unknown)}")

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


def _resolve_curated_asset_path(rel_path: str) -> Path:
    """Resolve a packaged curated asset relative to its owning installed package."""
    if rel_path.startswith("eavs/"):
        return _EAVS_PKG_DIR / rel_path.removeprefix("eavs/")
    if rel_path.startswith("usda_ers/"):
        import usda_ers

        return Path(usda_ers.__file__).resolve().parent / rel_path.removeprefix("usda_ers/")
    raise ValueError(f"Unsupported curated asset package prefix: {rel_path!r}")


def _collect_curated_assets(*, include_connectors: bool = False) -> dict[str, dict[str, object]]:
    """Hash packaged curated rule/schema assets relative to their installed packages.

    Always hashes the 6 core `eavs/assets/*` files; when `include_connectors=True`, also hashes
    the 3 `usda_ers/assets/column_mappings/*/*.yaml` mapping files.
    """
    rel_paths = (
        (*CURATED_ASSET_REL_PATHS, *CONNECTOR_CURATED_ASSET_REL_PATHS)
        if include_connectors
        else CURATED_ASSET_REL_PATHS
    )
    assets: dict[str, dict[str, object]] = {}
    for rel_path in sorted(rel_paths):
        asset_path = _resolve_curated_asset_path(rel_path)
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


def _classify_rel_tier(rel: Path) -> ManifestTier:
    """Classify a `data_dir`-relative path into `core`, `tier_a`, `tier_b`, or `tier_c`.

    - ``core``: fail-closed allowlist in :func:`_is_core_rel_path`.
    - ``tier_b``: authenticated API companion trees containing ``companions_api`` in ``parts[:3]``.
    - ``tier_c``: local/manual/streaming companion trees containing ``companions_local`` in
      ``parts[:3]``.
    - ``tier_a``: all remaining zero-key connectors (existing ``usda_ers``, ``medsl``,
      ``verified_voting``, ``census_context``, ``companions/**``, etc.).
    """
    if _is_core_rel_path(rel):
        return "core"
    head = rel.parts[:3]
    if "companions_api" in head:
        return "tier_b"
    if "companions_local" in head:
        return "tier_c"
    return "tier_a"


def _normalize_manifest_tiers(
    manifest_tiers: Collection[str] | None,
    *,
    include_connectors: bool = True,
) -> frozenset[ManifestTier]:
    """Resolve and validate active manifest tier set with full legacy backward-compatibility."""
    if manifest_tiers is None:
        return frozenset({"core", "tier_a"}) if include_connectors else frozenset({"core"})
    if isinstance(manifest_tiers, (str, bytes)):
        raise ValueError(
            "manifest_tiers must be a collection of tier names, not a bare string: "
            f"{manifest_tiers!r}"
        )
    normalized = {str(t).strip().lower() for t in manifest_tiers}
    if not normalized:
        raise ValueError("manifest_tiers must not be empty.")
    invalid = sorted(normalized - VALID_MANIFEST_TIERS)
    if invalid:
        raise ValueError(
            f"Unsupported manifest tier(s): {invalid}. Allowed: {sorted(VALID_MANIFEST_TIERS)}."
        )
    return frozenset(cast(ManifestTier, t) for t in normalized)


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
    data_dir: Path | None = None,
) -> str:
    resolved = Path(path).resolve()
    if data_dir is not None:
        try:
            rel_data = resolved.relative_to(Path(data_dir).resolve()).as_posix()
            return f"data/{rel_data}" if rel_data and rel_data != "." else "data"
        except ValueError:
            pass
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
    manifest_tiers: Collection[str] | None = None,
) -> tuple[dict[str, Path], dict[str, Path]]:
    """Discover existing raw inputs and built data outputs under `data_dir`.

    Inputs include files under ``raw/`` and ``external/**/raw/``. Outputs include built files
    under ``cleaned/``, ``external/`` (excluding ``raw/`` subtrees), ``processed/`` (excluding
    ``build_manifest.json``), and ``enriched/``. Hidden files and ``*.tmp`` files are skipped.

    Tier scoping:
    - When ``manifest_tiers`` is ``None``, ``include_connectors=False`` selects ``{"core"}`` and
      ``include_connectors=True`` selects ``{"core", "tier_a"}`` (preserving exact parity with
      existing zero-key connectors while isolating ``companions_api/`` as ``tier_b`` and
      ``companions_local/`` as ``tier_c``).
    - When ``manifest_tiers`` is provided, only files whose :func:`_classify_rel_tier` belongs
      to ``manifest_tiers`` are included.
    """
    base = Path(data_dir).resolve()
    excluded = {Path(p).resolve() for p in exclude_paths}
    active_tiers = _normalize_manifest_tiers(manifest_tiers, include_connectors=include_connectors)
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
            if _classify_rel_tier(rel) not in active_tiers:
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
    manifest_tiers: Collection[str] | None = None,
    companion_tier_summary: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Write deterministic atomic build_manifest.json with SHA-256, git status, and Parquet meta."""
    root = Path(repo_root).resolve() if repo_root is not None else PROJ_ROOT.resolve()
    target_path = Path(out_path)
    resolved_data_dir: Path | None = Path(data_dir).resolve() if data_dir is not None else None
    if resolved_data_dir is None:
        resolved_out = target_path.resolve()
        if resolved_out.parent.name == "processed":
            resolved_data_dir = resolved_out.parent.parent
    fallback_root = _default_fallback_root(target_path, data_dir)

    def _entry(name: str, raw_path: Path, *, include_shape: bool) -> dict[str, object]:
        path = Path(raw_path)
        if not path.is_file():
            raise FileNotFoundError(
                f"Manifest {'output' if include_shape else 'input'} '{name}' not found: {path}"
            )
        rec: dict[str, object] = {
            "name": name,
            "path": _portable_rel_path(
                path, root, fallback_root=fallback_root, data_dir=resolved_data_dir
            ),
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
        else dict(DEFAULT_METHODOLOGY_NOTES)
    )

    normalized_tiers: list[str] | None = None
    if manifest_tiers is not None:
        normalized_tiers = sorted(_normalize_manifest_tiers(manifest_tiers))
    elif with_connectors is not None:
        normalized_tiers = sorted(
            _normalize_manifest_tiers(None, include_connectors=bool(with_connectors))
        )
    include_connector_assets = bool(normalized_tiers and "tier_a" in normalized_tiers)

    manifest: dict[str, object] = {
        "curated_assets": _collect_curated_assets(include_connectors=include_connector_assets),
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
    if normalized_tiers is not None:
        manifest["manifest_tiers"] = normalized_tiers
    if companion_tier_summary is not None:
        manifest["companion_tier_summary"] = dict(companion_tier_summary)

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
    parser.add_argument(
        "--tiers",
        nargs="+",
        choices=sorted(VALID_MANIFEST_TIERS),
        default=None,
        help=(
            "Explicit manifest tiers to include (subset of core, tier_a, tier_b, tier_c). "
            "Cannot be combined with --core-only."
        ),
    )
    args = parser.parse_args(argv)
    if args.core_only and args.tiers is not None:
        parser.error("--core-only cannot be combined with --tiers.")
    out_path = (
        args.out_path
        if args.out_path is not None
        else Path(args.data_dir) / "processed" / "build_manifest.json"
    )
    if args.tiers is not None:
        active_tiers = _normalize_manifest_tiers(args.tiers)
        include_connectors = any(t != "core" for t in active_tiers)
        inputs, outputs = collect_manifest_files(
            args.data_dir,
            exclude_paths=(out_path,),
            include_connectors=include_connectors,
            manifest_tiers=active_tiers,
        )
        write_build_manifest(
            inputs=inputs,
            outputs=outputs,
            out_path=out_path,
            data_dir=args.data_dir,
            with_connectors=include_connectors,
            manifest_tiers=active_tiers,
        )
    else:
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
