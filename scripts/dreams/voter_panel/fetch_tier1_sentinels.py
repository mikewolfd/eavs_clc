#!/usr/bin/env python3
"""Wave 2 Tier 1 ($0) Legal-Cleared Sentinel Voter-Churn Collector (Zero Raw Retention).

Enforces ``state_voter_file_legal_matrix.yaml`` strictly ($0 spend only, zero WAF bypasses,
zero raw PII retention, Utah MN2 protected-voter exclusion, W1-D6 BIRDiE self-reported-race
only kill gate, exact Attack A/B-proof joint hidden-transition k >= 11 suppression, and Step 4b
external-total sum-reconstruction protection):

1. **North Carolina (100/100 counties, $0 direct S3, self-reported race, never-ERIC):**
   - Stream-downloads official ``VR_Snapshot_20241105.zip`` (t0 = 2024-11-05) into an ephemeral
     ``chmod 700`` staging directory (verifying free disk >= 22 GiB before, during, and after),
     hashes ``ncid`` via keyed HMAC-SHA256 using ``private_voter_panel/panel_hmac.py`` and
     ``private_voter_panel/.pepper.env`` (NEVER echoing the pepper), joins against
     ``private_voter_panel/nc_voter_roll_panel.parquet`` (t1 = 2026-12-14, 8,952,275 voters across
     all 100 NC counties), computes complete 2-year longitudinal transitions plus age, party, and
     self-reported race breakdowns, and IMMEDIATELY zero-overwrites/shreds every temporary file
     inside a ``finally:`` block.
2. **Washoe County, NV (32031, $0 active-ERIC mail-panel churn):**
   - Computes 2026 Primary (2026-06-18) -> 2026 General (2026-11-13) longitudinal mail-voter
     retention/attrition transitions from ``private_voter_panel/nv_washoe_mail_panel.parquet``
     (345,995 unique voters) with ``overall`` and ``party_bucket`` breakdowns (strictly NO
     modeled/BIRDiE race; ballot-level reissues separated from pure cancellations and roll drops).
3. **Ohio (upstream CivicTechDC/voter-snapshots opt-in HF_TOKEN) + FL / DC / AR probes:**
   - Checks cleanly whether opt-in ``HF_TOKEN`` is set in environment or
     ``scratch/browser_harvest/.env`` (logging ``SKIP_OPT_IN_HF_TOKEN_UNSET`` honestly if absent;
     NEVER touching Ohio VOTERFTP WAF).
   - Probes FL, DC, and AR zero-WAF public URLs cleanly with an explicit User-Agent and records
     exact HTTP/form-gate status in ``w2_d6_sentinel_manifest.json`` (zero WAF bypass, $0 spend).
   - Explicitly records ``CO`` ($50 fee-gated), ``OK`` / ``DE`` (``DROP_LEGAL_RESTRICTED``), and
     ``UT`` (MN2 privacy-tier guardrail) compliance in the manifest.

Zero-differencing manifest guarantee:
``w2_d6_sentinel_manifest.json`` NEVER emits pre-suppression statewide transition totals, exact
pre-suppression voter counts, or exact excluded-protected counts that could be subtracted against
published counties to recover suppressed cells; it emits strictly ``published_unsuppressed_sums``
derived from the already-suppressed Parquet.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import time
from typing import Any
import zipfile

import duckdb
import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from companions.common import (  # noqa: E402
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (  # noqa: E402
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin.sentinel_churn_ingest import (  # noqa: E402
    DATASET_SPECS,
    FORBIDDEN_PROTECTED_TOKENS,
    MIN_UNSUPPRESSED_CELL_K,
    SENTINEL_VOTER_CHURN_K11_SCHEMA,
    assert_sentinel_k11_clean,
    read_sentinel_voter_churn_k11,
)
from eavs.io import apply_arrow_schema, write_text_atomic  # noqa: E402

USER_AGENT: str = "eavs-clc-research/0.3 (+https://github.com/civictechdc/eavs_clc)"
NC_T0_SNAPSHOT_URL: str = (
    "https://s3.amazonaws.com/dl.ncsbe.gov/data/Snapshots/VR_Snapshot_20241105.zip"
)
NC_T0_DATE: str = "2024-11-05"
NC_T1_DATE: str = "2026-12-14"
WASHOE_T0_DATE: str = "2026-06-18"
WASHOE_T1_DATE: str = "2026-11-13"

DEFAULT_LEGAL_MATRIX_PATH: Path = Path(__file__).resolve().parent / (
    "state_voter_file_legal_matrix.yaml"
)
MIN_FREE_DISK_GIB: float = 22.0

NC_CANONICAL_TRANSITIONS: tuple[tuple[str, str], ...] = (
    ("t0_panel", "active_to_active"),
    ("t0_panel", "active_to_inactive"),
    ("t0_panel", "active_to_removed"),
    ("t0_panel", "active_to_dropped_from_file"),
    ("t0_panel", "inactive_to_active"),
    ("t0_panel", "inactive_to_inactive"),
    ("t0_panel", "inactive_to_removed"),
    ("t0_panel", "inactive_to_dropped_from_file"),
    ("t1_entrants", "new_registrant"),
)

WASHOE_CANONICAL_TRANSITIONS: tuple[tuple[str, str], ...] = (
    ("t0_panel", "primary_active_to_general_retained"),
    ("t0_panel", "primary_active_to_general_undeliverable"),
    ("t0_panel", "primary_active_to_general_ballot_canceled"),
    ("t0_panel", "primary_active_to_dropped_from_file"),
    ("t0_panel", "primary_undeliverable_to_general_retained"),
    ("t0_panel", "primary_undeliverable_to_general_undeliverable"),
    ("t0_panel", "primary_undeliverable_to_dropped_from_file"),
    ("t1_entrants", "new_registrant"),
)


def resolve_default_private_panel_dir() -> Path:
    """Resolve private voter-panel directory from ``EAVS_PRIVATE_PANEL_DIR`` or repo-relative."""
    env_val = os.environ.get("EAVS_PRIVATE_PANEL_DIR", "").strip()
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (REPO_ROOT.parent / "corpora" / "private_voter_panel").resolve()


def resolve_default_output_dir() -> Path:
    """Resolve Wave 2 D6 output directory from ``EAVS_W2_D6_DIR`` or repo-relative."""
    env_val = os.environ.get("EAVS_W2_D6_DIR", "").strip()
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (
        REPO_ROOT.parent / "corpora" / "eavs_big_harvests" / "w6_dreams" / "d6_voter_panel"
    ).resolve()


# ---------------------------------------------------------------------------
# Helpers: Disk Headroom, Zero-Overwrite Shredding, Legal Matrix, Dynamic Imports
# ---------------------------------------------------------------------------


def assert_disk_headroom(path: Path, *, min_free_gib: float = MIN_FREE_DISK_GIB) -> float:
    """Fail closed if free disk space drops below ``min_free_gib``."""
    probe = Path(path).resolve()
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    free_gib = shutil.disk_usage(probe).free / (1024**3)
    if free_gib < min_free_gib:
        raise RuntimeError(
            f"Disk headroom floor breached at {probe}: {free_gib:.2f} GiB < {min_free_gib:.2f} GiB."
        )
    return free_gib


def secure_shred_file(path: Path, *, chunk_bytes: int = 8 * 1024 * 1024) -> None:
    """Overwrite file bytes with zeros, fsync, and unlink immediately."""
    target = Path(path)
    if not target.exists():
        return
    try:
        size = target.stat().st_size
        if size > 0 and target.is_file():
            zeros = b"\x00" * min(size, chunk_bytes)
            with target.open("r+b") as fh:
                remaining = size
                while remaining > 0:
                    step = min(remaining, len(zeros))
                    fh.write(zeros if step == len(zeros) else b"\x00" * step)
                    remaining -= step
                fh.flush()
                os.fsync(fh.fileno())
    finally:
        target.unlink(missing_ok=True)


def secure_shred_dir(directory: Path) -> None:
    """Zero-overwrite every file inside ``directory`` and remove the directory tree."""
    root = Path(directory)
    if not root.exists():
        return
    for item in sorted(root.rglob("*"), reverse=True):
        if item.is_symlink():
            item.unlink(missing_ok=True)
        elif item.is_file():
            secure_shred_file(item)
        elif item.is_dir():
            item.rmdir()
    if root.exists():
        root.rmdir()


def _parse_yaml_scalar(raw: str) -> Any:
    val = raw.strip()
    if not val or val.lower() in {"null", "~", "none"}:
        return None
    if val.lower() == "true":
        return True
    if val.lower() == "false":
        return False
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    if re.fullmatch(r"-?\d+", val):
        return int(val)
    return val


def load_legal_matrix(matrix_path: Path = DEFAULT_LEGAL_MATRIX_PATH) -> dict[str, dict[str, Any]]:
    """Load the 50-state + DC jurisdiction records from ``state_voter_file_legal_matrix.yaml``.

    Uses PyYAML when installed, falling back to a strict stdlib parser so the collector runs
    equally cleanly inside ``scripts/dreams/.venv`` (which omits PyYAML) and root ``.venv``.
    """
    text = Path(matrix_path).read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore[import-untyped]

        loaded = yaml.safe_load(text)
        juris = loaded.get("jurisdictions", {})
        if isinstance(juris, dict) and juris:
            return {str(k).upper(): dict(v) for k, v in juris.items()}
    except ImportError:
        pass

    jurisdictions: dict[str, dict[str, Any]] = {}
    in_juris = False
    cur_state: str | None = None
    for raw_line in text.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        stripped = raw_line.strip()
        if indent == 0:
            in_juris = stripped == "jurisdictions:"
            cur_state = None
            continue
        if not in_juris:
            continue
        if indent == 2 and stripped.endswith(":"):
            code = stripped[:-1].strip().strip('"').strip("'").upper()
            if re.fullmatch(r"[A-Z]{2}", code):
                cur_state = code
                jurisdictions[cur_state] = {}
            else:
                cur_state = None
            continue
        if cur_state is not None and indent == 4 and ":" in stripped:
            key, val = stripped.split(":", 1)
            k = key.strip()
            v_str = val.strip()
            if v_str and v_str not in {">", ">-", "|", "|-"}:
                jurisdictions[cur_state][k] = _parse_yaml_scalar(v_str)
    if not jurisdictions:
        raise ValueError(f"Failed to parse jurisdictions from legal matrix: {matrix_path}")
    return jurisdictions


def _load_partner_suppression_fn() -> Any:
    """Load audited ``compute_leak_proof_suppression`` from Partner Kit without modifying it."""
    kit_path = REPO_ROOT / "kits" / "voter_panel_partner_kit" / "export_partner_churn.py"
    spec = importlib.util.spec_from_file_location("_partner_kit_suppressor", kit_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load partner kit module from {kit_path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod.compute_leak_proof_suppression


def _load_panel_hmac_module(private_panel_dir: Path) -> Any:
    """Dynamically load local-only ``private_voter_panel/panel_hmac.py``."""
    hmac_path = Path(private_panel_dir) / "panel_hmac.py"
    if not hmac_path.is_file():
        raise FileNotFoundError(f"Missing local panel_hmac.py at {hmac_path}")
    spec = importlib.util.spec_from_file_location("_private_panel_hmac", hmac_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load panel_hmac module from {hmac_path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _check_opt_in_hf_token() -> tuple[str | None, str]:
    """Check opt-in ``HF_TOKEN`` strictly in env or ``scratch/browser_harvest/.env``.

    Never returns or logs the token outside caller memory; returns ``(token_or_none, source)``.
    """
    env_val = os.environ.get("HF_TOKEN", "").strip()
    if env_val:
        return env_val, "env:HF_TOKEN"

    candidates: list[Path] = [REPO_ROOT / "scratch" / "browser_harvest" / ".env"]
    custom_env = os.environ.get("EAVS_HARVEST_ENV_FILE", "").strip()
    if custom_env:
        candidates.append(Path(custom_env).expanduser().resolve())
    for env_path in candidates:
        if not env_path.is_file():
            continue
        for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            s = line.strip()
            if s.startswith("HF_TOKEN="):
                val = s.split("=", 1)[1].strip().strip('"').strip("'")
                if val:
                    return val, f"dotenv:{env_path.name}"
    return None, "unset"


def _probe_oh_and_tier1_endpoints(
    legal_matrix: Mapping[str, Mapping[str, Any]],
    *,
    skip_network_probes: bool = False,
) -> dict[str, dict[str, Any]]:
    """Audit OH opt-in HF_TOKEN + FL/DC/AR zero-WAF public endpoints + CO/OK/DE/UT gates."""
    records: dict[str, dict[str, Any]] = {}

    for dropped in ("OK", "DE"):
        info = legal_matrix[dropped]
        records[dropped] = {
            "legal_matrix_status": info["status"],
            "acquisition_status": "EXCLUDED_DROP_LEGAL_RESTRICTED",
            "eric_status": info["eric_status"],
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
            "reason": "Statutorily restricted (Partner Kit only; never directly acquired).",
        }

    co_info = legal_matrix["CO"]
    records["CO"] = {
        "legal_matrix_status": co_info["status"],
        "acquisition_status": "SKIP_FEE_APPROVAL_REQUIRED_USD_50",
        "eric_status": co_info["eric_status"],
        "fee_usd_min": co_info["fee_usd_min"],
        "fee_usd_spent": 0,
        "waf_bypass_attempted": False,
        "reason": (
            "Tier 1 cleared but requires explicit owner approval for $50 fee ($0 spend only)."
        ),
    }

    ut_info = legal_matrix["UT"]
    records["UT"] = {
        "legal_matrix_status": ut_info["status"],
        "acquisition_status": "EXCLUDED_FEE_AND_MN2_GUARDRAIL",
        "eric_status": ut_info["eric_status"],
        "fee_usd_min": ut_info["fee_usd_min"],
        "fee_usd_spent": 0,
        "waf_bypass_attempted": False,
        "mn2_protected_voter_exclusion_active": True,
        "reason": (
            "Deferred high-cost + internet-posting ban; MN2 guardrail strictly excludes "
            "voters_removed_at_risk / private / withheld from all public outputs."
        ),
    }

    oh_info = legal_matrix["OH"]
    hf_token, hf_src = _check_opt_in_hf_token()
    if hf_token is None:
        records["OH"] = {
            "legal_matrix_status": oh_info["status"],
            "acquisition_channel": oh_info["acquisition_channel"],
            "acquisition_status": "SKIP_OPT_IN_HF_TOKEN_UNSET",
            "eric_status": oh_info["eric_status"],
            "hf_token_source": "unset",
            "upstream_dataset": "CivicTechDC/voter-snapshots",
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
            "reason": (
                "Opt-in HF_TOKEN not set in env or scratch/browser_harvest/.env; "
                "never bypassing Ohio VOTERFTP HTTP 403 WAF."
            ),
        }
    elif skip_network_probes:
        records["OH"] = {
            "legal_matrix_status": oh_info["status"],
            "acquisition_channel": oh_info["acquisition_channel"],
            "acquisition_status": "SKIP_OFFLINE_PROBE",
            "eric_status": oh_info["eric_status"],
            "hf_token_source": hf_src,
            "upstream_dataset": "CivicTechDC/voter-snapshots",
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
        }
    else:
        oh_probe: dict[str, Any] = {
            "legal_matrix_status": oh_info["status"],
            "acquisition_channel": oh_info["acquisition_channel"],
            "eric_status": oh_info["eric_status"],
            "hf_token_source": hf_src,
            "upstream_dataset": "CivicTechDC/voter-snapshots",
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
        }
        try:
            with httpx.Client(
                headers={"User-Agent": USER_AGENT, "Authorization": f"Bearer {hf_token}"},
                follow_redirects=True,
                timeout=20.0,
            ) as client:
                resp = client.get("https://huggingface.co/api/datasets/CivicTechDC/voter-snapshots")
                oh_probe["http_status"] = int(resp.status_code)
                if resp.status_code == 200:
                    payload = resp.json()
                    siblings = payload.get("siblings", []) if isinstance(payload, dict) else []
                    oh_probe["upstream_file_count"] = len(siblings)
                    oh_probe["acquisition_status"] = "UPSTREAM_HF_ACCESSIBLE_METADATA_ONLY"
                else:
                    oh_probe["acquisition_status"] = f"UPSTREAM_HF_HTTP_{resp.status_code}"
        except Exception as exc:
            oh_probe["acquisition_status"] = "UPSTREAM_HF_PROBE_ERROR"
            oh_probe["error"] = f"{type(exc).__name__}: {exc}"
        records["OH"] = oh_probe

    for st in ("FL", "DC", "AR"):
        info = legal_matrix[st]
        if info["status"] != "TIER_1_CLEARED" or int(info.get("fee_usd_min", 0)) > 0:
            raise RuntimeError(f"Legal gate failure for {st}: unexpected status/fee {info}")
        url = str(info["official_source_url"])
        rec: dict[str, Any] = {
            "legal_matrix_status": info["status"],
            "acquisition_channel": info["acquisition_channel"],
            "eric_status": info["eric_status"],
            "self_reported_race": bool(info["self_reported_race"]),
            "derived_data_license": info["derived_data_license"],
            "official_source_url": url,
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
        }
        if skip_network_probes:
            rec["acquisition_status"] = "SKIP_OFFLINE_PROBE"
        else:
            try:
                with httpx.Client(
                    headers={"User-Agent": USER_AGENT},
                    follow_redirects=True,
                    timeout=20.0,
                ) as client:
                    with client.stream("GET", url) as resp:
                        ctype = resp.headers.get("content-type", "")
                        rec["http_status"] = int(resp.status_code)
                        rec["final_url"] = str(resp.url)
                        rec["content_type"] = ctype
                        if resp.status_code == 200:
                            low_ct = ctype.lower()
                            if "pdf" in low_ct or "html" in low_ct:
                                rec["acquisition_status"] = (
                                    "FORM_GATED_ZERO_COST_PUBLIC_REQUEST_REQUIRED"
                                )
                            else:
                                rec["acquisition_status"] = "DIRECT_ENDPOINT_REACHABLE_UNPARSED"
                        elif resp.status_code in {401, 403, 429}:
                            rec["acquisition_status"] = (
                                f"HTTP_{resp.status_code}_WAF_OR_ACCESS_BLOCKED_NO_BYPASS"
                            )
                        else:
                            rec["acquisition_status"] = f"HTTP_{resp.status_code}_NON_200"
            except Exception as exc:
                rec["acquisition_status"] = "ENDPOINT_PROBE_ERROR"
                rec["error"] = f"{type(exc).__name__}: {exc}"
        records[st] = rec

    return records


# ---------------------------------------------------------------------------
# Normalization Helpers (Matching Audited Partner Kit Controlled Vocabularies)
# ---------------------------------------------------------------------------


def normalize_nc_party(raw: str) -> str:
    s = raw.strip().upper()
    if s in {"DEM", "D", "DEMOCRAT", "DEMOCRATIC"}:
        return "DEM"
    if s in {"REP", "R", "REPUBLICAN"}:
        return "REP"
    if s in {"UNA", "U", "UNAFFILIATED", "IND", "NPA"}:
        return "UNA"
    if not s:
        return "UNK"
    return "OTH"


def normalize_nc_race(race_code: str, ethnic_code: str) -> str:
    eth = ethnic_code.strip().upper()
    rc = race_code.strip().upper()
    if eth in {"HL", "H", "HISPANIC", "HISPANIC OR LATINO"}:
        return "HISPANIC"
    if rc == "W":
        return "WHITE"
    if rc == "B":
        return "BLACK"
    if rc in {"A", "P"}:
        return "ASIAN_PI"
    if rc == "I":
        return "AIAN"
    if rc == "M":
        return "MULTIRACIAL"
    if rc in {"", "U", "UNDESIGNATED"}:
        return "UNKNOWN"
    return "OTHER"


def _parse_int_or_none(raw: str) -> int | None:
    s = raw.strip()
    if not s:
        return None
    try:
        return int(float(s))
    except ValueError:
        return None


def _contains_protected_token(text: str) -> bool:
    low = text.strip().lower()
    if not low:
        return False
    return any(tok in low for tok in FORBIDDEN_PROTECTED_TOKENS)


def _download_to_file_checked(
    url: str,
    dest: Path,
    *,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> tuple[str, int]:
    """Stream-download URL to a ``chmod 600`` staging file while enforcing free disk headroom."""
    assert_disk_headroom(dest.parent, min_free_gib=min_free_gib)
    h = hashlib.sha256()
    n_bytes = 0
    with httpx.Client(headers={"User-Agent": USER_AGENT}, follow_redirects=True) as client:
        with client.stream("GET", url, timeout=600.0) as resp:
            resp.raise_for_status()
            with dest.open("wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=1_048_576):
                    fh.write(chunk)
                    h.update(chunk)
                    n_bytes += len(chunk)
    os.chmod(dest, 0o600)
    assert_disk_headroom(dest.parent, min_free_gib=min_free_gib)
    return h.hexdigest(), n_bytes


# ---------------------------------------------------------------------------
# Step 4b External-Total Differencing Protection (No Masked-Total Sum Oracle)
# ---------------------------------------------------------------------------


def apply_step4b_external_total_protection(
    plan: Any,
    t1_counts: Mapping[tuple[str, str, str], int],
    td_counts: Mapping[str, Mapping[tuple[str, str, str, str], int]],
    *,
    min_k: int = MIN_UNSUPPRESSED_CELL_K,
) -> Any:
    """Enforce Step 4b protection on every county where ``county_t0_total`` is masked (NULL).

    Whenever ``county in plan.suppressed_county_t0_totals`` (e.g., because a non-public protected
    cohort satisfies ``1 <= n_prot_nonpublic < min_k``, ``county_t0_total < min_k``, or Step 4
    joint slack could not keep ``county_t0_total`` published), guarantees that summing the
    remaining unsuppressed ``overall`` or 2D ``t0_panel`` transitions CANNOT reconstruct
    ``county_t0_total`` or tightly bound any hidden transition below ``min_k``:
    - Suppresses ``overall`` ``t0_panel`` transitions until EITHER every positive ``t0_panel``
      transition is suppressed OR ``|H| >= 2`` AND ``R_H - sum(LB(tk)) >= min_k``.
    - Propagates every hidden ``overall`` transition to ALL positive cells in every 2D table.
    - Normalizes every suppressed role label strictly to ``"suppressed"`` (zero primary vs.
      complementary distinction).
    """
    td_by_slice: dict[str, dict[tuple[str, str, str], list[tuple[str, str, str, str]]]] = {
        dim_name: defaultdict(list) for dim_name in td_counts
    }
    for dim_name, counts in td_counts.items():
        for key, cnt in counts.items():
            if cnt > 0:
                county, cohort, _dim_val, trans = key
                td_by_slice[dim_name][(county, cohort, trans)].append(key)

    def _transition_lb(tk: tuple[str, str, str]) -> int:
        return max([1] + [len(td_by_slice[d].get(tk, ())) for d in td_by_slice])

    for county in sorted(plan.suppressed_county_t0_totals):
        pos_keys = sorted(
            (
                k
                for k, cnt in t1_counts.items()
                if k[0] == county and k[1] == "t0_panel" and cnt > 0
            ),
            key=lambda k: (t1_counts[k], k),
        )
        if not pos_keys:
            continue

        while True:
            hidden = [k for k in pos_keys if k in plan.t1_roles]
            if len(hidden) >= len(pos_keys):
                break
            r_h = sum(t1_counts[k] for k in hidden)
            sum_lb = sum(_transition_lb(k) for k in hidden)
            if len(hidden) >= 2 and (r_h - sum_lb) >= min_k:
                break

            unsupp = [k for k in pos_keys if k not in plan.t1_roles]
            slack_gain = [k for k in unsupp if (t1_counts[k] - _transition_lb(k)) > 0]
            pick = slack_gain[0] if slack_gain else unsupp[0]
            plan.t1_roles[pick] = "suppressed"
            for dim_name, slice_map in td_by_slice.items():
                for sk in slice_map.get(pick, ()):
                    plan.td_roles[dim_name][sk] = "suppressed"

    # Normalize every suppression role to opaque "suppressed" (never leak primary vs secondary).
    for k in list(plan.t1_roles.keys()):
        plan.t1_roles[k] = "suppressed"
    for dim_name in plan.td_roles:
        for sk in list(plan.td_roles[dim_name].keys()):
            plan.td_roles[dim_name][sk] = "suppressed"

    return plan


# ---------------------------------------------------------------------------
# NC 100-County Longitudinal Churn (VR_Snapshot_20241105.zip vs nc_voter_roll_panel)
# ---------------------------------------------------------------------------


def build_nc_100county_counts(
    *,
    private_panel_dir: Path,
    nc_t0_url: str = NC_T0_SNAPSHOT_URL,
    local_t0_zip: Path | None = None,
    min_free_gib: float = MIN_FREE_DISK_GIB,
) -> tuple[
    dict[tuple[str, str, str], int],
    dict[str, dict[tuple[str, str, str, str], int]],
    dict[str, int],
    dict[str, int],
    dict[str, Any],
]:
    """Stream NC t0 snapshot in ephemeral chmod 700 staging, HMAC-join to t1, and shred raw files.

    Separates public t0 exclusions (records already flagged ``confidential_ind='Y'`` or
    ``'#'``-masked in the public NC S3 ``VR_Snapshot_20241105.zip``) from non-public/newly-flagged
    protected voters (``nonpublic_protected_t0_counts``). Public t0 masked rows are excluded before
    defining the public ``t0_panel`` cohort; non-public protected counts trigger Step 4b
    external-total protection whenever ``1 <= n_prot_nonpublic < 11``.
    """
    t_start = time.monotonic()
    t1_parquet = Path(private_panel_dir) / "nc_voter_roll_panel.parquet"
    if not t1_parquet.is_file():
        raise FileNotFoundError(f"Missing private NC t1 panel: {t1_parquet}")

    panel_mod = _load_panel_hmac_module(private_panel_dir)
    pepper = panel_mod.load_pepper(env_file=Path(private_panel_dir) / ".pepper.env")
    hmac_fn = panel_mod.hmac_voter_id
    age_band_fn = panel_mod.age_to_5yr_band

    disk_before = assert_disk_headroom(Path("/private/tmp"), min_free_gib=min_free_gib)
    disk_min = disk_before
    shredded_files: list[str] = []

    stage_dir = Path(tempfile.mkdtemp(prefix="w2_d6_nc_stage_", dir="/private/tmp"))
    os.chmod(stage_dir, 0o700)

    t0_parquet_tmp = stage_dir / "nc_t0_hmac_ephemeral.parquet"
    t0_zip_tmp = stage_dir / "VR_Snapshot_20241105.zip"
    shred_zip = local_t0_zip is None

    try:
        if local_t0_zip is not None:
            zip_to_read = Path(local_t0_zip).resolve()
            h = hashlib.sha256()
            with zip_to_read.open("rb") as fh:
                while buf := fh.read(1_048_576):
                    h.update(buf)
            t0_zip_sha256 = h.hexdigest()
            t0_zip_bytes = zip_to_read.stat().st_size
        else:
            t0_zip_sha256, t0_zip_bytes = _download_to_file_checked(
                nc_t0_url, t0_zip_tmp, min_free_gib=min_free_gib
            )
            zip_to_read = t0_zip_tmp

        disk_min = min(disk_min, assert_disk_headroom(stage_dir, min_free_gib=min_free_gib))

        t0_schema = pa.schema(
            [
                ("voter_hmac", pa.string()),
                ("county_fips_2022", pa.string()),
                ("t0_status", pa.string()),
                ("age_band_5yr", pa.string()),
                ("party_bucket", pa.string()),
                ("self_reported_race", pa.string()),
                ("is_public_t0_masked", pa.bool_()),
                ("is_reason_protected", pa.bool_()),
            ]
        )

        total_rows_scanned = 0
        batch_size = 250_000
        buf: dict[str, list[Any]] = {f.name: [] for f in t0_schema}

        def _flush(writer: pq.ParquetWriter) -> None:
            if not buf["voter_hmac"]:
                return
            tbl = pa.Table.from_arrays(
                [pa.array(buf[f.name], type=f.type) for f in t0_schema],
                schema=t0_schema,
            )
            writer.write_table(tbl)
            for lst in buf.values():
                lst.clear()

        writer = pq.ParquetWriter(
            t0_parquet_tmp, t0_schema, compression="zstd", compression_level=1
        )
        try:
            with zipfile.ZipFile(zip_to_read, "r") as zf:
                txt_members = [n for n in zf.namelist() if n.lower().endswith(".txt")]
                if not txt_members:
                    raise ValueError(f"No .txt member found inside {zip_to_read.name}")
                member = txt_members[0]
                with zf.open(member, "r") as head_fh:
                    head = head_fh.read(4)
                enc = "utf-16" if head.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"

                with zf.open(member, "r") as raw_fh:
                    text_fh = io.TextIOWrapper(raw_fh, encoding=enc, errors="replace", newline="")
                    header_line = text_fh.readline()
                    headers = [h.strip().strip('"').lower() for h in header_line.split("\t")]
                    col_idx = {name: i for i, name in enumerate(headers)}

                    idx_cid = col_idx["county_id"]
                    idx_ncid = col_idx["ncid"]
                    idx_stat = col_idx["status_cd"]
                    idx_last = col_idx.get("last_name", -1)
                    idx_first = col_idx.get("first_name", -1)
                    idx_age = col_idx.get("age", col_idx.get("age_at_year_end", -1))
                    idx_byr = col_idx.get("birth_year", -1)
                    idx_party = col_idx.get("party_cd", -1)
                    idx_race = col_idx["race_code"]
                    idx_eth = col_idx["ethnic_code"]
                    idx_conf = col_idx.get("confidential_ind", -1)
                    idx_reason = col_idx.get(
                        "voter_status_reason_desc", col_idx.get("reason_cd", -1)
                    )

                    max_needed = max(
                        i
                        for i in (
                            idx_cid,
                            idx_ncid,
                            idx_stat,
                            idx_last,
                            idx_first,
                            idx_age,
                            idx_byr,
                            idx_party,
                            idx_race,
                            idx_eth,
                            idx_conf,
                            idx_reason,
                        )
                        if i >= 0
                    )

                    t0_ref_year = int(NC_T0_DATE[:4])
                    for line in text_fh:
                        total_rows_scanned += 1
                        parts = line.rstrip("\r\n").split("\t")
                        if len(parts) <= max_needed:
                            continue
                        stat = parts[idx_stat].strip().strip('"').upper()
                        if stat not in {"A", "I"}:
                            continue

                        cid_int = _parse_int_or_none(parts[idx_cid].strip().strip('"'))
                        if cid_int is None or not (1 <= cid_int <= 100):
                            continue
                        fips = f"37{2 * cid_int - 1:03d}"

                        ncid = parts[idx_ncid].strip().strip('"').upper()
                        if not ncid:
                            continue
                        vhmac = hmac_fn("NC", ncid, pepper=pepper)
                        if not vhmac:
                            continue

                        conf = parts[idx_conf].strip().strip('"').upper() if idx_conf >= 0 else ""
                        last_r = parts[idx_last].strip().strip('"') if idx_last >= 0 else ""
                        first_r = parts[idx_first].strip().strip('"') if idx_first >= 0 else ""
                        reason_r = parts[idx_reason].strip().strip('"') if idx_reason >= 0 else ""
                        is_pub_masked = (
                            conf in {"Y", "YES", "1", "TRUE", "T"}
                            or "#" in last_r
                            or "#" in first_r
                        )
                        is_reason_prot = _contains_protected_token(reason_r)

                        age_v = (
                            _parse_int_or_none(parts[idx_age].strip().strip('"'))
                            if idx_age >= 0
                            else None
                        )
                        if age_v is None and idx_byr >= 0:
                            byr_v = _parse_int_or_none(parts[idx_byr].strip().strip('"'))
                            if byr_v is not None and 1900 <= byr_v <= t0_ref_year:
                                age_v = t0_ref_year - byr_v
                        age_band = age_band_fn(age_v) or "UNKNOWN"

                        pty = (
                            normalize_nc_party(parts[idx_party].strip().strip('"'))
                            if idx_party >= 0
                            else "UNK"
                        )
                        rc = normalize_nc_race(
                            parts[idx_race].strip().strip('"'),
                            parts[idx_eth].strip().strip('"'),
                        )

                        buf["voter_hmac"].append(vhmac)
                        buf["county_fips_2022"].append(fips)
                        buf["t0_status"].append(stat)
                        buf["age_band_5yr"].append(age_band)
                        buf["party_bucket"].append(pty)
                        buf["self_reported_race"].append(rc)
                        buf["is_public_t0_masked"].append(bool(is_pub_masked))
                        buf["is_reason_protected"].append(bool(is_reason_prot))

                        if len(buf["voter_hmac"]) >= batch_size:
                            _flush(writer)
            _flush(writer)
        finally:
            writer.close()

        os.chmod(t0_parquet_tmp, 0o600)
        disk_min = min(disk_min, assert_disk_headroom(stage_dir, min_free_gib=min_free_gib))

        # Immediately shred the raw ZIP before running the DuckDB join!
        if shred_zip and t0_zip_tmp.exists():
            secure_shred_file(t0_zip_tmp)
            shredded_files.append(t0_zip_tmp.name)

        con = duckdb.connect(":memory:")
        try:
            t0_lit = str(t0_parquet_tmp).replace("'", "''")
            t1_lit = str(t1_parquet).replace("'", "''")

            # Deduplicate t0 by voter_hmac preferring A > I while propagating public-masked
            # and protected flags across duplicate rows of the same voter_hmac.
            con.execute(
                f"""
                CREATE TEMP TABLE norm_t0 AS
                SELECT
                    voter_hmac,
                    county_fips_2022,
                    t0_status,
                    age_band_5yr,
                    party_bucket,
                    self_reported_race,
                    BOOL_OR(is_public_t0_masked) OVER (PARTITION BY voter_hmac)
                        AS is_public_t0_masked,
                    BOOL_OR(is_reason_protected) OVER (PARTITION BY voter_hmac)
                        AS is_reason_protected
                FROM read_parquet('{t0_lit}')
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY voter_hmac
                    ORDER BY CASE t0_status WHEN 'A' THEN 0 ELSE 1 END, county_fips_2022
                ) = 1
                """
            )

            prot_conds = " OR ".join(
                f"CONTAINS(LOWER(COALESCE(status_reason, '')), '{tok}')"
                for tok in FORBIDDEN_PROTECTED_TOKENS
            )
            con.execute(
                f"""
                CREATE TEMP TABLE norm_t1 AS
                SELECT
                    voter_hmac,
                    LPAD(CAST(county_fips_2022 AS VARCHAR), 5, '0') AS county_fips_2022,
                    UPPER(TRIM(COALESCE(registration_status, ''))) AS t1_status,
                    COALESCE(NULLIF(TRIM(age_band_5yr), ''), 'UNKNOWN') AS age_band_5yr,
                    CASE UPPER(TRIM(COALESCE(party, '')))
                        WHEN 'DEM' THEN 'DEM'
                        WHEN 'REP' THEN 'REP'
                        WHEN 'UNA' THEN 'UNA'
                        WHEN '' THEN 'UNK'
                        ELSE 'OTH'
                    END AS party_bucket,
                    CASE
                        WHEN UPPER(TRIM(COALESCE(ethnicity, ''))) IN ('HL', 'H', 'HISPANIC')
                            THEN 'HISPANIC'
                        WHEN UPPER(TRIM(COALESCE(race, ''))) = 'W' THEN 'WHITE'
                        WHEN UPPER(TRIM(COALESCE(race, ''))) = 'B' THEN 'BLACK'
                        WHEN UPPER(TRIM(COALESCE(race, ''))) IN ('A', 'P') THEN 'ASIAN_PI'
                        WHEN UPPER(TRIM(COALESCE(race, ''))) = 'I' THEN 'AIAN'
                        WHEN UPPER(TRIM(COALESCE(race, ''))) = 'M' THEN 'MULTIRACIAL'
                        WHEN UPPER(TRIM(COALESCE(race, ''))) IN ('', 'U', 'UNDESIGNATED')
                            THEN 'UNKNOWN'
                        ELSE 'OTHER'
                    END AS self_reported_race,
                    ({prot_conds}) AS is_t1_protected
                FROM read_parquet('{t1_lit}')
                WHERE voter_hmac IS NOT NULL AND voter_hmac <> ''
                """
            )

            # Track non-public protected t0 voters strictly in memory (voters NOT already publicly
            # masked in public NC S3 t0, who became protected via non-public/t1/MN2 flags).
            # NEVER emit exact counts to manifest/receipts!
            nonpub_prot_rows = con.execute(
                """
                SELECT t0.county_fips_2022, COUNT(*)::BIGINT
                FROM norm_t0 t0
                LEFT JOIN norm_t1 t1 ON t0.voter_hmac = t1.voter_hmac
                WHERE NOT COALESCE(t0.is_public_t0_masked, FALSE)
                  AND (COALESCE(t0.is_reason_protected, FALSE)
                       OR COALESCE(t1.is_t1_protected, FALSE))
                GROUP BY 1
                """
            ).fetchall()
            nonpublic_protected_t0_counts: dict[str, int] = {
                str(c): int(n) for c, n in nonpub_prot_rows
            }

            con.execute(
                """
                CREATE TEMP TABLE nc_panel_transitions AS
                WITH joined AS (
                    SELECT
                        COALESCE(t0.county_fips_2022, t1.county_fips_2022) AS county_fips_2022,
                        CASE
                            WHEN t0.voter_hmac IS NOT NULL THEN 't0_panel'
                            ELSE 't1_entrants'
                        END AS cohort_group,
                        CASE
                            WHEN t0.t0_status = 'A' AND t1.t1_status = 'A'
                                THEN 'active_to_active'
                            WHEN t0.t0_status = 'A' AND t1.t1_status = 'I'
                                THEN 'active_to_inactive'
                            WHEN t0.t0_status = 'A' AND t1.t1_status IN ('R', 'D')
                                THEN 'active_to_removed'
                            WHEN t0.t0_status = 'A' AND t1.voter_hmac IS NULL
                                THEN 'active_to_dropped_from_file'
                            WHEN t0.t0_status = 'I' AND t1.t1_status = 'A'
                                THEN 'inactive_to_active'
                            WHEN t0.t0_status = 'I' AND t1.t1_status = 'I'
                                THEN 'inactive_to_inactive'
                            WHEN t0.t0_status = 'I' AND t1.t1_status IN ('R', 'D')
                                THEN 'inactive_to_removed'
                            WHEN t0.t0_status = 'I' AND t1.voter_hmac IS NULL
                                THEN 'inactive_to_dropped_from_file'
                            WHEN t0.voter_hmac IS NULL AND t1.t1_status IN ('A', 'I')
                                THEN 'new_registrant'
                            ELSE NULL
                        END AS status_transition,
                        COALESCE(t0.age_band_5yr, t1.age_band_5yr, 'UNKNOWN') AS age_band_5yr,
                        COALESCE(t0.party_bucket, t1.party_bucket, 'UNK') AS party_bucket,
                        COALESCE(t0.self_reported_race, t1.self_reported_race, 'UNKNOWN')
                            AS self_reported_race,
                        (
                            COALESCE(t0.is_public_t0_masked, FALSE)
                            OR COALESCE(t0.is_reason_protected, FALSE)
                            OR COALESCE(t1.is_t1_protected, FALSE)
                        ) AS is_excluded_protected
                    FROM norm_t0 t0
                    FULL OUTER JOIN norm_t1 t1 ON t0.voter_hmac = t1.voter_hmac
                )
                SELECT
                    county_fips_2022,
                    cohort_group,
                    status_transition,
                    age_band_5yr,
                    party_bucket,
                    self_reported_race
                FROM joined
                WHERE NOT is_excluded_protected AND status_transition IS NOT NULL
                """
            )

            # Immediately drop voter-level tables before fetching aggregates.
            con.execute("DROP TABLE norm_t0")
            con.execute("DROP TABLE norm_t1")

            counties = [
                str(r[0])
                for r in con.execute(
                    "SELECT DISTINCT county_fips_2022 FROM nc_panel_transitions ORDER BY 1"
                ).fetchall()
            ]
            t1_counts: dict[tuple[str, str, str], int] = {}
            for county in counties:
                for cohort, trans in NC_CANONICAL_TRANSITIONS:
                    t1_counts[(county, cohort, trans)] = 0
            for county, cohort, trans, cnt in con.execute(
                """
                SELECT county_fips_2022, cohort_group, status_transition, COUNT(*)::BIGINT
                FROM nc_panel_transitions
                GROUP BY 1, 2, 3
                """
            ).fetchall():
                t1_counts[(str(county), str(cohort), str(trans))] = int(cnt)

            county_t0_totals: dict[str, int] = {
                c: sum(
                    cnt
                    for (cc, coh, _tr), cnt in t1_counts.items()
                    if cc == c and coh == "t0_panel"
                )
                for c in counties
            }

            td_counts: dict[str, dict[tuple[str, str, str, str], int]] = {}
            for dim_col in ("age_band_5yr", "party_bucket", "self_reported_race"):
                rows = con.execute(
                    f"""
                    SELECT
                        county_fips_2022,
                        cohort_group,
                        {dim_col},
                        status_transition,
                        COUNT(*)::BIGINT
                    FROM nc_panel_transitions
                    GROUP BY 1, 2, 3, 4
                    """
                ).fetchall()
                td_counts[dim_col] = {
                    (str(c), str(coh), str(dv), str(tr)): int(cnt) for c, coh, dv, tr, cnt in rows
                }
        finally:
            con.close()

        # Zero-differencing metadata: NEVER emit pre-suppression statewide transition totals,
        # exact t0/t1 voter totals, or exact excluded-protected counts!
        nc_meta: dict[str, Any] = {
            "state_abbr": "NC",
            "legal_matrix_status": "TIER_1_CLEARED",
            "acquisition_status": "LIVE_INGESTED_100_COUNTIES",
            "eric_status": "never_eric",
            "self_reported_race": True,
            "data_license": "CC0-1.0",
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
            "t0_snapshot_url": nc_t0_url,
            "t0_snapshot_date": NC_T0_DATE,
            "t0_zip_sha256": t0_zip_sha256,
            "t0_zip_bytes": int(t0_zip_bytes),
            "t0_raw_lines_scanned": int(total_rows_scanned),
            "t1_source_panel": "private_voter_panel/nc_voter_roll_panel.parquet",
            "t1_snapshot_date": NC_T1_DATE,
            "county_count": len(counties),
            "confidential_or_masked_filter_applied": True,
            "step4b_nonpublic_protected_trigger_counties": len(
                [
                    c
                    for c, n in nonpublic_protected_t0_counts.items()
                    if 1 <= n < MIN_UNSUPPRESSED_CELL_K
                ]
            ),
            "step4b_policy": (
                "Public NC S3 t0 records already marked confidential_ind='Y' or '#'-masked are "
                "excluded prior to defining the public t0_panel cohort; Step 4b masks "
                "county_t0_total plus >= 2 overall t0_panel transitions (slack >= 11, propagated "
                "to all 2D dims) for any county with 1 <= nonpublic_protected_t0 < 11."
            ),
            "runtime_sec": round(time.monotonic() - t_start, 2),
        }
    finally:
        if t0_parquet_tmp.exists():
            shredded_files.append(t0_parquet_tmp.name)
        if shred_zip and t0_zip_tmp.exists() and t0_zip_tmp.name not in shredded_files:
            shredded_files.append(t0_zip_tmp.name)
        secure_shred_dir(stage_dir)

    disk_after = assert_disk_headroom(Path("/private/tmp"), min_free_gib=min_free_gib)
    nc_meta["pii_and_disk_safety"] = {
        "raw_files_retained": 0,
        "ephemeral_stage_dir_removed": not stage_dir.exists(),
        "shredded_temp_files": sorted(set(shredded_files)),
        "disk_free_before_gib": round(disk_before, 2),
        "disk_free_min_observed_gib": round(disk_min, 2),
        "disk_free_after_gib": round(disk_after, 2),
    }
    return t1_counts, td_counts, county_t0_totals, nonpublic_protected_t0_counts, nc_meta


# ---------------------------------------------------------------------------
# Washoe County, NV (32031) Longitudinal Mail-Panel Churn (2026 Primary -> General)
# ---------------------------------------------------------------------------


def build_washoe_nv_counts(
    *,
    private_panel_dir: Path,
) -> tuple[
    dict[tuple[str, str, str], int],
    dict[str, dict[tuple[str, str, str, str], int]],
    dict[str, int],
    dict[str, int],
    dict[str, Any],
]:
    """Compute Washoe NV (32031) 2026_primary -> 2026_general mail-voter retention/attrition.

    Separates ballot-level reissues (voters who have both a ``Canceled`` ballot row and a reissued
    ``Mailed`` / ``Accepted`` / ``Voted`` ballot row -> retained!) from pure unreplaced ballot
    cancellations (``primary_active_to_general_ballot_canceled``, kept distinct from roll drops).
    """
    t_start = time.monotonic()
    nv_parquet = Path(private_panel_dir) / "nv_washoe_mail_panel.parquet"
    if not nv_parquet.is_file():
        raise FileNotFoundError(f"Missing private Washoe NV mail panel: {nv_parquet}")

    nv_lit = str(nv_parquet).replace("'", "''")
    prot_conds = " OR ".join(
        "CONTAINS(LOWER(COALESCE(status_reason, '') || ' ' || "
        f"COALESCE(ballot_status, '')), '{tok}')"
        for tok in FORBIDDEN_PROTECTED_TOKENS
    )

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE TEMP TABLE washoe_primary AS
            SELECT
                voter_hmac,
                '32031' AS county_fips_2022,
                MAX(CASE WHEN ballot_status ILIKE '%undeliverable%' THEN 1 ELSE 0 END) AS undeliv,
                CASE UPPER(TRIM(COALESCE(ANY_VALUE(party), '')))
                    WHEN 'DEM' THEN 'DEM'
                    WHEN 'REP' THEN 'REP'
                    WHEN 'NP' THEN 'UNA'
                    WHEN 'NPP' THEN 'UNA'
                    WHEN 'NO POLITICAL PARTY' THEN 'UNA'
                    WHEN '' THEN 'UNK'
                    ELSE 'OTH'
                END AS party_bucket,
                BOOL_OR({prot_conds}) AS is_protected
            FROM read_parquet('{nv_lit}')
            WHERE election = '2026_primary' AND voter_hmac IS NOT NULL AND voter_hmac <> ''
            GROUP BY 1
            """
        )
        con.execute(
            f"""
            CREATE TEMP TABLE washoe_general AS
            SELECT
                voter_hmac,
                '32031' AS county_fips_2022,
                MAX(CASE WHEN ballot_status ILIKE '%undeliverable%' THEN 1 ELSE 0 END) AS undeliv,
                MAX(CASE WHEN ballot_status ILIKE '%mailed%' THEN 1 ELSE 0 END) AS mailed,
                MAX(CASE
                    WHEN ballot_status ILIKE '%accepted%'
                      OR ballot_status ILIKE '%voted%'
                      OR ballot_status ILIKE '%surrendered%'
                    THEN 1 ELSE 0 END) AS voted,
                MAX(CASE WHEN ballot_status ILIKE '%cancel%' THEN 1 ELSE 0 END) AS canceled,
                CASE UPPER(TRIM(COALESCE(ANY_VALUE(party), '')))
                    WHEN 'DEM' THEN 'DEM'
                    WHEN 'REP' THEN 'REP'
                    WHEN 'NP' THEN 'UNA'
                    WHEN 'NPP' THEN 'UNA'
                    WHEN 'NO POLITICAL PARTY' THEN 'UNA'
                    WHEN '' THEN 'UNK'
                    ELSE 'OTH'
                END AS party_bucket,
                BOOL_OR({prot_conds}) AS is_protected
            FROM read_parquet('{nv_lit}')
            WHERE election = '2026_general' AND voter_hmac IS NOT NULL AND voter_hmac <> ''
            GROUP BY 1
            """
        )

        prot_rows = con.execute(
            """
            SELECT p.county_fips_2022, COUNT(*)::BIGINT
            FROM washoe_primary p
            LEFT JOIN washoe_general g ON p.voter_hmac = g.voter_hmac
            WHERE COALESCE(p.is_protected, FALSE) OR COALESCE(g.is_protected, FALSE)
            GROUP BY 1
            """
        ).fetchall()
        protected_t0_counts: dict[str, int] = {str(c): int(n) for c, n in prot_rows}

        con.execute(
            """
            CREATE TEMP TABLE washoe_transitions AS
            WITH joined AS (
                SELECT
                    '32031' AS county_fips_2022,
                    CASE WHEN p.voter_hmac IS NOT NULL THEN 't0_panel' ELSE 't1_entrants' END
                        AS cohort_group,
                    CASE
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NULL AND p.undeliv = 1
                            THEN 'primary_undeliverable_to_dropped_from_file'
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NULL
                            THEN 'primary_active_to_dropped_from_file'
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NOT NULL
                             AND p.undeliv = 1 AND g.undeliv = 1
                            THEN 'primary_undeliverable_to_general_undeliverable'
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NOT NULL
                             AND p.undeliv = 1 AND g.undeliv = 0
                            THEN 'primary_undeliverable_to_general_retained'
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NOT NULL
                             AND g.undeliv = 1
                            THEN 'primary_active_to_general_undeliverable'
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NOT NULL
                             AND g.canceled = 1 AND g.mailed = 0 AND g.voted = 0
                            THEN 'primary_active_to_general_ballot_canceled'
                        WHEN p.voter_hmac IS NOT NULL AND g.voter_hmac IS NOT NULL
                            THEN 'primary_active_to_general_retained'
                        ELSE 'new_registrant'
                    END AS status_transition,
                    COALESCE(p.party_bucket, g.party_bucket, 'UNK') AS party_bucket,
                    COALESCE(p.is_protected, FALSE) OR COALESCE(g.is_protected, FALSE)
                        AS is_protected
                FROM washoe_primary p
                FULL OUTER JOIN washoe_general g ON p.voter_hmac = g.voter_hmac
            )
            SELECT county_fips_2022, cohort_group, status_transition, party_bucket
            FROM joined
            WHERE NOT is_protected
            """
        )

        con.execute("DROP TABLE washoe_primary")
        con.execute("DROP TABLE washoe_general")

        t1_counts: dict[tuple[str, str, str], int] = {
            ("32031", coh, tr): 0 for coh, tr in WASHOE_CANONICAL_TRANSITIONS
        }
        for c, coh, tr, cnt in con.execute(
            """
            SELECT county_fips_2022, cohort_group, status_transition, COUNT(*)::BIGINT
            FROM washoe_transitions
            GROUP BY 1, 2, 3
            """
        ).fetchall():
            t1_counts[(str(c), str(coh), str(tr))] = int(cnt)

        county_t0_totals = {
            "32031": sum(cnt for (_c, coh, _tr), cnt in t1_counts.items() if coh == "t0_panel")
        }

        party_rows = con.execute(
            """
            SELECT county_fips_2022, cohort_group, party_bucket, status_transition, COUNT(*)::BIGINT
            FROM washoe_transitions
            GROUP BY 1, 2, 3, 4
            """
        ).fetchall()
        td_counts: dict[str, dict[tuple[str, str, str, str], int]] = {
            "party_bucket": {
                (str(c), str(coh), str(dv), str(tr)): int(cnt) for c, coh, dv, tr, cnt in party_rows
            }
        }
    finally:
        con.close()

    nv_meta: dict[str, Any] = {
        "state_abbr": "NV",
        "county_fips_2022": "32031",
        "legal_matrix_status": "TIER_1_CLEARED",
        "scope_restriction": "clark_and_washoe_county_logs_only",
        "acquisition_status": "LIVE_INGESTED_WASHOE_MAIL_PANEL",
        "eric_status": "active_eric",
        "self_reported_race": False,
        "birdie_race_omitted_per_kill_gate": True,
        "data_license": "CC-BY-NC-4.0",
        "fee_usd_spent": 0,
        "waf_bypass_attempted": False,
        "source_panel": "private_voter_panel/nv_washoe_mail_panel.parquet",
        "t0_snapshot_date": WASHOE_T0_DATE,
        "t1_snapshot_date": WASHOE_T1_DATE,
        "ballot_reissue_separated_from_attrition": True,
        "runtime_sec": round(time.monotonic() - t_start, 2),
    }
    return t1_counts, td_counts, county_t0_totals, protected_t0_counts, nv_meta


# ---------------------------------------------------------------------------
# Unified k >= 11 + Step 4b Suppression Emission
# ---------------------------------------------------------------------------


def emit_suppressed_rows_for_state(
    *,
    state_abbr: str,
    t0_date: str,
    t1_date: str,
    eric_status: str,
    data_license: str,
    t1_counts: Mapping[tuple[str, str, str], int],
    td_counts: Mapping[str, Mapping[tuple[str, str, str, str], int]],
    county_t0_totals: Mapping[str, int],
    protected_t0_counts: Mapping[str, int],
    self_reported_race_allowed: bool,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Run Attack A/B + Step 4b joint k >= 11 suppression and format unified zero-PII rows."""
    if not self_reported_race_allowed and "self_reported_race" in td_counts:
        raise ValueError(
            f"BIRDiE KILL gate violation: attempted to emit self_reported_race for {state_abbr}."
        )

    compute_supp = _load_partner_suppression_fn()
    plan = compute_supp(
        t1_counts,
        td_counts,
        county_t0_totals,
        min_k=min_cell_k,
        protected_t0_counts=protected_t0_counts,
    )
    plan = apply_step4b_external_total_protection(plan, t1_counts, td_counts, min_k=min_cell_k)

    def _safe_total(county: str) -> int | None:
        if county in plan.suppressed_county_t0_totals:
            return None
        tot = int(county_t0_totals.get(county, 0))
        return tot if tot >= min_cell_k else None

    def _safe_rate(cohort: str, cnt: int | None, tot: int | None) -> float | None:
        if cohort != "t0_panel" or cnt is None or tot is None or tot <= 0:
            return None
        return float(cnt) / float(tot)

    rows: list[dict[str, Any]] = []
    supp_by_dim: dict[str, int] = defaultdict(int)
    rows_by_dim: dict[str, int] = defaultdict(int)

    # 1. Overall rows (Table 1 marginal).
    for (county, cohort, trans), exact_cnt in sorted(t1_counts.items()):
        is_supp = (county, cohort, trans) in plan.t1_roles
        pub_cnt = None if is_supp else int(exact_cnt)
        pub_tot = _safe_total(county)
        rows.append(
            {
                "county_fips_2022": county,
                "State_Abbr": state_abbr,
                "snapshot_t0_date": t0_date,
                "snapshot_t1_date": t1_date,
                "eric_status": eric_status,
                "cohort_group": cohort,
                "status_transition": trans,
                "stratification_dim": "overall",
                "stratum_value": "ALL",
                "voter_count": pub_cnt,
                "county_t0_total": pub_tot,
                "voter_churn_rate": _safe_rate(cohort, pub_cnt, pub_tot),
                "is_suppressed": bool(is_supp),
                "race_taxonomy_vintage": None,
                "data_license": data_license,
            }
        )
        rows_by_dim["overall"] += 1
        if is_supp:
            supp_by_dim["overall"] += 1

    # 2. 2D stratification rows.
    for dim_name in sorted(td_counts.keys()):
        counts = td_counts[dim_name]
        roles = plan.td_roles[dim_name]
        race_vintage = "state_voter_file_legacy" if dim_name == "self_reported_race" else None
        for (county, cohort, stratum_val, trans), exact_cnt in sorted(counts.items()):
            is_supp = (county, cohort, stratum_val, trans) in roles
            pub_cnt = None if is_supp else int(exact_cnt)
            pub_tot = _safe_total(county)
            rows.append(
                {
                    "county_fips_2022": county,
                    "State_Abbr": state_abbr,
                    "snapshot_t0_date": t0_date,
                    "snapshot_t1_date": t1_date,
                    "eric_status": eric_status,
                    "cohort_group": cohort,
                    "status_transition": trans,
                    "stratification_dim": dim_name,
                    "stratum_value": stratum_val,
                    "voter_count": pub_cnt,
                    "county_t0_total": pub_tot,
                    "voter_churn_rate": _safe_rate(cohort, pub_cnt, pub_tot),
                    "is_suppressed": bool(is_supp),
                    "race_taxonomy_vintage": race_vintage,
                    "data_license": data_license,
                }
            )
            rows_by_dim[dim_name] += 1
            if is_supp:
                supp_by_dim[dim_name] += 1

    # Strictly post-suppression published sums (zero differencing leak against Parquet!).
    published_unsuppressed_sums: dict[str, int] = defaultdict(int)
    for r in rows:
        if r["stratification_dim"] == "overall" and not r["is_suppressed"]:
            key = f"{r['cohort_group']}:{r['status_transition']}"
            published_unsuppressed_sums[key] += int(r["voter_count"] or 0)

    stats = {
        "rows_by_dim": dict(rows_by_dim),
        "suppressed_rows_by_dim": dict(supp_by_dim),
        "suppressed_county_t0_totals_count": len(plan.suppressed_county_t0_totals),
        "published_unsuppressed_transition_sums": dict(sorted(published_unsuppressed_sums.items())),
    }
    return rows, stats


def audit_private_panel_permissions(private_panel_dir: Path) -> dict[str, Any]:
    """Verify chmod 700 directory and chmod 600 file permissions on private_voter_panel."""
    pdir = Path(private_panel_dir)
    dir_mode = oct(pdir.stat().st_mode & 0o777)
    file_modes = {}
    for item in sorted(pdir.iterdir()):
        if item.is_file():
            file_modes[item.name] = oct(item.stat().st_mode & 0o777)
    return {
        "directory_mode": dir_mode,
        "directory_is_0700": dir_mode == "0o700",
        "files_all_0600": all(m == "0o600" for m in file_modes.values()),
        "file_count": len(file_modes),
    }


def run_tier1_sentinel_collection(
    *,
    private_panel_dir: Path | None = None,
    output_dir: Path | None = None,
    legal_matrix_path: Path = DEFAULT_LEGAL_MATRIX_PATH,
    nc_t0_url: str = NC_T0_SNAPSHOT_URL,
    local_nc_t0_zip: Path | None = None,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    skip_network_probes: bool = False,
) -> dict[str, Any]:
    """Execute full Tier 1 $0 sentinel collection, k >= 11 + Step 4b suppression, and ODCS audit."""
    t_all = time.monotonic()
    resolved_panel_dir = (
        Path(private_panel_dir).expanduser().resolve()
        if private_panel_dir is not None
        else resolve_default_private_panel_dir()
    )
    resolved_output_dir = (
        Path(output_dir).expanduser().resolve()
        if output_dir is not None
        else resolve_default_output_dir()
    )

    legal_matrix = load_legal_matrix(legal_matrix_path)

    for st in ("NC", "NV"):
        entry = legal_matrix[st]
        if entry["status"] != "TIER_1_CLEARED" or int(entry["fee_usd_min"]) != 0:
            raise RuntimeError(f"Legal gate failure for {st}: {entry}")

    probe_records = _probe_oh_and_tier1_endpoints(
        legal_matrix, skip_network_probes=skip_network_probes
    )

    # 1. NC 100/100 counties longitudinal churn.
    nc_t1, nc_td, nc_tots, nc_prot, nc_meta = build_nc_100county_counts(
        private_panel_dir=resolved_panel_dir,
        nc_t0_url=nc_t0_url,
        local_t0_zip=local_nc_t0_zip,
        min_free_gib=MIN_FREE_DISK_GIB,
    )
    nc_rows, nc_supp_stats = emit_suppressed_rows_for_state(
        state_abbr="NC",
        t0_date=NC_T0_DATE,
        t1_date=NC_T1_DATE,
        eric_status=str(legal_matrix["NC"]["eric_status"]),
        data_license=str(legal_matrix["NC"]["derived_data_license"]),
        t1_counts=nc_t1,
        td_counts=nc_td,
        county_t0_totals=nc_tots,
        protected_t0_counts=nc_prot,
        self_reported_race_allowed=bool(legal_matrix["NC"]["self_reported_race"]),
        min_cell_k=min_cell_k,
    )
    nc_meta["suppression_stats"] = nc_supp_stats

    # 2. Washoe County, NV (32031) longitudinal mail-panel churn.
    nv_t1, nv_td, nv_tots, nv_prot, nv_meta = build_washoe_nv_counts(
        private_panel_dir=resolved_panel_dir,
    )
    nv_rows, nv_supp_stats = emit_suppressed_rows_for_state(
        state_abbr="NV",
        t0_date=WASHOE_T0_DATE,
        t1_date=WASHOE_T1_DATE,
        eric_status=str(legal_matrix["NV"]["eric_status"]),
        data_license=str(legal_matrix["NV"]["derived_data_license"]),
        t1_counts=nv_t1,
        td_counts=nv_td,
        county_t0_totals=nv_tots,
        protected_t0_counts=nv_prot,
        self_reported_race_allowed=bool(legal_matrix["NV"]["self_reported_race"]),
        min_cell_k=min_cell_k,
    )
    nv_meta["suppression_stats"] = nv_supp_stats

    # 3. Combine, enforce Arrow schema, fail-closed verify k >= 11 + Attack A/B + Step 4b + MN2.
    all_rows = nc_rows + nv_rows
    df = apply_arrow_schema(pd.DataFrame(all_rows), SENTINEL_VOTER_CHURN_K11_SCHEMA)
    assert_entity_grain_pii_clean(
        df, entity_grain="voter_aggregate", context="sentinel_voter_churn_k11"
    )
    min_pos_cell = assert_sentinel_k11_clean(df, min_cell_k=min_cell_k)

    resolved_output_dir.mkdir(parents=True, exist_ok=True)
    pq_path = resolved_output_dir / "sentinel_voter_churn_k11.parquet"

    out_pq, out_rec = write_parquet_with_receipt(
        df,
        pq_path,
        source_urls=[
            nc_t0_url,
            "https://s3.amazonaws.com/dl.ncsbe.gov/data/ncvoter_Statewide.zip",
            "https://www.washoecounty.gov/voters/results/datafiles/",
        ],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256={"nc_t0_VR_Snapshot_20241105.zip": nc_meta["t0_zip_sha256"]},
        extra_meta={
            "k_anonymity_threshold": int(min_cell_k),
            "min_unsuppressed_nonzero_cell": min_pos_cell,
            "data_licenses": sorted({str(v) for v in df["data_license"].unique().tolist()}),
            "self_reported_race_only": True,
            "birdie_kill_honored": "KILL_birdie_race_disparity_publishing_self_reported_only",
            "step4b_external_total_protection_applied": True,
            "utah_mn2_protected_filter_verified": True,
            "raw_files_retained": 0,
            "fee_usd_spent": 0,
        },
    )
    verify_parquet_receipt(out_pq)

    spec = DATASET_SPECS["sentinel_voter_churn_k11"]
    contract = build_odcs_contract_from_parquet(out_pq, spec)
    assert_odcs_arrow_parity(out_pq, contract, table_name="sentinel_voter_churn_k11")
    odcs_path = write_odcs_contract(contract, out_pq.with_suffix(".odcs.json"))

    _verified_df, _verified_rec, verified_min = read_sentinel_voter_churn_k11(
        out_pq, min_cell_k=min_cell_k, verify_receipt=True, verify_odcs=True
    )

    manifest: dict[str, Any] = {
        "manifest_id": "w2_d6_tier1_sentinel_voter_churn_manifest",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "total_runtime_sec": round(time.monotonic() - t_all, 2),
        "governance": {
            "legal_matrix_path": "scripts/dreams/voter_panel/state_voter_file_legal_matrix.yaml",
            "fee_usd_spent": 0,
            "waf_bypass_attempted": False,
            "raw_files_retained": 0,
            "birdie_kill_gate": "KILL_birdie_race_disparity_publishing_self_reported_only",
            "k_anonymity_threshold": int(min_cell_k),
            "min_unsuppressed_nonzero_cell": verified_min,
            "step4b_external_total_protection_applied": True,
            "manifest_zero_differencing_sums_only": True,
            "utah_mn2_protected_voter_exclusion": True,
        },
        "artifacts": {
            "sentinel_voter_churn_k11_parquet": out_pq.name,
            "sentinel_voter_churn_k11_receipt": out_rec.name,
            "sentinel_voter_churn_k11_odcs": odcs_path.name,
            "total_rows": int(len(df)),
            "suppressed_rows": int(df["is_suppressed"].astype(bool).sum()),
            "states_ingested": sorted(df["State_Abbr"].unique().tolist()),
            "counties_ingested": int(df["county_fips_2022"].nunique()),
        },
        "jurisdictions": {
            "NC": nc_meta,
            "NV": nv_meta,
            **probe_records,
        },
        "private_voter_panel_permissions": audit_private_panel_permissions(resolved_panel_dir),
    }

    manifest_path = resolved_output_dir / "w2_d6_sentinel_manifest.json"
    write_text_atomic(json.dumps(manifest, indent=2, sort_keys=True) + "\n", manifest_path)
    return manifest


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Fetch & aggregate Wave 2 Tier 1 ($0) legal-cleared sentinel voter churn."
    )
    p.add_argument("--private-panel-dir", type=Path, default=None)
    p.add_argument("--output-dir", type=Path, default=None)
    p.add_argument("--legal-matrix", type=Path, default=DEFAULT_LEGAL_MATRIX_PATH)
    p.add_argument("--nc-t0-url", type=str, default=NC_T0_SNAPSHOT_URL)
    p.add_argument("--local-nc-t0-zip", type=Path, default=None)
    p.add_argument("--min-cell-k", type=int, default=MIN_UNSUPPRESSED_CELL_K)
    p.add_argument("--skip-network-probes", action="store_true")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    manifest = run_tier1_sentinel_collection(
        private_panel_dir=args.private_panel_dir,
        output_dir=args.output_dir,
        legal_matrix_path=args.legal_matrix,
        nc_t0_url=args.nc_t0_url,
        local_nc_t0_zip=args.local_nc_t0_zip,
        min_cell_k=args.min_cell_k,
        skip_network_probes=args.skip_network_probes,
    )
    print(
        json.dumps(
            {
                "artifacts": manifest["artifacts"],
                "governance": manifest["governance"],
                "jurisdiction_statuses": {
                    k: v.get("acquisition_status") for k, v in manifest["jurisdictions"].items()
                },
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
