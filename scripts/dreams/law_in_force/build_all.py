"""End-to-end Wave 7-A builder for Dream #1 (Law-in-Force & Purcell Litigation Engine).

Orchestrates all live policy and judicial harvesters, enforces the >= 21.5 GiB disk-headroom
guardrail, verifies the >= 95% statutory citation parse-rate gate, cross-checks TPM vs. COVI
statutory agreement without overwriting either source, constructs the unified
``law_in_force_master_panel.parquet``, and writes all 10 ZSTD-3 Parquets + sibling
``.sha256.json`` receipts + ``w7a_law_in_force_receipt.json``.

Usage:
    cd scripts/dreams/law_in_force
    PYTHONPATH=../../.. uv run python build_all.py --output-dir <target_dir>
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil
import sys
from typing import Any

from loguru import logger
import pandas as pd

# Allow running from scripts/dreams/law_in_force with repo root on sys.path
_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_THIS_DIR = Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from companions.common import normalize_state_abbr, receipt_path_for  # noqa: E402
from companions.litigation.purcell_shadow_docket import (  # noqa: E402
    TABLE_FILENAMES as LIT_TABLE_FILENAMES,
    summarize_litigation_by_state_cycle,
    verify_purcell_litigation_bundle,
    write_purcell_litigation_table,
)
from companions.policy.law_in_force import (  # noqa: E402
    MASTER_PANEL_SCHEMA,
    TABLE_FILENAMES as POLICY_TABLE_FILENAMES,
    _covi_opt_bin,
    _covi_voter_id_tier,
    query_law_in_force,
    reconcile_tpm_vs_covi,
    verify_law_in_force_bundle,
    write_law_in_force_table,
)
from eavs.io import (  # noqa: E402
    apply_arrow_schema,
    clean_opt_str_scalar,
    federal_general_election_day,
    write_text_atomic,
)
from harvest_litigation import (  # noqa: E402
    MIN_FREE_DISK_GIB_W7A,
    assert_w7a_disk_headroom,
    harvest_all_litigation,
)
from harvest_policy import (  # noqa: E402
    TPM_CONTEXT_LAYERS,
    harvest_covi_raw_statutory,
    harvest_tpm,
    harvest_verified_voting_laws,
    sanitize_ascii_dashes,
)

CITATION_PARSE_RATE_GATE: float = 0.95
RECEIPT_FILENAME: str = "w7a_law_in_force_receipt.json"

_TPM_CORE_POLICIES: tuple[tuple[str, str], ...] = (
    ("mail_eligibility", "mail_eligibility"),
    ("mail_automatic", "mail_automatic"),
    ("mail_receipt_deadline", "mail_receipt_deadline"),
    ("drop_boxes", "drop_boxes"),
    ("ballot_return_assistance", "ballot_return_assistance"),
    ("voter_id", "voter_identification"),
    ("student_id", "student_id"),
    ("early_voting", "early_voting"),
    ("same_day_registration", "same_day_registration"),
    ("automatic_registration", "automatic_registration"),
    ("online_registration", "online_registration"),
    ("felony_restoration", "felony_restoration"),
    ("no_dpoc", "no_dpoc"),
    ("mail_cure", "mail_cure"),
    ("no_witness", "no_witness"),
    ("permanent_mail_list", "permanent_mail_list"),
)


def verify_tpm_interval_reconstruction(
    events_df: pd.DataFrame,
    elections_df: pd.DataFrame,
) -> dict[str, Any]:
    """Verify query_law_in_force() parity against all 4,896 TPM election-day rule cells."""
    total = 0
    matched = 0
    mismatches: list[dict[str, Any]] = []

    for row in elections_df.to_dict(orient="records"):
        st = str(row["State_Abbr"])
        el_date = str(row["election_date"])
        active = query_law_in_force(
            st,
            el_date,
            events_df=events_df,
            include_context=False,
        )
        active_map = {
            str(r["domain"]): (
                None if r["value"] is None or pd.isna(r["value"]) else str(r["value"]).strip()
            )
            for r in active.to_dict(orient="records")
        }
        for pol_name, col_name in _TPM_CORE_POLICIES:
            raw_exp = row.get(col_name)
            expected = None if raw_exp is None or pd.isna(raw_exp) else str(raw_exp).strip()
            got = active_map.get(pol_name)
            total += 1
            if got == expected:
                matched += 1
            elif len(mismatches) < 10:
                mismatches.append(
                    {
                        "State_Abbr": st,
                        "election_date": el_date,
                        "policy": pol_name,
                        "expected": expected,
                        "got": got,
                    }
                )
    return {
        "cells_checked": total,
        "cells_matched": matched,
        "parity_rate": round(matched / total, 6) if total else None,
        "sample_mismatches": mismatches,
    }


def build_master_panel(
    *,
    events_df: pd.DataFrame,
    elections_df: pd.DataFrame,
    context_df: pd.DataFrame,
    covi_df: pd.DataFrame,
    vv_df: pd.DataFrame,
    cases_df: pd.DataFrame,
    shadow_df: pd.DataFrame,
    cl_cites_df: pd.DataFrame,
    reconcile_df: pd.DataFrame,
) -> pd.DataFrame:
    """Build unified (State_Abbr, election_date) ground-truth Law-in-Force master panel."""
    # Collect all canonical (State_Abbr, Year, election_date) keys across TPM (2016-2026) and
    # COVI historical federal general elections (1996-2012).
    tpm_lookup: dict[tuple[str, int], dict[str, Any]] = {}
    all_keys: dict[tuple[str, int], tuple[str, str]] = {}

    for rec in elections_df.to_dict(orient="records"):
        st = str(rec["State_Abbr"])
        yr = int(rec["Year"])
        el_date = str(rec["election_date"])
        el_name = str(rec.get("election") or f"{yr}-general")
        tpm_lookup[(st, yr)] = rec
        all_keys[(st, yr)] = (el_name, el_date)

    covi_base_lookup: dict[tuple[str, int], dict[str, Any]] = {}
    covi_covid_lookup: dict[tuple[str, int], dict[str, Any]] = {}
    for rec in covi_df.to_dict(orient="records"):
        st = str(rec["State_Abbr"])
        yr = int(rec["Year"])
        is_cov = bool(rec.get("is_covid_emergency_snapshot") is True)
        if is_cov:
            covi_covid_lookup[(st, yr)] = rec
        else:
            covi_base_lookup[(st, yr)] = rec
            if (st, yr) not in all_keys:
                all_keys[(st, yr)] = (
                    f"{yr}-general",
                    federal_general_election_day(yr).isoformat(),
                )

    vv_lookup: dict[str, dict[str, Any]] = {
        str(rec["State_Abbr"]): rec for rec in vv_df.to_dict(orient="records")
    }
    rec_lookup: dict[tuple[str, int], dict[str, Any]] = {
        (str(r["State_Abbr"]), int(r["Year"])): r for r in reconcile_df.to_dict(orient="records")
    }

    cycle_years = sorted({yr for _, yr in all_keys})
    lit_cycle_df = summarize_litigation_by_state_cycle(
        cases_df,
        shadow_df=shadow_df,
        cl_cites_df=cl_cites_df,
        cycle_years=cycle_years,
    )
    lit_lookup: dict[tuple[str, int], dict[str, Any]] = {
        (str(r["State_Abbr"]), int(r["Year"])): r for r in lit_cycle_df.to_dict(orient="records")
    }

    # Pre-index judicial events strictly within pre-election windows (prev_el_day, el_day]
    jud_events_by_state_yr: dict[tuple[str, int], int] = {}
    cycle_windows = [
        (
            cy,
            federal_general_election_day(cy - 2).isoformat(),
            federal_general_election_day(cy).isoformat(),
        )
        for cy in cycle_years
    ]
    for rec in events_df.to_dict(orient="records"):
        if not bool(rec.get("is_judicial_override") is True):
            continue
        st = clean_opt_str_scalar(rec.get("State_Abbr"))
        eff = clean_opt_str_scalar(rec.get("effective_date"))
        if st and eff:
            for cy, lo_iso, hi_iso in cycle_windows:
                if lo_iso < eff <= hi_iso:
                    jud_events_by_state_yr[(st, cy)] = jud_events_by_state_yr.get((st, cy), 0) + 1
                    break

    panel_rows: list[dict[str, Any]] = []
    for st, yr in sorted(all_keys, key=lambda k: (k[1], k[0])):
        el_name, el_date = all_keys[(st, yr)]
        trec = tpm_lookup.get((st, yr))
        crec = covi_base_lookup.get((st, yr))
        ccov = covi_covid_lookup.get((st, yr))
        vrec = vv_lookup.get(st)
        rrec = rec_lookup.get((st, yr))
        lrec = lit_lookup.get((st, yr))

        # Resolve point-in-time active context layers and judicial/temporary counts on election_date
        ctx_vals: dict[str, str | None] = {layer: None for layer in TPM_CONTEXT_LAYERS}
        active_jud_cnt = 0
        active_stay_cnt = 0
        active_temp_cnt = 0

        if trec is not None:
            active_all = query_law_in_force(
                st,
                el_date,
                events_df=events_df,
                context_df=context_df,
                include_context=True,
            )
            for ar in active_all.to_dict(orient="records"):
                kind = str(ar.get("record_kind") or "")
                dom = str(ar.get("domain") or "")
                if kind == "context" and dom in ctx_vals:
                    v_ctx = ar.get("value")
                    ctx_vals[dom] = None if v_ctx is None or pd.isna(v_ctx) else str(v_ctx).strip()
                elif kind == "policy":
                    if bool(ar.get("is_judicial_override") is True):
                        active_jud_cnt += 1
                    if str(ar.get("source_type") or "") == "court_stay":
                        active_stay_cnt += 1
                    if bool(ar.get("is_temporary") is True):
                        active_temp_cnt += 1

        covi_changed = False
        if crec is not None and ccov is not None:
            for col_k in ("absenteeexcusereq", "noearlyvote", "earlyvotingdays", "noallmailvoting"):
                v_base = crec.get(col_k)
                v_cov = ccov.get(col_k)
                b_na = v_base is None or pd.isna(v_base)
                c_na = v_cov is None or pd.isna(v_cov)
                if b_na != c_na or (not b_na and not c_na and float(v_base) != float(v_cov)):
                    covi_changed = True
                    break

        src_type = (
            "harmonized_tpm_covi_vv_litigation" if trec is not None else "covi_historical_statute"
        )
        # Verified Voting snapshot reflects 2025-2026 statutory law: restrict strictly to Year >= 2024
        # so historical 1996-2022 rows never receive anachronistic post-2024 RLA/audit flags.
        vrec_current = vrec if yr >= 2024 else None

        panel_rows.append(
            {
                "State_Abbr": st,
                "Year": yr,
                "election": el_name,
                "election_date": el_date,
                "effective_date": el_date,
                "end_date": None,
                "ends_kind": None,
                "source_type": src_type,
                "has_tpm_election_row": trec is not None,
                "has_covi_baseline_row": crec is not None,
                "has_covi_covid_snapshot": ccov is not None,
                "has_verified_voting_row": vrec_current is not None,
                "tpm_options_offered": trec.get("options_offered") if trec else None,
                "tpm_temporary_rules": trec.get("temporary_rules") if trec else None,
                "tpm_mail_eligibility": trec.get("mail_eligibility") if trec else None,
                "tpm_mail_automatic": trec.get("mail_automatic") if trec else None,
                "tpm_mail_receipt_deadline": trec.get("mail_receipt_deadline") if trec else None,
                "tpm_mail_receipt_deadline_days": (
                    trec.get("mail_receipt_deadline_days") if trec else None
                ),
                "tpm_drop_boxes": trec.get("drop_boxes") if trec else None,
                "tpm_ballot_return_assistance": (
                    trec.get("ballot_return_assistance") if trec else None
                ),
                "tpm_voter_identification": trec.get("voter_identification") if trec else None,
                "tpm_student_id": trec.get("student_id") if trec else None,
                "tpm_early_voting": trec.get("early_voting") if trec else None,
                "tpm_early_voting_days": trec.get("early_voting_days") if trec else None,
                "tpm_same_day_registration": trec.get("same_day_registration") if trec else None,
                "tpm_automatic_registration": trec.get("automatic_registration") if trec else None,
                "tpm_online_registration": trec.get("online_registration") if trec else None,
                "tpm_felony_restoration": trec.get("felony_restoration") if trec else None,
                "tpm_no_dpoc": trec.get("no_dpoc") if trec else None,
                "tpm_mail_cure": trec.get("mail_cure") if trec else None,
                "tpm_mail_cure_days": trec.get("mail_cure_days") if trec else None,
                "tpm_no_witness": trec.get("no_witness") if trec else None,
                "tpm_permanent_mail_list": trec.get("permanent_mail_list") if trec else None,
                "tpm_ctx_mail_processing": ctx_vals["mail_processing"],
                "tpm_ctx_mail_checks": ctx_vals["mail_checks"],
                "tpm_ctx_state_vra": ctx_vals["state_vra"],
                "tpm_ctx_eric_member": ctx_vals["eric_member"],
                "tpm_ctx_line_warming": ctx_vals["line_warming"],
                "tpm_ctx_removal_trigger": ctx_vals["removal_trigger"],
                "covi_absentee_excuse_req": (
                    _covi_opt_bin(crec, "absenteeexcusereq") if crec else None
                ),
                "covi_no_all_mail_voting": (
                    _covi_opt_bin(crec, "noallmailvoting", "noallmailvote") if crec else None
                ),
                "covi_no_same_day_reg": _covi_opt_bin(crec, "nosamedayreg") if crec else None,
                "covi_no_online_registration": (
                    _covi_opt_bin(crec, "noonlineregistration") if crec else None
                ),
                "covi_no_automatic_reg": (
                    _covi_opt_bin(crec, "noautomaticreg", "noautomaticregdmv") if crec else None
                ),
                "covi_no_early_vote": _covi_opt_bin(crec, "noearlyvote") if crec else None,
                "covi_early_voting_days": (
                    float(crec["earlyvotingdays"])
                    if crec
                    and "earlyvotingdays" in crec
                    and crec["earlyvotingdays"] is not None
                    and not pd.isna(crec["earlyvotingdays"])
                    else None
                ),
                "covi_no_permanent_absentee": (
                    _covi_opt_bin(crec, "nopermanentabsentee") if crec else None
                ),
                "covi_voter_identification_tier": _covi_voter_id_tier(crec) if crec else None,
                "covi_covid_absentee_excuse_req": (
                    _covi_opt_bin(ccov, "absenteeexcusereq") if ccov else None
                ),
                "covi_covid_no_early_vote": _covi_opt_bin(ccov, "noearlyvote") if ccov else None,
                "covi_covid_early_voting_days": (
                    float(ccov["earlyvotingdays"])
                    if ccov
                    and "earlyvotingdays" in ccov
                    and ccov["earlyvotingdays"] is not None
                    and not pd.isna(ccov["earlyvotingdays"])
                    else None
                ),
                "covi_covid_changed_flag": covi_changed,
                "tpm_covi_compared_rules_count": (
                    int(rrec["compared_rules_count"]) if rrec else None
                ),
                "tpm_covi_agreed_rules_count": int(rrec["agreed_rules_count"]) if rrec else None,
                "tpm_covi_disagreement_count": int(rrec["disagreement_count"]) if rrec else None,
                "tpm_covi_disagreement_rules": rrec.get("disagreement_rules") if rrec else None,
                "vv_audit_statute_required_flag": (
                    bool(vrec_current["audit_statute_required_flag"])
                    if vrec_current
                    and vrec_current.get("audit_statute_required_flag") is not None
                    and not pd.isna(vrec_current["audit_statute_required_flag"])
                    else None
                ),
                "vv_rla_authorized_or_required_flag": (
                    bool(vrec_current["rla_authorized_or_required_flag"])
                    if vrec_current
                    and vrec_current.get("rla_authorized_or_required_flag") is not None
                    and not pd.isna(vrec_current["rla_authorized_or_required_flag"])
                    else None
                ),
                "vv_recount_automatic_close_margin_flag": (
                    bool(vrec_current["recount_automatic_close_margin_flag"])
                    if vrec_current
                    and vrec_current.get("recount_automatic_close_margin_flag") is not None
                    and not pd.isna(vrec_current["recount_automatic_close_margin_flag"])
                    else None
                ),
                "vv_recount_candidate_initiated_flag": (
                    bool(vrec_current["recount_candidate_initiated_flag"])
                    if vrec_current
                    and vrec_current.get("recount_candidate_initiated_flag") is not None
                    and not pd.isna(vrec_current["recount_candidate_initiated_flag"])
                    else None
                ),
                "vv_recount_voter_initiated_flag": (
                    bool(vrec_current["recount_voter_initiated_flag"])
                    if vrec_current
                    and vrec_current.get("recount_voter_initiated_flag") is not None
                    and not pd.isna(vrec_current["recount_voter_initiated_flag"])
                    else None
                ),
                "active_judicial_override_count": active_jud_cnt,
                "active_court_stay_count": active_stay_cnt,
                "active_temporary_rule_count": active_temp_cnt,
                "pre_election_judicial_events_count": jud_events_by_state_yr.get((st, yr), 0),
                "pre_election_dd_cases_count": (
                    int(lrec["pre_election_dd_cases_count"]) if lrec else 0
                ),
                "pre_election_dd_emergency_count": (
                    int(lrec["pre_election_dd_emergency_count"]) if lrec else 0
                ),
                "pre_election_he2020_cases_count": (
                    int(lrec["pre_election_he2020_cases_count"]) if lrec else 0
                ),
                "pre_election_fjc_nos441_cases_count": (
                    int(lrec["pre_election_fjc_nos441_cases_count"]) if lrec else 0
                ),
                "pre_election_scdb_cases_count": (
                    int(lrec["pre_election_scdb_cases_count"]) if lrec else 0
                ),
                "pre_election_purcell_cases_count": (
                    int(lrec["pre_election_purcell_cases_count"]) if lrec else 0
                ),
                "pre_election_scotus_shadow_orders_count": (
                    int(lrec["pre_election_scotus_shadow_orders_count"]) if lrec else 0
                ),
                "pre_election_courtlistener_purcell_cites_count": (
                    int(lrec["pre_election_courtlistener_purcell_cites_count"]) if lrec else 0
                ),
                "post_election_90d_dd_cases_count": (
                    int(lrec["post_election_90d_dd_cases_count"]) if lrec else 0
                ),
                "post_election_90d_he2020_cases_count": (
                    int(lrec["post_election_90d_he2020_cases_count"]) if lrec else 0
                ),
                "post_election_90d_fjc_nos441_cases_count": (
                    int(lrec["post_election_90d_fjc_nos441_cases_count"]) if lrec else 0
                ),
                "post_election_90d_scotus_shadow_orders_count": (
                    int(lrec["post_election_90d_scotus_shadow_orders_count"]) if lrec else 0
                ),
                "data_license": "CC-BY-4.0 / CC0-1.0 / Public Attribution",
            }
        )

    out = apply_arrow_schema(pd.DataFrame(panel_rows), MASTER_PANEL_SCHEMA)
    out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    return out.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)


def _sanitize_json_obj(obj: Any) -> Any:
    """Recursively strip Unicode em/en-dashes from all strings in JSON receipt structures."""
    if isinstance(obj, str):
        return sanitize_ascii_dashes(obj)
    if isinstance(obj, list):
        return [_sanitize_json_obj(x) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _sanitize_json_obj(v) for k, v in obj.items()}
    return obj


def _assert_clean_receipt_text(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    if "\u2014" in text or "\u2013" in text:
        raise ValueError(f"Receipt hygiene failed (Unicode em/en-dash found): {path.name}")
    forbidden_paths = ("/" + "Users/", "/" + "home/")
    if any(tok in text for tok in forbidden_paths):
        raise ValueError(f"Receipt hygiene failed (personal host path found): {path.name}")


def run_build(
    *,
    output_dir: Path,
    local_covi_workbook: Path | None = None,
    local_courts_dir: Path | None = None,
) -> Path:
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    disk_start_gib = assert_w7a_disk_headroom(out_dir)
    logger.info(
        f"Starting Wave 7-A build -> {out_dir} (disk free={disk_start_gib:.2f} GiB >= "
        f"{MIN_FREE_DISK_GIB_W7A} GiB)."
    )

    # 1. Policy harvesters
    tpm = harvest_tpm()
    stat_rate = float(tpm.events_citation_metrics.get("statutory_parse_rate") or 0.0)
    if stat_rate < CITATION_PARSE_RATE_GATE:
        raise RuntimeError(
            f"TPM statutory citation parse-rate gate FAILED: {stat_rate:.4f} < "
            f"{CITATION_PARSE_RATE_GATE:.2f}."
        )
    logger.success(
        f"TPM citation parse-rate gate PASSED: statutory={stat_rate:.2%} "
        f"(eyecite+alias+citeurl={tpm.events_citation_metrics.get('statutory_eyecite_alias_citeurl_rate'):.2%})."
    )

    interval_parity = verify_tpm_interval_reconstruction(tpm.events_df, tpm.elections_df)
    logger.success(
        f"TPM interval reconstruction parity: "
        f"{interval_parity['cells_matched']}/{interval_parity['cells_checked']} "
        f"({interval_parity['parity_rate']:.4%})."
    )

    covi = harvest_covi_raw_statutory(local_workbook_path=local_covi_workbook)
    vv = harvest_verified_voting_laws()

    # 2. Cross-source TPM vs COVI reconciliation (baseline 2020 AND 2020CCOVI emergency snapshot)
    reconcile_base_df, reconcile_base_summary = reconcile_tpm_vs_covi(
        tpm.elections_df, covi.df, use_covid_sheet_for_2020=False
    )
    _, reconcile_covid_summary = reconcile_tpm_vs_covi(
        tpm.elections_df, covi.df, use_covid_sheet_for_2020=True
    )
    logger.info(
        f"TPM vs COVI reconciliation: baseline_2020={reconcile_base_summary['overall_agreement_rate']:.2%}, "
        f"with_2020CCOVI={reconcile_covid_summary['overall_agreement_rate']:.2%}."
    )

    # 3. Litigation harvesters (all stream-and-shred / in-memory)
    lit = harvest_all_litigation(disk_probe_dir=out_dir, local_courts_dir=local_courts_dir)

    # 4. Master panel
    master_df = build_master_panel(
        events_df=tpm.events_df,
        elections_df=tpm.elections_df,
        context_df=tpm.context_df,
        covi_df=covi.df,
        vv_df=vv.df,
        cases_df=lit.cases_df,
        shadow_df=lit.shadow_elections_df,
        cl_cites_df=lit.cl_citations_df,
        reconcile_df=reconcile_base_df,
    )

    # 5. Write all 10 schema-locked, PII-verified ZSTD Parquets + sibling .sha256.json receipts
    written: dict[str, Path] = {}
    policy_writes: list[tuple[str, pd.DataFrame, Sequence[str], dict[str, str], dict[str, Any]]] = [
        (
            "law_in_force_events",
            tpm.events_df,
            [tpm.source_urls[0]],
            {"tpm_events.csv": tpm.raw_sha256["tpm_events.csv"]},
            {
                "license": "CC-BY-4.0",
                "jurisdiction_count": int(tpm.events_df["State_Abbr"].nunique()),
                "citation_parse_rate_statutory": stat_rate,
            },
        ),
        (
            "law_in_force_elections",
            tpm.elections_df,
            [tpm.source_urls[1]],
            {"tpm_elections.csv": tpm.raw_sha256["tpm_elections.csv"]},
            {
                "license": "CC-BY-4.0",
                "jurisdiction_count": int(tpm.elections_df["State_Abbr"].nunique()),
                "cycles": sorted(int(y) for y in tpm.elections_df["Year"].dropna().unique()),
            },
        ),
        (
            "law_in_force_context",
            tpm.context_df,
            tpm.source_urls[2:],
            {k: v for k, v in tpm.raw_sha256.items() if k.startswith("tpm_context_")},
            {
                "license": "CC-BY-4.0",
                "layers": sorted(tpm.context_df["layer"].dropna().unique().tolist()),
                "citation_parse_rate_statutory": tpm.context_citation_metrics.get(
                    "statutory_parse_rate"
                ),
            },
        ),
        (
            "covi_raw_statutory_1996_2024",
            covi.df,
            covi.source_urls,
            covi.raw_sha256,
            {
                "license": "CC0-1.0",
                "sheets_parsed": covi.sheets_parsed,
                "indicator_column_count": covi.indicator_column_count,
                "provenance_note": covi.provenance_note,
            },
        ),
        (
            "verified_voting_audit_recount_laws",
            vv.df,
            vv.source_urls,
            vv.raw_sha256,
            {
                "license": "Public Attribution (Verified Voting)",
                "audit_jurisdictions": vv.audit_count,
                "recount_jurisdictions": vv.recount_count,
                "audit_citation_coverage": vv.audit_citation_coverage,
                "recount_citation_coverage": vv.recount_citation_coverage,
            },
        ),
        (
            "law_in_force_master_panel",
            master_df,
            [tpm.source_urls[0], tpm.source_urls[1], *covi.source_urls, *vv.source_urls],
            {**tpm.raw_sha256, **covi.raw_sha256, **vv.raw_sha256},
            {
                "license": "CC-BY-4.0 / CC0-1.0 / Public Attribution",
                "cycles": sorted(int(y) for y in master_df["Year"].dropna().unique()),
                "jurisdiction_count": int(master_df["State_Abbr"].nunique()),
                "tpm_covi_agreement_rate_baseline_2020": reconcile_base_summary[
                    "overall_agreement_rate"
                ],
                "tpm_covi_agreement_rate_2020ccovi": reconcile_covid_summary[
                    "overall_agreement_rate"
                ],
            },
        ),
    ]
    for tbl_name, df, urls, rsha, emeta in policy_writes:
        pq_path, rec_path = write_law_in_force_table(
            df,
            tbl_name,
            out_dir,
            source_urls=urls,
            raw_sha256=rsha,
            extra_meta=_sanitize_json_obj(emeta),
        )
        _assert_clean_receipt_text(rec_path)
        written[tbl_name] = pq_path

    lit_writes: list[tuple[str, pd.DataFrame, Sequence[str], dict[str, str], dict[str, Any]]] = [
        (
            "purcell_litigation_cases",
            lit.cases_df,
            lit.cases_source_urls,
            lit.cases_raw_sha256,
            {
                "cases_by_feed": lit.diagnostics["cases_by_feed"],
                "purcell_mentioned_count": lit.diagnostics["cases_purcell_mentioned_count"],
            },
        ),
        (
            "scotus_shadow_docket_elections",
            lit.shadow_elections_df,
            lit.shadow_source_urls,
            lit.shadow_raw_sha256,
            {
                "license": "CC0-1.0",
                "total_orders_streamed_in_memory": lit.diagnostics[
                    "shadow_docket_total_rows_streamed"
                ],
                "election_orders_retained": lit.diagnostics["shadow_docket_election_rows"],
            },
        ),
        (
            "scotus_shadow_docket_annual_summary",
            lit.shadow_summary_df,
            lit.shadow_source_urls,
            lit.shadow_raw_sha256,
            {
                "license": "CC0-1.0",
                "terms_covered": lit.diagnostics["shadow_docket_terms"],
            },
        ),
        (
            "courtlistener_purcell_citations",
            lit.cl_citations_df,
            lit.cl_source_urls,
            lit.cl_raw_sha256,
            {
                "provenance_mode": lit.diagnostics["courtlistener_provenance_mode"],
                "purcell_edges": lit.diagnostics["courtlistener_purcell_edges"],
                "landmark_counts": lit.diagnostics["courtlistener_landmark_counts"],
            },
        ),
    ]
    for tbl_name, df, urls, rsha, emeta in lit_writes:
        pq_path, rec_path = write_purcell_litigation_table(
            df,
            tbl_name,
            out_dir,
            source_urls=urls,
            raw_sha256=rsha,
            extra_meta=_sanitize_json_obj(emeta),
        )
        _assert_clean_receipt_text(rec_path)
        written[tbl_name] = pq_path

    # 6. Fail-closed verification via pure 8-dep companion loaders
    pol_receipts = verify_law_in_force_bundle(out_dir)
    lit_receipts = verify_purcell_litigation_bundle(out_dir)
    all_receipts = {**pol_receipts, **lit_receipts}
    disk_end_gib = shutil.disk_usage(out_dir).free / (1024**3)
    if disk_end_gib < MIN_FREE_DISK_GIB_W7A:
        raise RuntimeError(
            f"Post-build disk headroom breached: {disk_end_gib:.2f} GiB < {MIN_FREE_DISK_GIB_W7A} GiB."
        )

    artifacts_summary: dict[str, Any] = {}
    for name in [*POLICY_TABLE_FILENAMES.keys(), *LIT_TABLE_FILENAMES.keys()]:
        rec = all_receipts[name]
        artifacts_summary[name] = {
            "filename": rec["artifact"],
            "row_count": rec["row_count"],
            "col_count": rec["col_count"],
            "size_bytes": rec["size_bytes"],
            "parquet_sha256": rec["parquet_sha256"],
            "entity_grain": rec["entity_grain"],
            "receipt_file": receipt_path_for(written[name]).name,
        }

    master_receipt = _sanitize_json_obj(
        {
            "wave": "W7-A",
            "dream": "Dream #1: Law-in-Force & Purcell Litigation Engine",
            "generated_at_utc": datetime.now(UTC).isoformat(),
            "artifact_count": len(artifacts_summary),
            "artifacts": artifacts_summary,
            "citation_parse_gate": {
                "threshold": CITATION_PARSE_RATE_GATE,
                "passed": stat_rate >= CITATION_PARSE_RATE_GATE,
                "tpm_events": tpm.events_citation_metrics,
                "tpm_context": tpm.context_citation_metrics,
                "verified_voting_audit_citation_coverage": vv.audit_citation_coverage,
                "verified_voting_recount_citation_coverage": vv.recount_citation_coverage,
            },
            "tpm_interval_reconstruction_check": interval_parity,
            "tpm_vs_covi_reconciliation": {
                "baseline_2020": reconcile_base_summary,
                "with_2020ccovi_emergency_snapshot": reconcile_covid_summary,
                "note": (
                    "Genuine statutory disagreements between TPM and COVI are preserved explicitly "
                    "in law_in_force_master_panel without silently overwriting either source."
                ),
            },
            "covi_workbook_details": {
                "sheets_parsed": covi.sheets_parsed,
                "indicator_column_count": covi.indicator_column_count,
                "provenance_note": covi.provenance_note,
            },
            "litigation_diagnostics": lit.diagnostics,
            "hygiene_checks": {
                "zero_em_en_dashes_in_receipts": True,
                "zero_personal_host_paths_in_receipts": True,
                "zero_raw_pii_verified": True,
                "disk_free_start_gib": round(disk_start_gib, 3),
                "disk_free_end_gib": round(disk_end_gib, 3),
                "disk_floor_gib": MIN_FREE_DISK_GIB_W7A,
                "disk_floor_passed": disk_end_gib >= MIN_FREE_DISK_GIB_W7A,
            },
        }
    )

    receipt_out = out_dir / RECEIPT_FILENAME
    write_text_atomic(json.dumps(master_receipt, indent=2, sort_keys=True) + "\n", receipt_out)
    _assert_clean_receipt_text(receipt_out)
    logger.success(
        f"Wave 7-A build COMPLETE: {len(artifacts_summary)} Parquets verified, "
        f"receipt written -> {receipt_out.name}, disk free={disk_end_gib:.2f} GiB."
    )
    return receipt_out


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run live Wave 7-A Law-in-Force & Purcell Litigation harvest and build."
    )
    parser.add_argument("--output-dir", type=Path, required=True, help="Target output directory.")
    parser.add_argument(
        "--local-covi-workbook",
        type=Path,
        default=None,
        help="Optional path to verified local COVI 69-col Master workbook.",
    )
    parser.add_argument(
        "--local-courts-dir",
        type=Path,
        default=None,
        help="Optional path to verified local CourtListener Parquet corpus directory.",
    )
    args = parser.parse_args(argv)
    run_build(
        output_dir=args.output_dir,
        local_covi_workbook=args.local_covi_workbook,
        local_courts_dir=args.local_courts_dir,
    )


if __name__ == "__main__":
    main()
